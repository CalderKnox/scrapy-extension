"""Round-8 refinement regressions for connector infrastructure.

Covers exact-type backend config normalization, capability diagnostics,
plugin-contract hostile metadata, registry conflict/rollback behavior,
optional-dependency classification, close-helper idempotency, and Kafka
physical-name normalization.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from typing import Any

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from scrapy.settings import Settings as ScrapySettings

from scrapy_extension.backends import registry as registry_module
from scrapy_extension.backends._close import close_handles, swallow_close_failures
from scrapy_extension.backends._optional import _is_missing_optional_dependency
from scrapy_extension.backends.base import Backend, QueueBackend
from scrapy_extension.backends.connectors import _config as config_module
from scrapy_extension.backends.connectors import (
    _plugin_contract as plugin_contract_module,
)
from scrapy_extension.backends.connectors import resolve_backend_config
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.backends.registry import (
    BackendDescriptor,
    _reset_registry_cache,
    get_descriptor,
)
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import KafkaTopicNameGeneration

_QUEUE_TYPE_KEY = "SCRAPY_QUEUE_BACKEND_TYPE"
_QUEUE_SETTINGS_KEY = "SCRAPY_QUEUE_BACKEND_SETTINGS"


class _SimpleSettings:
    """Minimal non-Mapping settings surface for hostile values."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    def get(self, key: str, default: Any = None) -> Any:
        return self._values.get(key, default)

    def getdict(self, key: str, default: Any = None) -> Any:
        del key
        return {} if default is None else default


def _resolve(settings: Any, **kwargs: Any) -> tuple[str, dict[str, Any]]:
    return resolve_backend_config(
        settings,
        type_key=_QUEUE_TYPE_KEY,
        settings_key=_QUEUE_SETTINGS_KEY,
        **kwargs,
    )


class _HostileClassProperty:
    """Any ``__class__`` inspection is a protocol-dispatch failure."""

    accesses = 0

    @property
    def __class__(self) -> type[object]:
        type(self).accesses += 1
        raise AssertionError("__class__ must not be inspected")


class _QueueStub(Backend, QueueBackend):
    requires_ack = False
    supports_concurrent_ack = False

    def __init__(self, settings: object | None = None) -> None:
        self.settings = settings

    @property
    def backend_type(self) -> str:
        return "stub"

    def connect(self) -> None:
        pass

    def disconnect(self) -> None:
        pass

    def is_connected(self) -> bool:
        return True

    def ping(self) -> bool:
        return True

    def push(self, queue_name: str, item: bytes, priority: float = 0.0) -> None:
        del queue_name, item, priority

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        del queue_name, timeout
        return None

    def queue_len(self, queue_name: str) -> int:
        del queue_name
        return 0

    def clear_queue(self, queue_name: str) -> None:
        del queue_name


class _LifecycleStub(Backend):
    def __init__(self, settings: object | None = None) -> None:
        self.settings = settings

    @property
    def backend_type(self) -> str:
        return "stub"

    def connect(self) -> None:
        pass

    def disconnect(self) -> None:
        pass

    def is_connected(self) -> bool:
        return True

    def ping(self) -> bool:
        return True


# ---------------------------------------------------------------------------
# Config resolution exact-type handling
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("raw_value", [False, 0, [], {}, ()])
def test_resolve_rejects_non_string_falsy_backend_type(raw_value: object) -> None:
    settings = ScrapySettings({"SCRAPY_BACKEND_TYPE": raw_value})

    with pytest.raises(ConfigurationError) as exc_info:
        _resolve(settings)

    assert str(exc_info.value) == "Backend configuration is invalid."
    assert exc_info.value.setting_name == "SCRAPY_BACKEND_TYPE"


def test_resolve_keeps_empty_string_as_unset_sentinel(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv(_QUEUE_TYPE_KEY, raising=False)
    monkeypatch.delenv("SCRAPY_BACKEND_TYPE", raising=False)

    backend_type, _ = _resolve(ScrapySettings({"SCRAPY_BACKEND_TYPE": ""}))

    assert backend_type == "redis"


def test_resolve_hostile_backend_type_never_inspects_bool_or_class() -> None:
    class _HostileValue:
        accesses: list[str] = []

        @property
        def __class__(self) -> type[object]:
            self.accesses.append("class")
            raise AssertionError("__class__ must not be inspected")

        def __bool__(self) -> bool:
            self.accesses.append("bool")
            raise AssertionError("__bool__ must not be inspected")

    value = _HostileValue()
    settings = _SimpleSettings({"SCRAPY_BACKEND_TYPE": value})

    with pytest.raises(ConfigurationError) as exc_info:
        _resolve(settings)

    assert str(exc_info.value) == "Backend configuration is invalid."
    assert value.accesses == []


def test_normalize_backend_type_rejects_class_spoof_without_dispatch() -> None:
    spoof = _HostileClassProperty()
    _HostileClassProperty.accesses = 0

    with pytest.raises(ConfigurationError):
        config_module._normalize_backend_type(spoof, "SCRAPY_BACKEND_TYPE")

    assert _HostileClassProperty.accesses == 0


def test_adapt_backend_settings_does_not_dispatch_fake_mapping_class() -> None:
    class _MappingSpoof:
        accesses: list[str] = []

        @property
        def __class__(self) -> type[dict[str, object]]:
            self.accesses.append("class")
            return dict

        def items(self) -> Any:
            self.accesses.append("items")
            raise AssertionError("items must not be inspected")

        def get(self, name: str, default: object = None) -> object:
            del name
            return default

    spoof = _MappingSpoof()

    merged = config_module._adapt_backend_settings(spoof, "redis", {})

    assert merged == {}
    assert spoof.accesses == []


def test_capability_diagnostic_survives_default_component_name() -> None:
    settings = ScrapySettings({"SCRAPY_BACKEND_TYPE": "kafka"})

    with pytest.raises(ConfigurationError) as exc_info:
        _resolve(settings, required_capabilities={"storage"})

    assert str(exc_info.value) == (
        "Selected kafka does not support the component interface and is missing "
        "capabilities. Capable bundled backends: "
        "['dynamodb', 'elasticsearch', 'memcached', 'mongodb', 'redis']."
    )
    assert exc_info.value.setting_name == "SCRAPY_BACKEND_TYPE"


def test_required_capabilities_rejects_hostile_and_mixed_values_safely() -> None:
    class _HostileCapability:
        accesses: list[str] = []

        @property
        def __class__(self) -> type[str]:
            self.accesses.append("class")
            return str

        def __hash__(self) -> int:
            self.accesses.append("hash")
            raise AssertionError("hash must not be inspected")

    hostile = _HostileCapability()
    settings = ScrapySettings({"SCRAPY_BACKEND_TYPE": "redis"})

    with pytest.raises(ConfigurationError) as exc_info:
        _resolve(
            settings,
            required_capabilities=("queue", hostile),  # type: ignore[arg-type]
        )

    assert str(exc_info.value) == (
        "Selected redis does not support the component interface and is missing "
        "capabilities. Capable bundled backends: []."
    )
    assert hostile.accesses == []


# ---------------------------------------------------------------------------
# Safe message predicates
# ---------------------------------------------------------------------------


def test_safe_capability_message_rejects_mixed_and_duplicate_lists() -> None:
    template = (
        "Selected redis does not support the queue interface and is missing "
        "capabilities. Capable bundled backends: {}."
    )
    assert (
        plugin_contract_module._is_safe_capability_message(
            template.format("['redis', 1]")
        )
        is False
    )
    assert (
        plugin_contract_module._is_safe_capability_message(
            template.format("['redis', 'redis']")
        )
        is False
    )
    assert (
        plugin_contract_module._is_safe_capability_message(template.format("['redis']"))
        is True
    )
    assert (
        plugin_contract_module._is_safe_capability_message(template.format("[{}]"))
        is False
    )


def test_safe_capability_message_accepts_component_and_rejects_non_strings() -> None:
    message = (
        "Selected kafka does not support the component interface and is missing "
        "capabilities. Capable bundled backends: []."
    )
    assert plugin_contract_module._is_safe_capability_message(message) is True

    class _HostileMessage(str):
        calls: list[str] = []

        def startswith(self, *args: object, **kwargs: object) -> bool:
            self.calls.append("startswith")
            raise AssertionError("subclass method must not run")

    hostile = _HostileMessage(message)
    assert plugin_contract_module._is_safe_capability_message(hostile) is False
    assert plugin_contract_module._is_safe_resolved_backend_message(hostile) is False
    assert (
        plugin_contract_module._is_safe_manager_configuration_message(hostile) is False
    )
    assert hostile.calls == []


def test_safe_manager_contract_message_requires_canonical_unique_interfaces() -> None:
    valid = (
        "Selected third-party backend does not implement its declared contract: "
        "missing QueueBackend, SetBackend."
    )
    bundled = (
        "Selected redis does not implement its declared contract: missing "
        "Backend, StorageBackend."
    )
    duplicate = (
        "Selected third-party backend does not implement its declared contract: "
        "missing Backend, Backend."
    )
    out_of_order = (
        "Selected third-party backend does not implement its declared contract: "
        "missing SetBackend, QueueBackend."
    )
    too_long = (
        "Selected third-party backend does not implement its declared contract: "
        "missing " + ", ".join(["Backend"] * 100) + "."
    )

    assert plugin_contract_module._is_safe_manager_configuration_message(valid) is True
    assert (
        plugin_contract_module._is_safe_manager_configuration_message(bundled) is True
    )
    assert (
        plugin_contract_module._is_safe_manager_configuration_message(duplicate)
        is False
    )
    assert (
        plugin_contract_module._is_safe_manager_configuration_message(out_of_order)
        is False
    )
    assert (
        plugin_contract_module._is_safe_manager_configuration_message(too_long) is False
    )


# ---------------------------------------------------------------------------
# Plugin contract and hostile metadata
# ---------------------------------------------------------------------------


def test_plugin_ack_validation_rejects_class_spoof_without_dispatch() -> None:
    class _Spoof:
        accesses = 0

        @property
        def __class__(self) -> type[QueueBackend]:
            type(self).accesses += 1
            return QueueBackend

    descriptor = BackendDescriptor(
        "external",
        "x.Backend",
        "x.Settings",
        frozenset({"queue"}),
    )
    spoof = _Spoof()

    with pytest.raises(ConfigurationError, match="acknowledgement contract"):
        plugin_contract_module._validate_plugin_ack_class(descriptor, spoof)

    assert _Spoof.accesses == 0


def test_plugin_ack_validation_rejects_forged_signature_metadata() -> None:
    import inspect

    class _Plugin(QueueBackend):
        requires_ack = True
        supports_concurrent_ack = True

        def pop_with_ack(
            self, queue_name: str, timeout: float = 0.0
        ) -> tuple[bytes | None, object | None]:
            del queue_name, timeout
            return (None, None)

        def ack(self: object) -> None:
            del self

        def nack(self, queue_name: str, *, token: object | None = None) -> None:
            del queue_name, token

    _Plugin.ack.__signature__ = inspect.Signature(  # type: ignore[attr-defined]
        [
            inspect.Parameter("self", inspect.Parameter.POSITIONAL_OR_KEYWORD),
            inspect.Parameter("queue_name", inspect.Parameter.POSITIONAL_OR_KEYWORD),
            inspect.Parameter("token", inspect.Parameter.KEYWORD_ONLY, default=None),
        ]
    )
    descriptor = BackendDescriptor(
        "external", "x.Backend", "x.Settings", frozenset({"queue"})
    )

    with pytest.raises(ConfigurationError, match="acknowledgement contract"):
        plugin_contract_module._validate_plugin_ack_class(descriptor, _Plugin)


def test_plugin_ack_validation_rejects_truthy_non_bool_abstract_marker() -> None:
    class _Plugin(QueueBackend):
        requires_ack = True
        supports_concurrent_ack = True

        def pop_with_ack(
            self, queue_name: str, timeout: float = 0.0
        ) -> tuple[bytes | None, object | None]:
            del queue_name, timeout
            return (None, None)

        def ack(self, queue_name: str, *, token: object | None = None) -> None:
            del queue_name, token

        def nack(self, queue_name: str, *, token: object | None = None) -> None:
            del queue_name, token

    _Plugin.ack.__isabstractmethod__ = 1  # type: ignore[attr-defined]
    descriptor = BackendDescriptor(
        "external", "x.Backend", "x.Settings", frozenset({"queue"})
    )

    with pytest.raises(ConfigurationError, match="acknowledgement contract"):
        plugin_contract_module._validate_plugin_ack_class(descriptor, _Plugin)


def test_static_ack_loader_rejects_non_class_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    descriptor = BackendDescriptor(
        "external", "x.Backend", "x.Settings", frozenset({"queue"})
    )

    class _Spoof:
        @property
        def __class__(self) -> type[object]:
            raise AssertionError("__class__ must not be inspected")

    monkeypatch.setattr(
        plugin_contract_module,
        "_load_descriptor_object",
        lambda *_args: _Spoof(),
    )
    with pytest.raises(ConfigurationError, match="acknowledgement contract"):
        plugin_contract_module._load_static_ack_capabilities(descriptor)


def test_runtime_contract_uses_actual_type_without_class_dispatch() -> None:
    class _SpoofedBackend:
        accesses = 0

        @property
        def __class__(self) -> type[_QueueStub]:
            type(self).accesses += 1
            return _QueueStub

    descriptor = BackendDescriptor(
        "external",
        "x.Backend",
        "x.Settings",
        frozenset({"queue"}),
    )
    backend = _SpoofedBackend()

    with pytest.raises(ConfigurationError) as exc_info:
        plugin_contract_module._validate_backend_contract(backend, descriptor)

    assert str(exc_info.value) == (
        "Selected third-party backend does not implement its declared contract: "
        "missing Backend, QueueBackend."
    )
    assert _SpoofedBackend.accesses == 0

    lifecycle = _LifecycleStub()
    queue = _QueueStub()
    assert plugin_contract_module._validate_backend_contract(queue, descriptor) is queue
    with pytest.raises(ConfigurationError) as lifecycle_error:
        plugin_contract_module._validate_backend_contract(lifecycle, descriptor)
    assert "missing QueueBackend." in str(lifecycle_error.value)


def test_bundled_contract_message_uses_selected_prefix() -> None:
    descriptor = BackendDescriptor(
        "redis", "x.Backend", "x.Settings", frozenset({"queue"})
    )

    with pytest.raises(ConfigurationError) as exc_info:
        plugin_contract_module._validate_backend_contract(object(), descriptor)

    message = str(exc_info.value)
    assert message == (
        "Selected redis does not implement its declared contract: missing "
        "Backend, QueueBackend."
    )
    assert plugin_contract_module._is_safe_manager_configuration_message(message)


def test_model_field_names_ignores_mapping_class_spoof() -> None:
    class _MappingSpoof:
        accesses: list[str] = []

        @property
        def __class__(self) -> type[dict[str, object]]:
            self.accesses.append("class")
            return dict

        def __iter__(self) -> Any:
            self.accesses.append("iter")
            raise AssertionError("iter must not be inspected")

    class _Settings:
        model_fields = _MappingSpoof()

    spoof = _Settings.model_fields
    assert plugin_contract_module._model_field_names(_Settings) == frozenset()
    assert spoof.accesses == []


def test_lazy_ack_result_classification_never_inspects_class_property() -> None:
    class _HostileResult:
        accesses = 0

        @property
        def __class__(self) -> type[_QueueStub]:
            type(self).accesses += 1
            raise AssertionError("__class__ must not be inspected")

    result = _HostileResult()
    plugin_contract_module._reject_lazy_ack_result(result, "pop")
    assert _HostileResult.accesses == 0


# ---------------------------------------------------------------------------
# Optional dependency classification
# ---------------------------------------------------------------------------


def test_optional_dependency_classification_is_exact_and_fail_closed() -> None:
    assert (
        _is_missing_optional_dependency(
            ModuleNotFoundError("No module named 'redis'", name="redis"), "redis"
        )
        is True
    )
    assert (
        _is_missing_optional_dependency(
            ModuleNotFoundError("No module named 'redis.client'", name="redis.client"),
            "redis",
        )
        is True
    )
    assert (
        _is_missing_optional_dependency(
            ModuleNotFoundError("No module named 'redisx'", name="redisx"), "redis"
        )
        is False
    )
    assert _is_missing_optional_dependency(ImportError("redis"), "redis") is False
    assert _is_missing_optional_dependency(ModuleNotFoundError(), "redis") is False
    assert (
        _is_missing_optional_dependency(ModuleNotFoundError("x", name=123), "redis")
        is False
    )
    assert (
        _is_missing_optional_dependency(ModuleNotFoundError("x", name=""), "redis")
        is False
    )
    assert (
        _is_missing_optional_dependency(ModuleNotFoundError("x", name=".x"), "")
        is False
    )


def test_optional_dependency_classification_ignores_hostile_subclass_metadata() -> None:
    class _EvilModuleNotFound(ModuleNotFoundError):
        accesses = 0

        @property
        def name(self) -> str:  # type: ignore[override]
            type(self).accesses += 1
            raise AssertionError("name property must not run")

    assert _is_missing_optional_dependency(_EvilModuleNotFound(), "redis") is False
    assert _EvilModuleNotFound.accesses == 0

    hostile = _HostileClassProperty()
    _HostileClassProperty.accesses = 0
    assert _is_missing_optional_dependency(hostile, "redis") is False  # type: ignore[arg-type]
    assert _HostileClassProperty.accesses == 0


# ---------------------------------------------------------------------------
# Close helpers
# ---------------------------------------------------------------------------


class _CloseProbe:
    def __init__(
        self,
        events: list[str],
        name: str,
        error: BaseException | None = None,
    ) -> None:
        self.events = events
        self.name = name
        self.error = error
        self.closed = 0

    def close(self) -> None:
        self.closed += 1
        self.events.append(self.name)
        if self.error is not None:
            raise self.error


def test_close_handles_deduplicates_aliases_and_keeps_first_seen_order() -> None:
    events: list[str] = []
    first = _CloseProbe(events, "first")
    second = _CloseProbe(events, "second")

    failed, control_error = close_handles(first, None, second, first, second)

    assert (failed, control_error) == (False, None)
    assert events == ["first", "second"]
    assert (first.closed, second.closed) == (1, 1)


def test_close_handles_combines_ordinary_failure_and_first_control_error() -> None:
    events: list[str] = []
    ordinary = _CloseProbe(events, "ordinary", RuntimeError("close failed"))
    interrupted = _CloseProbe(events, "interrupted", KeyboardInterrupt("stop"))
    later_interrupt = _CloseProbe(events, "later", SystemExit("stop"))
    survivor = _CloseProbe(events, "survivor")

    failed, control_error = close_handles(
        ordinary, interrupted, later_interrupt, survivor
    )

    assert failed is True
    assert isinstance(control_error, KeyboardInterrupt)
    assert events == ["ordinary", "interrupted", "later", "survivor"]
    assert all(
        handle.closed == 1
        for handle in (ordinary, interrupted, later_interrupt, survivor)
    )


def test_swallow_close_failures_requires_real_exception_instances() -> None:
    cleanup = swallow_close_failures()
    hostile = _HostileClassProperty()
    _HostileClassProperty.accesses = 0

    assert cleanup.__exit__(Exception, hostile, None) is False
    assert cleanup.did_suppress is False
    assert _HostileClassProperty.accesses == 0

    assert cleanup.__exit__(RuntimeError, RuntimeError("ordinary"), None) is True
    assert cleanup.did_suppress is True

    assert cleanup.__exit__(KeyboardInterrupt, KeyboardInterrupt(), None) is False


# ---------------------------------------------------------------------------
# Registry lookup, conflicts, and rollback
# ---------------------------------------------------------------------------


def test_get_descriptor_rejects_class_spoof_without_dispatch() -> None:
    spoof = _HostileClassProperty()
    _HostileClassProperty.accesses = 0

    with pytest.raises(ConfigurationError):
        get_descriptor(spoof)  # type: ignore[arg-type]

    assert _HostileClassProperty.accesses == 0


def _descriptor(
    name: str, capabilities: frozenset[str] = frozenset({"queue"})
) -> BackendDescriptor:
    return BackendDescriptor(name, "x.Backend", "x.Settings", capabilities)


def _install_entry_points(
    monkeypatch: pytest.MonkeyPatch,
    entries: list[tuple[str, Callable[[], BackendDescriptor]]],
) -> None:
    class _EntryPoint:
        def __init__(
            self, name: str, registration: Callable[[], BackendDescriptor]
        ) -> None:
            self.name = name
            self._registration = registration

        def load(self) -> Callable[[], BackendDescriptor]:
            return self._registration

    monkeypatch.setattr(
        registry_module.importlib.metadata,
        "entry_points",
        lambda *, group: [
            _EntryPoint(name, registration) for name, registration in entries
        ],
    )
    _reset_registry_cache()


def test_registry_rejects_all_duplicate_plugins_even_with_bundled_peer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _good(name: str) -> Callable[[], BackendDescriptor]:
        return lambda: _descriptor(name)

    _install_entry_points(
        monkeypatch,
        [
            ("dupe", _good("dupe")),
            ("dupe", _good("dupe")),
            ("dupe", _good("dupe")),
            ("redis", _good("redis")),
            ("other", _good("other")),
        ],
    )
    try:
        found = registry_module.get_registry()
    finally:
        _reset_registry_cache()

    assert "dupe" not in found
    assert "other" in found
    assert (
        found["redis"].backend_cls_path
        == "scrapy_extension.backends.redis.RedisBackend"
    )


def test_registry_rollback_survives_interrupted_rollback_lock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _reset_registry_cache()

    class _InterruptingCondition(threading.Condition):
        def __init__(self, lock: threading.Lock) -> None:
            super().__init__(lock)
            self.entries = 0

        def __enter__(self) -> _InterruptingCondition:
            self.entries += 1
            if self.entries == 2:
                raise KeyboardInterrupt("rollback interruption")
            return super().__enter__()

    def _interrupting_entry_points(*, group: str) -> object:
        del group
        raise KeyboardInterrupt("discovery interruption")

    monkeypatch.setattr(
        registry_module.importlib.metadata, "entry_points", _interrupting_entry_points
    )
    condition = _InterruptingCondition(registry_module._registry_lock)
    monkeypatch.setattr(registry_module, "_registry_condition", condition)
    try:
        with pytest.raises(KeyboardInterrupt, match="discovery interruption"):
            registry_module.get_registry()

        assert condition.entries == 3
        assert registry_module._registry_discovery_owner is None
        assert registry_module._registry_discovery_in_progress is False

        monkeypatch.setattr(
            registry_module.importlib.metadata,
            "entry_points",
            lambda *, group: [],
        )
        assert "redis" in registry_module.get_registry()
        assert condition.entries == 5
    finally:
        monkeypatch.undo()
        _reset_registry_cache()


# ---------------------------------------------------------------------------
# Kafka physical naming properties
# ---------------------------------------------------------------------------


def test_kafka_naming_rejects_hostile_input_types_without_dispatch() -> None:
    class _HostileString(str):
        calls: list[str] = []

        def __hash__(self) -> int:
            self.calls.append("hash")
            raise AssertionError("hash must not run")

        def __eq__(self, other: object) -> bool:
            self.calls.append("eq")
            raise AssertionError("eq must not run")

    hostile = _HostileString("queue")
    with pytest.raises(ValueError, match="inputs must be strings"):
        kafka_physical_topic_name(hostile, "q", KafkaTopicNameGeneration.V2)
    with pytest.raises(ValueError, match="inputs must be strings"):
        kafka_physical_topic_name("p", hostile, KafkaTopicNameGeneration.V2)
    assert hostile.calls == []

    class _HostileGeneration:
        calls: list[str] = []

        def __eq__(self, other: object) -> bool:
            self.calls.append("eq")
            raise AssertionError("eq must not run")

        def __hash__(self) -> int:
            self.calls.append("hash")
            raise AssertionError("hash must not run")

    generation = _HostileGeneration()
    with pytest.raises(ValueError, match="Unsupported Kafka topic-name generation"):
        kafka_physical_topic_name("p", "q", generation)  # type: ignore[arg-type]
    assert generation.calls == []


@pytest.mark.parametrize(
    ("prefix", "logical", "expected_legacy"),
    [
        ("scrapy-", "a" * 242, True),  # exactly 249 bytes
        ("scrapy-", "a" * 243, False),  # 250 bytes -> v2
        ("scrapy-", "caf\u00e9", False),
        ("scrapy-", "spider-\ud800", False),
        ("", ".", False),
        ("", "..", False),
        ("scrapy-", "..", True),
        ("scrapy-", "queue_1", True),
    ],
)
def test_kafka_auto_boundaries_match_kafka_topic_contract(
    prefix: str, logical: str, expected_legacy: bool
) -> None:
    candidate = f"{prefix}{logical}"
    auto = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.AUTO)
    v2 = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.V2)

    assert auto == (candidate if expected_legacy else v2)
    if expected_legacy:
        assert len(auto.encode("utf-8")) <= 249
    else:
        assert auto == v2
        assert len(auto.encode("utf-8")) <= 249


def test_kafka_legacy_rejects_exact_overlength_and_surrogate_names() -> None:
    with pytest.raises(ValueError, match="legacy"):
        kafka_physical_topic_name(
            "scrapy-", "a" * 243, KafkaTopicNameGeneration.LEGACY_V1
        )
    with pytest.raises(ValueError, match="legacy"):
        kafka_physical_topic_name(
            "scrapy-", "spider-\ud800", KafkaTopicNameGeneration.LEGACY_V1
        )
    assert (
        kafka_physical_topic_name(
            "scrapy-", "a" * 242, KafkaTopicNameGeneration.LEGACY_V1
        )
        == "scrapy-" + "a" * 242
    )


_TOPIC_TEXT = st.one_of(
    st.text(max_size=24),
    st.sampled_from(
        (
            "spider-\ud800",
            "\udfff",
            "caf\u00e9",
            "x" * 249,
            "x" * 250,
            ".",
            "..",
            "a:b",
            "queue_1",
        )
    ),
)


@settings(
    max_examples=80,
    derandomize=True,
    deadline=None,
    suppress_health_check=[HealthCheck.too_slow],
)
@given(prefix=_TOPIC_TEXT, logical=_TOPIC_TEXT)
def test_kafka_physical_name_is_deterministic_safe_and_length_bounded(
    prefix: str, logical: str
) -> None:
    v2 = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.V2)
    assert v2 == kafka_physical_topic_name(prefix, logical, "v2")
    assert v2.startswith("scrapyext-v2-")
    assert len(v2) == len("scrapyext-v2-") + 40
    assert len(v2.encode("ascii")) <= 249
    assert all(
        character in "0123456789abcdef" for character in v2[len("scrapyext-v2-") :]
    )

    auto = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.AUTO)
    candidate = f"{prefix}{logical}"
    if auto != candidate:
        assert auto == v2
    else:
        assert len(candidate.encode("utf-8")) <= 249
        assert candidate not in {".", ".."}
        assert candidate
        assert all(
            character
            in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
            for character in candidate
        )
