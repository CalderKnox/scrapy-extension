"""Focused regression tests for uncovered safety and lifecycle contracts.

These pin documented invariants that the existing suites leave unexercised:
authoritative drain control-signal handling, fail-closed liveness probes,
redaction and validation fail-closed paths, snapshot maintenance/capability
guards, queue-strategy durability routing, and corrupt wire-marker decoding.
"""

from __future__ import annotations

import json
import sys
import time
import traceback
from threading import Condition
from types import SimpleNamespace
from typing import Annotated, Any
from unittest.mock import MagicMock

import pytest
import twisted.python.threadable as threadable
from pydantic import SecretBytes, ValidationError
from pydantic_settings import BaseSettings, SettingsError

import scrapy_extension.queue.strategies._names as names_module
import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.backends._json_codec import JSONSerializer
from scrapy_extension.backends.connectors._manager import _RetirementFinalizerToken
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    StorageError,
)
from scrapy_extension.exceptions._redaction import (
    backend_connection_error_boundary,
    storage_operation_error_boundary,
)
from scrapy_extension.exceptions.base import (
    _is_secret_value,
    _redact_setting_value,
    _secret_text,
)
from scrapy_extension.queue.queue import _CloseOwnerToken
from scrapy_extension.queue.snapshot import SnapshotRepository, SnapshotRepositoryError
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.schedule._lifecycle import _SchedulerAttemptToken
from scrapy_extension.settings import KafkaSettings, MemcachedSettings, Settings
from scrapy_extension.settings._aws import (
    build_boto3_client_kwargs,
    validate_aws_credentials,
    validate_aws_endpoint,
)
from scrapy_extension.settings._redacted import (
    RedactedBaseSettings,
    _secret_annotation_kind,
    _trusted_settings_fields,
)
from scrapy_extension.utils._drain import bounded_drain_wait

_REDACTED = "***REDACTED***"
_SNAPSHOT_KEY = "queue:snapshot:v3:0::1:q"


# ---------------------------------------------------------------------------
# Bounded lifecycle drain
# ---------------------------------------------------------------------------


class _MultiSignalCondition(Condition):
    def __init__(self, signals: list[BaseException]) -> None:
        super().__init__()
        self._signals = list(signals)
        self.calls = 0

    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        self.calls += 1
        if self._signals:
            raise self._signals.pop(0)
        return True


def test_drain_keeps_first_control_exception_when_multiple_arrive() -> None:
    first = KeyboardInterrupt("first interrupt")
    second = SystemExit("later exit")
    condition = _MultiSignalCondition([first, second])

    with condition:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            bounded_drain_wait(
                condition,
                lambda: condition.calls < 2,
                timeout_s=2.0,
                operation="drain-multi-signal",
            )

    assert exc_info.value is first
    assert first.__cause__ is None
    assert first.__context__ is None
    assert condition.calls == 2


class _HostileNoteInterrupt(KeyboardInterrupt):
    def add_note(self, note: str) -> None:
        del note
        raise RuntimeError("hostile add_note hook")


class _DeadlineSignalCondition(Condition):
    def __init__(self, signal: BaseException) -> None:
        super().__init__()
        self._signal = signal
        self.calls = 0

    def wait(self, timeout: float | None = None) -> bool:
        del timeout
        self.calls += 1
        if self.calls == 1:
            raise self._signal
        time.sleep(0.02)
        return True


def test_drain_deadline_preserves_signal_when_add_note_hook_raises() -> None:
    signal = _HostileNoteInterrupt("operator interrupt")
    condition = _DeadlineSignalCondition(signal)

    with condition:
        with pytest.raises(KeyboardInterrupt) as exc_info:
            bounded_drain_wait(
                condition,
                lambda: True,
                timeout_s=0.01,
                operation="drain-hostile-note",
            )

    assert exc_info.value is signal
    assert signal.__cause__ is None
    assert signal.__context__ is None
    assert not isinstance(exc_info.value, RuntimeError)


# ---------------------------------------------------------------------------
# Frame-scoped liveness probes fail closed
# ---------------------------------------------------------------------------


class _HostileFrame:
    f_back = None

    @property
    def f_locals(self) -> dict[str, object]:
        raise RuntimeError("hostile frame locals")


_TOKEN_CASES = [
    pytest.param(_SchedulerAttemptToken, id="scheduler-attempt"),
    pytest.param(_CloseOwnerToken, id="queue-close-owner"),
    pytest.param(_RetirementFinalizerToken, id="manager-retirement"),
]


@pytest.mark.parametrize("token_cls", _TOKEN_CASES)
def test_liveness_token_fails_closed_when_frame_probe_raises(
    monkeypatch: pytest.MonkeyPatch, token_cls: type[Any]
) -> None:
    token = token_cls()

    def _broken_frames() -> dict[int, Any]:
        raise RuntimeError("frame probe unavailable")

    monkeypatch.setattr(sys, "_current_frames", _broken_frames)
    assert token.active is False


@pytest.mark.parametrize("token_cls", _TOKEN_CASES)
def test_liveness_token_fails_closed_when_frame_locals_probe_raises(
    monkeypatch: pytest.MonkeyPatch, token_cls: type[Any]
) -> None:
    token = token_cls()
    monkeypatch.setattr(
        sys,
        "_current_frames",
        lambda: {token.thread_id: _HostileFrame()},
    )
    assert token.active is False


@pytest.mark.parametrize("token_cls", _TOKEN_CASES)
def test_liveness_token_recognizes_live_owner_frame(
    monkeypatch: pytest.MonkeyPatch, token_cls: type[Any]
) -> None:
    token = token_cls()
    monkeypatch.setattr(sys, "_current_frames", sys._current_frames)

    def _owner_scope() -> bool:
        owner_token = token
        finalizer_token = token
        assert owner_token is finalizer_token
        return token.active

    assert _owner_scope() is True


def test_scheduler_attempt_pending_owner_is_authoritative(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = _SchedulerAttemptToken()
    token.pending = True

    def _broken_frames() -> dict[int, Any]:
        raise RuntimeError("frame probe unavailable")

    monkeypatch.setattr(sys, "_current_frames", _broken_frames)
    assert token.active is True


# ---------------------------------------------------------------------------
# Exception redaction fail-closed guards
# ---------------------------------------------------------------------------


class _HostileMetadata(type):
    def __getattribute__(cls, name: str) -> Any:
        if name == "__name__":
            raise RuntimeError("hostile class metadata")
        return super().__getattribute__(name)


class _EvilSecretCandidate(metaclass=_HostileMetadata):
    pass


def test_secret_detection_fails_closed_when_class_metadata_access_raises() -> None:
    marker = "hostile-metaclass-secret-marker"
    hostile = _EvilSecretCandidate()

    assert _is_secret_value(hostile) is True
    assert _secret_text(hostile) is None

    error = ConfigurationError(
        f"invalid {marker}",
        setting_name="password",
        setting_value=hostile,
    )
    assert str(error) == "Invalid configuration."
    assert error.setting_value == _REDACTED
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)


class _HostileFieldName(str):
    def __new__(cls, value: str) -> _HostileFieldName:
        return str.__new__(cls, value)

    def lower(self) -> str:
        raise AssertionError("hostile field label must not be inspected")


def test_redact_setting_value_preserves_primitive_keys_and_rejects_hostile_labels() -> (
    None
):
    redacted = _redact_setting_value(
        {1: "text", None: "none", 2.5: True, b"k": "secret-material"},
        "safe",
    )
    assert redacted == {
        1: "text",
        None: "none",
        2.5: True,
        _REDACTED: _REDACTED,
    }
    assert _redact_setting_value("secret-value", _HostileFieldName("password")) == (
        _REDACTED
    )


def test_connection_error_boundary_preserves_exact_allowlisted_message() -> None:
    @backend_connection_error_boundary(
        "connect failed", "redis", safe_messages={"known static"}
    )
    def _connect() -> None:
        raise BackendConnectionError("known static")

    with pytest.raises(BackendConnectionError) as exc_info:
        _connect()

    assert type(exc_info.value) is BackendConnectionError
    assert str(exc_info.value) == "known static"
    assert exc_info.value.backend_type == "redis"


def test_connection_error_boundary_fails_closed_for_subclass_and_malformed_args() -> (
    None
):
    class _SubclassedConnectionError(BackendConnectionError):
        pass

    @backend_connection_error_boundary(
        "connect failed", "redis", safe_messages={"known static"}
    )
    def _raise_subclass() -> None:
        raise _SubclassedConnectionError("opaque-subclass-secret")

    with pytest.raises(BackendConnectionError) as subclass_error:
        _raise_subclass()
    assert type(subclass_error.value) is BackendConnectionError
    assert str(subclass_error.value) == "connect failed"
    assert subclass_error.value.backend_type == "redis"
    assert "opaque-subclass-secret" not in "".join(
        traceback.format_exception(subclass_error.value)
    )

    @backend_connection_error_boundary(
        "connect failed", "redis", safe_messages={"known static"}
    )
    def _raise_malformed() -> None:
        error = BackendConnectionError("placeholder")
        error.args = ("opaque-first", "opaque-second")
        raise error

    with pytest.raises(BackendConnectionError) as malformed_error:
        _raise_malformed()
    assert type(malformed_error.value) is BackendConnectionError
    assert str(malformed_error.value) == "connect failed"
    assert malformed_error.value.backend_type == "redis"
    assert "opaque-first" not in "".join(
        traceback.format_exception(malformed_error.value)
    )


def test_storage_error_boundary_fails_closed_for_malformed_error_args() -> None:
    @storage_operation_error_boundary("get failed", "storage down", "redis")
    def _read() -> None:
        error = StorageError("placeholder")
        error.args = ("opaque-first", "opaque-second")
        raise error

    with pytest.raises(StorageError) as exc_info:
        _read()

    error = exc_info.value
    assert type(error) is StorageError
    assert str(error) == "storage down"
    assert error.operation == "get failed"
    assert error.key is None
    assert "opaque-first" not in "".join(traceback.format_exception(error))


# ---------------------------------------------------------------------------
# Settings validation and redaction boundaries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("settings_cls", "env_name", "raw_value", "field_name"),
    [
        pytest.param(
            Settings,
            "SCRAPY_DEDUP_STRICT",
            "yes",
            "dedup_strict",
            id="bool-invalid",
        ),
        pytest.param(
            KafkaSettings,
            "SCRAPY_KAFKA_RETRIES",
            "01",
            "retries",
            id="int-noncanonical",
        ),
        pytest.param(
            MemcachedSettings,
            "SCRAPY_MEMCACHED_CONNECT_TIMEOUT",
            "1" + "0" * 400,
            "connect_timeout",
            id="float-overflow",
        ),
    ],
)
def test_bundled_environment_scalar_rejects_invalid_canonical_text(
    monkeypatch: pytest.MonkeyPatch,
    settings_cls: type[Any],
    env_name: str,
    raw_value: str,
    field_name: str,
) -> None:
    monkeypatch.setenv(env_name, raw_value)

    with pytest.raises(ConfigurationError) as exc_info:
        settings_cls()

    error = exc_info.value
    assert error.setting_name == field_name
    assert error.setting_value is None
    assert raw_value not in str(error)


class _HostileSuperValidationError(ValidationError):
    inspected = False

    def errors(self, *args: Any, **kwargs: Any) -> Any:
        type(self).inspected = True
        raise RuntimeError("hostile errors() call")

    def __getattribute__(self, name: str) -> Any:
        if name in {"errors", "json"}:
            type(self).inspected = True
            raise RuntimeError("hostile validation attribute access")
        return super().__getattribute__(name)


class _SubclassedConfigurationError(ConfigurationError):
    pass


def _install_super_model_validate_failure(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    def _raise(cls: type[BaseSettings], *args: Any, **kwargs: Any) -> Any:
        del cls, args, kwargs
        raise failure

    monkeypatch.setattr(BaseSettings, "model_validate", classmethod(_raise))


def test_model_validate_does_not_introspect_hostile_validation_error_subclass(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marker = "hostile-super-validation-marker"
    _HostileSuperValidationError.inspected = False
    hostile = _HostileSuperValidationError.from_exception_data(
        "Settings",
        [
            {
                "type": "value_error",
                "loc": ("value",),
                "input": marker,
                "ctx": {"error": ValueError(marker)},
            }
        ],
    )
    _install_super_model_validate_failure(monkeypatch, hostile)

    with pytest.raises(ConfigurationError) as exc_info:
        RedactedBaseSettings.model_validate({})

    error = exc_info.value
    assert str(error) == "Settings contain an invalid configuration value."
    assert error.setting_name == "settings"
    assert error.__cause__ is None
    assert error.__context__ is None
    assert not _HostileSuperValidationError.inspected
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))


@pytest.mark.parametrize(
    ("failure_factory", "expected_message"),
    [
        pytest.param(
            lambda marker: SettingsError(f"opaque source {marker}"),
            "Settings source contains an invalid configuration value.",
            id="settings-source-error",
        ),
        pytest.param(
            lambda marker: RuntimeError(f"opaque unexpected {marker}"),
            "Settings contain an invalid configuration value.",
            id="unexpected-exception",
        ),
        pytest.param(
            lambda marker: _SubclassedConfigurationError(
                f"opaque subclass {marker}", setting_name="settings"
            ),
            "Settings contain an invalid configuration value.",
            id="configuration-error-subclass",
        ),
    ],
)
def test_model_validate_sanitizes_source_unexpected_and_subclass_failures(
    monkeypatch: pytest.MonkeyPatch,
    failure_factory: Any,
    expected_message: str,
) -> None:
    marker = "hostile-super-marker"
    _install_super_model_validate_failure(monkeypatch, failure_factory(marker))

    with pytest.raises(ConfigurationError) as exc_info:
        RedactedBaseSettings.model_validate({})

    error = exc_info.value
    assert type(error) is ConfigurationError
    assert str(error) == expected_message
    assert error.setting_name == "settings"
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))


class _HostileMetadataProbe(type):
    def __getattribute__(cls, name: str) -> Any:
        if name == "__module__":
            raise RuntimeError("hostile metadata probe")
        return super().__getattribute__(name)


class _HostileMetadataSettings(metaclass=_HostileMetadataProbe):
    pass


def test_trusted_settings_fields_fails_closed_when_metadata_probe_raises() -> None:
    assert _trusted_settings_fields(_HostileMetadataSettings) is None


def test_secret_annotation_kind_recognizes_optional_secret_bytes() -> None:
    assert _secret_annotation_kind(SecretBytes | None) == (SecretBytes, True)
    assert _secret_annotation_kind(Annotated[SecretBytes, "metadata"] | None) == (
        SecretBytes,
        True,
    )


def test_aws_validators_reject_non_string_credentials_and_malformed_hostname() -> None:
    with pytest.raises(ConfigurationError) as credential_error:
        validate_aws_credentials(123, "secret")  # type: ignore[arg-type]
    assert credential_error.value.setting_name == "aws_access_key_id"
    assert "must be a string" in str(credential_error.value)

    with pytest.raises(ConfigurationError) as endpoint_error:
        validate_aws_endpoint("https://bad_host", cloud=True)
    assert endpoint_error.value.setting_name == "endpoint_url"
    assert "hostname" in str(endpoint_error.value)


def test_build_boto3_client_kwargs_omits_absent_endpoint_and_masks_credentials() -> (
    None
):
    absent = build_boto3_client_kwargs(
        region_name="us-east-1",
        endpoint_url=None,
        access_key_id=None,
        secret_access_key=None,
    )
    assert absent["region_name"] == "us-east-1"
    assert "endpoint_url" not in absent
    assert "aws_access_key_id" not in absent
    assert "aws_secret_access_key" not in absent
    assert absent["config"].ignore_configured_endpoint_urls is True

    secret = "aws-secret-marker-value"
    configured = build_boto3_client_kwargs(
        region_name="us-east-1",
        endpoint_url="http://127.0.0.1:4566",
        access_key_id="AKIAIOSFODNN7EXAMPLE",
        secret_access_key=secret,
    )
    assert configured["endpoint_url"] == "http://127.0.0.1:4566"
    assert str(configured["aws_secret_access_key"]) == secret
    assert secret not in repr(configured)
    assert "AKIAIOSFODNN7EXAMPLE" not in repr(configured)


# ---------------------------------------------------------------------------
# Snapshot parser, maintenance, and lease guarantees
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("candidate", "expected"),
    [
        (
            "queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "a" * 32 + ":0",
            ("a" * 32, 0),
        ),
        ("queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "a" * 32 + ":0:x", None),
        ("queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "A" * 32 + ":0", None),
        ("queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "a" * 32 + ":x", None),
        ("queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "a" * 32 + ":01", None),
        ("queue:snapshot-chunk:v2:" + "b" * 64 + ":" + "a" * 32 + ":4096", None),
    ],
)
def test_current_chunk_key_parser_enforces_canonical_shape(
    candidate: str, expected: tuple[str, int] | None
) -> None:
    prefix = "queue:snapshot-chunk:v2:" + "b" * 64 + ":"
    assert SnapshotRepository._parse_current_chunk_key(candidate, prefix) == expected


def test_current_chunk_key_parser_rejects_unconvertible_digit_index() -> None:
    prefix = "queue:snapshot-chunk:v2:" + "b" * 64 + ":"
    candidate = prefix + "a" * 32 + ":" + "9" * 1000
    previous_limit = sys.get_int_max_str_digits()
    sys.set_int_max_str_digits(640)
    try:
        assert SnapshotRepository._parse_current_chunk_key(candidate, prefix) is None
    finally:
        sys.set_int_max_str_digits(previous_limit)


@pytest.mark.parametrize(
    "limits",
    [
        {"max_generations": 0},
        {"max_generations": -1},
        {"max_generations": True},
        {"max_deletions": 0},
        {"max_deletions": False},
    ],
)
def test_gc_rejects_invalid_maintenance_limits(limits: dict[str, object]) -> None:
    storage = MagicMock()
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=4)

    with pytest.raises(ValueError, match="positive integers"):
        repository.gc(_SNAPSHOT_KEY, quiescent=True, **limits)

    storage.delete.assert_not_called()
    storage.retrieve.assert_not_called()


class _MemorySnapshotStorage:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}
        self.deleted: list[str] = []

    def retrieve(self, key: str) -> object:
        return self.values.get(key)

    def store(self, key: str, data: bytes) -> None:
        self.values[key] = data

    def delete(self, key: str) -> bool:
        self.deleted.append(key)
        return self.values.pop(key, None) is not None

    def list_storage_keys(self, prefix: str = "", *, limit: int = 1000) -> list[str]:
        return [key for key in self.values if key.startswith(prefix)][:limit]


class _ProbeFailingSnapshotStorage(_MemorySnapshotStorage):
    @property
    def list_storage_keys(self) -> object:
        raise RuntimeError("listing capability probe exploded")


def test_gc_listing_capability_probe_failure_fails_closed() -> None:
    storage = _ProbeFailingSnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=4)
    repository.commit(_SNAPSHOT_KEY, b"state")

    with pytest.raises(SnapshotRepositoryError, match="unavailable"):
        repository.gc(_SNAPSHOT_KEY, quiescent=True)

    assert storage.deleted == []


def test_gc_honors_max_deletions_budget_and_preserves_current_state() -> None:
    storage = _MemorySnapshotStorage()
    repository = SnapshotRepository(storage, max_bytes=32, chunk_bytes=4)
    repository.commit(_SNAPSHOT_KEY, b"aaaa")
    old_keys = {key for key in storage.values if key != _SNAPSHOT_KEY}
    repository.commit(_SNAPSHOT_KEY, b"bbbb")
    old_keys |= {
        key
        for key in storage.values
        if key != _SNAPSHOT_KEY and key.endswith(":0") and key not in old_keys
    }
    repository.commit(_SNAPSHOT_KEY, b"cccc")

    assert len(old_keys) == 2
    assert repository.gc(_SNAPSHOT_KEY, quiescent=True, max_deletions=1) == 1
    remaining_old = [key for key in old_keys if key in storage.values]
    assert len(remaining_old) == 1
    assert repository.read(_SNAPSHOT_KEY).state == b"cccc"


class _PublicationFailingRepository(SnapshotRepository):
    intercept_readers = False

    def __setattr__(self, name: str, value: object) -> None:
        if name == "_active_readers" and self.__dict__.get("intercept_readers"):
            object.__setattr__(self, "intercept_readers", False)
            raise RuntimeError("lease publication interrupted")
        object.__setattr__(self, name, value)


def test_counted_lease_release_reconciles_interrupted_publication() -> None:
    repository = _PublicationFailingRepository(MagicMock(), max_bytes=32, chunk_bytes=4)

    with pytest.raises(RuntimeError, match="lease publication interrupted"):
        with repository._reader_lease():
            with repository._reader_lease():
                repository.intercept_readers = True

    assert repository._active_readers == 0
    assert repository._reader_threads == {}
    with repository._maintenance_lease():
        pass
    assert repository._maintenance_active is False


# ---------------------------------------------------------------------------
# Strategy durability/name contracts and wire-codec recovery
# ---------------------------------------------------------------------------


def test_legacy_v1_warning_logging_failure_does_not_change_physical_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    warning_calls: list[tuple[object, ...]] = []

    def _broken_warning(*args: object, **kwargs: object) -> None:
        del kwargs
        warning_calls.append(args)
        raise RuntimeError("logging sink is broken")

    monkeypatch.setattr(names_module, "_legacy_generation_noop_warned", False)
    monkeypatch.setattr(names_module.logger, "warning", _broken_warning)
    manager = SimpleNamespace(backend_type="sqs")

    first = names_module.physical_strategy_queue_name(
        manager,
        queue_name="jobs",
        namespace="worker",
        discriminator="w1",
        legacy_name="jobs:w1",
        name_generation="legacy_v1",
    )
    second = names_module.physical_strategy_queue_name(
        manager,
        queue_name="jobs",
        namespace="worker",
        discriminator="w1",
        legacy_name="jobs:w1",
        name_generation="legacy_v1",
    )

    expected = names_module.strategy_queue_name(
        "jobs", namespace="worker", discriminator="w1"
    )
    assert first == second == expected
    assert len(warning_calls) == 1


def test_throttle_prepared_push_routes_to_backend_and_ignores_delay(
    mock_connection_manager: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    strategy = ThrottleQueueStrategy(mock_connection_manager, min_interval=5.0)
    captured: dict[str, object] = {}

    def _fake_push(
        queue_name: str,
        item: bytes,
        *,
        priority: float = 0.0,
        require_durable: bool = False,
    ) -> bool:
        captured.update(
            queue_name=queue_name,
            item=item,
            priority=priority,
            require_durable=require_durable,
        )
        return True

    monkeypatch.setattr(strategy, "_push_backend_prepared", _fake_push)
    prepared = strategy._prepare_push("jobs", priority=2.5, delay=9.0, source="delayed")

    assert strategy.is_push_durable(delay=30.0, source="delayed") is True
    assert prepared.backend_route is True
    assert prepared.commit(b"payload", require_durable=True) is True
    assert captured == {
        "queue_name": "jobs",
        "item": b"payload",
        "priority": 2.5,
        "require_durable": True,
    }


class _OverflowInt(int):
    def __float__(self) -> float:
        raise OverflowError("too large")


def test_throttle_zero_interval_ack_delegates_and_overflow_is_rejected(
    mock_connection_manager: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    strategy = ThrottleQueueStrategy(mock_connection_manager, min_interval=0.0)
    calls: list[tuple[str, float]] = []

    def _fake_ack_pop(queue_name: str, timeout: float) -> tuple[bytes, str]:
        calls.append((queue_name, timeout))
        return b"payload", "token-1"

    monkeypatch.setattr(strategy, "_pop_backend_with_ack", _fake_ack_pop)
    assert strategy.pop_with_ack("jobs", timeout=1.5) == (b"payload", "token-1")
    assert calls == [("jobs", 1.5)]

    with pytest.raises(ValueError, match="must be finite"):
        ThrottleQueueStrategy(mock_connection_manager, min_interval=_OverflowInt(5))


def test_delay_push_durability_reflects_effective_delay(
    mock_connection_manager: Any,
) -> None:
    immediate = DelayQueueStrategy(mock_connection_manager)
    assert immediate.is_push_durable(delay=0.0, source="default") is True
    assert immediate.is_push_durable(delay=5.0, source="delayed") is False

    held_by_default = DelayQueueStrategy(mock_connection_manager, default_delay=5.0)
    assert held_by_default.is_push_durable(delay=0.0, source="default") is False
    assert held_by_default.is_push_durable(delay=5.0, source="delayed") is False


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param(
            b'{"__scrapy_extension_json_type__":"bytes","data":"%%%"}',
            id="invalid-bytes-base64",
        ),
        pytest.param(
            b'{"__scrapy_extension_json_type__":"date","data":"not-a-date"}',
            id="invalid-date-iso",
        ),
        pytest.param(
            b'{"__scrapy_extension_json_type__":"dict","data":[["only-key"]]}',
            id="malformed-escaped-dict",
        ),
    ],
)
def test_deserialize_keeps_corrupt_escaped_markers_as_plain_dicts(
    payload: bytes,
) -> None:
    assert JSONSerializer().deserialize(payload) == json.loads(payload)


def test_current_thread_is_reactor_thread_distinguishes_idle_and_io_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        reactor_module, "_reactor", lambda: SimpleNamespace(running=False)
    )
    monkeypatch.setattr(threadable, "isInIOThread", lambda: True)
    assert reactor_module.current_thread_is_reactor_thread() is False

    monkeypatch.setattr(
        reactor_module, "_reactor", lambda: SimpleNamespace(running=True)
    )
    assert reactor_module.current_thread_is_reactor_thread() is True
    monkeypatch.setattr(threadable, "isInIOThread", lambda: False)
    assert reactor_module.current_thread_is_reactor_thread() is False
