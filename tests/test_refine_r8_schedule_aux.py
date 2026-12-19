"""Round-8 schedule auxiliary-module refinement regressions.

Covers the lifecycle flatten helper (shutdown/close transitions), validated
queue-component configuration resolution, and dupefilter lifecycle/protocol
compatibility helpers.
"""

from __future__ import annotations

from collections import UserDict
from types import SimpleNamespace
from typing import Any

import pytest
from scrapy.http import Request
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure as TwistedFailure

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.queue.snapshot import (
    MAX_SNAPSHOT_CHUNK_BYTES,
    MAX_SNAPSHOT_CHUNKS,
)
from scrapy_extension.queue.strategies.factory import QueueStrategyType
from scrapy_extension.schedule._dupefilter_compat import (
    _atomic_dupefilter_methods,
    _backend_dupefilter_lifecycle,
    _call_dupefilter_open,
    _static_declaration_rank,
)
from scrapy_extension.schedule._lifecycle import _chain_lifecycle_result
from scrapy_extension.schedule._queue_config import _QueueComponentConfig


class _Settings:
    """Minimal Scrapy-Settings-like source with strict get semantics."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    def get(self, key: str, default: Any = None) -> Any:
        return self._values.get(key, default)

    def getbool(self, key: str, default: bool = False) -> bool:
        del key
        return default


def _queue_config(
    values: dict[str, Any],
    *,
    spider_name: str | None = "spider-a",
    runtime: bool = False,
) -> _QueueComponentConfig:
    settings = _Settings(values)
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name=spider_name)
    config = config.with_strategy_settings(settings)
    if runtime:
        config = config.with_runtime_settings(settings)
    return config


class _HostileStr(str):
    """A str subclass whose protocol methods must never be dispatched."""

    calls = 0

    def __new__(cls, value: str) -> _HostileStr:
        return str.__new__(cls, value)

    def _record(self, name: str) -> None:
        type(self).calls += 1
        raise AssertionError(f"{name} must not be invoked")

    def __hash__(self) -> int:
        self._record("hash")
        return 0

    def __eq__(self, other: object) -> bool:
        self._record("eq")
        return False

    def strip(self, *args: object) -> str:
        self._record("strip")
        return ""

    def split(self, *args: object, **kwargs: object) -> list[str]:
        self._record("split")
        return []

    def __contains__(self, item: object) -> bool:
        self._record("contains")
        return False

    def __str__(self) -> str:
        self._record("str")
        return ""

    def __repr__(self) -> str:
        self._record("repr")
        return ""


@pytest.fixture(autouse=True)
def _reset_hostile_calls() -> Any:
    _HostileStr.calls = 0
    yield
    _HostileStr.calls = 0


# ---------------------------------------------------------------------------
# _call_dupefilter_open compatibility
# ---------------------------------------------------------------------------


def test_dupefilter_open_kwargs_only_hook_is_not_given_positional_spider() -> None:
    class KwargsOnlyDupeFilter:
        def __init__(self) -> None:
            self.calls: list[dict[str, Any]] = []

        def open(self, **kwargs: Any) -> str:
            self.calls.append(kwargs)
            return "opened"

    dupefilter = KwargsOnlyDupeFilter()
    spider = SimpleNamespace(name="spider-a")

    assert _call_dupefilter_open(dupefilter, spider) == "opened"
    assert dupefilter.calls == [{}]


def test_dupefilter_open_positional_compatibility_matrix() -> None:
    spider = SimpleNamespace(name="spider-a")

    class Variadic:
        def __init__(self) -> None:
            self.args: tuple[Any, ...] = ()

        def open(self, *args: Any) -> None:
            self.args = args

    variadic = Variadic()
    _call_dupefilter_open(variadic, spider)
    assert variadic.args == (spider,)

    class Required:
        def __init__(self) -> None:
            self.arg: Any = None

        def open(self, spider_arg: Any) -> None:
            self.arg = spider_arg

    required = Required()
    _call_dupefilter_open(required, spider)
    assert required.arg is spider

    class OptionalOnly:
        def __init__(self) -> None:
            self.called = False

        def open(self, spider_arg: Any = None) -> None:
            del spider_arg
            self.called = True

    optional = OptionalOnly()
    _call_dupefilter_open(optional, spider)
    assert optional.called is True

    class VariadicWithOptional:
        def __init__(self) -> None:
            self.args: tuple[Any, ...] = ()

        def open(self, *args: Any, **kwargs: Any) -> None:
            del kwargs
            self.args = args

    mixed = VariadicWithOptional()
    _call_dupefilter_open(mixed, spider)
    assert mixed.args == (spider,)


# ---------------------------------------------------------------------------
# _backend_dupefilter_lifecycle identity and class-spoof safety
# ---------------------------------------------------------------------------


def test_backend_dupefilter_lifecycle_rejects_spoofed_class() -> None:
    class Spoof:
        @property
        def __class__(self) -> type[BackendDupeFilter]:
            return BackendDupeFilter

    assert isinstance(Spoof(), BackendDupeFilter)
    assert _backend_dupefilter_lifecycle(Spoof()) is None


def test_backend_dupefilter_lifecycle_handles_subclass_and_close_override() -> None:
    base_filter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
    )
    lifecycle = _backend_dupefilter_lifecycle(base_filter)
    assert lifecycle is not None
    assert lifecycle.uses_release_hook is True

    class DirectCloseSubclass(BackendDupeFilter):
        def close(self, reason: str) -> Deferred[None] | None:
            del reason
            return None

    subclass = DirectCloseSubclass(
        None,
        membership_filter=MemoryMembershipFilter(),
    )
    override = _backend_dupefilter_lifecycle(subclass)
    assert override is not None
    assert override.uses_release_hook is False


# ---------------------------------------------------------------------------
# Transactional dupefilter protocol resolution
# ---------------------------------------------------------------------------


class _AtomicProtocol:
    def request_seen(self, request: Request) -> bool:
        del request
        return False

    def request_seen_with_reservation(self, request: Request, owner: object) -> object:
        del request
        owner_token = SimpleNamespace(seen=False, reservation=None, observational=False)
        del owner_token
        return SimpleNamespace(seen=False, reservation=None, observational=False)

    def commit_reservation(self, reservation: object) -> None:
        del reservation

    def rollback_reservation(self, reservation: object) -> None:
        del reservation

    def rollback_reservation_intent(self, owner: object) -> None:
        del owner


def test_atomic_dupefilter_rejects_slot_shadows_without_raising() -> None:
    class RequiredSlotShadow(_AtomicProtocol):
        __slots__ = ("commit_reservation",)

    shadowed = RequiredSlotShadow()
    shadowed.commit_reservation = lambda reservation: None  # type: ignore[method-assign]
    assert _atomic_dupefilter_methods(shadowed) is None

    class RequestSeenSlotShadow(_AtomicProtocol):
        __slots__ = ("request_seen",)

    request_seen_shadowed = RequestSeenSlotShadow()
    request_seen_shadowed.request_seen = lambda request: True  # type: ignore[method-assign]
    assert _atomic_dupefilter_methods(request_seen_shadowed) is None

    class OptionalSlotUnset(_AtomicProtocol):
        __slots__ = ("commit_volatile_reservation",)

    # An unassigned optional slot must not trigger AttributeError during
    # resolution; per-instance slot declarations fail closed as a whole.
    assert _atomic_dupefilter_methods(OptionalSlotUnset()) is None


def test_atomic_dupefilter_rejects_property_without_calling_getter() -> None:
    getter_calls = 0

    class PropertyProtocol(_AtomicProtocol):
        @property
        def request_seen_with_reservation(self) -> Any:
            nonlocal getter_calls
            getter_calls += 1
            raise AssertionError("property getter must not run")

    assert _atomic_dupefilter_methods(PropertyProtocol()) is None
    assert getter_calls == 0


def test_atomic_dupefilter_descriptor_failure_falls_back_to_legacy() -> None:
    class RaisingDescriptor:
        def __get__(self, instance: object, owner: type | None = None) -> Any:
            del instance, owner
            raise RuntimeError("descriptor failure")

    class DescriptorProtocol(_AtomicProtocol):
        request_seen_with_reservation = RaisingDescriptor()

    assert _atomic_dupefilter_methods(DescriptorProtocol()) is None


def test_atomic_dupefilter_rejects_non_dict_instance_namespace() -> None:
    class NonDictNamespace(_AtomicProtocol):
        @property
        def __dict__(self) -> Any:
            return UserDict({"request_seen": lambda request: True})

    assert _atomic_dupefilter_methods(NonDictNamespace()) is None


def test_atomic_dupefilter_still_resolves_coherent_class_protocol() -> None:
    methods = _atomic_dupefilter_methods(_AtomicProtocol())
    assert methods is not None
    atomic, commit, volatile, rollback, intent = methods
    assert callable(atomic)
    assert callable(commit)
    assert volatile is None
    assert callable(rollback)
    assert callable(intent)


# ---------------------------------------------------------------------------
# Queue configuration exact-type validation and error classification
# ---------------------------------------------------------------------------


def test_ring_buffer_policy_rejects_hostile_object_without_equality() -> None:
    class HostilePolicy:
        calls = 0

        def __eq__(self, other: object) -> bool:
            type(self).calls += 1
            raise AssertionError("eq must not be invoked")

        def __hash__(self) -> int:
            type(self).calls += 1
            raise AssertionError("hash must not be invoked")

    policy = HostilePolicy()
    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": "delay",
            "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY": policy,
        }
    )

    with pytest.raises(ConfigurationError) as exc_info:
        _QueueComponentConfig.from_early_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY"
    assert HostilePolicy.calls == 0


def test_ring_buffer_policy_rejects_hostile_str_subclass() -> None:
    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": "delay",
            "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY": _HostileStr("reject"),
        }
    )

    with pytest.raises(ConfigurationError) as exc_info:
        _QueueComponentConfig.from_early_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY"
    assert _HostileStr.calls == 0


def test_ring_buffer_block_gate_recognizes_exact_enum_strategy() -> None:
    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": QueueStrategyType.RING_BUFFER,
            "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY": "block",
        }
    )

    with pytest.raises(ConfigurationError) as exc_info:
        _QueueComponentConfig.from_early_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY"


def test_invalid_strategy_message_is_static_and_unchained() -> None:
    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": "not-a-strategy",
            "SCRAPY_QUEUE_KEY": "queue",
        }
    )
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name=None)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_strategy_settings(settings)

    error = exc_info.value
    assert error.setting_name == "SCRAPY_QUEUE_STRATEGY"
    assert error.setting_value == "not-a-strategy"
    assert str(error).startswith("Invalid SCRAPY_QUEUE_STRATEGY. Valid:")
    assert "not-a-strategy" not in str(error)
    assert error.__cause__ is None
    assert error.__context__ is None


def test_hostile_strategy_object_is_rejected_without_protocol_dispatch() -> None:
    class HostileStrategy:
        calls = 0

        def __eq__(self, other: object) -> bool:
            type(self).calls += 1
            raise AssertionError("eq must not be invoked")

        def __hash__(self) -> int:
            type(self).calls += 1
            raise AssertionError("hash must not be invoked")

        def __repr__(self) -> str:
            type(self).calls += 1
            raise AssertionError("repr must not be invoked")

        def __str__(self) -> str:
            type(self).calls += 1
            raise AssertionError("str must not be invoked")

    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": HostileStrategy(),
            "SCRAPY_QUEUE_KEY": "queue",
        }
    )
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name=None)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_strategy_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_STRATEGY"
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert HostileStrategy.calls == 0


def test_strategy_enum_value_remains_supported() -> None:
    settings = _Settings(
        {
            "SCRAPY_QUEUE_STRATEGY": QueueStrategyType.DELAY,
            "SCRAPY_QUEUE_KEY": "queue",
        }
    )
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name=None)
    config = config.with_strategy_settings(settings)

    assert config.strategy_type is QueueStrategyType.DELAY


@pytest.mark.parametrize(
    ("setting_name", "strategy", "expected_message_part"),
    [
        (
            "SCRAPY_QUEUE_NAME_GENERATION",
            "delay",
            "SCRAPY_QUEUE_NAME_GENERATION must be one of 'v2' or 'legacy_v1'.",
        ),
        (
            "SCRAPY_QUEUE_WORKER_ID",
            "delay",
            "SCRAPY_QUEUE_WORKER_ID must be a non-empty string or unset.",
        ),
        (
            "SCRAPY_QUEUE_PEER_IDS",
            "work_stealing",
            "SCRAPY_QUEUE_PEER_IDS must be a comma-separated string, list, or tuple.",
        ),
        (
            "SCRAPY_QUEUE_KEY",
            "delay",
            "SCRAPY_QUEUE_KEY must be a string.",
        ),
    ],
)
def test_hostile_str_settings_reject_without_str_protocol_dispatch(
    setting_name: str,
    strategy: str,
    expected_message_part: str,
) -> None:
    values: dict[str, Any] = {
        "SCRAPY_QUEUE_STRATEGY": strategy,
        setting_name: _HostileStr("acme"),
    }
    if setting_name == "SCRAPY_QUEUE_KEY":
        values.pop("SCRAPY_QUEUE_KEY")
        values["SCRAPY_QUEUE_KEY"] = _HostileStr("queue")

    with pytest.raises(ConfigurationError) as exc_info:
        _queue_config(values, spider_name="spider-a", runtime=False)

    assert exc_info.value.setting_name == setting_name
    assert expected_message_part in str(exc_info.value)
    assert _HostileStr.calls == 0


def test_hostile_peer_container_and_entry_rejected_without_iteration() -> None:
    class HostileList(list[Any]):
        calls = 0

        def __iter__(self) -> Any:
            type(self).calls += 1
            raise AssertionError("iteration must not run")

    class HostileTuple(tuple[Any, ...]):
        calls = 0

        def __iter__(self) -> Any:
            type(self).calls += 1
            raise AssertionError("iteration must not run")

    values = {
        "SCRAPY_QUEUE_STRATEGY": "work_stealing",
        "SCRAPY_QUEUE_PEER_IDS": HostileList(["worker-b"]),
    }
    with pytest.raises(ConfigurationError) as exc_info:
        _queue_config(values)
    assert exc_info.value.setting_name == "SCRAPY_QUEUE_PEER_IDS"
    assert HostileList.calls == 0

    values["SCRAPY_QUEUE_PEER_IDS"] = HostileTuple(("worker-b",))
    with pytest.raises(ConfigurationError) as exc_info:
        _queue_config(values)
    assert exc_info.value.setting_name == "SCRAPY_QUEUE_PEER_IDS"
    assert HostileTuple.calls == 0

    values["SCRAPY_QUEUE_PEER_IDS"] = ["worker-b", _HostileStr("worker-c")]
    with pytest.raises(ConfigurationError) as exc_info:
        _queue_config(values)
    assert exc_info.value.setting_name == "SCRAPY_QUEUE_PEER_IDS"
    assert _HostileStr.calls == 0


def test_project_name_validation_precedes_truthiness_dispatch() -> None:
    class HostileProject:
        calls = 0

        def __bool__(self) -> bool:
            type(self).calls += 1
            raise AssertionError("truthiness must not run")

        def __eq__(self, other: object) -> bool:
            type(self).calls += 1
            raise AssertionError("equality must not run")

    settings = _Settings({"SCRAPY_QUEUE_KEY": "queue:{project}:{spider}"})
    config = _QueueComponentConfig.from_early_settings(settings)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_queue_key(
            settings, spider_name="spider-a", project_name=HostileProject()
        )  # type: ignore[arg-type]

    assert exc_info.value.setting_name == "project_name"
    assert HostileProject.calls == 0


def test_snapshot_owner_hostile_str_rejected_before_key_validation() -> None:
    values = {
        "SCRAPY_QUEUE_STRATEGY": "delay",
        "SCRAPY_QUEUE_SNAPSHOT_OWNER": _HostileStr("owner-a"),
    }
    settings = _Settings(values)
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name="spider-a")
    config = config.with_strategy_settings(settings)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_runtime_settings(settings)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_SNAPSHOT_OWNER"
    assert "must be a non-empty string or unset" in str(exc_info.value)
    assert _HostileStr.calls == 0


def test_snapshot_max_bytes_cap_is_attributed_to_source_setting() -> None:
    max_cap = MAX_SNAPSHOT_CHUNK_BYTES * MAX_SNAPSHOT_CHUNKS
    oversized = max_cap + 1
    values = {
        "SCRAPY_QUEUE_STRATEGY": "delay",
        "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES": oversized,
    }

    with pytest.raises(ConfigurationError) as exc_info:
        _queue_config(values, runtime=True)

    assert exc_info.value.setting_name == "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES"
    assert exc_info.value.setting_value == oversized
    assert str(max_cap) in str(exc_info.value)

    at_cap = _queue_config(
        {
            "SCRAPY_QUEUE_STRATEGY": "delay",
            "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES": max_cap,
        },
        runtime=True,
    )
    assert at_cap.queue_snapshot_max_bytes == max_cap
    assert at_cap.queue_snapshot_chunk_bytes == MAX_SNAPSHOT_CHUNK_BYTES


def test_static_declaration_rank_rejects_instance_shadow_and_descriptors() -> None:
    class QueueProtocol:
        def _consume_post_commit_push(self) -> bool:
            return True

    instance = QueueProtocol()
    assert _static_declaration_rank(instance, "_consume_post_commit_push") == 0

    instance._consume_post_commit_push = lambda: False  # type: ignore[method-assign]
    assert _static_declaration_rank(instance, "_consume_post_commit_push") is None

    class PropertyProtocol:
        @property
        def _consume_post_commit_push(self) -> Any:
            raise AssertionError("property getter must not run")

    assert (
        _static_declaration_rank(PropertyProtocol(), "_consume_post_commit_push")
        is None
    )

    class SlotProtocol:
        __slots__ = ("_consume_post_commit_push",)

    assert _static_declaration_rank(SlotProtocol(), "_consume_post_commit_push") is None


# ---------------------------------------------------------------------------
# _chain_lifecycle_result close-transition failure isolation
# ---------------------------------------------------------------------------


def test_lifecycle_chain_runs_continuation_when_preserve_hook_raises() -> None:
    source: Deferred[Any] = Deferred()
    continuation_calls: list[Any] = []

    def broken_preserve() -> Any:
        raise RuntimeError("preserve hook failed")

    chained = _chain_lifecycle_result(
        source,
        lambda value: continuation_calls.append(value) or None,
        preserve_failure=broken_preserve,
    )
    failures: list[BaseException] = []
    chained.addErrback(lambda failure: failures.append(failure.value) or None)

    source.callback("opened")

    assert continuation_calls == ["opened"]
    assert len(failures) == 1
    assert isinstance(failures[0], RuntimeError)
    assert str(failures[0]) == "preserve hook failed"


def test_lifecycle_chain_preserves_source_failure_when_preserve_hook_raises() -> None:
    source: Deferred[Any] = Deferred()
    continuation_calls: list[Any] = []

    def broken_preserve() -> Any:
        raise KeyboardInterrupt("preserve interrupted")

    chained = _chain_lifecycle_result(
        source,
        lambda value: continuation_calls.append(value) or None,
        preserve_failure=broken_preserve,
    )
    failures: list[BaseException] = []
    chained.addErrback(lambda failure: failures.append(failure.value) or None)

    source.errback(RuntimeError("opening failed"))

    assert len(continuation_calls) == 1
    assert len(failures) == 1
    assert str(failures[0]) == "opening failed"


def test_lifecycle_chain_settles_when_continuation_and_preserve_fail() -> None:
    source: Deferred[Any] = Deferred()
    chained = _chain_lifecycle_result(
        source,
        lambda _value: (_ for _ in ()).throw(RuntimeError("continuation failed")),
        preserve_failure=lambda: TwistedFailure(RuntimeError("preserved failure")),
    )
    failures: list[BaseException] = []
    chained.addErrback(lambda failure: failures.append(failure.value) or None)

    source.callback(None)

    assert len(failures) == 1
    assert str(failures[0]) == "preserved failure"
