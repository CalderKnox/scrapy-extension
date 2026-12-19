"""Round-9 adversarial security audit tests.

These tests probe public and semi-public error paths for residual credential
retention and hostile-input leaks across exception objects, exception chains,
traceback frame locals, ``args``/``__dict__``, formatted tracebacks, monitor
stats, and log records.

Passing tests pin boundaries that are already clean. Formerly xfailed tests
now serve as strict regressions for defects fixed during round-9 integration.
"""

from __future__ import annotations

import logging
import traceback
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import SecretStr, ValidationError
from scrapy.http import Request
from scrapy.settings import Settings as ScrapySettings
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure

from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.backends.circuit_breaker import CircuitBreaker
from scrapy_extension.backends.connectors import ConnectionManager
from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.bloom_filter import BloomMembershipFilter
from scrapy_extension.dupefilter.filters.cuckoo_filter import CuckooMembershipFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
    SerializationError,
    StorageError,
    control_exception_traceback_boundary,
)
from scrapy_extension.monitor import NullMonitor, ScrapyStatsMonitor
from scrapy_extension.pipeline.pipeline import BackendPipeline
from scrapy_extension.queue.queue import BackendQueue
from scrapy_extension.queue.strategies.base import QueueStrategy
from scrapy_extension.queue.strategies.delay import DelayQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.throttle import ThrottleQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.schedule.scheduler import BackendScheduler
from scrapy_extension.settings import Settings
from scrapy_extension.storage.strategies.batched import BatchedStorageStrategy
from scrapy_extension.storage.strategies.factory import create_storage_strategy
from scrapy_extension.utils import reactor as reactor_module
from scrapy_extension.utils._config import (
    get_bool_setting,
    parse_bool_setting,
    parse_float_setting,
    parse_int_setting,
)
from scrapy_extension.utils.identity import resolve_identity_template
from scrapy_extension.utils.reactor import defer_to_thread_ordered

pytestmark = pytest.mark.unit

# Credential-shaped AWS access-key id: recognised by the exception redaction
# regexes, so any surviving copy is unambiguously a redaction gap.
_MARKER = "AKIAABCDEFGHIJKLMNOP"
_PACKAGE_SOURCE_MARKER = "/src/scrapy_extension/"


def _base_attr(error: BaseException, name: str) -> Any:
    """Read a BaseException slot through the base descriptor."""
    try:
        descriptor = BaseException.__dict__[name]
        return descriptor.__get__(error, BaseException)
    except BaseException:
        return None


def _graph_contains(
    root: object,
    marker: str,
    *,
    seen: set[int] | None = None,
    depth: int = 0,
) -> bool:
    """Walk exact built-in containers/exception state without protocol dispatch."""
    if seen is None:
        seen = set()
    if depth > 12:
        return False
    value_id = id(root)
    if value_id in seen:
        return False
    seen.add(value_id)
    value_type = type(root)
    if value_type is str:
        return marker in root
    if value_type is bytes or value_type is bytearray:
        return marker.encode("utf-8") in bytes(root)
    if value_type is dict:
        return any(
            _graph_contains(key, marker, seen=seen, depth=depth + 1)
            or _graph_contains(value, marker, seen=seen, depth=depth + 1)
            for key, value in root.items()
        )
    if value_type in (list, tuple, set, frozenset):
        return any(
            _graph_contains(item, marker, seen=seen, depth=depth + 1) for item in root
        )
    if value_type is SecretStr:
        return marker in root.get_secret_value()
    if value_type.__name__ == "SecretBytes" and hasattr(root, "get_secret_value"):
        raw = root.get_secret_value()
        return isinstance(raw, bytes) and marker.encode("utf-8") in raw
    if issubclass(value_type, BaseException):
        for name in ("args", "__dict__", "__cause__", "__context__", "__notes__"):
            candidate = _base_attr(root, name)
            if candidate is not None and _graph_contains(
                candidate, marker, seen=seen, depth=depth + 1
            ):
                return True
        return False
    return False


def _exception_chain(error: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    seen: set[int] = set()
    pending: list[BaseException] = [error]
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        chain.append(current)
        for name in ("__cause__", "__context__"):
            related = _base_attr(current, name)
            if isinstance(related, BaseException):
                pending.append(related)
    return chain


def _package_frame_leaks(
    error: BaseException,
    marker: str,
) -> list[tuple[str, list[str]]]:
    """Return package frames whose locals retain ``marker`` up the chain."""
    leaks: list[tuple[str, list[str]]] = []
    for current in _exception_chain(error):
        trace = _base_attr(current, "__traceback__")
        while trace is not None:
            frame = trace.tb_frame
            if _PACKAGE_SOURCE_MARKER in frame.f_code.co_filename:
                try:
                    rendered = repr(frame.f_locals)
                except BaseException:
                    rendered = ""
                names = [
                    name
                    for name, value in frame.f_locals.items()
                    if marker in rendered or _graph_contains(value, marker)
                ]
                if names:
                    leaks.append((frame.f_code.co_name, names))
            trace = trace.tb_next
    return leaks


def _assert_public_error_clean(
    error: BaseException,
    marker: str,
    *,
    expect_no_chain: bool = True,
) -> None:
    """Assert no public exception surface retains ``marker``."""
    for current in _exception_chain(error):
        assert marker not in str(current)
        assert marker not in repr(current)
        assert marker not in repr(_base_attr(current, "args"))
        assert marker not in repr(_base_attr(current, "__dict__"))
        assert not _graph_contains(current, marker)
        if isinstance(current, ValidationError):
            assert marker not in repr(current.errors())
            assert marker not in current.json()
    assert marker not in "".join(traceback.format_exception(error))
    if expect_no_chain:
        assert error.__cause__ is None
        assert error.__context__ is None
    assert _package_frame_leaks(error, marker) == []


class _HostileProtocol:
    """An object whose protocol methods record and explode with the marker."""

    def __init__(self, marker: str) -> None:
        self.marker = marker
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise RuntimeError(f"{self.marker}:{name}")

    @property
    def __class__(self) -> type[object]:
        return self._explode("__class__")

    def __repr__(self) -> str:
        return self._explode("__repr__")

    def __str__(self) -> str:
        return self._explode("__str__")

    def __eq__(self, other: object) -> bool:
        del other
        return self._explode("__eq__")

    def __hash__(self) -> int:
        return self._explode("__hash__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __getattr__(self, name: str) -> Any:
        return self._explode(f"__getattr__:{name}")

    def __float__(self) -> float:
        return self._explode("__float__")


class _HostileMeta(type):
    """Metaclass whose ``__name__`` probe explodes with the marker."""

    @property
    def __name__(cls) -> str:
        raise RuntimeError(f"metaclass-name:{_MARKER}")

    def __eq__(cls, other: object) -> bool:
        del other
        raise RuntimeError(f"metaclass-eq:{_MARKER}")

    def __hash__(cls) -> int:
        raise RuntimeError(f"metaclass-hash:{_MARKER}")


class _HostileNamed(metaclass=_HostileMeta):
    pass


class _HostileRepr:
    """Object that echoes the marker only from ``__repr__``."""

    def __init__(self, marker: str = _MARKER) -> None:
        self.marker = marker
        self.repr_calls = 0

    def __repr__(self) -> str:
        self.repr_calls += 1
        return self.marker


class _HostileFloat(float):
    """A float whose repr is marker-shaped (used for NaN validation paths)."""

    def __repr__(self) -> str:
        return _MARKER


class _RecordingStats:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}

    def inc_value(self, key: str, count: int = 1, start: int = 0) -> None:
        value = self.values.get(key, start)
        self.values[key] = int(value) + count  # type: ignore[arg-type]

    def set_value(self, key: str, value: object) -> None:
        self.values[key] = value


class _ExplodingStats:
    def inc_value(self, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError(_MARKER)

    def set_value(self, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError(_MARKER)


def _settings(**values: object) -> ScrapySettings:
    settings = ScrapySettings()
    for key, value in values.items():
        settings.set(key, value)
    return settings


# ---------------------------------------------------------------------------
# Passing regression guards: already-clean adversarial boundaries
# ---------------------------------------------------------------------------


def test_exception_graphs_redact_cyclic_sensitive_containers() -> None:
    marker = _MARKER
    cyclic: list[object] = [marker]
    cyclic.append(cyclic)
    shared = [
        {"password": cyclic, "nested": [SecretStr(marker), {"ordinary": "value"}]},
        cyclic,
    ]
    hostile = _HostileProtocol(marker)

    errors = [
        ConfigurationError(f"password={marker}", setting_value=shared),
        QueueError(f"token: {marker}", queue_name=shared),
        StorageError(f"secret_key={marker}", operation="store", key=shared),
        SerializationError(f"api_key={marker}", data=shared, serializer="json"),
        BackendConnectionError(f"Bearer {marker}", backend_type=shared),
        ConfigurationError("failed", setting_value=hostile),
        QueueError("failed", queue_name=hostile),
        StorageError("failed", operation=hostile, key=hostile),
        SerializationError("failed", data=hostile, serializer=hostile),
        BackendConnectionError("failed", backend_type=hostile),
    ]

    assert hostile.calls == []
    for error in errors:
        _assert_public_error_clean(error, marker)


def test_exception_mapping_keys_do_not_retain_credential_marker() -> None:
    marker = _MARKER
    configuration = ConfigurationError("failed", setting_value={marker: "value"})
    serialization = SerializationError("failed", data={marker: "value"})

    _assert_public_error_clean(configuration, marker)
    _assert_public_error_clean(serialization, marker)


def test_cyclic_and_hostile_json_payloads_fail_closed() -> None:
    marker = _MARKER
    serializer = JSONSerializer()
    cyclic: list[object] = []
    cyclic.append(cyclic)
    cyclic.append(SecretStr(marker))
    deep: object = SecretStr(marker)
    for _ in range(1500):
        deep = [deep]
    payloads = [
        cyclic,
        deep,
        [object(), SecretStr(marker)],
        [float("nan"), SecretStr(marker)],
        {SecretStr(marker): "value"},
    ]
    for payload in payloads:
        with pytest.raises((TypeError, ValueError)) as exc_info:
            serializer.serialize(payload)
        _assert_public_error_clean(exc_info.value, marker)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: Settings(retry_attempts=_MARKER),
        lambda: Settings.model_validate({"retry_attempts": _MARKER}),
        lambda: Settings.model_validate({"retry_delay": _MARKER}),
        lambda: Settings.model_validate_strings({"retry_attempts": _MARKER}),
        lambda: Settings.model_validate_json('{"retry_delay": "' + _MARKER + '"}'),
        lambda: Settings.model_validate_json('{"retry_attempts": "' + _MARKER + '"}'),
    ],
    ids=[
        "init",
        "validate-int",
        "validate-float",
        "validate-strings",
        "validate-json-float",
        "validate-json-int",
    ],
)
def test_settings_entry_points_release_rejected_marker(
    factory: Callable[[], object],
) -> None:
    with pytest.raises((ValidationError, ConfigurationError)) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_monitor_stats_and_log_surfaces_redact_markers(caplog: Any) -> None:
    marker = _MARKER
    stats = _RecordingStats()
    monitor = ScrapyStatsMonitor(stats)

    monitor.on_error(marker, RuntimeError(marker))
    monitor.on_breaker_state(marker, marker)
    monitor.on_push(marker, 1.0)
    monitor.on_pop_rate(marker, 1.0)
    monitor.on_queue_depth(marker, 1)
    monitor.on_disconnect(marker, marker)
    monitor.on_retry(marker, 1)

    assert stats.values
    assert all(marker not in key for key in stats.values)
    assert marker not in repr(stats.values)

    exploding = ScrapyStatsMonitor(_ExplodingStats())
    with caplog.at_level(logging.DEBUG, logger="scrapy_extension.monitor.stats"):
        exploding.on_push(marker, 1.0)
    assert caplog.records
    for record in caplog.records:
        assert marker not in record.getMessage()
        assert marker not in repr(record.args)
        assert record.exc_info is None
        assert record.exc_text is None


def test_public_manager_connect_rebuilds_reactor_timeout_error() -> None:
    marker = _MARKER
    manager = ConnectionManager(
        backend_type="redis",
        settings={"reactor_io_timeout": marker},
    )

    with pytest.raises(ConfigurationError) as exc_info:
        manager.connect()

    _assert_public_error_clean(exc_info.value, marker)


def test_control_exception_boundary_scrubs_hostile_traceback_locals() -> None:
    marker = _MARKER

    @control_exception_traceback_boundary
    def _raise_control(secret: str) -> None:
        del secret
        raise KeyboardInterrupt("interrupt")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        _raise_control(marker)

    assert exc_info.value.args == ("interrupt",)
    assert _package_frame_leaks(exc_info.value, marker) == []


# ---------------------------------------------------------------------------
# Confirmed defects fixed during integration: residual traceback/frame retention
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "factory",
    [
        lambda: parse_int_setting(_MARKER, "X"),
        lambda: parse_float_setting(_MARKER, "X"),
        lambda: parse_bool_setting(_MARKER, "X"),
        lambda: get_bool_setting(
            SimpleNamespace(get=lambda _key, _default=None: _MARKER),
            "SCRAPY_FLAG",
        ),
        lambda: create_storage_strategy("batched", threshold=_MARKER),
    ],
    ids=["int", "float", "bool", "get-bool", "public-storage-factory"],
)
def test_setting_parsers_release_raw_credential_from_frames(
    factory: Callable[[], object],
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: BackendPipeline(object(), key_prefix=f"{_MARKER}!"),
        lambda: BackendPipeline.from_settings(
            _settings(SCRAPY_PIPELINE_KEY_PREFIX=f"{_MARKER}!")
        ),
        lambda: ScrapyStatsMonitor(_RecordingStats(), backpressure_threshold=_MARKER),
        lambda: BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(),
            drain_timeout_s=_MARKER,
        ),
        lambda: resolve_identity_template("{spider}", spider_name=f"bad:{_MARKER}"),
    ],
    ids=[
        "pipeline-ctor",
        "pipeline-from-settings",
        "stats-monitor-ctor",
        "dupefilter-ctor",
        "identity-template",
    ],
)
def test_public_validators_release_credential_inputs_from_frames(
    factory: Callable[[], object],
) -> None:
    with pytest.raises((ConfigurationError, ValueError, TypeError)) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_dupefilter_factory_invalid_key_releases_frames_and_cause() -> None:
    settings = _settings(
        SCRAPY_DEDUP_STRATEGY="memory",
        SCRAPY_DUPEFILTER_KEY=f"{_MARKER}!",
    )

    with pytest.raises(ConfigurationError) as exc_info:
        BackendDupeFilter.from_settings(settings)

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_dupefilter_open_identity_error_releases_cause_traceback() -> None:
    dupefilter = BackendDupeFilter(
        None,
        key="{spider}",
        membership_filter=MemoryMembershipFilter(),
    )
    spider = SimpleNamespace(name=f"bad:{_MARKER}", crawler=None)

    with pytest.raises(ConfigurationError) as exc_info:
        dupefilter.open(spider)

    _assert_public_error_clean(exc_info.value, _MARKER)


@pytest.mark.parametrize(
    "kwargs",
    [
        {
            "settings": _settings(SCRAPY_QUEUE_KEY="{spider}"),
            "spider_name": f"bad:{_MARKER}",
        },
        {
            "settings": _settings(SCRAPY_QUEUE_KEY=f"{_MARKER}!"),
            "spider_name": None,
        },
    ],
    ids=["spider-name", "queue-key"],
)
def test_scheduler_factory_identity_error_releases_cause_and_frames(
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        BackendScheduler.from_settings(**kwargs)  # type: ignore[arg-type]

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_queue_pop_timeout_error_releases_raw_timeout_and_cause() -> None:
    queue = BackendQueue(
        connection_manager=object(),
        queue_name="q",
        queue_strategy=object(),
        monitor=NullMonitor(),
    )

    with pytest.raises(QueueError) as exc_info:
        queue.pop(timeout=_MARKER)

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_manager_internal_reactor_timeout_error_releases_cause() -> None:
    manager = ConnectionManager(
        backend_type="redis",
        settings={"reactor_io_timeout": _MARKER},
    )

    with pytest.raises(ConfigurationError) as exc_info:
        manager._reactor_io_timeout()  # noqa: SLF001 - semi-public boundary

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_rejected_deferred_failure_does_not_retain_worker_traceback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reactor = SimpleNamespace(
        callLater=lambda _delay, _callback: SimpleNamespace(
            active=lambda: True, cancel=lambda: None
        )
    )
    worker: Deferred[object] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(
        reactor_module,
        "deferToThread",
        lambda *_args, **_kwargs: worker,
    )

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=10.0,
        operation="r9-deferred",
    )
    bounded_failures: list[Any] = []
    operation_failures: list[Any] = []
    bounded.addErrback(lambda failure: bounded_failures.append(failure) or None)
    operation.addErrback(lambda failure: operation_failures.append(failure) or None)

    def _worker_failure() -> None:
        secret = _MARKER
        del secret
        raise RuntimeError("worker failed")

    try:
        _worker_failure()
    except BaseException as error:
        worker.errback(error)

    assert bounded_failures
    failure = bounded_failures[0]
    assert isinstance(failure, Failure)
    assert _graph_contains(failure.value, _MARKER) is False
    assert failure.tb is None
    assert _package_frame_leaks(failure.value, _MARKER) == []


@pytest.mark.parametrize(
    "factory",
    [
        lambda: CircuitBreaker("x", failure_threshold=_MARKER),  # type: ignore[arg-type]
        lambda: CircuitBreaker("x", failure_threshold=_HostileRepr()),  # type: ignore[arg-type]
        lambda: CircuitBreaker("x", reset_timeout=_MARKER),  # type: ignore[arg-type]
        lambda: CircuitBreaker("x", reset_timeout=_HostileFloat("nan")),
    ],
    ids=["threshold-str", "threshold-repr", "timeout-str", "timeout-nan-repr"],
)
def test_circuit_breaker_validation_does_not_echo_or_repr_input(
    factory: Callable[[], object],
) -> None:
    with pytest.raises((TypeError, ValueError)) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


def _rebind_strategy() -> None:
    strategy = DelayQueueStrategy(object())  # type: ignore[arg-type]
    strategy.bind("q1")
    strategy.bind(_MARKER)


@pytest.mark.parametrize(
    "factory",
    [
        lambda: DelayQueueStrategy(object(), max_held=_MARKER),  # type: ignore[arg-type]
        lambda: TimeWheelQueueStrategy(object(), wheel_size=_MARKER),  # type: ignore[arg-type]
        lambda: TimeWheelQueueStrategy(
            object(),  # type: ignore[arg-type]
            clock=lambda: _MARKER,
            wall_clock=lambda: 0.0,
        ),
        lambda: BatchedStorageStrategy(threshold=_MARKER),  # type: ignore[arg-type]
        lambda: BatchedStorageStrategy(max_pending=_MARKER),  # type: ignore[arg-type]
        lambda: BatchedStorageStrategy(max_buffer_age_s=_MARKER),  # type: ignore[arg-type]
        lambda: _rebind_strategy(),
    ],
    ids=[
        "delay-max-held",
        "time-wheel-size",
        "time-wheel-clock",
        "batched-threshold",
        "batched-max-pending",
        "batched-max-age",
        "strategy-rebind",
    ],
)
def test_strategy_validation_does_not_echo_untrusted_value(
    factory: Callable[[], object],
) -> None:
    with pytest.raises(ValueError) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


def _throttle_pop_hostile_clock() -> object:
    strategy = ThrottleQueueStrategy(
        object(),  # type: ignore[arg-type]
        min_interval=1.0,
        clock=lambda: _HostileNamed(),
    )
    return strategy.pop("q")


@pytest.mark.parametrize(
    "factory",
    [
        lambda: MemoryMembershipFilter(maxsize=_HostileNamed()),
        lambda: BloomMembershipFilter(capacity=_HostileNamed(), error_rate=0.01),
        lambda: CuckooMembershipFilter(capacity=_HostileNamed(), error_rate=0.01),
        lambda: DelayQueueStrategy(
            object(),  # type: ignore[arg-type]
            default_delay=_HostileNamed(),  # type: ignore[arg-type]
        ),
        lambda: TimeWheelQueueStrategy(
            object(),  # type: ignore[arg-type]
            ticks_per_second=_HostileNamed(),  # type: ignore[arg-type]
        ),
        lambda: RingBufferQueueStrategy(
            object(),  # type: ignore[arg-type]
            capacity=_HostileNamed(),  # type: ignore[arg-type]
        ),
        lambda: _throttle_pop_hostile_clock(),
    ],
    ids=[
        "memory-filter",
        "bloom-filter",
        "cuckoo-filter",
        "delay-default",
        "time-wheel",
        "ring-buffer",
        "throttle-clock",
    ],
)
def test_hostile_metaclass_name_not_dispatched_by_validators(
    factory: Callable[[], object],
) -> None:
    with pytest.raises((TypeError, ValueError)) as exc_info:
        factory()

    assert _MARKER not in str(exc_info.value)


def test_queue_push_control_exception_releases_frame_locals() -> None:
    class _InterruptingStrategy(QueueStrategy):
        def push(
            self,
            queue_name: str,
            item: bytes,
            *,
            priority: float = 0.0,
            delay: float = 0.0,
            source: str = "default",
        ) -> None:
            del queue_name, item, priority, delay, source
            raise KeyboardInterrupt("interrupt")

        def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
            del queue_name, timeout
            return None

        def queue_len(self, queue_name: str) -> int:
            del queue_name
            return 0

        def clear(self, queue_name: str) -> None:
            del queue_name

        def close(self) -> None:
            return None

    manager = SimpleNamespace(backend_type="redis")
    queue = BackendQueue(
        connection_manager=manager,
        queue_name="q",
        queue_strategy=_InterruptingStrategy(manager),  # type: ignore[arg-type]
        monitor=NullMonitor(),
    )
    request = Request(f"https://user:{_MARKER}@example.test/path")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        queue.push(request)

    assert exc_info.value.args == ("interrupt",)
    assert _package_frame_leaks(exc_info.value, _MARKER) == []


def test_pipeline_process_item_control_exception_releases_frame_locals() -> None:
    class _InterruptingStrategy:
        emits_store_events = False

        def open(self) -> None:
            return None

        def store(
            self,
            backend: object,
            key: str,
            data: bytes,
            ttl: int | None = None,
        ) -> None:
            del backend, key, data, ttl
            raise KeyboardInterrupt("interrupt")

        def close(self) -> None:
            return None

    pipeline = BackendPipeline(
        SimpleNamespace(
            get_storage_backend=lambda: object(),
            close=lambda: None,
        ),
        storage_strategy=_InterruptingStrategy(),  # type: ignore[arg-type]
    )
    pipeline._storage_supported = True  # noqa: SLF001 - test setup
    pipeline._opened = True  # noqa: SLF001 - test setup
    spider = SimpleNamespace(name="r9-spider", crawler=None)

    with pytest.raises(KeyboardInterrupt) as exc_info:
        pipeline.process_item({"password": _MARKER}, spider)  # type: ignore[arg-type]

    assert exc_info.value.args == ("interrupt",)
    assert _package_frame_leaks(exc_info.value, _MARKER) == []


def test_dupefilter_debug_log_does_not_leak_url_credentials(
    caplog: Any,
) -> None:
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
        debug=True,
    )
    request = Request(f"https://user:{_MARKER}@example.test/path")
    spider = SimpleNamespace(name="r9-spider")

    with caplog.at_level(
        logging.DEBUG,
        logger="scrapy_extension.dupefilter.dupefilter",
    ):
        dupefilter.log(request, spider)  # type: ignore[arg-type]

    assert caplog.records
    for record in caplog.records:
        assert _MARKER not in record.getMessage()
        assert _MARKER not in repr(record.args)


# ---------------------------------------------------------------------------
# Suspected robustness edge: huge integers in diagnostics
# ---------------------------------------------------------------------------


def test_huge_time_wheel_size_raises_typed_error() -> None:
    with pytest.raises(ValueError, match="wheel_size"):
        TimeWheelQueueStrategy(object(), wheel_size=10**5000)  # type: ignore[arg-type]


def test_huge_breaker_timeout_raises_typed_error() -> None:
    with pytest.raises(ValueError, match="reset_timeout"):
        CircuitBreaker("x", reset_timeout=10**5000)  # type: ignore[arg-type]
