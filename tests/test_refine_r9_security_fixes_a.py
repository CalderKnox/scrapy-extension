"""Round-9 security-audit regressions: frame-local and log retention fixes."""

from __future__ import annotations

import logging
import traceback
from collections.abc import Callable
from types import SimpleNamespace

import pytest
from scrapy.http import Request
from scrapy.settings import Settings as ScrapySettings
from twisted.internet.defer import Deferred
from twisted.python.failure import Failure

from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter
from scrapy_extension.dupefilter.filters.memory_filter import MemoryMembershipFilter
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.schedule._queue_config import _QueueComponentConfig
from scrapy_extension.schedule.scheduler import BackendScheduler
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

_MARKER = "AKIAABCDEFGHIJKLMNOP"
_PACKAGE_SOURCE_MARKER = "/src/scrapy_extension/"


def _chain(error: BaseException) -> list[BaseException]:
    pending: list[BaseException] = [error]
    seen: set[int] = set()
    chain: list[BaseException] = []
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        chain.append(current)
        for linked in (current.__cause__, current.__context__):
            if isinstance(linked, BaseException):
                pending.append(linked)
    return chain


def _package_frame_leaks(error: BaseException, marker: str) -> list[str]:
    leaks: list[str] = []
    for current in _chain(error):
        trace = current.__traceback__
        while trace is not None:
            frame = trace.tb_frame
            if _PACKAGE_SOURCE_MARKER in frame.f_code.co_filename:
                rendered = repr(frame.f_locals)
                if marker in rendered:
                    leaks.append(f"{frame.f_code.co_filename}:{frame.f_code.co_name}")
            trace = trace.tb_next
    return leaks


def _assert_public_error_clean(error: BaseException, marker: str) -> None:
    for current in _chain(error):
        assert marker not in str(current)
        assert marker not in repr(current)
        assert marker not in repr(current.args)
        assert marker not in repr(current.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _package_frame_leaks(error, marker) == []


def _settings(**values: object) -> ScrapySettings:
    settings = ScrapySettings()
    for key, value in values.items():
        settings.set(key, value)
    return settings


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
        lambda: create_storage_strategy("batched", max_pending=_MARKER),
        lambda: create_storage_strategy("batched", max_buffer_age_s=_MARKER),
    ],
    ids=[
        "int",
        "float",
        "bool",
        "get-bool",
        "storage-threshold",
        "storage-max-pending",
        "storage-max-age",
    ],
)
def test_setting_parsers_release_raw_credential_from_frames(
    factory: Callable[[], object],
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_setting_parsers_release_conversion_context() -> None:
    with pytest.raises(ConfigurationError) as conversion_error:
        parse_int_setting("9" * 5000, "LIMIT")

    error = conversion_error.value
    assert error.__cause__ is None
    assert error.__context__ is None
    assert _package_frame_leaks(error, _MARKER) == []

    with pytest.raises(ConfigurationError) as redacted_error:
        parse_int_setting(_MARKER, "X")

    assert redacted_error.value.setting_value == "***REDACTED***"
    assert redacted_error.value.__cause__ is None
    assert redacted_error.value.__context__ is None


@pytest.mark.parametrize(
    "factory",
    [
        lambda: ScrapyStatsMonitor(_RecordingStats(), backpressure_threshold=_MARKER),
        lambda: ScrapyStatsMonitor(_RecordingStats(), pop_rate_window_s=_MARKER),
        lambda: BackendDupeFilter(
            None,
            membership_filter=MemoryMembershipFilter(),
            drain_timeout_s=_MARKER,
        ),
        lambda: resolve_identity_template("{spider}", spider_name=f"bad:{_MARKER}"),
        lambda: resolve_identity_template("{project}", project_name=f"bad:{_MARKER}"),
    ],
    ids=[
        "stats-threshold",
        "stats-window",
        "dupefilter-drain-timeout",
        "identity-spider",
        "identity-project",
    ],
)
def test_public_validators_release_credential_inputs_from_frames(
    factory: Callable[[], object],
) -> None:
    with pytest.raises((ConfigurationError, ValueError, TypeError)) as exc_info:
        factory()

    _assert_public_error_clean(exc_info.value, _MARKER)


class _RecordingStats:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}

    def inc_value(self, key: str, count: int = 1, start: int = 0) -> None:
        self.values[key] = int(self.values.get(key, start)) + count  # type: ignore[arg-type]

    def set_value(self, key: str, value: object) -> None:
        self.values[key] = value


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
        dupefilter.open(spider)  # type: ignore[arg-type]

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
        {
            "settings": _settings(SCRAPY_QUEUE_KEY="queue:{project}:{spider}"),
            "spider_name": "spider",
            "project_name": f"bad:{_MARKER}",
        },
    ],
    ids=["spider-name", "queue-key", "project-name"],
)
def test_scheduler_factory_identity_error_releases_cause_and_frames(
    kwargs: dict[str, object],
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        BackendScheduler.from_settings(**kwargs)  # type: ignore[arg-type]

    _assert_public_error_clean(exc_info.value, _MARKER)


@pytest.mark.parametrize(
    "values",
    [
        {"SCRAPY_QUEUE_KEY": "{spider}"},
        {"SCRAPY_QUEUE_KEY": f"{_MARKER}!"},
    ],
    ids=["template", "invalid-key"],
)
def test_queue_config_identity_error_releases_frames_and_chain(
    values: dict[str, object],
) -> None:
    settings = _settings(**values)
    config = _QueueComponentConfig.from_early_settings(settings)

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_queue_key(settings, spider_name=f"bad:{_MARKER}")

    _assert_public_error_clean(exc_info.value, _MARKER)


def test_queue_config_runtime_owner_error_releases_frames_and_chain() -> None:
    settings = _settings(SCRAPY_QUEUE_SNAPSHOT_OWNER=f"{_MARKER}!")
    config = _QueueComponentConfig.from_early_settings(settings)
    config = config.with_queue_key(settings, spider_name="spider")

    with pytest.raises(ConfigurationError) as exc_info:
        config.with_runtime_settings(settings)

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
        operation="r9-deferred-a",
    )
    bounded_failures: list[Failure] = []
    bounded.addErrback(lambda failure: bounded_failures.append(failure) or None)
    operation.addErrback(lambda failure: None)

    def _worker_failure() -> None:
        secret = _MARKER  # noqa: F841 - must not remain reachable via Failure
        raise RuntimeError("worker failed")

    try:
        _worker_failure()
    except BaseException as error:
        worker.errback(error)

    assert bounded_failures
    failure = bounded_failures[0]
    assert isinstance(failure, Failure)
    assert failure.tb is None
    assert failure.value.__traceback__ is None
    assert _MARKER not in repr(failure.value.args)
    assert _package_frame_leaks(failure.value, _MARKER) == []


def test_dupefilter_debug_log_redacts_url_credentials(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
        debug=True,
    )
    spider = SimpleNamespace(name="r9-spider")

    requests = [
        Request(f"https://user:{_MARKER}@example.test/path"),
        Request(f"https://example.test/path?token={_MARKER}&page=2"),
        Request(f"https://example.test/path?q={_MARKER}"),
    ]
    with caplog.at_level(
        logging.DEBUG,
        logger="scrapy_extension.dupefilter.dupefilter",
    ):
        for request in requests:
            dupefilter.log(request, spider)  # type: ignore[arg-type]

    assert len(caplog.records) == len(requests)
    for record in caplog.records:
        message = record.getMessage()
        assert _MARKER not in message
        assert _MARKER not in repr(record.args)
        assert "example.test" in message
        assert record.spider is spider
    assert "page=2" in caplog.records[1].getMessage()


def test_dupefilter_debug_log_preserves_clean_url(
    caplog: pytest.LogCaptureFixture,
) -> None:
    dupefilter = BackendDupeFilter(
        None,
        membership_filter=MemoryMembershipFilter(),
        debug=True,
    )
    spider = SimpleNamespace(name="r9-spider")
    request = Request("https://example.com/items?page=2")

    with caplog.at_level(
        logging.DEBUG,
        logger="scrapy_extension.dupefilter.dupefilter",
    ):
        dupefilter.log(request, spider)  # type: ignore[arg-type]

    assert caplog.records
    assert (
        caplog.records[0].getMessage()
        == "Filtered duplicate request: https://example.com/items?page=2"
    )
