"""Round-8 regression tests for shared utilities.

Covers strict component-setting coercion, Crawler late-attribute compatibility,
deadline-bounded lifecycle drains, reactor Deferred/timer lifecycle cleanup,
exception-view isolation, identity resolution, and request fingerprinting.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from threading import TIMEOUT_MAX, Condition
from types import SimpleNamespace
from typing import Any

import pytest
from scrapy.crawler import Crawler
from scrapy.http import Request
from scrapy.spiders import Spider
from twisted.internet.defer import Deferred

import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.exceptions import BackendOperationTimeout
from scrapy_extension.utils._config import get_bool_setting
from scrapy_extension.utils._crawler_compat import crawler_late_attr
from scrapy_extension.utils._drain import bounded_drain_wait
from scrapy_extension.utils.identity import (
    project_name_from_settings,
    project_name_from_spider,
    resolve_identity_template,
)
from scrapy_extension.utils.reactor import (
    _clone_exception,
    bounded_deferred,
    defer_to_thread_ordered,
)
from scrapy_extension.utils.request import request_fingerprint

# ---------------------------------------------------------------------------
# Strict boolean setting reads: configured values never masquerade as defaults
# ---------------------------------------------------------------------------


class _LyingSettings:
    """A settings double whose getbool contradicts its raw configured value."""

    def __init__(self, raw: object, bool_value: object) -> None:
        self.raw = raw
        self.bool_value = bool_value

    def get(self, name: str, default: Any = None) -> Any:
        del name, default
        return self.raw

    def getbool(self, name: str, default: bool = False) -> Any:
        del name, default
        return self.bool_value


@pytest.mark.parametrize(
    ("raw", "default", "lying_value", "expected"),
    [
        (0, False, True, False),
        (1, False, False, True),
        (1, True, False, True),
        (0, True, True, False),
    ],
)
def test_get_bool_setting_does_not_confuse_int_with_bool_default(
    raw: int, default: bool, lying_value: bool, expected: bool
) -> None:
    settings = _LyingSettings(raw, lying_value)

    assert get_bool_setting(settings, "FLAG", default) is expected


def test_get_bool_setting_still_honors_getbool_only_double() -> None:
    class _GetBoolOnly:
        def get(self, name: str, default: Any = None) -> Any:
            del name
            return default

        def getbool(self, name: str, default: bool = False) -> bool:
            del name, default
            return True

    assert get_bool_setting(_GetBoolOnly(), "FLAG") is True


def test_get_bool_setting_tolerates_missing_getbool_method() -> None:
    class _MappingSettings:
        def __init__(self, values: dict[str, object]) -> None:
            self._values = values

        def get(self, name: str, default: Any = None) -> Any:
            return self._values.get(name, default)

    assert get_bool_setting(_MappingSettings({}), "FLAG") is False
    assert get_bool_setting(_MappingSettings({"FLAG": "true"}), "FLAG") is True
    assert get_bool_setting(_MappingSettings({"FLAG": 0}), "FLAG") is False


# ---------------------------------------------------------------------------
# Crawler late-attribute compatibility shim
# ---------------------------------------------------------------------------


class _Spider(Spider):
    name = "late-attr-spider"


def test_crawler_late_attr_normalizes_real_scrapy_late_attributes() -> None:
    crawler = Crawler(_Spider)

    assert crawler_late_attr(crawler, "stats") is None
    assert crawler_late_attr(crawler, "request_fingerprinter") is None
    assert crawler_late_attr(None, "stats") is None


def test_crawler_late_attr_normalizes_attribute_specific_scrapy_sentinel() -> None:
    class _Crawler:
        @property
        def stats(self) -> object:
            raise RuntimeError(
                "Crawler.stats is not set yet. It is set when the crawl starts."
            )

    assert crawler_late_attr(_Crawler(), "stats") is None


@pytest.mark.parametrize(
    "message",
    [
        "config is not set yet",
        "Crawler.engine is not set yet",
        "Crawler.stats2 is not set yet",
        "Crawler.stats is not set yet but initialization failed",
        "background: Crawler.stats is not set yet",
    ],
)
def test_crawler_late_attr_propagates_nonmatching_runtime_errors(
    message: str,
) -> None:
    # Only the exact Scrapy attribute message for the requested attribute is
    # normalized; other "is not set yet" errors are genuine failures.
    error = RuntimeError(message)

    class _Crawler:
        @property
        def stats(self) -> object:
            raise error

    with pytest.raises(RuntimeError) as exc_info:
        crawler_late_attr(_Crawler(), "stats")
    assert exc_info.value is error


def test_crawler_late_attr_propagates_property_attribute_error() -> None:
    class _Crawler:
        @property
        def stats(self) -> object:
            raise AttributeError("configured stats lookup failed")

    with pytest.raises(AttributeError, match="configured stats lookup failed"):
        crawler_late_attr(_Crawler(), "stats")


def test_crawler_late_attr_normalizes_only_absent_attributes() -> None:
    class _Crawler:
        settings = None

    assert crawler_late_attr(_Crawler(), "stats") is None
    assert crawler_late_attr(SimpleNamespace(settings=None), "stats") is None


# ---------------------------------------------------------------------------
# Bounded lifecycle drain helper
# ---------------------------------------------------------------------------


class _HostileControlSignal(KeyboardInterrupt):
    def __setattr__(self, name: str, value: object) -> None:
        raise RuntimeError(f"hostile setattr: {name}")

    def add_note(self, note: str) -> None:
        raise RuntimeError("hostile add_note")


def test_bounded_drain_wait_preserves_hostile_control_signal() -> None:
    signal = _HostileControlSignal("operator interrupt")
    condition = Condition()

    class _SignallingCondition(Condition):
        def wait(self, timeout: float | None = None) -> bool:
            del timeout
            raise signal

    signalling = _SignallingCondition()
    calls = {"count": 0}

    def busy() -> bool:
        calls["count"] += 1
        return calls["count"] == 1

    with signalling:
        with pytest.raises(KeyboardInterrupt) as excinfo:
            bounded_drain_wait(
                signalling, busy, timeout_s=1.0, operation="hostile-signal"
            )

    assert excinfo.value is signal
    assert calls["count"] == 2
    assert signal.__cause__ is None
    assert signal.__context__ is None
    assert signal.__suppress_context__ is True


def test_bounded_drain_wait_pending_signal_wins_over_secondary_wait_error() -> None:
    signal = KeyboardInterrupt("authoritative")
    condition = Condition()
    state = {"wait_calls": 0, "busy": True}

    class _MixedCondition(Condition):
        def wait(self, timeout: float | None = None) -> bool:
            del timeout
            state["wait_calls"] += 1
            if state["wait_calls"] == 1:
                raise signal
            if state["wait_calls"] == 2:
                raise RuntimeError("secondary condition failure")
            state["busy"] = False
            return True

    mixed = _MixedCondition()

    with mixed:
        with pytest.raises(KeyboardInterrupt) as excinfo:
            bounded_drain_wait(
                mixed,
                lambda: state["busy"],
                timeout_s=1.0,
                operation="pending-signal",
            )

    assert excinfo.value is signal
    assert state["wait_calls"] == 3
    notes = signal.__dict__.get("__notes__", [])
    assert "ordinary failure" in notes[0]


def test_bounded_drain_wait_expired_deadline_keeps_control_signal_and_note() -> None:
    signal = _HostileControlSignal("deadline interrupt")
    state = {"wait_calls": 0}

    class _SignallingCondition(Condition):
        def wait(self, timeout: float | None = None) -> bool:
            state["wait_calls"] += 1
            if state["wait_calls"] == 1:
                del timeout
                raise signal
            return super().wait(timeout)

    condition = _SignallingCondition()
    calls = {"count": 0}

    def busy() -> bool:
        calls["count"] += 1
        return True

    # First wait raises, later waits time out while still busy; the short
    # budget expires and the pending control signal wins, with the static note
    # added through BaseException.add_note (not the hostile override).
    with condition:
        with pytest.raises(KeyboardInterrupt) as excinfo:
            bounded_drain_wait(
                condition, busy, timeout_s=0.02, operation="expired-signal"
            )

    assert excinfo.value is signal
    assert calls["count"] >= 2
    assert state["wait_calls"] >= 2
    notes = signal.__dict__.get("__notes__", [])
    assert notes
    assert "deadline expired" in notes[0]


@pytest.mark.parametrize(
    "timeout_s", [float("nan"), float("inf"), float("-inf"), "1", True, None]
)
def test_bounded_drain_wait_rejects_nonfinite_or_invalid_timeout(
    timeout_s: object,
) -> None:
    condition = Condition()

    with condition:
        with pytest.raises(ValueError, match="finite number"):
            bounded_drain_wait(
                condition,
                lambda: False,
                timeout_s=timeout_s,  # type: ignore[arg-type]
                operation="invalid-timeout",
            )


def test_bounded_drain_wait_clamps_huge_finite_timeout_for_platform_wait() -> None:
    class _RecordingCondition(Condition):
        def __init__(self) -> None:
            super().__init__()
            self.timeouts: list[float | None] = []

        def wait(self, timeout: float | None = None) -> bool:
            self.timeouts.append(timeout)
            return True

    condition = _RecordingCondition()
    calls = {"count": 0}

    def busy() -> bool:
        calls["count"] += 1
        return calls["count"] == 1

    with condition:
        bounded_drain_wait(
            condition,
            busy,
            timeout_s=1e300,
            operation="huge-timeout",
        )

    assert len(condition.timeouts) == 1
    assert condition.timeouts[0] is not None
    assert 0 < condition.timeouts[0] <= TIMEOUT_MAX


def test_bounded_drain_wait_negative_budget_remains_immediate_timeout() -> None:
    condition = Condition()

    with condition:
        with pytest.raises(BackendOperationTimeout):
            bounded_drain_wait(
                condition,
                lambda: True,
                timeout_s=-0.1,
                operation="negative-budget",
            )


# ---------------------------------------------------------------------------
# Reactor exception cloning and Deferred/timer lifecycle
# ---------------------------------------------------------------------------


class _FakeDelayedCall:
    def __init__(self, callback: Any) -> None:
        self.callback = callback
        self.cancelled = False
        self.cancel_calls = 0

    def active(self) -> bool:
        return not self.cancelled

    def cancel(self) -> None:
        self.cancel_calls += 1
        self.cancelled = True

    def fire(self) -> None:
        if self.active():
            self.callback()


class _FakeReactor:
    def __init__(self) -> None:
        self.calls: list[_FakeDelayedCall] = []

    def callLater(self, _delay: float, callback: Any) -> _FakeDelayedCall:
        call = _FakeDelayedCall(callback)
        self.calls.append(call)
        return call


class _TimerSubmissionFailingReactor(_FakeReactor):
    def callLater(self, _delay: float, callback: Any) -> _FakeDelayedCall:
        del callback
        raise RuntimeError("timer submission failed")


def _run_worker_failure(
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
) -> tuple[Any, Any]:
    fake_reactor = _FakeReactor()
    worker: Deferred[object] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)
    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="clone-check",
    )
    bounded_failures: list[Any] = []
    operation_failures: list[Any] = []
    bounded.addErrback(bounded_failures.append)
    operation.addErrback(operation_failures.append)
    worker.errback(error)
    return bounded_failures[0], operation_failures[0]


@pytest.mark.parametrize(
    "error",
    [
        OSError(2, "No such file", "/tmp/example"),
        UnicodeDecodeError("utf-8", b"abc", 0, 1, "bad"),
        SyntaxError("bad syntax", ("f.py", 1, 2, "text", 3, 4)),
        StopIteration("value"),
        SystemExit(7),
        ImportError("message", name="module", path="/path"),
        AttributeError("message", name="attr", obj=None),
        BlockingIOError(11, "Would block", 5),
    ],
)
def test_reactor_failure_clone_preserves_builtin_exception_state(
    monkeypatch: pytest.MonkeyPatch,
    error: BaseException,
) -> None:
    bounded_failure, operation_failure = _run_worker_failure(monkeypatch, error)

    assert bounded_failure.value is not operation_failure.value
    clone = bounded_failure.value
    assert type(clone) is type(error)
    assert clone.args == error.args
    assert str(clone) == str(error)
    for attribute in (
        "errno",
        "strerror",
        "filename",
        "filename2",
        "characters_written",
        "encoding",
        "object",
        "start",
        "end",
        "reason",
        "msg",
        "lineno",
        "offset",
        "text",
        "end_lineno",
        "end_offset",
        "value",
        "code",
        "name",
        "path",
        "message",
        "exceptions",
    ):
        if hasattr(error, attribute):
            assert getattr(clone, attribute) == getattr(error, attribute), attribute


def test_reactor_failure_clone_preserves_python_slots_and_notes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _SlottedError(RuntimeError):
        __slots__ = ("detail",)

        def __init__(self, message: str, detail: object) -> None:
            super().__init__(message)
            self.detail = detail

    error = _SlottedError("failed", {"code": 42})
    error.add_note("kept-note")

    bounded_failure, operation_failure = _run_worker_failure(monkeypatch, error)

    clone = bounded_failure.value
    assert clone is not operation_failure.value
    assert clone.detail is error.detail
    assert clone.__notes__ == ["kept-note"]
    assert operation_failure.value.__notes__ == ["kept-note"]


def test_exception_clone_never_invokes_callable_object_new() -> None:
    class _CallableNew:
        calls = 0

        def __call__(self, cls: type[BaseException], *args: object) -> Any:
            type(self).calls += 1
            return Exception.__new__(cls, *args)

    class _WeirdError(Exception):
        __new__ = _CallableNew()  # type: ignore[assignment]

    error = _WeirdError("x")
    assert _CallableNew.calls == 1

    assert _clone_exception(error) is None
    assert _CallableNew.calls == 1


def test_exception_clone_bypasses_hostile_getattribute_for_args_and_state() -> None:
    class _HostileGetAttr(RuntimeError):
        def __getattribute__(self, name: str) -> object:
            if name in {"args", "__dict__"}:
                raise RuntimeError("hostile getattribute")
            return super().__getattribute__(name)

    error = _HostileGetAttr("message")
    clone = _clone_exception(error)

    assert clone is not None
    assert clone is not error
    args = BaseException.__dict__["args"].__get__(clone, type(clone))
    assert args == ("message",)


def test_submission_failure_scrubs_hostile_setattr_exception(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _HostileSetAttr(RuntimeError):
        def __setattr__(self, name: str, value: object) -> None:
            raise RuntimeError("hostile setattr")

    raised = _HostileSetAttr("submission failed")

    def reject(*_args: object, **_kwargs: object) -> Any:
        raise raised

    fake_reactor = _FakeReactor()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", reject)
    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="hostile-scrub",
    )

    assert operation.called
    assert bounded.called
    assert operation.result.value is not bounded.result.value
    assert operation.result.value is not raised
    assert bounded.result.value is not raised
    assert operation.result.value.args == ("submission failed",)
    assert bounded.result.value.args == ("submission failed",)
    traceback_value = BaseException.__dict__["__traceback__"].__get__(
        raised, type(raised)
    )
    assert traceback_value is None


class _MarkerRejectingDeferred(Deferred):
    """Reject adapter diagnostic markers while still settling normally."""

    def __setattr__(self, name: str, value: Any) -> None:
        if name.startswith("_reactor_"):
            raise RuntimeError("marker rejected")
        super().__setattr__(name, value)


def test_deferred_marker_rejection_does_not_leak_timer_submission_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    worker = _MarkerRejectingDeferred()
    monkeypatch.setattr(
        reactor_module, "_reactor", lambda: _TimerSubmissionFailingReactor()
    )
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="marker-rejection",
    )
    failures: list[Any] = []
    bounded.addErrback(failures.append)
    assert operation is worker
    assert bounded.called
    assert isinstance(failures[0].value, RuntimeError)
    assert "timer submission failed" in str(failures[0].value)
    worker.callback(None)


class _AddBothFailingDeferred(Deferred):
    def addBoth(self, *args: Any, **kwargs: Any) -> Any:
        del args, kwargs
        raise RuntimeError("addBoth failed")


def test_defer_to_thread_ordered_cancels_timer_when_callback_attach_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reactor = _FakeReactor()
    worker: Deferred[object] = Deferred()
    real_deferred = Deferred
    created: list[Deferred[Any]] = []

    def factory(*_args: Any, **_kwargs: Any) -> Deferred[Any]:
        if len(created) == 1:
            deferred: Deferred[Any] = _AddBothFailingDeferred()
        else:
            deferred = real_deferred()
        created.append(deferred)
        return deferred

    monkeypatch.setattr(reactor_module, "Deferred", factory)
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=30.0,
        operation="timer-cleanup",
    )
    failures: list[Any] = []
    bounded.addErrback(failures.append)

    assert operation is worker
    assert bounded.called
    assert isinstance(failures[0].value, RuntimeError)
    assert "addBoth failed" in str(failures[0].value)
    assert fake_reactor.calls
    assert fake_reactor.calls[-1].cancelled
    worker.callback(None)


def test_bounded_deferred_cancels_timer_when_callback_attach_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reactor = _FakeReactor()
    source: Deferred[object] = Deferred()
    monkeypatch.setattr(reactor_module, "Deferred", _AddBothFailingDeferred)
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)

    bounded = bounded_deferred(
        source,
        timeout=30.0,
        operation="bounded-timer-cleanup",
    )
    failures: list[Any] = []
    bounded.addErrback(failures.append)

    assert bounded.called
    assert isinstance(failures[0].value, RuntimeError)
    assert "addBoth failed" in str(failures[0].value)
    assert fake_reactor.calls
    assert fake_reactor.calls[-1].cancelled

    source.callback("late")
    assert bounded.called


def test_public_bounded_cancellation_is_idempotent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reactor = _FakeReactor()
    worker: Deferred[object] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=30.0,
        operation="idempotent-cancel",
    )
    failures: list[Any] = []
    bounded.addErrback(failures.append)

    bounded.cancel()
    bounded.cancel()

    assert len(failures) == 1
    assert fake_reactor.calls[-1].cancelled
    assert fake_reactor.calls[-1].cancel_calls == 1
    assert not operation.called
    worker.callback("late")
    assert operation.called
    assert worker.result == "late"


# ---------------------------------------------------------------------------
# Identity and request fingerprinting: stable, collision-safe keys
# ---------------------------------------------------------------------------


def test_project_name_from_spider_accepts_falsey_crawler_with_settings() -> None:
    class _FalseyCrawler:
        def __init__(self) -> None:
            self.settings = {"BOT_NAME": "  acme  "}

        def __bool__(self) -> bool:
            return False

    assert project_name_from_spider(SimpleNamespace(crawler=_FalseyCrawler())) == "acme"
    assert project_name_from_settings({"BOT_NAME": "   "}) == "default"


def test_identity_resolution_keeps_distinct_pairs_distinct_and_literal_keys() -> None:
    assert (
        resolve_identity_template(
            "scheduler-queue:{project}:{spider}",
            project_name="acme",
            spider_name="worker",
        )
        == "scheduler-queue:acme:worker"
    )
    assert (
        resolve_identity_template(
            "legacy:literal:key",
            project_name="acme:colon",
            spider_name="worker:colon",
        )
        == "legacy:literal:key"
    )
    with pytest.raises(ValueError, match="must not contain ':'"):
        resolve_identity_template(
            "scheduler-queue:{project}:{spider}",
            project_name="a:b",
            spider_name="worker",
        )


def test_request_fingerprint_is_stable_and_request_sensitive() -> None:
    base = Request("https://example.com/items?b=2&a=1", method="GET", body=b"data")
    same_logical = Request(
        "https://example.com/items?b=2&a=1",
        method="GET",
        body=b"data",
        headers={"X-Ignored": "one"},
    )
    different_body = Request(
        "https://example.com/items?b=2&a=1",
        method="GET",
        body=b"other",
    )

    fingerprint = request_fingerprint(base)
    assert type(fingerprint) is str
    assert len(fingerprint) == 40
    assert all(character in "0123456789abcdef" for character in fingerprint)
    assert request_fingerprint(base) == fingerprint
    assert request_fingerprint(same_logical) == fingerprint
    assert request_fingerprint(different_body) != fingerprint


def test_request_fingerprint_is_stable_across_processes() -> None:
    script = (
        "from scrapy.http import Request\n"
        "from scrapy_extension.utils.request import request_fingerprint\n"
        "req = Request('https://example.com/items?b=2&a=1', method='POST',"
        " body=b'payload', headers={'X-Test': 'value'})\n"
        "print(request_fingerprint(req))\n"
    )
    project_root = Path(__file__).resolve().parents[1]
    base_env = os.environ.copy()
    existing_pythonpath = base_env.get("PYTHONPATH")
    source_path = str(project_root / "src")
    base_env["PYTHONPATH"] = (
        f"{source_path}{os.pathsep}{existing_pythonpath}"
        if existing_pythonpath
        else source_path
    )

    fingerprints: list[str] = []
    for seed in ("1", "2"):
        env = dict(base_env)
        env["PYTHONHASHSEED"] = seed
        completed = subprocess.run(
            [sys.executable, "-c", script],
            cwd=project_root,
            env=env,
            check=True,
            capture_output=True,
            text=True,
            timeout=20,
        )
        fingerprints.append(completed.stdout.strip())

    assert len(fingerprints[0]) == 40
    assert fingerprints[0] == fingerprints[1]
    assert all(character in "0123456789abcdef" for character in fingerprints[0])
