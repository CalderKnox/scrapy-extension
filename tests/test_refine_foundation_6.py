"""Round-6 regression tests for redaction, settings sources, and reactor isolation."""

from __future__ import annotations

import math
import time
import traceback
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from pydantic import ValidationError
from twisted.internet.defer import Deferred

import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.core.types import validate_key_name
from scrapy_extension.exceptions import (
    ConfigurationError,
    SerializationError,
    serialization_error_boundary,
)
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.settings import (
    KafkaSettings,
    RedisSettings,
    Settings,
)
from scrapy_extension.utils._config import parse_float_setting, parse_int_setting
from scrapy_extension.utils.identity import (
    project_name_from_settings,
    project_name_from_spider,
)
from scrapy_extension.utils.reactor import (
    bounded_deferred,
    defer_to_thread_ordered,
)
from tests._package_frames import is_package_frame

_REDACTED = "***REDACTED***"


def _package_frame_locals(error: BaseException) -> list[dict[str, object]]:
    """Return locals for every package frame in an exception traceback."""
    frames: list[dict[str, object]] = []
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            frames.append(dict(frame.f_locals))
        trace = trace.tb_next
    return frames


# ---------------------------------------------------------------------------
# Linear auth-scheme token redaction (ReDoS regression)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("scheme", ["Bearer", "Basic"])
def test_long_all_letter_auth_token_does_not_backtrack_quadratically(
    scheme: str,
) -> None:
    token = "a" * 50_000
    started = time.monotonic()
    assert _redact_message(f"{scheme} {token}") == f"{scheme} {token}"
    assert time.monotonic() - started < 2.0

    mixed = "a" * 25_000 + "B"
    started = time.monotonic()
    assert _redact_message(f"{scheme} {mixed}") == _REDACTED
    assert time.monotonic() - started < 2.0


# ---------------------------------------------------------------------------
# Alternate Pydantic validation entry points redact rejected input
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("settings_type", "method_name", "payload"),
    [
        (Settings, "model_validate_json", '{bad "secret-json-marker"'),
        (Settings, "model_validate_json", '"secret-json-marker"'),
        (Settings, "model_validate_json", '{"retry_attempts": 1} secret-json-marker'),
        (KafkaSettings, "model_validate_json", '{bad "secret-json-marker"'),
        (KafkaSettings, "model_validate_json", '"secret-json-marker"'),
        (Settings, "model_validate_strings", "secret-json-marker"),
        (KafkaSettings, "model_validate_strings", "secret-json-marker"),
    ],
)
def test_json_and_string_validation_errors_never_retain_input(
    settings_type: type[Any],
    method_name: str,
    payload: str,
) -> None:
    marker = "secret-json-marker"
    with pytest.raises(ValidationError) as exc_info:
        getattr(settings_type, method_name)(payload)

    error = exc_info.value
    assert error.__cause__ is None
    assert error.__context__ is None
    assert all(detail["input"] is None for detail in error.errors())
    assert marker not in error.json()
    assert marker not in str(error)
    assert marker not in repr(error)
    assert marker not in "".join(traceback.format_exception(error))
    for frame_locals in _package_frame_locals(error):
        assert marker not in repr(frame_locals)


def test_valid_json_secret_is_redacted_when_validation_fails() -> None:
    marker = "json-validation-secret-marker"
    raw = f'{{"host": "bad host", "password": "{marker}"}}'

    with pytest.raises(ConfigurationError) as exc_info:
        RedisSettings.model_validate_json(raw)

    error = exc_info.value
    assert "bad host" not in str(error)
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    for frame_locals in _package_frame_locals(error):
        assert marker not in repr(frame_locals)


def test_alternate_validation_entry_points_still_accept_valid_input() -> None:
    assert Settings.model_validate_json('{"retry_attempts": 8}').retry_attempts == 8
    assert KafkaSettings.model_validate_json('{"retries": 8}').retries == 8
    assert Settings.model_validate_strings({"serializer": "json"}).serializer == "json"


# ---------------------------------------------------------------------------
# Secret-file source uses the same canonical scalar grammar as env/dotenv
# ---------------------------------------------------------------------------


def test_secrets_dir_scalar_values_use_canonical_grammar(tmp_path: Path) -> None:
    (tmp_path / "SCRAPY_KAFKA_RETRIES").write_text("8\n", encoding="utf-8")
    (tmp_path / "SCRAPY_KAFKA_SSL_CHECK_HOSTNAME").write_text("true", encoding="utf-8")

    settings = KafkaSettings(_secrets_dir=tmp_path)

    assert settings.retries == 8
    assert settings.ssl_check_hostname is True


def test_secrets_dir_invalid_scalar_rejects_with_setting_name(tmp_path: Path) -> None:
    marker = "secrets-dir-marker"
    (tmp_path / "SCRAPY_KAFKA_RETRIES").write_text(marker, encoding="utf-8")

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(_secrets_dir=tmp_path)

    error = exc_info.value
    assert error.setting_name == "retries"
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)


# ---------------------------------------------------------------------------
# Reactor Deferred views receive independent exception/Failure objects
# ---------------------------------------------------------------------------


class _FakeReactor:
    def __init__(self) -> None:
        self.calls: list[Any] = []

    def callLater(self, _delay: float, callback: Any) -> Any:
        call = _FakeDelayedCall(callback)
        self.calls.append(call)
        return call


class _FakeDelayedCall:
    def __init__(self, callback: Any) -> None:
        self.callback = callback
        self.cancelled = False

    def active(self) -> bool:
        return not self.cancelled

    def cancel(self) -> None:
        self.cancelled = True


def test_submission_failure_deferred_views_are_independent(monkeypatch) -> None:
    fake_reactor = _FakeReactor()
    raised: list[RuntimeError] = []

    def reject(*_args: object, **_kwargs: object) -> Deferred[object]:
        error = RuntimeError("submission failed")
        error.add_note("original-note")
        raised.append(error)
        raise error

    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", reject)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="submission-isolation",
    )
    assert operation.called
    assert bounded.called
    assert operation.result.value is not bounded.result.value
    assert operation.result.tb is None
    assert bounded.result.tb is None
    assert raised[0].__traceback__ is None

    seen: list[tuple[tuple[object, ...], list[str]]] = []

    def mutate(failure: Any) -> Any:
        failure.value.args = ("mutated", failure.value.args[0])
        failure.value.add_note("mutated-note")
        return failure

    operation.addErrback(mutate)
    bounded.addErrback(
        lambda failure: (
            seen.append(
                (failure.value.args, list(getattr(failure.value, "__notes__", ())))
            )
            or failure
        )
    )

    assert seen == [(("submission failed",), ["original-note"])]


def test_worker_failure_deferred_views_are_independent(monkeypatch) -> None:
    fake_reactor = _FakeReactor()
    worker: Deferred[object] = Deferred()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    monkeypatch.setattr(reactor_module, "deferToThread", lambda *_a, **_k: worker)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="worker-isolation",
    )
    bounded_failures: list[Any] = []
    bounded.addErrback(bounded_failures.append)
    worker.errback(RuntimeError("worker failed"))

    operation_failures: list[Any] = []
    operation.addErrback(operation_failures.append)

    assert len(operation_failures) == 1
    assert len(bounded_failures) == 1
    assert operation_failures[0] is not bounded_failures[0]
    assert operation_failures[0].value is not bounded_failures[0].value

    bounded_failures[0].value = ValueError("mutated")
    bounded_failures[0].value.args = ("changed",)
    assert isinstance(operation_failures[0].value, RuntimeError)
    assert operation_failures[0].value.args == ("worker failed",)


def test_bounded_deferred_source_failure_views_are_independent(monkeypatch) -> None:
    fake_reactor = _FakeReactor()
    monkeypatch.setattr(reactor_module, "_reactor", lambda: fake_reactor)
    source: Deferred[object] = Deferred()

    bounded = bounded_deferred(source, timeout=1.0, operation="source-isolation")
    bounded_failures: list[Any] = []
    bounded.addErrback(bounded_failures.append)
    source_failures: list[Any] = []
    source.addErrback(source_failures.append)

    source.errback(RuntimeError("source failed"))

    assert len(bounded_failures) == 1
    assert len(source_failures) == 1
    assert bounded_failures[0] is not source_failures[0]
    assert bounded_failures[0].value is not source_failures[0].value

    bounded_failures[0].value.args = ("changed",)
    assert source_failures[0].value.args == ("source failed",)


# ---------------------------------------------------------------------------
# Float vs integer canonical zero grammar (documented asymmetry)
# ---------------------------------------------------------------------------


def test_signed_zero_text_policy_is_documented_asymmetric() -> None:
    # ``-0`` is rejected as non-canonical integer text, but accepted as a valid
    # canonical float spelling that preserves IEEE-754 negative zero.
    with pytest.raises(ConfigurationError):
        parse_int_setting("-0", "LIMIT")

    negative_zero = parse_float_setting("-0", "RATE")
    assert negative_zero == 0.0
    assert math.copysign(1.0, negative_zero) == -1.0
    assert math.copysign(1.0, parse_float_setting("-0.0", "RATE")) == -1.0


# ---------------------------------------------------------------------------
# Quoted/prefixed assignment redaction preserves delimiters and fixed points
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "leaked"),
    [
        ("{'password': '<redacted>'}", "<redacted>"),
        ("{'password': 'hunter two'}", "hunter"),
        ("{b'password': b'hunter2,more'}", "hunter2,more"),
        ("{b'password': b'hunter2'}", "hunter2"),
        ("{'password': b'hunter2,more'}", "hunter2,more"),
        ("{'password': r'raw-secret, tail'}", "raw-secret"),
        ('{b"password": b"hunter2, more"}', "hunter2"),
        ("log[password='hunter2']", "hunter2"),
    ],
)
def test_quoted_and_prefixed_assignments_are_fixed_points(
    raw: str, leaked: str
) -> None:
    redacted = _redact_message(raw)
    assert leaked not in redacted
    assert _REDACTED in redacted
    assert _redact_message(redacted) == redacted
    assert redacted[-1] in {"}", "]"}
    assert redacted[0] in {"{", "l"}


def test_quoted_assignment_redaction_keeps_closing_delimiter() -> None:
    redacted = _redact_message("{'password': '<redacted>'}")

    assert redacted == "{'password'=***REDACTED***}"
    assert _redact_message(redacted) == redacted


# ---------------------------------------------------------------------------
# Hostile metadata cannot defeat validation/telemetry boundaries
# ---------------------------------------------------------------------------


class _HostileBound:
    def __init__(self, marker: str) -> None:
        self.marker = marker

    def _explode(self) -> Any:
        raise RuntimeError(self.marker)

    def __lt__(self, _other: object) -> bool:
        return self._explode()

    def __gt__(self, _other: object) -> bool:
        return self._explode()

    def __le__(self, _other: object) -> bool:
        return self._explode()

    def __ge__(self, _other: object) -> bool:
        return self._explode()

    def __float__(self) -> float:
        return self._explode()

    def __int__(self) -> int:
        return self._explode()

    def __repr__(self) -> str:
        return self._explode()


def test_serialization_boundary_ignores_hostile_monitor_metadata() -> None:
    marker = "hostile-monitor-metadata-marker"

    class _HostileBackend:
        def __getattr__(self, name: str) -> Any:
            raise RuntimeError(f"{marker}:{name}")

    @serialization_error_boundary(
        "serialization failed",
        serializer="json",
        monitor_operation="encode",
        monitor_messages={"encode failed"},
    )
    def fail(backend: object) -> None:
        del backend
        raise SerializationError("encode failed")

    with pytest.raises(SerializationError) as exc_info:
        fail(_HostileBackend())

    error = exc_info.value
    assert str(error) == "serialization failed"
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    for frame_locals in _package_frame_locals(error):
        assert marker not in repr(frame_locals)


def test_serialization_boundary_handles_no_positional_args() -> None:
    @serialization_error_boundary(
        "serialization failed",
        serializer="json",
        monitor_operation="encode",
        monitor_messages={"encode failed"},
    )
    def fail() -> None:
        raise SerializationError("encode failed")

    with pytest.raises(SerializationError, match="serialization failed"):
        fail()


def test_identity_lookups_fail_closed_on_hostile_metadata() -> None:
    marker = "hostile-identity-marker"

    class _HostileSettings:
        def get(self, _key: str) -> object:
            raise RuntimeError(marker)

    class _HostileSpider:
        @property
        def crawler(self) -> object:
            raise RuntimeError(marker)

    class _HostileCrawler:
        @property
        def settings(self) -> object:
            raise RuntimeError(marker)

    assert project_name_from_settings(_HostileSettings()) == "default"
    assert project_name_from_spider(_HostileSpider()) == "default"
    assert (
        project_name_from_spider(SimpleNamespace(crawler=_HostileCrawler()))
        == "default"
    )


def test_validate_key_name_rejects_hostile_max_length_bound() -> None:
    marker = "hostile-key-length-marker"
    bound = _HostileBound(marker)

    with pytest.raises(ValueError) as exc_info:
        validate_key_name("queue", "key", max_length=bound)  # type: ignore[arg-type]

    error = exc_info.value
    assert str(error) == (
        "Invalid key. Only alphanumeric, dots, underscores, hyphens, and colons "
        "allowed."
    )
    assert marker not in "".join(traceback.format_exception(error))
    for frame_locals in _package_frame_locals(error):
        assert marker not in repr(frame_locals)

    with pytest.raises(ValueError):
        validate_key_name("queue", "key", max_length=True)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        validate_key_name("queue", "key", max_length=-1)


def test_scalar_parsers_reject_hostile_numeric_bounds() -> None:
    marker = "hostile-numeric-bound-marker"
    bound = _HostileBound(marker)

    for parser, kwargs in (
        (parse_int_setting, {"minimum": bound}),
        (parse_int_setting, {"maximum": bound}),
        (parse_float_setting, {"minimum": bound}),
        (parse_float_setting, {"maximum": bound}),
    ):
        with pytest.raises(ConfigurationError) as exc_info:
            parser("5", "LIMIT", **kwargs)

        error = exc_info.value
        assert error.setting_name == "LIMIT"
        assert "bound must be" in str(error)
        assert marker not in str(error)
        assert marker not in repr(error.__dict__)
        assert marker not in "".join(traceback.format_exception(error))
        for frame_locals in _package_frame_locals(error):
            assert marker not in repr(frame_locals)

    for value in (float("nan"), float("inf"), float("-inf"), True):
        with pytest.raises(ConfigurationError):
            parse_float_setting("5", "LIMIT", minimum=value)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError):
        parse_int_setting("5", "LIMIT", minimum=True)  # type: ignore[arg-type]


def test_monitor_on_error_sanitizes_operation_tags() -> None:
    stats = MagicMock()
    monitor = ScrapyStatsMonitor(stats)
    marker = "monitor-operation-secret-marker"
    hostile = _HostileBound(marker)

    for operation in (
        f"password={marker}",
        f"Bearer {marker}",
        "AKIAIOSFODNN7EXAMPLE",
        hostile,
    ):
        monitor.on_error(operation, RuntimeError("failed"))  # type: ignore[arg-type]
    monitor.on_error("push", RuntimeError("failed"))

    keys = [call.args[0] for call in stats.inc_value.call_args_list]
    assert "errors/push" in keys
    assert keys.count("errors/redacted") == 4
    assert marker not in repr(keys)
    assert all(key.startswith("errors/") for key in keys)
