"""Round-7 regression tests for settings sources, booleans, reactor, and monitor."""

from __future__ import annotations

from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from scrapy.settings import Settings as ScrapySettings

import scrapy_extension.utils.reactor as reactor_module
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.monitor import ScrapyStatsMonitor
from scrapy_extension.settings import KafkaSettings
from scrapy_extension.utils._config import get_bool_setting
from scrapy_extension.utils.reactor import defer_to_thread_ordered

# ---------------------------------------------------------------------------
# Boolean component settings enforce the documented strict grammar
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("raw", [2, -1, 1.0, 0.0, " 1 ", " 0 ", "yes"])
def test_get_bool_setting_rejects_scrapy_getbool_coercions(raw: object) -> None:
    settings = ScrapySettings({"FLAG": raw})

    with pytest.raises(ConfigurationError) as exc_info:
        get_bool_setting(settings, "FLAG")

    assert exc_info.value.setting_name == "FLAG"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (True, True),
        (False, False),
        (1, True),
        (0, False),
        ("1", True),
        ("0", False),
        ("true", True),
        ("FALSE", False),
        ("TrUe", True),
        ("False", False),
    ],
)
def test_get_bool_setting_accepts_documented_spellings_through_scrapy_settings(
    raw: object, expected: bool
) -> None:
    assert get_bool_setting(ScrapySettings({"FLAG": raw}), "FLAG") is expected


def test_get_bool_setting_keeps_getbool_only_test_double_support() -> None:
    class _Double:
        def get(self, name: str, default: Any = None) -> Any:
            del name
            return default

        def getbool(self, name: str, default: bool = False) -> bool:
            del name, default
            return True

    assert get_bool_setting(_Double(), "FLAG") is True


# ---------------------------------------------------------------------------
# Higher-priority sources override malformed lower-priority complex values
# ---------------------------------------------------------------------------


def test_environment_complex_list_overrides_invalid_dotenv_json(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    dotenv = tmp_path / ".env"
    dotenv.write_text("SCRAPY_KAFKA_CLUSTER_BROKERS=not-json\n", encoding="utf-8")
    monkeypatch.setenv(
        "SCRAPY_KAFKA_CLUSTER_BROKERS", '["localhost:9092","localhost:9093"]'
    )

    settings = KafkaSettings(mode="cluster", _env_file=dotenv)

    assert settings.cluster_brokers == ["localhost:9092", "localhost:9093"]


def test_init_complex_list_overrides_invalid_environment_json(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_CLUSTER_BROKERS", "not-json")

    settings = KafkaSettings(mode="cluster", cluster_brokers=["localhost:9092"])

    assert settings.cluster_brokers == ["localhost:9092"]


def test_environment_complex_list_overrides_invalid_secret_file_json(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / "SCRAPY_KAFKA_CLUSTER_BROKERS").write_text("not-json", encoding="utf-8")
    monkeypatch.setenv("SCRAPY_KAFKA_CLUSTER_BROKERS", '["localhost:9092"]')

    settings = KafkaSettings(mode="cluster", _secrets_dir=tmp_path)

    assert settings.cluster_brokers == ["localhost:9092"]


def test_unshadowed_invalid_complex_json_still_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SCRAPY_KAFKA_CLUSTER_BROKERS", "not-json")

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings()

    assert exc_info.value.setting_name == "settings"


# ---------------------------------------------------------------------------
# Reactor exception views stay independent for falsy exception subclasses
# ---------------------------------------------------------------------------


class _FalsySubmissionError(RuntimeError):
    def __bool__(self) -> bool:
        return False


def test_submission_failure_falsy_exception_views_are_independent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    raised_error = _FalsySubmissionError("submission failed")
    raised_error.add_note("original-note")

    def reject(*_args: object, **_kwargs: object) -> Any:
        raise raised_error

    monkeypatch.setattr(reactor_module, "deferToThread", reject)

    operation, bounded = defer_to_thread_ordered(
        lambda: None,
        timeout=1.0,
        operation="falsy-submission-isolation",
    )

    assert operation.called
    assert bounded.called
    operation_value = operation.result.value
    bounded_value = bounded.result.value
    assert operation_value is not raised_error
    assert bounded_value is not raised_error
    assert operation_value is not bounded_value
    assert operation_value.args == ("submission failed",)
    assert bounded_value.args == ("submission failed",)
    assert operation_value.__notes__ == ["original-note"]
    assert bounded_value.__notes__ == ["original-note"]
    assert raised_error.__traceback__ is None


# ---------------------------------------------------------------------------
# Stats monitor rejects unsanitized breaker states as stat keys
# ---------------------------------------------------------------------------


class _HostileState(str):
    def __new__(cls, value: str) -> _HostileState:
        return str.__new__(cls, value)

    def __str__(self) -> str:
        raise AssertionError("unsafe breaker state must not be formatted")


def test_monitor_on_breaker_state_sanitizes_unknown_states() -> None:
    stats = MagicMock()
    monitor = ScrapyStatsMonitor(stats)
    marker = "breaker-state-secret-marker"

    for state in (
        f"password={marker}",
        f"Bearer {marker}",
        "AKIAIOSFODNN7EXAMPLE",
        "open/extra",
        _HostileState(marker),
        None,
        1,
    ):
        monitor.on_breaker_state("redis-backend", state)  # type: ignore[arg-type]
    monitor.on_breaker_state("redis-backend", "open")
    monitor.on_breaker_state("redis-backend", "half_open")
    monitor.on_breaker_state("redis-backend", "closed")

    keys = [call.args[0] for call in stats.inc_value.call_args_list]
    assert keys[:7] == ["breaker/redacted"] * 7
    assert keys[7:] == ["breaker/open", "breaker/half_open", "breaker/closed"]
    assert marker not in repr(keys)
