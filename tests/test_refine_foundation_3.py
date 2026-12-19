"""Regression tests for foundation-layer validation and boundary refinement (3)."""

from __future__ import annotations

import math

import pytest

from scrapy_extension.core.types import normalize_pop_timeout
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import KafkaSettings, MongoDBSettings
from scrapy_extension.settings.mongodb import (
    validate_mongodb_transport_security,
    validate_mongodb_uri,
    validate_mongodb_write_concern,
)
from scrapy_extension.utils._config import (
    parse_bool_setting,
    parse_float_setting,
    parse_int_setting,
)
from scrapy_extension.utils.identity import resolve_identity_template

# ---------------------------------------------------------------------------
# MongoDB settings validators: preserve safe static messages
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["tls_ca_file", "tls_cert_file", "tls_key_file"])
@pytest.mark.parametrize("value", ["", "   "])
def test_mongodb_blank_tls_path_safe_message_survives_settings_boundary(
    field: str, value: str
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(tls_enabled=True, **{field: value})

    assert exc_info.value.setting_name == field
    assert (
        exc_info.value.args[0]
        == "MongoDB TLS certificate paths must be non-empty when set."
    )


def test_mongodb_uri_safe_message_survives_settings_boundary() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(uri="localhost:27017")  # type: ignore[arg-type]

    assert exc_info.value.setting_name == "uri"
    assert (
        exc_info.value.args[0]
        == "uri must start with 'mongodb://' or 'mongodb+srv://'."
    )


def test_mongodb_transport_safe_message_survives_settings_boundary() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(
            uri="mongodb://remote.example:27017",
            username="crawler",
            password="secret",
        )

    assert exc_info.value.setting_name == "tls_enabled"
    assert exc_info.value.args[0] == (
        "Authenticated MongoDB connections require verified TLS unless they "
        "are direct standalone loopback development connections."
    )


@pytest.mark.parametrize(
    "uri", ["mongodb://bad!host:27017/", "mongodb+srv://bad host/"]
)
def test_mongodb_public_helper_boundary_still_sanitizes_direct_callers(
    uri: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_uri(uri)

    assert exc_info.value.args[0] == "MongoDB configuration is invalid."


def test_mongodb_transport_helper_boundary_still_sanitizes_direct_callers() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_transport_security(
            mode="standalone",  # type: ignore[arg-type]
            uri="mongodb://localhost:27017",
            replica_set_members=[],
            mongos_routers=[],
            tls_enabled=False,
            tls_allow_invalid_certificates=False,
            username=None,
            password=None,
            auth_mechanism=None,
        )

    assert exc_info.value.args[0] == "MongoDB configuration is invalid."


# ---------------------------------------------------------------------------
# Kafka acks: reject lax pydantic union coercions
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("acks", [1.0, 1.5])
def test_kafka_acks_rejects_non_integer_lax_coercion(acks: float) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(acks=acks)  # type: ignore[arg-type]

    assert exc_info.value.setting_name == "acks"
    assert exc_info.value.args[0] == "Kafka acks must be 1 or 'all'."


def test_kafka_acks_keeps_documented_values() -> None:
    assert KafkaSettings(acks=1).acks == 1
    assert KafkaSettings(acks="1").acks == 1
    assert KafkaSettings(acks="all").acks == "all"

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(acks=True)  # type: ignore[arg-type]
    assert exc_info.value.args[0] == "Kafka acks must be 1 or 'all', not a boolean."


# ---------------------------------------------------------------------------
# MongoDB write concern: canonical base-10 text only
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "w",
    ["+1", "01", "1_0", "1.0", "1e0", "-1", "1" * 5000],
)
def test_mongodb_write_concern_rejects_non_canonical_numeric_text(w: str) -> None:
    with pytest.raises(ConfigurationError):
        validate_mongodb_write_concern(w, None)


@pytest.mark.parametrize("timeout", ["+0", "01", "1_0", "0x10", "1" * 5000])
def test_mongodb_write_timeout_rejects_non_canonical_numeric_text(
    timeout: str,
) -> None:
    with pytest.raises(ConfigurationError):
        validate_mongodb_write_concern(1, timeout)


@pytest.mark.parametrize(
    ("w", "timeout", "expected"),
    [
        ("1", "0", (1, 0)),
        (" 2 ", " 50 ", (2, 50)),
        ("majority", None, ("majority", None)),
        ("  majority  ", 25, ("majority", 25)),
    ],
)
def test_mongodb_write_concern_accepts_canonical_text(
    w: str, timeout: object, expected: tuple[int | str, int | None]
) -> None:
    assert validate_mongodb_write_concern(w, timeout) == expected


def test_mongodb_settings_rejects_non_canonical_w_with_safe_message() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(w="+1")

    assert exc_info.value.setting_name == "w"
    assert (
        exc_info.value.args[0] == "MongoDB w must be a positive integer or 'majority'."
    )


# ---------------------------------------------------------------------------
# Identity template substitution: single pass
# ---------------------------------------------------------------------------


def test_identity_substitution_does_not_rescan_inserted_values() -> None:
    resolved = resolve_identity_template(
        "queue:{project}:{spider}",
        project_name="{spider}",
        spider_name="worker",
    )

    assert resolved == "queue:{spider}:worker"


def test_identity_substitution_leaves_unknown_and_unset_placeholders() -> None:
    assert (
        resolve_identity_template(
            "{project}:{spider}:{other}",
            project_name="proj",
            spider_name=None,
        )
        == "proj:{spider}:{other}"
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"project_name": "a:b", "spider_name": "spider"},
        {"project_name": "project", "spider_name": "a:b"},
    ],
)
def test_identity_substitution_still_rejects_colon_delimiters(
    kwargs: dict[str, str],
) -> None:
    with pytest.raises(ValueError, match="delimiter"):
        resolve_identity_template("{project}:{spider}", **kwargs)


# ---------------------------------------------------------------------------
# Component scalar parsers: strict canonical grammar and exact types
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw",
    ["+1", "01", "1_0", " 1 ", "1 ", " 1", "1.0", "1e2", "0x10", "\uff11"],
)
def test_parse_int_setting_rejects_non_canonical_text(raw: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        parse_int_setting(raw, "LIMIT")

    assert exc_info.value.setting_name == "LIMIT"


@pytest.mark.parametrize(
    "raw",
    ["+1", "01", "1_0", " 1.5 ", "1e2", ".5", "5.", "nan", "inf", "\uff11.\uff15"],
)
def test_parse_float_setting_rejects_non_canonical_text(raw: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        parse_float_setting(raw, "RATE")

    assert exc_info.value.setting_name == "RATE"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [(0, 0), (5, 5), ("0", 0), ("12", 12), ("-1", -1), ("-10", -10)],
)
def test_parse_int_setting_accepts_canonical_values(raw: object, expected: int) -> None:
    assert parse_int_setting(raw, "LIMIT") == expected


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (0, 0.0),
        (2, 2.0),
        (0.5, 0.5),
        ("0", 0.0),
        ("1", 1.0),
        ("0.01", 0.01),
        ("30.5", 30.5),
        ("-1.5", -1.5),
    ],
)
def test_parse_float_setting_accepts_canonical_values(
    raw: object, expected: float
) -> None:
    assert parse_float_setting(raw, "RATE") == expected


class _HostileStr(str):
    """String subclass whose protocol methods must never be invoked."""

    def lower(self) -> str:  # type: ignore[override]
        raise AssertionError("str.lower must not be called")

    def __int__(self) -> int:
        raise AssertionError("str.__int__ must not be called")

    def __float__(self) -> float:
        raise AssertionError("str.__float__ must not be called")


class _HostileInt(int):
    def __int__(self) -> int:
        raise AssertionError("int.__int__ must not be called")


class _HostileFloat(float):
    def __float__(self) -> float:
        raise AssertionError("float.__float__ must not be called")

    def __repr__(self) -> str:
        raise AssertionError("float.__repr__ must not be called")


@pytest.mark.parametrize("parser", [parse_int_setting, parse_float_setting])
def test_numeric_parsers_reject_str_subclasses_without_protocol_dispatch(
    parser,
) -> None:
    with pytest.raises(ConfigurationError):
        parser(_HostileStr("1"), "LIMIT")


def test_parse_int_setting_rejects_int_subclass() -> None:
    with pytest.raises(ConfigurationError):
        parse_int_setting(_HostileInt(1), "LIMIT")


def test_parse_float_setting_rejects_float_subclass() -> None:
    with pytest.raises(ConfigurationError):
        parse_float_setting(_HostileFloat(1.0), "RATE")


def test_parse_bool_setting_rejects_str_subclass_without_lower_dispatch() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        parse_bool_setting(_HostileStr("true"), "FLAG")

    assert exc_info.value.setting_name == "FLAG"


def test_parse_bool_setting_rejects_int_subclass() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        parse_bool_setting(_HostileInt(1), "FLAG")

    assert exc_info.value.setting_name == "FLAG"


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (True, True),
        (False, False),
        (1, True),
        (0, False),
        ("TRUE", True),
        ("false", False),
    ],
)
def test_parse_bool_setting_accepts_documented_spellings(
    raw: object, expected: bool
) -> None:
    assert parse_bool_setting(raw, "FLAG") is expected


# ---------------------------------------------------------------------------
# Pop timeout normalization: no hostile repr echo
# ---------------------------------------------------------------------------


def test_normalize_pop_timeout_rejects_hostile_subclass_without_repr() -> None:
    hostile = _HostileFloat(1.0)

    with pytest.raises(ValueError) as exc_info:
        normalize_pop_timeout(hostile)  # type: ignore[arg-type]

    assert str(exc_info.value) == "timeout must be a finite non-negative number"


@pytest.mark.parametrize("timeout", [True, False, None, "1", object()])
def test_normalize_pop_timeout_rejects_non_numeric_without_repr(
    timeout: object,
) -> None:
    with pytest.raises(ValueError) as exc_info:
        normalize_pop_timeout(timeout)  # type: ignore[arg-type]

    assert str(exc_info.value) == "timeout must be a finite non-negative number"


@pytest.mark.parametrize("timeout", [0, 1, 0.5, 1.0])
def test_normalize_pop_timeout_accepts_finite_non_negative_numbers(
    timeout: float,
) -> None:
    assert normalize_pop_timeout(timeout) == float(timeout)


@pytest.mark.parametrize("timeout", [-1.0, math.nan, math.inf, -math.inf])
def test_normalize_pop_timeout_rejects_invalid_float_values(timeout: float) -> None:
    with pytest.raises(ValueError, match="finite non-negative"):
        normalize_pop_timeout(timeout)
