"""Property-based invariants for pure queue, codec, settings, and naming seams.

These properties complement the hand-picked boundary vectors in the focused
regression suites with deterministic Hypothesis fuzzing over small inputs. Each
test asserts a documented contract: lossless codec round-trips, canonical
settings/endpoint grammar, envelope allowlist and stamp classification,
redaction fixed points and secret removal, snapshot manifest/chunk key
round-trips, and strategy ordering/state invariants under randomized
operations.
"""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import itertools
import json
import math
import re
from datetime import UTC, date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from pydantic import SecretBytes, SecretStr

from scrapy_extension.backends._redaction import (
    _diagnostic_repr,
    _redact,
    _RedactedStr,
)
from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.core.types import validate_key_name
from scrapy_extension.exceptions import (
    ConfigurationError,
    QueueError,
)
from scrapy_extension.exceptions.base import _redact_message
from scrapy_extension.queue.queue import (
    _ENVELOPE_PROJECT_FIELD,
    _ENVELOPE_SPIDER_FIELD,
    _REQUEST_CLASSES,
    BackendQueue,
    _EnvelopeIdentityMismatch,
)
from scrapy_extension.queue.snapshot import (
    _MANIFEST_VERSION,
    MAX_SNAPSHOT_CHUNKS,
    SnapshotRepository,
    _Manifest,
)
from scrapy_extension.queue.strategies._names import strategy_queue_name
from scrapy_extension.queue.strategies.priority import PriorityQueueStrategy
from scrapy_extension.queue.strategies.ring_buffer import RingBufferQueueStrategy
from scrapy_extension.queue.strategies.time_wheel import TimeWheelQueueStrategy
from scrapy_extension.settings import KafkaTopicNameGeneration
from scrapy_extension.settings._broker_endpoints import (
    KAFKA_BROKER_ENDPOINTS_ERROR,
    ROCKETMQ_NAMESRV_ENDPOINTS_ERROR,
    normalize_kafka_broker_endpoints,
    normalize_rocketmq_namesrv_endpoints,
)
from scrapy_extension.settings._endpoint_validation import (
    parse_endpoint_host,
    parse_endpoint_port,
)
from scrapy_extension.settings._transport_security import is_loopback_host
from scrapy_extension.utils._config import (
    parse_bool_setting,
    parse_float_setting,
    parse_int_setting,
)
from scrapy_extension.utils.identity import resolve_identity_template


def _hyp(max_examples: int) -> settings:
    """Deterministic, deadline-free Hypothesis settings with a small budget."""
    return settings(
        max_examples=max_examples,
        derandomize=True,
        deadline=None,
        suppress_health_check=[HealthCheck.too_slow],
    )


# ---------------------------------------------------------------------------
# JSON codec
# ---------------------------------------------------------------------------

_CODEC_TAG = "__scrapy_extension_json_type__"
_CODEC_DATA = "data"


class _UnsupportedValue:
    """A caller type the codec deliberately does not know how to serialize."""


_PY_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(1 << 63), max_value=1 << 63),
    st.floats(width=64, allow_nan=False, allow_infinity=False),
    st.one_of(
        st.text(max_size=16),
        st.sampled_from(["a\ud800b", "\udfff", "emoji-\U0001f600"]),
    ),
    st.binary(max_size=24),
    st.dates(min_value=date(2000, 1, 1), max_value=date(2099, 12, 31)),
    st.one_of(
        st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2099, 12, 31)),
        st.datetimes(
            min_value=datetime(2000, 1, 1),
            max_value=datetime(2099, 12, 31),
            timezones=st.sampled_from(
                (
                    UTC,
                    timezone(timedelta(hours=5, minutes=30)),
                    timezone(timedelta(hours=-7)),
                )
            ),
        ),
    ),
)

_MARKER_SHAPED_DICTS = st.one_of(
    st.fixed_dictionaries({"__b64__": st.sampled_from(("YWJj", "A", "", "!!!!"))}),
    st.fixed_dictionaries(
        {
            _CODEC_TAG: st.sampled_from(("bytes", "datetime", "date", "dict")),
            _CODEC_DATA: st.one_of(
                st.text(max_size=10),
                st.integers(),
                st.lists(
                    st.lists(st.text(max_size=4), min_size=2, max_size=2),
                    max_size=3,
                ),
            ),
        }
    ),
    st.fixed_dictionaries(
        {
            _CODEC_TAG: st.lists(st.text(max_size=3), max_size=1),
            _CODEC_DATA: st.text(max_size=6),
        }
    ),
    st.dictionaries(
        st.sampled_from((_CODEC_TAG, _CODEC_DATA, "__b64__")),
        st.one_of(st.none(), st.text(max_size=8), st.binary(max_size=8)),
        min_size=1,
        max_size=2,
    ),
)

_RECURSIVE_PAYLOADS = st.recursive(
    st.one_of(_PY_SCALARS, _MARKER_SHAPED_DICTS),
    lambda children: st.one_of(
        st.lists(children, max_size=3),
        st.dictionaries(st.text(max_size=8), children, max_size=3),
    ),
    max_leaves=4,
)

_BAD_CODEC_VALUES = st.one_of(
    st.sampled_from((float("nan"), float("inf"), float("-inf"))),
    st.builds(_UnsupportedValue),
)

_SECRET_TOKEN = st.text(
    alphabet="abcdefghijklmnopqrstuvwxyz0123456789",
    min_size=3,
    max_size=12,
).map(lambda value: f"Z{value}Z")


@_hyp(200)
@given(payload=_RECURSIVE_PAYLOADS)
def test_json_serializer_round_trips_recursive_values_with_escaped_markers(
    payload: object,
) -> None:
    serializer = JSONSerializer()
    wire = serializer.serialize(payload)
    restored = serializer.deserialize(wire)
    assert restored == payload
    # Re-encoding equality also pins bool/int, date/datetime, -0.0, and
    # marker-shaped dictionaries to their exact wire representation.
    assert serializer.serialize(restored) == wire


@_hyp(100)
@given(bad=_BAD_CODEC_VALUES, depth=st.integers(min_value=0, max_value=3))
def test_json_serializer_rejects_non_finite_and_unsupported_values(
    bad: object, depth: int
) -> None:
    payload: object = bad
    for index in range(depth):
        payload = [payload] if index % 2 == 0 else {"nested": payload}
    serializer = JSONSerializer()
    if isinstance(bad, float):
        with pytest.raises(ValueError, match="finite"):
            serializer.serialize(payload)
    else:
        with pytest.raises(TypeError, match="not JSON serializable"):
            serializer.serialize(payload)


@_hyp(80)
@given(
    token=_SECRET_TOKEN,
    use_bytes=st.booleans(),
    depth=st.integers(min_value=0, max_value=2),
)
def test_json_serializer_secret_wrappers_fail_without_echoing_secret(
    token: str, use_bytes: bool, depth: int
) -> None:
    secret: SecretStr | SecretBytes = (
        SecretBytes(token.encode("ascii")) if use_bytes else SecretStr(token)
    )
    payload: object = secret
    for index in range(depth):
        payload = [payload] if index % 2 == 0 else {"secret": payload}
    with pytest.raises(TypeError, match="cannot be JSON serialized") as exc_info:
        JSONSerializer().serialize(payload)
    assert token not in str(exc_info.value)
    assert token not in repr(exc_info.value)


@_hyp(80)
@given(
    mapping=st.dictionaries(
        st.integers(min_value=-20, max_value=20),
        st.integers(),
        min_size=1,
        max_size=3,
    )
)
def test_json_serializer_rejects_non_string_mapping_keys(
    mapping: dict[int, int],
) -> None:
    with pytest.raises(TypeError, match="keys must be strings"):
        JSONSerializer().serialize(mapping)


# ---------------------------------------------------------------------------
# Envelope, request allowlist, and priority validation
# ---------------------------------------------------------------------------


@_hyp(100)
@given(
    path=st.one_of(
        st.sampled_from(tuple(_REQUEST_CLASSES)),
        st.text(max_size=32),
    )
)
def test_request_class_allowlist_resolves_only_registered_classes(path: str) -> None:
    queue_view = SimpleNamespace(_spider=None)
    payload = {"_class": path, "url": "https://example.com/"}
    if path in _REQUEST_CLASSES:
        request = BackendQueue._request_from_dict(queue_view, payload)
        assert type(request) is _REQUEST_CLASSES[path]
    else:
        with pytest.raises(ValueError, match="Unsupported queued request class"):
            BackendQueue._request_from_dict(queue_view, payload)


_PRIORITY_CANDIDATES = st.one_of(
    st.booleans(),
    st.none(),
    st.text(max_size=5),
    st.integers(min_value=-(10**30), max_value=10**30),
    st.floats(width=64),
    st.lists(st.integers(min_value=-2, max_value=2), max_size=2),
    st.sampled_from((2**53, 2**53 + 1, 10**308, 10**309, -(10**309))),
)


@_hyp(120)
@given(value=_PRIORITY_CANDIDATES)
def test_serialized_priority_validation_normalizes_only_finite_integers(
    value: object,
) -> None:
    payload: dict[str, object] = {"priority": value}
    try:
        valid = (
            not isinstance(value, bool)
            and isinstance(value, (int, float))
            and math.isfinite(value)
            and float(value).is_integer()
        )
    except (OverflowError, TypeError, ValueError):
        valid = False
    if valid:
        BackendQueue._validate_serialized_priority(payload)
        assert type(payload["priority"]) is int
        assert payload["priority"] == int(value)  # type: ignore[arg-type]
    else:
        with pytest.raises(TypeError, match="finite integer"):
            BackendQueue._validate_serialized_priority(payload)
        assert payload["priority"] is value


@_hyp(120)
@given(
    allow_cross=st.booleans(),
    expected_spider=st.one_of(st.none(), st.text(max_size=6)),
    expected_project=st.text(max_size=6),
    present_spider=st.booleans(),
    present_project=st.booleans(),
    spider_stamp=st.one_of(
        st.none(), st.text(max_size=6), st.integers(min_value=0, max_value=5)
    ),
    project_stamp=st.one_of(
        st.none(), st.text(max_size=6), st.integers(min_value=0, max_value=5)
    ),
)
def test_envelope_identity_validation_classifies_stamps(
    allow_cross: bool,
    expected_spider: str | None,
    expected_project: str,
    present_spider: bool,
    present_project: bool,
    spider_stamp: object,
    project_stamp: object,
) -> None:
    queue_view = SimpleNamespace(
        _allow_cross_spider=allow_cross,
        _spider=(
            SimpleNamespace(name=expected_spider)
            if expected_spider is not None
            else None
        ),
        _project_name=expected_project,
        queue_name="q",
    )
    payload: dict[str, object] = {}
    if present_spider:
        payload[_ENVELOPE_SPIDER_FIELD] = spider_stamp
    if present_project:
        payload[_ENVELOPE_PROJECT_FIELD] = project_stamp
    actual_spider = payload.get(_ENVELOPE_SPIDER_FIELD)
    actual_project = payload.get(_ENVELOPE_PROJECT_FIELD)
    skipped = allow_cross or not isinstance(expected_spider, str)
    legacy = not present_spider and not present_project
    complete = all(
        isinstance(stamp, str) and stamp for stamp in (actual_spider, actual_project)
    )
    matches = (
        complete
        and actual_spider == expected_spider
        and actual_project == expected_project
    )
    if skipped or legacy or matches:
        BackendQueue._validate_envelope_identity(queue_view, payload)
    elif not complete:
        with pytest.raises(QueueError, match="malformed") as exc_info:
            BackendQueue._validate_envelope_identity(queue_view, payload)
        assert type(exc_info.value) is QueueError
    else:
        with pytest.raises(_EnvelopeIdentityMismatch):
            BackendQueue._validate_envelope_identity(queue_view, payload)


# ---------------------------------------------------------------------------
# Settings scalar grammar, endpoint parsing, and loopback classification
# ---------------------------------------------------------------------------


_INT_TEXT = re.compile(r"(?:0|-?[1-9][0-9]*)\Z")
_FLOAT_TEXT = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?\Z")


@_hyp(250)
@given(raw=st.text(max_size=18))
def test_parse_int_setting_string_grammar_is_exact(raw: str) -> None:
    accepted = _INT_TEXT.fullmatch(raw) is not None
    if accepted:
        parsed = parse_int_setting(raw, "LIMIT")
        assert type(parsed) is int
        assert str(parsed) == raw
    else:
        with pytest.raises(ConfigurationError) as exc_info:
            parse_int_setting(raw, "LIMIT")
        assert exc_info.value.setting_name == "LIMIT"


@_hyp(250)
@given(raw=st.text(max_size=18))
def test_parse_float_setting_string_grammar_is_exact(raw: str) -> None:
    accepted = _FLOAT_TEXT.fullmatch(raw) is not None
    if accepted:
        parsed = parse_float_setting(raw, "RATE")
        assert type(parsed) is float
        assert math.isfinite(parsed)
        assert parsed == float(raw)
    else:
        with pytest.raises(ConfigurationError) as exc_info:
            parse_float_setting(raw, "RATE")
        assert exc_info.value.setting_name == "RATE"


@_hyp(200)
@given(raw=st.text(max_size=10))
def test_parse_bool_setting_accepts_only_documented_text(raw: str) -> None:
    normalized = raw.lower()
    accepted = normalized in {"0", "1", "true", "false"}
    if accepted:
        assert parse_bool_setting(raw, "FLAG") is (normalized in {"1", "true"})
    else:
        with pytest.raises(ConfigurationError) as exc_info:
            parse_bool_setting(raw, "FLAG")
        assert exc_info.value.setting_name == "FLAG"


_HOST_TEXT = st.one_of(
    st.text(max_size=24),
    st.ip_addresses().map(str),
    st.sampled_from(
        (
            "localhost",
            "localhost.",
            "LOCALHOST",
            "bad-",
            "-bad",
            "a.b",
            "café",
            "[::1]",
            "[fe80::1%eth0]",
            "0x7f.0.0.1",
            "0177.0.0.1",
        )
    ),
)


@_hyp(180)
@given(raw=_HOST_TEXT)
def test_endpoint_host_parser_returns_canonical_reparseable_hosts(raw: str) -> None:
    parsed = parse_endpoint_host(raw)
    if parsed is None:
        return
    assert parsed
    assert parsed.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in parsed
    )
    assert parse_endpoint_host(parsed) == parsed
    if ":" in parsed:
        assert parse_endpoint_host(f"[{parsed}]") == parsed


@_hyp(150)
@given(
    raw=st.one_of(
        st.text(max_size=20),
        st.integers(min_value=-10, max_value=70_000).map(str),
    )
)
def test_endpoint_port_parser_accepts_only_bounded_canonical_values(raw: str) -> None:
    port = parse_endpoint_port(raw)
    if port is None:
        return
    assert 1 <= port <= 65_535
    assert raw.isascii()
    assert raw.isdecimal()
    assert parse_endpoint_port(str(port)) == port


@_hyp(200)
@given(address=st.ip_addresses())
def test_loopback_classifier_matches_literal_ip_policy(
    address: ipaddress.IPv4Address | ipaddress.IPv6Address,
) -> None:
    expected = address.is_loopback and not address.is_unspecified
    if address.version == 6 and address.ipv4_mapped is not None:
        expected = False
    rendered = str(address)
    assert is_loopback_host(rendered) is expected
    if address.version == 6:
        assert is_loopback_host(f"[{address.compressed}]") is expected
        assert is_loopback_host(rendered.upper()) is expected


@_hyp(200)
@given(raw=st.one_of(st.text(max_size=30), _HOST_TEXT))
def test_loopback_classifier_result_is_stable_and_fail_closed(raw: str) -> None:
    result = is_loopback_host(raw)
    assert is_loopback_host(raw.lower()) is result
    if not result:
        return
    assert raw.isascii()
    assert "%" not in raw
    lowered = raw.lower()
    if lowered not in {"localhost", "localhost."}:
        bracketed = lowered.startswith("[") or lowered.endswith("]")
        if bracketed:
            assert lowered.startswith("[")
            assert lowered.endswith("]")
        candidate = lowered[1:-1] if bracketed else lowered
        address = ipaddress.ip_address(candidate)
        assert address.is_loopback
        assert not address.is_unspecified
        if address.version == 6:
            assert address.ipv4_mapped is None
        if bracketed:
            assert address.version == 6
    assert is_loopback_host(raw.upper()) is True


_BROKER_HOST = st.one_of(
    st.ip_addresses().map(str),
    st.builds(
        lambda a, b, c, d: f"{a}.{b}.{c}.{d}",
        st.integers(min_value=0, max_value=255),
        st.integers(min_value=0, max_value=255),
        st.integers(min_value=0, max_value=255),
        st.integers(min_value=0, max_value=255),
    ),
    st.sampled_from(
        (
            "localhost",
            "broker.example",
            "svc.internal",
            "bad-",
            "-bad",
            "0x.1",
            "café",
            "",
        )
    ),
)


def _kafka_member(host: str, port: int | None) -> str:
    if port is None:
        return host
    rendered = f"[{host}]" if ":" in host else host
    return f"{rendered}:{port}"


_KAFKA_MEMBER = st.tuples(
    _BROKER_HOST,
    st.one_of(st.none(), st.integers(min_value=0, max_value=70_000)),
).map(lambda pair: _kafka_member(pair[0], pair[1]))

_KAFKA_ENDPOINT_TEXT = st.one_of(
    st.text(max_size=24),
    st.lists(_KAFKA_MEMBER, min_size=1, max_size=3).map(
        lambda members: " , ".join(members)
    ),
)

_ROCKETMQ_MEMBER = st.tuples(
    _BROKER_HOST, st.integers(min_value=0, max_value=70_000)
).map(lambda pair: f"{pair[0]}:{pair[1]}")

_ROCKETMQ_ENDPOINT_TEXT = st.one_of(
    st.text(max_size=24),
    st.lists(_ROCKETMQ_MEMBER, min_size=1, max_size=3).map(";".join),
)


@_hyp(150)
@given(raw=_KAFKA_ENDPOINT_TEXT)
def test_kafka_endpoint_normalizer_is_idempotent_and_canonical(raw: str) -> None:
    try:
        normalized = normalize_kafka_broker_endpoints(raw, "bootstrap_servers")
    except ConfigurationError as error:
        assert error.args[0] == KAFKA_BROKER_ENDPOINTS_ERROR
        assert error.setting_name == "bootstrap_servers"
        return
    assert normalized
    assert normalized.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in normalized
    )
    members = normalized.split(",")
    assert all(members)
    assert (
        normalize_kafka_broker_endpoints(normalized, "bootstrap_servers") == normalized
    )


@_hyp(150)
@given(raw=_ROCKETMQ_ENDPOINT_TEXT)
def test_rocketmq_endpoint_normalizer_is_idempotent_and_canonical(raw: str) -> None:
    try:
        normalized = normalize_rocketmq_namesrv_endpoints(raw)
    except ConfigurationError as error:
        assert error.args[0] == ROCKETMQ_NAMESRV_ENDPOINTS_ERROR
        assert error.setting_name == "namesrv_address"
        return
    assert normalized
    assert normalized.isascii()
    assert not any(
        character.isspace() or ord(character) < 32 or ord(character) == 127
        for character in normalized
    )
    members = normalized.split(";")
    assert all(member.count(":") == 1 for member in members)
    assert normalize_rocketmq_namesrv_endpoints(normalized) == normalized


# ---------------------------------------------------------------------------
# Key grammar, physical naming, and identity templates
# ---------------------------------------------------------------------------

_KEY_NAME_PATTERN = re.compile(r"[a-zA-Z0-9._:-]+\Z")


@_hyp(250)
@given(
    raw=st.text(max_size=20),
    max_length=st.one_of(st.none(), st.integers(min_value=0, max_value=12)),
)
def test_validate_key_name_accepts_exactly_documented_grammar(
    raw: str, max_length: int | None
) -> None:
    accepted = (
        bool(raw)
        and _KEY_NAME_PATTERN.fullmatch(raw) is not None
        and (max_length is None or len(raw) <= max_length)
    )
    if accepted:
        validate_key_name(raw, "field_name", max_length=max_length)
    else:
        with pytest.raises(ValueError, match=r"Invalid field_name\."):
            validate_key_name(raw, "field_name", max_length=max_length)


_TOPIC_TEXT = st.one_of(
    st.text(max_size=20),
    st.sampled_from(
        (
            "spider-\ud800",
            "café",
            "x" * 280,
            ".",
            "..",
            "a:b",
            "queue_1",
        )
    ),
)


@_hyp(120)
@given(prefix=_TOPIC_TEXT, logical=_TOPIC_TEXT)
def test_kafka_topic_mapping_generation_invariants(prefix: str, logical: str) -> None:
    v2 = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.V2)
    assert re.fullmatch(r"scrapyext-v2-[0-9a-f]{40}", v2)
    assert len(v2.encode("ascii")) <= 249
    assert kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.V2) == v2
    assert kafka_physical_topic_name(prefix, logical, "v2") == v2

    candidate = prefix + logical
    auto = kafka_physical_topic_name(prefix, logical, KafkaTopicNameGeneration.AUTO)
    assert kafka_physical_topic_name(prefix, logical, "auto") == auto
    try:
        legacy = kafka_physical_topic_name(
            prefix, logical, KafkaTopicNameGeneration.LEGACY_V1
        )
    except ValueError as error:
        assert "legacy" in str(error).lower()
        assert auto == v2
    else:
        assert legacy == candidate
        assert auto == candidate
        assert candidate not in {".", ".."}
        assert re.fullmatch(r"[A-Za-z0-9._-]+", candidate)
        assert 1 <= len(candidate.encode("ascii")) <= 249
        assert kafka_physical_topic_name(prefix, logical, "legacy") == candidate
    if auto != candidate:
        assert auto == v2


_ENCODABLE_TEXT = st.text(
    alphabet=st.characters(blacklist_categories=("Cs",)), max_size=20
)


@_hyp(100)
@given(
    queue_name=_ENCODABLE_TEXT,
    namespace=st.sampled_from(("priority", "worker")),
    discriminator=st.one_of(
        st.integers(min_value=0, max_value=255).map(str),
        _ENCODABLE_TEXT,
    ),
)
def test_strategy_queue_name_is_portable_and_deterministic(
    queue_name: str, namespace: str, discriminator: str
) -> None:
    name = strategy_queue_name(
        queue_name,
        namespace=namespace,
        discriminator=discriminator,
    )
    assert re.fullmatch(rf"scrapyext-v2-{namespace}-[0-9a-f]{{32}}", name)
    assert len(name.encode("ascii")) <= 80
    assert (
        strategy_queue_name(
            queue_name,
            namespace=namespace,
            discriminator=discriminator,
        )
        == name
    )


_ID_SEGMENTS = st.sampled_from(
    ("a", "b", ":", "{}", "{project}", "{spider}", "{other}", "_")
)
_ID_TEMPLATE = st.lists(_ID_SEGMENTS, max_size=6).map("".join)
_ID_VALUE = st.one_of(st.none(), st.text(alphabet="abc:{}", max_size=5))


def _identity_reference(
    template: str, project_name: str | None, spider_name: str | None
) -> str:
    def replace(match: re.Match[str]) -> str:
        value = project_name if match.group(1) == "project" else spider_name
        return match.group(0) if value is None else value

    return re.sub(r"\{(project|spider)\}", replace, template)


@_hyp(150)
@given(
    template=_ID_TEMPLATE,
    project_name=_ID_VALUE,
    spider_name=_ID_VALUE,
)
def test_identity_template_substitution_is_single_pass(
    template: str, project_name: str | None, spider_name: str | None
) -> None:
    has_project = "{project}" in template
    has_spider = "{spider}" in template
    rejects = (project_name is not None and has_project and ":" in project_name) or (
        spider_name is not None and has_spider and ":" in spider_name
    )
    if rejects:
        with pytest.raises(ValueError, match="must not contain"):
            resolve_identity_template(
                template,
                project_name=project_name,
                spider_name=spider_name,
            )
        return
    resolved = resolve_identity_template(
        template,
        project_name=project_name,
        spider_name=spider_name,
    )
    assert resolved == _identity_reference(template, project_name, spider_name)
    if not has_project and not has_spider:
        assert resolved == template


# ---------------------------------------------------------------------------
# Redaction
# ---------------------------------------------------------------------------

_REDACT_VALUES = st.one_of(
    st.text(max_size=18),
    st.none(),
    st.integers(min_value=-5, max_value=5),
    st.binary(max_size=6),
)


@_hyp(150)
@given(value=_REDACT_VALUES)
def test_redact_is_referentially_idempotent_and_masks_repr(value: object) -> None:
    once = _redact(value)
    assert _redact(once) is once
    if type(value) is str and value:
        assert type(once) is _RedactedStr
        assert once == value
        assert str(once) == value
        assert repr(once) == "<redacted>"
    else:
        assert once is value


@_hyp(150)
@given(raw=st.text(max_size=32))
def test_diagnostic_repr_text_is_mask_or_exact_repr(raw: str) -> None:
    rendered = _diagnostic_repr(raw)
    assert rendered == "<redacted>" or rendered == repr(raw)
    if rendered == "<redacted>":
        assert _diagnostic_repr(rendered) == rendered


@_hyp(60)
@given(
    raw=st.one_of(
        st.none(),
        st.integers(min_value=-10, max_value=10),
        st.binary(max_size=6),
    )
)
def test_diagnostic_repr_fails_closed_for_non_strings(raw: object) -> None:
    assert _diagnostic_repr(raw) == "<redacted>"


_TRANSPORT_SHAPES = st.sampled_from(
    (
        lambda secret: f"Authorization: Bearer {secret}",
        lambda secret: f"Cookie: session={secret}",
        lambda secret: f"Bearer {secret}",
        lambda secret: f"Basic {secret}",
        lambda secret: f"redis://user:{secret}@host:6379/0",
        lambda secret: f"user:{secret}@host:6379",
        lambda secret: f"password={secret}",
        lambda secret: f"secret_key: {secret}",
    )
)


@_hyp(120)
@given(secret=_SECRET_TOKEN, shape=_TRANSPORT_SHAPES)
def test_diagnostic_repr_redacts_transport_shapes(secret: str, shape) -> None:
    rendered = _diagnostic_repr(shape(secret))
    assert rendered == "<redacted>"
    assert secret not in rendered
    assert _diagnostic_repr(rendered) == rendered


@_hyp(100)
@given(raw=st.text(max_size=36))
def test_message_redaction_reaches_a_fixed_point(raw: str) -> None:
    once = _redact_message(raw)
    assert _redact_message(once) == once


_MESSAGE_PATTERNS = st.sampled_from(
    (
        lambda secret: f"password={secret}",
        lambda secret: f"token: {secret}",
        lambda secret: f"Authorization: Bearer {secret}",
        lambda secret: f"Cookie: session={secret}",
        lambda secret: f"https://user:{secret}@host/path?token=1",
        lambda secret: f"redis://:{secret}@host:6379/0",
        lambda secret: f"user:{secret}@host:6379",
        lambda secret: f"Bearer {secret}",
        lambda secret: f"api_key={secret}",
    )
)


@_hyp(150)
@given(
    secret=_SECRET_TOKEN,
    pattern=_MESSAGE_PATTERNS,
    prefix=st.sampled_from(("", "error ", "connect failed: ")),
    suffix=st.sampled_from(("", " end", "\nnext line")),
)
def test_message_redaction_removes_structured_secrets(
    secret: str, pattern, prefix: str, suffix: str
) -> None:
    message = prefix + pattern(secret) + suffix
    redacted = _redact_message(message)
    assert secret not in redacted, (message, redacted)
    forced = _redact_message(
        f"failed {secret}",
        secret,
        force_setting_value=True,
    )
    assert secret not in forced


# ---------------------------------------------------------------------------
# Snapshot manifest and chunk keys
# ---------------------------------------------------------------------------


@_hyp(120)
@given(
    length=st.integers(min_value=0, max_value=100_000),
    chunk_bytes=st.integers(min_value=1, max_value=10_000),
    state_present=st.booleans(),
    generation=st.text(alphabet="0123456789abcdef", min_size=32, max_size=32),
    checksum=st.text(alphabet="0123456789abcdef", min_size=64, max_size=64),
)
def test_snapshot_manifest_codec_round_trips_valid_manifests(
    length: int,
    chunk_bytes: int,
    state_present: bool,
    generation: str,
    checksum: str,
) -> None:
    if not state_present and length != 0:
        state_present = True
    chunks = (length + chunk_bytes - 1) // chunk_bytes
    manifest = _Manifest(
        _MANIFEST_VERSION,
        generation,
        length,
        chunk_bytes,
        chunks,
        checksum,
        state_present,
    )
    wire = SnapshotRepository._encode_manifest(manifest)
    decoded, error = SnapshotRepository._decode_manifest(wire)
    assert error is None
    assert decoded == manifest


@_hyp(120)
@given(
    generation=st.text(alphabet="0123456789abcdef", min_size=32, max_size=32),
    index=st.integers(min_value=0, max_value=MAX_SNAPSHOT_CHUNKS - 1),
    key=st.text(max_size=40),
    trailing=st.one_of(
        st.text(max_size=8),
        st.tuples(
            st.text(alphabet="0123456789abcdef", min_size=32, max_size=32),
            st.integers(min_value=0, max_value=MAX_SNAPSHOT_CHUNKS - 1),
        ).map(lambda pair: f"{pair[0]}:{pair[1]}"),
    ),
)
def test_snapshot_current_chunk_key_round_trip_and_parser_canonical(
    generation: str, index: int, key: str, trailing: str
) -> None:
    chunk_key = SnapshotRepository._chunk_key(key, generation, index)
    prefix = (
        "queue:snapshot-chunk:v2:"
        + hashlib.sha256(key.encode("utf-8")).hexdigest()
        + ":"
    )
    assert chunk_key.startswith(prefix)
    assert SnapshotRepository._parse_current_chunk_key(chunk_key, prefix) == (
        generation,
        index,
    )
    parsed = SnapshotRepository._parse_current_chunk_key(prefix + trailing, prefix)
    if parsed is not None:
        parsed_generation, parsed_index = parsed
        assert prefix + trailing == prefix + f"{parsed_generation}:{parsed_index}"
        assert re.fullmatch(r"[0-9a-f]{32}", parsed_generation)
        assert 0 <= parsed_index < MAX_SNAPSHOT_CHUNKS


# ---------------------------------------------------------------------------
# Queue strategies
# ---------------------------------------------------------------------------


def _priority_strategy(levels: int) -> PriorityQueueStrategy:
    manager = MagicMock(name="ConnectionManager")
    manager.backend_type = "redis"
    manager.get_queue_backend.return_value = MagicMock()
    return PriorityQueueStrategy(manager, levels=levels)


@_hyp(100)
@given(
    levels=st.integers(min_value=1, max_value=16),
    priorities=st.lists(
        st.one_of(
            st.integers(min_value=-10_000, max_value=10_000),
            st.floats(
                min_value=-1e6,
                max_value=1e6,
                allow_nan=False,
                allow_infinity=False,
                width=64,
            ),
        ),
        min_size=1,
        max_size=8,
    ),
)
def test_priority_level_mapping_is_monotonic_and_bounded(
    levels: int, priorities: list[int | float]
) -> None:
    strategy = _priority_strategy(levels)
    mapped = [strategy._level_for(priority) for priority in priorities]
    assert all(0 <= level < levels for level in mapped)
    ordered = sorted(zip(priorities, mapped, strict=True), key=lambda pair: pair[0])
    ordered_levels = [level for _, level in ordered]
    assert all(left >= right for left, right in itertools.pairwise(ordered_levels))
    center = levels // 2
    for priority, level in zip(priorities, mapped, strict=True):
        if type(priority) is int:
            assert level == min(levels - 1, max(0, center - priority))


@_hyp(40)
@given(
    levels=st.integers(min_value=1, max_value=8),
    invalid=st.sampled_from(
        (
            True,
            False,
            float("nan"),
            float("inf"),
            float("-inf"),
            None,
            "1",
            [1],
            {"a": 1},
        )
    ),
)
def test_priority_level_mapping_rejects_non_finite_and_non_numeric(
    levels: int, invalid: object
) -> None:
    strategy = _priority_strategy(levels)
    with pytest.raises(ValueError, match="finite"):
        strategy._level_for(invalid)  # type: ignore[arg-type]


_TIME_WHEEL_OPS = st.lists(
    st.one_of(
        st.tuples(
            st.just("push"),
            st.integers(min_value=1, max_value=32),
            st.integers(min_value=0, max_value=3),
        ),
        st.tuples(
            st.just("advance"),
            st.integers(min_value=0, max_value=32),
            st.just(0),
        ),
        st.tuples(st.just("pop"), st.just(0), st.just(0)),
    ),
    min_size=1,
    max_size=16,
)


@_hyp(70)
@given(
    operations=_TIME_WHEEL_OPS,
    wheel_size=st.sampled_from((3, 4, 6, 8)),
    ticks_per_second=st.sampled_from((1, 2, 4, 8)),
)
def test_time_wheel_drain_order_matches_deadline_model(
    operations: list[tuple[str, int, int]],
    wheel_size: int,
    ticks_per_second: int,
) -> None:
    manager = MagicMock(name="ConnectionManager")
    backend = MagicMock(name="QueueBackend")
    manager.get_queue_backend.return_value = backend
    pushed: list[tuple[bytes, float]] = []
    backend.push.side_effect = lambda _queue, item, priority: pushed.append(
        (item, priority)
    )
    backend.pop.return_value = None
    backend.queue_len.return_value = 0
    clock = [0.0]
    strategy = TimeWheelQueueStrategy(
        manager,
        wheel_size=wheel_size,
        ticks_per_second=float(ticks_per_second),
        clock=lambda: clock[0],
        wall_clock=lambda: 1000.0,
    )
    # All times are integer eighth-second units, so every boundary comparison
    # and tick conversion in the model is exact.
    model: list[tuple[int, int, int, bytes, float]] = []
    now_units = 0
    sequence = 0
    item_counter = 0
    for operation, amount, priority in operations:
        if operation == "push":
            item = f"item-{item_counter}".encode()
            item_counter += 1
            delay_units = amount
            strategy.push(
                "q",
                item,
                delay=delay_units / 8.0,
                priority=float(priority),
            )
            ready_units = now_units + delay_units
            if delay_units * ticks_per_second <= wheel_size * 8:
                release_tick = (ready_units * ticks_per_second + 7) // 8
                release_units = release_tick * (8 // ticks_per_second)
            else:
                release_units = ready_units
            model.append((ready_units, release_units, sequence, item, float(priority)))
            sequence += 1
        elif operation == "advance":
            now_units += amount
            clock[0] = now_units / 8.0
        else:
            pushed.clear()
            assert strategy.pop("q", timeout=0.0) is None
            due = sorted(
                (entry for entry in model if entry[1] <= now_units),
                key=lambda entry: (entry[0], entry[2]),
            )
            expected = [(entry[3], entry[4]) for entry in due]
            assert pushed == expected
            model = [entry for entry in model if entry[1] > now_units]
    assert strategy.queue_len("q") == len(model)
    snapshot = strategy.snapshot()
    if not model:
        assert snapshot is None
        return
    assert snapshot is not None

    restored_manager = MagicMock(name="RestoredConnectionManager")
    restored_backend = MagicMock(name="RestoredQueueBackend")
    restored_manager.get_queue_backend.return_value = restored_backend
    restored_pushes: list[tuple[bytes, float]] = []
    restored_backend.push.side_effect = lambda _queue, item, priority: (
        restored_pushes.append((item, priority))
    )
    restored_backend.pop.return_value = None
    restored = TimeWheelQueueStrategy(
        restored_manager,
        wheel_size=wheel_size,
        ticks_per_second=float(ticks_per_second),
        clock=lambda: clock[0],
        wall_clock=lambda: 1000.0,
    )
    restored.restore(snapshot)
    clock[0] = (now_units + 1000) / 8.0
    pushed.clear()
    strategy.pop("q", timeout=0.0)
    restored_pushes.clear()
    restored.pop("q", timeout=0.0)
    expected_remaining = [
        (entry[3], entry[4])
        for entry in sorted(model, key=lambda entry: (entry[0], entry[2]))
    ]
    assert pushed == expected_remaining
    assert restored_pushes == expected_remaining


_RING_BUFFER_OPS = st.lists(
    st.one_of(
        st.tuples(st.just("push"), st.text(alphabet="abc", min_size=1, max_size=3)),
        st.tuples(st.just("pop"), st.just("")),
        st.tuples(st.just("clear"), st.just("")),
        st.tuples(st.just("close"), st.just("")),
        st.tuples(st.just("open"), st.just("")),
    ),
    min_size=1,
    max_size=22,
)


@_hyp(100)
@given(
    operations=_RING_BUFFER_OPS,
    capacity=st.integers(min_value=1, max_value=5),
    policy=st.sampled_from(("reject", "drop_oldest")),
)
def test_ring_buffer_operations_match_fifo_capacity_model(
    operations: list[tuple[str, str]],
    capacity: int,
    policy: str,
) -> None:
    strategy = RingBufferQueueStrategy(
        MagicMock(name="ConnectionManager"),
        capacity=capacity,
        full_policy=policy,  # type: ignore[arg-type]
    )
    buffer: list[bytes] = []
    dropped = 0
    closed = False
    for operation, text in operations:
        if operation == "push":
            item = text.encode("utf-8")
            if closed:
                with pytest.raises(QueueError, match="closed"):
                    strategy.push("q", item)
            elif len(buffer) < capacity:
                strategy.push("q", item)
                buffer.append(item)
            elif policy == "reject":
                with pytest.raises(QueueError, match="full"):
                    strategy.push("q", item)
            else:
                strategy.push("q", item)
                buffer.pop(0)
                buffer.append(item)
                dropped += 1
        elif operation == "pop":
            expected = buffer.pop(0) if buffer else None
            assert strategy.pop("q") == expected
        elif operation == "clear":
            strategy.clear("q")
            buffer.clear()
        elif operation == "close":
            strategy.close()
            closed = True
        else:
            strategy.open()
            closed = False
        assert strategy.queue_len("q") == len(buffer)

    snapshot = strategy.snapshot()
    if not buffer and dropped == 0:
        assert snapshot is None
    else:
        assert snapshot is not None
        data = json.loads(snapshot.decode("utf-8"))
        assert data["version"] == 1
        assert data["strategy"] == "ring_buffer"
        assert data["capacity"] == capacity
        assert data["dropped"] == dropped
        assert [base64.b64decode(entry) for entry in data["items"]] == buffer
    restored = RingBufferQueueStrategy(
        MagicMock(name="RestoredConnectionManager"),
        capacity=capacity,
        full_policy=policy,  # type: ignore[arg-type]
    )
    restored.restore(snapshot)
    restored_items: list[bytes] = []
    while True:
        item = restored.pop("q")
        if item is None:
            break
        restored_items.append(item)
    assert restored_items == buffer
