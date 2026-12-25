"""Exercise the production request encoder and pop decoder without backend I/O.

The wire format must preserve binary bodies, ordered header values, cookies,
callback arguments and durable metadata. Scheduler routing and acknowledgement
controls must be absent both on the wire and on the restored request.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import Any

import pytest
from hypothesis import HealthCheck, example, given, settings
from hypothesis import strategies as st
from scrapy.http import Request

from scrapy_extension.backends.base import JSONSerializer
from scrapy_extension.queue.queue import BACKEND_ACK_TOKEN_META_KEY, BackendQueue

_TRANSIENT_META_KEYS = frozenset(
    (BACKEND_ACK_TOKEN_META_KEY, "delay", "source", "skip_dupefilter_once")
)

#: Ascii method tokens.
_methods = st.sampled_from(["GET", "POST", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH"])

#: URL-safe path + query (no scheme/host to avoid Scrapy's URL normalization
#: quirks around unicode hosts / idna — we prefix ``https://example.com/``).
_url_path = st.text(
    alphabet=st.characters(
        whitelist_categories=("Ll", "Nd"),
        whitelist_characters="/-_?=&.%",
    ),
    min_size=0,
    max_size=40,
)


def _build_url(path: str) -> str:
    """Wrap a generated path with a fixed ascii origin so Scrapy accepts it."""
    safe = path if path.startswith("/") or path == "" else "/" + path
    return f"https://example.com{safe}"


#: Bounded ascii bodies (arbitrary bytes survive because base64 encodes them).
_bodies = st.one_of(
    st.none(),
    st.binary(min_size=0, max_size=256),
)

# Use the HTTP name alphabet directly. Values are opaque on the wire: the
# serializer must preserve repeated entries without decoding or joining them.
_header_keys = st.text(alphabet="ABCDEFGHIJKLMNOPQRSTUVWXYZ-", min_size=1, max_size=12)
_header_vals = st.one_of(
    st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789 -.,", max_size=20),
    st.lists(st.binary(max_size=20), min_size=1, max_size=4),
)
_headers = st.dictionaries(_header_keys, _header_vals, max_size=4)

#: Cookie dicts — ASCII keys + ASCII values.
_cookie_keys = st.text(
    alphabet=st.characters(
        whitelist_categories=("Ll", "Nd"), whitelist_characters="_-"
    ),
    min_size=1,
    max_size=10,
).filter(lambda s: s.isascii())
_cookie_vals = st.text(
    alphabet=st.characters(whitelist_categories=("Ll", "Nd")),
    min_size=0,
    max_size=12,
).filter(lambda s: s.isascii())
_cookies = st.dictionaries(_cookie_keys, _cookie_vals, min_size=0, max_size=3)

# JSON scalars and bounded nested values exercise the tagged codecs for bytes,
# dates and datetimes in both request.meta and cb_kwargs.
_scalars = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-(1 << 40), max_value=1 << 40),
    st.text(
        alphabet=st.characters(whitelist_categories=("Ll", "Nd", "Pc")),
        min_size=0,
        max_size=10,
    ),
    st.binary(min_size=0, max_size=64),
    st.datetimes(min_value=datetime(2000, 1, 1), max_value=datetime(2100, 1, 1)),
    st.dates(min_value=date(2000, 1, 1), max_value=date(2100, 1, 1)),
)
_meta_values = st.recursive(
    _scalars,
    lambda children: st.one_of(
        st.lists(children, max_size=3),
        st.dictionaries(
            st.text(
                alphabet=st.characters(
                    whitelist_categories=("Ll", "Nd"), whitelist_characters="_-"
                ),
                min_size=1,
                max_size=8,
            ),
            children,
            max_size=3,
        ),
    ),
    max_leaves=4,
)
_meta = st.dictionaries(
    st.text(
        alphabet=st.characters(
            whitelist_categories=("Ll", "Nd"), whitelist_characters="_-"
        ),
        min_size=1,
        max_size=10,
    ),
    _meta_values,
    min_size=0,
    max_size=4,
)

#: cb_kwargs — same constraints as meta.
_cb_kwargs = st.dictionaries(
    st.text(
        alphabet=st.characters(
            whitelist_categories=("Ll", "Nd"), whitelist_characters="_-"
        ),
        min_size=1,
        max_size=10,
    ),
    _meta_values,
    min_size=0,
    max_size=3,
)

#: Ascii flags.
_flags = st.lists(
    st.text(
        alphabet=st.characters(whitelist_categories=("Lu", "Ll")),
        min_size=1,
        max_size=8,
    ),
    max_size=3,
)


class _NullConnectionManager:
    """The encoder and successful pop decoder never need a backend."""


@pytest.fixture
def queue() -> BackendQueue:
    """A BackendQueue with passthrough strategy — never actually pushes/pops."""
    return BackendQueue(_NullConnectionManager(), "test-queue")


@given(
    method=_methods,
    url_path=_url_path,
    body=_bodies,
    headers=_headers,
    cookies=_cookies,
    meta=_meta,
    cb_kwargs=_cb_kwargs,
    priority=st.integers(min_value=-(1 << 30), max_value=1 << 30),
    flags=_flags,
)
@example(
    method="GET",
    url_path="",
    body=None,
    headers={"X-Values": [b"a,b", b"", b"\xff", b"\xfe", b"a,b"]},
    cookies={"locale": "en"},
    meta={
        "_backend_ack_token": "opaque",
        "skip_dupefilter_once": True,
        "delay": None,
        "source": "feed-a",
        "keep": "value",
    },
    cb_kwargs={},
    priority=0,
    flags=[],
)
@settings(
    max_examples=300,
    deadline=None,
    suppress_health_check=[
        HealthCheck.too_slow,
        HealthCheck.function_scoped_fixture,
    ],
    derandomize=True,
)
def test_request_serialization_round_trip(
    queue: BackendQueue,
    method: str,
    url_path: str,
    body: bytes | None,
    headers: dict[str, str | list[bytes]],
    cookies: dict[str, str],
    meta: dict[str, Any],
    cb_kwargs: dict[str, Any],
    priority: int,
    flags: list[str],
) -> None:
    """Exercise both wire boundaries without a live broker or callback lookup."""
    original = Request(
        url=_build_url(url_path),
        method=method,
        body=b"" if body is None else body,
        headers=headers,
        cookies=cookies,
        meta=meta,
        cb_kwargs=cb_kwargs,
        encoding="utf-8",
        priority=priority,
        flags=flags,
        dont_filter=True,
    )

    # Check the encoder separately: pop also strips transient keys and could
    # otherwise hide an accidental persistence regression.
    expected_meta = {
        key: value for key, value in meta.items() if key not in _TRANSIENT_META_KEYS
    }
    request_dict = queue._request_to_dict(original)
    assert request_dict["meta"] == expected_meta
    wire = JSONSerializer().serialize(request_dict)
    recovered = queue._process_pop(wire, ack_token=None)

    assert recovered is not None
    assert recovered.method == original.method
    assert recovered.url == original.url
    assert recovered.body == original.body
    assert recovered.priority == original.priority
    assert recovered.encoding == original.encoding
    assert recovered.meta == expected_meta
    assert recovered.cb_kwargs == original.cb_kwargs
    assert recovered.flags == original.flags
    assert recovered.cookies == original.cookies
    assert recovered.dont_filter == original.dont_filter
    assert dict(recovered.headers.items()) == dict(original.headers.items())
