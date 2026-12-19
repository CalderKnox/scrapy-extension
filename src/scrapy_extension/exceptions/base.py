"""Custom exceptions for scrapy-extension.

This module defines the exception hierarchy used throughout the package.
"""

from __future__ import annotations

import re
from bisect import bisect_left
from collections import deque
from collections.abc import Iterable
from typing import cast
from urllib.parse import urlsplit

_REDACTED = "***REDACTED***"
_SAFE_SETTING_NAME = re.compile(r"^[A-Za-z][A-Za-z0-9_]*\Z")
_URI_PREFIX = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://")
_SENSITIVE_HEADER = re.compile(
    r"^[ \t]*(?:authorization|proxy-authorization|cookie|set-cookie|"
    r"x-api-key|x-auth-token)[ \t]*:",
    re.IGNORECASE | re.MULTILINE,
)
_SENSITIVE_HEADER_LINE = re.compile(
    r"^[ \t]*(?:authorization|proxy-authorization|cookie|set-cookie|"
    r"x-api-key|x-auth-token)[ \t]*:[ \t]*[^\r\n]*"
    r"(?:\r?\n[ \t]+[^\r\n]*)*",
    re.IGNORECASE | re.MULTILINE,
)
_AUTH_SCHEME = re.compile(r"^(?:bearer|basic)\s+", re.IGNORECASE)
# Message-level sibling of ``_AUTH_SCHEME`` (X5-2): a bare credential token
# (``basic dXNlcjpwYXNz``, ``Bearer eyJhbGc...``) interpolates into exception
# text with no ``scheme://``, userinfo, or header-line wrapper, so none of the
# structural fallbacks below can see it.  The scheme may appear anywhere in
# the message (for example after an inline ``Authorization:`` label), so the
# start anchor is replaced by a word boundary rather than line-only matching.
# The token must additionally be credential-shaped — mixed-case or containing
# a digit/symbol — so ordinary prose such as ``basic stuff`` / ``bearer of``
# and the settings safe-listed static messages stay intact.  The shape test
# uses two independent linear lookaheads (non-letter/uppercase and
# non-letter/lowercase) instead of nested unbounded quantifiers, which would
# backtrack quadratically on long all-letter tokens.
_AUTH_SCHEME_CREDENTIAL = re.compile(
    r"(?<![A-Za-z0-9_-])(?i:basic|bearer)[ \t]+"
    r"(?=\S*(?:[^A-Za-z\s]|[A-Z]))"
    r"(?=\S*(?:[^A-Za-z\s]|[a-z]))\S+"
)
# Bare cloud/identity credential shapes that appear without any key=value,
# URL, or auth-scheme wrapper.  Keep the probes anchored to the documented
# structural grammars so ordinary prose and identifiers stay diagnosable.
_AWS_ACCESS_KEY_ID = re.compile(
    r"(?<![A-Za-z0-9])(?:AKIA|ASIA)[A-Z0-9]{16}(?![A-Za-z0-9])"
)
_JWT_TOKEN = re.compile(
    r"(?<![A-Za-z0-9_.-])eyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"(?![A-Za-z0-9_.-])"
)
# ``urlsplit`` cannot recover userinfo without a ``scheme://`` prefix (the
# authority parses as a path and ``username``/``password`` stay ``None``), so
# any ``x:y@`` — or ``:y@``, since an empty username still carries a password —
# before a path delimiter is checked structurally, including when embedded in
# surrounding diagnostic prose.
_SCHEMELESS_USERINFO = re.compile(r"(?<![\w/@.])[^/\s:@]*:[^/\s@]*@")
# Canonical registry of every sensitive name fragment this package redacts,
# in both the underscore and hyphen spelling where both exist. The three
# redaction contexts PROJECT this registry (canonical minus explicit
# per-context exemptions) instead of keeping independent copies — the three
# former lists had already drifted apart (the hyphenated "api-key" spelling
# was missing exactly where "api_key"/"apikey" were present). A fragment
# added here therefore lands in every context unless a context explicitly
# exempts it; keep each exemption justified next to its projection.
SENSITIVE_NAME_FRAGMENTS: frozenset[str] = frozenset(
    {
        "password",
        "secret",
        "api_key",
        "api-key",
        "apikey",
        "token",
        "credential",
        "authorization",
        "pass",
        "pwd",
        "private_key",
        "private-key",
        "privatekey",
        "access_key",
        "access-key",
        "secret_key",
        "secret-key",
        "header",
        "cookie",
        "uri",
        "url",
        "receipt",
        "marker",
    }
)

# Exception field/setting-name and sanitized-text matching: every fragment
# except "receipt" — a queue acknowledgement receipt is identified by its
# field shape elsewhere, and a field merely named "receipt" is not secret.
EXCEPTION_NAME_FRAGMENTS: frozenset[str] = SENSITIVE_NAME_FRAGMENTS - frozenset(
    {"receipt"}
)

# Backend transport-diagnostic value matching: header-shaped lines and
# URI/URL-shaped text carry dedicated structural checks (regex prefix and
# userinfo probes), and one-word "privatekey" without a separator is not a
# credential signal in transport values; every credential fragment stays.
TRANSPORT_DIAGNOSTIC_FRAGMENTS: frozenset[str] = SENSITIVE_NAME_FRAGMENTS - frozenset(
    {"header", "cookie", "uri", "url", "privatekey"}
)

# Precomputed underscore-normalized spellings of the exception-name registry
# so every sensitive-name probe avoids rebuilding fragment strings per call.
_EXCEPTION_NAME_FRAGMENTS_NORMALIZED: tuple[str, ...] = tuple(
    sorted({fragment.replace("-", "_") for fragment in EXCEPTION_NAME_FRAGMENTS})
)
# Transport header names checked by ``_SENSITIVE_HEADER`` after dropping the
# redundant prefixed spellings (``proxy-authorization`` and ``set-cookie``
# both contain their base token).  ``_AUTH_SCHEME_SENSITIVE_TOKEN`` shares
# the same fragment registry as the assignment patterns.
_PREFILTER_HEADER_TOKENS: tuple[str, ...] = (
    "authorization",
    "cookie",
    "x-api-key",
    "x-auth-token",
)
_URI_IN_MESSAGE = re.compile(r"(?i)\b[a-z][a-z0-9+.-]*://[^\s'\"),]+")
_SCHEMELESS_USERINFO_IN_MESSAGE = re.compile(
    r"(?<![\w/@.])[^/\s:@]*:[^/\s@]*@[^\s'\"),]*"
)

# Settings-validation value matching: the narrowest context by design —
# validation echo values are configuration scalars, not transport material,
# so only the classic credential fragments and the header/URI name shapes
# redact here.
VALIDATION_VALUE_FRAGMENTS: frozenset[str] = SENSITIVE_NAME_FRAGMENTS - frozenset(
    {
        "pass",
        "pwd",
        "private_key",
        "private-key",
        "privatekey",
        "access_key",
        "access-key",
        "secret_key",
        "secret-key",
        "receipt",
        "marker",
    }
)

# Assignment redaction projects the same canonical registry used by
# ``_is_sensitive_name`` so the free-text ``key=value``/``'key': 'value'``
# shapes cannot drift from the field-name policy again.  The optional tail
# absorbs embedded aliases (``aws_secret_access_key``, ``sasl_plain_password``)
# and the optional closing quote covers ``repr(config)``-shaped diagnostics.
# Quoted values are consumed through their matching closing quote so embedded
# whitespace/commas cannot leak the remainder of a secret; container openers
# are skipped so a sensitive wrapper key such as ``headers={...}`` does not
# swallow the inner key's own redaction.  A scheme token that carries a known
# credential fragment is also masked without requiring mixed-case/digits.
_ASSIGNMENT_KEY_ALTERNATION = "|".join(
    re.escape(fragment)
    for fragment in sorted(
        EXCEPTION_NAME_FRAGMENTS, key=lambda item: (-len(item), item)
    )
)
_AUTH_SCHEME_SENSITIVE_TOKEN = re.compile(
    rf"(?i)(?<![a-z0-9_-])(?:basic|bearer)[ \t]+"
    rf"\S*(?:{_ASSIGNMENT_KEY_ALTERNATION})\S*"
)
_SENSITIVE_ASSIGNMENT = re.compile(
    r"(?i)(?P<label>(?:"
    + _ASSIGNMENT_KEY_ALTERNATION
    + r""")[a-z0-9_-]*["']?\s*)[=:]\s*(?!none\b)(?![\[\(]|\{[ \t]*["'])"""
    + r"""(?:(?:[bBrRuUfF]{1,2})?"(?:\\.|[^"\\])*"|(?:[bBrRuUfF]{1,2})?'(?:\\.|[^'\\])*'|[^\s,;}\]\)]+)"""
)
# Container-valued assignments (``password=[...]``, ``token=(...)``) need a
# balanced scan rather than a fixed regex: quoted values may contain closing
# delimiters and substituted values may nest.  ``headers={'X-Api-Key': ...}``
# stays exempt so the inner-key assignment pass can preserve non-sensitive
# sibling entries; a quoted mapping wrapper without an inner sensitive
# assignment is masked as a whole instead of leaking its values.
_SENSITIVE_ASSIGNMENT_PREFIX = re.compile(
    r"(?i)(?P<label>(?:"
    + _ASSIGNMENT_KEY_ALTERNATION
    + r""")[a-z0-9_-]*["']?\s*)[=:]\s*"""
)
_NONE_ASSIGNMENT_VALUE = re.compile(r"none\b", re.IGNORECASE)
_QUOTED_MAPPING_WRAPPER = re.compile(r"\{[ \t]*[\"']")
_CONTAINER_CLOSERS = {"[": "]", "(": ")", "{": "}"}
_CONTAINER_OPENERS = frozenset(_CONTAINER_CLOSERS)
_CONTAINER_CLOSERS_SET = frozenset(_CONTAINER_CLOSERS.values())
_QUOTE_CHARS = frozenset("\"'")

# Package-authored static diagnostics registered at import time.  The settings
# boundary's exact allowlist is the authority for these texts; without this
# registry the exception constructor's URL heuristic would rewrite fixed
# documentation URLs (for example ``https://.``) before that allowlist can see
# them.  Only exact built-in strings may be registered.
_TRUSTED_STATIC_MESSAGES: set[str] = set()


def _register_trusted_static_messages(messages: Iterable[str]) -> None:
    """Register fixed package diagnostics that may cross redaction intact."""
    for message in messages:
        if type(message) is str:
            _TRUSTED_STATIC_MESSAGES.add(message)


def _contains_sensitive_fragment(value: str) -> bool:
    """Match secret aliases across the common underscore/hyphen spellings."""
    normalized = _fold_prefilter_text(value).replace("-", "_")
    return any(
        fragment in normalized for fragment in _EXCEPTION_NAME_FRAGMENTS_NORMALIZED
    )


def _fold_prefilter_text(value: str) -> str:
    """Case-fold text so ASCII regex literals match as a strict superset.

    ``re.IGNORECASE`` matches a few non-ASCII characters against ASCII letters:
    long s, Kelvin sign, dotted I, and dotless I.  ``str.casefold`` covers the
    first three (after stripping the combining dot from dotted I); dotless I is
    normalized to ASCII ``i``.  Superset matches only cost extra work — a
    missed match would weaken redaction — so the prefilter never gates on the
    unnormalized text.
    """
    folded = value.casefold()
    if "\u0131" in folded:
        folded = folded.replace("\u0131", "i")
    if "\u0307" in folded:
        folded = folded.replace("\u0307", "")
    return folded


def _has_sensitive_fragment_hint(folded: str) -> bool:
    """Cheap necessary-condition check for any sensitive name fragment."""
    normalized = folded.replace("-", "_") if "-" in folded else folded
    return any(
        fragment in normalized for fragment in _EXCEPTION_NAME_FRAGMENTS_NORMALIZED
    )


def _is_sensitive_name(name: object) -> bool:
    """Heuristic: does this setting name suggest the value is secret?"""
    # Do not call methods on a caller-defined ``str`` subclass while deciding
    # whether a field is sensitive.  Exact built-in strings (and exact bytes,
    # decoded without invoking subclass hooks) are the only safe diagnostic
    # labels.
    if type(name) is bytes:
        return _contains_sensitive_fragment(bytes.decode(name, "latin-1"))
    if type(name) is not str:
        return False
    return _contains_sensitive_fragment(name)


def _is_secret_value(value: object) -> bool:
    """Detect SecretStr / SecretBytes from pydantic without importing pydantic."""
    value_type = type(value)
    if type(value_type) is not type:
        # A custom metaclass can override ``__name__`` or attribute access.
        # Do not dispatch its hooks; classify the value conservatively.
        return True
    try:
        type_name = type.__dict__["__name__"].__get__(value_type, type)
    except BaseException:
        # Untrusted metadata access must fail closed rather than escape the
        # redaction boundary.
        return True
    if type(type_name) is not str:
        # A hostile metaclass may return arbitrary metadata from ``__name__``.
        # Do not compare it (which could dispatch hostile equality/hash hooks).
        return True
    return type_name == "SecretStr" or type_name == "SecretBytes"


_PYDANTIC_SECRET_TYPES: tuple[type[object], ...] | None = None


def _pydantic_secret_types() -> tuple[type[object], ...]:
    """Resolve the exact pydantic wrapper classes lazily and fail closed."""
    global _PYDANTIC_SECRET_TYPES
    cached = _PYDANTIC_SECRET_TYPES
    if cached is not None:
        return cached
    try:
        from pydantic import SecretBytes, SecretStr
    except Exception:
        resolved: tuple[type[object], ...] = ()
    else:
        resolved = (SecretStr, SecretBytes)
    _PYDANTIC_SECRET_TYPES = resolved
    return resolved


def _secret_text(value: object) -> str | bytes | None:
    """Read a pydantic secret only when its wrapper type is exact."""
    if not _is_secret_value(value):
        return None
    value_type = type(value)
    if not any(value_type is secret_type for secret_type in _pydantic_secret_types()):
        # A type-name lookalike can supply any ``get_secret_value`` result it
        # likes.  Only the real wrapper classes are authoritative; impostors
        # must fall through to container inspection or fail closed.
        return None
    try:
        getter = getattr(value, "get_secret_value", None)
        if not callable(getter):
            return None
        raw = getter()
    except BaseException:
        # Secret wrappers are caller-controlled protocol objects. If their
        # attribute lookup or accessor is hostile (including a custom
        # BaseException), fail closed and let the caller retain only the
        # wrapper's redacted placeholder.
        return None
    raw_type = type(raw)
    if raw_type is str or raw_type is bytes:
        return cast(str | bytes, raw)
    return None


def _secret_as_text(value: str | bytes) -> str:
    """Convert an exact secret leaf to text without invoking representation hooks."""
    if type(value) is bytes:
        return value.decode("utf-8", "replace")
    return cast(str, value)


def _looks_sensitive_text(value: object) -> bool:
    """Recognize transport/credential text without invoking custom repr code."""
    if type(value) is not str:
        return False
    folded = _fold_prefilter_text(value)
    if (
        _has_sensitive_fragment_hint(folded)
        or "AKIA" in value
        or "ASIA" in value
        or "eyJ" in value
        or "basic" in folded
        or "bearer" in folded
        or any(token in folded for token in _PREFILTER_HEADER_TOKENS)
        or "://" in value
        or (":" in value and "@" in value)
    ):
        if (
            _contains_sensitive_fragment(value)
            or _AWS_ACCESS_KEY_ID.search(value) is not None
            or _JWT_TOKEN.search(value) is not None
        ):
            return True
        if (
            _SENSITIVE_HEADER.search(value)
            or _AUTH_SCHEME.match(value)
            or _AUTH_SCHEME_CREDENTIAL.search(value)
        ):
            return True
        if _URI_PREFIX.search(value):
            return True
        if _SCHEMELESS_USERINFO.search(value):
            return True
    try:
        parsed = urlsplit(value)
        return parsed.username is not None or parsed.password is not None
    except ValueError:
        return True


def _quoted_end(text: str, start: int) -> int:
    """Return the index after a quoted span, or the text end if unclosed."""
    quote = text[start]
    index = start + 1
    length = len(text)
    while index < length:
        character = text[index]
        if character == "\\":
            index += 2
            continue
        if character == quote:
            return index + 1
        index += 1
    return length


def _container_end(text: str, start: int) -> int:
    """Return the index after a balanced container, or the text end if unclosed."""
    stack = [_CONTAINER_CLOSERS[text[start]]]
    index = start + 1
    length = len(text)
    while index < length:
        character = text[index]
        if character in _QUOTE_CHARS:
            index = _quoted_end(text, index)
            continue
        if character == "\\":
            index += 2
            continue
        if character in _CONTAINER_OPENERS:
            stack.append(_CONTAINER_CLOSERS[character])
            index += 1
            continue
        if character in _CONTAINER_CLOSERS_SET and character == stack[-1]:
            stack.pop()
            if not stack:
                return index + 1
        index += 1
    return length


def _mapping_has_sensitive_key(text: str, open_index: int, end: int) -> bool:
    """Whether a balanced mapping has a top-level sensitive assignment key.

    Quoted values are skipped as opaque scalar spans so credential-looking text
    inside a value (``"password=x"``) cannot suppress whole-container masking
    for the mapping's real keys.
    """
    index = open_index + 1
    limit = min(end, len(text))
    expect_key = True
    while index < limit:
        character = text[index]
        if expect_key:
            if character in " \t\r\n,":
                index += 1
                continue
            if character == "}":
                return False
            if character in _QUOTE_CHARS:
                quoted_end = _quoted_end(text, index)
                if quoted_end > limit:
                    quoted_end = limit
                closed = quoted_end > index + 1 and text[quoted_end - 1] == character
                key_text = text[index + 1 : quoted_end - 1 if closed else quoted_end]
                if _is_sensitive_name(key_text):
                    return True
                index = quoted_end
                while index < limit and text[index] in " \t\r\n":
                    index += 1
                if index < limit and text[index] in "=:":
                    index += 1
                    expect_key = False
                elif index < limit and text[index] == "}":
                    return False
                else:
                    # Malformed entry: keep scanning without trusting a bare key.
                    expect_key = False
                continue
            key_start = index
            while index < limit and text[index] not in "=:,}":
                index += 1
            key_text = text[key_start:index].strip()
            if key_text and _is_sensitive_name(key_text):
                return True
            if index < limit and text[index] in "=:":
                index += 1
                expect_key = False
            elif index < limit and text[index] == "}":
                return False
            else:
                expect_key = True
            continue
        if character in _QUOTE_CHARS:
            index = _quoted_end(text, index)
            if index > limit:
                index = limit
            continue
        if character in _CONTAINER_OPENERS:
            index = _container_end(text, index)
            if index > limit:
                index = limit
            continue
        if character == ",":
            expect_key = True
            index += 1
            continue
        if character == "}":
            return False
        index += 1
    return False


def _redact_container_assignments(text: str) -> str:
    """Mask balanced container values assigned to sensitive field names."""
    pieces: list[str] = []
    copied_until = 0
    for match in _SENSITIVE_ASSIGNMENT_PREFIX.finditer(text):
        if match.start() < copied_until:
            continue
        value_start = match.end()
        if (
            value_start >= len(text)
            or text[value_start] not in _CONTAINER_OPENERS
            or _NONE_ASSIGNMENT_VALUE.match(text, value_start) is not None
        ):
            continue
        end = _container_end(text, value_start)
        if (
            text[value_start] == "{"
            and _QUOTED_MAPPING_WRAPPER.match(text, value_start) is not None
            and _mapping_has_sensitive_key(text, value_start, end)
        ):
            # Preserve the historical inner-key redaction shape for wrapper
            # mappings with a real sensitive key; the fixed regex pass below
            # masks those keys while leaving safe siblings intact.
            continue
        pieces.append(text[copied_until : match.start()])
        pieces.append(f"{match.group('label')}={_REDACTED}")
        copied_until = end
    if not pieces:
        return text
    pieces.append(text[copied_until:])
    return "".join(pieces)


_ASCII_WORD_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_"
)
_SENSITIVE_MATCH_LIMIT_FLOOR = 200_000


def _existing_mask_spans(text: str) -> list[tuple[int, int]]:
    """Return the non-overlapping spans already occupied by the fixed mask."""
    spans: list[tuple[int, int]] = []
    position = 0
    while True:
        found = text.find(_REDACTED, position)
        if found < 0:
            return spans
        end = found + len(_REDACTED)
        spans.append((found, end))
        position = end


def _replace_in_segment(segment: str, value: str, boundary: bool) -> str:
    """Replace one value inside a masked-free segment."""
    if boundary:
        return re.sub(
            rf"(?<![A-Za-z0-9_]){re.escape(value)}(?![A-Za-z0-9_])",
            _REDACTED,
            segment,
        )
    return segment.replace(value, _REDACTED)


def _replace_single_value(message: str, value: str, boundary: bool) -> str:
    """Replace one sensitive value without rescanning existing mask text."""
    mask_spans = _existing_mask_spans(message)
    if not mask_spans:
        return _replace_in_segment(message, value, boundary)
    pieces: list[str] = []
    cursor = 0
    for start, end in mask_spans:
        pieces.append(_replace_in_segment(message[cursor:start], value, boundary))
        pieces.append(message[start:end])
        cursor = end
    pieces.append(_replace_in_segment(message[cursor:], value, boundary))
    return "".join(pieces)


def _replace_many_values(message: str, patterns: list[tuple[str, bool]]) -> str:
    """Replace all values in one trie pass with longest-value precedence.

    Existing fixed-mask spans are treated as occupied intervals so an inserted
    or pre-existing mask is never rewritten by a sensitive value that happens
    to be one of its substrings. Selected matches are non-overlapping and
    evaluated longest-first, matching the historical sequential ordering while
    avoiding one full-message scan per distinct value.
    """
    lengths = [len(value) for value, _ in patterns]
    boundaries = [boundary for _, boundary in patterns]
    children: list[dict[str, int]] = [{}]
    failure = [0]
    own: list[int] = [-1]
    for pattern_index, (value, _boundary) in enumerate(patterns):
        node = 0
        for character in value:
            next_node = children[node].get(character)
            if next_node is None:
                next_node = len(children)
                children[node][character] = next_node
                children.append({})
                failure.append(0)
                own.append(-1)
            node = next_node
        own[node] = pattern_index

    terminal_failure = [0] * len(children)
    queue: deque[int] = deque(children[0].values())
    while queue:
        node = queue.popleft()
        for character, next_node in children[node].items():
            candidate = failure[node]
            while candidate and character not in children[candidate]:
                candidate = failure[candidate]
            fallback = children[candidate].get(character, 0)
            if fallback is next_node:
                fallback = 0
            failure[next_node] = fallback
            terminal_failure[next_node] = (
                fallback if own[fallback] >= 0 else terminal_failure[fallback]
            )
            queue.append(next_node)

    match_starts: list[list[int]] = [[] for _ in patterns]
    total_matches = 0
    match_limit = max(len(message) * 8, _SENSITIVE_MATCH_LIMIT_FLOOR)
    message_length = len(message)
    state = 0
    aborted = False
    for index, character in enumerate(message):
        next_state = children[state].get(character)
        if next_state is None:
            while state and character not in children[state]:
                state = failure[state]
            next_state = children[state].get(character, 0)
        state = next_state
        node = state if own[state] >= 0 else terminal_failure[state]
        while node:
            pattern_index = own[node]
            if pattern_index >= 0:
                start = index - lengths[pattern_index] + 1
                match_starts[pattern_index].append(start)
                total_matches += 1
                if total_matches > match_limit:
                    # Pathological nested-value graphs fall back to the
                    # ordered segmented pass instead of retaining an
                    # unbounded intermediate occurrence table.
                    aborted = True
                    break
            node = terminal_failure[node]
        if aborted:
            break
    if aborted:
        current = message
        for value, boundary in patterns:
            current = _replace_single_value(current, value, boundary)
        return current
    if total_matches == 0:
        return message

    intervals = _existing_mask_spans(message)
    for pattern_index, starts in enumerate(match_starts):
        if not starts:
            continue
        pattern_length = lengths[pattern_index]
        boundary = boundaries[pattern_index]
        for start in starts:
            end = start + pattern_length
            position = bisect_left(intervals, (start, -1))
            if position > 0 and intervals[position - 1][1] > start:
                continue
            if position < len(intervals) and intervals[position][0] < end:
                continue
            if boundary:
                # A one-character word value stays masked only when it is
                # standalone in the message after higher-priority replacements
                # have become masks. A word neighbour already covered by an
                # accepted interval becomes ``*`` in the output, so it no
                # longer glues the character into a larger word.
                if start > 0 and message[start - 1] in _ASCII_WORD_CHARS:
                    if not (position > 0 and intervals[position - 1][1] == start):
                        continue
                if end < message_length and message[end] in _ASCII_WORD_CHARS:
                    if not (
                        position < len(intervals) and intervals[position][0] == end
                    ):
                        continue
            if position == len(intervals):
                intervals.append((start, end))
            else:
                intervals.insert(position, (start, end))

    pieces: list[str] = []
    cursor = 0
    for start, end in intervals:
        if start > cursor:
            pieces.append(message[cursor:start])
        pieces.append(_REDACTED)
        cursor = end
    if cursor < message_length:
        pieces.append(message[cursor:])
    return "".join(pieces)


def _replace_sensitive_values(message: str, sensitive_values: set[str]) -> str:
    """Mask every collected sensitive value with deterministic precedence."""
    patterns: list[tuple[str, bool]] = []
    for value in sensitive_values:
        if not value or value.isspace():
            # An empty needle would interleave the mask between every character
            # of the message, and a whitespace-only needle (for example a
            # single space secret) would swap every space for the mask.
            # Whitespace carries no secret material, so skip it instead.
            continue
        boundary = len(value) == 1 and (value.isalnum() or value == "_")
        patterns.append((value, boundary))
    if not patterns:
        return message
    patterns.sort(key=lambda item: (-len(item[0]), item[0]))
    if len(patterns) == 1:
        value, boundary = patterns[0]
        return _replace_single_value(message, value, boundary)
    return _replace_many_values(message, patterns)


def _redact_message(
    message: object,
    setting_value: object = None,
    *,
    force_setting_value: bool = False,
) -> str:
    """Remove transport tokens and supplied values from exception text.

    Caller-controlled values are not safe merely because their field name looks
    ordinary. At a terminal configuration boundary, every exact string/UTF-8
    byte leaf is collected so an opaque value interpolated into ``message`` cannot
    survive. Cycles are ignored, while depth/protocol failures fail closed with a static message;
    continuing with a partially inspected graph would make the redaction
    contract depend on the hostile object's traversal behaviour.
    """
    if type(message) is not str:
        return "Invalid configuration."
    safe_message = message
    sensitive_values: set[str] = set()
    checked_texts: set[str] = set()
    inspection_failed = False

    def record_text(text: str, force: bool) -> None:
        # Repeated identical leaves are classified at most once; a later
        # forced encounter still promotes a previously benign leaf.
        if force:
            sensitive_values.add(text)
            return
        if text in sensitive_values or text in checked_texts:
            return
        if _looks_sensitive_text(text):
            sensitive_values.add(text)
        else:
            checked_texts.add(text)

    def collect(
        value: object,
        name: object,
        seen: dict[int, bool],
        depth: int,
        force: bool,
    ) -> None:
        nonlocal inspection_failed
        # ``force`` requests value replacement for a boundary that has already
        # classified its input as untrusted. Other exception classes retain
        # useful static messages while heuristic transport/credential leaves are
        # still redacted. A mapping value under a sensitive field name is such
        # a credential leaf even when the opaque text itself is not heuristic.
        if name is not None and _is_sensitive_name(name):
            force = True
        if depth > 16:
            inspection_failed = True
            return
        value_id = id(value)
        if value_id in seen:
            if seen[value_id] or not force:
                return
            seen[value_id] = True
        value_type = type(value)
        if (
            value is None
            or value_type is bool
            or value_type is int
            or value_type is float
        ):
            return
        # Use the actual class MRO instead of ``isinstance``: an untrusted
        # object can define a ``__class__`` property, which ``isinstance``
        # consults, and a property that raises would escape this redaction
        # boundary instead of failing closed.
        if value_type is str:
            record_text(cast(str, value), force)
            return
        if value_type is bytes:
            try:
                text = cast(bytes, value).decode("utf-8")
            except UnicodeDecodeError:
                # An undecodable value cannot be compared against the message;
                # retaining the original would expose opaque binary material.
                inspection_failed = True
                return
            record_text(text, force)
            return
        if issubclass(value_type, str):
            try:
                text = str.__str__(cast(str, value))
            except BaseException:
                inspection_failed = True
                return
            if text:
                sensitive_values.add(text)
            return
        if issubclass(value_type, bytes):
            try:
                text = bytes.decode(cast(bytes, value), "utf-8")
            except BaseException:
                inspection_failed = True
                return
            if text:
                sensitive_values.add(text)
            return
        if value_type is bytearray:
            try:
                text = bytes(cast(bytearray, value)).decode("utf-8")
            except UnicodeDecodeError:
                inspection_failed = True
                return
            record_text(text, force)
            return
        if issubclass(value_type, bytearray):
            try:
                segment = bytearray.__getitem__(cast(bytearray, value), slice(None))
                if type(segment) is not bytearray:
                    inspection_failed = True
                    return
                text = bytes(segment).decode("utf-8")
            except BaseException:
                inspection_failed = True
                return
            if text:
                sensitive_values.add(text)
            return
        secret = _secret_text(value)
        if secret is not None:
            sensitive_values.add(_secret_as_text(secret))
            return
        if issubclass(value_type, dict):
            mapping = cast(dict[object, object], value)
            seen[value_id] = seen.get(value_id, False) or force
            try:
                # Base descriptors bypass hostile subclass protocol overrides.
                entries = tuple(
                    mapping.items()
                    if value_type is dict
                    else dict.items(cast(dict[object, object], value))
                )
            except BaseException:
                inspection_failed = True
                return
            for key, item in entries:
                # Ordinary ASCII field labels are metadata, not secret leaves;
                # collecting a one-character label would corrupt unrelated text
                # (for example, ``bad`` would become ``b***d``). Non-field keys
                # remain untrusted and are inspected as values.
                if not (
                    type(key) is str
                    and _SAFE_SETTING_NAME.fullmatch(key) is not None
                    and not _is_credential_shaped_key(key)
                ):
                    collect(key, None, seen, depth + 1, force)
                collect(item, key, seen, depth + 1, force)
            return
        if issubclass(value_type, list):
            seen[value_id] = seen.get(value_id, False) or force
            try:
                list_entries: list[object] = list(
                    cast(list[object], value)
                    if value_type is list
                    else list.__iter__(cast(list[object], value))
                )
            except BaseException:
                inspection_failed = True
                return
            for item in list_entries:
                collect(item, None, seen, depth + 1, force)
            return
        if issubclass(value_type, tuple):
            seen[value_id] = seen.get(value_id, False) or force
            try:
                tuple_entries: tuple[object, ...] = tuple(
                    cast(tuple[object, ...], value)
                    if value_type is tuple
                    else tuple.__iter__(cast(tuple[object, ...], value))
                )
            except BaseException:
                inspection_failed = True
                return
            for item in tuple_entries:
                collect(item, None, seen, depth + 1, force)
            return
        if issubclass(value_type, set):
            seen[value_id] = seen.get(value_id, False) or force
            try:
                # Copying into a tuple preserves the already-stored hashes and
                # never re-invokes hostile element ``__hash__``/``__eq__`` hooks.
                set_entries: tuple[object, ...] = tuple(
                    cast(set[object], value)
                    if value_type is set
                    else set.__iter__(cast(set[object], value))
                )
            except BaseException:
                inspection_failed = True
                return
            for item in set_entries:
                collect(item, None, seen, depth + 1, force)
            return
        if issubclass(value_type, frozenset):
            seen[value_id] = seen.get(value_id, False) or force
            try:
                frozenset_entries: tuple[object, ...] = tuple(
                    cast(frozenset[object], value)
                    if value_type is frozenset
                    else frozenset.__iter__(cast(frozenset[object], value))
                )
            except BaseException:
                inspection_failed = True
                return
            for item in frozenset_entries:
                collect(item, None, seen, depth + 1, force)
            return
        # Arbitrary plugin objects are not introspected.  Their representation
        # may carry a value we cannot safely discover, so fail closed below.
        inspection_failed = True

    collect(setting_value, None, {}, 0, force_setting_value)
    if inspection_failed:
        # A partially traversed graph is not a safe basis for preserving a
        # caller-supplied diagnostic.  The copied public setting value is also
        # bounded/redacted by ``_redact_setting_value``.
        return "Invalid configuration."
    # Combine all collected values into one pass; this avoids a per-value
    # safe_message.replace scan over the full message.
    safe_message = _replace_sensitive_values(message, sensitive_values)

    folded = _fold_prefilter_text(safe_message)
    has_assignment_fragment = _has_sensitive_fragment_hint(folded)
    has_assignment = has_assignment_fragment and (
        "=" in safe_message or ":" in safe_message
    )
    has_auth_scheme = "basic" in folded or "bearer" in folded
    has_header_token = any(token in folded for token in _PREFILTER_HEADER_TOKENS)
    has_uri_scheme = "://" in safe_message
    has_userinfo = ":" in safe_message and "@" in safe_message
    has_cloud_key = "AKIA" in safe_message or "ASIA" in safe_message
    has_jwt = "eyJ" in safe_message
    if not (
        has_assignment
        or has_auth_scheme
        or has_header_token
        or has_uri_scheme
        or has_userinfo
        or has_cloud_key
        or has_jwt
    ):
        # None of the message-level redaction patterns can match: each one
        # requires at least one of the literal preconditions checked above.
        return safe_message

    # A caller can interpolate a URI/header into a message without also passing
    # it as ``setting_value``. Replace the complete transport token, while
    # leaving safe scheme-only documentation such as ``mongodb://`` intact.
    #
    # X1-1 boundary decision (fix round 3): an RFC 3986-invalid password that
    # contains a raw space (``redis://user:hu nter2@host`` — userinfo must
    # percent-encode spaces, RFC 3986 §3.2.1) truncates this replacement at
    # the space and the ``nter2@host`` tail survives. Raw-whitespace
    # passwords are outside the heuristic coverage by design: allowing
    # internal whitespace in the password class would mask ordinary
    # ``name: value @mention`` prose. This is a documented contract boundary,
    # not an oversight.
    if has_uri_scheme:
        safe_message = _URI_IN_MESSAGE.sub(_REDACTED, safe_message)
    # ``urlsplit`` cannot recover userinfo without a ``scheme://`` prefix, so a
    # schemeless ``user:pw@host`` (or empty-username ``:pw@host``) that exists
    # only in the message text needs its own fallback.  The lookbehind keeps
    # the pattern off colon-bearing ratio/time text that lacks userinfo.
    #
    # X1-1 boundary decision: the raw-space password form
    # ``user:hu nter2@host`` deliberately misses here too (the password class
    # excludes whitespace); see the RFC 3986 contract note above.
    if has_userinfo:
        safe_message = _SCHEMELESS_USERINFO_IN_MESSAGE.sub(_REDACTED, safe_message)
    # Bare ``Authorization``-scheme credentials (X5-2) carry no structural
    # wrapper at all; both the credential-shaped scheme+token form and a token
    # carrying a known credential fragment are masked anywhere in the message.
    if has_auth_scheme:
        safe_message = _AUTH_SCHEME_CREDENTIAL.sub(_REDACTED, safe_message)
        safe_message = _AUTH_SCHEME_SENSITIVE_TOKEN.sub(_REDACTED, safe_message)
    # Bare cloud access-key ids and JWT tokens are credential-shaped even when
    # no key=value/header/URL wrapper is present.
    if has_cloud_key:
        safe_message = _AWS_ACCESS_KEY_ID.sub(_REDACTED, safe_message)
    if has_jwt:
        safe_message = _JWT_TOKEN.sub(_REDACTED, safe_message)
    if has_header_token:
        safe_message = _SENSITIVE_HEADER_LINE.sub("<redacted-header>:", safe_message)
    if has_assignment and any(opener in safe_message for opener in "[({"):
        safe_message = _redact_container_assignments(safe_message)
    if has_assignment:
        safe_message = _SENSITIVE_ASSIGNMENT.sub(
            lambda match: f"{match.group('label')}={_REDACTED}",
            safe_message,
        )
    if has_header_token and _SENSITIVE_HEADER.search(safe_message):
        safe_message = _SENSITIVE_HEADER.sub("<redacted-header>:", safe_message)
    return safe_message


def _safe_diagnostic_label(value: object) -> str | None:
    """Retain ordinary metadata labels without invoking custom string hooks."""
    if type(value) is str and not _looks_sensitive_text(value):
        return value
    return None


def _safe_setting_name(name: object) -> str | None:
    """Keep field labels while rejecting URI/header-shaped labels and probes."""
    if type(name) is not str or not _SAFE_SETTING_NAME.fullmatch(name):
        return None
    # Test and plugin marker values are commonly passed as labels by mistake.
    # They are not package field names and retaining them defeats traceback-free
    # configuration diagnostics.
    if "marker" in name.lower():
        return None
    return name


def _is_credential_shaped_key(value: str) -> bool:
    """Detect mapping keys that are credential material rather than labels."""
    if (
        _AWS_ACCESS_KEY_ID.search(value) is not None
        or _JWT_TOKEN.search(value) is not None
        or _URI_PREFIX.search(value) is not None
        or _SCHEMELESS_USERINFO.search(value) is not None
    ):
        return True
    try:
        parsed = urlsplit(value)
    except ValueError:
        return True
    return parsed.username is not None or parsed.password is not None


def _safe_mapping_key(key: object) -> object:
    """Retain only ordinary configuration labels as nested mapping keys."""
    if type(key) is str:
        return (
            key
            if _SAFE_SETTING_NAME.fullmatch(key) is not None
            and not _is_credential_shaped_key(key)
            else _REDACTED
        )
    key_type = type(key)
    if (
        key_type is bool
        or key_type is int
        or key_type is float
        or key_type is type(None)
    ):
        return key
    return _REDACTED


def _taint_scalar_text(
    text: str,
    tainted_text: set[str],
    tainted_bytes: set[bytes],
) -> None:
    if not text:
        return
    tainted_text.add(text)
    try:
        encoded = text.encode("utf-8")
    except UnicodeEncodeError:
        return
    if encoded:
        tainted_bytes.add(encoded)


def _taint_scalar_bytes(
    raw: bytes,
    tainted_text: set[str],
    tainted_bytes: set[bytes],
) -> None:
    if not raw:
        return
    tainted_bytes.add(raw)
    try:
        decoded = raw.decode("utf-8")
    except UnicodeDecodeError:
        return
    if decoded:
        tainted_text.add(decoded)


def _taint_sensitive_graph(
    value: object,
    tainted_ids: set[int],
    tainted_text: set[str],
    tainted_bytes: set[bytes],
    depth: int,
) -> None:
    """Record every alias inside a value that sits under a sensitive name."""
    if depth > 16:
        return
    value_type = type(value)
    if value is None or value_type is bool or value_type is int or value_type is float:
        return
    if issubclass(value_type, str):
        try:
            text = (
                cast(str, value) if value_type is str else str.__str__(cast(str, value))
            )
        except BaseException:
            return
        if type(text) is str:
            _taint_scalar_text(text, tainted_text, tainted_bytes)
        return
    if issubclass(value_type, bytes):
        try:
            raw = (
                cast(bytes, value)
                if value_type is bytes
                else bytes.__bytes__(cast(bytes, value))
            )
        except BaseException:
            return
        if type(raw) is bytes:
            _taint_scalar_bytes(raw, tainted_text, tainted_bytes)
        return
    if issubclass(value_type, bytearray):
        try:
            if value_type is bytearray:
                raw_bytes = bytes(cast(bytearray, value))
            else:
                segment = bytearray.__getitem__(cast(bytearray, value), slice(None))
                raw_bytes = bytes(segment) if type(segment) is bytearray else None
        except BaseException:
            raw_bytes = None
        if type(raw_bytes) is bytes:
            _taint_scalar_bytes(raw_bytes, tainted_text, tainted_bytes)
        return
    secret = _secret_text(value)
    if secret is not None:
        if type(secret) is bytes:
            _taint_scalar_bytes(secret, tainted_text, tainted_bytes)
        elif type(secret) is str:
            _taint_scalar_text(secret, tainted_text, tainted_bytes)
        return
    if (
        value_type is not dict
        and value_type is not list
        and value_type is not tuple
        and value_type is not set
        and value_type is not frozenset
    ):
        return
    value_id = id(value)
    if value_id in tainted_ids:
        return
    tainted_ids.add(value_id)
    if value_type is dict:
        for item in dict.values(cast(dict[object, object], value)):
            _taint_sensitive_graph(
                item, tainted_ids, tainted_text, tainted_bytes, depth + 1
            )
    elif value_type is list:
        for item in cast(list[object], value):
            _taint_sensitive_graph(
                item, tainted_ids, tainted_text, tainted_bytes, depth + 1
            )
    elif value_type is tuple:
        for item in cast(tuple[object, ...], value):
            _taint_sensitive_graph(
                item, tainted_ids, tainted_text, tainted_bytes, depth + 1
            )
    elif value_type is set:
        for item in cast(set[object], value):
            _taint_sensitive_graph(
                item, tainted_ids, tainted_text, tainted_bytes, depth + 1
            )
    else:
        for item in cast(frozenset[object], value):
            _taint_sensitive_graph(
                item, tainted_ids, tainted_text, tainted_bytes, depth + 1
            )


def _collect_tainted_aliases(
    value: object,
    setting_name: object,
    seen: set[int],
    tainted_ids: set[int],
    tainted_text: set[str],
    tainted_bytes: set[bytes],
    depth: int,
) -> None:
    """Locate values reachable through sensitive field names before copying."""
    if depth > 16:
        return
    if setting_name is not None and _is_sensitive_name(setting_name):
        _taint_sensitive_graph(value, tainted_ids, tainted_text, tainted_bytes, depth)
        return
    value_type = type(value)
    if value is None or value_type is bool or value_type is int or value_type is float:
        return
    if value_type is str or value_type is bytes:
        return
    if _is_secret_value(value):
        _taint_sensitive_graph(value, tainted_ids, tainted_text, tainted_bytes, depth)
        return
    if (
        value_type is not dict
        and value_type is not list
        and value_type is not tuple
        and value_type is not set
        and value_type is not frozenset
    ):
        return
    value_id = id(value)
    if value_id in seen:
        return
    seen.add(value_id)
    if value_type is dict:
        for key, item in dict.items(cast(dict[object, object], value)):
            _collect_tainted_aliases(
                item,
                key,
                seen,
                tainted_ids,
                tainted_text,
                tainted_bytes,
                depth + 1,
            )
    elif value_type is list:
        for item in cast(list[object], value):
            _collect_tainted_aliases(
                item,
                setting_name,
                seen,
                tainted_ids,
                tainted_text,
                tainted_bytes,
                depth + 1,
            )
    elif value_type is tuple:
        for item in cast(tuple[object, ...], value):
            _collect_tainted_aliases(
                item,
                setting_name,
                seen,
                tainted_ids,
                tainted_text,
                tainted_bytes,
                depth + 1,
            )
    elif value_type is set:
        for item in cast(set[object], value):
            _collect_tainted_aliases(
                item,
                setting_name,
                seen,
                tainted_ids,
                tainted_text,
                tainted_bytes,
                depth + 1,
            )
    else:
        for item in cast(frozenset[object], value):
            _collect_tainted_aliases(
                item,
                setting_name,
                seen,
                tainted_ids,
                tainted_text,
                tainted_bytes,
                depth + 1,
            )


def _redact_setting_value(
    value: object,
    setting_name: object,
    *,
    _seen: set[int] | None = None,
    _depth: int = 0,
    _tainted_ids: set[int] | None = None,
    _tainted_text: set[str] | None = None,
    _tainted_bytes: set[bytes] | None = None,
) -> object:
    """Copy nested configuration containers without secret or transport leaves.

    This is deliberately a bounded, cycle-aware copier.  Retaining the original
    mapping/list or an arbitrary plugin object on an exception would let
    ``repr(exc)`` or later logging recover credentials through a nested reference.
    """
    if _depth > 16:
        return _REDACTED
    # A hostile key subclass can override ``lower`` or other protocol methods.
    # Treat values under such keys as sensitive instead of attempting to inspect
    # the key or retaining an opaque value beneath a redacted key.  Identity
    # comparisons avoid dispatching a hostile metaclass ``__hash__``/``__eq__``.
    if setting_name is not None:
        setting_name_type = type(setting_name)
        if (
            setting_name_type is not str
            and setting_name_type is not bool
            and setting_name_type is not int
            and setting_name_type is not float
            and setting_name_type is not bytes
            and setting_name_type is not type(None)
        ):
            return _REDACTED
    if value is None:
        # Preserve the historical contract for omitted secret fields. URI/URL
        # fields can legitimately be omitted and therefore retain ``None``.
        if type(setting_name) is str:
            lowered_name = setting_name.lower()
        elif type(setting_name) is bytes:
            lowered_name = bytes.decode(setting_name, "latin-1").lower()
        else:
            lowered_name = ""
        if _is_sensitive_name(setting_name) and not any(
            fragment in lowered_name for fragment in ("uri", "url")
        ):
            return _REDACTED
        return None
    if _is_sensitive_name(setting_name) or _is_secret_value(value):
        return _REDACTED
    if type(value) is str:
        if _tainted_text is not None and value in _tainted_text:
            return _REDACTED
        return _REDACTED if _looks_sensitive_text(value) else value
    if type(value) is bytes:
        if _tainted_bytes is not None and value in _tainted_bytes:
            return _REDACTED
        try:
            decoded = value.decode("utf-8")
        except UnicodeDecodeError:
            # Invalid UTF-8 cannot be classified as a safe diagnostic value.
            # Do not retain opaque binary material on the exception object.
            return _REDACTED
        return _REDACTED if decoded and _looks_sensitive_text(decoded) else value

    if _seen is None:
        _seen = set()
    if _tainted_ids is None:
        _tainted_ids = set()
        _tainted_text = set()
        _tainted_bytes = set()
        _collect_tainted_aliases(
            value,
            setting_name,
            set(),
            _tainted_ids,
            _tainted_text,
            _tainted_bytes,
            _depth,
        )
    value_id = id(value)
    if value_id in _tainted_ids or value_id in _seen:
        return _REDACTED
    if type(value) is dict:
        mapping = cast(dict[object, object], value)
        _seen.add(value_id)
        redacted: dict[object, object] = {}
        try:
            entries = tuple(mapping.items())
        except Exception:
            return _REDACTED
        for key, item in entries:
            safe_key = _safe_mapping_key(key)
            if _is_sensitive_name(key):
                redacted[safe_key] = _REDACTED
            else:
                redacted[safe_key] = _redact_setting_value(
                    item,
                    key,
                    _seen=_seen,
                    _depth=_depth + 1,
                    _tainted_ids=_tainted_ids,
                    _tainted_text=_tainted_text,
                    _tainted_bytes=_tainted_bytes,
                )
        return redacted
    if type(value) is list:
        _seen.add(value_id)
        return [
            _redact_setting_value(
                item,
                setting_name,
                _seen=_seen,
                _depth=_depth + 1,
                _tainted_ids=_tainted_ids,
                _tainted_text=_tainted_text,
                _tainted_bytes=_tainted_bytes,
            )
            for item in cast(list[object], value)
        ]
    if type(value) is tuple:
        _seen.add(value_id)
        return tuple(
            _redact_setting_value(
                item,
                setting_name,
                _seen=_seen,
                _depth=_depth + 1,
                _tainted_ids=_tainted_ids,
                _tainted_text=_tainted_text,
                _tainted_bytes=_tainted_bytes,
            )
            for item in cast(tuple[object, ...], value)
        )
    if type(value) is set:
        _seen.add(value_id)
        return {
            _redact_setting_value(
                item,
                setting_name,
                _seen=_seen,
                _depth=_depth + 1,
                _tainted_ids=_tainted_ids,
                _tainted_text=_tainted_text,
                _tainted_bytes=_tainted_bytes,
            )
            for item in cast(set[object], value)
        }
    if type(value) is frozenset:
        _seen.add(value_id)
        return frozenset(
            _redact_setting_value(
                item,
                setting_name,
                _seen=_seen,
                _depth=_depth + 1,
                _tainted_ids=_tainted_ids,
                _tainted_text=_tainted_text,
                _tainted_bytes=_tainted_bytes,
            )
            for item in cast(frozenset[object], value)
        )
    # Primitive non-secret values remain useful in configuration diagnostics.
    value_type = type(value)
    if value_type is bool or value_type is int or value_type is float:
        return value
    # Do not retain arbitrary plugin objects: their repr/attributes may contain
    # credentials and they are not needed after validation has failed.
    return _REDACTED


class BackendError(Exception):
    """Base exception for all backend-related errors.

    All custom exceptions in this package inherit from BackendError,
    allowing users to catch all backend-related errors with a single
    except clause.
    """


class BackendOperationTimeout(BackendError):
    """A bounded reactor-facing backend operation exceeded its wait budget.

    The worker performing a synchronous third-party SDK call may still be
    unwinding after this error is delivered to the reactor. Callers must keep
    operation ordering/ownership fences in place until that worker completes.
    """

    def __init__(self, operation: str, timeout: float) -> None:
        safe_operation = (
            operation
            if type(operation) is str and not _looks_sensitive_text(operation)
            else "backend-operation"
        )
        timeout_type = type(timeout)
        safe_timeout: float | int | None = (
            timeout if timeout_type is int or timeout_type is float else None
        )
        super().__init__(f"Backend operation timed out: {safe_operation}.")
        self.operation = safe_operation
        self.timeout = safe_timeout


class BackendConnectionError(BackendError):
    """Exception raised for connection-related errors.

    This includes failures to establish initial connections, lost
    connections during operation, and authentication failures.

    Attributes:
        backend_type: The type of backend that failed to connect.
        message: Explanation of the error.
    """

    def __init__(self, message: str, backend_type: str | None = None) -> None:
        safe_message = _redact_message(
            message,
            backend_type,
            force_setting_value=backend_type is not None
            and type(backend_type) is not str,
        )
        safe_backend_type = (
            backend_type
            if type(backend_type) is str and not _looks_sensitive_text(backend_type)
            else (None if backend_type is None else "backend")
        )
        super().__init__(safe_message)
        self.backend_type = safe_backend_type
        self.message = safe_message


class QueueError(BackendError):
    """Exception raised for queue operation errors.

    This includes failures to push/pop items, queue full conditions,
    and serialization errors for queue items.

    Attributes:
        queue_name: The name of the queue where the error occurred.
        operation: The operation being performed (push, pop, etc.).
    """

    def __init__(
        self,
        message: str,
        queue_name: str | None = None,
        operation: str | None = None,
    ) -> None:
        safe_queue_name = (
            queue_name
            if type(queue_name) is str and not _looks_sensitive_text(queue_name)
            else (None if queue_name is None else _REDACTED)
        )
        safe_message = _redact_message(
            message,
            queue_name,
            force_setting_value=queue_name is not None and type(queue_name) is not str,
        )
        super().__init__(safe_message)
        self.queue_name = safe_queue_name
        self.operation = _safe_diagnostic_label(operation)


class QueueOutcomeIndeterminateError(QueueError):
    """A queue mutation may have committed before its response was lost."""


class SetOutcomeIndeterminateError(BackendConnectionError):
    """A set mutation may have committed before its response was lost."""


class StorageError(BackendError):
    """Exception raised for storage operation errors.

    This covers failures in StorageBackend operations (``store`` / ``retrieve``
    / ``delete`` / ``exists`` / ``ttl`` / ``list_storage_keys`` /
    ``clear_storage``). Raising
    ``StorageError`` instead of returning a silent sentinel (``None`` / ``False``)
    prevents the item pipeline from treating a failed write as a success.

    ``except BackendError`` catches every storage-path failure uniformly
    across memcached / dynamodb / mongodb (mirrors the queue-op ``QueueError``
    contract).

    Attributes:
        operation: The storage operation that failed (``store``, ``retrieve``,
            ``delete``, ``exists``, ``ttl``, ``list_storage_keys``,
            ``clear_storage``).
        key: The storage key the operation was performed on, or ``None`` for
            keyless operations (``clear_storage``).
    """

    def __init__(
        self,
        message: str,
        operation: str | None = None,
        key: str | None = None,
    ) -> None:
        safe_key = (
            key
            if type(key) is str and not _looks_sensitive_text(key)
            else (None if key is None else _REDACTED)
        )
        safe_message = _redact_message(
            message,
            key,
            force_setting_value=key is not None and type(key) is not str,
        )
        super().__init__(safe_message)
        self.operation = _safe_diagnostic_label(operation)
        self.key = safe_key


class StorageOutcomeIndeterminateError(StorageError):
    """A storage mutation may have committed before its response was lost."""


class StorageBackpressureError(StorageError):
    """Item admission was rejected because the batched buffer is full.

    Unlike a backend :class:`StorageError`, this means the item was never
    accepted by the in-process batching strategy.  The message is intentionally
    fixed: rejected keys and values must not become part of an operational
    exception surface.
    """

    def __init__(self, *, operation: str | None = "store") -> None:
        super().__init__(
            "Batched storage is at capacity.",
            operation=operation,
            key=None,
        )


class SerializationError(BackendError):
    """Exception raised for serialization/deserialization errors.

    This includes JSON encoding/decoding errors and other data
    transformation failures.

    Attributes:
        data: The data that failed to serialize/deserialize.
        serializer: The serializer that failed.
    """

    def __init__(
        self,
        message: str,
        data: object = None,
        serializer: str | None = None,
    ) -> None:
        safe_data = _redact_setting_value(data, "data")
        data_type = type(data)
        string_like_data = issubclass(data_type, (str, bytes))
        safe_message = _redact_message(
            message,
            data,
            force_setting_value=(
                string_like_data and data_type is not str and data_type is not bytes
            ),
        )
        safe_message = _redact_message(
            safe_message,
            serializer,
            force_setting_value=serializer is not None and type(serializer) is not str,
        )
        super().__init__(safe_message)
        self.data = safe_data
        self.serializer = _safe_diagnostic_label(serializer)


class ConfigurationError(BackendError):
    """Exception raised for configuration errors.

    This includes invalid settings, missing required parameters,
    and validation failures.

    The ``setting_value`` attribute is automatically redacted when either:
    - The value is a pydantic ``SecretStr`` / ``SecretBytes`` (detected by type
      name, no pydantic import required)
    - The ``setting_name`` contains a sensitive fragment (``password``,
      ``secret``, ``api_key``, ``apikey``, ``api-key``, ``token``, ``credential``,
      ``pass``, ``pwd``, ``private_key``)

    Redaction prevents accidental secret leaks via ``repr(exc)`` or
    debug-logging the exception. The raw value is never retained on the
    exception object once redacted.

    Attributes:
        setting_name: The name of the setting that caused the error.
        setting_value: The invalid value (or ``***REDACTED***`` if sensitive).
    """

    setting_name: str | None
    setting_value: object

    def __init__(
        self,
        message: str,
        setting_name: str | None = None,
        setting_value: object = None,
    ) -> None:
        safe_name = _safe_setting_name(setting_name)
        secret = _secret_text(setting_value)
        if secret is None and _is_sensitive_name(setting_name):
            if type(setting_value) is str or type(setting_value) is bytes:
                secret = setting_value
        trusted_static_message = (
            type(message) is str and message in _TRUSTED_STATIC_MESSAGES
        )
        if trusted_static_message:
            assert type(message) is str
            safe_message = message
        else:
            safe_message = _redact_message(
                message,
                setting_value,
                # Configuration diagnostics are a terminal boundary: an opaque
                # value may be a credential even when its label is innocuous.
                force_setting_value=setting_value is not None
                or (
                    setting_name is not None
                    and (safe_name is None or _is_sensitive_name(setting_name))
                ),
            )
        if not trusted_static_message and secret is not None:
            # An empty needle would interleave the mask between every character
            # of the message; a whitespace-only needle would swap every space
            # for the mask. Neither carries secret material, so skip both.
            secret_text = _secret_as_text(secret)
            if secret_text and not secret_text.isspace():
                safe_message = safe_message.replace(secret_text, _REDACTED)
        super().__init__(safe_message)
        self.setting_name = safe_name
        if setting_name is not None and safe_name is None:
            self.setting_value = _REDACTED
        else:
            self.setting_value = _redact_setting_value(setting_value, safe_name)
