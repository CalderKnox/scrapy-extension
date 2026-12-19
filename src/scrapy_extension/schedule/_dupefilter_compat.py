"""Scrapy dupefilter lifecycle/declaration compatibility helpers.

Extracted from ``scheduler.py`` (pure move). This module must not log:
caplog/logger tests pin the ``scrapy_extension.schedule.scheduler``
logger name; if logging is ever needed here, reuse that historical name."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from inspect import getattr_static, signature
from types import GetSetDescriptorType, MemberDescriptorType
from typing import TYPE_CHECKING, Any

from scrapy.http import Request

if TYPE_CHECKING:
    from scrapy import Spider


_MISSING_STATIC_ATTRIBUTE = object()


@dataclass(frozen=True, slots=True)
class _BackendDupeFilterLifecycle:
    """Resolved lifecycle capability for the bundled dupefilter family.

    The predicate uses type-based subclass detection rather than a bare
    ``isinstance`` so an untrusted object cannot spoof ``__class__``; a real
    plugin subclass keeps the bundled ownership protocol unless it explicitly
    overrides ``close``.  An override is still a bundled lifecycle component,
    but must be invoked through its public hook rather than bypassed with the
    base class' exact release token.
    """

    uses_release_hook: bool


def _backend_dupefilter_lifecycle(
    dupefilter: object,
) -> _BackendDupeFilterLifecycle | None:
    """Return the one polymorphic lifecycle capability, or ``None``."""
    from scrapy_extension.dupefilter.dupefilter import BackendDupeFilter

    if not issubclass(type(dupefilter), BackendDupeFilter):
        return None
    declared_close = getattr_static(dupefilter, "close", _MISSING_STATIC_ATTRIBUTE)
    base_close = getattr_static(BackendDupeFilter, "close", _MISSING_STATIC_ATTRIBUTE)
    return _BackendDupeFilterLifecycle(uses_release_hook=declared_close is base_close)


def _call_dupefilter_open(dupefilter: object, spider: Spider) -> Any:
    """Call a dupefilter's Scrapy-2.17 lifecycle hook compatibly.

    Scrapy's stable ``BaseDupeFilter`` contract is ``open()``; the scheduler's
    own ``open(spider)`` argument must not be forwarded to generic filters such
    as ``RFPDupeFilter``.  ``BackendDupeFilter`` predates that contract in this
    package because it uses the spider to resolve ``{spider}`` keys, so retain
    its package-specific call.  Required-argument and variadic third-party test
    doubles remain supported for source compatibility.
    """
    open_hook = getattr(dupefilter, "open")
    if _backend_dupefilter_lifecycle(dupefilter) is not None:
        try:
            parameters = tuple(signature(open_hook).parameters.values())
        except (TypeError, ValueError):
            return open_hook(spider)
        # The bundled base hook is spider-aware, and subclasses that keep a
        # positional parameter retain that contract. A subclass that restores
        # Scrapy's standard zero-argument ``open(self)`` contract must not
        # receive a positional spider it cannot accept.
        accepts_positional = any(
            parameter.kind
            in (
                parameter.POSITIONAL_ONLY,
                parameter.POSITIONAL_OR_KEYWORD,
                parameter.VAR_POSITIONAL,
            )
            for parameter in parameters
        )
        if accepts_positional:
            return open_hook(spider)
        return open_hook()
    try:
        parameters = tuple(signature(open_hook).parameters.values())
    except (TypeError, ValueError):
        # Some proxy objects (including older Scrapy extensions) do not expose
        # a signature. Their historical spider-aware form is the safest fallback.
        return open_hook(spider)
    # ``*args`` accepts a positional spider; ``**kwargs`` alone does not, so
    # passing the spider to ``open(self, **kwargs)`` would raise TypeError.
    accepts_positional_spider = any(
        parameter.kind is parameter.VAR_POSITIONAL for parameter in parameters
    ) or any(
        parameter.kind in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
        and parameter.default is parameter.empty
        for parameter in parameters
    )
    if accepts_positional_spider:
        return open_hook(spider)
    return open_hook()


def _static_declaration_rank(component: object, name: str) -> int | None:
    """Return how close a class-declared capability is in the concrete MRO.

    Per-instance attributes (including autospec-created ``MagicMock`` methods)
    and dynamic ``__getattr__`` values are not stable protocol declarations.
    """
    try:
        instance_attributes = object.__getattribute__(component, "__dict__")
    except (AttributeError, TypeError):
        instance_attributes = {}
    except Exception:
        return None
    if type(instance_attributes) is dict:
        if name in instance_attributes:
            return None
    elif instance_attributes:
        return None
    if (
        getattr_static(component, name, _MISSING_STATIC_ATTRIBUTE)
        is _MISSING_STATIC_ATTRIBUTE
    ):
        return None
    for index, cls in enumerate(type(component).__mro__):
        if name in vars(cls):
            if _is_per_instance_descriptor(vars(cls)[name]):
                return None
            return index
    return None


# Bounded rank cache (P1-1). Keys hold strong class references, so the bound
# keeps dynamically created classes from growing the entry set unbounded;
# past the bound the rank is simply computed fresh per call.
_CLASS_DECLARATION_RANK_CACHE: dict[tuple[type, str], int | None] = {}
_CLASS_DECLARATION_RANK_CACHE_MAX_ENTRIES = 512


def _class_declaration_rank(cls: type, name: str) -> int | None:
    """Rank a class-declared capability in ``cls``'s own MRO (P1-1 cache).

    Only sound after the caller has rejected every per-instance shadow of
    ``name`` — ``getattr_static`` would otherwise see instance attributes
    and make the rank instance-dependent, so a type-keyed cache would go
    stale. ``_atomic_dupefilter_methods`` guarantees that with its complete
    instance-``__dict__`` guard before consulting this helper.
    """
    key = (cls, name)
    cache = _CLASS_DECLARATION_RANK_CACHE
    if key in cache:
        return cache[key]
    rank: int | None = None
    for index, klass in enumerate(cls.__mro__):
        if name in vars(klass):
            declared = vars(klass)[name]
            # ``__slots__`` members and properties store per-instance state or
            # execute arbitrary getters. They are not a stable class-level
            # protocol declaration: a slot can shadow a base method per
            # instance, and an unassigned slot raises AttributeError on read.
            if _is_per_instance_descriptor(declared):
                rank = None
            else:
                rank = index
            break
    if len(cache) < _CLASS_DECLARATION_RANK_CACHE_MAX_ENTRIES:
        cache[key] = rank
    return rank


def _is_per_instance_descriptor(declared: object) -> bool:
    """Whether a class attribute stores or computes per-instance state."""
    declared_type = type(declared)
    if declared_type in (MemberDescriptorType, GetSetDescriptorType):
        return True
    if declared_type is property:
        return True
    try:
        return property in declared_type.__mro__
    except Exception:
        return False


def _safe_protocol_attribute(dupefilter: object, name: str) -> Any:
    """Read one class-level protocol attribute without letting it escape."""
    try:
        return getattr(dupefilter, name)
    except Exception:
        # A descriptor or proxy hook may fail; the stable ``request_seen``
        # fallback is the coherent behavior when the optional atomic protocol
        # cannot be resolved.
        return None


def _atomic_dupefilter_methods(
    dupefilter: object,
) -> (
    tuple[
        Callable[[Request, object], Any],
        Callable[[object], None],
        Callable[[object], None] | None,
        Callable[[object], None],
        Callable[[object], None],
    ]
    | None
):
    """Resolve an explicitly compatible transactional dupefilter extension."""
    try:
        instance_attributes = object.__getattribute__(dupefilter, "__dict__")
    except (AttributeError, TypeError):
        instance_attributes = {}
    except Exception:
        return None
    # Every name whose declaration rank feeds this resolution must be free of
    # per-instance shadows before the type-keyed rank cache is consulted —
    # otherwise the cached rank of one instance could go stale for another.
    protocol_names = (
        "request_seen_with_reservation",
        "commit_reservation",
        "commit_volatile_reservation",
        "rollback_reservation",
        "rollback_reservation_intent",
        "_atomic_protocol_request_seen",
        "request_seen",
    )
    if type(instance_attributes) is dict:
        if any(name in instance_attributes for name in protocol_names):
            # A coherent extension is a class-level protocol. Per-instance
            # shadows (including autospec mocks) can expose an arbitrary partial
            # combination, and Scrapy's stable ``request_seen`` hook is
            # intentionally monkeypatchable per instance — an inherited
            # extension must not bypass that closer policy override.
            return None
    elif instance_attributes:
        # A non-dict instance attribute container cannot prove absence of
        # per-instance shadows; fail closed to the stable legacy hook.
        return None
    dupefilter_class = type(dupefilter)
    for klass in dupefilter_class.__mro__:
        namespace = vars(klass)
        for name in protocol_names:
            declared = namespace.get(name, _MISSING_STATIC_ATTRIBUTE)
            if declared is not _MISSING_STATIC_ATTRIBUTE and (
                _is_per_instance_descriptor(declared)
            ):
                # ``__slots__``/property declarations are per-instance storage
                # rather than class-level protocol methods.
                return None
    atomic_rank = _class_declaration_rank(
        dupefilter_class,
        "request_seen_with_reservation",
    )
    commit_rank = _class_declaration_rank(dupefilter_class, "commit_reservation")
    rollback_rank = _class_declaration_rank(dupefilter_class, "rollback_reservation")
    intent_rank = _class_declaration_rank(
        dupefilter_class,
        "rollback_reservation_intent",
    )
    if (
        atomic_rank is None
        or commit_rank is None
        or rollback_rank is None
        or intent_rank is None
    ):
        return None

    # Existing BackendDupeFilter subclasses may override only Scrapy's stable
    # request_seen() hook. An inherited newer extension must not bypass that
    # custom policy unless the subclass also declares the atomic method at least
    # as close in the MRO.
    standard_rank = _class_declaration_rank(dupefilter_class, "request_seen")
    if standard_rank is not None and standard_rank < atomic_rank:
        return None
    canonical_rank = _class_declaration_rank(
        dupefilter_class,
        "_atomic_protocol_request_seen",
    )
    if canonical_rank is not None and canonical_rank == standard_rank:
        canonical_standard = getattr_static(
            dupefilter,
            "_atomic_protocol_request_seen",
        )
        current_standard = getattr_static(dupefilter, "request_seen")
        if current_standard is not canonical_standard:
            return None

    atomic = _safe_protocol_attribute(dupefilter, "request_seen_with_reservation")
    commit = _safe_protocol_attribute(dupefilter, "commit_reservation")
    volatile_commit: Callable[[object], None] | None = None
    if (
        _class_declaration_rank(dupefilter_class, "commit_volatile_reservation")
        is not None
    ):
        candidate = _safe_protocol_attribute(
            dupefilter,
            "commit_volatile_reservation",
        )
        if callable(candidate):
            volatile_commit = candidate
    rollback = _safe_protocol_attribute(dupefilter, "rollback_reservation")
    rollback_intent = _safe_protocol_attribute(
        dupefilter,
        "rollback_reservation_intent",
    )
    if (
        not callable(atomic)
        or not callable(commit)
        or not callable(rollback)
        or not callable(rollback_intent)
    ):
        return None
    return atomic, commit, volatile_commit, rollback, rollback_intent
