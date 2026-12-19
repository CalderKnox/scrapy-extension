"""Static error boundaries for untrusted configuration and backend inputs."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from functools import wraps
from logging import Logger
from typing import Any, ParamSpec, TypeVar, cast

from scrapy_extension.exceptions.base import (
    BackendConnectionError,
    BackendError,
    BackendOperationTimeout,
    ConfigurationError,
    QueueError,
    QueueOutcomeIndeterminateError,
    SerializationError,
    SetOutcomeIndeterminateError,
    StorageBackpressureError,
    StorageError,
    StorageOutcomeIndeterminateError,
)

_P = ParamSpec("_P")
_T = TypeVar("_T")
_TYPE_MRO_DESCRIPTOR = type.__dict__["__mro__"]
_TYPE_NAMESPACE_DESCRIPTOR = type.__dict__["__dict__"]
_TYPE_NAMESPACE_TYPE = type(type.__dict__)
_EXCEPTION_STATE_DESCRIPTORS: tuple[tuple[object, object], ...] = (
    (BaseException.__dict__["__traceback__"], None),
    (BaseException.__dict__["__cause__"], None),
    (BaseException.__dict__["__context__"], None),
    (BaseException.__dict__["__suppress_context__"], True),
)


def _is_static_container(collection: object) -> bool:
    """Whether ``collection`` is an exact built-in container type."""
    collection_type = type(collection)
    return (
        collection_type is frozenset
        or collection_type is set
        or collection_type is tuple
        or collection_type is list
        or collection_type is dict
    )


def _is_static_member(value: object, collection: Collection[str]) -> bool:
    """Membership test against a static built-in allowlist without dispatch.

    Decorator allowlists are package-owned constant containers.  Rejecting
    custom containers (and comparing only exact strings) prevents a hostile
    ``__contains__``/``__eq__`` hook from running or raising during a boundary.
    """
    if type(value) is not str or not _is_static_container(collection):
        return False
    for item in collection:
        if type(item) is str and item == value:
            return True
    return False


def _type_mro(candidate: object) -> tuple[object, ...] | None:
    """Return a class MRO without dispatching hostile metaclass hooks."""
    try:
        mro = _TYPE_MRO_DESCRIPTOR.__get__(candidate, type)
    except BaseException:
        return None
    return mro if type(mro) is tuple else None


def _type_namespace(candidate: object) -> Mapping[str, object] | None:
    """Return a class namespace without dispatching metaclass hooks."""
    try:
        namespace = _TYPE_NAMESPACE_DESCRIPTOR.__get__(candidate, type)
    except BaseException:
        return None
    if type(namespace) is not _TYPE_NAMESPACE_TYPE:
        return None
    return cast(Mapping[str, object], namespace)


def _instance_state(error: BaseException) -> dict[object, object] | None:
    """Read an exact instance dict through the base descriptor."""
    try:
        state = BaseException.__dict__["__dict__"].__get__(error, BaseException)
    except BaseException:
        return None
    return state if type(state) is dict else None


def _matches_exception_types(
    error_type: type[BaseException],
    collection: Collection[type[Exception]],
    *,
    subclasses: bool,
) -> bool:
    """Match one exception type against a static allowed type collection."""
    if not _is_static_container(collection):
        return False
    if subclasses:
        error_mro = _type_mro(error_type)
        if error_mro is None:
            return False
        for candidate in collection:
            if _type_mro(candidate) is None:
                continue
            if any(base is candidate for base in error_mro):
                return True
        return False
    for candidate in collection:
        if _type_mro(candidate) is None:
            continue
        if error_type is candidate:
            return True
    return False


def _scrub_exception_state(error: BaseException) -> None:
    """Clear chain/traceback fields via base descriptors, bypassing overrides."""
    for descriptor, value in _EXCEPTION_STATE_DESCRIPTORS:
        try:
            descriptor.__set__(error, value)  # type: ignore[attr-defined]
        except BaseException:
            pass


def _clear_instance_attributes(error: BaseException) -> None:
    """Drop attributes installed by a custom exception allocator."""
    try:
        descriptor = BaseException.__dict__["__dict__"]
        state = descriptor.__get__(error, BaseException)
        if type(state) is dict:
            state.clear()
    except BaseException:
        pass
    mro = _type_mro(type(error))
    if mro is None:
        return
    for base in mro:
        if base is BaseException:
            break
        namespace = _type_namespace(base)
        if namespace is None:  # noqa: S112 - hostile metaclass metadata
            continue
        slots = namespace.get("__slots__")
        if type(slots) is str:
            slot_names: tuple[object, ...] = (slots,)
        elif type(slots) is tuple or type(slots) is list:
            slot_names = tuple(slots)
        else:
            continue
        for slot in slot_names:
            if type(slot) is not str or slot in {"__dict__", "__weakref__"}:
                continue
            slot_descriptor = namespace.get(slot)
            if slot_descriptor is None:
                continue
            try:
                cast(Any, slot_descriptor).__delete__(error)
            except BaseException:  # noqa: S112 - slot may be unset/hostile
                continue


def sanitize_backend_error(
    error: BackendError,
    *,
    message: str,
    safe_queue_operations: Collection[str] = (),
    safe_storage_operations: Collection[str] = (),
    fallback_queue_operation: str | None = None,
    fallback_storage_operation: str | None = None,
) -> BackendError:
    """Rebuild a backend error without its traceback graph or user data.

    Public operation boundaries cannot safely re-raise an error from a client
    library: its traceback can retain credentials, endpoints, queue identifiers,
    payloads, and opaque delivery tokens.  The known package exception classes
    are reconstructed with only static metadata.  Unknown subclasses retain
    their class when they can be allocated without invoking custom initializers;
    otherwise they collapse to :class:`BackendError` rather than preserving an
    untrusted object graph.
    """
    error_type = type(error)
    if error_type is QueueError or error_type is QueueOutcomeIndeterminateError:
        queue_error = cast(QueueError, error)
        state = _instance_state(queue_error)
        operation = state.get("operation") if state is not None else None
        if type(operation) is str and _is_static_member(
            operation, safe_queue_operations
        ):
            safe_operation: str | None = operation
        elif _is_static_member(fallback_queue_operation, safe_queue_operations):
            safe_operation = fallback_queue_operation
        else:
            safe_operation = None
        if error_type is QueueOutcomeIndeterminateError:
            return QueueOutcomeIndeterminateError(message, operation=safe_operation)
        return QueueError(message, operation=safe_operation)
    if error_type is StorageError or error_type is StorageOutcomeIndeterminateError:
        storage_error = cast(StorageError, error)
        state = _instance_state(storage_error)
        operation = state.get("operation") if state is not None else None
        if type(operation) is str and _is_static_member(
            operation, safe_storage_operations
        ):
            safe_operation = operation
        elif _is_static_member(fallback_storage_operation, safe_storage_operations):
            safe_operation = fallback_storage_operation
        else:
            safe_operation = None
        if error_type is StorageOutcomeIndeterminateError:
            return StorageOutcomeIndeterminateError(message, operation=safe_operation)
        return StorageError(message, operation=safe_operation)
    if error_type is StorageBackpressureError:
        state = _instance_state(error)
        operation = state.get("operation") if state is not None else None
        if type(operation) is str and _is_static_member(
            operation, safe_storage_operations
        ):
            safe_operation = operation
        elif _is_static_member(fallback_storage_operation, safe_storage_operations):
            safe_operation = fallback_storage_operation
        else:
            safe_operation = None
        return StorageBackpressureError(operation=safe_operation)
    if error_type is BackendOperationTimeout:
        state = _instance_state(error)
        raw_operation = state.get("operation") if state is not None else None
        raw_timeout = state.get("timeout") if state is not None else None
        operation_text = (
            cast(str, raw_operation)
            if type(raw_operation) is str
            else "backend-operation"
        )
        timeout_value = (
            cast(float, raw_timeout)
            if type(raw_timeout) is int or type(raw_timeout) is float
            else cast(float, None)
        )
        return BackendOperationTimeout(operation_text, timeout_value)
    if (
        error_type is BackendConnectionError
        or error_type is SetOutcomeIndeterminateError
    ):
        if error_type is SetOutcomeIndeterminateError:
            return SetOutcomeIndeterminateError(message)
        return BackendConnectionError(message)
    if error_type is SerializationError:
        return SerializationError(message)
    if error_type is ConfigurationError:
        return ConfigurationError(message)
    if error_type is BackendError:
        return BackendError(message)

    # A plugin may define a thin ``BackendError`` subclass.  Preserve that
    # public type without calling arbitrary ``__init__`` code or copying its
    # attributes.  ``BaseException.__init__`` gives it a single static arg; an
    # exotic allocator that cannot support this safely falls back to the base.
    try:
        mro = _type_mro(error_type)
        if mro is None:
            return BackendError(message)
        new_method: object = None
        for base in mro:
            namespace = _type_namespace(base)
            if namespace is not None and "__new__" in namespace:
                new_method = namespace.get("__new__")
                break
        if new_method is None or not callable(new_method):
            return BackendError(message)
        replacement = new_method(error_type)  # type: ignore[operator]
        if type(replacement) is not error_type:
            return BackendError(message)
        BaseException.__init__(replacement, message)
        _clear_instance_attributes(replacement)
        _scrub_exception_state(replacement)
    except BaseException:
        # A plugin exception type can run arbitrary code from ``__new__``.
        # Allocation failure must collapse to the static base error rather than
        # publish that control-flow object or its traceback graph.
        return BackendError(message)
    mro = _type_mro(error_type)
    if mro is not None and any(base is BackendError for base in mro):
        return replacement
    return BackendError(message)


def queue_operation_error_boundary(
    operation: str,
    message: str,
    *,
    safe_messages: Collection[str] = (),
    validator: Callable[..., None] | None = None,
    handled_exception_types: tuple[type[Exception], ...] | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Make one public queue operation publish a redacted ``QueueError``.

    ``validator`` deliberately runs before the protected call so established
    ``ValueError`` input contracts remain visible to callers.  Once I/O begins,
    every regular exception is reconstructed after all implementation frames
    have unwound.  ``handled_exception_types`` may narrow that behavior for a
    backend whose known driver failures have already been normalized to package
    exceptions; unlisted exceptions then retain their established behavior.
    The replacement has a fixed operation, no logical queue identifier, and no
    exception chain.  ``BaseException`` control flow preserves its identity
    after its protected traceback and chain are scrubbed.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            if validator is not None:
                try:
                    validator(*args, **kwargs)
                except BaseException:
                    del args
                    del kwargs
                    raise
            caught_error: Exception | None = None
            try:
                return function(*args, **kwargs)
            except Exception as error:  # noqa: BLE001 - terminal public boundary
                if handled_exception_types is not None and not _matches_exception_types(
                    type(error), handled_exception_types, subclasses=False
                ):
                    del args
                    del kwargs
                    raise
                caught_error = error
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise

            replacement_message = message
            raw_args: object = None
            caught_type = type(caught_error)
            if (
                caught_type is QueueError
                or caught_type is QueueOutcomeIndeterminateError
            ):
                raw_args = caught_error.args
                if (
                    type(raw_args) is tuple
                    and len(raw_args) == 1
                    and type(raw_args[0]) is str
                    and _is_static_member(raw_args[0], safe_messages)
                ):
                    replacement_message = raw_args[0]
            if caught_type is QueueOutcomeIndeterminateError:
                sanitized_error: QueueError = QueueOutcomeIndeterminateError(
                    replacement_message, operation=operation
                )
            else:
                sanitized_error = QueueError(replacement_message, operation=operation)
            del args
            del kwargs
            del caught_error
            del raw_args
            del replacement_message
            del caught_type
            raise sanitized_error

        return wrapped

    return decorate


def set_operation_error_boundary(
    message: str,
    backend_type: str,
    *,
    safe_messages: Collection[str] = (),
    validator: Callable[..., None] | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Rebuild a known direct set connection failure without private state.

    Direct set implementations normalize expected client failures to the exact
    :class:`BackendConnectionError` class so callers can make their documented
    graceful-degradation decision.  Its original traceback can still retain a
    logical set name, payload, client object, or mutable settings graph.  This
    boundary may preserve an exact approved static message through
    ``safe_messages``; all other messages use ``message``.  It publishes a new
    error only after implementation frames have unwound.  It deliberately leaves
    subclasses and unknown exceptions alone: a bundled operation must not
    silently redefine plugin/custom error contracts just because it is protected
    by this terminal boundary.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            if validator is not None:
                try:
                    validator(*args, **kwargs)
                except BaseException:
                    del args
                    del kwargs
                    raise
            caught_connection_error: BackendConnectionError | None = None
            try:
                return function(*args, **kwargs)
            except BackendConnectionError as error:
                caught_error_type = type(error)
                if (
                    caught_error_type is not BackendConnectionError
                    and caught_error_type is not SetOutcomeIndeterminateError
                ):
                    del args
                    del kwargs
                    raise
                caught_connection_error = error
            except Exception:
                del args
                del kwargs
                raise
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise

            assert caught_connection_error is not None
            replacement_message = message
            raw_args: object = caught_connection_error.args
            if (
                type(raw_args) is tuple
                and len(raw_args) == 1
                and type(raw_args[0]) is str
                and _is_static_member(raw_args[0], safe_messages)
            ):
                replacement_message = raw_args[0]
            if type(caught_connection_error) is SetOutcomeIndeterminateError:
                sanitized_error: BackendConnectionError = SetOutcomeIndeterminateError(
                    replacement_message, backend_type=backend_type
                )
            else:
                sanitized_error = BackendConnectionError(
                    replacement_message, backend_type=backend_type
                )
            del args
            del kwargs
            del caught_connection_error
            del replacement_message
            del raw_args
            raise sanitized_error

        return wrapped

    return decorate


def serialization_error_boundary(
    message: str,
    *,
    serializer: str,
    monitor_operation: str | None = None,
    monitor_messages: Collection[str] = (),
    logger: Logger | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Rebuild an exact public serialization failure after private frames unwind.

    Queue and pipeline serialization paths retain complete requests, item values,
    or broker bytes in their implementation frames. They can also be reached by
    monitor extension points. This boundary publishes a fresh fixed
    :class:`SerializationError` only after the protected call returns, releasing
    the original error graph and caller arguments first. When ``monitor_operation``
    is supplied, it dispatches a separate static event object after that release;
    a monitor therefore cannot obtain the original failure through ``sys.exc_info``
    or the event object. ``monitor_messages`` is an exact static allowlist so
    existing operation-specific event timing is preserved.

    Only the exact built-in ``SerializationError`` is rebuilt. Subclasses and all
    ``BaseException`` control flow preserve their identity/contracts; protected
    traceback graphs are scrubbed before propagation.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            caught_error: SerializationError | None = None
            try:
                return function(*args, **kwargs)
            except SerializationError as error:
                if type(error) is not SerializationError:
                    del args
                    del kwargs
                    raise
                caught_error = error
            except Exception:
                del args
                del kwargs
                raise
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise

            assert caught_error is not None
            raw_args: object = caught_error.args
            notify_monitor = (
                monitor_operation is not None
                and type(raw_args) is tuple
                and len(raw_args) == 1
                and type(raw_args[0]) is str
                and _is_static_member(raw_args[0], monitor_messages)
            )
            monitor = None
            if notify_monitor and args:
                try:
                    monitor = getattr(args[0], "_monitor", None)
                except BaseException:  # noqa: BLE001 - hostile backend metadata
                    monitor = None
            event_error = SerializationError(message, serializer=serializer)
            sanitized_error = SerializationError(message, serializer=serializer)
            del args
            del kwargs
            del caught_error
            del raw_args

            monitor_failed = False
            if monitor is not None and monitor_operation is not None:
                try:
                    monitor.on_error(monitor_operation, event_error)
                except BaseException:  # noqa: BLE001 - telemetry cannot mask serialization
                    monitor_failed = True
            if monitor_failed and logger is not None:
                try:
                    logger.debug("Serialization monitor callback raised; ignored.")
                except BaseException:
                    pass
            del monitor
            del event_error
            raise sanitized_error

        return wrapped

    return decorate


def storage_operation_error_boundary(
    operation: str,
    message: str,
    backend_type: str,
    *,
    safe_messages: Collection[str] = (),
    safe_message_predicate: Callable[[str], bool] | None = None,
    safe_connection_messages: Collection[str] = (),
    validator: Callable[..., None] | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Publish a terminal direct-storage error without key or backend graphs.

    The wrapped backend may expose either the exact ``StorageError`` operational
    contract or the exact ``BackendConnectionError`` not-connected contract.
    Both are reconstructed from static caller-selected metadata.  Storage
    failures retain their fixed operation but never the logical key; connection
    failures retain a trusted bundled backend type.  A caller may preserve a
    known fixed storage or connection message through ``safe_messages``, a
    fail-closed ``safe_message_predicate``, and ``safe_connection_messages``;
    all other messages use ``message``.  Input validation runs outside the
    protected call.  Custom exception subclasses and unknown implementation
    failures are intentionally not converted.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            if validator is not None:
                try:
                    validator(*args, **kwargs)
                except BaseException:
                    del args
                    del kwargs
                    raise
            caught_storage_error: StorageError | None = None
            caught_connection_error: BackendConnectionError | None = None
            try:
                return function(*args, **kwargs)
            except StorageError as error:
                caught_error_type = type(error)
                if (
                    caught_error_type is not StorageError
                    and caught_error_type is not StorageOutcomeIndeterminateError
                ):
                    del args
                    del kwargs
                    raise
                caught_storage_error = error
            except BackendConnectionError as error:
                if type(error) is not BackendConnectionError:
                    del args
                    del kwargs
                    raise
                caught_connection_error = error
            except Exception:
                del args
                del kwargs
                raise
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise

            replacement_message = message
            raw_args: object = None
            raw_message: object = None
            predicate_matches = False
            if caught_storage_error is not None:
                raw_args = caught_storage_error.args
                if type(raw_args) is tuple and len(raw_args) == 1:
                    raw_message = raw_args[0]
                    if type(raw_message) is str and safe_message_predicate is not None:
                        try:
                            predicate_matches = bool(
                                safe_message_predicate(raw_message)
                            )
                        except BaseException:  # noqa: BLE001 - safe checks must fail closed
                            predicate_matches = False
                if (
                    type(raw_args) is tuple
                    and len(raw_args) == 1
                    and type(raw_args[0]) is str
                    and (
                        _is_static_member(raw_args[0], safe_messages)
                        or predicate_matches
                    )
                ):
                    replacement_message = raw_args[0]
                if type(caught_storage_error) is StorageOutcomeIndeterminateError:
                    sanitized_error: BackendError = StorageOutcomeIndeterminateError(
                        replacement_message,
                        operation=operation,
                        key=None,
                    )
                else:
                    sanitized_error = StorageError(
                        replacement_message,
                        operation=operation,
                        key=None,
                    )
            else:
                assert caught_connection_error is not None
                raw_args = caught_connection_error.args
                if (
                    type(raw_args) is tuple
                    and len(raw_args) == 1
                    and type(raw_args[0]) is str
                    and _is_static_member(raw_args[0], safe_connection_messages)
                ):
                    replacement_message = raw_args[0]
                sanitized_error = BackendConnectionError(
                    replacement_message, backend_type=backend_type
                )
            del args
            del kwargs
            del caught_storage_error
            del caught_connection_error
            del replacement_message
            del raw_args
            del raw_message
            del predicate_matches
            raise sanitized_error

        return wrapped

    return decorate


def not_implemented_error_boundary(
    message: str,
    *,
    validator: Callable[..., None] | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Rebuild one documented static capability error outside private frames.

    Some public backend operations intentionally report an unavailable broker
    capability with a fixed :class:`NotImplementedError`.  The literal itself is
    safe, but raising it inside a backend method leaves that method's traceback
    holding the backend object and caller-controlled operation arguments.  This
    boundary keeps the documented concrete exception and exact fixed message
    while releasing those frames first.

    ``validator`` runs before the protected call so existing input-validation
    failures retain their normal public contract.  Only the exact built-in
    ``NotImplementedError`` is reconstructed: subclasses and every other
    exception are unknown backend/plugin behavior and intentionally propagate
    unchanged.  ``BaseException`` control flow is likewise never converted.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            if validator is not None:
                try:
                    validator(*args, **kwargs)
                except BaseException:
                    del args
                    del kwargs
                    raise
            caught_error: NotImplementedError | None = None
            try:
                return function(*args, **kwargs)
            except NotImplementedError as error:
                if type(error) is not NotImplementedError:
                    del args
                    del kwargs
                    raise
                caught_error = error
            except Exception:
                del args
                del kwargs
                raise
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise

            assert caught_error is not None
            sanitized_error = NotImplementedError(message)
            del args
            del kwargs
            del caught_error
            raise sanitized_error

        return wrapped

    return decorate


def sanitize_configuration_error(
    error: ConfigurationError,
    allowed_setting_names: Collection[str],
    *,
    message: str,
    fallback_setting_name: str = "configuration",
) -> ConfigurationError:
    """Rebuild an error with static text and a verified setting name.

    Validation helpers frequently receive values and field labels from callers.
    The original exception can retain both through its traceback or attributes,
    so public boundaries must never re-raise it.  Exact built-in strings are
    the only names safe to retain; every other value collapses to ``fallback``.
    """
    candidate: object = None
    if type(error) is ConfigurationError:
        state = _instance_state(error)
        if state is not None:
            candidate = state.get("setting_name")
    setting_name = (
        cast(str, candidate)
        if type(candidate) is str
        and _is_static_member(candidate, allowed_setting_names)
        else fallback_setting_name
    )
    return ConfigurationError(message, setting_name=setting_name)


def configuration_error_boundary(
    message: str,
    allowed_setting_names: Collection[str],
    *,
    fallback_setting_name: str = "configuration",
    preserve_static_message: bool = False,
    safe_messages: Collection[str] = (),
    safe_message_predicate: Callable[[str], bool] | None = None,
    sanitize_exception_types: tuple[type[Exception], ...] = (),
    pass_through_exception_types: tuple[type[Exception], ...] = (),
    catch_unexpected: bool = True,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Make a direct validation helper publish only a static config error.

    The replacement is intentionally raised after the ``except`` suite.  That
    removes the original traceback and leaves both ``__cause__`` and
    ``__context__`` unset.  Explicit deletion also avoids retaining raw
    arguments in the wrapper frame when diagnostic tooling captures locals.

    ``pass_through_exception_types`` is deliberately narrow: callers may use
    it only under an outer boundary that rebuilds the escaped exception after
    this wrapper returns.  It lets that outer boundary preserve an operational
    exception family without exposing the inner validation frames.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            caught_error: ConfigurationError | None = None
            pass_through_error: Exception | None = None
            unexpected_failure = False
            original_message: object = None
            message_is_safe = False
            predicate_matches = False
            safe_message = message
            try:
                return function(*args, **kwargs)
            except ConfigurationError as error:
                # A subclass can override attribute access and turn the redaction
                # handler itself into a disclosure path. Only the exact base class is
                # safe to inspect; subclasses collapse to the static fallback.
                if type(error) is ConfigurationError:
                    caught_error = error
                else:
                    unexpected_failure = True
            except Exception as error:  # noqa: BLE001 - validation input methods are untrusted
                error_type = type(error)
                if _matches_exception_types(
                    error_type,
                    pass_through_exception_types,
                    subclasses=True,
                ):
                    pass_through_error = error
                elif _matches_exception_types(
                    error_type,
                    sanitize_exception_types,
                    subclasses=True,
                ):
                    unexpected_failure = True
                elif not catch_unexpected:
                    del args
                    del kwargs
                    raise
                else:
                    unexpected_failure = True
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise
            if pass_through_error is not None:
                escaped_error = pass_through_error
                del args
                del kwargs
                del caught_error
                del pass_through_error
                del original_message
                del message_is_safe
                del predicate_matches
                del safe_message
                raise escaped_error
            if caught_error is not None:
                original_message = caught_error.args[0] if caught_error.args else None
                if type(original_message) is str and safe_message_predicate is not None:
                    try:
                        predicate_matches = bool(
                            safe_message_predicate(original_message)
                        )
                    except BaseException:  # noqa: BLE001 - safe-message check must fail closed
                        predicate_matches = False
                message_is_safe = type(original_message) is str and (
                    _is_static_member(original_message, safe_messages)
                    or predicate_matches
                )
                if preserve_static_message and message_is_safe:
                    assert type(original_message) is str
                    safe_message = original_message
                sanitized_error = sanitize_configuration_error(
                    caught_error,
                    allowed_setting_names,
                    message=safe_message,
                    fallback_setting_name=fallback_setting_name,
                )
            else:
                assert unexpected_failure
                sanitized_error = ConfigurationError(
                    message,
                    setting_name=fallback_setting_name,
                )
            del args
            del kwargs
            del caught_error
            del pass_through_error
            del original_message
            del message_is_safe
            del predicate_matches
            del safe_message
            raise sanitized_error

        return wrapped

    return decorate


def control_exception_traceback_boundary(
    function: Callable[_P, _T],
) -> Callable[_P, _T]:
    """Preserve process-control identity without its protected traceback graph.

    Cleanup paths may catch ``KeyboardInterrupt``, ``SystemExit``, or another
    direct ``BaseException`` subclass long enough to finish peer cleanup.  Once
    those implementation frames have unwound, clear the original exception
    chain and traceback, release the wrapper arguments, and re-raise the exact
    same object.  Ordinary exceptions retain their established behavior.
    """

    @wraps(function)
    def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        caught_error: BaseException | None = None
        try:
            return function(*args, **kwargs)
        except Exception:
            del args
            del kwargs
            raise
        except BaseException as error:
            caught_error = error

        assert caught_error is not None
        _scrub_exception_state(caught_error)
        sanitized_error = caught_error
        del args
        del kwargs
        del caught_error
        raise sanitized_error

    return wrapped


def import_error_traceback_boundary(
    function: Callable[_P, _T],
) -> Callable[_P, _T]:
    """Keep an import failure's public identity without retaining config frames.

    Optional dependencies distinguish a genuinely missing package from an
    internal ABI/import failure. The latter remains the original ``ImportError``
    for compatibility, but its accumulated traceback can retain backend
    configuration. Strip that graph only after the wrapped function has exited,
    then re-raise from a wrapper whose arguments have been released.
    """

    @wraps(function)
    def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
        caught_error: ImportError | None = None
        try:
            return function(*args, **kwargs)
        except ImportError as error:
            caught_error = error
        except Exception:
            del args
            del kwargs
            raise
        except BaseException as error:
            _scrub_exception_state(error)
            del args
            del kwargs
            del error
            raise
        assert caught_error is not None
        _scrub_exception_state(caught_error)
        sanitized_error = caught_error
        del args
        del kwargs
        del caught_error
        raise sanitized_error

    return wrapped


def backend_connection_error_boundary(
    message: str,
    backend_type: str,
    *,
    safe_messages: Collection[str] = (),
    safe_message_predicate: Callable[[str], bool] | None = None,
) -> Callable[[Callable[_P, _T]], Callable[_P, _T]]:
    """Rebuild public startup failures without retaining connection inputs.

    A backend's direct ``connect`` method commonly retains mutable endpoint and
    credential snapshots in its stack while a driver failure propagates.  The
    public error must keep the operational exception family, but not that
    traceback graph. A caller may preserve an exact static message through a
    literal allowlist or a fail-closed structural predicate; every other
    message falls back to ``message``. Non-connection exceptions keep their
    established semantics after this wrapper drops its own argument references.
    """

    def decorate(function: Callable[_P, _T]) -> Callable[_P, _T]:
        @wraps(function)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _T:
            caught_error: BackendConnectionError | None = None
            try:
                return function(*args, **kwargs)
            except BackendConnectionError as error:
                caught_error = error
            except Exception:
                del args
                del kwargs
                raise
            except BaseException as error:
                _scrub_exception_state(error)
                del args
                del kwargs
                del error
                raise
            connection_message = message
            raw_args: object = None
            raw_message: object = None
            predicate_matches = False
            if type(caught_error) is BackendConnectionError:
                raw_args = caught_error.args
                if type(raw_args) is tuple and len(raw_args) == 1:
                    raw_message = raw_args[0]
                if type(raw_message) is str and safe_message_predicate is not None:
                    try:
                        predicate_matches = bool(safe_message_predicate(raw_message))
                    except BaseException:  # noqa: BLE001 - diagnostic predicates fail closed
                        predicate_matches = False
                if type(raw_message) is str and (
                    _is_static_member(raw_message, safe_messages) or predicate_matches
                ):
                    connection_message = raw_message
            sanitized_error = BackendConnectionError(
                connection_message, backend_type=backend_type
            )
            del args
            del kwargs
            del caught_error
            del raw_args
            del raw_message
            del predicate_matches
            del connection_message
            raise sanitized_error

        return wrapped

    return decorate
