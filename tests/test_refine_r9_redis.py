"""Round-9 Redis backend hardening contracts.

Focused on untrusted driver replies, partial Lua-command compensation, hostile
Sentinel teardown, bounded cleanup retries, and blocking-pop timeout slicing.
"""

from __future__ import annotations

import traceback
from typing import Any

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from redis.exceptions import RedisError

from scrapy_extension.backends.redis import _POP_LUA, _PUSH_LUA, RedisBackend
from scrapy_extension.exceptions import (
    BackendConnectionError,
    QueueError,
    StorageError,
)
from scrapy_extension.settings import RedisMode, RedisSettings

_MARKER = "round9-redis-private-marker"
_HOSTILE = "round9-hostile-reply-sentinel"


def _resolve_reply(value: object) -> tuple[object, _HostileReply | None]:
    if value == _HOSTILE and type(value) is str:
        hostile = _HostileReply()
        return hostile, hostile
    return value, None


def _set_reply(client: Any, method_name: str, reply: object) -> None:
    """Configure a Mock driver method without asking unittest.mock to inspect it."""
    getattr(client, method_name).side_effect = lambda *_args, **_kwargs: reply


@pytest.fixture(autouse=True)
def _authorize_legacy_remote_redis_fixtures(monkeypatch) -> None:
    monkeypatch.setenv("SCRAPY_REDIS_ALLOW_REMOTE_PLAINTEXT", "true")


class _HostileReply:
    """Result object whose common protocols must never be invoked."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def _explode(self, name: str) -> Any:
        self.calls.append(name)
        raise AssertionError(f"hostile reply protocol invoked: {name}")

    @property
    def __class__(self) -> type[object]:  # type: ignore[override]
        return self._explode("__class__")

    def __eq__(self, other: object) -> bool:
        del other
        return self._explode("__eq__")

    def __ne__(self, other: object) -> bool:
        del other
        return self._explode("__ne__")

    def __bool__(self) -> bool:
        return self._explode("__bool__")

    def __len__(self) -> int:
        return self._explode("__len__")

    def __iter__(self) -> Any:
        return self._explode("__iter__")

    def __getitem__(self, key: object) -> Any:
        del key
        return self._explode("__getitem__")

    def __repr__(self) -> str:
        return self._explode("__repr__")

    def __str__(self) -> str:
        return self._explode("__str__")


def _connected_backend(mocker: Any) -> tuple[RedisBackend, Any]:
    client = mocker.MagicMock(name="redis-client")
    client.ping.return_value = True
    mocker.patch("scrapy_extension.backends.redis.Redis", return_value=client)
    backend = RedisBackend(RedisSettings())
    backend.connect()
    return backend, client


def _assert_redacted_error(
    error: BaseException,
    *,
    message: str,
    marker: str = _MARKER,
) -> None:
    assert type(error) in {
        QueueError,
        StorageError,
        BackendConnectionError,
    }
    assert str(error) == message
    assert error.__cause__ is None
    assert error.__context__ is None
    assert marker not in repr(error.__dict__)
    rendered = "".join(traceback.format_exception(error))
    assert marker not in rendered


# ---------------------------------------------------------------------------
# Set operations: exact reply validation and encoding failures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("method_name", "driver_method", "expected_message"),
    [
        ("add", "sadd", "Redis set add failed."),
        ("remove", "srem", "Redis set remove failed."),
        ("contains", "sismember", "Redis set membership check failed."),
    ],
)
@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param(2, id="two"),
        pytest.param(-1, id="negative"),
        pytest.param(1.0, id="float"),
        pytest.param("1", id="text"),
        pytest.param(None, id="none"),
        pytest.param([], id="list"),
    ],
)
def test_redis_set_operations_reject_malformed_replies(
    mocker: Any,
    method_name: str,
    driver_method: str,
    expected_message: str,
    malformed: object,
) -> None:
    backend, client = _connected_backend(mocker)
    getattr(client, driver_method).return_value = malformed

    with pytest.raises(BackendConnectionError) as exc_info:
        getattr(backend, method_name)("seen", b"item")

    error = exc_info.value
    _assert_redacted_error(error, message=expected_message)
    assert error.backend_type == "redis"


@pytest.mark.parametrize(
    ("method_name", "driver_method", "malformed"),
    [
        ("add", "sadd", True),
        ("add", "sadd", False),
        ("remove", "srem", True),
        ("remove", "srem", False),
        ("contains", "sismember", _HOSTILE),
        ("add", "sadd", _HOSTILE),
        ("remove", "srem", _HOSTILE),
    ],
)
def test_redis_set_operations_reject_boolean_and_hostile_replies_without_protocols(
    mocker: Any,
    method_name: str,
    driver_method: str,
    malformed: object,
) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(malformed)
    _set_reply(client, driver_method, reply)

    with pytest.raises(BackendConnectionError):
        getattr(backend, method_name)("seen", b"item")

    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    ("method_name", "driver_method"),
    [
        ("add", "sadd"),
        ("remove", "srem"),
        ("contains", "sismember"),
    ],
)
@pytest.mark.parametrize(
    "item",
    [
        pytest.param("text", id="text"),
        pytest.param(bytearray(b"payload"), id="bytearray"),
        pytest.param(memoryview(b"payload"), id="memoryview"),
        pytest.param(1, id="integer"),
        pytest.param(None, id="none"),
    ],
)
def test_redis_set_operations_reject_nonbinary_items_before_io(
    mocker: Any,
    method_name: str,
    driver_method: str,
    item: object,
) -> None:
    backend, client = _connected_backend(mocker)

    with pytest.raises(TypeError, match=r"^item must be bytes$"):
        getattr(backend, method_name)("seen", item)  # type: ignore[arg-type]

    getattr(client, driver_method).assert_not_called()


@pytest.mark.parametrize(
    "item", ["text", bytearray(b"payload"), memoryview(b"payload"), 1, None]
)
def test_redis_push_rejects_nonbinary_items_before_io(
    mocker: Any, item: object
) -> None:
    backend, client = _connected_backend(mocker)

    with pytest.raises(TypeError, match=r"^item must be bytes$"):
        backend.push("jobs", item)  # type: ignore[arg-type]

    client.register_script.assert_not_called()


def test_redis_set_operations_accept_only_exact_valid_replies(mocker: Any) -> None:
    backend, client = _connected_backend(mocker)
    client.sadd.side_effect = [1, 0]
    client.srem.side_effect = [1, 0]
    client.sismember.side_effect = [True, False, 1, 0]

    assert backend.add("seen", b"item") is True
    assert backend.add("seen", b"item") is False
    assert backend.remove("seen", b"item") is True
    assert backend.remove("seen", b"item") is False
    assert backend.contains("seen", b"item") is True
    assert backend.contains("seen", b"item") is False
    assert backend.contains("seen", b"item") is True
    assert backend.contains("seen", b"item") is False


# ---------------------------------------------------------------------------
# Storage operations: exact reply validation and malformed decoded payloads
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "falsey_reply",
    [
        pytest.param(False, id="false"),
        pytest.param(None, id="none"),
        pytest.param(0, id="zero-int"),
        pytest.param(0.0, id="zero-float"),
        pytest.param("", id="empty-str"),
        pytest.param(b"", id="empty-bytes"),
        pytest.param(bytearray(), id="empty-bytearray"),
        pytest.param(memoryview(b""), id="empty-memoryview"),
        pytest.param([], id="empty-list"),
        pytest.param({}, id="empty-dict"),
        pytest.param(set(), id="empty-set"),
    ],
)
def test_redis_store_rejects_falsey_builtin_replies(
    mocker: Any, falsey_reply: object
) -> None:
    backend, client = _connected_backend(mocker)
    client.set.return_value = falsey_reply

    with pytest.raises(StorageError) as exc_info:
        backend.store("key", b"value")

    error = exc_info.value
    _assert_redacted_error(error, message="Redis rejected a storage write.")
    assert error.operation == "store"
    assert error.key is None


def test_redis_store_keeps_truthy_acknowledgements(mocker: Any) -> None:
    backend, client = _connected_backend(mocker)
    for reply in (True, "OK", b"OK", object()):
        client.set.return_value = reply
        backend.store("key", b"value")
    client.setex.return_value = True
    backend.store("key", b"value", ttl=10)


@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param("\ud800", id="lone-surrogate-str"),
        pytest.param(123, id="int"),
        pytest.param(bytearray(b"x"), id="bytearray"),
        pytest.param(True, id="bool"),
        pytest.param([], id="list"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_retrieve_rejects_malformed_values_without_protocols(
    mocker: Any, malformed: object
) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(malformed)
    _set_reply(client, "get", reply)

    with pytest.raises(StorageError) as exc_info:
        backend.retrieve("key")

    error = exc_info.value
    _assert_redacted_error(
        error, message="Redis storage read returned an invalid response type."
    )
    assert error.operation == "retrieve"
    assert error.key is None
    if hostile is not None:
        assert hostile.calls == []


def test_redis_retrieve_preserves_binary_and_surrogateescape_round_trip(
    mocker: Any,
) -> None:
    backend, client = _connected_backend(mocker)
    payload = b"\x00\xff\x80"
    client.get.return_value = payload
    assert backend.retrieve("key") == payload
    decoded = payload.decode("utf-8", errors="surrogateescape")
    client.get.return_value = decoded
    assert backend.retrieve("key") == payload
    client.get.return_value = b""
    assert backend.retrieve("key") == b""


@pytest.mark.parametrize(
    ("method_name", "driver_method", "expected_message", "expected_operation"),
    [
        ("delete", "delete", "Redis storage delete failed.", "delete"),
        (
            "exists",
            "exists",
            "Redis storage existence check failed.",
            "exists",
        ),
    ],
)
@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param(True, id="true"),
        pytest.param(False, id="false"),
        pytest.param(2, id="two"),
        pytest.param(-1, id="negative"),
        pytest.param(1.0, id="float"),
        pytest.param("1", id="text"),
        pytest.param(None, id="none"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_delete_and_exists_reject_malformed_replies(
    mocker: Any,
    method_name: str,
    driver_method: str,
    expected_message: str,
    expected_operation: str,
    malformed: object,
) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(malformed)
    _set_reply(client, driver_method, reply)

    with pytest.raises(StorageError) as exc_info:
        getattr(backend, method_name)("key")

    error = exc_info.value
    _assert_redacted_error(error, message=expected_message)
    assert error.operation == expected_operation
    assert error.key is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    ("method", "error_type", "message", "key_count"),
    [
        ("clear_queue", QueueError, "Redis queue clear failed.", 3),
        ("clear_set", BackendConnectionError, "Redis set clear failed.", 1),
        (
            "clear_storage",
            StorageError,
            "Redis storage clear failed and may be partially complete.",
            1,
        ),
    ],
)
@pytest.mark.parametrize(
    "malformed", [None, False, True, 1.0, -1, "1", _HOSTILE, "excess"]
)
def test_redis_clear_stops_on_impossible_delete_count(
    mocker: Any,
    method: str,
    error_type: type[Exception],
    message: str,
    key_count: int,
    malformed: object,
) -> None:
    backend, client = _connected_backend(mocker)
    client.scan_iter.return_value = iter(
        [f"scrapy-extension:storage:{_MARKER}:{i}" for i in range(2)]
    )
    reply, hostile = _resolve_reply(
        key_count + 1 if malformed == "excess" else malformed
    )
    _set_reply(client, "delete", reply)

    with pytest.raises(error_type) as caught:
        getattr(backend, method)(_MARKER)

    client.delete.assert_called_once()
    assert len(client.delete.call_args.args) == key_count
    _assert_redacted_error(caught.value, message=message)
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize("count", range(4))
def test_redis_clear_queue_accepts_any_subset_of_its_three_keys(
    mocker: Any, count: int
) -> None:
    backend, client = _connected_backend(mocker)
    client.delete.return_value = count
    assert backend.clear_queue("jobs") is None
    client.delete.assert_called_once()


def test_redis_delete_and_exists_preserve_integer_replies(mocker: Any) -> None:
    backend, client = _connected_backend(mocker)
    client.delete.side_effect = [1, 0]
    client.exists.side_effect = [1, 0]

    assert backend.delete("key") is True
    assert backend.delete("key") is False
    assert backend.exists("key") is True
    assert backend.exists("key") is False


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(OSError(_MARKER), id="oserror"),
        pytest.param(TypeError(_MARKER), id="typeerror"),
        pytest.param(ValueError(_MARKER), id="valueerror"),
    ],
)
def test_redis_direct_operations_wrap_low_level_client_failures(
    mocker: Any, failure: Exception
) -> None:
    backend, client = _connected_backend(mocker)
    client.sadd.side_effect = failure
    client.get.side_effect = failure
    client.set.side_effect = failure

    with pytest.raises(BackendConnectionError) as add_error:
        backend.add("seen", b"item")
    _assert_redacted_error(add_error.value, message="Redis set add failed.")

    with pytest.raises(StorageError) as read_error:
        backend.retrieve("key")
    _assert_redacted_error(read_error.value, message="Redis storage read failed.")

    with pytest.raises(StorageError) as write_error:
        backend.store("key", b"value")
    _assert_redacted_error(write_error.value, message="Redis storage write failed.")


@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param(-3, id="negative-below-sentinel"),
        pytest.param(-100, id="large-negative"),
        pytest.param(True, id="bool"),
        pytest.param(1.0, id="float"),
        pytest.param("1", id="text"),
        pytest.param(None, id="none"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_ttl_rejects_malformed_replies(mocker: Any, malformed: object) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(malformed)
    _set_reply(client, "ttl", reply)

    with pytest.raises(StorageError) as exc_info:
        backend.ttl("key")

    error = exc_info.value
    _assert_redacted_error(error, message="Redis storage TTL read failed.")
    assert error.operation == "ttl"
    assert error.key is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    ("reply", "expected"),
    [(-2, None), (-1, None), (0, 0), (17, 17)],
)
def test_redis_ttl_preserves_valid_reply_semantics(
    mocker: Any, reply: int, expected: int | None
) -> None:
    backend, client = _connected_backend(mocker)
    client.ttl.return_value = reply
    assert backend.ttl("key") == expected


# ---------------------------------------------------------------------------
# clear_storage: malformed scan pages and key encoding failures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_key",
    [
        pytest.param(123, id="int"),
        pytest.param(None, id="none"),
        pytest.param(bytearray(b"key"), id="bytearray"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_clear_storage_rejects_unowned_key_shapes(
    mocker: Any, bad_key: object
) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(bad_key)
    client.scan_iter.return_value = iter([reply])

    with pytest.raises(StorageError) as exc_info:
        backend.clear_storage()

    error = exc_info.value
    _assert_redacted_error(
        error,
        message="Redis storage clear failed and may be partially complete.",
    )
    assert error.operation == "clear_storage"
    assert error.key is None
    client.delete.assert_not_called()
    if hostile is not None:
        assert hostile.calls == []


def test_redis_clear_storage_classifies_scan_key_encoding_failure(
    mocker: Any,
) -> None:
    backend, client = _connected_backend(mocker)
    key = f"scrapy-extension:storage:{_MARKER}"
    client.scan_iter.return_value = iter([key])
    client.delete.side_effect = UnicodeEncodeError("ascii", key, 0, 1, _MARKER)

    with pytest.raises(StorageError) as exc_info:
        backend.clear_storage()

    error = exc_info.value
    _assert_redacted_error(
        error,
        message="Redis storage clear failed and may be partially complete.",
    )
    assert error.operation == "clear_storage"
    assert error.key is None
    client.delete.assert_called_once_with(key)


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(ValueError(_MARKER), id="value"),
        pytest.param(TypeError(_MARKER), id="type"),
        pytest.param(RedisError(_MARKER), id="redis"),
    ],
)
def test_redis_clear_storage_wraps_scan_iteration_failures(
    mocker: Any, failure: Exception
) -> None:
    backend, client = _connected_backend(mocker)
    client.scan_iter.side_effect = failure

    with pytest.raises(StorageError) as exc_info:
        backend.clear_storage()

    error = exc_info.value
    _assert_redacted_error(
        error,
        message="Redis storage clear failed and may be partially complete.",
    )
    assert error.operation == "clear_storage"
    assert error.key is None


# ---------------------------------------------------------------------------
# Pop response validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "malformed",
    [
        pytest.param(_HOSTILE, id="hostile"),
        pytest.param((0, None), id="tuple"),
        pytest.param(b"raw", id="bytes"),
        pytest.param(None, id="none"),
        pytest.param([0], id="too-short"),
    ],
)
def test_redis_pop_rejects_malformed_response_shapes(
    mocker: Any, malformed: object
) -> None:
    backend, client = _connected_backend(mocker)
    reply, hostile = _resolve_reply(malformed)
    client.register_script.return_value = mocker.MagicMock(
        side_effect=lambda *_args, **_kwargs: reply
    )

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")

    error = exc_info.value
    _assert_redacted_error(error, message="Malformed Redis pop response.")
    assert error.operation == "pop"
    assert error.queue_name is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(True, id="bool-true"),
        pytest.param(False, id="bool-false"),
        pytest.param(1.0, id="float"),
        pytest.param("1", id="text"),
        pytest.param(None, id="none"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_pop_rejects_non_integer_status(mocker: Any, status: object) -> None:
    backend, client = _connected_backend(mocker)
    resolved, hostile = _resolve_reply(status)
    response = [resolved, b"x"]
    client.register_script.return_value = mocker.MagicMock(
        side_effect=lambda *_args, **_kwargs: response
    )

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")

    error = exc_info.value
    _assert_redacted_error(error, message="Redis pop reported structural corruption.")
    assert error.operation == "pop"
    assert error.queue_name is None
    if hostile is not None:
        assert hostile.calls == []


@pytest.mark.parametrize(
    "detail",
    [
        pytest.param("\ud800", id="lone-surrogate"),
        pytest.param(123, id="int"),
        pytest.param(["payload"], id="list"),
        pytest.param(_HOSTILE, id="hostile"),
    ],
)
def test_redis_pop_rejects_invalid_success_payloads(
    mocker: Any, detail: object
) -> None:
    backend, client = _connected_backend(mocker)
    resolved, hostile = _resolve_reply(detail)
    response = [1, resolved]
    client.register_script.return_value = mocker.MagicMock(
        side_effect=lambda *_args, **_kwargs: response
    )

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs")

    error = exc_info.value
    _assert_redacted_error(error, message="Redis pop payload has an invalid type.")
    assert error.operation == "pop"
    assert error.queue_name is None
    if hostile is not None:
        assert hostile.calls == []


def test_redis_pop_preserves_valid_payload_statuses(mocker: Any) -> None:
    backend, client = _connected_backend(mocker)
    script = mocker.MagicMock(
        side_effect=[
            [0, None],
            [1, b"\x00\xff"],
            [1, "text"],
            [1, bytearray(b"bytes")],
            [2, None],
        ]
    )
    client.register_script.return_value = script

    assert backend.pop("jobs") is None
    assert backend.pop("jobs") == b"\x00\xff"
    assert backend.pop("jobs") == b"text"
    assert backend.pop("jobs") == b"bytes"
    assert backend.pop("jobs") is None


def test_redis_lua_scripts_compensate_partial_command_failures() -> None:
    assert "redis.pcall('HSET'" in _PUSH_LUA
    assert "redis.pcall('ZREM'" in _PUSH_LUA
    assert "redis.pcall('DECR'" in _PUSH_LUA
    assert "redis.pcall('HGET'" in _POP_LUA
    assert "redis.pcall('ZADD'" in _POP_LUA


# ---------------------------------------------------------------------------
# Blocking pop timeout slicing
# ---------------------------------------------------------------------------


def test_redis_blocking_pop_slices_waits_to_remaining_budget(mocker: Any) -> None:
    from types import SimpleNamespace

    from scrapy_extension.backends import redis as redis_module

    backend, client = _connected_backend(mocker)
    script = mocker.MagicMock(return_value=[0, None])
    client.register_script.return_value = script
    now = [10.0]
    waits: list[float] = []

    def fake_wait(delay: float) -> bool:
        waits.append(delay)
        now[0] += delay
        return False

    mocker.patch.object(redis_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    mocker.patch.object(redis_module, "_BLOCKING_POP_POLL_INTERVAL", 0.05)
    generation = backend._generation
    assert generation is not None
    mocker.patch.object(generation.retired, "wait", side_effect=fake_wait)

    assert backend.pop("jobs", timeout=0.11) is None

    assert waits == pytest.approx([0.05, 0.05, 0.01])
    assert now[0] == pytest.approx(10.11)
    assert script.call_count == 4


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize(
    ("timeout", "expected_wait"), [(1e-12, 1e-12), (0.01, 0.01), (1e308, 0.05)]
)
def test_redis_pop_preserves_unspent_time_and_final_delivery(
    mocker: Any, method: str, timeout: float, expected_wait: float
) -> None:
    backend, client = _connected_backend(mocker)
    generation = backend._generation
    assert generation is not None
    clock = mocker.patch("scrapy_extension.backends.redis.time")
    clock.monotonic.return_value = 1_000_000.0
    script = client.register_script.return_value
    script.side_effect = [[0, None], [1, b""]]

    def oversleep(_seconds: float) -> bool:
        clock.monotonic.return_value += 1.0
        return False

    wait = mocker.patch.object(generation.retired, "wait", side_effect=oversleep)
    result = getattr(backend, method)("jobs", timeout=timeout)

    wait.assert_called_once_with(expected_wait)
    assert script.call_count == 2
    assert result == (b"" if method == "pop" else (b"", None))
    assert generation.active_leases == 0


@pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
@pytest.mark.parametrize("timeout", [0.0, 0.1])
def test_redis_pop_does_not_wait_at_zero_or_the_represented_deadline(
    mocker: Any, method: str, timeout: float
) -> None:
    backend, client = _connected_backend(mocker)
    generation = backend._generation
    assert generation is not None
    clock = mocker.patch("scrapy_extension.backends.redis.time")
    clock.monotonic.side_effect = [100.0, 100.1]
    script = client.register_script.return_value
    script.return_value = [0, False]
    wait = mocker.patch.object(generation.retired, "wait", return_value=False)

    result = getattr(backend, method)("jobs", timeout=timeout)

    assert result == (None if method == "pop" else (None, None))
    assert clock.monotonic.call_count == (0 if timeout == 0 else 2)
    script.assert_called_once()
    wait.assert_not_called()


def test_redis_blocking_pop_wakes_with_redacted_queue_error_on_disconnect(
    mocker: Any,
) -> None:
    backend, client = _connected_backend(mocker)
    script = mocker.MagicMock(return_value=[0, None])
    client.register_script.return_value = script
    generation = backend._generation
    assert generation is not None
    mocker.patch.object(generation.retired, "wait", return_value=True)

    with pytest.raises(QueueError) as exc_info:
        backend.pop("jobs", timeout=5.0)

    _assert_redacted_error(
        exc_info.value,
        message="Redis disconnected while waiting to pop from a queue.",
    )
    assert exc_info.value.operation == "pop"
    assert exc_info.value.queue_name is None


# ---------------------------------------------------------------------------
# Hostile Sentinel close introspection and bounded retirement retries
# ---------------------------------------------------------------------------


class _ControlHandle:
    def __init__(self) -> None:
        self.closed = 0

    def close(self) -> None:
        self.closed += 1


class _HostileSentinelCloseProperty:
    def __init__(
        self,
        error: BaseException,
        *,
        controls: list[Any] | None = None,
    ) -> None:
        self._error = error
        self.sentinels = controls if controls is not None else []
        self.accessed = 0

    def master_for(self, *_args: object, **_kwargs: object) -> Any:
        return None

    @property
    def close(self) -> Any:
        self.accessed += 1
        raise self._error


class _HostileSentinelSentinelsProperty:
    def __init__(self, error: BaseException) -> None:
        self._error = error
        self.accessed = 0

    def master_for(self, *_args: object, **_kwargs: object) -> Any:
        return None

    @property
    def sentinels(self) -> Any:
        self.accessed += 1
        raise self._error


class _HostileControlList(list):
    def __iter__(self) -> Any:
        raise AssertionError("hostile controls iterable must not be consulted")


class _HostileControlsSentinel:
    def __init__(self, controls: list[Any]) -> None:
        self.sentinels = controls

    def master_for(self, *_args: object, **_kwargs: object) -> Any:
        return None


def test_close_handles_suppresses_hostile_sentinel_close_property(
    mocker: Any,
) -> None:
    master = mocker.MagicMock(name="master")
    control = _ControlHandle()
    sentinel = _HostileSentinelCloseProperty(RuntimeError(_MARKER), controls=[control])
    debug = mocker.patch("scrapy_extension.backends.redis.logger.debug")

    RedisBackend._close_handles(master, master, sentinel)

    assert sentinel.accessed == 1
    master.close.assert_called_once_with()
    assert control.closed == 1
    debug.assert_called_once_with("Suppressed redis cleanup error")


def test_close_handles_reraises_hostile_sentinel_close_signal_after_closing(
    mocker: Any,
) -> None:
    master = mocker.MagicMock(name="master")
    control = _ControlHandle()
    interrupt = KeyboardInterrupt("sentinel close interrupted")
    sentinel = _HostileSentinelCloseProperty(interrupt, controls=[control])
    mocker.patch("scrapy_extension.backends.redis.logger.debug")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        RedisBackend._close_handles(master, master, sentinel)

    assert exc_info.value is interrupt
    master.close.assert_called_once_with()
    assert control.closed == 1


def test_close_handles_suppresses_hostile_sentinel_controls_property(
    mocker: Any,
) -> None:
    master = mocker.MagicMock(name="master")
    sentinel = _HostileSentinelSentinelsProperty(RuntimeError(_MARKER))
    debug = mocker.patch("scrapy_extension.backends.redis.logger.debug")

    RedisBackend._close_handles(master, master, sentinel)

    assert sentinel.accessed == 1
    master.close.assert_called_once_with()
    debug.assert_called_once_with("Suppressed redis cleanup error")


def test_close_handles_does_not_iterate_hostile_controls_subclass(
    mocker: Any,
) -> None:
    master = mocker.MagicMock(name="master")
    sentinel = _HostileControlsSentinel(_HostileControlList([_ControlHandle()]))
    debug = mocker.patch("scrapy_extension.backends.redis.logger.debug")

    RedisBackend._close_handles(master, master, sentinel)  # type: ignore[arg-type]

    master.close.assert_called_once_with()
    debug.assert_not_called()


def test_disconnect_suppresses_hostile_sentinel_close_property(mocker: Any) -> None:
    master = mocker.MagicMock(name="master")
    master.ping.return_value = True
    control = _ControlHandle()
    sentinel = _HostileSentinelCloseProperty(RuntimeError(_MARKER), controls=[control])
    sentinel.master_for = lambda *_args, **_kwargs: master  # type: ignore[method-assign]
    mocker.patch("scrapy_extension.backends.redis.Sentinel", return_value=sentinel)
    backend = RedisBackend(
        RedisSettings(mode=RedisMode.SENTINEL, sentinels=["sentinel-a:26379"])
    )
    backend.connect()

    backend.disconnect()

    master.close.assert_called_once_with()
    assert control.closed == 1
    assert backend._generation is None
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None


def test_disconnect_retries_bounded_retirement_signal_interrupts(
    mocker: Any,
) -> None:
    first = mocker.MagicMock(name="first")
    first.ping.return_value = True
    second = mocker.MagicMock(name="second")
    second.ping.return_value = True
    constructor = mocker.patch(
        "scrapy_extension.backends.redis.Redis", side_effect=[first, second]
    )
    mocker.patch("scrapy_extension.backends.redis.logger.debug")
    backend = RedisBackend(RedisSettings())
    backend.connect()
    generation = backend._generation
    assert generation is not None
    retired_set = mocker.patch.object(
        generation.retired,
        "set",
        side_effect=KeyboardInterrupt("retirement signal interrupted"),
    )

    with pytest.raises(KeyboardInterrupt):
        backend.disconnect()

    assert retired_set.call_count == 3
    assert backend._generation is None
    assert backend._disconnecting is False
    assert backend._disconnect_owner is None
    first.close.assert_called_once_with()

    retired_set.side_effect = None
    backend.connect()
    assert backend.client is second
    assert constructor.call_count == 2


# ---------------------------------------------------------------------------
# Hypothesis: malformed scalar replies never escape or run hostile protocols
# ---------------------------------------------------------------------------

_MALFORMED_SCALARS = st.one_of(
    st.none(),
    st.booleans(),
    st.integers(min_value=-10, max_value=10),
    st.floats(allow_nan=True, allow_infinity=True),
    st.text(max_size=8),
    st.binary(max_size=8),
)


@settings(max_examples=50, deadline=None)
@given(reply=_MALFORMED_SCALARS)
def test_redis_set_and_storage_replies_are_never_coerced(reply: object) -> None:
    """Exact int 0/1 replies are the only valid mutation/existence booleans."""
    from unittest.mock import MagicMock, patch

    client = MagicMock(name="redis-client")
    client.ping.return_value = True
    client.sadd.return_value = reply
    client.delete.return_value = reply
    with patch("scrapy_extension.backends.redis.Redis", return_value=client):
        backend = RedisBackend(RedisSettings())
        backend.connect()

        if type(reply) is int and reply in (0, 1):
            assert backend.add("seen", b"item") is (reply == 1)
            assert backend.delete("item") is (reply == 1)
        elif reply is True:
            # `add`/`remove` reject bool replies; `contains` accepts exact bools.
            client.sismember.return_value = reply
            assert backend.contains("seen", b"item") is True
            with pytest.raises(BackendConnectionError):
                backend.add("seen", b"item")
            with pytest.raises(StorageError):
                backend.delete("item")
        else:
            with pytest.raises(BackendConnectionError) as add_error:
                backend.add("seen", b"item")
            assert str(add_error.value) == "Redis set add failed."
            with pytest.raises(StorageError) as delete_error:
                backend.delete("item")
            assert str(delete_error.value) == "Redis storage delete failed."
