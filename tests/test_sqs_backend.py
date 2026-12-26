"""Tests for SqsBackend with mocked private Session/client seams."""

from __future__ import annotations

import logging
import math
import sys
import threading
import traceback
import warnings
from contextlib import contextmanager
from unittest.mock import MagicMock

import boto3
import pytest

import scrapy_extension.backends.sqs as sqs_mod
from scrapy_extension.backends.base import (
    BackendType,
    QueueBackend,
    SetBackend,
)
from scrapy_extension.backends.sqs import SqsBackend, _SqsAckToken
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.settings import (
    SqsMode,
    SqsQueueNameGeneration,
    SqsSettings,
)


def _make_backend(**overrides) -> SqsBackend:
    return SqsBackend(SqsSettings(**overrides))


def _physical_name(
    prefix: str,
    logical_name: str,
    generation: SqsQueueNameGeneration = SqsQueueNameGeneration.V2,
) -> str:
    return sqs_mod._physical_queue_name(prefix, logical_name, generation)


def _configure_v2_owner_tags(client: MagicMock) -> None:
    """Make a mock return the owner matching its immediately preceding lookup."""

    def list_queue_tags(*, QueueUrl):  # noqa: N803 - boto3 keyword
        del QueueUrl
        physical_name = client.get_queue_url.call_args.kwargs["QueueName"]
        digest = physical_name.removeprefix(sqs_mod._V2_QUEUE_NAME_PREFIX)
        return {
            "Tags": {
                sqs_mod._V2_QUEUE_OWNER_TAG_KEY: (
                    f"{sqs_mod._V2_QUEUE_OWNER_PREFIX}{digest}"
                )
            }
        }

    client.list_queue_tags.side_effect = list_queue_tags


def _patch_client(mocker, *, return_value=None, side_effect=None):
    """Patch one private Session and return its Session/client factories."""
    if isinstance(return_value, MagicMock):
        _configure_v2_owner_tags(return_value)
    if isinstance(side_effect, (list, tuple)):
        for candidate in side_effect:
            if isinstance(candidate, MagicMock):
                _configure_v2_owner_tags(candidate)
    session = mocker.MagicMock(name="private-sqs-session")
    if side_effect is not None:
        session.client.side_effect = side_effect
    else:
        session.client.return_value = return_value
    session_factory = mocker.patch.object(
        boto3.session, "Session", return_value=session
    )
    mocker.patch.object(
        boto3,
        "client",
        side_effect=AssertionError("shared default Session must not be used"),
    )
    return session_factory, session.client


def _connected(mocker, **client_children):
    b = _make_backend()
    client = mocker.MagicMock()
    client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
    for attr, val in client_children.items():
        getattr(client, attr).return_value = val
    _patch_client(mocker, return_value=client)
    b.connect()
    return b, client


class _ExceptionContextProbe(logging.Handler):
    """Capture exception state available to synchronous backend handlers."""

    def __init__(self) -> None:
        super().__init__(logging.DEBUG)
        self.records: list[logging.LogRecord] = []
        self.contexts: list[tuple[object | None, object | None, object | None]] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)
        self.contexts.append(sys.exc_info())


class TestSqsBackendType:
    def test_backend_type_is_sqs(self) -> None:
        assert _make_backend().backend_type is BackendType.SQS

    def test_queue_only_no_set_storage(self) -> None:
        b = _make_backend()
        assert isinstance(b, QueueBackend)
        assert not isinstance(b, SetBackend)

    def test_settings_defaults(self) -> None:
        s = SqsSettings()
        assert s.mode is SqsMode.STANDALONE
        assert s.region_name == "us-east-1"
        assert s.queue_name_prefix == "scrapy-"
        assert s.queue_name_generation is SqsQueueNameGeneration.V2
        assert s.visibility_timeout == 300

    @pytest.mark.parametrize("timeout", [0, 43_201])
    def test_visibility_timeout_respects_sqs_api_bounds(self, timeout: int) -> None:
        with pytest.raises(ValueError, match="visibility_timeout"):
            SqsSettings(visibility_timeout=timeout)

    @pytest.mark.parametrize("timeout", [1, 43_200])
    def test_visibility_timeout_accepts_supported_boundaries(
        self, timeout: int
    ) -> None:
        assert SqsSettings(visibility_timeout=timeout).visibility_timeout == timeout


class TestSqsConnect:
    def test_each_generation_uses_a_private_boto3_session(self, mocker) -> None:
        b = _make_backend()
        private_session = mocker.MagicMock(name="private-session")
        client = mocker.MagicMock(name="private-client")
        private_session.client.return_value = client
        session_factory = mocker.patch.object(
            boto3.session, "Session", return_value=private_session
        )
        default_client = mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )

        b.connect()

        session_factory.assert_called_once_with()
        private_session.client.assert_called_once()
        args, kwargs = private_session.client.call_args
        assert args == ("sqs",)
        assert kwargs["region_name"] == "us-east-1"
        assert kwargs["endpoint_url"] == "http://localhost:4566"
        assert kwargs["config"].ignore_configured_endpoint_urls is True
        default_client.assert_not_called()
        assert b._generation is not None
        assert b._generation.session is private_session
        assert b._generation.client is client

    def test_independent_backends_construct_private_sessions_concurrently(
        self, mocker
    ) -> None:
        backends = [
            _make_backend(region_name="us-east-1"),
            _make_backend(region_name="eu-west-1"),
        ]
        client_barrier = threading.Barrier(2)
        shared_alias_barrier = threading.Barrier(2)
        created: list[tuple[MagicMock, MagicMock]] = []
        created_lock = threading.Lock()

        def make_session() -> MagicMock:
            session = mocker.MagicMock(name="private-session")
            client = mocker.MagicMock(name="private-client")

            def make_client(_service: str, **_kwargs) -> MagicMock:
                client_barrier.wait(timeout=5.0)
                return client

            session.client.side_effect = make_client
            with created_lock:
                created.append((session, client))
            return session

        session_factory = mocker.patch.object(
            boto3.session, "Session", side_effect=make_session
        )

        def make_default_client(_service: str, **_kwargs) -> MagicMock:
            shared_alias_barrier.wait(timeout=5.0)
            return mocker.MagicMock(name="shared-default-session-client")

        default_client = mocker.patch.object(
            boto3, "client", side_effect=make_default_client
        )
        errors: list[BaseException] = []

        def connect(backend: SqsBackend) -> None:
            try:
                backend.connect()
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        threads = [
            threading.Thread(target=connect, args=(backend,)) for backend in backends
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5.0)

        assert all(not thread.is_alive() for thread in threads)
        assert errors == []
        assert session_factory.call_count == 2
        assert len(created) == 2
        assert created[0][0] is not created[1][0]
        assert created[0][1] is not created[1][1]
        assert {
            session.client.call_args.kwargs["region_name"]
            for session, _client in created
        } == {"us-east-1", "eu-west-1"}
        assert {
            id(backend._generation.session)
            for backend in backends
            if backend._generation is not None
        } == {id(session) for session, _client in created}
        client_by_session = {id(session): client for session, client in created}
        for backend in backends:
            assert backend._generation is not None
            assert (
                backend._generation.client
                is client_by_session[id(backend._generation.session)]
            )
        default_client.assert_not_called()

    def test_private_session_client_failure_remains_unpublished(self, mocker) -> None:
        b = _make_backend()
        marker = "sqs-driver-secret"
        failure = RuntimeError(f"private client construction included {marker}")
        failed_session = mocker.MagicMock(name="failed-session")
        failed_session.client.side_effect = failure
        recovered_session = mocker.MagicMock(name="recovered-session")
        recovered_client = mocker.MagicMock(name="recovered-client")
        recovered_session.client.return_value = recovered_client
        session_factory = mocker.patch.object(
            boto3.session,
            "Session",
            side_effect=[failed_session, recovered_session],
        )
        default_client = mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )

        with pytest.raises(BackendConnectionError) as exc_info:
            b.connect()

        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        assert marker not in str(exc_info.value)
        assert marker not in repr(exc_info.value.__dict__)
        assert marker not in "".join(traceback.format_exception(exc_info.value))
        session_factory.assert_called_once_with()
        failed_session.client.assert_called_once()
        default_client.assert_not_called()
        assert b._generation is None
        assert b.is_connected() is False

        b.connect()

        assert session_factory.call_count == 2
        assert b._generation is not None
        assert b._generation.session is recovered_session
        assert b._generation.client is recovered_client
        default_client.assert_not_called()

    def test_candidate_generation_interrupt_closes_private_client(self, mocker) -> None:
        """A control-flow failure before publication cannot leak the candidate."""
        b = _make_backend()
        client = mocker.MagicMock(name="candidate-client")
        _patch_client(mocker, return_value=client)
        interrupt = KeyboardInterrupt()
        mocker.patch(
            "scrapy_extension.backends.sqs._SqsClientGeneration",
            side_effect=interrupt,
        )

        with pytest.raises(KeyboardInterrupt) as raised:
            b.connect()

        assert raised.value is interrupt
        client.close.assert_called_once_with()
        assert b._generation is None
        assert b._client is None

    def test_candidate_cleanup_does_not_mask_generation_interrupt(self, mocker) -> None:
        """Candidate close is best-effort when the pre-publication arm fails."""
        b = _make_backend()
        client = mocker.MagicMock(name="candidate-client")
        client.close.side_effect = SystemExit("cleanup")
        _patch_client(mocker, return_value=client)
        interrupt = KeyboardInterrupt()
        mocker.patch(
            "scrapy_extension.backends.sqs._SqsClientGeneration",
            side_effect=interrupt,
        )

        with pytest.raises(KeyboardInterrupt) as raised:
            b.connect()

        assert raised.value is interrupt
        client.close.assert_called_once_with()
        assert b._generation is None

    def test_postpublish_interrupt_keeps_live_candidate_open(self, mocker) -> None:
        """A published identity is never treated as a failed private candidate."""
        b = _make_backend()
        client = mocker.MagicMock(name="live-client")
        _patch_client(mocker, return_value=client)
        interrupt = KeyboardInterrupt()
        mocker.patch.object(
            b._generation_condition, "notify_all", side_effect=interrupt
        )

        with pytest.raises(KeyboardInterrupt) as raised:
            b.connect()

        assert raised.value is interrupt
        assert b._generation is not None
        assert b._generation.client is client
        client.close.assert_not_called()

    @pytest.mark.parametrize(
        "diagnostic_error",
        [
            RuntimeError("logger extension failed"),
            KeyboardInterrupt("logger interrupted"),
            SystemExit("logger exited"),
        ],
        ids=["runtime-error", "keyboard-interrupt", "system-exit"],
    )
    def test_postpublish_logger_failure_keeps_live_generation(
        self, mocker, diagnostic_error: BaseException
    ) -> None:
        """Success diagnostics cannot turn a published generation into a failure."""
        b = _make_backend()
        client = mocker.MagicMock(name="live-client")
        _patch_client(mocker, return_value=client)
        mocker.patch(
            "scrapy_extension.backends.sqs.logger.debug",
            side_effect=diagnostic_error,
        )

        b.connect()

        assert b._generation is not None
        assert b._generation.client is client
        assert b._client is client
        assert b.is_connected() is True
        client.close.assert_not_called()

    def test_legacy_warning_failure_does_not_retire_published_generation(
        self, mocker
    ) -> None:
        b = _make_backend(queue_name_generation=SqsQueueNameGeneration.LEGACY_V1)
        client = mocker.MagicMock(name="legacy-client")
        _patch_client(mocker, return_value=client)
        mocker.patch(
            "scrapy_extension.backends.sqs.warnings.warn",
            side_effect=KeyboardInterrupt("warning interrupted"),
        )

        b.connect()

        assert b.is_connected() is True
        assert b._generation is not None
        assert b._generation.client is client
        client.close.assert_not_called()

    def test_same_thread_disconnect_during_client_construction_fences_candidate(
        self, mocker
    ) -> None:
        backend = _make_backend()
        candidate = mocker.MagicMock(name="candidate-client")
        session = mocker.MagicMock(name="private-session")

        def construct(_service: str, **_kwargs: object):
            backend.disconnect()
            return candidate

        session.client.side_effect = construct
        mocker.patch.object(boto3.session, "Session", return_value=session)

        backend.connect()

        assert backend.is_connected() is False
        candidate.close.assert_called_once_with()

    def test_private_session_construction_failure_is_retryable(self, mocker) -> None:
        b = _make_backend()
        failure = RuntimeError("private Session construction failed")
        recovered_session = mocker.MagicMock(name="recovered-session")
        recovered_client = mocker.MagicMock(name="recovered-client")
        recovered_session.client.return_value = recovered_client
        session_factory = mocker.patch.object(
            boto3.session,
            "Session",
            side_effect=[failure, recovered_session],
        )
        default_client = mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )

        with pytest.raises(BackendConnectionError) as exc_info:
            b.connect()

        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None
        assert b._generation is None

        b.connect()

        assert session_factory.call_count == 2
        assert b._generation is not None
        assert b._generation.session is recovered_session
        assert b._generation.client is recovered_client
        default_client.assert_not_called()

    def test_connect_creates_client(self, mocker) -> None:
        b = _make_backend()
        client = mocker.MagicMock()
        _session_factory, client_factory = _patch_client(mocker, return_value=client)
        b.connect()
        client_factory.assert_called_once()
        args, kwargs = client_factory.call_args
        assert args == ("sqs",)
        assert kwargs["region_name"] == "us-east-1"
        assert b.is_connected() is True

    @pytest.mark.parametrize("region_name", ["us-gov-west-1", "eusc-de-east-1"])
    def test_connect_accepts_valid_partition_region_mutation(
        self, mocker, region_name: str
    ) -> None:
        b = _make_backend()
        b.config.region_name = region_name
        _session_factory, client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        b.connect()

        assert client_factory.call_args.kwargs["region_name"] == region_name
        assert b._generation is not None
        assert b._generation.snapshot.region_name == region_name

    def test_live_generation_freezes_region_until_reconnect(self, mocker) -> None:
        b = _make_backend(region_name="us-gov-west-1")
        client_a = mocker.MagicMock(name="client-a")
        client_b = mocker.MagicMock(name="client-b")
        session_a = mocker.MagicMock(name="session-a")
        session_a.client.return_value = client_a
        session_b = mocker.MagicMock(name="session-b")
        session_b.client.return_value = client_b
        session_factory = mocker.patch.object(
            boto3.session, "Session", side_effect=[session_a, session_b]
        )
        default_client = mocker.patch.object(
            boto3,
            "client",
            side_effect=AssertionError("shared default Session must not be used"),
        )

        b.connect()
        b.config.region_name = "eusc-de-east-1"
        b.connect()

        assert session_factory.call_count == 1
        assert b._generation is not None
        assert b._generation.snapshot.region_name == "us-gov-west-1"

        b.disconnect()
        b.connect()

        assert session_factory.call_count == 2
        assert session_b.client.call_args.kwargs["region_name"] == "eusc-de-east-1"
        assert b._generation is not None
        assert b._generation.session is session_b
        assert b._generation.snapshot.region_name == "eusc-de-east-1"
        client_a.close.assert_called_once_with()
        default_client.assert_not_called()

    def test_connect_failure_raises(self, mocker) -> None:
        b = _make_backend()
        _patch_client(mocker, side_effect=RuntimeError("boom"))
        with pytest.raises(BackendConnectionError):
            b.connect()

    def test_disconnect_closes_client(self, mocker) -> None:
        b, client = _connected(mocker)
        b.disconnect()
        client.close.assert_called_once()
        assert b.is_connected() is False

    def test_disconnect_close_callback_is_idempotent_without_double_close(
        self, mocker
    ) -> None:
        b, client = _connected(mocker)
        client.close.side_effect = b.disconnect

        b.disconnect()

        assert b.is_connected() is False
        assert b._generation is None
        client.close.assert_called_once_with()

    def test_connect_callback_reentry_fails_before_candidate_publication(
        self, mocker
    ) -> None:
        b = _make_backend()
        session = mocker.MagicMock(name="private-session")
        candidate = mocker.MagicMock(name="candidate")
        nested_errors: list[BackendConnectionError] = []

        def construct(_service: str, **_kwargs: object):
            try:
                b.connect()
            except BackendConnectionError as error:
                nested_errors.append(error)
            raise RuntimeError("candidate construction aborted")

        session.client.side_effect = construct
        mocker.patch.object(boto3.session, "Session", return_value=session)

        with pytest.raises(BackendConnectionError) as exc_info:
            b.connect()

        assert str(exc_info.value) == "Failed to create SQS client."
        assert len(nested_errors) == 1
        assert str(nested_errors[0]) == "Failed to create SQS client."
        assert nested_errors[0].__cause__ is None
        candidate.close.assert_not_called()
        assert b.is_connected() is False

    def test_in_flight_overflow_warning_flag_resets_on_disconnect(self, mocker) -> None:
        """R90: the one-shot in-flight-overflow warning flag must reset on disconnect,
        mirroring R89/rabbitmq (d2269be). _in_flight is cleared on disconnect (room for a
        chronic ack-leak to recur), so the flag must reset alongside it -- a reconnect then
        re-warns on the next overflow, not stay latched for the process lifetime."""
        b, _ = _connected(mocker)
        b._in_flight_overflow_warned = True  # a prior overflow warned

        b.disconnect()

        assert b._in_flight_overflow_warned is False

    def test_disconnect_swallows_close_error_when_diagnostic_interrupts(
        self, mocker
    ) -> None:
        """A diagnostic for an ordinary close failure cannot break teardown."""
        b, client = _connected(mocker)
        client.close.side_effect = RuntimeError("close failed")
        mocker.patch(
            "scrapy_extension.backends.sqs.logger.debug",
            side_effect=KeyboardInterrupt("diagnostic interrupted"),
        )

        b.disconnect()

        client.close.assert_called_once_with()
        assert b._generation is None
        assert b._client is None

    def test_disconnect_cleanup_log_has_no_active_close_exception(self, mocker) -> None:
        marker = "round48-sqs-close-marker"
        b, client = _connected(mocker)
        client.close.side_effect = RuntimeError(marker)
        probe = _ExceptionContextProbe()
        logger = sqs_mod.logger
        old_level = logger.level
        logger.setLevel(logging.DEBUG)
        logger.addHandler(probe)
        try:
            b.disconnect()
        finally:
            logger.removeHandler(probe)
            logger.setLevel(old_level)

        assert [record.getMessage() for record in probe.records] == [
            "Suppressed SQS cleanup error"
        ]
        assert probe.contexts == [(None, None, None)]
        assert marker not in repr(probe.records)

    def test_disconnect_propagates_close_control_exception_after_detach(
        self, mocker
    ) -> None:
        """A real close control exception remains observable after detaching."""
        b, client = _connected(mocker)
        interrupted = KeyboardInterrupt("close interrupted")
        client.close.side_effect = interrupted

        with pytest.raises(KeyboardInterrupt) as raised:
            b.disconnect()

        assert raised.value is interrupted
        client.close.assert_called_once_with()
        assert b._generation is None
        assert b._client is None

    def test_disconnect_finishes_drain_after_baseexception(self, mocker) -> None:
        b, client = _connected(mocker)
        assert b._generation is not None
        generation = b._generation
        generation.active_leases = 1
        first = KeyboardInterrupt()
        waits = 0

        def wait() -> None:
            nonlocal waits
            waits += 1
            if waits == 1:
                raise first
            generation.active_leases = 0

        mocker.patch.object(b._generation_condition, "wait", side_effect=wait)

        with pytest.raises(KeyboardInterrupt) as raised:
            b.disconnect()

        assert raised.value is first
        assert waits == 2
        client.close.assert_called_once_with()
        assert b._generation is None
        assert b._client is None

    def test_repeated_connect_is_idempotent_and_keeps_generation_cache(
        self, mocker
    ) -> None:
        b = _make_backend()
        client_a = mocker.MagicMock(name="client-a")
        client_a.get_queue_url.return_value = {"QueueUrl": "https://sqs/a/q"}
        client_b = mocker.MagicMock(name="client-b")
        client_b.get_queue_url.return_value = {"QueueUrl": "https://sqs/b/q"}
        session_factory, client_factory = _patch_client(
            mocker, side_effect=[client_a, client_b]
        )

        b.connect()
        b.push("q", b"first")
        b.connect()
        b.push("q", b"second")

        assert client_factory.call_count == 1
        session_factory.assert_called_once_with()
        assert b._client is client_a
        client_a.get_queue_url.assert_called_once_with(
            QueueName=_physical_name("scrapy-", "q")
        )
        assert client_a.send_message.call_count == 2
        client_b.send_message.assert_not_called()

    def test_legacy_warning_tracks_connected_generation_after_mutation(
        self, mocker
    ) -> None:
        b = _make_backend()
        client_a = mocker.MagicMock(name="client-a")
        client_b = mocker.MagicMock(name="client-b")
        _patch_client(mocker, side_effect=[client_a, client_b])

        with warnings.catch_warnings(record=True) as initial_warnings:
            warnings.simplefilter("always")
            b.connect()
        assert initial_warnings == []

        b.config.queue_name_generation = SqsQueueNameGeneration.LEGACY_V1
        b.disconnect()
        with pytest.warns(FutureWarning, match="legacy_v1"):
            b.connect()

        assert b._generation is not None
        assert (
            b._generation.snapshot.queue_name_generation
            is SqsQueueNameGeneration.LEGACY_V1
        )

    def test_legacy_constructor_does_not_warn_before_connection(self) -> None:
        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            _make_backend(queue_name_generation=SqsQueueNameGeneration.LEGACY_V1)

        assert recorded == []

    def test_failed_legacy_connection_does_not_warn(self, mocker) -> None:
        b = _make_backend(queue_name_generation=SqsQueueNameGeneration.LEGACY_V1)
        _patch_client(mocker, side_effect=RuntimeError("client construction failed"))

        with warnings.catch_warnings(record=True) as recorded:
            warnings.simplefilter("always")
            with pytest.raises(BackendConnectionError):
                b.connect()

        assert recorded == []
        assert b.is_connected() is False

    def test_connected_generation_keeps_operational_settings_snapshot(
        self, mocker
    ) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {}
        b.config.queue_name_prefix = "mutated-"
        b.config.queue_name_generation = SqsQueueNameGeneration.LEGACY_V1
        b.config.visibility_timeout = 1

        b.push("q", b"payload")
        assert b.pop("q") is None

        client.get_queue_url.assert_called_once_with(
            QueueName=_physical_name("scrapy-", "q")
        )
        assert client.receive_message.call_args.kwargs["VisibilityTimeout"] == 300

        b.disconnect()
        client_b = mocker.MagicMock(name="client-b")
        client_b.get_queue_url.return_value = {"QueueUrl": "https://sqs/b/q"}
        client_b.receive_message.return_value = {}
        _patch_client(mocker, return_value=client_b)
        with pytest.warns(FutureWarning, match="legacy_v1"):
            b.connect()
        b.push("q", b"replacement")
        assert b.pop("q") is None

        client_b.get_queue_url.assert_called_once_with(QueueName="mutated-q")
        assert client_b.receive_message.call_args.kwargs["VisibilityTimeout"] == 1

    def test_disconnect_during_client_construction_cannot_resurrect(
        self, mocker
    ) -> None:
        b = _make_backend()
        candidate = mocker.MagicMock(name="candidate")
        construction_entered = threading.Event()
        release_construction = threading.Event()
        disconnect_finished = threading.Event()
        errors: list[BaseException] = []

        def construct(_service: str, **_kwargs):
            construction_entered.set()
            assert release_construction.wait(timeout=2.0)
            return candidate

        def run(operation) -> None:
            try:
                operation()
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        def disconnect() -> None:
            try:
                b.disconnect()
            finally:
                disconnect_finished.set()

        _patch_client(mocker, side_effect=construct)
        connect_thread = threading.Thread(target=run, args=(b.connect,))
        disconnect_thread = threading.Thread(target=disconnect)
        connect_thread.start()
        assert construction_entered.wait(timeout=2.0)
        disconnect_thread.start()
        returned_during_construction = disconnect_finished.wait(timeout=0.2)
        release_construction.set()
        connect_thread.join(timeout=2.0)
        disconnect_thread.join(timeout=2.0)

        assert returned_during_construction is False
        assert errors == []
        assert b.is_connected() is False
        candidate.close.assert_called_once()

    def test_disconnect_waits_for_in_progress_queue_resolution(self, mocker) -> None:
        b = _make_backend()
        client = mocker.MagicMock()
        lookup_entered = threading.Event()
        release_lookup = threading.Event()
        disconnect_finished = threading.Event()
        errors: list[BaseException] = []

        def blocking_lookup(**_kwargs):
            lookup_entered.set()
            assert release_lookup.wait(timeout=2.0)
            return {"QueueUrl": "https://sqs/a/q"}

        def push() -> None:
            try:
                b.push("q", b"payload")
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        def disconnect() -> None:
            try:
                b.disconnect()
            finally:
                disconnect_finished.set()

        client.get_queue_url.side_effect = blocking_lookup
        _patch_client(mocker, return_value=client)
        b.connect()
        push_thread = threading.Thread(target=push)
        disconnect_thread = threading.Thread(target=disconnect)
        push_thread.start()
        assert lookup_entered.wait(timeout=2.0)
        disconnect_thread.start()
        returned_during_lookup = disconnect_finished.wait(timeout=0.2)
        release_lookup.set()
        push_thread.join(timeout=2.0)
        disconnect_thread.join(timeout=2.0)

        assert returned_during_lookup is False
        assert not push_thread.is_alive()
        assert not disconnect_thread.is_alive()
        assert errors == []
        client.send_message.assert_called_once()

    def test_client_close_is_a_continuous_teardown_barrier(self, mocker) -> None:
        b, client = _connected(mocker)
        b.push("q", b"seed")
        client.send_message.reset_mock()
        close_entered = threading.Event()
        release_close = threading.Event()
        push_started = threading.Event()
        push_finished = threading.Event()
        errors: list[BaseException] = []

        def blocking_close() -> None:
            close_entered.set()
            assert release_close.wait(timeout=2.0)

        def push() -> None:
            push_started.set()
            try:
                b.push("q", b"during-close")
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)
            finally:
                push_finished.set()

        client.close.side_effect = blocking_close
        disconnect_thread = threading.Thread(target=b.disconnect)
        push_thread = threading.Thread(target=push)
        disconnect_thread.start()
        assert close_entered.wait(timeout=2.0)
        push_thread.start()
        assert push_started.wait(timeout=2.0)
        assert push_finished.wait(timeout=0.5)
        release_close.set()
        disconnect_thread.join(timeout=2.0)
        push_thread.join(timeout=2.0)

        assert not disconnect_thread.is_alive()
        assert not push_thread.is_alive()
        client.send_message.assert_not_called()
        assert len(errors) == 1
        assert isinstance(errors[0], QueueError)

    def test_token_from_retired_generation_never_settles_on_replacement(
        self, mocker
    ) -> None:
        b, client_a = _connected(mocker)
        client_a.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "receipt-a"}]
        }
        _body, token = b.pop_with_ack("q")
        b.disconnect()
        client_b = mocker.MagicMock(name="client-b")
        _patch_client(mocker, return_value=client_b)
        b.connect()

        b.ack("q", token=token)
        b.nack("q", token=token)

        client_b.delete_message.assert_not_called()
        client_b.change_message_visibility.assert_not_called()
        assert token._settlement_state == "stale"

    def test_disconnect_waits_for_admitted_token_settlement(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "receipt-a"}]
        }
        _body, token = b.pop_with_ack("q")
        ack_entered = threading.Event()
        release_ack = threading.Event()
        disconnect_finished = threading.Event()
        errors: list[BaseException] = []

        def blocking_delete(**_kwargs) -> None:
            ack_entered.set()
            assert release_ack.wait(timeout=2.0)

        def run_ack() -> None:
            try:
                b.ack("q", token=token)
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        def disconnect() -> None:
            try:
                b.disconnect()
            finally:
                disconnect_finished.set()

        client.delete_message.side_effect = blocking_delete
        ack_thread = threading.Thread(target=run_ack)
        disconnect_thread = threading.Thread(target=disconnect)
        ack_thread.start()
        assert ack_entered.wait(timeout=2.0)
        disconnect_thread.start()
        returned_during_ack = disconnect_finished.wait(timeout=0.2)
        release_ack.set()
        ack_thread.join(timeout=2.0)
        disconnect_thread.join(timeout=2.0)

        assert returned_during_ack is False
        assert errors == []
        client.delete_message.assert_called_once()
        client.close.assert_called_once()

    def test_slow_queue_resolution_does_not_block_other_queue_ack(self, mocker) -> None:
        b = _make_backend()
        client = mocker.MagicMock()
        q_a_lookup_entered = threading.Event()
        release_q_a_lookup = threading.Event()
        ack_finished = threading.Event()
        errors: list[BaseException] = []

        def resolve(*, QueueName):  # noqa: N803 - boto3 keyword
            if QueueName == _physical_name("scrapy-", "qA"):
                q_a_lookup_entered.set()
                assert release_q_a_lookup.wait(timeout=2.0)
                return {"QueueUrl": "https://sqs/qA"}
            return {"QueueUrl": "https://sqs/qB"}

        def push_q_a() -> None:
            try:
                b.push("qA", b"payload")
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        def ack_q_b(token) -> None:
            try:
                b.ack("qB", token=token)
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)
            finally:
                ack_finished.set()

        client.get_queue_url.side_effect = resolve
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "receipt-b"}]
        }
        _patch_client(mocker, return_value=client)
        b.connect()
        _body, token = b.pop_with_ack("qB")
        push_thread = threading.Thread(target=push_q_a)
        ack_thread = threading.Thread(target=ack_q_b, args=(token,))

        push_thread.start()
        assert q_a_lookup_entered.wait(timeout=2.0)
        ack_thread.start()
        ack_completed_while_q_a_was_blocked = ack_finished.wait(timeout=0.5)
        release_q_a_lookup.set()
        push_thread.join(timeout=2.0)
        ack_thread.join(timeout=2.0)

        assert ack_completed_while_q_a_was_blocked is True
        assert errors == []
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/qB", ReceiptHandle="receipt-b"
        )


class TestSqsPushPop:
    def test_disconnect_reentry_from_send_is_rejected_without_deadlock(
        self, mocker
    ) -> None:
        backend, client = _connected(mocker)
        client.send_message.side_effect = backend.disconnect

        with pytest.raises(QueueError):
            backend.push("queue1", b"payload")

        assert backend.is_connected() is True
        client.close.assert_not_called()
        backend.disconnect()
        client.close.assert_called_once_with()

    def test_disconnected_push_redacts_queue_context(self) -> None:
        b = _make_backend()

        with pytest.raises(QueueError) as exc_info:
            b.push("queue1", b"payload")

        assert exc_info.value.operation == "push"
        assert exc_info.value.queue_name is None

    def test_invalid_queue_name_precedes_disconnected_state(self) -> None:
        b = _make_backend()

        with pytest.raises(ValueError, match="queue_name"):
            b.push("", b"payload")

    def test_push_resolves_url_and_sends_b64(self, mocker) -> None:
        b, client = _connected(mocker)
        b.push("queue1", b"payload")
        client.get_queue_url.assert_called_once_with(
            QueueName=_physical_name("scrapy-", "queue1")
        )
        args, kwargs = client.send_message.call_args
        assert kwargs["QueueUrl"] == "https://sqs/test"
        # MessageBody is base64 of the payload
        import base64

        assert base64.b64decode(kwargs["MessageBody"]) == b"payload"

    def test_push_caches_queue_url_only_after_v2_owner_validation(self, mocker) -> None:
        b, client = _connected(mocker)
        b.push("queue1", b"a")
        b.push("queue1", b"b")
        client.get_queue_url.assert_called_once_with(
            QueueName=_physical_name("scrapy-", "queue1")
        )
        client.list_queue_tags.assert_called_once_with(QueueUrl="https://sqs/test")

    @pytest.mark.parametrize(
        "tag_response",
        [
            {},
            {"Tags": {}},
            {"Tags": {sqs_mod._V2_QUEUE_OWNER_TAG_KEY: "another-owner"}},
            {"Tags": []},
        ],
        ids=["missing-tags", "absent-owner", "mismatched-owner", "malformed-tags"],
    )
    def test_existing_v2_queue_owner_conflict_fails_before_mutation(
        self, mocker, tag_response
    ) -> None:
        b, client = _connected(mocker)
        client.list_queue_tags.side_effect = None
        client.list_queue_tags.return_value = tag_response

        with pytest.raises(QueueError) as exc_info:
            b.push("queue1", b"payload")

        assert exc_info.value.operation == "push"
        assert b._queue_urls == {}
        client.send_message.assert_not_called()

    def test_unreadable_v2_queue_owner_fails_before_depth_or_clear(
        self, mocker
    ) -> None:
        b, client = _connected(mocker)
        client.list_queue_tags.side_effect = RuntimeError("access denied with secret")

        for operation in ("pop", "queue_len", "clear_queue"):
            with pytest.raises(QueueError) as exc_info:
                getattr(b, operation)("queue1")
            assert exc_info.value.operation == operation
            assert "secret" not in str(exc_info.value)

        assert b._queue_urls == {}
        client.receive_message.assert_not_called()
        client.get_queue_attributes.assert_not_called()
        client.purge_queue.assert_not_called()

    def test_push_maps_colon_logical_name_to_stable_aws_name(self, mocker) -> None:
        first, first_client = _connected(mocker)
        first.push("spider:queue", b"payload")
        physical_name = first_client.get_queue_url.call_args.kwargs["QueueName"]

        assert 1 <= len(physical_name) <= 80
        assert all(
            character.isalnum() or character in "-_" for character in physical_name
        )
        assert ":" not in physical_name

        second = _make_backend()
        second_client = mocker.MagicMock()
        second_client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        _patch_client(mocker, return_value=second_client)
        second.connect()
        second.push("spider:queue", b"payload")

        second_client.get_queue_url.assert_called_once_with(QueueName=physical_name)

    def test_legacy_drain_preserves_already_valid_80_character_name(
        self, mocker
    ) -> None:
        b = _make_backend(
            queue_name_prefix="",
            queue_name_generation=SqsQueueNameGeneration.LEGACY_V1,
        )
        client = mocker.MagicMock()
        client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        _patch_client(mocker, return_value=client)
        with pytest.warns(FutureWarning, match="legacy_v1"):
            b.connect()
        valid_name = "q" * 80

        b.push(valid_name, b"payload")

        client.get_queue_url.assert_called_once_with(QueueName=valid_name)

    def test_push_maps_name_when_prefix_makes_it_too_long(self, mocker) -> None:
        b = _make_backend(queue_name_prefix="prefix-")
        client = mocker.MagicMock()
        client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        _patch_client(mocker, return_value=client)
        b.connect()

        b.push("q" * 80, b"payload")

        physical_name = client.get_queue_url.call_args.kwargs["QueueName"]
        assert physical_name != f"prefix-{'q' * 80}"
        assert len(physical_name) <= 80
        assert all(
            character.isalnum() or character in "-_" for character in physical_name
        )

    def test_invalid_push_cannot_resolve_or_create_a_queue(self, mocker) -> None:
        backend, client = _connected(mocker)

        with pytest.raises(TypeError, match="^item must be bytes$"):
            backend.push("jobs", "text")  # type: ignore[arg-type]

        client.get_queue_url.assert_not_called()
        client.create_queue.assert_not_called()
        client.send_message.assert_not_called()

    def test_push_enforces_base64_adjusted_raw_payload_limit(self, mocker) -> None:
        b, client = _connected(mocker)
        largest_raw_payload = b"x" * 786_432

        b.push("queue1", largest_raw_payload)

        encoded = client.send_message.call_args.kwargs["MessageBody"]
        assert len(encoded.encode("ascii")) == 1_048_576

        over_limit = _make_backend()
        over_limit_client = mocker.MagicMock()
        _patch_client(mocker, return_value=over_limit_client)
        over_limit.connect()

        with pytest.raises(QueueError, match="786,432 raw bytes") as exc_info:
            over_limit.push("queue1", largest_raw_payload + b"x")

        assert exc_info.value.operation == "push"
        assert exc_info.value.queue_name is None
        over_limit_client.get_queue_url.assert_not_called()
        over_limit_client.send_message.assert_not_called()

    @pytest.mark.parametrize(
        ("size", "message"),
        [(0, "at least one raw byte"), (786_433, "786,432 raw bytes")],
    )
    def test_push_measures_the_underlying_bytes(self, mocker, size, message) -> None:
        class MisreportedSize(bytes):
            def __bool__(self) -> bool:
                return True

            def __len__(self) -> int:
                return 1

        backend, client = _connected(mocker)
        with pytest.raises(QueueError, match=message):
            backend.push("jobs", MisreportedSize(b"x" * size))

        client.get_queue_url.assert_not_called()
        client.send_message.assert_not_called()

    def test_push_encodes_valid_bytes_despite_subclass_overrides(self, mocker) -> None:
        class Payload(bytes):
            def __bool__(self) -> bool:
                return False

            def __bytes__(self) -> bytes:
                return b"other"

        backend, client = _connected(mocker)
        backend.push("jobs", Payload(b"abc"))
        assert client.send_message.call_args.kwargs["MessageBody"] == "YWJj"

    def test_push_rejects_empty_payload_before_io(self, mocker) -> None:
        b, client = _connected(mocker)

        with pytest.raises(QueueError, match="at least one raw byte") as exc_info:
            b.push("queue1", b"")

        assert exc_info.value.operation == "push"
        client.get_queue_url.assert_not_called()
        client.send_message.assert_not_called()

    def test_push_ignores_priority(self, mocker) -> None:
        b, _ = _connected(mocker)
        b.push("queue1", b"x", priority=99.0)
        # send_message has no priority arg
        assert b._client.send_message.call_args.kwargs.keys() >= {
            "QueueUrl",
            "MessageBody",
        }

    def test_push_failure_raises_queue_error(self, mocker) -> None:
        b, client = _connected(mocker)
        client.send_message.side_effect = RuntimeError("send failed")
        with pytest.raises(QueueError):
            b.push("queue1", b"x")

    def test_pop_returns_decoded_bytes(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"hello").decode(), "ReceiptHandle": "rh"}
            ]
        }
        assert b.pop("queue1") == b"hello"
        # _last_receipt is a (queue_url, receipt_handle) tuple (round-2 C3 fix).
        assert b._last_receipt == ("https://sqs/test", "rh")

    def test_pop_returns_none_when_empty(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {}
        assert b.pop("queue1") is None

    def test_pop_wraps_malformed_external_body(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "not-base64!", "ReceiptHandle": "rh"}]
        }

        with pytest.raises(QueueError) as exc_info:
            b.pop("queue1")

        assert exc_info.value.queue_name is None
        assert exc_info.value.operation == "pop"
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test",
            ReceiptHandle="rh",
        )

    def test_pop_malformed_body_preserves_decode_error_when_delete_diagnostic_interrupts(
        self, mocker
    ) -> None:
        """The poison-message cleanup diagnostic cannot replace the decode error."""
        marker = "sqs-delete-diagnostic-marker"
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "not-base64!", "ReceiptHandle": "rh"}]
        }
        client.delete_message.side_effect = RuntimeError(marker)
        diagnostic = mocker.patch(
            "scrapy_extension.backends.sqs.logger.warning",
            side_effect=KeyboardInterrupt("diagnostic interrupted"),
        )

        with pytest.raises(QueueError) as raised:
            b.pop("queue1")

        assert raised.value.operation == "pop"
        assert raised.value.__cause__ is None
        assert raised.value.__context__ is None
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="rh"
        )
        diagnostic.assert_called_once_with("Failed to delete malformed SQS message.")
        assert marker not in repr(diagnostic.call_args_list)

    def test_pop_malformed_body_cleanup_log_has_no_active_error_context(
        self, mocker
    ) -> None:
        marker = "round48-sqs-poison-marker"
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": f"!{marker}!", "ReceiptHandle": "rh"}]
        }
        client.delete_message.side_effect = RuntimeError(marker)
        probe = _ExceptionContextProbe()
        logger = sqs_mod.logger
        old_level = logger.level
        logger.setLevel(logging.DEBUG)
        logger.addHandler(probe)
        try:
            with pytest.raises(QueueError) as raised:
                b.pop("queue1")
        finally:
            logger.removeHandler(probe)
            logger.setLevel(old_level)

        assert [record.getMessage() for record in probe.records] == [
            "Failed to delete malformed SQS message."
        ]
        assert probe.contexts == [(None, None, None)]
        assert marker not in repr(probe.records)

    def test_pop_malformed_body_propagates_direct_delete_interrupt(
        self, mocker
    ) -> None:
        """A control exception from the broker deletion remains causal."""
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "not-base64!", "ReceiptHandle": "rh"}]
        }
        interrupt = KeyboardInterrupt("delete interrupted")
        client.delete_message.side_effect = interrupt
        diagnostic = mocker.patch("scrapy_extension.backends.sqs.logger.warning")

        with pytest.raises(KeyboardInterrupt) as raised:
            b.pop("queue1")

        assert raised.value is interrupt
        diagnostic.assert_not_called()

    @pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
    @pytest.mark.parametrize(
        ("timeout", "resolved_at", "wait"),
        [
            (3.0, 102.25, 1),
            (1.1, math.nextafter(100.1, -math.inf), 2),
            (1.1, 100.1, 1),
            (0.1, math.nextafter(100.1, -math.inf), 1),
            (0.1, 100.1, 0),
            (1.0, 102.0, 0),
            (0.1, 100.0, 1),
            (1e-16, 100.0, 1),
            (99.0, 102.25, 20),
            (0.0, 102.25, 0),
        ],
    )
    def test_receive_charges_owner_verification_before_rounding_the_wait(
        self, mocker, method, timeout, resolved_at, wait
    ) -> None:
        backend, client = _connected(mocker)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        owner_tags = client.list_queue_tags.side_effect

        def verify(**kwargs):
            clock.monotonic.return_value = resolved_at
            return owner_tags(**kwargs)

        client.list_queue_tags.side_effect = verify
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "receipt"}]
        }
        result = getattr(backend, method)("jobs", timeout=timeout)
        client.receive_message.assert_called_once_with(
            QueueUrl="https://sqs/test",
            MaxNumberOfMessages=1,
            WaitTimeSeconds=wait,
            VisibilityTimeout=300,
        )
        if not timeout:
            clock.monotonic.assert_not_called()
        if method == "pop":
            assert result == b"x"
            backend.ack("jobs")
        else:
            body, token = result
            assert body == b"x"
            assert token.queue_epoch == 0
            backend.ack("jobs", token=token)
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="receipt"
        )

    @pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
    @pytest.mark.parametrize("timeout", [0.0, 2.0])
    def test_receive_skips_busy_url_resolution_after_budget(
        self, mocker, method, timeout
    ) -> None:
        backend, client = _connected(mocker)
        generation = backend._generation
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        lock = mocker.MagicMock()
        lock.acquire.return_value = False
        generation.queue_resolution_locks["jobs"] = lock
        client.receive_message.return_value = {}

        result = getattr(backend, method)("jobs", timeout=timeout)

        assert result == (None if method == "pop" else (None, None))
        attempts = [mocker.call(blocking=False)]
        if timeout:
            attempts.append(mocker.call(timeout=timeout))
        assert lock.acquire.call_args_list == attempts
        lock.release.assert_not_called()
        client.get_queue_url.assert_not_called()
        client.receive_message.assert_not_called()
        assert generation.active_leases == 0
        assert not backend._in_flight
        assert backend._last_receipt is None

    @pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
    def test_receive_shares_wait_across_resolution_and_purge(
        self, mocker, method
    ) -> None:
        backend, client = _connected(mocker)
        generation = backend._generation
        url = "https://sqs/test"
        lifecycle = backend._queue_lifecycle_for_generation(generation, url)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        lock = mocker.MagicMock()
        generation.queue_resolution_locks["jobs"] = lock
        waits = []

        def acquire(*, blocking=True, timeout=None):
            if not blocking:
                return False
            assert timeout == 4.0
            clock.monotonic.return_value += 1.0
            # The other resolver published a verified URL before handing off.
            generation.queue_urls["jobs"] = url
            return True

        def wait(timeout=None):
            waits.append(timeout)
            assert len(waits) <= 2
            clock.monotonic.return_value += 1.25
            if len(waits) == 2:  # first notification did not end the purge
                lifecycle._clearing = False
                lifecycle._clearing_owner = None
            return True

        lock.acquire.side_effect = acquire
        lifecycle._clearing = True
        lifecycle._clearing_owner = -1
        lifecycle.epoch = 1
        mocker.patch.object(lifecycle._condition, "wait", wait)
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "receipt"}]
        }
        result = getattr(backend, method)("jobs", timeout=4.0)

        assert waits == [3.0, 1.75]
        lock.release.assert_called_once_with()
        client.get_queue_url.assert_not_called()
        assert client.receive_message.call_args.kwargs["WaitTimeSeconds"] == 1
        if method == "pop":
            assert result == b"x"
            assert backend._last_receipt_epoch == 1
        else:
            assert result[0] == b"x"
            assert result[1].queue_epoch == 1
        assert lifecycle._active_operations == 0
        assert generation.active_leases == 0

    @pytest.mark.parametrize("method", ["pop", "pop_with_ack"])
    def test_receive_cannot_outwait_its_budget_during_purge(
        self, mocker, method
    ) -> None:
        backend, client = _connected(mocker)
        generation = backend._generation
        url = backend._queue_url("jobs")
        lifecycle = backend._queue_lifecycle_for_generation(generation, url)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        waits = []

        def expire(timeout=None):
            assert timeout is not None
            assert len(waits) < 3
            waits.append(timeout)
            clock.monotonic.return_value += timeout
            return False

        mocker.patch.object(lifecycle._condition, "wait", expire)
        lifecycle._clearing = True
        lifecycle._clearing_owner = -1
        empty = None if method == "pop" else (None, None)
        receive = getattr(backend, method)
        assert receive("jobs") == empty
        assert waits == []
        assert receive("jobs", timeout=0.5) == empty
        assert waits == [0.5]
        assert receive("jobs", timeout=threading.TIMEOUT_MAX + 2.0) == empty
        assert waits == [0.5, threading.TIMEOUT_MAX, 2.0]
        client.receive_message.assert_not_called()
        assert lifecycle._clearing
        assert lifecycle._active_operations == 0
        assert generation.active_leases == 0
        assert not backend._in_flight
        assert backend._last_receipt is None

    def test_pop_caps_wait_at_20(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {}
        b.pop("queue1", timeout=99.0)
        assert client.receive_message.call_args.kwargs["WaitTimeSeconds"] == 20
        assert client.receive_message.call_args.kwargs["VisibilityTimeout"] == 300

    @pytest.mark.parametrize(
        "timeout", [True, False, -1.0, float("nan"), float("inf"), float("-inf")]
    )
    def test_pop_rejects_invalid_timeout_before_receive(self, mocker, timeout) -> None:
        b, client = _connected(mocker)

        with pytest.raises(ValueError, match="finite non-negative"):
            b.pop("queue1", timeout=timeout)

        client.receive_message.assert_not_called()

    @pytest.mark.parametrize("timeout", [True, -1.0, float("nan"), float("inf")])
    def test_pop_with_ack_rejects_invalid_timeout_before_receive(
        self, mocker, timeout
    ) -> None:
        b, client = _connected(mocker)

        with pytest.raises(ValueError, match="finite non-negative"):
            b.pop_with_ack("queue1", timeout=timeout)

        client.receive_message.assert_not_called()

    def test_pop_wait_and_processing_visibility_are_independent(self, mocker) -> None:
        b = _make_backend(visibility_timeout=90)
        client = mocker.MagicMock()
        client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        client.receive_message.return_value = {}
        _patch_client(mocker, return_value=client)
        b.connect()

        b.pop("queue1", timeout=7.0)

        assert client.receive_message.call_args.kwargs["WaitTimeSeconds"] == 7
        assert client.receive_message.call_args.kwargs["VisibilityTimeout"] == 90


class TestSqsAckNack:
    def test_ack_deletes_message(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh"}
            ]
        }
        b.pop("queue1")
        b.ack("queue1")
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="rh"
        )
        assert b._last_receipt is None

    def test_ack_noop_without_message(self, mocker) -> None:
        b, client = _connected(mocker)
        b.ack("queue1")
        client.delete_message.assert_not_called()

    def test_nack_makes_message_immediately_visible_and_clears_receipt(
        self, mocker
    ) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh"}
            ]
        }
        b.pop("queue1")
        b.nack("queue1")
        client.delete_message.assert_not_called()
        client.change_message_visibility.assert_called_once_with(
            QueueUrl="https://sqs/test",
            ReceiptHandle="rh",
            VisibilityTimeout=0,
        )
        assert b._last_receipt is None


class TestSqsLenClear:
    def test_queue_len_counts_visible_in_flight_and_delayed_messages(
        self, mocker
    ) -> None:
        b, client = _connected(mocker)
        client.get_queue_attributes.return_value = {
            "Attributes": {
                "ApproximateNumberOfMessages": "0",
                "ApproximateNumberOfMessagesNotVisible": "4",
                "ApproximateNumberOfMessagesDelayed": "3",
            }
        }

        assert b.queue_len("queue1") == 7
        client.get_queue_attributes.assert_called_once_with(
            QueueUrl="https://sqs/test",
            AttributeNames=[
                "ApproximateNumberOfMessages",
                "ApproximateNumberOfMessagesNotVisible",
                "ApproximateNumberOfMessagesDelayed",
            ],
        )

    def test_queue_len_reads_attributes(self, mocker) -> None:
        b, client = _connected(mocker)
        client.get_queue_attributes.return_value = {
            "Attributes": {
                "ApproximateNumberOfMessages": "42",
                "ApproximateNumberOfMessagesNotVisible": "0",
                "ApproximateNumberOfMessagesDelayed": "0",
            }
        }
        assert b.queue_len("queue1") == 42

    def test_queue_len_missing_depth_attribute_raises_queue_error(self, mocker) -> None:
        b, client = _connected(mocker)
        client.get_queue_attributes.return_value = {
            "Attributes": {
                "ApproximateNumberOfMessages": "1",
                "ApproximateNumberOfMessagesNotVisible": "2",
            }
        }

        with pytest.raises(QueueError) as exc_info:
            b.queue_len("queue1")

        assert exc_info.value.operation == "queue_len"
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None

    def test_queue_len_non_numeric_depth_attribute_raises_queue_error(
        self, mocker
    ) -> None:
        b, client = _connected(mocker)
        client.get_queue_attributes.return_value = {
            "Attributes": {
                "ApproximateNumberOfMessages": "1",
                "ApproximateNumberOfMessagesNotVisible": "not-a-number",
                "ApproximateNumberOfMessagesDelayed": "2",
            }
        }

        with pytest.raises(QueueError) as exc_info:
            b.queue_len("queue1")

        assert exc_info.value.operation == "queue_len"
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None

    def test_queue_len_error_raises_queue_error(self, mocker) -> None:
        """R-sqs-qlen: queue_len must wrap backend errors as QueueError, NOT
        swallow to 0.

        Pre-fix this returned 0 (pinned as ``== 0``), conflating an empty queue
        with a backend failure (auth expiry, network outage, throttling). The
        scheduler trusts ``len(queue)`` for ``has_pending_requests`` / the
        backpressure gate -- a swallowed 0 during an SQS blip can trigger premature
        idle/CloseSpider and loses the backpressure signal at the worst moment.
        ``pop()`` / ``push()`` already wrap SQS errors as QueueError; queue_len now
        matches (R-qlen parity with Redis). The scheduler's ``next_request``
        handles QueueError from ``len(self._queue)`` (returns None safely).
        """
        b, client = _connected(mocker)
        client.get_queue_attributes.side_effect = RuntimeError("oops")
        with pytest.raises(QueueError) as exc_info:
            b.queue_len("queue1")
        assert exc_info.value.operation == "queue_len"
        assert exc_info.value.__cause__ is None
        assert exc_info.value.__context__ is None

    def test_clear_purges_queue(self, mocker) -> None:
        b, client = _connected(mocker)
        sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")

        b.clear_queue("queue1")

        client.purge_queue.assert_called_once_with(QueueUrl="https://sqs/test")
        sleep.assert_called_once_with(60.0)

    def test_clear_queue_raises_on_purge_error(self, mocker) -> None:
        """R-clearq: clear_queue raises QueueError on purge failure (not log + swallow).

        Parity with rabbitmq clear_queue (#69); matches the R-sqs-qlen queue_len
        stance (test above).
        """
        b, client = _connected(mocker)
        client.purge_queue.side_effect = RuntimeError("purge boom")
        sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")

        with pytest.raises(QueueError) as exc_info:
            b.clear_queue("queue1")

        assert exc_info.value.operation == "clear_queue"
        sleep.assert_called_once_with(60.0)

    @pytest.mark.parametrize("outcome", ["success", "lost-response", "interrupted"])
    def test_clear_defers_interrupts_until_full_window_after_slow_purge(
        self, mocker, outcome
    ) -> None:
        backend, client = _connected(mocker)
        generation = backend._generation
        url = backend._queue_url("jobs")
        lifecycle = backend._queue_lifecycle_for_generation(generation, url)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        rpc_signal = SystemExit(1)
        wait_signal = KeyboardInterrupt()
        waits = []

        def purge(**_kwargs):
            clock.monotonic.return_value += 25.0
            if outcome == "lost-response":
                raise RuntimeError("sensitive SDK diagnostic")
            if outcome == "interrupted":
                raise rpc_signal

        def sleep(seconds):
            assert lifecycle._clearing_owner == threading.get_ident()
            assert generation.active_leases == 1
            waits.append(seconds)
            if len(waits) == 1:
                clock.monotonic.return_value += 15.0
                raise wait_signal
            if len(waits) == 2:
                clock.monotonic.return_value += 10.0
                raise SystemExit(2)
            clock.monotonic.return_value += seconds

        client.purge_queue.side_effect = purge
        clock.sleep.side_effect = sleep
        expected = rpc_signal if outcome == "interrupted" else wait_signal
        with pytest.raises(type(expected)) as caught:
            backend.clear_queue("jobs")

        assert caught.value is expected
        assert caught.value.__context__ is None
        assert caught.value.__cause__ is None
        assert waits == [60.0, 45.0, 35.0]
        assert clock.monotonic.return_value == 185.0
        client.purge_queue.assert_called_once_with(QueueUrl=url)
        assert lifecycle.epoch == 1
        assert not lifecycle._clearing
        assert generation.active_leases == 0
        backend.push("jobs", b"after")
        client.send_message.assert_called_once()

    def test_interrupted_deadline_setup_still_waits_a_full_window(self, mocker) -> None:
        backend, client = _connected(mocker)
        clock = mocker.patch.object(sqs_mod, "time")
        signal = KeyboardInterrupt()
        clock.monotonic.side_effect = [signal, 100.0]

        with pytest.raises(KeyboardInterrupt) as caught:
            backend.clear_queue("jobs")

        assert caught.value is signal
        client.purge_queue.assert_called_once()
        clock.sleep.assert_called_once_with(60.0)

    def test_interrupt_at_end_of_purge_window_does_not_restart_it(self, mocker) -> None:
        backend, client = _connected(mocker)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        signal = KeyboardInterrupt()

        def sleep(seconds):
            clock.monotonic.return_value += seconds
            raise signal

        clock.sleep.side_effect = sleep
        with pytest.raises(KeyboardInterrupt) as caught:
            backend.clear_queue("jobs")

        assert caught.value is signal
        clock.sleep.assert_called_once_with(60.0)
        client.purge_queue.assert_called_once()

    def test_clear_fences_tokens_delivered_before_the_purge(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "rh-before-clear"}]
        }
        mocker.patch("scrapy_extension.backends.sqs.time.sleep")
        _, token = b.pop_with_ack("queue1")

        b.clear_queue("queue1")
        b.ack("queue1", token=token)
        b.nack("queue1", token=token)

        client.delete_message.assert_not_called()
        client.change_message_visibility.assert_not_called()
        assert token not in b._in_flight

    def test_ambiguous_purge_failure_still_fences_old_tokens(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "rh-before-clear"}]
        }
        _, token = b.pop_with_ack("queue1")
        client.purge_queue.side_effect = RuntimeError("response lost")
        mocker.patch("scrapy_extension.backends.sqs.time.sleep")

        with pytest.raises(QueueError):
            b.clear_queue("queue1")
        b.ack("queue1", token=token)

        client.delete_message.assert_not_called()
        assert token not in b._in_flight

    def test_delivery_after_clear_uses_the_new_epoch_and_can_ack(self, mocker) -> None:
        b, client = _connected(mocker)
        mocker.patch("scrapy_extension.backends.sqs.time.sleep")
        b.clear_queue("queue1")
        client.receive_message.return_value = {
            "Messages": [{"Body": "eA==", "ReceiptHandle": "rh-after-clear"}]
        }

        _, token = b.pop_with_ack("queue1")
        b.ack("queue1", token=token)

        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="rh-after-clear"
        )

    def test_clear_retires_only_the_target_queues_tokens(self, mocker) -> None:
        urls = {"qA": "https://sqs/qA-url", "qB": "https://sqs/qB-url"}
        b, client = _connected_multi_queue(mocker, urls)
        client.receive_message.side_effect = [
            {"Messages": [{"Body": "YQ==", "ReceiptHandle": "rh-a"}]},
            {"Messages": [{"Body": "Yg==", "ReceiptHandle": "rh-b"}]},
        ]
        _, token_a = b.pop_with_ack("qA")
        _, token_b = b.pop_with_ack("qB")
        mocker.patch("scrapy_extension.backends.sqs.time.sleep")

        b.clear_queue("qA")
        b.ack("qA", token=token_a)
        b.ack("qB", token=token_b)

        assert token_a not in b._in_flight
        assert token_b not in b._in_flight
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/qB-url", ReceiptHandle="rh-b"
        )

    @pytest.mark.parametrize("nested", ["queue_len", "clear_queue", "pop"])
    def test_active_operation_cannot_wait_for_a_clear_draining_it(
        self, mocker, nested
    ) -> None:
        backend, client = _connected(mocker)
        url = backend._queue_url("jobs")
        lifecycle = backend._queue_lifecycle_for_generation(backend._generation, url)
        owner = threading.get_ident()
        draining = threading.Event()
        errors = []
        wait = lifecycle._condition.wait

        def observe_wait():
            if threading.get_ident() == owner:
                # The public boundary wraps regular exceptions in QueueError.
                # Record the attempted self-wait independently of that wrapper.
                errors.append("active operation waited for its own completion")
                raise AssertionError("circular wait")
            draining.set()
            assert wait(timeout=5)

        def clear():
            try:
                backend.clear_queue("jobs")
            except BaseException as exc:  # noqa: BLE001 - asserted after join
                errors.append(exc)

        def send(**_kwargs):
            clearer.start()
            assert draining.wait(5)
            with pytest.raises(QueueError) as error:
                getattr(backend, nested)("jobs")
            assert error.value.operation == nested
            client.purge_queue.assert_not_called()

        mocker.patch.object(lifecycle._condition, "wait", observe_wait)
        clock = mocker.patch.object(sqs_mod, "time")
        clock.monotonic.return_value = 100.0
        client.send_message.side_effect = send
        clearer = threading.Thread(target=clear)
        try:
            backend.push("jobs", b"payload")
        finally:
            if clearer.ident is not None:
                clearer.join(5)

        assert not clearer.is_alive()
        assert errors == []
        client.get_queue_attributes.assert_not_called()
        client.purge_queue.assert_called_once_with(QueueUrl=url)
        clock.sleep.assert_called_once_with(60.0)
        assert lifecycle.epoch == 1
        assert lifecycle._active_operations == 0
        assert not lifecycle._clearing

    def test_same_queue_push_waits_for_the_purge_barrier(self, mocker) -> None:
        b, client = _connected(mocker)
        sleep_entered = threading.Event()
        release_sleep = threading.Event()
        push_reached_lifecycle = threading.Event()
        errors: list[BaseException] = []
        original_queue_lifecycle = b._queue_lifecycle_for_generation

        def blocking_sleep(_seconds: float) -> None:
            sleep_entered.set()
            assert release_sleep.wait(timeout=2)

        def observed_queue_lifecycle(generation, queue_url: str):
            if threading.current_thread().name == "sqs-test-push":
                push_reached_lifecycle.set()
            return original_queue_lifecycle(generation, queue_url)

        def run(operation) -> None:
            try:
                operation()
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        mocker.patch(
            "scrapy_extension.backends.sqs.time.sleep", side_effect=blocking_sleep
        )
        mocker.patch.object(
            b,
            "_queue_lifecycle_for_generation",
            side_effect=observed_queue_lifecycle,
        )
        clear_thread = threading.Thread(
            target=run, args=(lambda: b.clear_queue("queue1"),)
        )
        push_thread = threading.Thread(
            target=run,
            args=(lambda: b.push("queue1", b"after-clear"),),
            name="sqs-test-push",
        )

        clear_thread.start()
        try:
            assert sleep_entered.wait(timeout=2)
            push_thread.start()
            assert push_reached_lifecycle.wait(timeout=2)
            assert b.pop("queue1") is None
            assert b.pop_with_ack("queue1", timeout=0.01) == (None, None)
            client.receive_message.assert_not_called()
            client.send_message.assert_not_called()
        finally:
            release_sleep.set()
            clear_thread.join(timeout=2)
            if push_thread.ident is not None:
                push_thread.join(timeout=2)

        assert not clear_thread.is_alive()
        assert not push_thread.is_alive()
        assert errors == []
        client.send_message.assert_called_once()

    def test_same_queue_normal_operations_remain_concurrent(self, mocker) -> None:
        """A long poll must not hold the destructive-clear barrier exclusively."""
        b, client = _connected(mocker)
        receive_entered = threading.Event()
        release_receive = threading.Event()
        send_called = threading.Event()
        errors: list[BaseException] = []

        def blocking_receive(**_kwargs):
            receive_entered.set()
            assert release_receive.wait(timeout=2)
            return {}

        def observed_send(**_kwargs) -> None:
            send_called.set()

        def run(operation) -> None:
            try:
                operation()
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        client.receive_message.side_effect = blocking_receive
        client.send_message.side_effect = observed_send
        pop_thread = threading.Thread(target=run, args=(lambda: b.pop("queue1"),))
        push_thread = threading.Thread(
            target=run, args=(lambda: b.push("queue1", b"concurrent"),)
        )

        pop_thread.start()
        assert receive_entered.wait(timeout=2)
        push_thread.start()
        try:
            assert send_called.wait(timeout=1)
        finally:
            release_receive.set()
        pop_thread.join(timeout=2)
        push_thread.join(timeout=2)

        assert not pop_thread.is_alive()
        assert not push_thread.is_alive()
        assert errors == []

    def test_clear_of_one_queue_does_not_block_another_queue(self, mocker) -> None:
        urls = {"qA": "https://sqs/qA-url", "qB": "https://sqs/qB-url"}
        b, client = _connected_multi_queue(mocker, urls)
        sleep_entered = threading.Event()
        release_sleep = threading.Event()
        errors: list[BaseException] = []

        def blocking_sleep(_seconds: float) -> None:
            sleep_entered.set()
            assert release_sleep.wait(timeout=2)

        def clear_queue() -> None:
            try:
                b.clear_queue("qA")
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        mocker.patch(
            "scrapy_extension.backends.sqs.time.sleep", side_effect=blocking_sleep
        )
        clear_thread = threading.Thread(target=clear_queue)

        clear_thread.start()
        assert sleep_entered.wait(timeout=2)
        b.push("qB", b"independent")
        client.send_message.assert_called_once_with(
            QueueUrl="https://sqs/qB-url", MessageBody="aW5kZXBlbmRlbnQ="
        )
        release_sleep.set()
        clear_thread.join(timeout=2)

        assert not clear_thread.is_alive()
        assert errors == []


def _connected_multi_queue(mocker, urls: dict[str, str]):
    """Connect a backend whose queue-URL cache resolves multiple queues.

    ``urls`` maps queue_name -> QueueUrl. ``get_queue_url`` is patched to
    return the right URL per call, mirroring real SQS resolution.
    """
    b = _make_backend()
    client = mocker.MagicMock()

    physical_urls = {
        _physical_name("scrapy-", logical_name): url
        for logical_name, url in urls.items()
    }

    def _get_queue_url(*, QueueName):  # noqa: N803 — boto3 kwarg name
        try:
            return {"QueueUrl": physical_urls[QueueName]}
        except KeyError as error:
            raise RuntimeError(f"unexpected QueueName={QueueName!r}") from error

    client.get_queue_url.side_effect = _get_queue_url
    _patch_client(mocker, return_value=client)
    b.connect()
    return b, client


class TestSqsAckCorrectQueueUrl:
    """Unit A (A4 / C3 HIGH): ack deletes against the queue the msg was popped from.

    Pre-fix SQS ``ack`` resolved the QueueUrl via
    ``next(iter(self._queue_urls.values()))`` — the first-cached queue, NOT
    necessarily the source queue of the popped message. With >=2 queues, a
    message popped from queue B could be ``delete_message``d against queue A's
    URL, never actually deleting the message (silent redeliver) and possibly
    erroring on AWS. The fix tracks ``(queue_url, receipt_handle)`` per pop.

    This test is HYPOTHESIS-gated: it MUST fail pre-fix (C3 RED).
    """

    def test_ack_after_pop_from_queue_b_targets_queue_b_url(self, mocker) -> None:
        """pop from qB -> ack deletes with QueueUrl=qB_url, NOT qA_url."""
        import base64

        urls = {"qA": "https://sqs/qA-url", "qB": "https://sqs/qB-url"}
        b, client = _connected_multi_queue(mocker, urls)

        # Seed the URL cache in a known order by touching qA first, so the
        # pre-fix `next(iter(...))` resolves to qA (proving the bug is real,
        # not masked by dict ordering).
        b._queue_url("qA")
        b._queue_url("qB")
        # Sanity: the cache is populated and iteration order is qA, qB.
        assert list(b._queue_urls.values()) == [
            "https://sqs/qA-url",
            "https://sqs/qB-url",
        ]

        # Pop a message FROM qB with a distinct receipt handle.
        client.receive_message.return_value = {
            "Messages": [
                {
                    "Body": base64.b64encode(b"from-b").decode(),
                    "ReceiptHandle": "rh-from-b",
                }
            ]
        }
        popped = b.pop("qB")
        assert popped == b"from-b"

        # Ack it.
        b.ack("qB")

        # CRITICAL: delete_message MUST target qB's URL, not qA's.
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/qB-url", ReceiptHandle="rh-from-b"
        )

    def test_ack_records_correct_url_across_queues(self, mocker) -> None:
        """Round-trip pop+ack across two queues acks each against its own URL."""
        import base64

        urls = {"qA": "https://sqs/qA-url", "qB": "https://sqs/qB-url"}
        b, client = _connected_multi_queue(mocker, urls)

        # Pop from qA then qB (single-slot, so qA's receipt is overwritten —
        # that's the documented limitation; here we just check ack-after-pop
        # targets the LAST popped queue's URL).
        client.receive_message.side_effect = [
            {
                "Messages": [
                    {"Body": base64.b64encode(b"a").decode(), "ReceiptHandle": "rh-a"}
                ]
            },
            {
                "Messages": [
                    {"Body": base64.b64encode(b"b").decode(), "ReceiptHandle": "rh-b"}
                ]
            },
        ]
        b.pop("qA")
        b.pop("qB")
        b.ack("qB")  # acks the last-popped (qB)

        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/qB-url", ReceiptHandle="rh-b"
        )

    def test_stale_legacy_ack_cannot_clear_replacement_receipt(self, mocker) -> None:
        b, client_a = _connected(mocker)
        client_a.receive_message.return_value = {
            "Messages": [{"Body": "YQ==", "ReceiptHandle": "receipt-a"}]
        }
        assert b.pop("q") == b"a"
        old_generation_key = b._last_receipt_generation_key
        old_ack_waiting = threading.Event()
        release_old_ack = threading.Event()
        errors: list[BaseException] = []
        original_lease_generation = b._lease_generation

        @contextmanager
        def gated_lease(operation, *, generation_key=None, **kwargs):
            if operation == "ack" and generation_key is old_generation_key:
                old_ack_waiting.set()
                assert release_old_ack.wait(timeout=2.0)
            with original_lease_generation(
                operation, generation_key=generation_key, **kwargs
            ) as generation:
                yield generation

        def ack_old_receipt() -> None:
            try:
                b.ack("q")
            except BaseException as error:  # pragma: no cover - assertion aid
                errors.append(error)

        mocker.patch.object(b, "_lease_generation", gated_lease)
        old_ack_thread = threading.Thread(target=ack_old_receipt)
        old_ack_thread.start()
        assert old_ack_waiting.wait(timeout=2.0)

        b.disconnect()
        client_b = mocker.MagicMock(name="client-b")
        client_b.get_queue_url.return_value = {"QueueUrl": "https://sqs/b/q"}
        client_b.receive_message.return_value = {
            "Messages": [{"Body": "Yg==", "ReceiptHandle": "receipt-b"}]
        }
        _patch_client(mocker, return_value=client_b)
        b.connect()
        assert b.pop("q") == b"b"

        release_old_ack.set()
        old_ack_thread.join(timeout=2.0)
        assert not old_ack_thread.is_alive()
        assert errors == []
        assert b._last_receipt == ("https://sqs/b/q", "receipt-b")

        b.ack("q")
        client_a.delete_message.assert_not_called()
        client_b.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/b/q", ReceiptHandle="receipt-b"
        )


class TestSqsAckToken:
    """The internal ``_SqsAckToken`` carries both per-message ReceiptHandle and
    the queue URL it was popped from (preserving the round-2 C3 multi-queue
    correctness). It is the SQS analog of Kafka's ``_KafkaAckToken``."""

    def test_token_is_hashable_and_equality_compares_fields(self) -> None:
        t1 = _SqsAckToken(
            queue_url="https://sqs/qA", receipt_handle="rh-1", queue_epoch=1
        )
        t2 = _SqsAckToken(
            queue_url="https://sqs/qA", receipt_handle="rh-1", queue_epoch=2
        )
        t3 = _SqsAckToken(queue_url="https://sqs/qB", receipt_handle="rh-1")
        t4 = _SqsAckToken(queue_url="https://sqs/qA", receipt_handle="rh-2")
        generation_key = object()
        t5 = _SqsAckToken(
            queue_url="https://sqs/qA",
            receipt_handle="rh-1",
            generation_key=generation_key,
        )
        t6 = _SqsAckToken(
            queue_url="https://sqs/qA",
            receipt_handle="rh-1",
            generation_key=generation_key,
        )
        assert t1 == t2
        assert t1 != t3  # different queue_url
        assert t1 != t4  # different receipt_handle
        assert t1 != t5  # different client generation
        assert t5 == t6
        assert hash(t1) == hash(t2)
        assert hash(t5) == hash(t6)
        assert {t1, t2, t3, t4, t5, t6} == {
            t1,
            t3,
            t4,
            t5,
        }  # dedup via __hash__

    def test_token_repr_redacts_transport_fields(self) -> None:
        t = _SqsAckToken(queue_url="https://sqs/qA", receipt_handle="rh-1")
        r = repr(t)
        assert "https://sqs/qA" not in r
        assert "receipt_handle=<redacted>" in r
        assert "rh-1" not in r

    def test_token_repr_masks_live_shaped_receipt_handle(self) -> None:
        # A real ReceiptHandle is opaque base64-ish text that matches no
        # keyword/scheme heuristic, yet it authorizes DeleteMessage and
        # visibility changes — mask it unconditionally (R141-F14), mirroring
        # the Pulsar ack token's message_id treatment.
        t = _SqsAckToken(
            queue_url="https://sqs/qA",
            receipt_handle="AQEBMASsILlagmFv0JkRJjY4RkI=",
        )
        r = repr(t)
        assert "AQEBMASsILlagmFv0JkRJjY4RkI=" not in r
        assert "receipt_handle=<redacted>" in r

    def test_token_uses_slots(self) -> None:
        t = _SqsAckToken(queue_url="u", receipt_handle="r")
        with pytest.raises(AttributeError):
            t.something_else = 1  # type: ignore[attr-defined]  # noqa: PGH003


class TestSqsPopWithAck:
    def test_pop_with_ack_returns_body_and_token(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"payload").decode(), "ReceiptHandle": "rh-1"}
            ]
        }
        body, token = b.pop_with_ack("queue1")
        assert body == b"payload"
        assert isinstance(token, _SqsAckToken)
        assert token.queue_url == "https://sqs/test"
        assert token.receipt_handle == "rh-1"
        # Token tracked in the diagnostic in-flight set.
        assert token in b._in_flight
        # The token-aware path must not populate the legacy single-slot receipt.
        # Otherwise a later ack(token=None) could settle this delivery a second
        # time after its token was nacked or acknowledged.
        assert b._last_receipt is None

    def test_pop_with_ack_empty_returns_none_none(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.return_value = {}
        body, token = b.pop_with_ack("queue1")
        assert body is None
        assert token is None
        assert b._in_flight == set()

    def test_pop_with_ack_failure_raises_queue_error(self, mocker) -> None:
        b, client = _connected(mocker)
        client.receive_message.side_effect = RuntimeError("receive failed")
        with pytest.raises(QueueError):
            b.pop_with_ack("queue1")


class TestSqsRealInFlightAck:
    """The core at-least-once-under-concurrency test: N pops before any ack
    MUST be able to ack each by its OWN token. Pre-fix (single-slot
    ``_last_receipt``) this is impossible — the first two acks no-op or hit
    the wrong handle."""

    def test_three_pops_then_three_distinct_acks(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        # Three sequential pops, each returning a distinct ReceiptHandle.
        # (SQS receive_message returns one message per call.)
        client.receive_message.side_effect = [
            {
                "Messages": [
                    {"Body": base64.b64encode(b"m1").decode(), "ReceiptHandle": "rh-1"}
                ]
            },
            {
                "Messages": [
                    {"Body": base64.b64encode(b"m2").decode(), "ReceiptHandle": "rh-2"}
                ]
            },
            {
                "Messages": [
                    {"Body": base64.b64encode(b"m3").decode(), "ReceiptHandle": "rh-3"}
                ]
            },
        ]

        body1, tok1 = b.pop_with_ack("q")
        body2, tok2 = b.pop_with_ack("q")
        body3, tok3 = b.pop_with_ack("q")
        assert (body1, body2, body3) == (b"m1", b"m2", b"m3")
        # 3 distinct tokens — the single-slot pre-fix path cannot produce these.
        assert len({tok1, tok2, tok3}) == 3
        assert len(b._in_flight) == 3

        # Ack each by its OWN token — 3 DISTINCT delete_message calls, each with
        # the correct ReceiptHandle for that token.
        b.ack("q", token=tok1)
        b.ack("q", token=tok2)
        b.ack("q", token=tok3)

        calls = client.delete_message.call_args_list
        assert len(calls) == 3
        # Each call targets the CORRECT (QueueUrl, ReceiptHandle) for that token.
        assert calls[0].kwargs == {
            "QueueUrl": "https://sqs/test",
            "ReceiptHandle": "rh-1",
        }
        assert calls[1].kwargs == {
            "QueueUrl": "https://sqs/test",
            "ReceiptHandle": "rh-2",
        }
        assert calls[2].kwargs == {
            "QueueUrl": "https://sqs/test",
            "ReceiptHandle": "rh-3",
        }
        # In-flight set fully drains after all acks.
        assert b._in_flight == set()

    def test_ack_by_token_is_order_independent(self, mocker) -> None:
        """Ack in reverse-pop-order to prove it isn't single-slot last-wins."""
        import base64

        b, client = _connected(mocker)
        client.receive_message.side_effect = [
            {
                "Messages": [
                    {"Body": base64.b64encode(b"a").decode(), "ReceiptHandle": "rh-a"}
                ]
            },
            {
                "Messages": [
                    {"Body": base64.b64encode(b"b").decode(), "ReceiptHandle": "rh-b"}
                ]
            },
        ]
        _, tok_a = b.pop_with_ack("q")
        _, tok_b = b.pop_with_ack("q")
        # Ack B FIRST (out of pop order) — single-slot pre-fix would have lost A.
        b.ack("q", token=tok_b)
        b.ack("q", token=tok_a)
        calls = client.delete_message.call_args_list
        assert {c.kwargs["ReceiptHandle"] for c in calls} == {"rh-a", "rh-b"}

    def test_ack_token_failure_raises_queue_error(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh"}
            ]
        }
        _, tok = b.pop_with_ack("q")
        client.delete_message.side_effect = RuntimeError("delete failed")
        with pytest.raises(QueueError):
            b.ack("q", token=tok)

    def test_failed_ack_is_retryable_then_becomes_one_shot(self, mocker) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-1")
        b, client = _connected(mocker)
        b._track_in_flight(token)
        client.delete_message.side_effect = [RuntimeError("temporary"), None]

        with pytest.raises(QueueError):
            b.ack("q", token=token)
        assert token in b._in_flight

        b.ack("q", token=token)
        b.ack("q", token=token)

        assert client.delete_message.call_count == 2
        assert token not in b._in_flight

    def test_ack_then_nack_has_exactly_one_terminal_broker_call(self, mocker) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-1")
        b, client = _connected(mocker)
        b._track_in_flight(token)

        b.ack("q", token=token)
        b.nack("q", token=token)

        client.delete_message.assert_called_once()
        client.change_message_visibility.assert_not_called()

    def test_untracked_token_is_still_one_shot(self, mocker) -> None:
        """Diagnostic-set overflow must not weaken settlement correctness."""
        token = _SqsAckToken("https://sqs/test", "rh-overflow")
        b, client = _connected(mocker)
        assert token not in b._in_flight

        b.ack("q", token=token)
        b.ack("q", token=token)

        client.delete_message.assert_called_once()

    def test_concurrent_ack_and_nack_claim_only_one_terminal_action(
        self, mocker
    ) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-race")
        b, client = _connected(mocker)
        entered_delete = threading.Event()
        release_delete = threading.Event()
        errors: list[BaseException] = []

        def blocking_delete(**_kwargs) -> None:
            entered_delete.set()
            assert release_delete.wait(timeout=2)

        def run(operation) -> None:
            try:
                operation("q", token=token)
            except BaseException as exc:  # pragma: no cover - asserted below
                errors.append(exc)

        client.delete_message.side_effect = blocking_delete
        ack_thread = threading.Thread(target=run, args=(b.ack,))
        nack_thread = threading.Thread(target=run, args=(b.nack,))

        ack_thread.start()
        assert entered_delete.wait(timeout=2)
        nack_thread.start()
        release_delete.set()
        ack_thread.join(timeout=2)
        nack_thread.join(timeout=2)

        assert not ack_thread.is_alive()
        assert not nack_thread.is_alive()
        assert errors == []
        client.delete_message.assert_called_once()
        client.change_message_visibility.assert_not_called()


class TestSqsRealNack:
    def test_nack_with_token_requeues_immediately_and_discards_from_in_flight(
        self, mocker
    ) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh-1"}
            ]
        }
        _, tok = b.pop_with_ack("q")
        assert tok in b._in_flight
        b.nack("q", token=tok)
        # No delete_message call; visibility=0 makes the message available now.
        client.delete_message.assert_not_called()
        client.change_message_visibility.assert_called_once_with(
            QueueUrl="https://sqs/test",
            ReceiptHandle="rh-1",
            VisibilityTimeout=0,
        )
        # Token removed from the in-flight set.
        assert tok not in b._in_flight

    def test_nack_failure_raises_queue_error_and_keeps_local_token(
        self, mocker
    ) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-1")
        b, client = _connected(mocker)
        b._in_flight.add(token)
        client.change_message_visibility.side_effect = RuntimeError("visibility failed")

        with pytest.raises(QueueError) as exc_info:
            b.nack("q", token=token)

        assert exc_info.value.operation == "nack"
        assert token in b._in_flight

    def test_failed_nack_is_retryable_then_becomes_one_shot(self, mocker) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-1")
        b, client = _connected(mocker)
        b._track_in_flight(token)
        client.change_message_visibility.side_effect = [RuntimeError("temporary"), None]

        with pytest.raises(QueueError):
            b.nack("q", token=token)
        assert token in b._in_flight

        b.nack("q", token=token)
        b.nack("q", token=token)

        assert client.change_message_visibility.call_count == 2
        assert token not in b._in_flight

    def test_nack_then_ack_has_exactly_one_terminal_broker_call(self, mocker) -> None:
        token = _SqsAckToken("https://sqs/test", "rh-1")
        b, client = _connected(mocker)

        b.nack("q", token=token)
        b.ack("q", token=token)

        client.change_message_visibility.assert_called_once()
        client.delete_message.assert_not_called()


class TestSqsCrashMidAck:
    """Crash-mid-ack semantics: popped-but-unacked messages stay in
    ``_in_flight`` so the leak is observable. SQS re-delivers them on
    visibility-timeout expiry — at-least-once is preserved by SQS itself."""

    def test_pop_without_ack_keeps_tokens_in_flight(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.side_effect = [
            {
                "Messages": [
                    {"Body": base64.b64encode(b"m1").decode(), "ReceiptHandle": "rh-1"}
                ]
            },
            {
                "Messages": [
                    {"Body": base64.b64encode(b"m2").decode(), "ReceiptHandle": "rh-2"}
                ]
            },
        ]
        _, tok1 = b.pop_with_ack("q")
        _, tok2 = b.pop_with_ack("q")
        # Crash mid-batch — ack NEITHER.
        assert len(b._in_flight) == 2
        assert {tok1, tok2} == b._in_flight
        # No delete_message fired — SQS will re-deliver both after their
        # visibility timeouts expire (at-least-once).
        client.delete_message.assert_not_called()


class TestSqsMultiQueueRealAck:
    """C3 multi-queue correctness preserved under the real-ack path: a token
    popped from qB acks against qB's QueueUrl, never qA's."""

    def test_multi_queue_pop_from_qB_ack_targets_qB(self, mocker) -> None:
        import base64

        urls = {"qA": "https://sqs/qA-url", "qB": "https://sqs/qB-url"}
        b, client = _connected_multi_queue(mocker, urls)
        # Seed the URL cache with qA first so any dict-iteration bug surfaces.
        b._queue_url("qA")
        b._queue_url("qB")

        client.receive_message.return_value = {
            "Messages": [
                {
                    "Body": base64.b64encode(b"from-b").decode(),
                    "ReceiptHandle": "rh-from-b",
                }
            ]
        }
        _, tok = b.pop_with_ack("qB")
        assert tok.queue_url == "https://sqs/qB-url"
        b.ack("qB", token=tok)
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/qB-url", ReceiptHandle="rh-from-b"
        )


class TestSqsSupportsConcurrentAck:
    def test_supports_concurrent_ack_is_true(self) -> None:
        # The round-2 gate reads this flag; flipping it True retires the gate
        # for SQS (real per-message ack is concurrency-safe).
        assert SqsBackend.supports_concurrent_ack is True
        assert SqsBackend.requires_ack is True


class TestSqsLegacyAckCompat:
    """The ``pop()`` + ``ack(token=None)`` legacy path still works via the
    ``_last_receipt`` single-slot — mirrors Kafka keeping ``_last_record``."""

    def test_legacy_pop_then_ack_no_token(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh"}
            ]
        }
        assert b.pop("queue1") == b"x"
        # ack with no token — falls back to _last_receipt.
        b.ack("queue1")
        client.delete_message.assert_called_once_with(
            QueueUrl="https://sqs/test", ReceiptHandle="rh"
        )
        assert b._last_receipt is None

    def test_legacy_nack_then_clears_receipt(self, mocker) -> None:
        import base64

        b, client = _connected(mocker)
        client.receive_message.return_value = {
            "Messages": [
                {"Body": base64.b64encode(b"x").decode(), "ReceiptHandle": "rh"}
            ]
        }
        b.pop("queue1")
        b.nack("queue1")  # no token
        client.delete_message.assert_not_called()
        client.change_message_visibility.assert_called_once_with(
            QueueUrl="https://sqs/test",
            ReceiptHandle="rh",
            VisibilityTimeout=0,
        )
        assert b._last_receipt is None

    def test_foreign_token_does_not_ack_or_nack_legacy_receipt(self, mocker) -> None:
        b, client = _connected(mocker)
        b._last_receipt = ("https://sqs/test", "legacy-rh")

        b.ack("queue1", token=object())
        b.nack("queue1", token=object())

        client.delete_message.assert_not_called()
        client.change_message_visibility.assert_not_called()
        assert b._last_receipt == ("https://sqs/test", "legacy-rh")


# ---------------------------------------------------------------------------
# SEC-1 (round-6): SQS AWS creds redaction in Session.client kwargs.
# SEC-7: AWS credentials must be both-or-neither (XOR validation).
# ---------------------------------------------------------------------------


def test_sqs_credentials_redacted_in_client_kwargs(mocker):
    """SEC-1: credentials handed to the private Session client are wrapped in
    _RedactedStr so ``repr(call_args)`` doesn't leak them while preserving the
    string values boto3 needs for authentication.
    """
    from scrapy_extension.backends._redaction import _RedactedStr
    from scrapy_extension.settings import SqsSettings

    config = SqsSettings(
        aws_access_key_id="AKIAEXAMPLEKEY",
        aws_secret_access_key="top-secret-sqs-secret",
    )
    backend = SqsBackend(config)

    captured = {}
    _patch_client(
        mocker,
        side_effect=lambda service, **kw: captured.update(kw) or mocker.MagicMock(),
    )
    backend.connect()
    key = captured["aws_access_key_id"]
    secret = captured["aws_secret_access_key"]
    # Values preserved for boto3 auth.
    assert str(key) == "AKIAEXAMPLEKEY"
    assert str(secret) == "top-secret-sqs-secret"
    # But repr of the captured kwargs hides both.
    assert "AKIAEXAMPLEKEY" not in repr(captured)
    assert "top-secret-sqs-secret" not in repr(captured)
    assert isinstance(key, _RedactedStr)
    assert isinstance(secret, _RedactedStr)


class TestSqsHalfCredentialGuard:
    """SEC-7: AWS credentials must be both-or-neither.

    Exactly one of (aws_access_key_id, aws_secret_access_key) set used to fall
    through silently to boto3's default credential chain — masking a
    misconfiguration. Now it raises ConfigurationError naming the missing half.
    """

    def test_key_without_secret_raises(self):
        from scrapy_extension.exceptions import ConfigurationError

        # SV3-6: half-cred guard now fires at config (SqsSettings construction),
        # ahead of the connect-path SEC-7 defense-in-depth guard.
        with pytest.raises(ConfigurationError) as exc_info:
            _make_backend(
                aws_access_key_id="AKIAEXAMPLEKEY",
                aws_secret_access_key=None,
            )
        assert "aws_secret_access_key" in str(exc_info.value)
        assert exc_info.value.setting_name == "aws_secret_access_key"

    def test_secret_without_key_raises(self):
        from scrapy_extension.exceptions import ConfigurationError

        with pytest.raises(ConfigurationError) as exc_info:
            _make_backend(
                aws_access_key_id=None,
                aws_secret_access_key="orphan-secret",
            )
        assert "aws_access_key_id" in str(exc_info.value)
        assert exc_info.value.setting_name == "aws_access_key_id"

    def test_both_set_proceeds(self, mocker):
        """Both set → no ConfigurationError; Session.client receives both."""
        backend = _make_backend(
            aws_access_key_id="AKIAEXAMPLEKEY",
            aws_secret_access_key="top-secret",
        )
        session_factory, client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )
        backend.connect()  # must not raise
        session_factory.assert_called_once_with()
        client_factory.assert_called_once()

    def test_neither_set_proceeds(self, mocker):
        """Neither set → no ConfigurationError; boto3 default credential chain."""
        backend = _make_backend()  # defaults: both None
        _session_factory, client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )
        backend.connect()  # must not raise
        _, kwargs = client_factory.call_args.args, client_factory.call_args.kwargs
        assert "aws_access_key_id" not in kwargs
        assert "aws_secret_access_key" not in kwargs

    @pytest.mark.parametrize(
        "endpoint_url",
        [
            "http://aws-proxy.internal:4566",
            "https://operator:do-not-leak@aws-proxy.internal",
        ],
    )
    def test_connect_revalidates_mutated_cloud_endpoint(
        self, mocker, endpoint_url
    ) -> None:
        backend = _make_backend(mode=SqsMode.CLOUD)
        backend.config.endpoint_url = endpoint_url
        session_factory, _client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        with pytest.raises(ConfigurationError) as exc_info:
            backend.connect()

        assert "do-not-leak" not in str(exc_info.value)
        session_factory.assert_not_called()

    def test_connect_rejects_mutated_empty_explicit_credentials(self, mocker) -> None:
        backend = _make_backend()
        backend.config.aws_access_key_id = ""  # type: ignore[assignment]
        backend.config.aws_secret_access_key = ""  # type: ignore[assignment]
        session_factory, _client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        with pytest.raises(ConfigurationError) as exc_info:
            backend.connect()

        assert exc_info.value.setting_name == "aws_access_key_id"
        session_factory.assert_not_called()

    def test_connect_rejects_mutated_missing_standalone_endpoint(self, mocker) -> None:
        backend = _make_backend()
        backend.config.endpoint_url = None
        session_factory, _client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        with pytest.raises(ConfigurationError) as exc_info:
            backend.connect()

        assert exc_info.value.setting_name == "endpoint_url"
        session_factory.assert_not_called()

    def test_connect_rejects_mutated_invalid_region(self, mocker) -> None:
        backend = _make_backend()
        backend.config.region_name = "not-a-region"
        session_factory, _client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        with pytest.raises(ConfigurationError) as exc_info:
            backend.connect()

        assert exc_info.value.setting_name == "region_name"
        session_factory.assert_not_called()

    def test_connect_rejects_mutated_queue_name_generation(self, mocker) -> None:
        backend = _make_backend()
        backend.config.queue_name_generation = "future"  # type: ignore[assignment]
        session_factory, _client_factory = _patch_client(
            mocker, return_value=mocker.MagicMock()
        )

        with pytest.raises(ConfigurationError) as exc_info:
            backend.connect()

        assert str(exc_info.value) == "Unsupported SQS queue-name generation."
        assert exc_info.value.setting_name == "queue_name_generation"
        assert exc_info.value.setting_value is None
        session_factory.assert_not_called()


# ===========================================================================
# R14-E — Lifecycle bounds: SQS diagnostic in-flight set cap
# ===========================================================================


class TestSqsInFlightCap:
    """R14-E MED: the diagnostic ``_in_flight`` set is capped at ``_MAX_IN_FLIGHT``."""

    @pytest.mark.parametrize(
        "diagnostic_error",
        [
            RuntimeError("warning handler failed"),
            KeyboardInterrupt(),
            SystemExit(),
        ],
    )
    def test_pop_with_ack_preserves_success_when_cap_warning_fails(
        self, mocker, diagnostic_error: BaseException
    ) -> None:
        """A failed cap warning cannot discard a successfully received token."""
        import base64

        from scrapy_extension.backends.sqs import _MAX_IN_FLIGHT

        body = b"hello-sqs"
        client = mocker.MagicMock()
        client.get_queue_url.return_value = {"QueueUrl": "https://sqs/test"}
        client.receive_message.return_value = {
            "Messages": [
                {
                    "Body": base64.b64encode(body).decode("ascii"),
                    "ReceiptHandle": "rh-new",
                }
            ]
        }
        b = _make_backend()
        _patch_client(mocker, return_value=client)
        b.connect()

        # Pre-saturate the set so the next pop trips the cap.
        b._in_flight = {
            _SqsAckToken(queue_url=f"https://sqs/t{i}", receipt_handle=f"rh{i}")
            for i in range(_MAX_IN_FLIGHT)
        }
        assert not b._in_flight_overflow_warned

        warning = mocker.patch(
            "scrapy_extension.backends.sqs.logger.warning", side_effect=diagnostic_error
        )
        value, token = b.pop_with_ack("queue1")

        # The pop succeeded — message returned, NOT dropped.
        assert value == body
        assert b._generation is not None
        assert token == _SqsAckToken(
            queue_url="https://sqs/test",
            receipt_handle="rh-new",
            generation_key=b._generation.key,
            queue_epoch=0,
        )
        # The set stayed at the cap (the new token was not added).
        assert len(b._in_flight) == _MAX_IN_FLIGHT
        # The one-shot warning fired.
        assert b._in_flight_overflow_warned is True
        warning.assert_called_once()


class TestClearQueueReactorThreadGuard:
    """P0-2: the 60-second purge window must never run on the reactor thread."""

    def test_clear_queue_refuses_reactor_thread_before_purge(self, mocker) -> None:
        b, client = _connected(mocker)
        sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")
        mocker.patch(
            "scrapy_extension.backends.sqs.current_thread_is_reactor_thread",
            return_value=True,
        )

        with pytest.raises(QueueError) as exc_info:
            b.clear_queue("queue1")

        assert exc_info.value.operation == "clear_queue"
        assert "reactor thread" in str(exc_info.value)
        client.purge_queue.assert_not_called()
        sleep.assert_not_called()

    def test_clear_queue_proceeds_off_reactor_thread(self, mocker) -> None:
        b, client = _connected(mocker)
        sleep = mocker.patch("scrapy_extension.backends.sqs.time.sleep")
        mocker.patch(
            "scrapy_extension.backends.sqs.current_thread_is_reactor_thread",
            return_value=False,
        )

        b.clear_queue("queue1")

        client.purge_queue.assert_called_once()
        sleep.assert_called_once_with(60.0)
