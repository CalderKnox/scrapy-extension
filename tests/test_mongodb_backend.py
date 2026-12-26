import logging
import sys
import traceback
from datetime import UTC, datetime, timedelta
from unittest.mock import PropertyMock

import pytest
from pymongo.collation import Collation
from pymongo.results import DeleteResult

from scrapy_extension.backends.mongodb import MongoDBBackend, _active_queue_filter
from scrapy_extension.exceptions import (
    BackendConnectionError,
    ConfigurationError,
    QueueError,
)
from scrapy_extension.exceptions.base import StorageError
from scrapy_extension.settings import MongoDBMode, MongoDBSettings
from scrapy_extension.settings.mongodb import (
    validate_mongodb_uri,
    validate_mongodb_write_concern,
)
from tests._package_frames import is_package_frame


@pytest.fixture(autouse=True)
def _authorize_legacy_remote_mongodb_fixtures(monkeypatch) -> None:
    monkeypatch.setenv("SCRAPY_MONGO_ALLOW_REMOTE_PLAINTEXT", "true")


def _assert_package_traceback_locals_are_redacted(
    error: BaseException,
    marker: str,
) -> None:
    """Verify failed startup does not retain a mutable URI snapshot."""
    trace = error.__traceback__
    while trace is not None:
        frame = trace.tb_frame
        if is_package_frame(frame.f_code.co_filename):
            assert marker not in repr(frame.f_locals)
        trace = trace.tb_next


class _IdentityString(str):
    """A text value whose Python equality does not reflect MongoDB identity."""

    __hash__ = object.__hash__

    def __eq__(self, other):
        return self is other


class _UnhashableString(str):
    """A text value that makes an unguarded set-based validator raise."""

    __hash__ = None


class _Cursor:
    """Small cursor double that preserves the driver's ``limit`` seam."""

    def __init__(self, documents):
        self._documents = documents
        self.limits = []

    def limit(self, limit):
        self.limits.append(limit)
        return iter(self._documents[:limit])


def test_mongodb_backend_connect(mocker):
    """Test MongoDB backend connection."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mock_instance = mocker.MagicMock()
    mock_instance.admin.command.return_value = {"ok": 1}
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_instance
    )

    backend.connect()

    mock_instance.admin.command.assert_called_once_with("ping")
    assert backend.is_connected()


def test_mongodb_network_failure_does_not_retain_mutated_uri_snapshot(mocker):
    from pymongo.errors import ConnectionFailure

    marker = "mongodb-mutable-uri-marker"
    config = MongoDBSettings(server_selection_timeout_ms=1)
    config.uri = f"mongodb://127.0.0.1:1/{marker}"
    client = mocker.MagicMock()
    client.admin.command.side_effect = ConnectionFailure("driver failed")
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        return_value=client,
    )

    with pytest.raises(BackendConnectionError) as exc_info:
        MongoDBBackend(config).connect()

    error = exc_info.value
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    _assert_package_traceback_locals_are_redacted(error, marker)


def test_mongodb_failed_connect_logs_after_cleanup_context_unwinds(mocker) -> None:
    """A suppressed close interruption must not reach a logging handler."""
    from pymongo.errors import ConnectionFailure

    class _ExceptionContextProbe(logging.Handler):
        def __init__(self) -> None:
            super().__init__()
            self.contexts: list[tuple[object, object, object]] = []

        def emit(self, _record: logging.LogRecord) -> None:
            self.contexts.append(sys.exc_info())

    client = mocker.MagicMock()
    client.admin.command.side_effect = ConnectionFailure("startup failed")
    client.close.side_effect = SystemExit("client close interrupted")
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient", return_value=client)
    logger = logging.getLogger("scrapy_extension.backends.mongodb")
    probe = _ExceptionContextProbe()
    previous_level = logger.level
    logger.setLevel(logging.DEBUG)
    logger.addHandler(probe)

    try:
        with pytest.raises(BackendConnectionError):
            MongoDBBackend(MongoDBSettings()).connect()
    finally:
        logger.removeHandler(probe)
        logger.setLevel(previous_level)

    client.close.assert_called_once_with()
    assert probe.contexts == [(None, None, None)]


@pytest.mark.parametrize(
    "diagnostic_failure",
    [
        RuntimeError("diagnostic failed"),
        KeyboardInterrupt("diagnostic interrupted"),
        SystemExit("diagnostic exited"),
    ],
    ids=["runtime-error", "keyboard-interrupt", "system-exit"],
)
@pytest.mark.parametrize(
    ("settings_kwargs", "mode"),
    [
        ({}, MongoDBMode.STANDALONE),
        (
            {"mode": MongoDBMode.REPLICA_SET, "replica_set_name": "rs0"},
            MongoDBMode.REPLICA_SET,
        ),
        ({"mode": MongoDBMode.SHARDED_CLUSTER}, MongoDBMode.SHARDED_CLUSTER),
        (
            {
                "mode": MongoDBMode.ATLAS,
                "uri": "mongodb+srv://cluster.example.mongodb.net",
            },
            MongoDBMode.ATLAS,
        ),
    ],
    ids=["standalone", "replica-set", "sharded-cluster", "atlas"],
)
def test_mongodb_connect_keeps_published_generation_when_success_log_fails(
    mocker,
    diagnostic_failure,
    settings_kwargs,
    mode,
):
    """A post-publication success diagnostic cannot roll back MongoDB state."""
    backend = MongoDBBackend(MongoDBSettings(**settings_kwargs))
    client = mocker.MagicMock()
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        return_value=client,
    )
    log = mocker.patch(
        "scrapy_extension.backends.mongodb.logger.debug",
        side_effect=diagnostic_failure,
    )

    backend.connect()

    assert backend._client is client
    assert backend._db is not None
    assert backend._queue_collection is not None
    assert backend._set_collection is not None
    assert backend._storage_collection is not None
    client.close.assert_not_called()
    log.assert_called_once_with(
        "Connected to MongoDB in %s mode",
        mode.value,
    )


def test_mongodb_connect_rejects_mutated_unacknowledged_w_before_sdk_io(mocker):
    config = MongoDBSettings(username="crawler", password="do-not-leak")
    backend = MongoDBBackend(config)
    config.w = 0
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "w"
    assert "do-not-leak" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    ("uri", "secret"),
    [
        (
            "mongodb://crawler:runtime-uri-secret@db.example.test:27017",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/?tls=true;tlsAllowInvalidHostnames=true",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/?authMechanismProperties=AWS_SESSION_TOKEN:runtime-uri-secret",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/?proxyHost=runtime-uri-secret",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/?proxyPassword=runtime-uri-secret",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/#?tlsAllowInvalidHostnames=true",
            "runtime-uri-secret",
        ),
        (
            "mongodb://db.example.test:27017/#?authMechanismProperties=AWS_SESSION_TOKEN:runtime-fragment-secret",
            "runtime-fragment-secret",
        ),
    ],
)
def test_mongodb_connect_rejects_mutated_uri_security_policy_before_sdk_io(
    mocker, uri, secret
):
    """Runtime mutation cannot bypass the typed credential/TLS URI boundary."""
    config = MongoDBSettings()
    config.uri = uri
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "uri"
    assert secret not in str(exc_info.value)
    assert secret not in repr(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    ("uri", "secret"),
    [
        ("mongodb://db.example.test:not-a-port", "runtime-authority-secret"),
        ("mongodb://db.example.test:65536", "runtime-authority-secret"),
        ("mongodb://,db.example.test:27017", "runtime-authority-secret"),
        ("mongodb+srv://cluster.example.test:27017", "runtime-authority-secret"),
    ],
)
def test_mongodb_connect_rejects_mutated_malformed_authority_before_sdk_io(
    mocker, uri, secret
):
    """Mutable URI authorities cannot defer validation to PyMongo."""
    config = MongoDBSettings()
    config.uri = uri
    config.password = secret
    config.username = "crawler"
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "uri"
    assert secret not in str(exc_info.value)
    assert secret not in repr(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    ("field", "value", "expected_name"),
    [
        ("username", "crawler", "password"),
        ("password", "runtime-password-secret", "username"),
    ],
)
def test_mongodb_connect_rejects_mutated_partial_credentials_before_sdk_io(
    mocker, field, value, expected_name
):
    """A mutable one-sided pair must fail rather than connect anonymously."""
    config = MongoDBSettings()
    setattr(config, field, value)
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == expected_name
    assert "runtime-password-secret" not in str(exc_info.value)
    client.assert_not_called()


def test_mongodb_connect_rejects_mutated_remote_plaintext_auth_before_sdk_io(mocker):
    """A valid local object cannot mutate into remote cleartext authentication."""
    config = MongoDBSettings()
    config.uri = "mongodb://db.example.test:27017"
    config.username = "crawler"
    config.password = "runtime-transport-secret"
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "tls_enabled"
    assert "runtime-transport-secret" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    "uri",
    [
        "mongodb://attacker.localhost:27017",
        "mongodb://localhost:27017/?replicaSet=rs0",
        "mongodb://localhost:27017/?directConnection=false",
        "mongodb://localhost:27017/?loadBalanced=true",
        "mongodb://127.0.0.1:27017,localhost:27018",
    ],
)
def test_mongodb_connect_rejects_mutated_non_direct_loopback_plaintext_auth(
    mocker, uri
):
    """Runtime mutation cannot turn local cleartext auth into remote discovery."""
    secret = "runtime-topology-secret"
    config = MongoDBSettings()
    config.uri = uri
    config.username = "crawler"
    config.password = secret
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "tls_enabled"
    assert secret not in str(exc_info.value)
    assert secret not in repr(exc_info.value)
    client.assert_not_called()


def test_mongodb_local_plaintext_auth_pins_driver_to_direct_connection(mocker):
    """The narrow local compatibility exception cannot follow replica members."""
    config = MongoDBSettings(username="crawler", password="local-direct-secret")
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    backend.connect()

    assert client.call_args.kwargs["directConnection"] is True


def test_mongodb_connect_rejects_mutated_blank_auth_source_before_sdk_io(mocker):
    """A mutable blank auth source must not reach the driver as a bad database."""
    config = MongoDBSettings(username="crawler", password="runtime-auth-secret")
    config.auth_source = " "
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "auth_source"
    assert "runtime-auth-secret" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    "settings_kwargs",
    [
        {
            "mode": MongoDBMode.ATLAS,
            "uri": "mongodb+srv://cluster.example.mongodb.net",
        },
        {"mode": MongoDBMode.SHARDED_CLUSTER},
    ],
)
def test_mongodb_connect_rejects_mutated_invalid_tls_before_sdk_io(
    mocker, settings_kwargs
):
    """Production TLS policy is rechecked after mutable settings changes."""
    config = MongoDBSettings(**settings_kwargs)
    config.tls_allow_invalid_certificates = True
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "tls_allow_invalid_certificates"
    client.assert_not_called()


@pytest.mark.parametrize(
    ("settings_kwargs", "field", "value", "expected_name"),
    [
        (
            {"mode": MongoDBMode.REPLICA_SET, "replica_set_name": "rs0"},
            "replica_set_members",
            ["alice:runtime-seed-secret@db.example.test:27017"],
            "replica_set_members",
        ),
        (
            {"mode": MongoDBMode.SHARDED_CLUSTER},
            "mongos_routers",
            ["db.example.test:27017/?tlsInsecure=true&token=runtime-seed-secret"],
            "mongos_routers",
        ),
    ],
)
def test_mongodb_connect_rejects_mutated_seed_uri_syntax_before_sdk_io(
    mocker, settings_kwargs, field, value, expected_name
):
    """Mutable seed lists cannot inject credentials or TLS policy into a URI."""
    config = MongoDBSettings(**settings_kwargs)
    setattr(config, field, value)
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == expected_name
    assert "runtime-seed-secret" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    ("settings_kwargs", "expected_uri", "expected_replica_set"),
    [
        (
            {
                "mode": MongoDBMode.REPLICA_SET,
                "database": "crawl?tlsInsecure=true",
                "replica_set_name": "rs0&tlsInsecure=true",
                "replica_set_members": ["rs1:27017", "rs2:27017"],
            },
            "mongodb://rs1:27017,rs2:27017/",
            "rs0&tlsInsecure=true",
        ),
        (
            {
                "mode": MongoDBMode.SHARDED_CLUSTER,
                "database": "crawl?tlsInsecure=true",
                "mongos_routers": ["mongos1:27017", "mongos2:27017"],
            },
            "mongodb://mongos1:27017,mongos2:27017/",
            None,
        ),
    ],
)
def test_mongodb_generated_seed_uri_never_interpolates_database_or_topology(
    mocker, settings_kwargs, expected_uri, expected_replica_set
):
    """Database/topology values stay out of generated URI path/query syntax."""
    config = MongoDBSettings(**settings_kwargs)
    backend = MongoDBBackend(config)
    client_instance = mocker.MagicMock()
    client = mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=client_instance
    )

    backend.connect()

    assert client.call_args.args == (expected_uri,)
    assert "?" not in expected_uri
    assert client.call_args.kwargs.get("replicaSet") == expected_replica_set
    client_instance.__getitem__.assert_called_once_with("crawl?tlsInsecure=true")


def test_mongodb_connect_uses_snapshot_after_mutable_config_changes(mocker):
    """The driver receives the validated values even if config changes mid-connect."""
    config = MongoDBSettings(
        uri="mongodb://db.example.test:27017",
        username="crawler",
        password="snapshot-secret",
        tls_enabled=True,
    )
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    capture = backend._capture_connection_snapshot

    def mutate_after_capture():
        snapshot = capture()
        config.uri = "mongodb://attacker.example.test:27017"
        config.tls_enabled = False
        config.username = "attacker"
        config.password = "attacker-secret"
        return snapshot

    mocker.patch.object(
        backend, "_capture_connection_snapshot", side_effect=mutate_after_capture
    )

    backend.connect()

    assert client.call_args.args == ("mongodb://db.example.test:27017",)
    assert client.call_args.kwargs["tls"] is True
    assert client.call_args.kwargs["username"] == "crawler"
    assert client.call_args.kwargs["password"] == "snapshot-secret"


@pytest.mark.parametrize(
    ("mutations", "setting_name"),
    [
        ({"min_pool_size": True}, "min_pool_size"),
        ({"min_pool_size": 11, "max_pool_size": 10}, "min_pool_size"),
        ({"journal": "true"}, "journal"),
        ({"tls_ca_file": " "}, "tls_ca_file"),
        ({"read_preference": None}, "read_preference"),
        ({"read_preference": "unsupported"}, "read_preference"),
    ],
)
def test_mongodb_connect_revalidates_mutated_snapshot_options_before_sdk_io(
    mocker, mutations, setting_name
):
    """Every option consumed by the snapshot is type/policy checked at connect."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    for field, value in mutations.items():
        setattr(config, field, value)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == setting_name
    client.assert_not_called()


def test_mongodb_snapshot_invalid_mode_does_not_retain_mutated_value(mocker):
    marker = "mongodb-mode-secret-marker"
    config = MongoDBSettings()
    config.mode = marker  # type: ignore[assignment]
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend(config).connect()

    error = exc_info.value
    assert error.setting_name == "mode"
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    client.assert_not_called()


@pytest.mark.parametrize(
    ("validator", "marker"),
    [
        (
            lambda marker: validate_mongodb_write_concern(marker, None),
            "mongodb-write-concern-secret-marker",
        ),
        (
            lambda marker: validate_mongodb_uri(f"mongodb://localhost:{marker}"),
            "mongodb-uri-port-secret-marker",
        ),
    ],
)
def test_mongodb_static_validation_errors_do_not_retain_conversion_context(
    validator, marker
):
    with pytest.raises(ConfigurationError) as exc_info:
        validator(marker)

    error = exc_info.value
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None


def test_mongodb_snapshot_seed_validation_does_not_retain_endpoint_context(mocker):
    marker = "mongodb-replica-seed-secret-marker"
    config = MongoDBSettings(mode=MongoDBMode.REPLICA_SET, replica_set_name="rs0")
    config.replica_set_members = [f"[{marker}]"]
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend(config).connect()

    error = exc_info.value
    assert error.setting_name == "replica_set_members"
    assert marker not in str(error)
    assert marker not in repr(error.__dict__)
    assert marker not in "".join(traceback.format_exception(error))
    assert error.__cause__ is None
    assert error.__context__ is None
    client.assert_not_called()


@pytest.mark.parametrize(
    ("field", "peer_field"),
    [
        ("queue_collection", "set_collection"),
        ("queue_collection", "storage_collection"),
        ("set_collection", "storage_collection"),
    ],
)
def test_mongodb_connect_rejects_mutated_collection_collision_before_sdk_io(
    mocker,
    field,
    peer_field,
):
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    marker = "tenant_mutated_collection_marker"
    setattr(config, field, marker)
    setattr(config, peer_field, marker)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "collection_names"
    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value)
    client.assert_not_called()


def test_mongodb_connect_rejects_reserved_collection_name_before_sdk_io(mocker):
    config = MongoDBSettings()
    config.storage_collection = "system.users"
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "collection_names"
    assert "system.users" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize("name_type", [_IdentityString, _UnhashableString])
def test_mongodb_connect_rejects_non_builtin_collection_names_before_sdk_io(
    mocker,
    name_type,
):
    config = MongoDBSettings()
    config.queue_collection = name_type("tenant_subclass_marker")
    config.storage_collection = name_type("tenant_subclass_marker")
    backend = MongoDBBackend(config)
    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient")

    with pytest.raises(ConfigurationError) as exc_info:
        backend.connect()

    assert exc_info.value.setting_name == "collection_names"
    assert "tenant_subclass_marker" not in str(exc_info.value)
    client.assert_not_called()


@pytest.mark.parametrize(
    "settings_kwargs",
    [
        {},
        {"mode": MongoDBMode.REPLICA_SET, "replica_set_name": "rs0"},
        {"mode": MongoDBMode.SHARDED_CLUSTER},
        {
            "mode": MongoDBMode.ATLAS,
            "uri": "mongodb+srv://cluster.example.mongodb.net",
        },
    ],
    ids=["standalone", "replica-set", "sharded-cluster", "atlas"],
)
def test_mongodb_connect_binds_validated_collection_snapshot_across_ping_mutation(
    mocker,
    settings_kwargs,
):
    config = MongoDBSettings(**settings_kwargs)
    backend = MongoDBBackend(config)
    client = mocker.MagicMock()
    database = mocker.MagicMock()
    collections = {
        "queues": mocker.MagicMock(),
        "sets": mocker.MagicMock(),
        "storage": mocker.MagicMock(),
    }
    client.__getitem__.return_value = database
    database.__getitem__.side_effect = collections.__getitem__

    def mutate_after_first_sdk_io(_command):
        config.storage_collection = config.queue_collection

    client.admin.command.side_effect = mutate_after_first_sdk_io
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        return_value=client,
    )

    backend.connect()

    assert backend._queue_collection is collections["queues"]
    assert backend._set_collection is collections["sets"]
    assert backend._storage_collection is collections["storage"]


def test_mongodb_connect_rejects_cross_instance_collection_domain_collision(mocker):
    """Per-component settings cannot claim one physical collection twice."""
    from pymongo.errors import DuplicateKeyError

    shared_name = "tenant_cross_component_marker"
    queue_config = MongoDBSettings(
        queue_collection=shared_name,
        set_collection="queue_component_sets",
        storage_collection="queue_component_storage",
    )
    set_config = MongoDBSettings(
        queue_collection="set_component_queues",
        set_collection=shared_name,
        storage_collection="set_component_storage",
    )
    claims: dict[str, str] = {}
    collections: dict[str, object] = {}

    def get_collection(name):
        if name in collections:
            return collections[name]
        collection = mocker.MagicMock()

        def claim(document):
            domain = document["scrapy_extension_capability_domain"][0]["domain"]
            existing = claims.get(name)
            if existing is None:
                claims[name] = domain
            else:
                raise DuplicateKeyError("domain marker already exists")

        collection.insert_one.side_effect = claim
        collection.with_options.return_value = collection
        collection.find.side_effect = lambda *_args, **_kwargs: _Cursor(
            [{"scrapy_extension_capability_domain": [{"domain": claims[name]}]}]
            if name in claims
            else []
        )
        collections[name] = collection
        return collection

    database = mocker.MagicMock()
    database.__getitem__.side_effect = get_collection
    queue_client = mocker.MagicMock()
    queue_client.__getitem__.return_value = database
    set_client = mocker.MagicMock()
    set_client.__getitem__.return_value = database
    client_factory = mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        side_effect=[queue_client, set_client],
    )

    MongoDBBackend(queue_config).connect()
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend(set_config).connect()

    assert exc_info.value.setting_name == "collection_names"
    assert shared_name not in str(exc_info.value)
    assert client_factory.call_count == 2
    assert collections[shared_name].create_index.call_count == 1
    set_client.close.assert_called_once()


def test_mongodb_collection_domain_claim_accepts_same_domain_insert_race(mocker):
    """A same-domain concurrent marker insert is idempotent, not a conflict."""
    from pymongo.errors import DuplicateKeyError

    collection = mocker.MagicMock()
    collection.find.side_effect = [
        _Cursor([]),
        _Cursor([{"scrapy_extension_capability_domain": [{"domain": "queue"}]}]),
    ]
    collection.insert_one.side_effect = DuplicateKeyError("concurrent marker winner")

    MongoDBBackend._claim_collection_domain(collection, "queue")

    collection.insert_one.assert_called_once()
    assert collection.find.call_count == 2
    collection.update_one.assert_not_called()


def test_mongodb_collection_domain_claim_requires_majority_visible_race_winner(
    mocker,
):
    """A local-only duplicate cannot be accepted as a durable domain fence."""
    from pymongo.errors import DuplicateKeyError

    conflict = DuplicateKeyError("winner is not majority visible")
    collection = mocker.MagicMock()
    collection.find.side_effect = [_Cursor([]), _Cursor([])]
    collection.insert_one.side_effect = conflict

    with pytest.raises(BackendConnectionError) as exc_info:
        MongoDBBackend._claim_collection_domain(collection, "queue")

    assert exc_info.value.__cause__ is conflict


@pytest.mark.parametrize(
    "marker_value",
    [
        ["queue", "storage"],
        {"queue": True},
        1,
        None,
    ],
    ids=["array", "object", "integer", "null"],
)
def test_mongodb_collection_domain_claim_rejects_malformed_marker_envelope(
    mocker,
    marker_value,
):
    collection = mocker.MagicMock()
    collection.find.return_value = _Cursor(
        [{"scrapy_extension_capability_domain": marker_value}]
    )

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend._claim_collection_domain(collection, "queue")

    assert exc_info.value.setting_name == "collection_names"
    collection.insert_one.assert_not_called()


def test_mongodb_collection_domain_claim_rejects_duplicate_sharded_markers(mocker):
    """Scatter-gather reads fail closed if a legacy shard split duplicated _id."""
    collection = mocker.MagicMock()
    cursor = _Cursor(
        [
            {"scrapy_extension_capability_domain": [{"domain": "queue"}]},
            {"scrapy_extension_capability_domain": [{"domain": "storage"}]},
        ]
    )
    collection.find.return_value = cursor

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend._claim_collection_domain(collection, "queue")

    assert exc_info.value.setting_name == "collection_names"
    collection.insert_one.assert_not_called()
    assert cursor.limits == [2]


@pytest.mark.parametrize(
    "settings_kwargs",
    [
        {"mode": MongoDBMode.REPLICA_SET, "replica_set_name": "rs0"},
        {"mode": MongoDBMode.SHARDED_CLUSTER},
        {
            "mode": MongoDBMode.ATLAS,
            "uri": "mongodb+srv://cluster.example.mongodb.net",
        },
    ],
    ids=["replica-set", "sharded-cluster", "atlas"],
)
def test_mongodb_replicated_marker_fence_uses_majority_without_upgrading_business_writes(
    mocker,
    settings_kwargs,
):
    config = MongoDBSettings(
        **settings_kwargs,
        w=1,
        journal=True,
        w_timeout_ms=321,
    )
    backend = MongoDBBackend(config)
    client = mocker.MagicMock()
    database = mocker.MagicMock()
    collections = {
        "queues": mocker.MagicMock(),
        "sets": mocker.MagicMock(),
        "storage": mocker.MagicMock(),
    }
    marker_collections = {}
    for name, collection in collections.items():
        marker_collection = mocker.MagicMock()
        marker_collection.find.return_value = _Cursor([])
        collection.with_options.return_value = marker_collection
        marker_collections[name] = marker_collection
    database.__getitem__.side_effect = collections.__getitem__
    client.__getitem__.return_value = database
    client_factory = mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        return_value=client,
    )

    backend.connect()

    assert client_factory.call_args.kwargs["w"] == 1
    assert backend._queue_collection is collections["queues"]
    assert backend._set_collection is collections["sets"]
    assert backend._storage_collection is collections["storage"]
    for name, collection in collections.items():
        options = collection.with_options.call_args.kwargs
        assert options["read_preference"].name == "Primary"
        assert options["read_concern"].document == {"level": "majority"}
        assert options["write_concern"].document == {
            "wtimeout": 321,
            "j": True,
            "w": "majority",
        }
        marker = marker_collections[name].insert_one.call_args.args[0]
        assert marker["scrapy_extension_capability_domain"] == [
            {"domain": name.removesuffix("s")}
        ]


def test_mongodb_standalone_marker_fence_does_not_request_replica_concerns():
    options = MongoDBBackend._marker_collection_options(
        MongoDBMode.STANDALONE,
        journal=True,
        w_timeout_ms=321,
    )

    assert set(options) == {"read_preference"}
    assert options["read_preference"].name == "Primary"


def test_mongodb_collection_domain_claim_preserves_unrelated_unique_conflict(mocker):
    """A non-marker unique-index collision is not misreported as domain reuse."""
    from pymongo.errors import DuplicateKeyError

    conflict = DuplicateKeyError("legacy key_1 collision")
    collection = mocker.MagicMock()
    collection.find.return_value = _Cursor([])
    collection.insert_one.side_effect = conflict

    with pytest.raises(BackendConnectionError) as exc_info:
        MongoDBBackend._claim_collection_domain(collection, "storage")

    assert exc_info.value.__cause__ is conflict
    assert "legacy key_1 collision" not in str(exc_info.value)


def test_mongodb_connect_cleans_half_initialized_handles_after_base_exception(
    mocker,
):
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    interruption = KeyboardInterrupt("stop during domain claim")
    client = mocker.MagicMock()
    client.close.side_effect = SystemExit("secondary close interruption")
    database = mocker.MagicMock()
    queue_collection = mocker.MagicMock()
    set_collection = mocker.MagicMock()
    storage_collection = mocker.MagicMock()
    collections = {
        "queues": queue_collection,
        "sets": set_collection,
        "storage": storage_collection,
    }
    for collection in collections.values():
        collection.with_options.return_value = collection
        collection.find.return_value = _Cursor([])
    set_collection.insert_one.side_effect = interruption
    set_collection.update_one.side_effect = interruption
    database.__getitem__.side_effect = collections.__getitem__
    client.__getitem__.return_value = database
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        return_value=client,
    )
    log = mocker.patch(
        "scrapy_extension.backends.mongodb.logger.debug",
        side_effect=RuntimeError("cleanup logger failed"),
    )

    with pytest.raises(KeyboardInterrupt) as exc_info:
        backend.connect()

    assert exc_info.value is interruption
    assert backend._client is None
    assert backend._db is None
    assert backend._queue_collection is None
    assert backend._set_collection is None
    assert backend._storage_collection is None
    client.close.assert_called_once()
    # A raw KeyboardInterrupt is re-raised directly, so there is no safe point
    # to run a diagnostic handler without exposing it through ``sys.exc_info``.
    log.assert_not_called()


def test_mongodb_backend_disconnect(mocker):
    """Test MongoDB backend disconnection."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mock_instance = mocker.MagicMock()
    mock_instance.admin.command.return_value = {"ok": 1}
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_instance
    )

    backend.connect()
    assert backend.is_connected()

    backend.disconnect()
    assert not backend.is_connected()
    mock_instance.close.assert_called_once()


@pytest.mark.parametrize(
    "diagnostic_failure",
    [
        RuntimeError("diagnostic failed"),
        KeyboardInterrupt("diagnostic interrupted"),
        SystemExit("diagnostic exited"),
    ],
)
def test_mongodb_disconnect_preserves_best_effort_close_when_diagnostic_fails(
    mocker, diagnostic_failure
):
    """Ordinary close failures stay best-effort even when their log fails."""
    backend = MongoDBBackend(MongoDBSettings())
    client = mocker.MagicMock()
    client.close.side_effect = RuntimeError("close failed")
    backend._client = client
    backend._db = mocker.MagicMock()
    backend._queue_collection = mocker.MagicMock()
    backend._set_collection = mocker.MagicMock()
    backend._storage_collection = mocker.MagicMock()
    log = mocker.patch(
        "scrapy_extension.backends.mongodb.logger.debug",
        side_effect=diagnostic_failure,
    )

    backend.disconnect()

    client.close.assert_called_once_with()
    log.assert_called_once_with("Failed to close MongoDB client")
    assert backend._client is None
    assert backend._db is None
    assert backend._queue_collection is None
    assert backend._set_collection is None
    assert backend._storage_collection is None


def test_mongodb_disconnect_propagates_direct_close_process_control(mocker):
    """Normal disconnect retains direct process-control errors from close."""
    backend = MongoDBBackend(MongoDBSettings())
    client = mocker.MagicMock()
    interruption = KeyboardInterrupt("close interrupted")
    client.close.side_effect = interruption
    backend._client = client
    log = mocker.patch("scrapy_extension.backends.mongodb.logger.debug")

    with pytest.raises(KeyboardInterrupt) as exc_info:
        backend.disconnect()

    assert exc_info.value is interruption
    client.close.assert_called_once_with()
    log.assert_not_called()
    assert backend._client is None


def test_mongodb_backend_push_pop(mocker):
    """Test MongoDB backend push and pop operations."""
    from scrapy_extension.backends.mongodb import MongoDBBackend
    from scrapy_extension.settings import MongoDBSettings

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection

    # Test push
    backend.push("test_queue", b"test_item", priority=1.0)
    mock_collection.insert_one.assert_called_once()
    call_args = mock_collection.insert_one.call_args[0][0]
    assert call_args["queue_name"] == "test_queue"
    assert call_args["item"] == b"test_item"
    assert call_args["priority"] == -1.0  # Negated

    # Test pop
    mock_collection.find_one_and_delete.return_value = {
        "queue_name": "test_queue",
        "item": b"test_item",
        "priority": -1.0,
        "created_at": datetime.now(tz=UTC),
    }
    result = backend.pop("test_queue")
    assert result == b"test_item"


def test_mongodb_backend_push_raises_queue_error_on_pymongo_error(mocker):
    """Push wraps a PyMongoError as QueueError (lines 409-411).

    Pins the error-wrapping contract — callers catch QueueError, never the
    raw PyMongoError (mirrors the redis/rabbitmq/kafka contract-pinning,
    R65-R67).
    """
    from pymongo.errors import PyMongoError

    from scrapy_extension.backends.mongodb import MongoDBBackend
    from scrapy_extension.exceptions import QueueError
    from scrapy_extension.settings import MongoDBSettings

    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection
    mock_collection.insert_one.side_effect = PyMongoError("push failed")

    with pytest.raises(QueueError, match="^MongoDB queue push failed\\.$"):
        backend.push("test_queue", b"item", priority=1.0)


def test_mongodb_backend_pop_raises_queue_error_on_pymongo_error(mocker):
    """Pop wraps a PyMongoError as QueueError (lines 434-436)."""
    from pymongo.errors import PyMongoError

    from scrapy_extension.backends.mongodb import MongoDBBackend
    from scrapy_extension.exceptions import QueueError
    from scrapy_extension.settings import MongoDBSettings

    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection
    mock_collection.find_one_and_delete.side_effect = PyMongoError("pop failed")

    with pytest.raises(QueueError, match="^MongoDB queue pop failed\\.$"):
        backend.pop("test_queue")


def test_mongodb_backend_queue_len(mocker):
    """Test MongoDB backend queue length."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection
    mock_collection.count_documents.return_value = 5

    result = backend.queue_len("test_queue")
    assert result == 5
    mock_collection.count_documents.assert_called_once_with(
        _active_queue_filter("test_queue"),
        limit=100000,
        collation=Collation(locale="simple"),
    )


def test_mongodb_backend_queue_len_wraps_pymongo_error(mocker):
    from pymongo.errors import PyMongoError

    from scrapy_extension.exceptions import QueueError

    backend = MongoDBBackend(MongoDBSettings())
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    backend._queue_collection = mocker.MagicMock()
    backend._queue_collection.count_documents.side_effect = PyMongoError("count failed")

    with pytest.raises(QueueError) as exc_info:
        backend.queue_len("test_queue")

    assert exc_info.value.queue_name is None
    assert exc_info.value.operation == "queue_len"
    assert exc_info.value.__cause__ is None


def test_mongodb_backend_clear_queue(mocker):
    """Test MongoDB backend clear queue."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection
    mock_collection.delete_many.return_value = DeleteResult({"n": 2}, acknowledged=True)

    backend.clear_queue("test_queue")
    mock_collection.delete_many.assert_called_once_with(
        {
            "queue_name": {
                "$eq": "test_queue",
                "$type": "string",
                "$not": {"$type": "array"},
            }
        },
        collation=Collation(locale="simple"),
    )


def test_mongodb_backend_clear_queue_wraps_pymongo_error(mocker):
    from pymongo.errors import PyMongoError

    from scrapy_extension.exceptions import QueueError

    backend = MongoDBBackend(MongoDBSettings())
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    backend._queue_collection = mocker.MagicMock()
    backend._queue_collection.delete_many.side_effect = PyMongoError("clear failed")

    with pytest.raises(QueueError) as exc_info:
        backend.clear_queue("test_queue")

    assert exc_info.value.queue_name is None
    assert exc_info.value.operation == "clear_queue"
    assert exc_info.value.__cause__ is None


def test_mongodb_backend_set_operations(mocker):
    """Test MongoDB backend set operations."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection

    # Test add
    mock_collection.insert_one.return_value = mocker.MagicMock()
    result = backend.add("test_set", b"test_item")
    assert result is True
    mock_collection.insert_one.assert_called_once()

    # Test contains (item exists)
    mock_collection.find_one.return_value = mock_collection.insert_one.call_args.args[0]
    result = backend.contains("test_set", b"test_item")
    assert result is True

    # Test contains (item not exists)
    mock_collection.find_one.return_value = None
    result = backend.contains("test_set", b"other_item")
    assert result is False


def test_mongodb_set_add_wraps_pymongo_error(mocker):
    """Transient driver failures let BackendDupeFilter degrade rather than crash."""
    from pymongo.errors import PyMongoError

    from scrapy_extension.exceptions import BackendConnectionError

    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection

    # Operational PyMongoError → wrapped as BackendConnectionError.
    mock_collection.insert_one.side_effect = PyMongoError("set add failed")
    with pytest.raises(BackendConnectionError) as exc_info:
        backend.add("test_set", b"item")
    assert exc_info.value.backend_type == "mongodb"

    mock_collection.with_options.assert_not_called()


def test_mongodb_backend_set_remove(mocker):
    """Test MongoDB backend set remove."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection

    # Test remove success
    mock_collection.delete_one.return_value = DeleteResult({"n": 1}, acknowledged=True)
    result = backend.remove("test_set", b"test_item")
    assert result is True

    # Test remove failure (not found)
    mock_collection.delete_one.return_value = DeleteResult({"n": 0}, acknowledged=True)
    result = backend.remove("test_set", b"missing_item")
    assert result is False


def test_mongodb_backend_set_len(mocker):
    """Test MongoDB backend set length."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection
    mock_collection.count_documents.return_value = 3

    result = backend.set_len("test_set")
    assert result == 3
    mock_collection.count_documents.assert_called_once_with(
        {
            "set_name": {
                "$eq": "test_set",
                "$type": "string",
                "$not": {"$type": "array"},
            },
            "item_hash": {"$type": "string", "$not": {"$type": "array"}},
        },
        limit=100000,
        collation=Collation(locale="simple"),
    )


@pytest.mark.parametrize(
    ("method", "driver_method"),
    [
        ("remove", "delete_one"),
        ("contains", "find_one"),
        ("set_len", "count_documents"),
    ],
)
def test_mongodb_set_reads_wrap_pymongo_errors(mocker, method, driver_method):
    from pymongo.errors import PyMongoError

    backend = MongoDBBackend(MongoDBSettings())
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    collection = mocker.MagicMock()
    backend._set_collection = collection
    error = PyMongoError(f"{driver_method} failed")
    getattr(collection, driver_method).side_effect = error

    args = ("test_set", b"item") if method != "set_len" else ("test_set",)
    with pytest.raises(BackendConnectionError) as exc_info:
        getattr(backend, method)(*args)

    assert exc_info.value.backend_type == "mongodb"
    assert exc_info.value.__cause__ is None


def test_mongodb_backend_clear_set(mocker):
    """Test MongoDB backend clear set."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection
    mock_collection.delete_many.return_value = DeleteResult({"n": 0}, acknowledged=True)

    backend.clear_set("test_set")
    mock_collection.delete_many.assert_called_once_with(
        {
            "set_name": {
                "$eq": "test_set",
                "$type": "string",
                "$not": {"$type": "array"},
            }
        },
        collation=Collation(locale="simple"),
    )


def test_mongodb_backend_storage_operations(mocker):
    """Test MongoDB backend storage operations."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection

    # Test store
    backend.store("test_key", b"test_data")
    mock_collection.replace_one.assert_called_once()

    # Test retrieve
    mock_collection.find_one.return_value = {"key": "test_key", "data": b"test_data"}
    retrieved = backend.retrieve("test_key")
    assert retrieved == b"test_data"

    # Test exists
    exists_result = backend.exists("test_key")
    assert exists_result is True

    # Test delete
    mock_collection.delete_one.return_value = DeleteResult({"n": 1}, acknowledged=True)
    deleted = backend.delete("test_key")
    assert deleted is True


def test_mongodb_backend_storage_ttl(mocker):
    """Test MongoDB backend storage TTL."""

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection

    # Test with TTL
    future_time = datetime.now(tz=UTC) + timedelta(seconds=3600)
    mock_collection.find_one.return_value = {"key": "test_key", "expireAt": future_time}

    result = backend.ttl("test_key")
    assert result is not None
    assert 3590 <= result <= 3600  # Allow for execution time

    # Test without TTL
    mock_collection.find_one.return_value = {"key": "test_key"}
    result = backend.ttl("test_key")
    assert result is None

    # Test non-existent key
    mock_collection.find_one.return_value = None
    result = backend.ttl("missing_key")
    assert result is None


def test_mongodb_backend_storage_ttl_null_expiry_is_permanent(mocker):
    """A persisted null expiry is the same permanent-value sentinel as absence."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    mock_collection.find_one.return_value = {"key": "k", "expireAt": None}

    assert backend.ttl("k") is None
    mock_collection.delete_one.assert_not_called()


def _assert_conditional_reap(collection, key, expiry):
    collection.delete_one.assert_called_once_with(
        {
            "key": {"$eq": key, "$type": "string", "$not": {"$type": "array"}},
            "expireAt": {"$eq": expiry, "$type": "date", "$not": {"$type": "array"}},
        },
        collation=Collation(locale="simple"),
    )


@pytest.mark.parametrize(
    ("reply", "warns"),
    [
        (DeleteResult({"n": 0}, acknowledged=True), False),
        (DeleteResult({"n": 1}, acknowledged=True), False),
        (DeleteResult({}, acknowledged=True), True),
        (DeleteResult({"n": 2}, acknowledged=True), True),
        (DeleteResult({}, acknowledged=False), True),
    ],
)
def test_mongodb_expired_reap_checks_count_without_changing_the_miss(
    mocker, reply, warns
):
    backend, collection = _storage_backend(mocker)
    expiry = datetime.now(tz=UTC) - timedelta(seconds=60)
    collection.find_one.return_value = {"key": "k", "expireAt": expiry}
    collection.delete_one.return_value = reply
    warning = mocker.patch("scrapy_extension.backends.mongodb.logger.warning")

    assert backend.ttl("k") is None
    _assert_conditional_reap(collection, "k", expiry)
    if warns:
        warning.assert_called_once_with("Failed to reap expired MongoDB storage key")
    else:
        warning.assert_not_called()


def test_mongodb_backend_storage_ttl_reap_failure_still_returns_none(mocker):
    """Cleanup is best effort; an expired value remains logically absent."""
    from pymongo.errors import PyMongoError

    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    past_time = datetime.now(tz=UTC) - timedelta(seconds=60)
    mock_collection.find_one.return_value = {"key": "k", "expireAt": past_time}
    mock_collection.delete_one.side_effect = PyMongoError("cleanup unavailable")

    assert backend.ttl("k") is None
    _assert_conditional_reap(mock_collection, "k", past_time)


# -----------------------------------------------------------------------------
# Additional tests for coverage gaps
# -----------------------------------------------------------------------------


def test_mongodb_backend_connect_connection_failure(mocker):
    """Test MongoDB backend raises BackendConnectionError on ConnectionFailure."""
    from pymongo.errors import ConnectionFailure

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mock_instance = mocker.MagicMock()
    marker = "mongodb-driver-secret"
    mock_instance.admin.command.side_effect = ConnectionFailure(
        f"network error included {marker}"
    )
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_instance
    )

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()
    assert exc_info.value.backend_type == "mongodb"
    assert marker not in str(exc_info.value)
    assert marker not in repr(exc_info.value.__dict__)
    assert marker not in "".join(traceback.format_exception(exc_info.value))
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__context__ is None
    assert backend._client is None
    assert backend._db is None
    assert backend._queue_collection is None
    assert backend._set_collection is None
    assert backend._storage_collection is None
    mock_instance.close.assert_called_once()


def test_mongodb_backend_reconnects_after_failed_connect(mocker):
    """A failed client must be discarded so a later connect can recover."""
    from pymongo.errors import ConnectionFailure

    backend = MongoDBBackend(MongoDBSettings())
    failed_client = mocker.MagicMock()
    failed_client.admin.command.side_effect = ConnectionFailure("network error")
    healthy_client = mocker.MagicMock()
    healthy_client.admin.command.return_value = {"ok": 1}
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        side_effect=[failed_client, healthy_client],
    )

    with pytest.raises(BackendConnectionError):
        backend.connect()
    backend.connect()

    assert backend._client is healthy_client
    assert backend._queue_collection is not None
    assert backend._set_collection is not None
    assert backend._storage_collection is not None
    assert backend.is_connected() is True


def test_mongodb_connect_single_flight_for_concurrent_direct_callers(mocker):
    """One direct connection generation is published when callers overlap."""
    from threading import Event, Thread

    backend = MongoDBBackend(MongoDBSettings())
    first_factory_entered = Event()
    second_factory_entered = Event()
    release_first_factory = Event()
    second_started = Event()
    clients = [mocker.MagicMock(), mocker.MagicMock()]
    factory_calls = 0

    def build_client(*_args, **_kwargs):
        nonlocal factory_calls
        factory_calls += 1
        if factory_calls == 1:
            first_factory_entered.set()
            assert release_first_factory.wait(timeout=5)
        else:
            second_factory_entered.set()
        return clients[factory_calls - 1]

    client_factory = mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        side_effect=build_client,
    )
    errors: list[BaseException] = []

    def connect_in_thread(*, signal_start: bool = False) -> None:
        if signal_start:
            second_started.set()
        try:
            backend.connect()
        except BaseException as exc:  # pragma: no cover - assertion aid
            errors.append(exc)

    first = Thread(target=connect_in_thread)
    first.start()
    assert first_factory_entered.wait(timeout=5)

    second = Thread(target=connect_in_thread, kwargs={"signal_start": True})
    second.start()
    assert second_started.wait(timeout=5)
    assert not second_factory_entered.wait(timeout=0.2)

    release_first_factory.set()
    first.join(timeout=5)
    second.join(timeout=5)

    assert not first.is_alive()
    assert not second.is_alive()
    assert errors == []
    assert client_factory.call_count == 1
    assert backend._client is clients[0]
    clients[1].close.assert_not_called()


def test_mongodb_reconnect_refreshes_cached_config_after_disconnect(mocker):
    """A new client generation uses configuration mutated after disconnect."""
    config = MongoDBSettings(read_preference="primary", tls_enabled=False)
    backend = MongoDBBackend(config)
    first_client = mocker.MagicMock()
    second_client = mocker.MagicMock()
    client_factory = mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient",
        side_effect=[first_client, second_client],
    )

    backend.connect()
    config.tls_enabled = True
    config.read_preference = "secondary"
    backend.disconnect()
    backend.connect()

    assert client_factory.call_count == 2
    first_kwargs = client_factory.call_args_list[0].kwargs
    second_kwargs = client_factory.call_args_list[1].kwargs
    assert "tls" not in first_kwargs
    assert first_kwargs["readPreference"] == "primary"
    assert second_kwargs["tls"] is True
    assert second_kwargs["readPreference"] == "secondary"
    first_client.close.assert_called_once()
    assert backend._client is second_client


def test_mongodb_backend_connect_generic_exception(mocker):
    """Test MongoDB backend raises BackendConnectionError on generic Exception."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mock_instance = mocker.MagicMock()
    mock_instance.admin.command.side_effect = RuntimeError("unexpected error")
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_instance
    )

    with pytest.raises(BackendConnectionError) as exc_info:
        backend.connect()
    assert exc_info.value.backend_type == "mongodb"


@pytest.mark.parametrize(
    ("representation", "subtype"),
    [("standard", 4), ("pythonLegacy", 3), ("javaLegacy", 3), ("csharpLegacy", 3)],
)
def test_mongodb_uri_cannot_convert_binary_payloads_to_uuid(representation, subtype):
    """Exercise the real URI/keyword merge and BSON codec without opening a socket."""
    from bson import BSON, Binary
    from pymongo import MongoClient

    uri = f"mongodb://127.0.0.1:27017/?uuidRepresentation={representation}"
    backend = MongoDBBackend(MongoDBSettings(uri=uri))
    payload = Binary(bytes(range(16)), subtype=subtype)
    with MongoClient(uri, connect=False, **backend._build_client_kwargs()) as client:
        encoded = BSON.encode({"item": payload})
        decoded = encoded.decode(codec_options=client.codec_options)
    assert decoded["item"] == payload


def test_mongodb_backend_build_client_kwargs_cached(mocker):
    """Test _build_client_kwargs returns cached copy on second call."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    # First call builds kwargs
    kwargs1 = backend._build_client_kwargs()

    # Modify the returned dict to verify we get a copy
    kwargs1["custom_key"] = "custom_value"

    # Second call should return a copy, not the cached dict with our modification
    kwargs2 = backend._build_client_kwargs()
    assert "custom_key" not in kwargs2


def test_mongodb_backend_build_client_kwargs_w(mocker):
    """Test _build_client_kwargs includes w when config.w is set."""
    config = MongoDBSettings(w=2)
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("w") == 2


def test_mongodb_backend_build_client_kwargs_journal(mocker):
    """Test _build_client_kwargs includes journal when config.journal is set."""
    config = MongoDBSettings(journal=True)
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("journal") is True


def test_mongodb_backend_build_client_kwargs_w_timeout_ms(mocker):
    """Test _build_client_kwargs includes wtimeoutMS when config.w_timeout_ms is set."""
    config = MongoDBSettings(w_timeout_ms=5000)
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("wtimeoutMS") == 5000


def test_mongodb_backend_build_client_kwargs_tls_cert_file(mocker):
    """Test _build_client_kwargs includes tlsCertificateKeyFile when tls_cert_file is set."""
    config = MongoDBSettings(tls_enabled=True, tls_cert_file="/path/to/cert.pem")
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("tlsCertificateKeyFile") == "/path/to/cert.pem"


def test_mongodb_backend_build_client_kwargs_tls_key_file_no_cert(mocker):
    """Test _build_client_kwargs uses tls_key_file when tls_cert_file is not set."""
    config = MongoDBSettings(tls_enabled=True, tls_key_file="/path/to/key.pem")
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("tlsCertificateKeyFile") == "/path/to/key.pem"


def test_mongodb_backend_build_client_kwargs_tls_allow_invalid(mocker):
    """Test _build_client_kwargs includes tlsAllowInvalidCertificates when set."""
    config = MongoDBSettings(tls_enabled=True, tls_allow_invalid_certificates=True)
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("tlsAllowInvalidCertificates") is True


def test_mongodb_backend_build_client_kwargs_auth(mocker):
    """Test _build_client_kwargs includes auth fields when username/password are set."""
    config = MongoDBSettings(
        username="admin",
        password="secret",
        auth_source="admin",
        auth_mechanism="SCRAM-SHA-256",
    )
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("username") == "admin"
    assert kwargs.get("password") == "secret"
    assert kwargs.get("authSource") == "admin"
    assert kwargs.get("authMechanism") == "SCRAM-SHA-256"


@pytest.mark.parametrize(
    ("mechanism", "settings_kwargs", "expected_username"),
    [
        ("GSSAPI", {"username": "crawler@EXAMPLE.TEST"}, "crawler@EXAMPLE.TEST"),
        ("MONGODB-X509", {}, None),
        ("MONGODB-AWS", {}, None),
    ],
)
def test_mongodb_backend_build_client_kwargs_external_auth(
    mechanism, settings_kwargs, expected_username, mocker
):
    """External mechanisms use the driver-supported credential shape/source."""
    config = MongoDBSettings(auth_mechanism=mechanism, **settings_kwargs)
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("authMechanism") == mechanism
    assert kwargs.get("authSource") == "$external"
    if expected_username is None:
        assert "username" not in kwargs
    else:
        assert kwargs["username"] == expected_username
    assert "password" not in kwargs


def test_mongodb_backend_build_client_kwargs_read_preference(mocker):
    """Test _build_client_kwargs includes readPreference when read_preference is set."""
    config = MongoDBSettings(read_preference="secondary")
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    kwargs = backend._build_client_kwargs()
    assert kwargs.get("readPreference") == "secondary"


def test_mongodb_backend_initialize_collections_raises_when_client_none():
    """Test _initialize_collections raises BackendConnectionError when client is None."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    # _client is None by default

    with pytest.raises(BackendConnectionError) as exc_info:
        backend._initialize_collections(
            "scrapy_extension",
            ("queues", "sets", "storage"),
        )
    assert "MongoDB client not initialized" in str(exc_info.value)


def test_mongodb_backend_replica_set_with_members(mocker):
    """Test _connect_replica_set with replica_set_members builds uri from members."""
    from scrapy_extension.settings import MongoDBMode

    config = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_members=["host1:27017", "host2:27017"],
        replica_set_name="rs0",
    )
    backend = MongoDBBackend(config)

    mock_client = mocker.MagicMock()
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_client
    )

    backend.connect()

    # Verify MongoClient was called
    assert mock_client.admin.command.called
    # Verify the backend has a client set
    assert backend._client is not None


def test_mongodb_backend_replica_set_without_members(mocker):
    """Test _connect_replica_set falls back to config.uri when no replica_set_members.

    R9-b SV2: REPLICA_SET mode requires ``replica_set_name`` (or a URI carrying
    ``?replicaSet=``). This test pins the no-members URI fallback, so the name
    is supplied to satisfy the validator without changing the fallback intent.
    """
    from scrapy_extension.settings import MongoDBMode

    config = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_name="rs0",
    )
    backend = MongoDBBackend(config)

    mock_client = mocker.MagicMock()
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_client
    )

    backend.connect()

    # Verify MongoClient was called
    assert mock_client.admin.command.called
    assert backend._client is not None


def test_mongodb_backend_replica_set_adds_replica_set_kwarg(mocker):
    """Test _connect_replica_set adds replicaSet to kwargs when replica_set_name is set."""
    from scrapy_extension.settings import MongoDBMode

    config = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_members=["host1:27017"],
        replica_set_name="rs0",
    )
    backend = MongoDBBackend(config)

    mock_client = mocker.MagicMock()
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_client
    )

    backend.connect()

    # Verify MongoClient was called (kwargs with replicaSet were passed)
    assert mock_client.admin.command.called


def test_mongodb_backend_sharded_cluster_fallback(mocker):
    """Test _connect_sharded_cluster falls back to config.uri when no mongos_routers."""
    from scrapy_extension.settings import MongoDBMode

    config = MongoDBSettings(mode=MongoDBMode.SHARDED_CLUSTER)
    backend = MongoDBBackend(config)

    mock_client = mocker.MagicMock()
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_client
    )

    backend.connect()

    # Verify MongoClient was called
    assert mock_client.admin.command.called
    assert backend._client is not None


def test_mongodb_backend_create_indexes_raises_when_collections_none(mocker):
    """Test _create_indexes raises BackendConnectionError when collections are None."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    # Set collections to None to simulate uninitialized state
    backend._queue_collection = None

    with pytest.raises(BackendConnectionError) as exc_info:
        backend._create_indexes()
    assert "Collections not initialized" in str(exc_info.value)


def test_mongodb_backend_is_connected_returns_false_on_pymongo_error(mocker):
    """Test is_connected returns False when PyMongoError is raised."""
    from pymongo.errors import PyMongoError

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mock_client = mocker.MagicMock()
    mock_client.admin.command.side_effect = PyMongoError("ping failed")
    mocker.patch(
        "scrapy_extension.backends.mongodb.MongoClient", return_value=mock_client
    )

    # Set up the client directly without calling connect()
    # so we can test is_connected on its own
    backend._client = mock_client

    result = backend.is_connected()
    assert result is False


@pytest.mark.parametrize("method", ["is_connected", "ping"])
@pytest.mark.parametrize(
    "error", [RuntimeError("unexpected failure"), ValueError("invalid state")]
)
def test_mongodb_backend_health_probes_return_false_on_unexpected_exception(
    mocker, method, error
):
    """Health probes remain boolean for ordinary driver failures."""
    backend = MongoDBBackend(MongoDBSettings())
    mock_client = mocker.MagicMock()
    mock_client.admin.command.side_effect = error
    backend._client = mock_client

    assert getattr(backend, method)() is False


@pytest.mark.parametrize("method", ["is_connected", "ping"])
@pytest.mark.parametrize("error_type", [KeyboardInterrupt, SystemExit])
def test_mongodb_backend_health_probes_propagate_control_flow(
    mocker, method, error_type
):
    """Health probes do not convert terminal control flow into False."""
    backend = MongoDBBackend(MongoDBSettings())
    mock_client = mocker.MagicMock()
    mock_client.admin.command.side_effect = error_type("stop")
    backend._client = mock_client

    with pytest.raises(error_type):
        getattr(backend, method)()


def test_mongodb_backend_ping_delegates_to_is_connected(mocker):
    """Test ping returns result of is_connected."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    client = mocker.patch("scrapy_extension.backends.mongodb.MongoClient").return_value
    client.admin.command.return_value = {"ok": 1}
    backend.connect()

    result = backend.ping()
    assert result is True


def test_mongodb_backend_assert_connected_raises(mocker):
    """Test _assert_connected raises BackendConnectionError when collections are None."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    # Set collections to None to simulate disconnected state
    backend._queue_collection = None

    with pytest.raises(BackendConnectionError) as exc_info:
        backend._assert_connected()
    assert "Not connected" in str(exc_info.value)


def test_mongodb_backend_pop_returns_none_when_empty(mocker):
    """Test pop returns None when queue is empty (find_one_and_delete returns None)."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._queue_collection = mock_collection
    mock_collection.find_one_and_delete.return_value = None

    result = backend.pop("empty_queue")
    assert result is None


def test_mongodb_backend_add_returns_false_on_duplicate_key(mocker):
    """Only the matching member proves this conflict is a duplicate."""
    from pymongo.errors import DuplicateKeyError

    from scrapy_extension.backends.base import _hash_item

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._set_collection = mock_collection
    mock_collection.insert_one.side_effect = DuplicateKeyError("duplicate")
    primary = mock_collection.with_options.return_value
    primary.find_one.return_value = {
        "set_name": "test_set",
        "item_hash": _hash_item(b"duplicate_item"),
    }

    result = backend.add("test_set", b"duplicate_item")
    assert result is False


def test_mongodb_backend_store_with_ttl(mocker):
    """Test store adds expireAt to doc when ttl is provided."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection

    backend.store("test_key", b"test_data", ttl=3600)

    # Verify replace_one was called with doc containing expireAt
    call_args = mock_collection.replace_one.call_args
    doc = call_args[0][1]  # Second positional arg is the doc
    assert "expireAt" in doc


def test_mongodb_backend_retrieve_returns_none_when_not_found(mocker):
    """Test retrieve returns None when find_one returns falsy result."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    mock_collection.find_one.return_value = None

    result = backend.retrieve("missing_key")
    assert result is None


def test_mongodb_backend_retrieve_treats_expired_document_as_missing(mocker):
    """A delayed MongoDB TTL sweep must not expose expired storage data."""
    backend, mock_collection = _storage_backend(mocker)
    expired_at = datetime.now(tz=UTC).replace(tzinfo=None) - timedelta(seconds=60)
    mock_collection.find_one.return_value = {
        "key": "expired_key",
        "data": b"stale",
        "expireAt": expired_at,
    }

    assert backend.retrieve("expired_key") is None


def test_mongodb_backend_exists_treats_expired_document_as_missing(mocker):
    """Existence follows the Storage contract, not TTL monitor timing."""
    backend, mock_collection = _storage_backend(mocker)
    expired_at = datetime.now(tz=UTC) - timedelta(seconds=60)
    mock_collection.find_one.return_value = {
        "_id": "expired-id",
        "expireAt": expired_at,
    }

    assert backend.exists("expired_key") is False


def test_mongodb_expired_reap_does_not_delete_a_concurrent_fresh_write(mocker):
    """Lazy cleanup must compare the stale snapshot's expiry before deleting."""
    backend, mock_collection = _storage_backend(mocker)
    expired_at = datetime.now(tz=UTC) - timedelta(seconds=60)
    fresh_expire_at = datetime.now(tz=UTC) + timedelta(hours=1)
    current_document = {
        "key": "race_key",
        "data": b"stale",
        "expireAt": expired_at,
    }
    read_count = 0

    def find_one(_query, _projection=None, *, collation):
        assert collation == Collation(locale="simple")
        nonlocal current_document, read_count
        snapshot = dict(current_document) if current_document is not None else None
        read_count += 1
        if read_count == 1:
            current_document = {
                "key": "race_key",
                "data": b"fresh",
                "expireAt": fresh_expire_at,
            }
        return snapshot

    def delete_one(query, *, collation):
        nonlocal current_document
        assert collation == Collation(locale="simple")
        if current_document is not None and all(
            current_document.get(field) == predicate["$eq"]
            for field, predicate in query.items()
        ):
            current_document = None
            return DeleteResult({"n": 1}, acknowledged=True)
        return DeleteResult({"n": 0}, acknowledged=True)

    mock_collection.find_one.side_effect = find_one
    mock_collection.delete_one.side_effect = delete_one

    assert backend.retrieve("race_key") is None
    assert backend.retrieve("race_key") == b"fresh"
    _assert_conditional_reap(mock_collection, "race_key", expired_at)


def test_mongodb_backend_clear_storage_with_prefix(mocker):
    """Test clear_storage uses regex when prefix is provided."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    mock_collection.delete_many.return_value = DeleteResult({"n": 2}, acknowledged=True)

    backend.clear_storage(prefix="test_")

    # Verify delete_many was called with regex pattern
    call_args = mock_collection.delete_many.call_args
    filter_doc = call_args[0][0]
    assert "$regex" in filter_doc.get("key", {})


def test_mongodb_backend_clear_storage_without_prefix(mocker):
    """A storage-wide clear preserves the physical-domain ownership marker."""
    from scrapy_extension.backends.mongodb import _CAPABILITY_DOMAIN_MARKER_ID

    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    mock_collection.delete_many.return_value = DeleteResult({"n": 2}, acknowledged=True)

    backend.clear_storage(prefix=None)

    # Every storage document is deleted while the domain claim remains durable.
    call_args = mock_collection.delete_many.call_args
    filter_doc = call_args[0][0]
    assert filter_doc == {"_id": {"$ne": _CAPABILITY_DOMAIN_MARKER_ID}}


def test_mongodb_clear_storage_prefix_wraps_pymongo_error(mocker):
    """Coverage: clear_storage(prefix=...) wraps a PyMongoError as StorageError
    (the #30 StorageError-family contract). Locks mongodb.py:818-820."""
    from pymongo.errors import PyMongoError

    from scrapy_extension.exceptions.base import StorageError

    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    mock_collection.delete_many.side_effect = PyMongoError("delete failed")

    with pytest.raises(StorageError, match="^MongoDB storage clear failed\\.$") as ei:
        backend.clear_storage(prefix="test_")
    assert ei.value.key is None
    assert ei.value.__cause__ is None


def test_mongodb_ttl_handles_naive_datetime(mocker):
    """Coverage: PyMongo returns naive UTC datetimes by default (tz_aware=False);
    ttl() must normalize to aware before subtraction or raise TypeError. Locks
    mongodb.py:788-789 (the naive→aware replace branch)."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    # Naive future datetime (what PyMongo returns by default).
    naive_future = datetime.now() + timedelta(seconds=3600)
    mock_collection.find_one.return_value = {"expireAt": naive_future}

    result = backend.ttl("k")
    # Must not raise TypeError (naive - aware); returns a positive remaining.
    assert result is not None
    assert result > 0


def test_mongodb_backend_disconnect_clears_all_collections(mocker):
    """Test disconnect clears all collection references."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)

    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()

    assert backend._queue_collection is not None
    assert backend._set_collection is not None
    assert backend._storage_collection is not None

    backend.disconnect()

    assert backend._client is None
    assert backend._db is None
    assert backend._queue_collection is None
    assert backend._set_collection is None
    assert backend._storage_collection is None


# ---------------------------------------------------------------------------
# SEC-1 (round-6): MongoDB password redaction in _auth_kwargs.
# ---------------------------------------------------------------------------


def test_mongodb_password_redacted_in_auth_kwargs_repr():
    """SEC-1: the password plumbed into MongoClient kwargs is wrapped in
    _RedactedStr so ``repr(kwargs)`` / Sentry captures of locals don't leak it.
    The str VALUE is preserved so pymongo still authenticates.
    """
    from scrapy_extension.backends._redaction import _RedactedStr
    from scrapy_extension.backends.mongodb import MongoDBBackend
    from scrapy_extension.settings.mongodb import MongoDBSettings

    config = MongoDBSettings(
        username="alice",
        password="top-secret-mongo-pwd",
    )
    backend = MongoDBBackend(config)
    auth_kwargs = backend._auth_kwargs()

    password = auth_kwargs["password"]
    # Value still usable as a normal string for pymongo auth.
    assert str(password) == "top-secret-mongo-pwd"
    # But repr of the kwargs dict hides it.
    assert "top-secret-mongo-pwd" not in repr(auth_kwargs)
    assert isinstance(password, _RedactedStr)


# ---------------------------------------------------------------------------
# R14-A: StorageBackend error-contract uniformity.
# MongoDB storage ops must wrap PyMongoError → StorageError (mirroring the
# existing queue-op wrap at mongodb.py push/pop). The raw PyMongoError must
# never leak to a caller expecting ``except BackendError``.
# ---------------------------------------------------------------------------


def _storage_backend(mocker):
    """Return a connected MongoDBBackend with a mocked storage collection."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    mock_collection = mocker.MagicMock()
    backend._storage_collection = mock_collection
    return backend, mock_collection


@pytest.mark.parametrize("data", [None, "text", 0, [b"value"], {"raw": b"value"}])
def test_mongodb_store_rejects_nonbinary_values_before_replacement(mocker, data):
    backend, collection = _storage_backend(mocker)
    with pytest.raises(TypeError, match="^data must be bytes$"):
        backend.store("key", data=data)
    collection.replace_one.assert_not_called()


def test_mongodb_store_preserves_empty_bytes_and_bson_binary(mocker):
    from bson.binary import Binary

    backend, collection = _storage_backend(mocker)
    for data in (b"", Binary(b"payload", subtype=128)):
        backend.store("key", data=data)
        sent = collection.replace_one.call_args.args[1]["data"]
        if type(data) is Binary:
            assert sent is not data
            assert sent == Binary(b"payload", subtype=128)
        else:
            assert sent is data


class TestMongoDBExpiredReapDiagnostics:
    @pytest.mark.parametrize(
        "diagnostic_error",
        [
            RuntimeError("warning handler failed"),
            KeyboardInterrupt("warning handler interrupted"),
            SystemExit("warning handler exited"),
        ],
    )
    def test_expired_reap_failure_keeps_absent_result_when_warning_fails(
        self, mocker, diagnostic_error
    ):
        """A caught cleanup failure's warning cannot override logical expiry."""
        from pymongo.errors import PyMongoError

        backend, collection = _storage_backend(mocker)
        expired_at = datetime.now(tz=UTC) - timedelta(seconds=60)
        collection.find_one.return_value = {
            "key": "expired-key",
            "data": b"stale",
            "expireAt": expired_at,
        }
        collection.delete_one.side_effect = PyMongoError("cleanup unavailable")
        warning = mocker.patch(
            "scrapy_extension.backends.mongodb.logger.warning",
            side_effect=diagnostic_error,
        )

        assert backend.retrieve("expired-key") is None

        _assert_conditional_reap(collection, "expired-key", expired_at)
        warning.assert_called_once()

    @pytest.mark.parametrize(
        "control_error",
        [KeyboardInterrupt("delete interrupted"), SystemExit("delete exited")],
    )
    def test_expired_reap_preserves_direct_delete_control_error(
        self, mocker, control_error
    ):
        """Only the caught PyMongo failure is best-effort; SDK controls propagate."""
        backend, collection = _storage_backend(mocker)
        expired_at = datetime.now(tz=UTC) - timedelta(seconds=60)
        collection.find_one.return_value = {
            "key": "expired-key",
            "data": b"stale",
            "expireAt": expired_at,
        }
        collection.delete_one.side_effect = control_error

        with pytest.raises(type(control_error)) as exc_info:
            backend.retrieve("expired-key")

        assert exc_info.value is control_error


class TestMongoDBStorageErrorContract:
    def test_retrieve_connection_error_raises_storage_error(self, mocker):
        from pymongo.errors import AutoReconnect

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.find_one.side_effect = AutoReconnect("connection lost")

        with pytest.raises(StorageError) as exc_info:
            backend.retrieve("key1")
        assert exc_info.value.operation == "retrieve"
        assert exc_info.value.key is None
        assert exc_info.value.__cause__ is None

    def test_store_pymongo_error_raises_storage_error(self, mocker):
        from pymongo.errors import PyMongoError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.replace_one.side_effect = PyMongoError("write failed")

        with pytest.raises(StorageError) as exc_info:
            backend.store("key1", b"data")
        assert exc_info.value.operation == "store"
        assert exc_info.value.key is None

    def test_delete_pymongo_error_raises_storage_error(self, mocker):
        from pymongo.errors import PyMongoError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.delete_one.side_effect = PyMongoError("delete failed")

        with pytest.raises(StorageError):
            backend.delete("key1")

    def test_exists_pymongo_error_raises_storage_error(self, mocker):
        from pymongo.errors import PyMongoError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.find_one.side_effect = PyMongoError("exists failed")

        with pytest.raises(StorageError):
            backend.exists("key1")

    def test_ttl_pymongo_error_raises_storage_error(self, mocker):
        from pymongo.errors import PyMongoError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.find_one.side_effect = PyMongoError("ttl failed")

        with pytest.raises(StorageError):
            backend.ttl("key1")

    def test_clear_storage_pymongo_error_raises_storage_error(self, mocker):
        from pymongo.errors import PyMongoError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.delete_many.side_effect = PyMongoError("clear failed")

        with pytest.raises(StorageError):
            backend.clear_storage()

    def test_storage_error_is_backend_error_subclass(self, mocker):
        """``except BackendError`` must catch storage-path failures."""
        from pymongo.errors import PyMongoError

        from scrapy_extension.exceptions.base import BackendError

        backend, mock_collection = _storage_backend(mocker)
        mock_collection.replace_one.side_effect = PyMongoError("write failed")

        with pytest.raises(BackendError):
            backend.store("key1", b"data")

    def test_retrieve_missing_still_returns_none(self, mocker):
        """Retrieve-missing is NOT an error — find_one returns None → return None."""
        backend, mock_collection = _storage_backend(mocker)
        mock_collection.find_one.return_value = None
        assert backend.retrieve("missing_key") is None


# ---------------------------------------------------------------------------
# R14-G: not-connected guards across all 3 collections.
#
# ``MongoDBBackend`` enforces a connect-before-use contract two ways:
#   1. ``_assert_connected()`` — raises if ANY of the 3 collections is None;
#   2. per-collection ``if self._<x>_collection is None: raise`` guards that
#      run AFTER ``_assert_connected()`` on every public op (defensive belt-
#      and-suspenders against a race that nulled a collection between the
#      assertion and the call).
#
# Both layers are the primary corruption-prevention contract and were entirely
# untested. These tests pin both:
#   - ``test_*_raises_when_disconnected`` — the natural disconnect path
#     (``disconnect()`` nulls all collections) → ``_assert_connected`` raises.
#   - ``test_*_per_collection_guard_fires`` — null ONLY the relevant collection
#     and stub ``_assert_connected`` so the per-collection guard is reached.
# ---------------------------------------------------------------------------


class TestMongoDBNotConnectedGuards:
    """Direct operations retain a redacted terminal exception when disconnected."""

    def _connected(self, mocker):
        """Return a connected backend (MongoClient mocked)."""
        config = MongoDBSettings()
        backend = MongoDBBackend(config)
        mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
        backend.connect()
        return backend

    # -- natural disconnect path: _assert_connected raises -------------------

    def test_push_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(QueueError):
            backend.push("q", b"x")

    def test_pop_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(QueueError):
            backend.pop("q")

    def test_queue_len_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(QueueError):
            backend.queue_len("q")

    def test_clear_queue_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(QueueError):
            backend.clear_queue("q")

    def test_add_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.add("s", b"x")

    def test_remove_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.remove("s", b"x")

    def test_contains_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.contains("s", b"x")

    def test_set_len_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.set_len("s")

    def test_clear_set_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.clear_set("s")

    def test_store_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.store("k", b"v")

    def test_retrieve_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.retrieve("k")

    def test_delete_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.delete("k")

    def test_exists_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.exists("k")

    def test_ttl_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.ttl("k")

    def test_clear_storage_raises_when_disconnected(self, mocker):
        backend = self._connected(mocker)
        backend.disconnect()
        with pytest.raises(BackendConnectionError):
            backend.clear_storage()

    # -- per-collection defensive guards (bypass _assert_connected) ----------
    # These pin the ``if self._<x>_collection is None`` branches that sit AFTER
    # ``_assert_connected()``. To reach them we null ONLY the relevant collection
    # (so ``_assert_connected`` would raise first) and stub the assertion to a
    # no-op so the per-collection guard is the one that fires.

    def test_push_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._queue_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(QueueError) as exc:
            backend.push("q", b"x")
        assert exc.value.operation == "push"
        assert exc.value.queue_name is None

    def test_pop_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._queue_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(QueueError) as exc:
            backend.pop("q")
        assert exc.value.operation == "pop"
        assert exc.value.queue_name is None

    def test_add_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._set_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.add("s", b"x")
        assert exc.value.backend_type == "mongodb"

    def test_contains_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._set_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.contains("s", b"x")
        assert exc.value.backend_type == "mongodb"

    def test_store_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.store("k", b"v")
        assert exc.value.backend_type == "mongodb"

    def test_retrieve_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.retrieve("k")
        assert exc.value.backend_type == "mongodb"

    # -- remaining per-collection guards (queue_len / clear_queue / set_remove /
    #    set_len / clear_set / delete / exists / ttl / clear_storage) -----------
    # Each pins the ``if self._<x>_collection is None`` branch that sits AFTER
    # ``_assert_connected()``; reached by stubbing the assertion to a no-op.

    def test_queue_len_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._queue_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(QueueError) as exc:
            backend.queue_len("q")
        assert exc.value.operation == "queue_len"
        assert exc.value.queue_name is None

    def test_clear_queue_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._queue_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(QueueError) as exc:
            backend.clear_queue("q")
        assert exc.value.operation == "clear_queue"
        assert exc.value.queue_name is None

    def test_set_remove_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._set_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.remove("s", b"x")
        assert exc.value.backend_type == "mongodb"

    def test_set_len_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._set_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.set_len("s")
        assert exc.value.backend_type == "mongodb"

    def test_clear_set_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._set_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.clear_set("s")
        assert exc.value.backend_type == "mongodb"

    def test_clear_set_wraps_pymongo_error(self, mocker):
        """R-rclears-mongo: a PyMongoError during clear_set is wrapped as
        BackendConnectionError (parity with add R-dupe-1 #38 + redis clear_set #71),
        not leaked raw."""
        from pymongo.errors import PyMongoError

        backend = self._connected(mocker)
        backend._set_collection.delete_many.side_effect = PyMongoError("delete boom")
        with pytest.raises(BackendConnectionError) as exc_info:
            backend.clear_set("s")
        assert exc_info.value.backend_type == "mongodb"
        assert str(exc_info.value) == "MongoDB set clear failed."
        assert exc_info.value.__cause__ is None

    def test_delete_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.delete("k")
        assert exc.value.backend_type == "mongodb"

    def test_exists_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.exists("k")
        assert exc.value.backend_type == "mongodb"

    def test_ttl_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.ttl("k")
        assert exc.value.backend_type == "mongodb"

    def test_clear_storage_per_collection_guard_fires(self, mocker):
        backend = self._connected(mocker)
        backend._storage_collection = None
        mocker.patch.object(backend, "_assert_connected", return_value=None)
        with pytest.raises(BackendConnectionError) as exc:
            backend.clear_storage()
        assert exc.value.backend_type == "mongodb"


def test_mongodb_invalid_queue_name_rejected_before_backend_call():
    """R-mongo-validate: invalid queue names raise ValueError before any backend
    interaction — parity with Redis (which validates in all methods). Defense-in-
    depth vs NoSQL operator-injection (``$ne``/``$gt``) via a special-char name.
    Validation fires before ``_assert_connected`` so this needs no connection.
    """
    backend = MongoDBBackend(MongoDBSettings())
    with pytest.raises(ValueError, match="queue_name"):
        backend.push("bad queue name!", b"x")  # space + ! are outside KEY_NAME_PATTERN


def test_mongodb_invalid_set_name_rejected_before_backend_call():
    """R-mongo-validate: set methods also validate (parity with Redis)."""
    backend = MongoDBBackend(MongoDBSettings())
    with pytest.raises(ValueError, match="set_name"):
        backend.add("bad/set", b"x")  # slash is outside KEY_NAME_PATTERN


@pytest.mark.parametrize("method", ["add", "contains", "remove"])
@pytest.mark.parametrize("item", ["text", None, bytearray(b"x"), memoryview(b"x")])
def test_mongodb_invalid_member_rejected_before_connection_check(mocker, method, item):
    backend = MongoDBBackend(MongoDBSettings())
    lease = mocker.spy(backend, "_lease_generation")

    with pytest.raises(TypeError, match="^item must be bytes$"):
        getattr(backend, method)("seen", item=item)

    lease.assert_not_called()


def test_mongodb_invalid_storage_key_rejected_before_backend_call():
    """R-mongo-validate: storage methods also validate (parity with Redis)."""
    backend = MongoDBBackend(MongoDBSettings())
    with pytest.raises(ValueError, match="key"):
        backend.store("bad key", b"x")  # space is outside KEY_NAME_PATTERN


def test_mongodb_clear_storage_invalid_prefix_rejected():
    """R-mongo-validate: clear_storage validates a provided prefix (None still
    clears all — the optional-prefix contract is preserved)."""
    backend = MongoDBBackend(MongoDBSettings())
    with pytest.raises(ValueError, match="prefix"):
        backend.clear_storage("bad prefix!")  # space + ! outside KEY_NAME_PATTERN


def test_mongodb_valid_names_pass_validation(mocker):
    """R-mongo-validate guard: pattern-valid names (alnum, dots, underscores,
    hyphens, colons) are NOT rejected — the default queue/storage naming
    (``scheduler:queue``, ``k1``, ``prefix:spider``) keeps working."""
    backend = MongoDBBackend(MongoDBSettings())
    mocker.patch.object(backend, "_assert_connected", return_value=None)
    backend._queue_collection = mocker.MagicMock()
    backend._set_collection = mocker.MagicMock()
    backend._storage_collection = mocker.MagicMock()
    backend._queue_collection.count_documents.return_value = 0
    backend._set_collection.count_documents.return_value = 0
    backend._storage_collection.find_one.return_value = None
    # None of these should raise ValueError.
    backend.queue_len("scheduler:queue")
    backend.set_len("dedup:spider.name")
    backend.exists("items:a-b_c.1")


def test_mongodb_pop_collection_none_between_guard_and_use_is_not_attribute_error(
    mocker,
):
    """R132 Finding B: a concurrent ``_discard_client()`` landing between the
    ``_queue_collection`` None-guard and the call site must not surface a raw
    ``AttributeError`` (mirrors the rocketmq TOCTOU convention).

    A class-level PropertyMock shadows the instance attribute so every read is
    programmable: successive reads return [stub, stub, None]. ``_assert_connected()``
    consumes the first read, the None-guard passes on the second, and the use
    site reads None — i.e. a concurrent discard landed in the check-to-use
    window. The call must not raise AttributeError; a typed
    QueueError/BackendConnectionError or clean success are all acceptable."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    stub_collection = mocker.MagicMock()
    stub_collection.find_one_and_delete.return_value = None

    mock_property = mocker.patch.object(
        MongoDBBackend, "_queue_collection", new_callable=PropertyMock, create=True
    )
    mock_property.side_effect = [stub_collection, stub_collection, None]
    try:
        backend.pop("test_queue")
    except AttributeError:
        pytest.fail(
            "pop surfaced a raw AttributeError when a concurrent disconnect "
            "landed between the None-guard and the call site"
        )
    except (QueueError, BackendConnectionError):
        pass  # Typed degradation is acceptable.
    stub_collection.find_one_and_delete.assert_called_once()


def test_mongodb_add_collection_none_between_guard_and_use_is_not_attribute_error(
    mocker,
):
    """R132 Finding B sibling: same simulated discard window for a set op on
    ``_set_collection`` — the None-guard read returns the stub, the use-site
    read returns None. ``add`` must not raise a raw ``AttributeError``."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    stub_collection = mocker.MagicMock()
    stub_collection.insert_one.return_value = mocker.MagicMock()

    mock_property = mocker.patch.object(
        MongoDBBackend, "_set_collection", new_callable=PropertyMock, create=True
    )
    mock_property.side_effect = [stub_collection, stub_collection, None]
    try:
        backend.add("test_set", b"item")
    except AttributeError:
        pytest.fail(
            "add surfaced a raw AttributeError when a concurrent disconnect "
            "landed between the None-guard and the call site"
        )
    except (BackendConnectionError, QueueError):
        pass  # Typed degradation is acceptable.
    stub_collection.insert_one.assert_called_once()


def test_mongodb_store_collection_none_between_guard_and_use_is_not_attribute_error(
    mocker,
):
    """R132 Finding B sibling: same simulated discard window for a storage op
    on ``_storage_collection`` — the None-guard read returns the stub, the
    use-site read returns None. ``store`` must not raise a raw
    ``AttributeError``."""
    config = MongoDBSettings()
    backend = MongoDBBackend(config)
    mocker.patch("scrapy_extension.backends.mongodb.MongoClient")
    backend.connect()
    stub_collection = mocker.MagicMock()

    mock_property = mocker.patch.object(
        MongoDBBackend, "_storage_collection", new_callable=PropertyMock, create=True
    )
    mock_property.side_effect = [stub_collection, stub_collection, None]
    try:
        backend.store("test_key", b"data")
    except AttributeError:
        pytest.fail(
            "store surfaced a raw AttributeError when a concurrent disconnect "
            "landed between the None-guard and the call site"
        )
    except (BackendConnectionError, StorageError):
        pass  # Typed degradation is acceptable.
    stub_collection.replace_one.assert_called_once()
