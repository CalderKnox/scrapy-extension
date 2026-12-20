"""Fail-closed contracts for topology inputs that do not match the mode."""

from __future__ import annotations

import pytest

from scrapy_extension.backends.elasticsearch import ElasticSearchBackend
from scrapy_extension.backends.kafka import KafkaBackend
from scrapy_extension.backends.mongodb import MongoDBBackend
from scrapy_extension.exceptions import ConfigurationError
from scrapy_extension.settings import (
    ElasticSearchMode,
    ElasticSearchSettings,
    KafkaMode,
    KafkaSettings,
    MongoDBMode,
    MongoDBSettings,
)
from scrapy_extension.settings.mongodb import validate_mongodb_transport_security


@pytest.mark.parametrize(
    ("mode", "kwargs", "setting_name", "message"),
    [
        (
            KafkaMode.STANDALONE,
            {"cluster_brokers": ["localhost:9092"]},
            "cluster_brokers",
            "Kafka cluster_brokers requires mode='cluster'.",
        ),
        (
            KafkaMode.CONFLUENT,
            {
                "cluster_brokers": ["localhost:9092"],
                "confluent_api_key": "key",
                "confluent_api_secret": "secret",
                "confluent_bootstrap_servers": "pkc.example:9092",
            },
            "cluster_brokers",
            "Kafka cluster_brokers requires mode='cluster'.",
        ),
        (
            KafkaMode.STANDALONE,
            {"confluent_bootstrap_servers": "pkc.example:9092"},
            "confluent_bootstrap_servers",
            "Kafka confluent_bootstrap_servers requires mode='confluent'.",
        ),
        (
            KafkaMode.CLUSTER,
            {
                "cluster_brokers": ["localhost:9092"],
                "confluent_bootstrap_servers": "pkc.example:9092",
            },
            "confluent_bootstrap_servers",
            "Kafka confluent_bootstrap_servers requires mode='confluent'.",
        ),
    ],
)
def test_kafka_rejects_topology_settings_ignored_by_the_selected_mode(
    mode: KafkaMode,
    kwargs: dict[str, object],
    setting_name: str,
    message: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        KafkaSettings(mode=mode, **kwargs)  # type: ignore[arg-type]

    assert exc_info.value.setting_name == setting_name
    assert str(exc_info.value) == message


def test_kafka_accepts_mode_scoped_topology_settings() -> None:
    cluster = KafkaSettings(mode=KafkaMode.CLUSTER, cluster_brokers=["localhost:9092"])
    assert cluster.cluster_brokers == ["localhost:9092"]

    confluent = KafkaSettings(
        mode=KafkaMode.CONFLUENT,
        confluent_bootstrap_servers="pkc.example:9092",
        confluent_api_key="key",
        confluent_api_secret="secret",
    )
    assert confluent.confluent_bootstrap_servers == "pkc.example:9092"


def test_kafka_snapshot_revalidation_rejects_mutated_mode_topology() -> None:
    config = KafkaSettings(mode=KafkaMode.CLUSTER, cluster_brokers=["localhost:9092"])
    config.mode = KafkaMode.STANDALONE

    with pytest.raises(ConfigurationError) as exc_info:
        KafkaBackend(config)._capture_connection_snapshot()

    assert exc_info.value.setting_name == "cluster_brokers"


@pytest.mark.parametrize(
    ("mode", "kwargs", "setting_name", "message"),
    [
        (
            MongoDBMode.STANDALONE,
            {"replica_set_members": ["127.0.0.1:27017"]},
            "replica_set_members",
            "MongoDB replica_set_members require mode='replica_set'.",
        ),
        (
            MongoDBMode.SHARDED_CLUSTER,
            {"replica_set_members": ["127.0.0.1:27017"]},
            "replica_set_members",
            "MongoDB replica_set_members require mode='replica_set'.",
        ),
        (
            MongoDBMode.ATLAS,
            {
                "uri": "mongodb+srv://cluster0.example.net",
                "replica_set_members": ["127.0.0.1:27017"],
            },
            "replica_set_members",
            "MongoDB replica_set_members require mode='replica_set'.",
        ),
        (
            MongoDBMode.STANDALONE,
            {"replica_set_name": "rs0"},
            "replica_set_name",
            "MongoDB replica_set_name requires mode='replica_set'.",
        ),
        (
            MongoDBMode.SHARDED_CLUSTER,
            {"replica_set_name": "rs0"},
            "replica_set_name",
            "MongoDB replica_set_name requires mode='replica_set'.",
        ),
        (
            MongoDBMode.ATLAS,
            {
                "uri": "mongodb+srv://cluster0.example.net",
                "replica_set_name": "rs0",
            },
            "replica_set_name",
            "MongoDB replica_set_name requires mode='replica_set'.",
        ),
        (
            MongoDBMode.STANDALONE,
            {"mongos_routers": ["127.0.0.1:27017"]},
            "mongos_routers",
            "MongoDB mongos_routers require mode='sharded_cluster'.",
        ),
        (
            MongoDBMode.REPLICA_SET,
            {
                "replica_set_name": "rs0",
                "mongos_routers": ["127.0.0.1:27017"],
            },
            "mongos_routers",
            "MongoDB mongos_routers require mode='sharded_cluster'.",
        ),
        (
            MongoDBMode.ATLAS,
            {
                "uri": "mongodb+srv://cluster0.example.net",
                "mongos_routers": ["127.0.0.1:27017"],
            },
            "mongos_routers",
            "MongoDB mongos_routers require mode='sharded_cluster'.",
        ),
    ],
)
def test_mongodb_rejects_topology_settings_ignored_by_the_selected_mode(
    mode: MongoDBMode,
    kwargs: dict[str, object],
    setting_name: str,
    message: str,
) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBSettings(mode=mode, **kwargs)  # type: ignore[arg-type]

    assert exc_info.value.setting_name == setting_name
    assert str(exc_info.value) == message


def test_mongodb_transport_validator_also_rejects_off_mode_topology() -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        validate_mongodb_transport_security(
            mode=MongoDBMode.STANDALONE,
            uri="mongodb://localhost:27017",
            replica_set_members=["127.0.0.1:27017"],
            mongos_routers=[],
            tls_enabled=False,
            tls_allow_invalid_certificates=False,
            username=None,
            password=None,
            auth_mechanism=None,
        )

    assert exc_info.value.setting_name == "replica_set_members"


def test_mongodb_accepts_mode_scoped_topology_settings() -> None:
    replica = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_name="rs0",
        replica_set_members=["127.0.0.1:27017", "127.0.0.1:27018"],
    )
    assert replica.replica_set_members == ["127.0.0.1:27017", "127.0.0.1:27018"]

    sharded = MongoDBSettings(
        mode=MongoDBMode.SHARDED_CLUSTER,
        mongos_routers=["127.0.0.1:27017"],
    )
    assert sharded.mongos_routers == ["127.0.0.1:27017"]


def test_mongodb_snapshot_revalidation_rejects_mutated_replica_set_name() -> None:
    config = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_name="rs0",
    )
    config.mode = MongoDBMode.STANDALONE

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend(config)._capture_connection_snapshot()

    assert exc_info.value.setting_name == "replica_set_name"
    assert str(exc_info.value) == "MongoDB configuration is invalid."


def test_mongodb_snapshot_revalidation_rejects_mutated_mode_topology() -> None:
    config = MongoDBSettings(
        mode=MongoDBMode.REPLICA_SET,
        replica_set_name="rs0",
        replica_set_members=["127.0.0.1:27017"],
    )
    config.mode = MongoDBMode.STANDALONE

    with pytest.raises(ConfigurationError) as exc_info:
        MongoDBBackend(config)._capture_connection_snapshot()

    assert exc_info.value.setting_name == "replica_set_members"
    assert str(exc_info.value) == "MongoDB configuration is invalid."


@pytest.mark.parametrize("cloud_id", ["deployment:encoded", ""])
def test_elasticsearch_rejects_cloud_id_outside_cloud_mode(cloud_id: str) -> None:
    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchSettings(mode=ElasticSearchMode.STANDALONE, cloud_id=cloud_id)

    assert exc_info.value.setting_name == "cloud_id"
    assert str(exc_info.value) == "ElasticSearch cloud_id requires mode='cloud'."


def test_elasticsearch_snapshot_revalidation_rejects_mutated_cloud_id() -> None:
    config = ElasticSearchSettings()
    config.cloud_id = "deployment:encoded"

    with pytest.raises(ConfigurationError) as exc_info:
        ElasticSearchBackend(config)._capture_connection_snapshot()

    assert exc_info.value.setting_name == "cloud_id"
    assert "deployment:encoded" not in str(exc_info.value)
