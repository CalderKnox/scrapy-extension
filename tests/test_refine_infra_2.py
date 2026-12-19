"""Regression tests for backend infra helpers (round-2 refinement)."""

from __future__ import annotations

import math
import re
from threading import Event, Thread

import pytest

from scrapy_extension.backends._generation import GenerationLeaseGate
from scrapy_extension.backends._retry import _MAX_BACKOFF_S, compute_full_jitter_backoff
from scrapy_extension.backends.physical_naming import kafka_physical_topic_name
from scrapy_extension.settings import KafkaTopicNameGeneration


class TestRetryBackoffBounds:
    def test_large_attempt_never_overflows_and_stays_capped(self) -> None:
        """An unbounded attempt index must not raise from float conversion."""
        for attempt in (1024, 2000, 10**9, 10**30):
            value = compute_full_jitter_backoff(attempt, 1.0)
            assert math.isfinite(value)
            assert 0.0 <= value <= _MAX_BACKOFF_S

    @pytest.mark.parametrize("base_delay", [0.0, -1.0, float("nan")])
    def test_non_positive_or_nan_base_delay_returns_zero(
        self, base_delay: float
    ) -> None:
        """Jitter must stay non-negative and finite for degenerate inputs."""
        for attempt in (0, 3, 10**9):
            assert compute_full_jitter_backoff(attempt, base_delay) == 0.0

    def test_infinite_base_delay_is_still_capped(self) -> None:
        value = compute_full_jitter_backoff(4, float("inf"))
        assert math.isfinite(value)
        assert 0.0 <= value <= _MAX_BACKOFF_S


class TestGenerationGateDrainWakeup:
    def test_reentrant_drain_wakes_when_peer_lease_releases(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A reentrant drain waits for ``active_leases <= owned_by_caller``.

        Releasing a peer lease from 2 to 1 (the drainer's own lease still held)
        must wake the drainer; notifying only at zero deadlocks it permanently.
        """
        gate: GenerationLeaseGate[str] = GenerationLeaseGate()
        record = gate.publish("client")
        peer_inside = Event()
        release_peer = Event()
        wait_entered = Event()
        drain_returned = Event()
        finalized: list[str] = []
        errors: list[BaseException] = []

        def peer() -> None:
            try:
                with gate.lease("peer"):
                    peer_inside.set()
                    assert release_peer.wait(timeout=2.0)
            except BaseException as error:
                errors.append(error)

        peer_thread = Thread(target=peer, daemon=True)
        peer_thread.start()
        assert peer_inside.wait(timeout=2.0)

        original_wait = gate.condition.wait

        def observing_wait(*args: object, **kwargs: object) -> bool:
            wait_entered.set()
            return original_wait(*args, **kwargs)

        monkeypatch.setattr(gate.condition, "wait", observing_wait)

        def drainer() -> None:
            try:
                with gate.lease("owner"):
                    retired = gate.retire()
                    assert retired is record
                    assert (
                        gate.drain(retired, lambda: finalized.append("closed")) is None
                    )
                    # The finalizer must be deferred until the owner lease exits.
                    assert finalized == []
                    drain_returned.set()
            except BaseException as error:
                errors.append(error)

        owner_thread = Thread(target=drainer, daemon=True)
        owner_thread.start()
        assert wait_entered.wait(timeout=2.0)

        release_peer.set()
        peer_thread.join(timeout=2.0)
        assert not peer_thread.is_alive()

        assert drain_returned.wait(timeout=2.0), "reentrant drain was never woken"
        owner_thread.join(timeout=2.0)
        assert not owner_thread.is_alive()
        assert errors == []
        assert finalized == ["closed"]
        assert record.active_leases == 0


class TestKafkaPhysicalNamingSurrogates:
    def test_surrogate_identity_hashes_deterministically(self) -> None:
        """Lone surrogates cannot be a legacy topic, but must still map to v2."""
        logical = "spider-\ud800"
        auto = kafka_physical_topic_name(
            "scrapy-", logical, KafkaTopicNameGeneration.AUTO
        )
        v2 = kafka_physical_topic_name("scrapy-", logical, KafkaTopicNameGeneration.V2)
        assert auto == v2
        assert re.fullmatch(r"scrapyext-v2-[a-f0-9]{40}", auto)
        assert (
            kafka_physical_topic_name("scrapy-", logical, KafkaTopicNameGeneration.AUTO)
            == auto
        )

    def test_surrogate_identity_legacy_fails_with_documented_error(self) -> None:
        with pytest.raises(ValueError, match="legacy"):
            kafka_physical_topic_name(
                "scrapy-", "spider-\ud800", KafkaTopicNameGeneration.LEGACY_V1
            )
