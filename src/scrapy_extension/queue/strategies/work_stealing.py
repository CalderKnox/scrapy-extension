"""Work-stealing queue strategy — pop-side load balancing across workers (subsystem ②).

In multi-worker Scrapy deployments, push-side fairness (RoundRobin) doesn't
help when arrival is uneven — workers that finish early sit idle while peers
have backlog. This strategy implements **pop-side load balancing**: each
worker owns a stable, backend-portable physical queue; ``push`` writes to
the local worker's queue; ``pop`` checks own first, then **steals** from peer
queues (round-robin, short timeout each) when own is empty.

Worker IDs are explicit in v1 (``worker_id`` + ``peer_ids`` config). A future
v2 may use a StorageBackend heartbeat registry for dynamic peer discovery.

Both pop methods share one timeout starting before backend lookup:
1. Non-blocking check of own queue (``timeout=0``). Hit → return.
2. Round-robin steal across ``peer_ids``. Each probe is capped by
   ``steal_timeout`` and the caller's remaining total timeout; ``timeout=0``
   keeps every probe non-blocking. Hit → return + advance ``_steal_idx`` past
   the stolen peer. If the deadline cuts a scan short, the next scan starts
   at the first unprobed peer.
3. If all empty and budget remains: one blocking pop on the own queue using
   only that remaining budget. If empty, rescan own and peers once without
   waiting for either the steal lock or deliveries.

All payload state lives backend-side. The in-process steal cursor is only a
fairness hint, so resetting it on restart cannot lose or duplicate a message;
``snapshot`` remains ``None`` and ``restore`` remains a no-op.
"""

from __future__ import annotations

__all__ = [
    "DEFAULT_STEAL_TIMEOUT",
    "MAX_STEAL_PEERS",
    "WorkStealingQueueStrategy",
]

import logging
import threading
import time
import uuid
from typing import TYPE_CHECKING

from scrapy_extension.core.types import validate_key_name as _validate_key_name
from scrapy_extension.queue.strategies._names import (
    CURRENT_FANOUT_NAME_GENERATION,
    ensure_fanout_backend_supported,
    physical_strategy_queue_name,
)
from scrapy_extension.queue.strategies.base import (
    QueueStrategy,
    _PreparedQueuePush,
    _safe_type_name,
    normalize_queue_timeout,
)

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from collections.abc import Callable

    from scrapy_extension.backends.connectors import ConnectionManager

_Delivery = tuple[bytes | None, object | None]

#: Default per-peer steal-pop timeout (50ms — cheap probe).
DEFAULT_STEAL_TIMEOUT: float = 0.05
#: Hard cap on peer fan-out (every pop/depth query performs per-peer RPCs).
MAX_STEAL_PEERS: int = 256
#: Hard cap on iterated ``peer_ids`` entries so an unbounded duplicate stream
#: cannot spin forever while deduplicating into a bounded peer set.
_MAX_STEAL_PEER_INPUT: int = MAX_STEAL_PEERS * 4


class WorkStealingQueueStrategy(QueueStrategy):
    """Pop-side load balancing via cross-queue stealing.

    Attributes:
        _worker_id: Own worker identifier (own queue suffix).
        _peer_ids: Peer worker IDs to steal from when own queue is empty.
        _steal_timeout: Per-peer pop timeout during the steal phase.
        _steal_idx: Round-robin cursor into ``_peer_ids``.
    """

    def __init__(
        self,
        connection_manager: ConnectionManager,
        *,
        worker_id: str | None = None,
        peer_ids: tuple[str, ...] = (),
        steal_timeout: float = DEFAULT_STEAL_TIMEOUT,
        name_generation: str = CURRENT_FANOUT_NAME_GENERATION,
    ) -> None:
        """Initialize the work-stealing strategy.

        Args:
            connection_manager: Connection manager providing the QueueBackend.
            worker_id: Own worker identifier. ``None`` → auto-generated UUID4 hex
                (one fresh ID per strategy instance).
            peer_ids: Peer worker IDs to steal from. Empty tuple = no stealing
                (strategy degenerates to per-worker queue with blocking fallback).
            steal_timeout: Per-peer pop timeout during the steal phase (default
                50ms). Keeps steal probes cheap; raise for slow backends.

        Raises:
            ValueError: If worker/peer IDs are invalid, the peer count is too high,
                ``steal_timeout`` is not finite and non-negative, or
                ``name_generation`` is not ``v2`` or ``legacy_v1``.
        """
        super().__init__(connection_manager)
        ensure_fanout_backend_supported(connection_manager, strategy="work_stealing")
        steal_timeout_invalid = False
        try:
            normalized_steal_timeout = normalize_queue_timeout(steal_timeout)
        except ValueError:
            steal_timeout_invalid = True
            normalized_steal_timeout = 0.0
        if steal_timeout_invalid:
            type_name = _safe_type_name(steal_timeout)
            steal_timeout = 0.0
            raise ValueError(
                f"steal_timeout must be finite and >= 0, got <{type_name}>"
            )
        if worker_id is not None and (type(worker_id) is not str or not worker_id):
            type_name = _safe_type_name(worker_id)
            worker_id = ""
            raise ValueError(
                f"worker_id must be a non-empty string or None, got <{type_name}>"
            )
        if worker_id is not None:
            try:
                _validate_key_name(worker_id, "worker_id")
            except BaseException:
                worker_id = ""
                raise
        if type(name_generation) is not str or name_generation not in {
            "v2",
            "legacy_v1",
        }:
            name_generation = ""
            raise ValueError("name_generation must be 'v2' or 'legacy_v1'")
        self._name_generation = name_generation
        self._worker_id = worker_id if worker_id is not None else uuid.uuid4().hex
        if worker_id is None:
            # #31: a restart without a stable SCRAPY_QUEUE_WORKER_ID generates a NEW
            # id → new own-queue name → the previous own-queue's items are stranded
            # (queue_len reports 0, no cleanup). Warn so operators set a sticky id.
            # The generated identity is already committed. This advisory cannot
            # change constructor success or mask validation that follows.
            try:
                logger.warning(
                    "WorkStealingQueueStrategy auto-generated worker_id %r. A restart "
                    "without a stable SCRAPY_QUEUE_WORKER_ID strands the previous "
                    "own-queue's items. Set SCRAPY_QUEUE_WORKER_ID for production "
                    "multi-worker deployments.",
                    self._worker_id,
                )
            except BaseException:
                pass
        if isinstance(peer_ids, (str, bytes)):
            peer_ids = ()
            raise ValueError("peer_ids must be an iterable of non-empty strings")
        peer_iterator_failed = False
        try:
            peer_iterator = iter(peer_ids)
        except Exception:
            peer_iterator_failed = True
            peer_iterator = None
        if peer_iterator_failed:
            peer_ids = ()
            raise ValueError("peer_ids must be an iterable of non-empty strings")
        assert peer_iterator is not None
        normalized_peers: list[str] = []
        seen_peers = {self._worker_id}
        examined_peers = 0
        peer: object = None
        peer_iteration_failed = False
        try:
            for peer in peer_iterator:
                examined_peers += 1
                if examined_peers > _MAX_STEAL_PEER_INPUT:
                    raise ValueError(
                        f"peer_ids must contain at most {MAX_STEAL_PEERS} peers"
                    )
                if type(peer) is not str or not peer:
                    type_name = _safe_type_name(peer)
                    peer = None
                    raise ValueError(
                        "peer_ids must contain only non-empty strings, "
                        f"got <{type_name}>"
                    )
                try:
                    _validate_key_name(peer, "peer_id")
                except BaseException:
                    peer = None
                    raise
                if peer in seen_peers:
                    continue
                seen_peers.add(peer)
                normalized_peers.append(peer)
                if len(normalized_peers) > MAX_STEAL_PEERS:
                    raise ValueError(
                        f"peer_ids must contain at most {MAX_STEAL_PEERS} peers"
                    )
        except ValueError:
            peer_ids = ()
            normalized_peers.clear()
            peer = None
            raise
        except Exception:
            peer_iteration_failed = True
        if peer_iteration_failed:
            peer_ids = ()
            normalized_peers.clear()
            peer = None
            raise ValueError("peer_ids must contain only non-empty strings")
        self._peer_ids = tuple(normalized_peers)
        self._steal_timeout = normalized_steal_timeout
        self._steal_idx = 0
        self._steal_lock = threading.Lock()
        # Per-(queue, worker) physical-name memo (P1-6/F6): name inputs are
        # immutable per instance (name generation fixed at construction,
        # backend type per manager), so the steal scans — up to
        # MAX_STEAL_PEERS probes per empty pop — stop paying a fresh digest
        # per probe. Bounded by distinct (queue, worker) pairs in the crawl.
        self._physical_names: dict[tuple[str, str], str] = {}

    @staticmethod
    def _require_queue_name(queue_name: object) -> None:
        if type(queue_name) is not str:
            type_name = _safe_type_name(queue_name)
            queue_name = ""
            raise ValueError(f"queue_name must be a string, got <{type_name}>")

    def _own_queue(self, queue_name: str) -> str:
        return self._worker_queue(queue_name, self._worker_id)

    def _worker_queue(self, queue_name: str, worker_id: str) -> str:
        """Return the physical name for one worker's queue.

        The default is the versioned ``v2`` digest; the old colon layout
        ``{queue_name}:{worker_id}`` is produced only under the explicit
        ``legacy_v1`` generation (``SCRAPY_QUEUE_NAME_GENERATION``) — a
        quiescent drain mode that is never dual-read, not a
        backlog-compatible default. Memoized per (queue, worker).
        """
        self._require_queue_name(queue_name)
        if type(worker_id) is not str:
            type_name = _safe_type_name(worker_id)
            worker_id = ""
            raise ValueError(f"worker_id must be a string, got <{type_name}>")
        key = (queue_name, worker_id)
        cached = self._physical_names.get(key)
        if cached is not None:
            return cached
        name = physical_strategy_queue_name(
            self._connection_manager,
            queue_name=queue_name,
            namespace="worker",
            discriminator=worker_id,
            legacy_name=f"{queue_name}:{worker_id}",
            name_generation=self._name_generation,
        )
        self._physical_names[key] = name
        return name

    @staticmethod
    def _remaining_timeout(deadline: float | None) -> float:
        if deadline is None:
            return 0.0
        return max(0.0, deadline - time.monotonic())

    def _acquire_steal_lock(self, deadline: float | None) -> bool:
        """Acquire the steal cursor lock without overshooting ``deadline``.

        The lock remains held across peer backend probes because concurrent
        steal scans must serialize: they share the round-robin cursor, and a
        second scanner cannot issue a peer probe while the first is in flight.
        The first scan can wait for the lock only within the caller's budget.
        A zero-timeout pop and the final rescan skip contended peers.
        """
        if self._steal_lock.acquire(blocking=False):
            return True
        if deadline is None:
            return False
        remaining = self._remaining_timeout(deadline)
        if remaining <= 0:
            return False
        try:
            return self._steal_lock.acquire(timeout=remaining)
        except OverflowError:
            # Platform lock waits cannot represent enormous finite timeouts;
            # the requested wait is effectively indefinite, matching the
            # blocking fallback's own timeout contract.
            self._steal_lock.acquire()
            return True

    def is_push_durable(self, *, delay: float, source: str) -> bool:
        """Report that each worker queue is backed by durable queue storage."""
        del delay, source
        return True

    def _prepare_push(
        self,
        queue_name: str,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> _PreparedQueuePush:
        """Freeze this worker's physical queue before request serialization."""
        del delay, source
        return self._prepare_backend_push(
            self._own_queue(queue_name),
            priority=priority,
        )

    def push(
        self,
        queue_name: str,
        item: bytes,
        *,
        priority: float = 0.0,
        delay: float = 0.0,
        source: str = "default",
    ) -> None:
        """Push to the local worker's own queue.

        Args:
            queue_name: The logical queue name.
            item: Serialized item bytes.
            priority: Priority passed through to the backend.
            delay: Ignored (work-stealing is not a delay queue).
            source: Ignored (work-stealing routes by worker_id, not source).
        """
        del delay, source
        self._require_queue_name(queue_name)
        self._connection_manager.get_queue_backend().push(
            self._own_queue(queue_name), item, priority
        )

    def pop(self, queue_name: str, timeout: float = 0.0) -> bytes | None:
        """Check own queue first, then steal from peers within one timeout."""
        return self._pop_with_stealing(queue_name, timeout, with_ack=False)[0]

    def pop_with_ack(self, queue_name: str, timeout: float = 0.0) -> _Delivery:
        """Keep the delivery token bound to the issuing backend and worker queue."""
        return self._pop_with_stealing(queue_name, timeout, with_ack=True)

    def _pop_with_stealing(
        self, queue_name: str, timeout: float, *, with_ack: bool
    ) -> _Delivery:
        timeout = normalize_queue_timeout(timeout)
        self._require_queue_name(queue_name)
        deadline = time.monotonic() + timeout if timeout > 0 else None
        backend = self._connection_manager.get_queue_backend()
        own = self._own_queue(queue_name)

        def poll(physical: str, wait: float) -> _Delivery:
            if with_ack:
                return self._pop_backend_instance_with_ack(backend, physical, wait)
            return backend.pop(physical, wait), None

        data, token = self._scan(queue_name, own, poll, deadline)
        if data is not None or token is not None:
            return data, token
        remaining = self._remaining_timeout(deadline)
        if remaining <= 0.0:
            return None, None
        data, token = poll(own, remaining)
        if data is not None or token is not None:
            return data, token
        # A peer may have received work during the own-queue wait. Even if
        # the driver returned early, the rescan must not wait on the cursor.
        return self._scan(queue_name, own, poll, deadline=None)

    def _scan(
        self,
        queue_name: str,
        own: str,
        poll: Callable[[str, float], _Delivery],
        deadline: float | None,
    ) -> _Delivery:
        """Check own without the lock; serialize only the round-robin peer scan."""
        data, token = poll(own, 0.0)
        if data is not None or token is not None:
            return data, token
        n_peers = len(self._peer_ids)
        if not n_peers or not self._acquire_steal_lock(deadline):
            return None, None
        try:
            for offset in range(n_peers):
                idx = (self._steal_idx + offset) % n_peers
                remaining = self._remaining_timeout(deadline)
                if deadline is not None and remaining <= 0.0:
                    # Resume at the first unprobed peer on the next call.
                    self._steal_idx = idx
                    break
                peer = self._worker_queue(queue_name, self._peer_ids[idx])
                data, token = poll(peer, min(self._steal_timeout, remaining))
                # A token-only tombstone is a successful steal, not an empty poll.
                if data is not None or token is not None:
                    self._steal_idx = (idx + 1) % n_peers
                    return data, token
        finally:
            self._steal_lock.release()
        return None, None

    def queue_len(self, queue_name: str) -> int:
        """Return backlog across every queue this worker is able to consume."""
        self._require_queue_name(queue_name)
        qb = self._connection_manager.get_queue_backend()
        return sum(
            qb.queue_len(self._worker_queue(queue_name, worker_id))
            for worker_id in (self._worker_id, *self._peer_ids)
        )

    def clear(self, queue_name: str) -> None:
        """Clear own queue only (peer queues belong to other workers)."""
        self._require_queue_name(queue_name)
        self._connection_manager.get_queue_backend().clear_queue(
            self._own_queue(queue_name)
        )
