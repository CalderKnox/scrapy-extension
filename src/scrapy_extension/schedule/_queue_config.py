"""Validated queue-component configuration passed to the queue/strategy seams.

Extracted from ``scheduler.py`` (pure move). This module must not log:
caplog/logger tests pin the ``scrapy_extension.schedule.scheduler``
logger name; if logging is ever needed here, reuse that historical name."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from scrapy_extension.core.types import validate_key_name as _validate_key_name
from scrapy_extension.exceptions import (
    ConfigurationError,
)
from scrapy_extension.monitor import (
    DEFAULT_BACKPRESSURE_THRESHOLD,
    DEFAULT_POP_RATE_WINDOW_S,
)
from scrapy_extension.queue.queue import (
    DEFAULT_QUEUE_MAX_ITEM_BYTES,
    BackendQueue,
)
from scrapy_extension.queue.snapshot import (
    DEFAULT_SNAPSHOT_CHUNK_BYTES,
    DEFAULT_SNAPSHOT_MAX_BYTES,
    MAX_SNAPSHOT_CHUNK_BYTES,
    MAX_SNAPSHOT_CHUNKS,
)
from scrapy_extension.queue.strategies._names import (
    CURRENT_FANOUT_NAME_GENERATION,
    LEGACY_FANOUT_NAME_GENERATION,
)
from scrapy_extension.queue.strategies.composite import (
    CompositePolicy,
    CompositePolicyError,
)
from scrapy_extension.utils._config import (
    _clean_error_boundary,
    get_bool_setting,
    parse_float_setting,
    parse_int_setting,
)
from scrapy_extension.utils.identity import (
    DEFAULT_QUEUE_KEY_TEMPLATE,
    project_name_from_settings,
    resolve_identity_template,
)
from scrapy_extension.utils.reactor import (
    DEFAULT_REACTOR_IO_TIMEOUT_S,
    MAX_REACTOR_IO_TIMEOUT_S,
)

if TYPE_CHECKING:
    from scrapy.settings import Settings


#: The chunk-count and per-chunk caps together bound the largest snapshot the
#: queue/snapshot layers can represent. A larger total cap would require a
#: chunk above ``MAX_SNAPSHOT_CHUNK_BYTES``; reject it at the source setting
#: instead of surfacing a contradictory chunk bound.
_MAX_SNAPSHOT_BYTES = MAX_SNAPSHOT_CHUNK_BYTES * MAX_SNAPSHOT_CHUNKS

_RING_BUFFER_FULL_POLICIES = ("reject", "drop_oldest", "block")


def _composite_policy(settings: Settings) -> CompositePolicy:
    from scrapy.settings import BaseSettings

    prefix = "SCRAPY_QUEUE_COMPOSITE_"
    group = settings.get(prefix + "GROUP", "global")
    order = settings.get(prefix + "ORDER", "fifo")
    weights = settings.get(prefix + "WEIGHTS", {})
    if type(weights) is BaseSettings:
        weights = dict(weights)
    aging = settings.get(prefix + "AGING_SECONDS")
    if aging is not None:
        aging = parse_float_setting(
            aging, prefix + "AGING_SECONDS", minimum=0.0, minimum_exclusive=True
        )
    try:
        return CompositePolicy(group, order, weights, aging)
    except CompositePolicyError as exc:
        raise ConfigurationError(
            str(exc),
            setting_name=exc.setting,
            setting_value=settings.get(exc.setting),
        ) from None


@dataclass(frozen=True, slots=True)
class _QueueComponentConfig:
    """Validated immutable values passed to the queue and strategy seams."""

    strategy_value: Any
    ring_buffer_full_policy: str
    queue_key_template: str | None = None
    queue_key: str | None = None
    project_name: str | None = None
    allow_cross_spider: bool = False
    legacy_body_format: str = "auto"
    strategy_type: Any | None = None
    composite_policy: CompositePolicy | None = None
    default_delay: float | None = None
    min_interval: float | None = None
    delay_max_held: int | None = None
    priority_levels: int | None = None
    wheel_size: int | None = None
    ticks_per_second: float | None = None
    steal_timeout: float | None = None
    capacity: int | None = None
    worker_id: str | None = None
    peer_ids: tuple[str, ...] = ()
    backpressure_pause_at: int | None = None
    backpressure_resume_at: int | None = None
    queue_depth_sample_every: int | None = None
    queue_max_item_bytes: int | None = None
    monitor_backpressure_threshold: int | None = None
    monitor_pop_rate_window_s: float | None = None
    queue_snapshot_owner: str | None = None
    queue_snapshot_max_bytes: int | None = None
    queue_snapshot_chunk_bytes: int | None = None
    reactor_io_timeout: float | None = None
    name_generation: str = CURRENT_FANOUT_NAME_GENERATION

    @classmethod
    @_clean_error_boundary
    def from_early_settings(
        cls,
        settings: Settings,
    ) -> _QueueComponentConfig:
        """Capture the strategy selector and validate the ring-buffer policy."""
        from scrapy_extension.queue.strategies.factory import QueueStrategyType
        from scrapy_extension.queue.strategies.ring_buffer import (
            DEFAULT_RING_BUFFER_FULL_POLICY,
        )

        strategy_value = settings.get(
            "SCRAPY_QUEUE_STRATEGY",
            QueueStrategyType.PASSTHROUGH.value,
        )
        ring_buffer_full_policy = settings.get(
            "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY",
            DEFAULT_RING_BUFFER_FULL_POLICY,
        )
        if type(ring_buffer_full_policy) is not str or (
            ring_buffer_full_policy not in _RING_BUFFER_FULL_POLICIES
        ):
            raise ConfigurationError(
                "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY must be one of "
                "'reject', 'drop_oldest', or 'block'.",
                setting_name="SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY",
                setting_value=ring_buffer_full_policy,
            )
        is_ring_buffer_strategy = (
            type(strategy_value) is QueueStrategyType
            and strategy_value is QueueStrategyType.RING_BUFFER
        ) or (
            type(strategy_value) is str
            and strategy_value == QueueStrategyType.RING_BUFFER.value
        )
        if is_ring_buffer_strategy and ring_buffer_full_policy == "block":
            raise ConfigurationError(
                "SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY='block' is unsafe with "
                "BackendScheduler: enqueue_request runs on Scrapy's reactor thread, "
                "so a full ring buffer would block the same thread that must drain it. "
                "Use 'reject' or 'drop_oldest'.",
                setting_name="SCRAPY_QUEUE_RING_BUFFER_FULL_POLICY",
                setting_value=ring_buffer_full_policy,
            )
        return cls(
            strategy_value=strategy_value,
            ring_buffer_full_policy=ring_buffer_full_policy,
        )

    @_clean_error_boundary
    def with_queue_key(
        self,
        settings: Settings,
        *,
        spider_name: str | None,
        project_name: str | None = None,
        queue_key_override: str | None = None,
    ) -> _QueueComponentConfig:
        """Validate and resolve the queue key at the original factory checkpoint.

        ``queue_key_override`` is used by composite owners such as
        :class:`BackendSpiderMixin`. It keeps validation and identity-placeholder
        handling in this one factory while allowing explicit legacy key overrides.
        """
        queue_key = (
            settings.get("SCRAPY_QUEUE_KEY", DEFAULT_QUEUE_KEY_TEMPLATE)
            if queue_key_override is None
            else queue_key_override
        )
        if type(queue_key) is not str:
            raise ConfigurationError(
                "SCRAPY_QUEUE_KEY must be a string.",
                setting_name="SCRAPY_QUEUE_KEY",
                setting_value=queue_key,
            )
        if spider_name is not None:
            spider_error: str | None = None
            try:
                _validate_key_name(spider_name, "spider.name")
            except ValueError as exc:
                spider_error = str(exc)
            if spider_error is not None:
                raise ConfigurationError(
                    spider_error,
                    setting_name="spider.name",
                    setting_value=spider_name,
                )
        if project_name is not None and type(project_name) is not str:
            raise ConfigurationError(
                "project_name must be a string.",
                setting_name="project_name",
                setting_value=project_name,
            )
        resolved_project_name = project_name or project_name_from_settings(settings)
        resolved_queue_key: str | None = None
        identity_error: str | None = None
        try:
            resolved_queue_key = resolve_identity_template(
                queue_key,
                spider_name=spider_name,
                project_name=resolved_project_name,
            )
        except ValueError as exc:
            identity_error = str(exc)
        if identity_error is not None:
            # A field value carrying ':' composes keys that collide across
            # (project, spider) pairs; reject it at the factory checkpoint.
            raise ConfigurationError(
                identity_error,
                setting_name="SCRAPY_QUEUE_KEY",
                setting_value=queue_key,
            )
        assert resolved_queue_key is not None
        key_validation_error: str | None = None
        try:
            _validate_key_name(
                resolved_queue_key.replace("{spider}", "spider").replace(
                    "{project}", "project"
                ),
                "SCRAPY_QUEUE_KEY",
            )
        except ValueError as exc:
            key_validation_error = str(exc)
        if key_validation_error is not None:
            raise ConfigurationError(
                key_validation_error,
                setting_name="SCRAPY_QUEUE_KEY",
                setting_value=queue_key,
            )
        body_format = settings.get("SCRAPY_QUEUE_LEGACY_BODY_FORMAT", "auto")
        if type(body_format) is not str or body_format not in (
            "auto",
            "utf8",
            "base64",
        ):
            raise ConfigurationError(
                "Expected auto, utf8 or base64.",
                setting_name="SCRAPY_QUEUE_LEGACY_BODY_FORMAT",
                setting_value=body_format,
            )
        return replace(
            self,
            legacy_body_format=body_format,
            queue_key_template=queue_key,
            queue_key=resolved_queue_key,
            project_name=resolved_project_name,
            allow_cross_spider=get_bool_setting(
                settings,
                "SCRAPY_QUEUE_ALLOW_CROSS_SPIDER",
            ),
        )

    @_clean_error_boundary
    def with_strategy_settings(self, settings: Settings) -> _QueueComponentConfig:
        """Parse strategy construction settings after the ack-concurrency gate."""
        from scrapy_extension.queue.strategies.factory import QueueStrategyType
        from scrapy_extension.queue.strategies.priority import (
            DEFAULT_PRIORITY_LEVELS,
            MAX_PRIORITY_LEVELS,
        )
        from scrapy_extension.queue.strategies.ring_buffer import (
            DEFAULT_RING_BUFFER_CAPACITY,
        )
        from scrapy_extension.queue.strategies.throttle import (
            THROTTLE_MAX_MIN_INTERVAL_S,
        )
        from scrapy_extension.queue.strategies.time_wheel import (
            DEFAULT_TICKS_PER_SECOND,
            DEFAULT_WHEEL_SIZE,
            MAX_WHEEL_SIZE,
        )
        from scrapy_extension.queue.strategies.work_stealing import (
            DEFAULT_STEAL_TIMEOUT,
        )

        strategy_value = self.strategy_value
        valid_strategy_values = tuple(member.value for member in QueueStrategyType)
        if type(strategy_value) is QueueStrategyType:
            strategy_type = strategy_value
        elif type(strategy_value) is str and strategy_value in valid_strategy_values:
            strategy_type = QueueStrategyType(strategy_value)
        else:
            valid = ", ".join(repr(value) for value in valid_strategy_values)
            # Static message: invalid strategy input is never echoed or
            # repr()'d, and no hostile comparison/hash hook is invoked.
            raise ConfigurationError(
                f"Invalid SCRAPY_QUEUE_STRATEGY. Valid: {valid}.",
                setting_name="SCRAPY_QUEUE_STRATEGY",
                setting_value=strategy_value,
            )
        default_delay = parse_float_setting(
            settings.get("SCRAPY_QUEUE_DELAY_DEFAULT", 0.0),
            "SCRAPY_QUEUE_DELAY_DEFAULT",
            minimum=0.0,
        )
        min_interval = parse_float_setting(
            settings.get("SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL", 0.0),
            "SCRAPY_QUEUE_THROTTLE_MIN_INTERVAL",
            minimum=0.0,
            maximum=THROTTLE_MAX_MIN_INTERVAL_S,
        )
        delay_max_held_raw = settings.get("SCRAPY_QUEUE_DELAY_MAX_HELD")
        delay_max_held = (
            parse_int_setting(delay_max_held_raw, "SCRAPY_QUEUE_DELAY_MAX_HELD")
            if delay_max_held_raw is not None
            else None
        )
        priority_levels = parse_int_setting(
            settings.get("SCRAPY_QUEUE_PRIORITY_LEVELS", DEFAULT_PRIORITY_LEVELS),
            "SCRAPY_QUEUE_PRIORITY_LEVELS",
            minimum=1,
            maximum=MAX_PRIORITY_LEVELS,
        )
        wheel_size = parse_int_setting(
            settings.get("SCRAPY_QUEUE_TIME_WHEEL_SIZE", DEFAULT_WHEEL_SIZE),
            "SCRAPY_QUEUE_TIME_WHEEL_SIZE",
            minimum=1,
            maximum=MAX_WHEEL_SIZE,
        )
        ticks_per_second = parse_float_setting(
            settings.get(
                "SCRAPY_QUEUE_TIME_WHEEL_TICKS_PER_SECOND",
                DEFAULT_TICKS_PER_SECOND,
            ),
            "SCRAPY_QUEUE_TIME_WHEEL_TICKS_PER_SECOND",
            minimum=0.0,
            minimum_exclusive=True,
        )
        steal_timeout = parse_float_setting(
            settings.get("SCRAPY_QUEUE_STEAL_TIMEOUT", DEFAULT_STEAL_TIMEOUT),
            "SCRAPY_QUEUE_STEAL_TIMEOUT",
            minimum=0.0,
        )
        capacity = parse_int_setting(
            settings.get(
                "SCRAPY_QUEUE_RING_BUFFER_CAPACITY", DEFAULT_RING_BUFFER_CAPACITY
            ),
            "SCRAPY_QUEUE_RING_BUFFER_CAPACITY",
            minimum=1,
        )
        worker_id_raw = settings.get("SCRAPY_QUEUE_WORKER_ID")
        if worker_id_raw is None:
            worker_id = None
        elif type(worker_id_raw) is not str or not worker_id_raw.strip():
            raise ConfigurationError(
                "SCRAPY_QUEUE_WORKER_ID must be a non-empty string or unset.",
                setting_name="SCRAPY_QUEUE_WORKER_ID",
                setting_value=worker_id_raw,
            )
        else:
            worker_id = worker_id_raw.strip()
        peer_ids_raw = settings.get("SCRAPY_QUEUE_PEER_IDS")
        peer_id_values: tuple[object, ...]
        if peer_ids_raw is None:
            peer_id_values = ()
        elif type(peer_ids_raw) is str:
            peer_id_values = tuple(peer_ids_raw.split(","))
        elif type(peer_ids_raw) is list or type(peer_ids_raw) is tuple:
            peer_id_values = tuple(peer_ids_raw)
        else:
            raise ConfigurationError(
                "SCRAPY_QUEUE_PEER_IDS must be a comma-separated string, list, or tuple.",
                setting_name="SCRAPY_QUEUE_PEER_IDS",
                setting_value=peer_ids_raw,
            )
        if any(type(peer_id) is not str for peer_id in peer_id_values):
            raise ConfigurationError(
                "SCRAPY_QUEUE_PEER_IDS entries must all be strings.",
                setting_name="SCRAPY_QUEUE_PEER_IDS",
                setting_value=peer_ids_raw,
            )
        normalized_peers: list[str] = []
        for peer_id in peer_id_values:
            assert type(peer_id) is str
            normalized = peer_id.strip()
            if normalized:
                normalized_peers.append(normalized)
        peer_ids = tuple(normalized_peers)
        # Fan-out strategies (priority/work_stealing) default to the versioned
        # v2 physical names. legacy_v1 (old colon-delimited names) is a
        # migration-only, quiescent drain mode and must be selected explicitly;
        # there is no dual-read fallback. Keep the rejection message static so it
        # can be matched without echoing operator input (ring-buffer precedent).
        name_generation = settings.get(
            "SCRAPY_QUEUE_NAME_GENERATION",
            CURRENT_FANOUT_NAME_GENERATION,
        )
        if type(name_generation) is not str or name_generation not in {
            CURRENT_FANOUT_NAME_GENERATION,
            LEGACY_FANOUT_NAME_GENERATION,
        }:
            raise ConfigurationError(
                "SCRAPY_QUEUE_NAME_GENERATION must be one of 'v2' or 'legacy_v1'.",
                setting_name="SCRAPY_QUEUE_NAME_GENERATION",
                setting_value=name_generation,
            )
        return replace(
            self,
            strategy_type=strategy_type,
            composite_policy=_composite_policy(settings)
            if strategy_type is QueueStrategyType.COMPOSITE
            else None,
            default_delay=default_delay,
            min_interval=min_interval,
            delay_max_held=delay_max_held,
            priority_levels=priority_levels,
            wheel_size=wheel_size,
            ticks_per_second=ticks_per_second,
            steal_timeout=steal_timeout,
            capacity=capacity,
            worker_id=worker_id,
            peer_ids=peer_ids,
            name_generation=name_generation,
        )

    @_clean_error_boundary
    def with_runtime_settings(self, settings: Settings) -> _QueueComponentConfig:
        """Parse queue and monitor settings after strategy diagnostics."""
        pause_raw = settings.get("SCRAPY_BACKPRESSURE_PAUSE_AT")
        resume_raw = settings.get("SCRAPY_BACKPRESSURE_RESUME_AT")
        pause_at = (
            parse_int_setting(
                pause_raw,
                "SCRAPY_BACKPRESSURE_PAUSE_AT",
                minimum=0,
            )
            if pause_raw is not None
            else None
        )
        resume_at = (
            parse_int_setting(
                resume_raw,
                "SCRAPY_BACKPRESSURE_RESUME_AT",
                minimum=0,
            )
            if resume_raw is not None
            else None
        )
        if pause_at is not None and resume_at is not None and resume_at > pause_at:
            raise ConfigurationError(
                "SCRAPY_BACKPRESSURE_RESUME_AT must be <= "
                "SCRAPY_BACKPRESSURE_PAUSE_AT.",
                setting_name="SCRAPY_BACKPRESSURE_RESUME_AT",
                setting_value=resume_raw,
            )
        queue_depth_sample_every = parse_int_setting(
            settings.get(
                "SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY",
                BackendQueue.DEFAULT_DEPTH_SAMPLE_EVERY,
            ),
            "SCRAPY_QUEUE_DEPTH_SAMPLE_EVERY",
            minimum=1,
        )
        queue_max_item_bytes = parse_int_setting(
            settings.get(
                "SCRAPY_QUEUE_MAX_ITEM_BYTES",
                DEFAULT_QUEUE_MAX_ITEM_BYTES,
            ),
            "SCRAPY_QUEUE_MAX_ITEM_BYTES",
            minimum=1,
        )
        monitor_backpressure_threshold = parse_int_setting(
            settings.get(
                "SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD",
                DEFAULT_BACKPRESSURE_THRESHOLD,
            ),
            "SCRAPY_MONITOR_BACKPRESSURE_THRESHOLD",
            minimum=0,
        )
        monitor_pop_rate_window_s = parse_float_setting(
            settings.get(
                "SCRAPY_MONITOR_POP_RATE_WINDOW_S",
                DEFAULT_POP_RATE_WINDOW_S,
            ),
            "SCRAPY_MONITOR_POP_RATE_WINDOW_S",
            minimum=0.0,
            minimum_exclusive=True,
            maximum=86400.0,
        )
        snapshot_max_bytes_raw = settings.get(
            "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES",
            DEFAULT_SNAPSHOT_MAX_BYTES,
        )
        queue_snapshot_max_bytes = parse_int_setting(
            snapshot_max_bytes_raw,
            "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES",
            minimum=1,
        )
        if queue_snapshot_max_bytes > _MAX_SNAPSHOT_BYTES:
            raise ConfigurationError(
                "SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES must be <= "
                f"{_MAX_SNAPSHOT_BYTES} (the chunk-count times per-chunk limit).",
                setting_name="SCRAPY_QUEUE_SNAPSHOT_MAX_BYTES",
                setting_value=snapshot_max_bytes_raw,
            )
        queue_snapshot_chunk_bytes = parse_int_setting(
            settings.get(
                "SCRAPY_QUEUE_SNAPSHOT_CHUNK_BYTES", DEFAULT_SNAPSHOT_CHUNK_BYTES
            ),
            "SCRAPY_QUEUE_SNAPSHOT_CHUNK_BYTES",
            minimum=max(
                1,
                (queue_snapshot_max_bytes + MAX_SNAPSHOT_CHUNKS - 1)
                // MAX_SNAPSHOT_CHUNKS,
            ),
            maximum=min(queue_snapshot_max_bytes, MAX_SNAPSHOT_CHUNK_BYTES),
        )
        reactor_io_timeout = parse_float_setting(
            settings.get("SCRAPY_REACTOR_IO_TIMEOUT", DEFAULT_REACTOR_IO_TIMEOUT_S),
            "SCRAPY_REACTOR_IO_TIMEOUT",
            minimum=0.0,
            minimum_exclusive=True,
            maximum=MAX_REACTOR_IO_TIMEOUT_S,
        )
        snapshot_owner_raw = settings.get("SCRAPY_QUEUE_SNAPSHOT_OWNER")
        if snapshot_owner_raw is None:
            queue_snapshot_owner = self.worker_id
        elif type(snapshot_owner_raw) is not str or snapshot_owner_raw == "":
            raise ConfigurationError(
                "SCRAPY_QUEUE_SNAPSHOT_OWNER must be a non-empty string or unset.",
                setting_name="SCRAPY_QUEUE_SNAPSHOT_OWNER",
                setting_value=snapshot_owner_raw,
            )
        else:
            queue_snapshot_owner = snapshot_owner_raw
        if queue_snapshot_owner is not None:
            # When SNAPSHOT_OWNER is unset and defaulted from worker_id, attribute a
            # key-name failure to SCRAPY_QUEUE_WORKER_ID (the setting the operator
            # configured), not the unset SCRAPY_QUEUE_SNAPSHOT_OWNER. worker_id is
            # parsed with .strip() only and delay/time_wheel ignore it, so a
            # key-unsafe value can survive to here.
            owner_setting = (
                "SCRAPY_QUEUE_SNAPSHOT_OWNER"
                if snapshot_owner_raw is not None
                else "SCRAPY_QUEUE_WORKER_ID"
            )
            owner_error: str | None = None
            try:
                _validate_key_name(queue_snapshot_owner, owner_setting)
            except ValueError as exc:
                owner_error = str(exc)
            if owner_error is not None:
                raise ConfigurationError(
                    owner_error,
                    setting_name=owner_setting,
                    setting_value=queue_snapshot_owner,
                )
        return replace(
            self,
            backpressure_pause_at=pause_at,
            backpressure_resume_at=resume_at,
            queue_depth_sample_every=queue_depth_sample_every,
            queue_max_item_bytes=queue_max_item_bytes,
            monitor_backpressure_threshold=monitor_backpressure_threshold,
            monitor_pop_rate_window_s=monitor_pop_rate_window_s,
            queue_snapshot_owner=queue_snapshot_owner,
            queue_snapshot_max_bytes=queue_snapshot_max_bytes,
            queue_snapshot_chunk_bytes=queue_snapshot_chunk_bytes,
            reactor_io_timeout=reactor_io_timeout,
        )
