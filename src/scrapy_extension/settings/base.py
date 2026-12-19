"""Settings classes for scrapy-extension.

This module provides pydantic-settings based configuration for all
backend types with environment variable support.
"""

from __future__ import annotations

from typing import Literal

from pydantic import Field, field_validator, model_validator
from pydantic_settings import SettingsConfigDict
from typing_extensions import Self

# P3-1: type identity and the breaker ceiling come from the dependency-free
# core leaf — settings no longer executes the backend graph at import time.
from scrapy_extension.core.types import (
    CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S,
    BackendType,
)
from scrapy_extension.exceptions.base import ConfigurationError
from scrapy_extension.settings._redacted import RedactedBaseSettings
from scrapy_extension.utils.policy import DEFAULT_PIPELINE_MAX_STORAGE_ERRORS
from scrapy_extension.utils.reactor import (
    DEFAULT_REACTOR_IO_TIMEOUT_S,
    MAX_REACTOR_IO_TIMEOUT_S,
)


class Settings(RedactedBaseSettings):
    """Base settings for scrapy-extension.

    These settings apply to all backend types and can be configured
    via environment variables with the SCRAPY_ prefix.

    Attributes:
        backend_type: The type of backend to use.
        serializer: The serializer to use for data encoding.
        retry_attempts: Number of connection retry attempts.
        retry_delay: Delay between retry attempts in seconds.
    """

    model_config = SettingsConfigDict(
        env_prefix="SCRAPY_",
        case_sensitive=False,
        extra="forbid",
        hide_input_in_errors=True,
    )

    backend_type: BackendType | str = Field(
        default=BackendType.REDIS,
        description=(
            "Backend type for distributed crawling. Accepts any bundled "
            "``BackendType`` member (e.g. ``'redis'``) OR any 3rd-party backend "
            "string registered via the ``scrapy_extension.backends`` entry-point "
            "group (round-5 R5-1). Unknown values raise ``ConfigurationError`` "
            "(not pydantic ``ValidationError``) so the exception family is "
            "consistent with every other settings-validation path (round-14 R14-B)."
        ),
    )

    @field_validator("backend_type", mode="before")
    @classmethod
    def _validate_backend_type(cls, value: object) -> BackendType | str:
        """Accept any ``BackendType`` member OR any registry-known string.

        Round-14 R14-B: round-9 regressed round-5 R5-1 — the ``BackendType`` enum
        field rejected 3rd-party strings with pydantic ``ValidationError`` before
        the registry-aware ``resolve_backend_config`` could accept them. This
        validator restores the registry-aware contract AND routes unknown values
        through ``ConfigurationError`` (the project's config-error family) so the
        exception family is uniform across every settings-validation path and the
        ``setting_name`` attribute is preserved for downstream log handlers
        (frozen Stable in STABILITY.md).

        Resolution order:
          1. ``BackendType`` member → returned as-is (bundled-backend fast path).
          2. Empty text → the unset/default ``BackendType.REDIS`` sentinel.
          3. Bundled ``BackendType`` value string (``'redis'``) → coerced to the
             member (preserves the byte-identical default-behavior invariant).
          4. Registry-known 3rd-party string (``'myplugin'``) → returned as-is so
             ``resolve_backend_config`` can dispatch via the entry-point path.
          5. Anything else → ``ConfigurationError(setting_name='SCRAPY_BACKEND_TYPE')``.

        Args:
            value: The raw input (``BackendType``, ``str``, or invalid).

        Returns:
            A ``BackendType`` member (bundled) or registry-known ``str`` (3rd-party).

        Raises:
            ConfigurationError: If ``value`` is not a ``BackendType`` and not a
                registry-known string.
        """
        # (1) Already a BackendType member — bundled-backend fast path.
        if type(value) is BackendType:
            return value
        # (2) Empty text is the same "unset" sentinel used by the Scrapy
        # resolver.  BaseSettings still invokes validators for an explicitly
        # empty environment variable, so normalize it here as well instead of
        # turning a harmless empty deployment variable into a startup failure.
        if type(value) is str and value == "":
            return BackendType.REDIS
        # (3) String — try bundled-member coercion, then registry lookup.
        if type(value) is str:
            try:
                return BackendType(value)
            except ValueError:
                pass
            # Not a bundled member — is it a registered 3rd-party backend?
            # Imported lazily: the registry pulls the full backend package
            # graph, which settings must not execute at module-load time (the
            # BackendType cycle is broken via core.types; this lookup is the
            # remaining deliberate cold-path import).
            from scrapy_extension.backends.registry import get_descriptor

            # ``get_descriptor`` keeps public lookup errors static and lists only
            # bundled keys; installed plugin metadata is not configuration output.
            # Collapse the registry's dynamic valid-name list into the exact
            # safe-listed diagnostic so settings construction preserves the
            # actionable message instead of the generic redaction fallback.
            try:
                get_descriptor(value)
            except ConfigurationError:
                pass
            else:
                return value
        # Non-str/non-BackendType input or an unregistered string →
        # ConfigurationError, NOT
        # pydantic ValidationError (consistent exception family).
        raise ConfigurationError(
            "Selected backend type is not a registered backend type.",
            setting_name="SCRAPY_BACKEND_TYPE",
        )

    serializer: Literal["json"] = Field(
        default="json",
        description="Serializer to use for data encoding",
    )
    retry_attempts: int = Field(
        default=3,
        ge=0,
        le=20,
        description=(
            "Number of connection retry attempts (0 = no retries; capped at 20 to "
            "prevent runaway retry storms on a misconfigured backend)."
        ),
    )
    retry_delay: float = Field(
        default=1.0,
        ge=0,
        description="Delay between retry attempts in seconds",
    )
    reactor_io_timeout: float = Field(
        default=DEFAULT_REACTOR_IO_TIMEOUT_S,
        gt=0,
        le=MAX_REACTOR_IO_TIMEOUT_S,
        description=(
            "Maximum wait budget for one reactor-facing lifecycle, pipeline, or "
            "acknowledgement operation. Scheduler enqueue/next_request remain "
            "Scrapy's synchronous API and additionally bound connection retry "
            "backoff to this budget; configure the selected backend's own socket "
            "timeout to bound an individual synchronous RPC."
        ),
    )
    queue_max_item_bytes: int = Field(
        default=1_048_576,
        gt=0,
        description=(
            "Maximum serialized bytes allowed for a single queued request. "
            "Requests exceeding this are rejected with SerializationError at push "
            "time (preventing silent drops by capped storage backends). Default "
            "1 MiB matches the Memcached 1 MB ceiling. Round-14 R14-C: this field "
            "is now read by ``BackendScheduler.from_settings`` (round-9 D2 left "
            "it orphaned — the constructor default was the only path)."
        ),
    )
    pipeline_max_item_bytes: int = Field(
        default=1_048_576,
        gt=0,
        description=(
            "Maximum serialized bytes allowed for a single stored item. "
            "Items exceeding this are rejected with SerializationError at store "
            "time (preventing silent drops by capped storage backends like "
            "Memcached 1 MB, DynamoDB 400 KB)."
        ),
    )
    storage_strategy: Literal["passthrough", "batched"] = Field(
        default="passthrough",
        description=(
            "Item-persistence strategy for BackendPipeline. ``passthrough`` (default) "
            "writes each item straight to the backend — byte-identical to the "
            "pre-strategy behavior. ``batched`` buffers items and flushes in bulk at "
            "a threshold / on spider close."
        ),
    )
    storage_buffer_max_age_s: float | None = Field(
        default=None,
        gt=0,
        description=(
            "Caps the BatchedStorageStrategy crash-before-flush loss window by "
            "spawning a background flush once the oldest buffered item is older "
            "than this many seconds. ``None`` (default) disables the age-based "
            "flush — byte-identical to the pre-fix behavior (flush only on "
            "threshold or spider close), so the documented crash-before-flush loss "
            "of the in-flight batch remains. When set, the loss window is bounded "
            "to roughly this value. Effective only when "
            "``storage_strategy == 'batched'``. Threaded by "
            "``BackendPipeline.from_settings`` → ``BatchedStorageStrategy(max_buffer_age_s=…)``."
        ),
    )
    storage_buffer_max_pending: int | None = Field(
        default=None,
        gt=0,
        description=(
            "Maximum accepted-but-not-yet-persisted items for the batched storage "
            "strategy, counting both its retry buffer and a backend-write snapshot. "
            "``None`` (default) uses twice the batch threshold. The effective value "
            "must be at least that threshold; ``BackendPipeline.from_settings`` "
            "enforces the same strict non-boolean integer contract for "
            "``SCRAPY_STORAGE_BUFFER_MAX_PENDING``."
        ),
    )
    dedup_strict: bool = Field(
        default=False,
        description=(
            "Fail-loud at factory time when a per-process dedup strategy "
            "(``memory`` / ``bloom`` / ``cuckoo``) is selected. Per-process filters "
            "lose ALL state on crash and cannot prevent cross-worker duplicates in "
            "a distributed fleet — the factory emits a one-time WARNING by default "
            "(easy to miss at fleet scale). Set ``True`` to upgrade that WARNING to "
            "a ``ConfigurationError`` so a multi-worker misconfig is caught at "
            "startup instead of silently producing duplicates. No effect on the "
            "``set`` strategy (distributed-exact)."
        ),
    )
    pipeline_max_storage_errors: int | None = Field(
        default=DEFAULT_PIPELINE_MAX_STORAGE_ERRORS,
        ge=0,
        description=(
            "Reliability-safe ceiling on consecutive storage errors before the "
            "pipeline re-raises (wrapped as BackendError) instead of swallowing. "
            "The default is 10 (the eleventh consecutive failure is surfaced). "
            "Set explicitly to ``None`` only to opt into best-effort loss, which "
            "swallows errors and records ``pipeline/storage_errors``. The counter "
            "resets to 0 after every successful store."
        ),
    )
    circuit_breaker_enabled: bool = Field(
        default=False,
        description=(
            "Opt-in circuit breaker for hot-path backend ops (push/pop/add/contains/"
            "store/retrieve/delete). When False (default) the ConnectionManager returns "
            "raw backends unchanged — byte-identical to pre-breaker behavior, zero "
            "overhead. When True, each returned backend is wrapped so a degraded "
            "backend trips the breaker (fail-fast BackendError) instead of silently "
            "dropping requests forever."
        ),
    )
    circuit_breaker_failure_threshold: int = Field(
        default=5,
        ge=1,
        description=(
            "Consecutive failures required to trip a CLOSED breaker to OPEN. "
            "Effective only when ``circuit_breaker_enabled`` is True."
        ),
    )
    circuit_breaker_reset_timeout: float = Field(
        default=30.0,
        ge=0,
        le=CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S,
        description=(
            "Seconds an OPEN breaker waits before allowing a HALF_OPEN probe call. "
            "Effective only when ``circuit_breaker_enabled`` is True. Bounded above "
            f"by CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S ({CIRCUIT_BREAKER_MAX_RESET_TIMEOUT_S}s) "
            "so an OPEN breaker can always recover."
        ),
    )
    backpressure_pause_at: int | None = Field(
        default=None,
        description=(
            "Round-4 BP-1: queue depth at/above which the scheduler pauses "
            "``next_request`` (returns None — Scrapy's contract-correct \"slow "
            'down" signal). ``None`` (default) disables the backpressure gate '
            "entirely — byte-identical to pre-BP behavior. When set, the engine "
            "stops pulling new requests once the pending depth reaches this "
            "threshold, protecting a downstream backend that cannot keep up. "
            "Must be ``>= 0`` (enforced by ``_validate_backpressure_thresholds``)."
        ),
    )
    backpressure_resume_at: int | None = Field(
        default=None,
        description=(
            "Round-4 BP-1: queue depth at/below which the scheduler resumes "
            "``next_request`` after a backpressure pause (hysteresis — prevents "
            "flapping around the pause threshold). ``None`` (default) means the "
            "scheduler treats ``resume_at`` as equal to ``pause_at`` at consume "
            "time (no hysteresis). Must be ``<= pause_at`` when both are set, "
            "else ``ConfigurationError`` (otherwise the resume condition would "
            "never be reachable)."
        ),
    )
    queue_depth_sample_every: int = Field(
        default=100,
        ge=1,
        description=(
            "Round-14 R14-C: depth-probe sampling window for ``BackendQueue`` "
            "(round-9 U4). The pop-path depth RPC (e.g. ZCARD) fires at most once "
            "per ``N`` pops while the cached depth is non-zero, reclaiming ~25% "
            "of pop-path RTT. ``100`` (default) keeps depth-signal variance ~1%; "
            "``1`` restores per-pop probing (pre-U4 behavior). Emptiness is always "
            "fresh — sampling only amortizes the RPC while the queue is observably "
            "non-empty. Threaded by ``BackendScheduler.from_settings``."
        ),
    )
    queue_delay_max_held: int = Field(
        default=100_000,
        description=(
            "Round-14 R14-C: soft cap on the ``DelayQueueStrategy`` in-process "
            "holding heap (round-9 U5 — OOM prevention). When the heap exceeds "
            "this size a one-time WARNING fires (warn-only — items are NEVER "
            "refused, since dropping a delayed item would silently lose data). "
            "Default ``100_000``. Pass ``<= 0`` to disable the warning (advanced "
            "opt-out — accepts the unbounded-growth risk). Threaded by "
            "``BackendScheduler.from_settings`` → ``build_queue_strategy(max_held=…)``."
        ),
    )
    monitor_backpressure_threshold: int = Field(
        default=1_000,
        ge=0,
        description=(
            "Round-14 R14-C: depth above which ``queue/backpressure`` flips on "
            "(round-12 U2 operability). The default ``1_000`` makes the "
            "backpressure signal default-on without throttling (action is a later "
            "tier). Threaded by ``BackendScheduler.from_settings`` → "
            "``ScrapyStatsMonitor(backpressure_threshold=…)``."
        ),
    )
    monitor_pop_rate_window_s: float = Field(
        default=60.0,
        gt=0,
        le=86400.0,
        description=(
            "Round-14 R14-C: rolling window (seconds) over which ``queue/pop_rate_1m`` "
            "is computed (round-12 U2 operability). Default ``60.0`` matches the "
            "architect's 'calls/sec over a 1m window' contract. R23-E: capped at "
            "86400.0 (24h) — the pop-timestamp deque holds ~pop_rate x window_s "
            "entries, so an unbounded window is a soft-OOM foot-gun; 24h covers any "
            "legit rolling-rate window while rejecting pathological values. Threaded "
            "by ``BackendScheduler.from_settings`` → ``BackendQueue(pop_rate_window_s=…)`` "
            "+ ``ScrapyStatsMonitor(pop_rate_window_s=…)``."
        ),
    )

    @model_validator(mode="after")
    def _validate_backpressure_thresholds(self) -> Self:
        """Round-4 BP-1: cross-validate backpressure pause/resume thresholds.

        - Each value, when set, must be ``>= 0``. Non-negativity is enforced ONLY
          by this validator — the Field declarations intentionally omit ``ge=0`` so
          violations raise ``ConfigurationError`` (not pydantic's ValidationError).
        - When BOTH ``pause_at`` and ``resume_at`` are set, ``resume_at`` must be
          ``<= pause_at`` — otherwise the resume condition (depth <= resume_at)
          could never become true once paused (depth >= pause_at > resume_at),
          deadlocking the scheduler. When only one is set the cross-check is
          skipped: the scheduler defaults ``resume_at := pause_at`` at consume
          time, so a single-value config is always self-consistent.

        Raises:
            ConfigurationError: on negative values or an inverted hysteresis band.
        """
        if (
            self.backpressure_pause_at is not None
            and type(self.backpressure_pause_at) is not int
        ):
            raise ConfigurationError(
                "backpressure_pause_at must be an integer or None.",
                setting_name="backpressure_pause_at",
            )
        if (
            self.backpressure_resume_at is not None
            and type(self.backpressure_resume_at) is not int
        ):
            raise ConfigurationError(
                "backpressure_resume_at must be an integer or None.",
                setting_name="backpressure_resume_at",
            )
        if self.backpressure_pause_at is not None and self.backpressure_pause_at < 0:
            raise ConfigurationError(
                "backpressure_pause_at must be >= 0.",
                setting_name="backpressure_pause_at",
                setting_value=self.backpressure_pause_at,
            )
        if self.backpressure_resume_at is not None and self.backpressure_resume_at < 0:
            raise ConfigurationError(
                "backpressure_resume_at must be >= 0.",
                setting_name="backpressure_resume_at",
                setting_value=self.backpressure_resume_at,
            )
        if (
            self.backpressure_pause_at is not None
            and self.backpressure_resume_at is not None
            and self.backpressure_resume_at > self.backpressure_pause_at
        ):
            raise ConfigurationError(
                (
                    "backpressure_resume_at must be <= backpressure_pause_at "
                    "(otherwise the resume condition can never be reached once "
                    "paused)."
                ),
                setting_name="backpressure_resume_at",
                setting_value=self.backpressure_resume_at,
            )
        return self
