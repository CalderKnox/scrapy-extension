"""Round-7 regression coverage for examples and the integration harness."""

from __future__ import annotations

import importlib
import importlib.util
import itertools
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

_REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
_INTEGRATION_ROOT = _REPOSITORY_ROOT / "tests" / "integration"


def _load_module(path: Path, name: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _patch_multi_backend_components(
    module: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    scheduler: Any,
    pipeline: Any,
) -> None:
    scheduler_module = importlib.import_module("scrapy_extension.schedule.scheduler")
    pipeline_module = importlib.import_module("scrapy_extension.pipeline.pipeline")
    monkeypatch.setattr(module, "_build_settings", lambda prefix: object())
    monkeypatch.setattr(module, "_make_crawler", lambda settings, name: object())
    monkeypatch.setattr(
        scheduler_module.BackendScheduler,
        "from_crawler",
        staticmethod(lambda crawler: scheduler),
    )
    monkeypatch.setattr(
        pipeline_module.BackendPipeline,
        "from_crawler",
        staticmethod(lambda crawler: pipeline),
    )


def test_multi_backend_e2e_closes_scheduler_when_pipeline_open_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed second component open must not leak the already-open scheduler."""
    module = _load_module(
        _INTEGRATION_ROOT / "test_multi_backend_e2e.py",
        "_refine_multi_backend_e2e_5_open_failure",
    )
    events: list[tuple[str, object]] = []

    class _Scheduler:
        dupefilter = object()

        def open(self, spider: Any) -> None:
            events.append(("scheduler-open", spider))

        def close(self, reason: str) -> None:
            events.append(("scheduler-close", reason))

    class _Pipeline:
        def open_spider(self, spider: Any) -> None:
            events.append(("pipeline-open", spider))
            raise RuntimeError("pipeline open failed")

        def close_spider(self, spider: Any) -> None:
            events.append(("pipeline-close", spider))

    _patch_multi_backend_components(
        module,
        monkeypatch,
        scheduler=_Scheduler(),
        pipeline=_Pipeline(),
    )

    with pytest.raises(RuntimeError, match="pipeline open failed"):
        module.test_three_backends_coexist_one_request_flow("inttest:test")

    assert [name for name, _value in events] == [
        "scheduler-open",
        "pipeline-open",
        "scheduler-close",
    ]
    assert events[-1][1] == "test-complete"


def test_multi_backend_e2e_closes_pipeline_before_scheduler_on_body_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Body failures still release both components, pipeline before scheduler."""
    module = _load_module(
        _INTEGRATION_ROOT / "test_multi_backend_e2e.py",
        "_refine_multi_backend_e2e_5_body_failure",
    )
    events: list[str] = []
    shared_manager = SimpleNamespace(backend_type="redis")

    class _Scheduler:
        connection_manager = shared_manager
        dupefilter = SimpleNamespace(connection_manager=shared_manager)

        def open(self, spider: Any) -> None:
            events.append("scheduler-open")

        def close(self, reason: str) -> None:
            events.append(f"scheduler-close:{reason}")

    class _Pipeline:
        connection_manager = shared_manager

        def open_spider(self, spider: Any) -> None:
            events.append("pipeline-open")

        def close_spider(self, spider: Any) -> None:
            events.append("pipeline-close")

    _patch_multi_backend_components(
        module,
        monkeypatch,
        scheduler=_Scheduler(),
        pipeline=_Pipeline(),
    )

    with pytest.raises(AssertionError):
        module.test_three_backends_coexist_one_request_flow("inttest:test")

    assert events == [
        "scheduler-open",
        "pipeline-open",
        "pipeline-close",
        "scheduler-close:test-complete",
    ]


def test_mongodb_integration_fixture_validates_database_override(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SCRAPY_TEST_MONGODB_DB must pass model validation, not bypass it."""
    from scrapy_extension.backends import mongodb as mongodb_backend_module
    from scrapy_extension.exceptions import ConfigurationError

    module = _load_module(
        _INTEGRATION_ROOT / "test_mongodb_integration.py",
        "_refine_mongodb_integration_5",
    )
    monkeypatch.setenv("SCRAPY_TEST_MONGODB_URI", "mongodb://localhost:27017")
    monkeypatch.delenv("SCRAPY_TEST_MONGODB_DB", raising=False)

    class _FakeBackend:
        def __init__(self, config: Any) -> None:
            self.config = config
            self.connected = False
            self.disconnected = False

        def connect(self) -> None:
            self.connected = True

        def disconnect(self) -> None:
            self.disconnected = True

    monkeypatch.setattr(mongodb_backend_module, "MongoDBBackend", _FakeBackend)
    source = (_INTEGRATION_ROOT / "test_mongodb_integration.py").read_text(
        encoding="utf-8"
    )
    assert "model_copy" not in source

    default_generator = module.mongo_backend.__wrapped__()
    default_backend = next(default_generator)
    assert default_backend.config.database == "scrapy_extension"
    with pytest.raises(StopIteration):
        next(default_generator)
    assert default_backend.connected is True
    assert default_backend.disconnected is True

    monkeypatch.setenv("SCRAPY_TEST_MONGODB_DB", "inttest_custom")
    override_generator = module.mongo_backend.__wrapped__()
    override_backend = next(override_generator)
    assert override_backend.config.database == "inttest_custom"
    with pytest.raises(StopIteration):
        next(override_generator)

    for invalid_database in ("bad/name", "a.b", " ", "x" * 64):
        monkeypatch.setenv("SCRAPY_TEST_MONGODB_DB", invalid_database)
        invalid_generator = module.mongo_backend.__wrapped__()
        with pytest.raises(ConfigurationError):
            next(invalid_generator)


@pytest.mark.parametrize(
    ("path_name", "module_name", "with_refresh"),
    [
        ("test_mongodb_integration.py", "mongo_5", False),
        ("test_elasticsearch_integration.py", "es_5", True),
    ],
)
def test_same_priority_fifo_tests_space_pushes_beyond_timestamp_precision(
    path_name: str,
    module_name: str,
    with_refresh: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FIFO tests must not rely on back-to-back pushes getting distinct stamps."""
    module = _load_module(
        _INTEGRATION_ROOT / path_name,
        f"_refine_{module_name}",
    )
    clock = 0.0
    push_times: list[float] = []
    sleeps: list[float] = []

    def fake_sleep(seconds: float) -> None:
        nonlocal clock
        sleeps.append(seconds)
        clock += seconds

    class _SpacingBackend:
        def __init__(self) -> None:
            self._items: list[bytes] = []

        def push(self, queue: str, item: bytes, priority: float = 0.0) -> None:
            del queue, priority
            push_times.append(clock)
            self._items.append(item)

        def pop(self, queue: str, timeout: float = 0.0) -> bytes | None:
            del queue, timeout
            return self._items.pop(0) if self._items else None

        def clear_queue(self, queue: str) -> None:
            del queue
            self._items.clear()

    monkeypatch.setattr(module, "time", SimpleNamespace(sleep=fake_sleep))
    backend = _SpacingBackend()
    if with_refresh:
        module.test_same_priority_fifo(backend, "inttest:test", lambda: None)
    else:
        module.test_same_priority_fifo(backend, "inttest:test")

    assert len(push_times) == 3
    assert sleeps
    assert all(seconds >= 0.002 for seconds in sleeps)
    assert all(
        later - earlier >= 0.002 for earlier, later in itertools.pairwise(push_times)
    )


def test_mongodb_integration_clears_queue_on_failure() -> None:
    """Failure paths in Mongo tests must still clear their unique queue keys."""
    module = _load_module(
        _INTEGRATION_ROOT / "test_mongodb_integration.py",
        "_refine_mongodb_integration_5_cleanup",
    )

    class _RoundTripBackend:
        def __init__(self) -> None:
            self.cleared: list[str] = []

        def push(self, queue: str, item: bytes, priority: float = 0.0) -> None:
            del queue, item, priority

        def queue_len(self, queue: str) -> int:
            del queue
            return 0

        def pop(self, queue: str, timeout: float = 0.0) -> bytes | None:
            del queue, timeout
            return None

        def clear_queue(self, queue: str) -> None:
            self.cleared.append(queue)

    round_trip = _RoundTripBackend()
    with pytest.raises(AssertionError):
        module.test_push_pop_round_trip_atomic(round_trip, "inttest:test")
    assert round_trip.cleared == ["inttest:test:queue"]

    class _FailingCollection:
        def insert_many(self, documents: list[dict[str, Any]]) -> None:
            del documents
            raise RuntimeError("partial insert")

    class _NumericTypesBackend:
        def __init__(self) -> None:
            self._queue_collection = _FailingCollection()
            self.cleared: list[str] = []

        def queue_len(self, queue: str) -> int:
            del queue
            return 0

        def pop(self, queue: str, timeout: float = 0.0) -> bytes | None:
            del queue, timeout
            return None

        def clear_queue(self, queue: str) -> None:
            self.cleared.append(queue)

    numeric_types = _NumericTypesBackend()
    with pytest.raises(RuntimeError, match="partial insert"):
        module.test_active_filter_accepts_all_finite_bson_numeric_types(
            numeric_types, "inttest:test"
        )
    assert numeric_types.cleared == ["inttest:test:numeric-types"]
