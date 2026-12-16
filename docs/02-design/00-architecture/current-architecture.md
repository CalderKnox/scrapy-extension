# Architecture checks

| Contract | Tests |
| --- | --- |
| Component imports and adapter capabilities | [Boundaries](../../../tests/test_component_boundaries.py) |
| Backend selection | [Component settings](../../../tests/test_multi_backend.py) |
| Loading and registration | [Lazy imports](../../../tests/test_lazy_imports.py), [registry](../../../tests/test_registry.py) |
| Connection lifetime | [Manager leases](../../../tests/test_connection_manager_leases.py) |
| Settlement and publication | [Bound tokens](../../../tests/test_bound_ack_token.py), [push receipts](../../../tests/test_push_durability_contract.py) |
| Publication order | [Marker handoff](../../../tests/test_scheduler_backpressure.py), [snapshot commits](../../../tests/test_snapshot_repository.py) |
| Recovery | [Snapshot validation](../../../tests/test_snapshot_safety.py), [transactional close](../../../tests/test_snapshot_transactional_close.py), [restore fence](../../../tests/test_queue_snapshot_restore_fence.py) |
