# Generation-fenced delivery

A replacement broker client can reuse a delivery ID while the original
request is still in flight. A deduplication marker can also outlive a
worker that accepted a request into memory.

[Settlement tests](../../../tests/test_bound_ack_token.py) ·
[Durability tests](../../../tests/test_push_durability_contract.py)
