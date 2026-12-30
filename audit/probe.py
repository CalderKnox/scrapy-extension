"""Run with PYTHONPATH pointing at one candidate's src directory."""

import json
from unittest.mock import MagicMock

from scrapy_extension.queue.strategies.composite import (
    CompositePolicy,
    CompositeQueueStrategy,
)


class Derived(CompositePolicy):
    pass


class Trap:
    def __bool__(self):
        raise AssertionError


class Wrapper:
    def __getattribute__(self, name):
        raise AssertionError


def queue(value):
    return CompositeQueueStrategy(MagicMock(), policy=value)


def reject(value):
    try:
        queue(value)
    except ValueError as e:
        return str(e)
    raise AssertionError


def passes(check):
    try:
        return int(bool(check()))
    except Exception:
        return 0


policy = CompositePolicy("round_robin")
checks = {
    "default": lambda: (
        queue(None).policy
        == CompositeQueueStrategy(MagicMock()).policy
        == CompositePolicy()
    ),
    "identity": lambda: queue(policy).policy is policy,
    "falsey": lambda: all(reject(x) is not None for x in (False, 0, "", {}, [])),
    "truthy": lambda: all(reject(x) is not None for x in (True, object(), "bad")),
    "bool": lambda: reject(Trap()) is not None,
    "attribute": lambda: reject(Wrapper()) is not None,
    "derived": lambda: reject(Derived()) is not None,
    "redaction": lambda: "SECRET" not in reject("SECRET") == reject(17),
}
print(json.dumps({k: passes(v) for k, v in checks.items()}))
