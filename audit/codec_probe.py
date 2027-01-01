"""Run with candidate src on PYTHONPATH."""

import json
from pathlib import Path

from scrapy_extension.backends import _json_codec as codec

if not Path(codec.__file__).resolve().is_relative_to(Path("src").resolve()):
    raise RuntimeError("Loaded a different checkout")
load = codec.JSONSerializer().deserialize


def reject(data, *, safe=False):
    try:
        load(data)
    except ValueError as exc:
        return not safe or (
            "SECRET" not in repr(exc)
            and exc.__cause__ is None
            and exc.__context__ is None
        )
    return False


high = rb'"\ud800"'
checks = [
    lambda: reject(high),
    lambda: reject(rb'"\udfff"'),
    lambda: reject(rb'{"a":["ok", "\ud888"]}'),
    lambda: reject(rb'{"a\udfff":1}'),
    lambda: load(rb'"\ud834\udd1e"') == "\U0001d11e",
    lambda: load(rb'"\\ud800"') == r"\ud800",
    lambda: reject(bytearray(high)),
    lambda: reject(rb'"SECRET\udabc"', safe=True),
]
results = []
for check in checks:
    try:
        results.append(int(check()))
    except Exception:  # noqa: BLE001
        results.append(0)
print(json.dumps(results))
