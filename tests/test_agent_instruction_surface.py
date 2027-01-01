"""Check archived wire-format requirements at the serializer boundary."""

from decimal import Decimal

import pytest

from scrapy_extension.backends.base import JSONSerializer


@pytest.mark.parametrize("value", ["NaN", "sNaN", "Infinity", "-Infinity"])
def test_nested_decimal_must_be_finite(value: str) -> None:
    serializer = JSONSerializer()
    with pytest.raises(ValueError) as failure:
        serializer.serialize({"meta": [b"payload", Decimal(value)]})
    assert failure.value.__context__ is None
    assert failure.value.__cause__ is None
    assert serializer.deserialize(serializer.serialize(Decimal("1.2300"))) == "1.2300"


@pytest.mark.parametrize(
    "tag", [[], {}, ["bytes"], "bytes", "dict", "datetime", "date"]
)
def test_marker_collisions_preserve_caller_data(tag: object) -> None:
    serializer = JSONSerializer()
    value = {"__scrapy_extension_json_type__": tag, "data": {"__b64__": "YWJj"}}
    assert serializer.deserialize(serializer.serialize([value, b"abc"])) == [
        value,
        b"abc",
    ]
