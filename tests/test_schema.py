from datetime import datetime

import pytest

from superstore.schema import Column, Schema, SchemaError

TRADES = Schema((
    Column("ts", "timestamp"), Column("sym", "string"), Column("px", "float64"),
    Column("qty", "int64"), Column("buy", "bool"),
))


def test_validate_ok():
    TRADES.validate()


@pytest.mark.parametrize("schema", [
    Schema(()),
    Schema((Column("A", "int64"),)),
    Schema((Column("a", "int64"), Column("a", "string"))),
    Schema((Column("a", "decimal"),)),
    Schema((Column("a; drop table x", "int64"),)),
])
def test_validate_rejects(schema):
    with pytest.raises(SchemaError):
        schema.validate()


def test_to_arrow():
    t = TRADES.to_arrow([
        {"ts": "2026-12-12T14:30:00Z", "sym": "AAPL", "px": 201.5, "qty": 9007199254740993, "buy": True},
        {"sym": None},
    ])
    assert t.num_rows == 2
    row = t.to_pylist()[0]
    assert row["ts"] == datetime(2026, 12, 12, 14, 30)
    assert row["qty"] == 9007199254740993  # 2**53 + 1 keeps full precision
    assert all(v is None for v in t.to_pylist()[1].values())
    assert str(t.schema.field("qty").type) == "int64"


def test_timestamps_are_normalized_to_utc():
    t = TRADES.to_arrow([{"ts": "2026-12-12T09:30:00-05:00"}])
    assert t.to_pylist()[0]["ts"] == datetime(2026, 12, 12, 14, 30)


@pytest.mark.parametrize("row", [
    {"nope": 1},
    {"qty": 1.5},
    {"qty": True},       # bool is an int in Python; must not pass as int64
    {"qty": 2**63},
    {"px": "1.0"},
    {"ts": "yesterday"},
    {"ts": "2026-12-12T14:30:00"},  # no time zone
    {"buy": "true"},
])
def test_to_arrow_rejects(row):
    with pytest.raises(SchemaError):
        TRADES.to_arrow([row])
