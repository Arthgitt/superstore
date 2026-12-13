from datetime import datetime

import duckdb

from superstore import parquet_writer
from superstore.schema import Column, Schema


def test_round_trip(tmp_path):
    schema = Schema((Column("ts", "timestamp"), Column("sym", "string"), Column("qty", "int64")))
    table = schema.to_arrow([
        {"ts": "2026-12-12T14:30:00Z", "sym": "AAPL", "qty": 100},
        {"ts": None, "sym": None, "qty": None},
    ])
    path = tmp_path / "x.parquet"
    path.write_bytes(parquet_writer.encode(table))

    con = duckdb.connect()
    rows = con.execute("SELECT ts, sym, qty FROM read_parquet(?) ORDER BY ts NULLS LAST", [str(path)]).fetchall()
    assert rows == [(datetime(2026, 12, 12, 14, 30), "AAPL", 100), (None, None, None)]
    types = dict(con.execute("SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet(?))",
                             [str(path)]).fetchall())
    assert types == {"ts": "TIMESTAMP", "sym": "VARCHAR", "qty": "BIGINT"}
    codec = con.execute("SELECT DISTINCT compression FROM parquet_metadata(?)", [str(path)]).fetchall()
    assert codec == [("ZSTD",)]
