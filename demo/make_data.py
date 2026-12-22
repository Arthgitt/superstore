"""Generate the sample Parquet files that the demo page queries.

Three batches of synthetic trades covering one trading session, plus the
same rows merged into one file, as the compactor would leave them. Seeded, so
a rerun gives the same rows. Run from the repository root:

    python demo/make_data.py
"""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa

from superstore import parquet_writer
from superstore.marketdata import TRADES_SCHEMA, Market
from superstore.schema import TYPES

OUT = Path(__file__).resolve().parent.parent / "docs" / "data"
OPEN = datetime(2026, 12, 14, 14, 30)
ROWS, MINUTES = 12_000, 130          # per file

market = Market(vol=0.0009)
rng = random.Random(11)
schema = pa.schema([(c["name"], TYPES[c["type"]][1]) for c in TRADES_SCHEMA])
parts = []
for i in range(3):
    rows = market.trades(ROWS)
    offsets = sorted(rng.random() * MINUTES * 60 for _ in range(ROWS))
    for row, off in zip(rows, offsets):
        row["ts"] = OPEN + timedelta(minutes=MINUTES * i, microseconds=int(off * 1e6))
    parts.append(pa.Table.from_pylist(rows, schema=schema))
    (OUT / f"trades-{i + 1}.parquet").write_bytes(parquet_writer.encode(parts[-1]))
(OUT / "trades-merged.parquet").write_bytes(parquet_writer.encode(pa.concat_tables(parts)))
