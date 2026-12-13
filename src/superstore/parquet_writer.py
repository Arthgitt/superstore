"""Encode a batch of rows as a Parquet file."""

from __future__ import annotations

import io

import pyarrow as pa
import pyarrow.parquet as pq


def encode(table: pa.Table) -> bytes:
    """Write an Arrow table as zstd-compressed Parquet and return the bytes.

    Parquet keeps per-row-group min/max statistics, which DuckDB uses to skip
    data that a query's filters rule out.
    """
    buf = io.BytesIO()
    pq.write_table(table, buf, compression="zstd", write_statistics=True)
    return buf.getvalue()
