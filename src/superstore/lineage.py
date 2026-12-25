"""Column-level lineage: which columns of which tables a query reads.

DuckDB's optimizer already works this out (projection and filter pushdown),
so we ask it. Before running a query, the gateway plans it once against
"shadow" views: each table becomes a view over an empty Parquet file whose
physical columns are named t<table id>__<column>. The view renames them back,
so the query plans exactly as it would for real. In the plan, every scan then
names the columns it touches in a form that says which table they belong to,
even when two tables share column names or the query goes through CTEs,
subqueries, joins or aliases.

The result is what the optimizer needs, not what the text mentions:
`SELECT b FROM t WHERE c > 1` reads b and c; `SELECT count(*) FROM t` reads
no columns (row counts come from Parquet metadata).
"""

from __future__ import annotations

import json
import os
import re
import threading

import duckdb

from .meta import Table
from .schema import TYPES

_SHADOW_COL = re.compile(r"\bt(\d+)__([a-z0-9_]+)\b")


class Lineage:
    def __init__(self, shadow_dir: str):
        self.dir = shadow_dir
        os.makedirs(self.dir, exist_ok=True)
        self._lock = threading.Lock()

    def _shadow_file(self, conn: duckdb.DuckDBPyConnection, table: Table) -> str:
        # Columns are only ever added, so their number says which schema this is.
        path = os.path.join(self.dir, f"t{table.id}_{len(table.schema.columns)}.parquet")
        if not os.path.exists(path):
            cols = ", ".join(f"NULL::{TYPES[c.type][0]} AS t{table.id}__{c.name}" for c in table.schema.columns)
            tmp = f"{path}.{threading.get_ident()}.tmp"
            conn.execute(f"COPY (SELECT {cols} WHERE false) TO '{tmp}' (FORMAT parquet)")
            os.replace(tmp, path)
        return path

    def columns_read(self, conn: duckdb.DuckDBPyConnection, sql: str, tables: list[Table],
                     params: list | dict | None = None) -> dict[str, list[str]]:
        """Map each table name to the sorted columns the query reads.

        conn must be a connection the caller owns; this creates temp views on
        it and drops them again.
        """
        by_id = {t.id: t for t in tables}
        names = []
        try:
            for t in tables:
                path = self._shadow_file(conn, t)
                select = ", ".join(f't{t.id}__{c.name} AS "{c.name}"' for c in t.schema.columns)
                conn.execute(f"CREATE OR REPLACE TEMP VIEW \"{t.name}\" AS SELECT {select} FROM read_parquet('{path}')")
                names.append(t.name)
            plan = conn.execute("EXPLAIN (FORMAT JSON) " + sql, params).fetchall()[0][1]
        finally:
            for n in names:
                conn.execute(f'DROP VIEW IF EXISTS "{n}"')

        used: dict[str, set[str]] = {t.name: set() for t in tables}
        known = {t.id: {c.name for c in t.schema.columns} for t in tables}
        for tid, col in _SHADOW_COL.findall(json.dumps(json.loads(plan))):
            tid = int(tid)
            if tid in by_id and col in known[tid]:
                used[by_id[tid].name].add(col)
        return {name: sorted(cols) for name, cols in used.items()}
