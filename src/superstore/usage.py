"""Read usage log and the "who reads this table?" report.

Every query through the gateway is logged once per table it touched: who ran
it, which columns it read, at which version, whether it was allowed, and how
long it took. Denied attempts are logged too.

Entries are buffered and written in batches by a background thread, so
logging adds no metadata round trip to a query. The trade-off: if the gateway
process dies, up to one flush interval of entries can be lost.
"""

from __future__ import annotations

import logging
import queue
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone

from .meta import MetaStore, Table

log = logging.getLogger("superstore.usage")

USAGE_DDL = """
CREATE TABLE IF NOT EXISTS read_log (
    table_id      INT8        NOT NULL,
    at            TIMESTAMPTZ NOT NULL,
    id            UUID        NOT NULL DEFAULT gen_random_uuid(),
    query_id      UUID        NOT NULL,
    principal     STRING      NOT NULL,
    table_name    STRING      NOT NULL,
    version       INT8        NULL,
    columns       STRING[]    NOT NULL,
    allowed       BOOL        NOT NULL,
    rows_returned INT8        NULL,
    elapsed_ms    FLOAT8      NULL,
    sql           STRING      NOT NULL,
    PRIMARY KEY (table_id, at, id),
    INDEX read_log_by_principal (principal, at)
);
"""


@dataclass
class ReadEvent:
    query_id: uuid.UUID
    principal: str
    table_id: int
    table_name: str
    version: int | None
    columns: list[str]
    allowed: bool
    rows_returned: int | None
    elapsed_ms: float | None
    sql: str
    id: uuid.UUID = field(default_factory=uuid.uuid4)
    at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class UsageLog:
    def __init__(self, meta: MetaStore, flush_interval: float = 0.5, max_batch: int = 500):
        self.meta = meta
        self.q: queue.Queue[ReadEvent] = queue.Queue(maxsize=100_000)
        self.flush_interval = flush_interval
        self.max_batch = max_batch
        self._idle = threading.Condition()
        self._pending = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True, name="usage-log")
        self._thread.start()

    def record(self, events: list[ReadEvent]) -> None:
        with self._idle:
            self._pending += len(events)
        for e in events:
            try:
                self.q.put_nowait(e)
            except queue.Full:  # never block or fail a query because of logging
                log.error("usage log queue full; dropping event for %s", e.table_name)
                self._done(1)

    def _done(self, n: int) -> None:
        with self._idle:
            self._pending -= n
            if self._pending == 0:
                self._idle.notify_all()

    def flush(self, timeout: float = 10) -> bool:
        """Wait until everything recorded so far is written (used by tests and shutdown)."""
        with self._idle:
            return self._idle.wait_for(lambda: self._pending == 0, timeout)

    def close(self) -> None:
        self.flush()
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                first = self.q.get(timeout=self.flush_interval)
            except queue.Empty:
                continue
            batch = [first]
            while len(batch) < self.max_batch:
                try:
                    batch.append(self.q.get_nowait())
                except queue.Empty:
                    break
            try:
                self._write(batch)
            except Exception:  # noqa: BLE001
                log.exception("writing %d usage events failed", len(batch))
            finally:
                self._done(len(batch))

    def _write(self, batch: list[ReadEvent]) -> None:
        # The ids make a repeat after a lost connection harmless.
        self.meta.run_tx(lambda cur: cur.executemany(
            """INSERT INTO read_log (id, table_id, at, query_id, principal, table_name, version, columns,
                                     allowed, rows_returned, elapsed_ms, sql)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
            [(e.id, e.table_id, e.at, e.query_id, e.principal, e.table_name, e.version, e.columns,
              e.allowed, e.rows_returned, e.elapsed_ms, e.sql[:4000]) for e in batch]), op_timeout=30)


def readers_report(meta: MetaStore, table: Table, days: int = 30) -> dict:
    """Who reads this table, which columns, and which columns nobody reads."""
    by_principal = meta._read(
        """SELECT principal,
                  count(*) FILTER (WHERE allowed)     AS queries,
                  count(*) FILTER (WHERE NOT allowed) AS denied,
                  max(at)                             AS last_read
           FROM read_log
           WHERE table_id = %s AND at > now() - %s::INTERVAL
           GROUP BY principal ORDER BY queries DESC, principal""",
        (table.id, f"{days} days"), op_timeout=30)
    by_column = meta._read(
        """SELECT col, count(*) AS queries, array_agg(DISTINCT principal) AS readers
           FROM (SELECT unnest(columns) AS col, principal FROM read_log
                 WHERE table_id = %s AND allowed AND at > now() - %s::INTERVAL)
           GROUP BY col""",
        (table.id, f"{days} days"), op_timeout=30)
    col_stats = {r["col"]: r for r in by_column}
    columns = []
    for c in table.schema.columns:
        r = col_stats.get(c.name)
        columns.append({"column": c.name, "queries": r["queries"] if r else 0,
                        "readers": sorted(r["readers"]) if r else []})
    for r in by_principal:
        r["last_read"] = r["last_read"].isoformat()
    return {
        "table": table.name,
        "window_days": days,
        "readers": by_principal,
        "columns": columns,
        "unused_columns": [c["column"] for c in columns if c["queries"] == 0],
    }


def recent_reads(meta: MetaStore, principal: str | None = None, table: Table | None = None,
                 limit: int = 50) -> list[dict]:
    where, params = [], []
    if principal:
        where.append("principal = %s")
        params.append(principal)
    if table:
        where.append("table_id = %s")
        params.append(table.id)
    clause = ("WHERE " + " AND ".join(where)) if where else ""
    rows = meta._read(
        f"""SELECT at, query_id, principal, table_name, version, columns, allowed, rows_returned, elapsed_ms, sql
            FROM read_log {clause} ORDER BY at DESC LIMIT %s""", (*params, limit))
    for r in rows:
        r["at"] = r["at"].isoformat()
        r["query_id"] = str(r["query_id"])
        r["columns"] = list(r["columns"])
    return rows
