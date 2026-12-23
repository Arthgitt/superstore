"""Streaming ingest of synthetic trades and quotes, with latency measurement.

One producer thread per table sends a batch every 1/rate seconds through the
write API, like an external feed handler would. Each batch has an
idempotency key (producer, table, batch number), so a retry after a timeout
or a 5xx can never add the rows twice.

A tracker thread polls each table's `visible_seq` through the read API and
records when each batch became readable. That gives two latencies per batch,
both measured from the moment the producer started sending it:

- commit latency: until the write API confirmed it (durable and ordered);
- visible latency: until a reader could see it (after compaction).
"""

from __future__ import annotations

import statistics
import threading
import time
from dataclasses import dataclass, field

import httpx

from .marketdata import QUOTES_SCHEMA, TRADES_SCHEMA, Market


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    k = (len(s) - 1) * p / 100
    lo, hi = int(k), min(int(k) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def summarize(values_ms: list[float]) -> dict:
    if not values_ms:
        return {"n": 0}
    return {
        "n": len(values_ms),
        "p50_ms": round(percentile(values_ms, 50), 1),
        "p95_ms": round(percentile(values_ms, 95), 1),
        "p99_ms": round(percentile(values_ms, 99), 1),
        "max_ms": round(max(values_ms), 1),
        "mean_ms": round(statistics.fmean(values_ms), 1),
    }


@dataclass
class BatchRecord:
    table: str
    n: int
    rows: int
    sent_at: float               # monotonic time the first attempt started
    seq: int | None = None
    committed_at: float | None = None
    visible_at: float | None = None
    attempts: int = 0


@dataclass
class IngestConfig:
    write_url: str = "http://localhost:7001"
    read_url: str = "http://localhost:7002"
    api_key: str = "dev-admin-key"
    trades_table: str = "live_trades"
    quotes_table: str = "live_quotes"
    duration: float = 30.0       # seconds of sending
    rate: float = 5.0            # batches per second, per table
    trade_rows: int = 200        # rows per trades batch
    quote_rows: int = 1000       # rows per quotes batch
    producer: str = "feed-1"
    seed: int = 7
    drain_timeout: float = 15.0  # how long to wait for the last batches to become visible


@dataclass
class Report:
    batches: int
    rows: int
    seconds: float
    retries: int
    not_visible: int
    commit_latency: dict
    visible_latency: dict
    per_table: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return self.__dict__

    def pretty(self) -> str:
        c, v = self.commit_latency, self.visible_latency
        lines = [
            f"sent {self.batches} batches / {self.rows:,} rows in {self.seconds:.1f}s "
            f"({self.rows / self.seconds:,.0f} rows/s), {self.retries} retries",
            f"{'':16}{'p50':>8}{'p95':>8}{'p99':>8}{'max':>8}  (ms)",
            f"{'commit':16}{c.get('p50_ms', '-'):>8}{c.get('p95_ms', '-'):>8}{c.get('p99_ms', '-'):>8}{c.get('max_ms', '-'):>8}",
            f"{'write->visible':16}{v.get('p50_ms', '-'):>8}{v.get('p95_ms', '-'):>8}{v.get('p99_ms', '-'):>8}{v.get('max_ms', '-'):>8}",
        ]
        if self.not_visible:
            lines.append(f"{self.not_visible} batches were not visible before the drain timeout")
        return "\n".join(lines)


class Ingester:
    def __init__(self, cfg: IngestConfig, transport: httpx.BaseTransport | None = None):
        self.cfg = cfg
        self.transport = transport  # tests inject a flaky transport here
        self.headers = {"Authorization": f"Bearer {cfg.api_key}"}
        self.records: list[BatchRecord] = []
        self._lock = threading.Lock()
        self._stop_tracking = threading.Event()
        self.retries = 0
        self.errors: list[BaseException] = []

    # ---- setup ------------------------------------------------------------

    def ensure_tables(self) -> None:
        with httpx.Client(headers=self.headers, timeout=10) as c:
            for name, cols in ((self.cfg.trades_table, TRADES_SCHEMA), (self.cfg.quotes_table, QUOTES_SCHEMA)):
                r = c.post(f"{self.cfg.write_url}/v1/tables", json={"name": name, "columns": cols})
                if r.status_code == 409:  # exists: make sure it is the table we expect
                    have = c.get(f"{self.cfg.read_url}/v1/tables/{name}").json()["table"]["schema"]["columns"]
                    if have != cols:
                        raise RuntimeError(f"table {name!r} exists with a different schema; pick another name")
                elif r.status_code != 201:
                    raise RuntimeError(f"create {name}: {r.status_code} {r.text}")

    # ---- producing --------------------------------------------------------

    def _send(self, client: httpx.Client, rec: BatchRecord, rows: list[dict]) -> None:
        body = {"idempotency_key": f"{self.cfg.producer}-{rec.table}-{rec.n}", "rows": rows}
        delay = 0.05
        while True:
            rec.attempts += 1
            try:
                r = client.post(f"{self.cfg.write_url}/v1/tables/{rec.table}/append", json=body)
                if r.status_code == 200:
                    rec.seq = r.json()["seq"]
                    rec.committed_at = time.monotonic()
                    return
                if r.status_code < 500 and r.status_code != 429:  # a client error will not fix itself
                    raise RuntimeError(f"append to {rec.table}: {r.status_code} {r.text}")
            except httpx.TransportError:
                pass
            with self._lock:
                self.retries += 1
            time.sleep(delay)
            delay = min(delay * 2, 1.0)

    def _produce(self, table: str, make_rows, rows_per_batch: int, t0: float) -> None:
        try:
            self._produce_loop(table, make_rows, rows_per_batch, t0)
        except BaseException as e:  # noqa: BLE001 - reported by run()
            self.errors.append(e)

    def _produce_loop(self, table: str, make_rows, rows_per_batch: int, t0: float) -> None:
        interval = 1.0 / self.cfg.rate
        with httpx.Client(headers=self.headers, timeout=10, transport=self.transport) as client:
            n = 0
            while not self.errors:  # stop if the other producer failed
                due = t0 + n * interval
                if due - t0 >= self.cfg.duration:
                    return
                wait = due - time.monotonic()
                if wait > 0:
                    time.sleep(wait)
                rows = make_rows(rows_per_batch)
                rec = BatchRecord(table, n, len(rows), sent_at=time.monotonic())
                with self._lock:
                    self.records.append(rec)
                self._send(client, rec, rows)
                n += 1

    # ---- visibility tracking ----------------------------------------------

    def _track(self) -> None:
        tables = (self.cfg.trades_table, self.cfg.quotes_table)
        with httpx.Client(headers=self.headers, timeout=5) as client:
            while not self._stop_tracking.is_set():
                for t in tables:
                    try:
                        visible = client.get(f"{self.cfg.read_url}/v1/tables/{t}").json()["table"]["visible_seq"]
                    except (httpx.HTTPError, KeyError, ValueError):
                        continue
                    now = time.monotonic()
                    with self._lock:
                        for rec in self.records:
                            if (rec.table == t and rec.visible_at is None and rec.seq is not None
                                    and rec.seq <= visible):
                                rec.visible_at = now
                time.sleep(0.01)

    def _all_visible(self) -> bool:
        with self._lock:
            return all(r.visible_at is not None for r in self.records)

    # ---- run --------------------------------------------------------------

    def run(self) -> Report:
        self.ensure_tables()
        # Separate generators so trades and quotes threads never share state.
        trades_mkt = Market(seed=self.cfg.seed)
        quotes_mkt = Market(seed=self.cfg.seed + 1)
        tracker = threading.Thread(target=self._track, daemon=True)
        tracker.start()
        t0 = time.monotonic()
        producers = [
            threading.Thread(target=self._produce, args=(self.cfg.trades_table, trades_mkt.trades,
                                                         self.cfg.trade_rows, t0)),
            threading.Thread(target=self._produce, args=(self.cfg.quotes_table, quotes_mkt.quotes,
                                                         self.cfg.quote_rows, t0)),
        ]
        for p in producers:
            p.start()
        for p in producers:
            p.join()
        if self.errors:
            self._stop_tracking.set()
            raise self.errors[0]
        sent_for = time.monotonic() - t0
        deadline = time.monotonic() + self.cfg.drain_timeout
        while not self._all_visible() and time.monotonic() < deadline:
            time.sleep(0.05)
        self._stop_tracking.set()
        tracker.join()
        return self.report(sent_for)

    def report(self, seconds: float) -> Report:
        recs = list(self.records)
        commit = [(r.committed_at - r.sent_at) * 1000 for r in recs if r.committed_at]
        visible = [(r.visible_at - r.sent_at) * 1000 for r in recs if r.visible_at]
        per_table = {}
        for t in {r.table for r in recs}:
            mine = [r for r in recs if r.table == t]
            per_table[t] = {
                "batches": len(mine), "rows": sum(r.rows for r in mine),
                "visible_latency": summarize([(r.visible_at - r.sent_at) * 1000 for r in mine if r.visible_at]),
            }
        return Report(
            batches=len(recs), rows=sum(r.rows for r in recs), seconds=seconds, retries=self.retries,
            not_visible=sum(1 for r in recs if r.visible_at is None),
            commit_latency=summarize(commit), visible_latency=summarize(visible), per_table=per_table,
        )
