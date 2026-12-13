"""Commit throughput benchmark for the write path's metadata commit.

Measures staged-append commits per second and their latency against the real
CockroachDB cluster, varying:

- writers: concurrent appenders;
- tables: all writers on one table, or spread over many;
- mode: `plain` (one transaction per append) or `group` (group commit).

Only the metadata commit is timed. Parquet encoding and the object-store
upload happen before it and run fully in parallel, so they are left out to
keep the measurement about the part that serializes.

Every staged batch in a run points at one tiny real Parquet file, so a
running compactor cannot trip over it, and at the end the run's batches are
marked compacted. Stop the compactor anyway for clean numbers.
"""

from __future__ import annotations

import itertools
import threading
import time
import uuid
from dataclasses import dataclass

import pyarrow as pa

from . import parquet_writer
from .blob import BlobStore
from .groupcommit import GroupCommitter
from .ingest import summarize
from .meta import DataFile, MetaStore
from .schema import Column, Schema

BENCH_SCHEMA = Schema((Column("x", "int64"),))


@dataclass
class Point:
    mode: str
    tables: int
    writers: int
    commits: int
    seconds: float
    latency: dict
    avg_group: float | None

    @property
    def rate(self) -> float:
        return self.commits / self.seconds

    def row(self) -> dict:
        return {"mode": self.mode, "tables": self.tables, "writers": self.writers,
                "commits_per_s": round(self.rate, 1), **{k: v for k, v in self.latency.items() if k != "n"},
                "avg_group": self.avg_group}


class CommitBench:
    def __init__(self, meta: MetaStore, blobs: BlobStore, owner: str = "admin"):
        self.meta = meta
        self.run_id = uuid.uuid4().hex[:8]
        self.owner = owner
        self.file = self._upload_placeholder(blobs)
        self.table_ids: list[int] = []

    def _upload_placeholder(self, blobs: BlobStore) -> DataFile:
        data = parquet_writer.encode(pa.table({"x": pa.array([1], pa.int64())}))
        key = f"bench/{self.run_id}/one-row.parquet"
        blobs.put(key, data)
        return DataFile(key, 1, len(data))

    def make_tables(self, n: int) -> list[int]:
        ids = []
        for i in range(n):
            t = self.meta.create_table(f"bench_{self.run_id}_{len(self.table_ids) + i}", BENCH_SCHEMA, self.owner)
            ids.append(t.id)
        self.table_ids += ids
        return ids

    def run_point(self, mode: str, tables: list[int], writers: int, duration: float,
                  warmup: float = 1.0) -> Point:
        committer = GroupCommitter(self.meta) if mode == "group" else None
        counter = itertools.count()
        stop = threading.Event()
        measuring = threading.Event()
        latencies: list[list[float]] = [[] for _ in range(writers)]
        commits = [0] * writers
        errors: list[str] = []

        def writer(i: int) -> None:
            table = tables[i % len(tables)]
            while not stop.is_set():
                key = f"{self.run_id}-{next(counter)}"
                t0 = time.perf_counter()
                try:
                    if committer:
                        committer.stage(table, key, self.file)
                    else:
                        self.meta.stage_append(table, key, self.file)
                except Exception as e:  # noqa: BLE001 - count it, keep the load steady
                    errors.append(repr(e))
                    continue
                if measuring.is_set():
                    latencies[i].append((time.perf_counter() - t0) * 1000)
                    commits[i] += 1

        threads = [threading.Thread(target=writer, args=(i,)) for i in range(writers)]
        for t in threads:
            t.start()
        time.sleep(warmup)
        g0, n0 = (committer.groups, committer.items) if committer else (0, 0)
        measuring.set()
        start = time.perf_counter()
        time.sleep(duration)
        measuring.clear()
        elapsed = time.perf_counter() - start
        g1, n1 = (committer.groups, committer.items) if committer else (0, 0)
        stop.set()
        for t in threads:
            t.join()
        avg_group = round((n1 - n0) / (g1 - g0), 1) if committer and g1 > g0 else None
        if errors:
            raise RuntimeError(f"{len(errors)} commits failed, first: {errors[0]}")
        return Point(mode, len(tables), writers, sum(commits), elapsed,
                     summarize([x for xs in latencies for x in xs]), avg_group)

    def cleanup(self) -> None:
        """Mark this run's batches as published so nothing tries to compact them."""
        if not self.table_ids:
            return
        with self.meta.pool.connection() as conn:
            conn.execute("UPDATE staged_batches SET compacted_in = 0 WHERE table_id = ANY(%s) "
                         "AND compacted_in IS NULL", (self.table_ids,))
            conn.execute("UPDATE tables SET visible_seq = last_seq WHERE id = ANY(%s)", (self.table_ids,))
            conn.commit()


def markdown(points: list[Point]) -> str:
    points = sorted(points, key=lambda p: (p.tables, p.mode != "plain", p.writers))
    lines = ["| mode | tables | writers | commits/s | p50 ms | p99 ms | avg group |",
             "| --- | --- | --- | --- | --- | --- | --- |"]
    for p in points:
        lat = p.latency
        lines.append(f"| {p.mode} | {p.tables} | {p.writers} | {p.rate:,.0f} | {lat.get('p50_ms', '-')} | "
                     f"{lat.get('p99_ms', '-')} | {p.avg_group or '-'} |")
    return "\n".join(lines)
