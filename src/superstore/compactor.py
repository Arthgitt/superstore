"""The background compactor.

Writers only stage small Parquet files. The compactor turns them into
readable data:

1. Take the oldest pending batches of a table, in seq order.
2. Download and concatenate them into one larger Parquet file.
3. Upload that file under a fresh key.
4. Publish one new table version that adds the file and marks the batches
   compacted (meta.publish), in a single transaction.

It also merges small live data files into larger ones, so a table that gets
many small appends does not end up as thousands of tiny files.

Crash safety comes from the order of steps: nothing a reader can see changes
until step 4 commits. A crash anywhere before that leaves the batches pending
and at most an unreferenced file in object storage, so the next run redoes
the same work. A crash after step 4 has nothing left to redo. Either way no
row is lost or published twice.
"""

from __future__ import annotations

import io
import itertools
import logging
import os
import secrets
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pyarrow as pa
import pyarrow.parquet as pq

from . import metrics, parquet_writer
from .blob import BlobStore
from .limits import RateLimiter
from .meta import DataFile, MetaStore, NotFound, PublishConflict, StagedBatch

log = logging.getLogger("superstore.compactor")


@dataclass
class CompactorConfig:
    max_batches: int = 1000             # staged batches merged per publish
    max_rows: int = 2_000_000           # rows per output file from staged batches
    small_file_bytes: int = 8 << 20     # live files under this are "small"
    min_small_files: int = 8            # merge once this many small files exist
    target_file_bytes: int = 128 << 20  # stop merging small files past this
    gc_grace_seconds: float = 600       # keep unneeded objects this long (see collect_garbage)
    # Every publish makes a file. A table that never stops getting batches is
    # published this often per second at most, except in bursts and when a
    # backlog fills whole files.
    publish_rate: float = 5
    replaced_keep_seconds: float = 7 * 86400  # the old content of a replaced table
    retired_keep_seconds: float = 7 * 86400   # a retired table
    leftover_seconds: float = 86400           # an object nothing refers to (see sweep_leftovers)


def _crash_point(name: str) -> None:
    """Testing hook: if SUPERSTORE_CRASH_AT names this point, die at once the
    way a SIGKILL would: no cleanup, no exception handlers, no flush."""
    if os.environ.get("SUPERSTORE_CRASH_AT") == name:
        log.warning("crash point %s reached; exiting", name)
        os._exit(137)


class Compactor:
    def __init__(self, meta: MetaStore, blobs: BlobStore, cfg: CompactorConfig | None = None):
        self.meta = meta
        self.blobs = blobs
        self.cfg = cfg or CompactorConfig()
        self._publishes = RateLimiter(self.cfg.publish_rate)
        self._io_pool = ThreadPoolExecutor(max_workers=16, thread_name_prefix="compactor-io")
        self._tables_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="compactor-table")

    def _read_parquet(self, key: str) -> pa.Table:
        return pq.read_table(io.BytesIO(self.blobs.get(key)))

    def _new_key(self, table_id: int) -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"tables/{table_id}/data/{stamp}-{secrets.token_hex(8)}.parquet"

    def _read_batch(self, b: StagedBatch) -> pa.Table:
        return self._read_parquet(b.key) if b.inline is None else pq.read_table(io.BytesIO(b.inline))

    def _write(self, table_id: int, tables: list[pa.Table]) -> DataFile:
        # The schema is read after the files were chosen. Columns are only
        # added, so it has every column that any of them can have.
        schema = self.meta.get_table_by_id(table_id).schema
        merged = pa.concat_tables([schema.conform(t) for t in tables])
        data = parquet_writer.encode(merged)
        key = self._new_key(table_id)
        self.blobs.put(key, data)
        return DataFile(key, merged.num_rows, len(data))

    def compact_table(self, table_id: int) -> int | None:
        """Publish the oldest pending batches of one table. Returns the new
        version, or None if there was nothing to do or another compactor won."""
        return self._compact(table_id)[0]

    def _compact(self, table_id: int) -> tuple[int | None, bool]:
        """As compact_table, and whether there was more than one file's worth."""
        pending = self.meta.pending_batches(table_id, self.cfg.max_batches)
        if not pending:
            return None, False
        chosen, rows = [], 0
        for b in pending:
            if chosen and rows + b.row_count > self.cfg.max_rows:
                break
            chosen.append(b)
            rows += b.row_count

        more = len(chosen) < len(pending) or len(pending) == self.cfg.max_batches

        parts = list(self._io_pool.map(self._read_batch, chosen))
        _crash_point("after_download")
        try:
            new_file = self._write(table_id, parts)
        except NotFound:  # purged a moment ago
            return None, False
        _crash_point("after_upload")
        try:
            version = self.meta.publish(table_id, new_file, batches=chosen)
        except PublishConflict as e:
            log.info("table %s: lost publish race (%s); output %s is an orphan", table_id, e, new_file.key)
            return None, False
        _crash_point("after_publish")
        log.info("table %s: v%d compacted seq %d..%d (%d batches, %d rows, %d bytes)", table_id, version,
                 chosen[0].seq, chosen[-1].seq, len(chosen), new_file.row_count, new_file.size_bytes)
        return version, more

    def merge_small_files(self, table_id: int) -> int | None:
        """Rewrite small live files of a table as one larger file."""
        small = [f for f in self.meta.live_files(table_id) if f.size_bytes < self.cfg.small_file_bytes]
        if len(small) < self.cfg.min_small_files:
            return None
        chosen, size = [], 0
        for f in small:
            if chosen and size + f.size_bytes > self.cfg.target_file_bytes:
                break
            chosen.append(f)
            size += f.size_bytes
        if len(chosen) < 2:
            return None
        new_file = self._write(table_id, list(self._io_pool.map(self._read_parquet, [f.key for f in chosen])))
        _crash_point("merge_after_upload")
        try:
            version = self.meta.publish(table_id, new_file, replaces=chosen)
        except PublishConflict as e:
            log.info("table %s: merge lost race (%s)", table_id, e)
            return None
        log.info("table %s: v%d merged %d small files into one (%d rows)", table_id, version,
                 len(chosen), new_file.row_count)
        return version

    def compact_pending(self, paced: bool = False) -> int:
        """Drain the backlog of every table with pending batches. Tables are
        compacted in parallel, so a busy table does not hold up the others.
        When paced, a table that was published too often lately has to wait."""
        tables = self.meta.tables_with_pending()
        if not tables:
            return 0

        def drain(table_id: int) -> int:
            if paced and self._publishes.take(str(table_id)):
                return 0
            n, more = 0, True
            while more:
                version, more = self._compact(table_id)
                n += version is not None
            return n

        return sum(self._tables_pool.map(drain, tables))

    def collect_garbage(self) -> int:
        """Delete objects that nothing will read again: data files replaced by
        a merge and staging files of compacted batches.

        Nothing is deleted when it stops being needed. A query resolves its
        snapshot (a list of files) first and downloads the files after, so a
        query that started just before a merge may still fetch a file the
        merge replaced. Objects are only deleted once the version that made
        them unneeded is older than gc_grace_seconds. The object is deleted
        before its row is marked, so a pass that dies half way is repeated by
        the next one; deleting a missing object is not an error.
        Returns the number of objects deleted."""
        data, staging = self.meta.gc_candidates(self.cfg.gc_grace_seconds, self.cfg.replaced_keep_seconds)
        keys = [k for _, k in data] + [k for _, _, k in staging]
        if not keys:
            return 0
        list(self._io_pool.map(self.blobs.delete, keys))
        _crash_point("gc_after_delete")
        self.meta.mark_purged(data, staging)
        log.info("gc: deleted %d replaced data files and %d staging files", len(data), len(staging))
        return len(keys)

    def clean_up_tables(self) -> int:
        """Drop unfinished replacements, and delete tables that were retired
        long enough ago."""
        return self.meta.drop_old_uploads() + self.meta.purge_retired(self.cfg.retired_keep_seconds)

    def sweep_leftovers(self) -> int:
        """Delete objects that no metadata refers to: uploads whose commit
        never came because of a crash, output of a compaction that lost a
        race, and the files of deleted tables.

        This is the one place that deletes something because it is NOT
        mentioned anywhere, so it is careful:
        - Only objects older than leftover_seconds, far longer than any upload
          takes to be committed.
        - The references are read after the listing, so whatever was committed
          in between counts.
        - Objects of a table id that this warehouse never had are left alone.
          After a loss of the metadata, the bucket keeps everything.
        - Not for a while after a restore, which may have gone further back
          than intended, and not during a backup.
        """
        restored = self.meta.last_restore()
        now = datetime.now(timezone.utc)
        if restored and now - restored < timedelta(seconds=self.cfg.retired_keep_seconds):
            return 0
        oldest = now - timedelta(seconds=self.cfg.leftover_seconds)
        deleted = 0
        for prefix, objects in itertools.groupby(self.blobs.list("tables/"), lambda o: o[0].split("/")[1]):
            old = [key for key, written in objects if written < oldest]
            if not old or not prefix.isdigit():
                continue
            used = self.meta.referenced(int(prefix))
            if used is None:
                log.warning("sweep: tables/%s/ belongs to no table of this warehouse; left alone", prefix)
                continue
            leftovers = [key for key in old if key not in used]
            if self.meta.backup_running():  # it may still copy files of a table deleted since it began
                return deleted
            list(self._io_pool.map(self.blobs.delete, leftovers))
            deleted += len(leftovers)
        if deleted:
            log.info("sweep: deleted %d leftover objects", deleted)
        return deleted

    def merge_all(self) -> int:
        return sum(1 for t in self.meta.list_tables() if self.merge_small_files(t.id) is not None)

    def run_once(self) -> int:
        """One full pass: publish pending batches, then merge small files.
        Returns the number of versions published."""
        return self.compact_pending() + self.merge_all()

    def run_forever(self, interval: float = 0.05, stop: threading.Event | None = None,
                    merge_interval: float = 1.0, gc_interval: float = 30.0, sweep_interval: float = 3600.0) -> None:
        """Several loops. The freshness loop publishes staged batches and decides
        write-to-visible latency, so it polls often and does nothing else.
        Small-file merging rewrites older data and garbage collection deletes
        what nothing reads any more; none of that is latency sensitive, so it
        runs in threads of its own and never delays new batches."""
        stop = stop or threading.Event()

        def loop(name: str, step, idle: float) -> None:
            while not stop.is_set():
                try:
                    if step() == 0:
                        stop.wait(idle)
                except Exception:  # noqa: BLE001 - keep the loop alive; the next pass retries
                    log.exception("%s pass failed", name)
                    metrics.LOOP_ERRORS.labels(name).inc()
                    stop.wait(min(idle * 5, 300))

        log.info("compactor started (poll %.2fs, merge every %.1fs)", interval, merge_interval)
        others = [threading.Thread(target=loop, args=args, daemon=True, name=args[0]) for args in (
            ("merge", self.merge_all, merge_interval),
            ("gc", self.collect_garbage, gc_interval),
            ("tables", self.clean_up_tables, gc_interval),
            ("sweep", self.sweep_leftovers, sweep_interval),
        )]
        watcher = threading.Thread(target=self._report_health, args=(stop,), daemon=True, name="health")
        for t in others:
            t.start()
        watcher.start()
        loop("compaction", lambda: self.compact_pending(paced=True), interval)
        for t in others:
            t.join()

    def _report_health(self, stop: threading.Event, interval: float = 10.0) -> None:
        while not stop.is_set():
            try:
                h = self.meta.health()
                metrics.TABLES.set(h["tables"])
                metrics.PENDING.set(h["pending"])
                metrics.OLDEST_PENDING.set(max(0.0, h["oldest_seconds"]))
                metrics.LAST_BACKUP.set(h["last_backup"])
                metrics.METADATA_UP.set(1)
            except Exception as e:  # noqa: BLE001
                metrics.METADATA_UP.set(0)
                log.warning("health check failed: %s", e)
            stop.wait(interval)

    def run_in_thread(self, interval: float = 0.05) -> tuple[threading.Thread, threading.Event]:
        stop = threading.Event()
        t = threading.Thread(target=self.run_forever, args=(interval, stop), daemon=True)
        t.start()
        return t, stop


def wait_visible(meta: MetaStore, table_id: int, seq: int, timeout: float) -> bool:
    """Block until batch `seq` of a table is readable, or the timeout passes."""
    deadline = time.monotonic() + timeout
    delay = 0.01
    while True:
        if meta.get_table_by_id(table_id).visible_seq >= seq:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(delay)
        delay = min(delay * 2, 0.1)
