"""Crash-recovery tests: kill the compactor mid-run, then check that nothing
is lost or doubled.

The compactor runs as a real child process (`superstore compactor`). Two
kinds of crash are tested:

- At each named step (SUPERSTORE_CRASH_AT), the process calls os._exit, which,
  like SIGKILL, skips every cleanup handler.
- At random moments, with SIGKILL from outside, while writers keep writing.
"""

from __future__ import annotations

import os
import random
import signal
import subprocess
import sys
import threading
import time

import httpx
import pytest

from conftest import META_DSN, S3_ENDPOINT


def compactor_process(**env) -> subprocess.Popen:
    full_env = os.environ | {
        "SUPERSTORE_META_DSN": META_DSN,
        "SUPERSTORE_S3_ENDPOINT": S3_ENDPOINT,
        "SUPERSTORE_COMPACT_INTERVAL": "0.05",
    } | env
    return subprocess.Popen([sys.executable, "-m", "superstore.cli", "compactor"], env=full_env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def visible_rows(stack, table: str) -> int:
    """Rows a reader should see right now: the sum over published batches."""
    t = stack.meta.get_table(table)
    with stack.meta.pool.connection() as conn:
        n = conn.execute("SELECT coalesce(sum(row_count), 0) FROM staged_batches "
                         "WHERE table_id = %s AND seq <= %s", (t.id, t.visible_seq)).fetchone()[0]
        conn.rollback()
    return n


@pytest.mark.parametrize("point", ["after_download", "after_upload", "after_publish"])
def test_crash_at_each_step(stack, point):
    table = stack.new_table()
    for i in range(6):
        stack.append(table, f"b{i}", 7, 1)

    proc = compactor_process(SUPERSTORE_CRASH_AT=point)
    assert proc.wait(timeout=60) == 137, "compactor should have died at the crash point"

    # Whatever state the crash left must be consistent: readers see exactly
    # the published batches, never a partial one.
    t = stack.meta.get_table(table)
    expected_visible = 42 if point == "after_publish" else 0
    assert t.visible_seq == (6 if point == "after_publish" else 0)
    assert stack.count(table)[0] == visible_rows(stack, table) == expected_visible

    # A clean run finishes the job: every row exactly once.
    stack.compactor().run_once()
    assert stack.count(table) == (42, 42)
    assert stack.rows_per_batch(table) == {f"b{i}": 7 for i in range(6)}


def test_crash_during_small_file_merge(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor()
    for i in range(4):
        stack.append(table, f"b{i}", 3, 1)
        c.compact_table(tid)
    before = len(stack.meta.live_files(tid))

    proc = compactor_process(SUPERSTORE_CRASH_AT="merge_after_upload", SUPERSTORE_MIN_SMALL_FILES="4")
    assert proc.wait(timeout=60) == 137
    assert len(stack.meta.live_files(tid)) == before  # merge never published
    assert stack.count(table) == (12, 12)

    assert stack.compactor(min_small_files=4).merge_small_files(tid) is not None
    assert len(stack.meta.live_files(tid)) == 1
    assert stack.count(table) == (12, 12)


def test_random_sigkill_while_writing(stack):
    """Writers keep appending (and retrying) while the compactor is killed
    with SIGKILL at random moments and restarted. Afterwards every batch
    appears exactly once."""
    table = stack.new_table()
    rng = random.Random(42)
    n_batches, rows_per = 300, 5
    done = threading.Event()

    def writer():
        with httpx.Client() as client:
            for i in range(n_batches):
                stack.append(table, f"b{i}", rows_per, 1, client=client)
                if rng.random() < 0.2:  # some clients retry after a timeout
                    stack.append(table, f"b{i}", rows_per, 1, client=client)
        done.set()

    w = threading.Thread(target=writer)
    w.start()
    kills = 0
    while not done.is_set() or kills < 10:
        proc = compactor_process()
        # Long enough to start up (~1 s) and get some work done, short enough
        # to land in the middle of a compaction pass fairly often.
        time.sleep(rng.uniform(0.8, 2.0))
        proc.send_signal(signal.SIGKILL)
        proc.wait()
        kills += 1
        # Between crashes, readers must always see a consistent prefix.
        assert stack.count(table)[0] == visible_rows(stack, table)
    w.join()
    published_during_chaos = stack.meta.get_table(table).current_version
    assert published_during_chaos > 1, "the compactor should have made progress between kills"

    stack.compactor().run_once()
    assert stack.count(table) == (n_batches * rows_per, n_batches * rows_per)
    assert stack.rows_per_batch(table) == {f"b{i}": rows_per for i in range(n_batches)}
    print(f"\n{kills} SIGKILLs, {published_during_chaos} versions published between them")
