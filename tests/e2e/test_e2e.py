"""End-to-end tests of the write path, compaction and reads. See conftest.py."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import httpx


def test_committed_but_not_visible_until_compacted(stack):
    table = stack.new_table()
    a1 = stack.append(table, "k1", 3, 1)
    a2 = stack.append(table, "k2", 5, 10)
    assert (a1["seq"], a2["seq"]) == (1, 2)
    assert a1["committed"] and not a1["visible"]

    # Committed, durable and ordered, but readers still see the empty table.
    assert stack.count(table) == (0, 0)

    v = stack.compactor().compact_table(stack.table_id(table))
    assert v == 1  # both batches published in one version
    assert stack.count(table) == (8, 53)
    t = stack.meta.get_table(table)
    assert (t.last_seq, t.visible_seq, t.current_version) == (2, 2, 1)


def test_read_by_version_and_idempotent_retries(stack):
    table = stack.new_table()
    c = stack.compactor()
    tid = stack.table_id(table)
    stack.append(table, "k1", 3, 1)
    c.compact_table(tid)
    stack.append(table, "k2", 5, 10)
    c.compact_table(tid)

    dup = stack.append(table, "k1", 3, 1)
    assert dup["duplicate"] and dup["seq"] == 1 and dup["visible"]
    assert c.compact_table(tid) is None  # the retry staged nothing

    assert stack.count(table, 0) == (0, 0)
    assert stack.count(table, 1) == (3, 3)
    assert stack.count(table, 2) == (8, 53)
    assert stack.query(f"SELECT * FROM {table}", {table: 99}).status_code == 404


def test_wait_visible_with_background_compactor(stack):
    table = stack.new_table()
    thread, stop = stack.compactor().run_in_thread(interval=0.05)
    try:
        r = stack.append(table, "k1", 4, 1, wait_visible=10)
        assert r["visible"]
        assert stack.count(table) == (4, 4)  # read-your-writes after waiting
    finally:
        stop.set()
        thread.join()


def test_bad_rows_are_rejected(stack):
    table = stack.new_table()
    r = httpx.post(f"{stack.write}/v1/tables/{table}/append", json={"rows": [{"batch": "x", "bogus": 1}]},
                   headers=stack.auth())
    assert r.status_code == 400 and "unknown column" in r.text


def test_concurrent_appends_are_ordered(stack):
    """Concurrent appends to one table are totally ordered: seqs are exactly
    1..N with no gaps or repeats, and every row is visible once."""
    table = stack.new_table()
    writers = 24

    def write(i: int) -> int:
        with httpx.Client() as c:
            # Each writer retries its own batch once, as a flaky client would.
            for _ in range(2):
                r = stack.append(table, f"w{i}", 10, 1, client=c)
            return r["seq"]

    with ThreadPoolExecutor(writers) as pool:
        seqs = sorted(pool.map(write, range(writers)))
    assert seqs == list(range(1, writers + 1))
    stack.compactor().run_once()
    assert stack.count(table) == (writers * 10, writers * 10)


def test_small_files_are_merged_and_old_versions_still_read(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor(min_small_files=4)
    for i in range(5):
        stack.append(table, f"k{i}", 2, 1)
        c.compact_table(tid)
    assert len(stack.meta.live_files(tid)) == 5

    v = c.merge_small_files(tid)
    assert v == 6
    assert len(stack.meta.live_files(tid)) == 1
    assert stack.count(table) == (10, 10)
    # Version 5 still lists the five original files: time travel survives merging.
    assert stack.count(table, 5) == (10, 10)
    assert stack.count(table, 3) == (6, 6)


def test_racing_compactors_never_double_publish(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    stop = threading.Event()

    def compact_loop():
        c = stack.compactor(max_batches=3)
        while not stop.is_set():
            c.compact_table(tid)

    racers = [threading.Thread(target=compact_loop) for _ in range(3)]
    for t in racers:
        t.start()
    with httpx.Client() as client:
        for i in range(30):
            stack.append(table, f"b{i}", 5, 1, client=client)
    stop.set()
    for t in racers:
        t.join()
    stack.compactor().run_once()

    assert stack.count(table) == (150, 150)
    assert stack.rows_per_batch(table) == {f"b{i}": 5 for i in range(30)}


def test_read_surface_is_locked_down(stack):
    for sql in ["SELECT * FROM read_parquet('/etc/passwd')",
                "SELECT * FROM information_schema.tables",
                "DROP TABLE x"]:
        assert stack.query(sql).status_code == 400, sql
