"""Group commit against the real metadata cluster. See conftest.py."""

from __future__ import annotations

import threading

from superstore.groupcommit import GroupCommitter
from superstore.meta import DataFile


def staged(stack, table_id):
    with stack.meta.pool.connection() as conn:
        rows = conn.execute("SELECT seq, idempotency_key FROM staged_batches WHERE table_id = %s ORDER BY seq",
                            (table_id,)).fetchall()
        conn.rollback()
    return rows


def test_stage_many_assigns_contiguous_seqs_and_respects_keys(stack):
    tid = stack.table_id(stack.new_table())
    f = DataFile("tables/none.parquet", 1, 1)
    first = stack.meta.stage_append_many(tid, [("a", f), ("b", f), (None, f)])
    assert [(r.seq, r.duplicate) for r in first] == [(1, False), (2, False), (3, False)]

    # "a" was staged before; "c" appears twice in the same group; None never dedupes.
    second = stack.meta.stage_append_many(tid, [("c", f), ("a", f), ("c", f), (None, f), ("d", f)])
    assert [(r.seq, r.duplicate) for r in second] == [(4, False), (1, True), (4, True), (5, False), (6, False)]
    assert [s for s, _ in staged(stack, tid)] == [1, 2, 3, 4, 5, 6]
    assert stack.meta.get_table_by_id(tid).last_seq == 6


def test_group_committer_batches_and_keeps_order(stack):
    tid = stack.table_id(stack.new_table())
    gc = GroupCommitter(stack.meta)
    f = DataFile("tables/none.parquet", 1, 1)
    results: dict[str, int] = {}
    lock = threading.Lock()

    def writer(i: int) -> None:
        for j in range(10):
            key = f"w{i}-{j}"
            r = gc.stage(tid, key, f)
            with lock:
                results[key] = r.seq

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(32)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert sorted(results.values()) == list(range(1, 321))  # every append got its own seq
    assert gc.items == 320 and gc.groups < 320               # and some shared a transaction
    # Each writer's own appends kept their order.
    for i in range(32):
        seqs = [results[f"w{i}-{j}"] for j in range(10)]
        assert seqs == sorted(seqs)
    assert {k for _, k in staged(stack, tid)} == set(results)
