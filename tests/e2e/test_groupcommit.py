"""Group commit against the real metadata cluster. See conftest.py."""

from __future__ import annotations

import threading
import uuid

import pytest

from superstore.groupcommit import GroupCommitter
from superstore.meta import DataFile


def new_file() -> DataFile:
    """Every append brings its own file, like the write API's do."""
    return DataFile(f"tables/none-{uuid.uuid4().hex}.parquet", 1, 1)


def staged(stack, table_id):
    with stack.meta.pool.connection() as conn:
        rows = conn.execute("SELECT seq, idempotency_key FROM staged_batches WHERE table_id = %s ORDER BY seq",
                            (table_id,)).fetchall()
        conn.rollback()
    return rows


@pytest.fixture
def tid(stack):
    """A table for batches that point at a file that does not exist. Afterwards
    they are marked as done, the way the commit benchmark does, so that no
    compactor in a later test (or a later run) tries to read them."""
    table_id = stack.table_id(stack.new_table())
    yield table_id
    with stack.meta.pool.connection() as conn:
        conn.execute("UPDATE staged_batches SET compacted_in = 0 WHERE table_id = %s AND compacted_in IS NULL",
                     (table_id,))
        conn.execute("UPDATE tables SET visible_seq = last_seq WHERE id = %s", (table_id,))
        conn.commit()


def test_stage_many_assigns_contiguous_seqs_and_respects_keys(stack, tid):
    first = stack.meta.stage_append_many(tid, [("a", new_file()), ("b", new_file()), (None, new_file())])
    assert [(r.seq, r.duplicate) for r in first] == [(1, False), (2, False), (3, False)]

    # "a" was staged before; "c" appears twice in the same group; None never dedupes.
    second = stack.meta.stage_append_many(tid, [(k, new_file()) for k in ("c", "a", "c", None, "d")])
    assert [(r.seq, r.duplicate) for r in second] == [(4, False), (1, True), (4, True), (5, False), (6, False)]
    assert [s for s, _ in staged(stack, tid)] == [1, 2, 3, 4, 5, 6]
    assert stack.meta.get_table_by_id(tid).last_seq == 6


def test_group_committer_batches_and_keeps_order(stack, tid):
    gc = GroupCommitter(stack.meta)
    results: dict[str, int] = {}
    lock = threading.Lock()

    def writer(i: int) -> None:
        for j in range(10):
            key = f"w{i}-{j}"
            r = gc.stage(tid, key, new_file())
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


def test_a_repeat_of_a_commit_whose_answer_was_lost_is_not_a_duplicate(stack, tid):
    """After a lost connection the same call runs again. It must find the batch
    it already stored, and tell the client that it stored it."""
    f, g = new_file(), new_file()
    assert stack.meta.stage_append(tid, "a", f).seq == 1
    again = stack.meta.stage_append(tid, "a", f)
    assert (again.seq, again.duplicate) == (1, False)
    many = stack.meta.stage_append_many(tid, [("a", f), ("b", g)])
    assert [(r.seq, r.duplicate) for r in many] == [(1, False), (2, False)]
    many = stack.meta.stage_append_many(tid, [("a", new_file()), ("b", g)])
    assert [(r.seq, r.duplicate) for r in many] == [(1, True), (2, False)]
    assert len(staged(stack, tid)) == 2
