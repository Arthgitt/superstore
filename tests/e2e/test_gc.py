"""Garbage collection of replaced data files and compacted staging files.
See conftest.py."""

from __future__ import annotations

import dataclasses
import time

import pytest
from botocore.exceptions import ClientError

from conftest import _serve
from superstore import write_api
from superstore.limits import Limits
from superstore.meta import VersionExpired


@pytest.fixture(scope="module")
def stack(stack):
    """Like the shared one, but every append makes a staging file."""
    url, server = _serve(write_api.create_app(stack.meta, stack.blobs, limits=Limits(inline_bytes=0)))
    yield dataclasses.replace(stack, write=url)
    server.should_exit = True


def exists(stack, key: str) -> bool:
    try:
        stack.blobs.s3.head_object(Bucket=stack.blobs.bucket, Key=key)
        return True
    except ClientError:
        return False


def staging_keys(stack, tid: int) -> list[str]:
    with stack.meta.pool.connection() as conn:
        rows = conn.execute("SELECT file_key FROM staged_batches WHERE table_id = %s ORDER BY seq",
                            (tid,)).fetchall()
        conn.rollback()
    return [r[0] for r in rows]


def merged_table(stack, grace: float):
    """A table with five small files merged into one: version 5 reads the five
    originals, version 6 the merged file."""
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor(min_small_files=4, gc_grace_seconds=grace)
    for i in range(5):
        stack.append(table, f"k{i}", 2, 1)
        c.compact_table(tid)
    old_files = stack.meta.snapshot(tid, 5)
    assert c.merge_small_files(tid) == 6
    return table, tid, c, old_files


def test_replaced_files_outlive_the_grace_period(stack):
    table, tid, c, old_files = merged_table(stack, grace=3600)

    # A query that resolved version 5 just before the merge committed is
    # still downloading its files. Nothing it needs may disappear.
    assert c.collect_garbage() == 0
    assert all(exists(stack, f.key) for f in old_files)
    assert stack.count(table, 5) == (10, 10)
    assert all(exists(stack, k) for k in staging_keys(stack, tid))


def test_garbage_is_deleted_after_the_grace_period(stack):
    table, tid, c, old_files = merged_table(stack, grace=1.0)
    staged = staging_keys(stack, tid)
    live = stack.meta.live_files(tid)
    assert len(live) == 1

    time.sleep(1.5)
    # A pass that died after deleting an object but before recording it is
    # simply repeated: deleting a missing object is not an error.
    stack.blobs.delete(old_files[0].key)
    # Collection is cluster-wide, so other tests' garbage may go too.
    assert c.collect_garbage() >= len(old_files) + len(staged)
    data, staging = stack.meta.gc_candidates(0)
    assert not [k for t, k in data if t == tid] and not [k for t, _, k in staging if t == tid]

    assert not any(exists(stack, f.key) for f in old_files)
    assert not any(exists(stack, k) for k in staged)
    # The current version is untouched.
    assert exists(stack, live[0].key)
    assert stack.count(table) == (10, 10)
    # Versions that needed a deleted file are gone, with a clear error.
    with pytest.raises(VersionExpired):
        stack.meta.snapshot(tid, 5)
    r = stack.query(f"SELECT count(*) FROM {table}", {table: 3})
    assert r.status_code == 410, r.text
    assert "retention" in r.json()["detail"]
    # The staged rows stay, so a retried append is still recognised.
    again = stack.append(table, "k1", 2, 1)
    assert again["seq"] == 2 and again["duplicate"]


def test_live_files_are_never_collected(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor(gc_grace_seconds=0)
    stack.append(table, "a", 3, 1)
    c.compact_table(tid)
    stack.append(table, "b", 3, 1)
    c.compact_table(tid)
    time.sleep(0.5)
    c.collect_garbage()
    for f in stack.meta.live_files(tid):
        assert exists(stack, f.key)
    assert stack.count(table) == (6, 6)
    assert stack.count(table, 1) == (3, 3)  # no merge happened, so every version still reads
