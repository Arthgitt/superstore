"""Small writes do not leave piles of small objects, and objects that a crash
left behind go away. See conftest.py."""

from __future__ import annotations

import dataclasses
import secrets
import time
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from conftest import _serve, batch
from superstore import write_api
from superstore.backup import _Lease
from superstore.compactor import Compactor, CompactorConfig
from superstore.groupcommit import GroupCommitter
from superstore.limits import Limits
from superstore.meta import inline_file


def objects(stack, tid: int) -> list[str]:
    return [k for k, _ in stack.blobs.list(f"tables/{tid}/")]


def big_batch(n: int = 3000) -> dict:
    return {"rows": [{"batch": secrets.token_hex(16), "qty": 1} for _ in range(n)]}


def test_small_appends_make_no_objects(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    with httpx.Client() as client:
        answers = [stack.append(table, f"k{i}", 1, 1, client) for i in range(50)]
    assert not any("staged_file" in a for a in answers)
    assert objects(stack, tid) == []
    assert stack.append(table, "k7", 1, 1)["duplicate"]
    stack.compactor().compact_table(tid)
    assert len(objects(stack, tid)) == 1
    assert stack.rows_per_batch(table) == {f"k{i}": 1 for i in range(50)}
    # The bytes are gone once they are in the file; the batch is still known.
    left = stack.meta._read("SELECT count(*) AS n, count(inline_data) AS data, count(staging_purged_at) AS purged "
                            "FROM staged_batches WHERE table_id = %s", (tid,), one=True)
    assert left == {"n": 50, "data": 0, "purged": 50}
    assert stack.append(table, "k7", 1, 1)["duplicate"]


def test_large_appends_go_to_the_object_store(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    r = httpx.post(f"{stack.write}/v1/tables/{table}/append", json=big_batch(), headers=stack.auth()).json()
    assert objects(stack, tid) == [r["staged_file"]]
    stack.append(table, "small", 2, 1)
    stack.compactor().compact_table(tid)
    assert stack.count(table) == (3002, 3002)


def test_groups_are_limited_by_size():
    c = GroupCommitter(None, max_bytes=100)
    size = lambda *sizes: c._group_size([(None, inline_file(b"x" * s, 1), None) for s in sizes])  # noqa: E731
    assert size(40, 40, 40) == 2
    assert size(500, 1) == 1
    assert size(1) == 1
    assert size(50, 50) == 2


def test_writers_wait_when_the_compactor_falls_behind(stack):
    url, server = _serve(write_api.create_app(stack.meta, stack.blobs, limits=Limits(max_pending=3)))
    slow = dataclasses.replace(stack, write=url)
    table = stack.new_table()
    for i in range(3):
        slow.append(table, f"k{i}", 1, 1)
    r = httpx.post(f"{url}/v1/tables/{table}/append", json=batch("k3", 1, 1), headers=stack.auth())
    assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1
    assert slow.append(table, "k1", 1, 1)["duplicate"]  # already stored, so never refused
    stack.compactor().compact_table(stack.table_id(table))
    slow.append(table, "k3", 1, 1)
    server.should_exit = True


def test_a_busy_table_is_published_at_a_steady_pace(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor(publish_rate=2)
    published = 0
    start = time.monotonic()
    i = 0
    while time.monotonic() - start < 3:
        stack.append(table, f"k{i}", 1, 1)
        before = stack.meta.get_table_by_id(tid).current_version
        c.compact_pending(paced=True)
        published += stack.meta.get_table_by_id(tid).current_version - before
        i += 1
    took = time.monotonic() - start
    assert i > published
    assert 4 <= published <= 4 + 2 * took + 1  # a burst, then the rate


def test_leftovers_are_deleted(stack):
    table = stack.new_table()
    tid = stack.table_id(table)
    c = stack.compactor()
    staged = httpx.post(f"{stack.write}/v1/tables/{table}/append", json=big_batch(), headers=stack.auth()).json()
    rid = stack.meta.begin_replace(stack.meta.get_table(table))
    httpx.put(f"{stack.write}/v1/tables/{table}/replace/{rid}/parts/0", json=big_batch(10),
              headers=stack.auth()).raise_for_status()
    c.compact_table(tid)
    needed = set(objects(stack, tid))
    assert len(needed) == 3 and staged["staged_file"] in needed

    # What a crash between the upload and the commit leaves, and the files of
    # a table that this metadata knows nothing about.
    orphans = [f"tables/{tid}/staging/lost.parquet", f"tables/{tid}/data/lost.parquet"]
    stranger = f"tables/{tid + 1}/data/unknown.parquet"
    for key in [*orphans, stranger]:
        stack.blobs.put(key, b"x")
    time.sleep(1.1)  # S3 has whole seconds

    c.sweep_leftovers()  # all too young
    assert set(objects(stack, tid)) == needed | set(orphans)

    now = stack.compactor(leftover_seconds=0)
    with _Lease(stack.meta):
        now.sweep_leftovers()
    assert set(objects(stack, tid)) == needed | set(orphans)

    now.sweep_leftovers()
    assert set(objects(stack, tid)) == needed
    assert objects(stack, tid + 1) == [stranger]
    stack.blobs.delete(stranger)
    assert stack.count(table) == (3000, 3000)


def test_no_sweep_right_after_a_restore():
    class Meta:
        def last_restore(self):
            return datetime.now(timezone.utc) - timedelta(days=6)

    assert Compactor(Meta(), None, CompactorConfig()).sweep_leftovers() == 0  # does not even look
    with pytest.raises(AttributeError):
        Compactor(Meta(), None, CompactorConfig(retired_keep_seconds=60)).sweep_leftovers()
