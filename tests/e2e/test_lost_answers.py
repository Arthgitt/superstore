"""Commits whose answer never arrives, and nodes that hang. The outage tests
do this for real by killing containers; here it happens on every call, so each
kind of write is known to survive it. See conftest.py."""

from __future__ import annotations

import time

import psycopg
import pytest

from conftest import META_DSN
from superstore.acl import AccessStore
from superstore.db import Database, MetadataUnavailable
from superstore.groupcommit import GroupCommitter
from superstore.meta import AlreadyExists, MetaStore
from superstore.schema import Column, Schema
from test_groupcommit import new_file, staged

SCHEMA = Schema((Column("n", "int64"),))


@pytest.fixture
def lossy(stack):
    """A metadata store where every first try commits and then loses the connection."""
    meta = MetaStore(META_DSN)
    real = meta.db.call

    def call(fn, **kw):
        tries = 0

        def commits_then_breaks(conn):
            nonlocal tries
            tries += 1
            out = fn(conn)
            if tries == 1:
                raise psycopg.OperationalError("server closed the connection unexpectedly")
            return out

        return real(commits_then_breaks, **kw)

    meta.db.call = call
    yield meta
    meta.close()


def test_every_write_survives_a_lost_answer(stack, lossy):
    name = f"lost_{time.time_ns()}"
    table = lossy.create_table(name, SCHEMA)
    assert stack.meta.get_table(name).id == table.id
    with pytest.raises(AlreadyExists):
        lossy.create_table(name, SCHEMA)

    files = [new_file() for _ in range(4)]
    one = lossy.stage_append(table.id, None, files[0])
    assert (one.seq, one.duplicate) == (1, False)
    many = lossy.stage_append_many(table.id, [(None, files[1]), ("k", files[2])])
    assert [(r.seq, r.duplicate) for r in many] == [(2, False), (3, False)]
    grouped = GroupCommitter(lossy).stage(table.id, "k", files[3])
    assert (grouped.seq, grouped.duplicate) == (3, True)
    assert [s for s, _ in staged(stack, table.id)] == [1, 2, 3]

    batches = lossy.pending_batches(table.id, 10)
    assert lossy.publish(table.id, new_file(), batches=batches) == 1
    t = stack.meta.get_table(name)
    assert (t.current_version, t.visible_seq, len(stack.meta.live_files(table.id))) == (1, 3, 1)

    access = AccessStore(lossy)
    key = access.create_principal(name)
    assert AccessStore(stack.meta).authenticate(key).name == name
    with pytest.raises(AlreadyExists):
        access.create_principal(name)

    # Changes to the table are made once, and logged once.
    assert len(lossy.add_columns(table, [Column("x", "int64")]).schema.columns) == 2
    with pytest.raises(AlreadyExists):
        lossy.add_columns(table, [Column("n", "int64")])
    upload = lossy.begin_replace(table)
    assert lossy.add_part(table.id, upload, 0, new_file())
    assert lossy.commit_replace(table, upload, 1) == 3
    access.grant(table, name, "read", "admin")
    assert access.revoke(table, name, "read")
    lossy.retire(table)
    lossy.restore_table(table)
    lossy.retire(table)
    lossy.start_purge(table.id)
    lossy.purge_retired(3600)
    assert [e["action"] for e in stack.meta.events(table.id)][::-1] == [
        "create", "add_columns", "replace", "grant", "revoke", "retire", "restore", "retire", "purge"]


def test_a_statement_that_hangs_is_cut_off(stack):
    db = Database(META_DSN, op_timeout=0.5, retry_for=2)
    try:
        start = time.monotonic()
        with pytest.raises(MetadataUnavailable):
            db.call(lambda conn: conn.execute("SELECT pg_sleep(30)"))
        assert time.monotonic() - start < 5
        assert db.call(lambda conn: conn.execute("SELECT 1").fetchone()) == (1,)
    finally:
        db.close()


def test_mistakes_are_not_retried(stack):
    calls = []

    def wrong(conn):
        calls.append(1)
        conn.execute("SELECT * FROM no_such_table")

    with pytest.raises(psycopg.errors.UndefinedTable):
        stack.meta.db.call(wrong)
    assert len(calls) == 1
