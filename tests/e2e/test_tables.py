"""Changing tables: adding columns, replacing the content, retiring and
deleting, and the log of who did what. See conftest.py."""

from __future__ import annotations

import threading
import time
from datetime import datetime

import httpx
import pytest

from conftest import ADMIN_KEY
from superstore.meta import PublishConflict
from superstore_client import Conflict, NotFound, PermissionDenied, Superstore, SuperstoreError, VersionExpired

COLUMNS = {"id": int, "name": str}


@pytest.fixture
def connect(stack):
    clients = []

    def make(key: str = ADMIN_KEY) -> Superstore:
        clients.append(Superstore(key, write_url=stack.write, read_url=stack.read))
        return clients[-1]

    yield make
    for c in clients:
        c.close()


@pytest.fixture
def table(stack, connect):
    """A table with rows 0, 1 and 2, readable at version 1."""
    name = f"t_{time.time_ns()}"
    db = connect()
    db.create_table(name, COLUMNS)
    db.append(name, [{"id": i, "name": "old"} for i in range(3)])
    stack.compactor().compact_table(stack.table_id(name))
    return name


def rows(n: int, name: str = "new") -> list[dict]:
    return [{"id": i, "name": name} for i in range(n)]


# ---- adding columns -------------------------------------------------------


def test_added_columns_are_null_in_older_rows(stack, connect, table):
    db, c, tid = connect(), stack.compactor(min_small_files=2), stack.table_id(table)
    db.append(table, [{"id": 3, "name": "staged before"}])  # published after the change
    db.add_columns(table, {"score": float, "at": datetime})
    c.compact_table(tid)
    # Every file is older than the columns.
    q = f'SELECT id, score, "at" FROM {table} ORDER BY id'
    assert db.query(q).rows == [(i, None, None) for i in range(4)]
    assert db.query(f"SELECT count(*) FROM {table} WHERE score IS NULL").scalar() == 4

    db.append(table, [{"id": 4, "score": 1.5, "at": "2026-12-25T10:00:00Z"}])
    c.compact_table(tid)
    want = [(i, None) for i in range(4)] + [(4, 1.5)]
    assert db.query(f"SELECT id, score FROM {table} ORDER BY id").rows == want
    assert db.query(f"SELECT * FROM {table} WHERE id = 4").columns == ["id", "name", "score", "at"]
    r = stack.query(f"SELECT id FROM {table} WHERE score > 1").json()
    assert (r["rows"], r["columns_read"]) == ([[4]], {table: ["id", "score"]})

    assert c.merge_small_files(tid)  # files with and without the columns
    assert len(stack.meta.live_files(tid)) == 1
    assert db.query(f"SELECT id, score FROM {table} ORDER BY id").rows == want


def test_a_pinned_version_keeps_its_columns(stack, connect, table):
    db = connect()
    db.add_columns(table, {"score": float})
    assert db.query(f"SELECT * FROM {table}", versions={table: 1}).columns == ["id", "name"]
    assert db.query(f"SELECT * FROM {table}", versions={table: 2}).columns == ["id", "name", "score"]
    with pytest.raises(SuperstoreError, match="score"):
        db.query(f"SELECT score FROM {table}", versions={table: 1})


def test_add_columns_mistakes(stack, connect, table):
    db = connect()
    with pytest.raises(Conflict, match="already has a column"):
        db.add_columns(table, {"name": str})
    db.add_columns(table, {"score": float})
    db.add_columns(table, {"score": float, "extra": int}, if_not_exists=True)
    db.add_columns(table, {"score": float, "extra": int}, if_not_exists=True)
    assert [c["name"] for c in db.table(table)["schema"]["columns"]] == ["id", "name", "score", "extra"]
    assert db.table(table)["current_version"] == 3
    with pytest.raises(Conflict):
        db.add_columns(table, {"score": str}, if_not_exists=True)
    for bad in ({}, {"no spaces": int}, {"x": "decimal"}):
        with pytest.raises(SuperstoreError) as e:
            db.add_columns(table, bad)
        assert e.value.status == 400
    user, key = stack.new_principal()
    stack.meta.run_tx(lambda cur: cur.execute(
        "INSERT INTO grants (table_id, principal, privilege, granted_by) VALUES (%s, %s, 'write', 'admin')",
        (stack.table_id(table), user)))
    for change in (lambda d: d.add_columns(table, {"mine": int}), lambda d: d.replace(table, rows(1)),
                   lambda d: d.rollback(table, 1), lambda d: d.retire_table(table), lambda d: d.writers(table)):
        with pytest.raises(PermissionDenied):
            change(connect(key))


def test_sql_keywords_as_names(stack, connect):
    db, name = connect(), "order"
    db.create_table(name, {"from": int})
    db.add_columns(name, {"group": str})
    db.replace(name, [{"from": 1, "group": "a"}])
    r = stack.query('SELECT "group" FROM "order" WHERE "from" = 1').json()
    assert (r["rows"], r["columns_read"]) == ([["a"]], {"order": ["from", "group"]})
    db.retire_table(name, force=True)
    db.purge_table(name)  # so that the test can run again


# ---- replacing ------------------------------------------------------------


def test_replace_is_all_or_nothing_for_readers(stack, connect, table):
    db = connect()
    db.replace(table, rows(500, "gen0"), batch_rows=100)
    seen, stop = set(), threading.Event()

    def read() -> None:
        with Superstore(ADMIN_KEY, write_url=stack.write, read_url=stack.read) as reader:
            while not stop.is_set():
                seen.add(reader.query(f"SELECT count(*), min(name), max(name) FROM {table}").rows[0])

    readers = [threading.Thread(target=read) for _ in range(3)]
    for t in readers:
        t.start()
    for gen in range(1, 6):
        db.replace(table, rows(500 + gen, f"gen{gen}"), batch_rows=100)
    stop.set()
    for t in readers:
        t.join()
    assert len(seen) > 1
    assert seen <= {(500 + g, f"gen{g}", f"gen{g}") for g in range(6)}


def test_replace_refuses_to_drop_rows_it_did_not_know(stack, connect, table):
    db, c, tid = connect(), stack.compactor(), stack.table_id(table)

    def new_rows():
        yield from rows(2)
        db.append(table, [{"id": 99, "name": "meanwhile"}])

    with pytest.raises(Conflict, match="new rows"):
        db.replace(table, new_rows())
    c.compact_table(tid)
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 4  # unchanged, plus the append

    # New rows made from version 1, which the append is not part of.
    with pytest.raises(Conflict):
        db.replace(table, rows(2), version=1)
    db.append(table, [{"id": 100, "name": "still pending"}])
    v = db.replace(table, rows(2), version=1, force=True)
    assert db.query(f"SELECT id, name FROM {table} ORDER BY id").rows == [(0, "new"), (1, "new")]
    assert c.compact_table(tid) is None  # the pending batch was replaced as well

    # Appends after it are kept, and merges do not bring anything back.
    db.append(table, [{"id": 2, "name": "after"}])
    assert c.compact_table(tid) == v + 1
    assert db.replace(table, rows(1), version=v + 1) == v + 2


def test_replace_steps_can_be_repeated(stack, connect, table):
    url, auth = f"{stack.write}/v1/tables/{table}/replace", stack.auth()
    rid = httpx.post(url, json={}, headers=auth).json()["replace_id"]
    part = lambda n, k: httpx.put(f"{url}/{rid}/parts/{n}", json={"rows": rows(k)}, headers=auth)  # noqa: E731
    commit = lambda n: httpx.post(f"{url}/{rid}/commit", json={"parts": n}, headers=auth)  # noqa: E731
    assert part(0, 10).json() == {"part": 0, "rows": 10, "duplicate": False}
    assert part(0, 10).json()["duplicate"]
    assert part(2, 10).status_code == 200
    r = commit(3)
    assert r.status_code == 409 and "missing" in r.json()["detail"]
    assert commit(2).status_code == 409
    assert part(1, 10).status_code == 200
    first = commit(3)
    assert first.status_code == 200, first.text
    assert commit(3).json() == first.json()
    assert part(3, 1).status_code == 409
    assert connect().query(f"SELECT count(*) FROM {table}").scalar() == 30
    assert httpx.post(f"{url}/00000000-0000-0000-0000-000000000000/commit", json={"parts": 0},
                      headers=auth).status_code == 404


def test_replace_with_nothing_must_be_meant(stack, connect, table):
    db = connect()
    with pytest.raises(ValueError, match="allow_empty"):
        db.replace(table, [])
    db.replace(table, [], allow_empty=True)
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 0


def test_a_replace_can_be_undone_for_days(stack, connect, table):
    db, tid = connect(), stack.table_id(table)
    v = db.replace(table, rows(1, "mistake"))
    db.add_columns(table, {"score": float})
    c = stack.compactor(gc_grace_seconds=0)
    time.sleep(0.2)
    c.collect_garbage()  # deletes what merges left, but not this
    assert db.query(f"SELECT count(*) FROM {table}", versions={table: 1}).scalar() == 3
    db.rollback(table, 1)
    assert db.query(f"SELECT * FROM {table} ORDER BY id").rows == [(i, "old", None) for i in range(3)]

    stack.compactor(gc_grace_seconds=0, replaced_keep_seconds=0).collect_garbage()
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 3
    with pytest.raises(VersionExpired):
        db.query(f"SELECT count(*) FROM {table}", versions={table: v})
    with pytest.raises(VersionExpired):
        db.rollback(table, v)
    assert len(stack.meta.live_files(tid)) == 1


def test_a_merge_that_loses_to_a_replace(stack, connect, table):
    db, tid = connect(), stack.table_id(table)
    live = stack.meta.live_files(tid)
    db.append(table, rows(1))
    pending = stack.meta.pending_batches(tid, 10)
    db.replace(table, rows(2))
    f = stack.meta.live_files(tid)[0]
    for work in ({"replaces": live}, {"batches": pending}):
        with pytest.raises(PublishConflict):
            stack.meta.publish(tid, f, **work)


def test_unfinished_replacements_are_dropped(stack, connect, table):
    url, auth = f"{stack.write}/v1/tables/{table}/replace", stack.auth()
    rid = httpx.post(url, json={}, headers=auth).json()["replace_id"]
    httpx.put(f"{url}/{rid}/parts/0", json={"rows": rows(1)}, headers=auth)
    stack.meta.run_tx(lambda cur: cur.execute("UPDATE uploads SET created_at = now() - INTERVAL '25 hours' WHERE id = %s",
                                              (rid,)))
    assert stack.meta.drop_old_uploads() >= 1
    r = httpx.post(f"{url}/{rid}/commit", json={"parts": 1}, headers=auth)
    assert r.status_code == 404 and "24 hours" in r.json()["detail"]
    assert connect().query(f"SELECT count(*) FROM {table}").scalar() == 3


# ---- retiring and deleting ------------------------------------------------


def test_retire_and_restore(stack, connect, table):
    db = connect()
    db.append(table, rows(1))  # not published yet
    db.retire_table(table)
    db.retire_table(table)
    for use in (lambda: db.query(f"SELECT * FROM {table}"), lambda: db.append(table, rows(1)),
                lambda: db.table(table), lambda: db.replace(table, rows(1)), lambda: db.add_columns(table, {"x": int})):
        with pytest.raises(NotFound, match="was retired by admin"):
            use()
    assert table not in [t["name"] for t in db.tables()]
    assert table in [t["name"] for t in db.tables(retired=True)]
    with pytest.raises(Conflict, match="retired table still has the name"):
        db.create_table(table, COLUMNS)

    stack.compactor().compact_pending()
    db.restore_table(table)
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 4
    assert table not in [t["name"] for t in db.tables(retired=True)]
    with pytest.raises(Conflict, match="retire it first"):
        db.purge_table(table)


def test_an_append_that_races_with_retiring_is_refused(stack, connect, table):
    """The table is looked up before it is retired and written to after."""
    from superstore.meta import NotFound as NoTable
    from superstore.meta import inline_file

    t = stack.meta.get_table(table)
    stack.meta.retire(t)
    with pytest.raises(NoTable):
        stack.meta.stage_append(t.id, None, inline_file(b"x", 1))
    with pytest.raises(NoTable):
        stack.meta.stage_append_many(t.id, [(None, inline_file(b"x", 1))])


def test_tables_in_use_are_not_retired_by_accident(stack, connect, table):
    user, key = stack.new_principal("reader")
    writer, writer_key = stack.new_principal("writer")
    for who, privilege in ((user, "read"), (writer, "write")):
        httpx.post(f"{stack.write}/v1/tables/{table}/grants", json={"principal": who, "privilege": privilege},
                   headers=stack.auth()).raise_for_status()
    db = connect()
    connect(key).query(f"SELECT * FROM {table}")
    connect(writer_key).append(table, rows(1))
    stack.flush_usage()
    with pytest.raises(Conflict, match=f"{user}, {writer}"):
        db.retire_table(table)
    db.retire_table(table, force=True)


def test_purge(stack, connect, table):
    db, tid = connect(), stack.table_id(table)
    db.replace(table, rows(5))
    db.retire_table(table)
    c = stack.compactor(leftover_seconds=0)
    c.clean_up_tables()
    db.restore_table(table)  # kept for days
    db.retire_table(table)
    db.purge_table(table)
    db.create_table(table, COLUMNS)  # the name is free at once
    with pytest.raises(NotFound):
        db.restore_table("!purged")

    c.clean_up_tables()
    for child in ("tables", "table_versions", "data_files", "staged_batches", "grants", "uploads"):
        col = "id" if child == "tables" else "table_id"
        assert stack.meta._read(f"SELECT count(*) AS n FROM {child} WHERE {col} = %s", (tid,), one=True)["n"] == 0
    assert list(stack.blobs.list(f"tables/{tid}/"))
    time.sleep(1.1)  # S3 has whole seconds
    c.sweep_leftovers()
    assert not list(stack.blobs.list(f"tables/{tid}/"))
    assert stack.meta.events(tid)[0]["action"] == "purge"


def test_retired_tables_are_deleted_after_a_while(stack, connect, table):
    db, tid = connect(), stack.table_id(table)
    db.retire_table(table)
    stack.meta.run_tx(lambda cur: cur.execute("UPDATE tables SET retired_at = now() - INTERVAL '8 days' WHERE id = %s",
                                              (tid,)))
    assert stack.compactor().clean_up_tables() >= 1
    with pytest.raises(NotFound, match="not found"):
        db.restore_table(table)


# ---- the write log --------------------------------------------------------


def test_the_write_log(stack, connect, table):
    user, key = stack.new_principal("feed")
    db = connect()
    httpx.post(f"{stack.write}/v1/tables/{table}/grants", json={"principal": user, "privilege": "write"},
               headers=stack.auth()).raise_for_status()
    connect(key).append(table, rows(7))
    big = [{"id": i, "name": str(hash(i * 7919 + time.time_ns()))} for i in range(5000)]  # a file of its own
    connect(key).append(table, big)
    db.replace(table, rows(2), force=True)
    db.add_columns(table, {"score": float})
    httpx.delete(f"{stack.write}/v1/tables/{table}/grants/{user}/write", headers=stack.auth()).raise_for_status()
    db.retire_table(table, force=True)

    out = db.writers(table)  # still there to look up
    by = {w["principal"]: (w["batches"], w["rows"]) for w in out["writers"]}
    assert by == {user: (2, 5007), "admin": (1, 3)}
    assert [e["action"] for e in out["events"]] == ["retire", "revoke", "add_columns", "replace", "grant", "create"]
    assert {e["principal"] for e in out["events"]} == {"admin"}
    assert out["events"][3]["detail"] == {"rows": 2, "version": 2, "forced": True}
