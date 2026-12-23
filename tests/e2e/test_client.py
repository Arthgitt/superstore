"""The Python client against real servers. See conftest.py."""

from __future__ import annotations

import threading
import time
from datetime import datetime, timezone

import httpx
import pytest
from superstore_client import (AuthError, BadRequest, NotFound, PermissionDenied, SchemaMismatch, Superstore,
                               TableExists)

from conftest import ADMIN_KEY

COLUMNS = {"ts": datetime, "agent": str, "score": float, "steps": int, "ok": bool}
T0 = datetime(2026, 1, 2, 3, 4, 5, 678901, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def compactor(stack):
    """Publishes appended batches, like the compactor service does."""
    stop = threading.Event()

    def loop():
        c = stack.compactor()
        while not stop.is_set():
            for table_id in stack.meta.tables_with_pending():
                c.compact_table(table_id)
            time.sleep(0.05)

    t = threading.Thread(target=loop, daemon=True)
    t.start()
    yield
    stop.set()
    t.join()


@pytest.fixture
def db(stack):
    with Superstore(ADMIN_KEY, write_url=stack.write, read_url=stack.read) as db:
        yield db


@pytest.fixture
def table(db):
    name = f"runs_{time.time_ns()}"
    db.create_table(name, COLUMNS)
    return name


def row(i: int = 0, **kw) -> dict:
    return {"ts": T0, "agent": f"a{i}", "score": i / 10, "steps": i, "ok": i % 2 == 0} | kw


def test_round_trip(db, table, compactor):
    rows = [row(1), row(2, score=None)]
    res = db.append(table, rows, wait=20)
    assert (res.seq, res.rows, res.duplicate, res.visible) == (1, 2, False, True)
    out = db.query(f"SELECT * FROM {table} ORDER BY steps")
    assert list(out) == rows
    assert out.versions == {table: 1}
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 2
    assert list(out.to_pandas()["agent"]) == ["a1", "a2"]


def test_params(db, table, compactor):
    db.append(table, [row(1), row(2), row(3, agent="x' OR '1'='1")], wait=20)
    q = f"SELECT steps FROM {table} WHERE "
    assert db.query(q + "agent = ?", ["a1"]).rows == [(1,)]
    assert db.query(q + "agent = ?", ["x' OR '1'='1"]).rows == [(3,)]  # a value, never SQL
    assert db.query(q + "steps > $low AND ok = $ok", {"low": 1, "ok": True}).rows == [(2,)]
    assert db.query(q + "ts >= ? AND steps = 1", [T0]).rows == [(1,)]
    assert db.query("SELECT ?::BIGINT + 1", [41]).scalar() == 42  # no table
    for bad in ([], ["a", "b"]):
        with pytest.raises(BadRequest):
            db.query(q + "agent = ?", bad)


def test_params_keep_column_lineage(stack, db, table, compactor):
    db.append(table, [row(1)], wait=20)
    r = httpx.post(f"{stack.read}/v1/query", headers=stack.auth(),
                   json={"sql": f"SELECT agent FROM {table} WHERE steps > ?", "params": [0]})
    assert r.json()["columns_read"] == {table: ["agent", "steps"]}


def test_old_versions(db, table, compactor):
    db.append(table, [row(1)], wait=20)
    before = db.query(f"SELECT count(*) FROM {table}").versions
    db.append(table, [row(2)], wait=20)
    assert db.query(f"SELECT count(*) FROM {table}").scalar() == 2
    assert db.query(f"SELECT count(*) FROM {table}", versions=before).scalar() == 1


def test_lost_answers_do_not_duplicate_rows(stack, table, compactor):
    """The server commits, but the first answer to every request is lost."""

    class LoseFirstAnswer(httpx.HTTPTransport):
        seen: set[bytes] = set()

        def handle_request(self, request):
            response = super().handle_request(request)
            response.read()
            if request.content not in self.seen:
                self.seen.add(request.content)
                raise httpx.ReadError("connection lost", request=request)
            return response

    with Superstore(ADMIN_KEY, write_url=stack.write, read_url=stack.read, transport=LoseFirstAnswer()) as db:
        with db.writer(table, batch_rows=10) as w:
            for i in range(25):
                w.write(row(i))
        last = db.append(table, [row(25)], wait=20)
        assert last.duplicate and last.seq == 4
        assert db.query(f"SELECT count(*), count(DISTINCT steps) FROM {table}").rows == [(26, 26)]


def test_writer_shared_by_threads(db, table, compactor):
    with db.writer(table, batch_rows=7) as w:
        threads = [threading.Thread(target=lambda k=k: [w.write(row(k * 100 + i)) for i in range(50)])
                   for k in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    db.append(table, [row(999)], wait=20)
    assert db.query(f"SELECT count(*), count(DISTINCT steps) FROM {table}").rows == [(201, 201)]


def test_tables_and_errors(stack, db, table):
    assert table in {t["name"] for t in db.tables()}
    assert db.table(table)["schema"]["columns"][0] == {"name": "ts", "type": "timestamp"}
    db.create_table(table, COLUMNS, if_not_exists=True)
    with pytest.raises(TableExists):
        db.create_table(table, COLUMNS)
    with pytest.raises(SchemaMismatch):
        db.create_table(table, {"other": int}, if_not_exists=True)
    with pytest.raises(NotFound):
        db.query("SELECT * FROM no_such_table")
    with pytest.raises(BadRequest, match="stepz"):
        db.append(table, [{"stepz": 1}])
    with pytest.raises(BadRequest):
        db.query("DROP TABLE x")

    _, key = stack.new_principal("client")
    with Superstore(key, write_url=stack.write, read_url=stack.read) as other:
        with pytest.raises(PermissionDenied):
            other.query(f"SELECT * FROM {table}")
    with Superstore("wrong", write_url=stack.write, read_url=stack.read) as nobody:
        with pytest.raises(AuthError):
            nobody.tables()
