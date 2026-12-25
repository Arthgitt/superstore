"""Client behavior against a scripted server; no network. The tests against a
real stack are in tests/e2e/test_client.py."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import httpx
import pytest

import superstore_client.client as client_module
from superstore_client import (AuthError, BadRequest, Conflict, NotFound, PermissionDenied, RateLimited, SchemaMismatch, Superstore,
                               TableExists, TruncatedResult, Unavailable, VersionExpired)

APPENDED = {"seq": 7, "rows": 1, "duplicate": False, "visible": False}


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(client_module.time, "sleep", lambda s: None)


class Server:
    """Answers with each scripted reply in turn, then keeps repeating the last."""

    def __init__(self, *replies):
        self.replies, self.requests = list(replies), []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.replies.pop(0) if len(self.replies) > 1 else self.replies[0]
        if isinstance(reply, Exception):
            raise reply
        status, body = reply
        return httpx.Response(status, json=body)

    def body(self, i: int = -1) -> dict:
        return json.loads(self.requests[i].content)

    def client(self, **kw) -> Superstore:
        return Superstore("key", transport=httpx.MockTransport(self), **kw)


def answer(columns, types, rows, truncated=False):
    return 200, {"columns": columns, "types": types, "rows": rows, "truncated": truncated,
                 "versions": {"t": 3}, "elapsed_ms": 1.5}


def test_needs_an_api_key(monkeypatch):
    monkeypatch.delenv("SUPERSTORE_API_KEY", raising=False)
    with pytest.raises(ValueError, match="SUPERSTORE_API_KEY"):
        Superstore()
    monkeypatch.setenv("SUPERSTORE_API_KEY", "from-env")
    s = Server((200, {"tables": []}))
    Superstore(transport=httpx.MockTransport(s)).tables()
    assert s.requests[0].headers["authorization"] == "Bearer from-env"


@pytest.mark.parametrize("failure", [httpx.ReadTimeout("slow"), httpx.ConnectError("down"), (503, {"detail": "x"})])
def test_append_retries_with_the_same_key(failure):
    s = Server(failure, failure, (200, APPENDED))
    assert s.client().append("t", [{"a": 1}]).seq == 7
    keys = {s.body(i)["idempotency_key"] for i in range(3)}
    assert len(s.requests) == 3 and len(keys) == 1


def test_each_append_gets_its_own_key_unless_given():
    s = Server((200, APPENDED))
    db = s.client()
    for key in (None, None, "mine"):
        db.append("t", [{"a": 1}], idempotency_key=key)
    a, b, c = (s.body(i)["idempotency_key"] for i in range(3))
    assert a != b and c == "mine"


def test_gives_up_after_the_retries():
    s = Server(httpx.ConnectError("down"))
    with pytest.raises(Unavailable, match="down"):
        s.client(retries=2).query("SELECT 1")
    assert len(s.requests) == 3


@pytest.mark.parametrize("status, error", [(400, BadRequest), (401, AuthError), (403, PermissionDenied),
                                           (404, NotFound), (410, VersionExpired), (413, BadRequest)])
def test_client_errors_are_typed_and_not_retried(status, error):
    s = Server((status, {"detail": "because"}))
    with pytest.raises(error, match="because") as e:
        s.client().query("SELECT 1")
    assert e.value.status == status and len(s.requests) == 1


def test_waits_as_told_when_over_the_rate_limit(monkeypatch):
    slept = []
    monkeypatch.setattr(client_module.time, "sleep", slept.append)
    replies = iter([httpx.Response(429, json={"detail": "slow down"}, headers={"Retry-After": "3"}),
                    httpx.Response(201, json={})])
    db = Superstore("key", transport=httpx.MockTransport(lambda r: next(replies)))
    db.create_table("t", {"a": int})  # not repeatable after a lost answer, but nothing was done here
    assert slept == [3.0]

    with pytest.raises(RateLimited, match="slow down"):
        Server((429, {"detail": "slow down"})).client(retries=1).query("SELECT 1")


def test_create_table_types():
    s = Server((201, {}))
    s.client().create_table("t", {"a": int, "b": float, "c": str, "d": bool, "e": datetime, "f": "int64"})
    assert [c["type"] for c in s.body()["columns"]] == ["int64", "float64", "string", "bool", "timestamp", "int64"]
    with pytest.raises(TypeError, match="no column type"):
        s.client().create_table("t", {"a": list})


def test_create_table_is_not_repeated_after_a_lost_answer():
    s = Server(httpx.ReadTimeout("slow"))
    with pytest.raises(Unavailable):
        s.client().create_table("t", {"a": int})
    assert len(s.requests) == 1
    # Never reached the server, so trying again is safe.
    s = Server(httpx.ConnectError("down"), (201, {}))
    s.client().create_table("t", {"a": int})
    assert len(s.requests) == 2


def test_create_table_if_not_exists():
    exists = (409, {"detail": "exists"})
    described = (200, {"table": {"schema": {"columns": [{"name": "a", "type": "int64"}]}}})
    with pytest.raises(TableExists):
        Server(exists).client().create_table("t", {"a": int})
    Server(exists, described).client().create_table("t", {"a": int}, if_not_exists=True)
    with pytest.raises(SchemaMismatch, match="a int64"):
        Server(exists, described).client().create_table("t", {"a": str}, if_not_exists=True)


def test_append_encodes_datetimes_in_utc():
    s = Server((200, APPENDED))
    ts = datetime(2026, 1, 2, 3, 0, tzinfo=timezone(timedelta(hours=-5)))
    s.client().append("t", [{"ts": ts}])
    assert s.body()["rows"] == [{"ts": "2026-01-02T08:00:00+00:00"}]


@pytest.mark.parametrize("rows, error", [([], "at least one row"), ([{"ts": datetime(2026, 1, 1)}], "time zone"),
                                         ([{"x": float("nan")}], "Out of range")])
def test_append_rejects_bad_rows_before_sending(rows, error):
    s = Server((200, APPENDED))
    with pytest.raises(ValueError, match=error):
        s.client().append("t", rows)
    assert not s.requests


def test_query_result():
    s = Server(answer(["n", "ts", "d"], ["BIGINT", "TIMESTAMP", "DATE"],
                      [[1, "2026-01-02T03:04:05.000006", "2026-01-02"], [2, None, None]]))
    res = s.client().query("SELECT ...", [1], versions={"t": 3})
    assert s.body() == {"sql": "SELECT ...", "params": [1], "versions": {"t": 3}}
    ts = datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=timezone.utc)
    assert list(res) == [{"n": 1, "ts": ts, "d": date(2026, 1, 2)}, {"n": 2, "ts": None, "d": None}]
    assert res.rows[0] == (1, ts, date(2026, 1, 2)) and len(res) == 2 and res.versions == {"t": 3}
    with pytest.raises(ValueError, match="1x1"):
        res.scalar()


def test_warns_only_when_the_server_cut_the_result_short(recwarn):
    s = Server(answer(["n"], ["BIGINT"], [[1], [2]], truncated=True))
    assert s.client().query("SELECT ...", max_rows=2).truncated
    assert not recwarn.list
    for max_rows in (None, 5):
        with pytest.warns(TruncatedResult, match="first 2 rows"):
            s.client().query("SELECT ...", max_rows=max_rows)


def test_writer_batches_and_sends_the_rest_at_the_end():
    s = Server((200, APPENDED))
    with s.client().writer("t", batch_rows=2) as w:
        row = {}
        for i in range(5):
            row["i"] = i  # reusing the dict must not change rows already written
            w.write(row)
        assert w.pending == 1
    assert [[r["i"] for r in s.body(i)["rows"]] for i in range(3)] == [[0, 1], [2, 3], [4]]


def test_writer_keeps_a_failed_batch_and_its_key():
    s = Server((503, {"detail": "down"}), (200, APPENDED))
    w = s.client(retries=0).writer("t", batch_rows=2)
    w.write({"i": 0})
    with pytest.raises(Unavailable):
        w.write({"i": 1})
    assert w.pending == 2
    w.write({"i": 2})
    w.flush()
    assert w.pending == 0
    first, again, rest = (s.body(i) for i in range(3))
    assert first == again and rest["rows"] == [{"i": 2}]
    assert rest["idempotency_key"] != first["idempotency_key"]


def test_replace_sends_parts_in_order():
    s = Server((201, {"replace_id": "r1"}), (200, {}), (200, {}), (200, {"version": 5}))
    assert s.client().replace("t", ({"n": i} for i in range(5)), version=4, batch_rows=3) == 5
    assert [(r.method, r.url.path) for r in s.requests] == [
        ("POST", "/v1/tables/t/replace"), ("PUT", "/v1/tables/t/replace/r1/parts/0"),
        ("PUT", "/v1/tables/t/replace/r1/parts/1"), ("POST", "/v1/tables/t/replace/r1/commit")]
    assert s.body(0) == {"version": 4}
    assert s.body(2) == {"rows": [{"n": 3}, {"n": 4}]}
    assert s.body(3) == {"parts": 2, "force": False}


def test_replace_does_not_commit_what_its_rows_failed_to_deliver():
    def rows():
        yield {"n": 1}
        raise RuntimeError("source broke")

    for bad, error in ((rows(), RuntimeError), ([], ValueError)):
        s = Server((201, {"replace_id": "r1"}), (200, {}))
        with pytest.raises(error):
            s.client().replace("t", bad, batch_rows=1)
        assert not any("commit" in r.url.path for r in s.requests)


def test_steps_that_must_not_run_twice():
    for call in (lambda db: db.rollback("t", 1), lambda db: db.purge_table("t"),
                 lambda db: db.add_columns("t", {"x": int})):
        s = Server(httpx.ReadTimeout("slow"))
        with pytest.raises(Unavailable):
            call(s.client())
        assert len(s.requests) == 1


def test_conflicts():
    s = Server((409, {"detail": "others use it"}))
    with pytest.raises(Conflict, match="others use it"):
        s.client().retire_table("t")
    assert s.requests[0].method == "DELETE"
    with pytest.raises(TableExists):
        s.client().create_table("t", {"x": int})
