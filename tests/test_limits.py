import asyncio
import time

import duckdb
import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

from superstore.limits import BodyLimit, Limits, QuerySlots, RateLimiter, query_deadline


def test_rate_limiter_allows_a_burst_then_the_rate():
    r = RateLimiter(rate=10)
    assert [r.take("a", now=0) for _ in range(20)] == [0] * 20
    assert r.take("a", now=0) == pytest.approx(0.1)
    assert r.take("b", now=0) == 0  # others are not affected
    assert r.take("a", now=0.1) == 0
    assert r.take("a", now=0.1) > 0


def test_rate_limiter_forgets_idle_keys_and_can_be_off():
    r = RateLimiter(rate=1, max_keys=3)
    for i in range(10):
        r.take(f"k{i}", now=i)
    assert len(r._buckets) == 3
    assert RateLimiter(rate=0).take("a") == 0


def test_limits_from_the_environment(monkeypatch):
    monkeypatch.setenv("SUPERSTORE_QUERY_SECONDS", "2.5")
    monkeypatch.setenv("SUPERSTORE_MAX_QUERIES", "3")
    limits = Limits.from_env()
    assert (limits.query_seconds, limits.max_queries, limits.write_rate) == (2.5, 3, Limits.write_rate)


def app(max_bytes: int) -> TestClient:
    a = FastAPI()
    a.add_middleware(BodyLimit, max_bytes=max_bytes)

    @a.post("/size")
    async def size(req: Request) -> int:
        return len(await req.body())

    return TestClient(a)


def test_body_limit_with_and_without_a_declared_length():
    c = app(1000)
    assert c.post("/size", content=b"x" * 1000).json() == 1000
    assert c.post("/size", content=b"x" * 1001).status_code == 413
    # Chunked: no Content-Length, so only counting finds out.
    assert c.post("/size", content=iter([b"x" * 400] * 2)).json() == 800
    assert c.post("/size", content=iter([b"x" * 400] * 3)).status_code == 413


def test_body_limit_stops_reading_at_the_limit():
    """An endless upload is cut off instead of being collected in memory."""
    sent = []

    async def receive():
        sent.append(1)
        return {"type": "http.request", "body": b"x" * 100, "more_body": True}

    async def send(_message):
        pass

    async def never(*_):
        raise AssertionError("the app must not be called")

    asyncio.run(BodyLimit(never, 1000)({"type": "http", "headers": []}, receive, send))
    assert len(sent) == 11


def test_a_slow_query_is_stopped_and_the_connection_still_works():
    db = duckdb.connect()
    start = time.monotonic()
    with pytest.raises(HTTPException) as e, query_deadline(db, 0.3):
        db.execute("SELECT count(*) FROM range(10000000) a, range(1000000) b WHERE a.range * b.range = 7").fetchall()
    assert e.value.status_code == 400 and "stopped after 0.3 seconds" in e.value.detail
    assert time.monotonic() - start < 5
    with query_deadline(db, 0.3):
        assert db.execute("SELECT 1").fetchall() == [(1,)]
    with pytest.raises(duckdb.Error), query_deadline(db, 5):
        db.execute("SELECT nope")


def test_query_slots():
    slots = QuerySlots(Limits(max_queries=1, queue_seconds=0.05))
    with slots.slot():
        with pytest.raises(HTTPException) as e, slots.slot():
            pass
        assert e.value.status_code == 429
    with slots.slot():
        pass
