"""Limits that keep one caller from taking the service down for everyone.

- Request bodies over a size are refused before they are read into memory.
- Every principal has a request budget per second, and every address has one
  for wrong API keys.
- A query has a time limit, all queries together have a memory limit, and only
  so many run at once.

Request budgets are counted per server process, so with several write APIs
behind a load balancer each allows the full rate.
"""

from __future__ import annotations

import logging
import math
import os
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from dataclasses import dataclass, fields
from typing import Iterator

import duckdb
from fastapi import HTTPException
from fastapi.responses import JSONResponse

log = logging.getLogger("superstore.limits")


@dataclass
class Limits:
    """0 turns a limit off. Each can be set with SUPERSTORE_<NAME>."""

    max_append_bytes: int = 64 << 20      # one append request
    max_query_bytes: int = 1 << 20        # one request to the read gateway
    inline_bytes: int = 32 << 10          # appends up to this size (as Parquet) make no object of their own
    max_pending: int = 20_000             # batches of one table that wait for the compactor
    write_rate: float = 500.0             # requests per second and principal
    read_rate: float = 100.0
    bad_key_rate: float = 5.0             # wrong API keys per second and address
    query_seconds: float = 30.0
    query_memory: str = "2GB"             # all running queries together
    query_temp_disk: str = "10GB"         # for sorts and joins that do not fit in memory
    max_queries: int = 8                  # running at once
    queue_seconds: float = 5.0            # how long a query waits for its turn

    @classmethod
    def from_env(cls) -> Limits:
        out = cls()
        for f in fields(cls):
            value = os.environ.get("SUPERSTORE_" + f.name.upper())
            if value:
                setattr(out, f.name, type(f.default)(value))
        return out


def too_many(detail: str, wait: float = 1) -> HTTPException:
    return HTTPException(429, detail, headers={"Retry-After": str(max(1, math.ceil(wait)))})


class RateLimiter:
    """A token bucket per key: `rate` requests per second, and bursts of two
    seconds' worth. Buckets nobody has used lately are dropped."""

    def __init__(self, rate: float, max_keys: int = 10_000):
        self.rate = rate
        self.burst = max(1.0, 2 * rate)
        self.max_keys = max_keys
        self._buckets: OrderedDict[str, tuple[float, float]] = OrderedDict()  # key -> (tokens, at)
        self._lock = threading.Lock()

    def take(self, key: str, now: float | None = None, tokens: float = 1) -> float:
        """Take tokens. Returns 0, or the seconds until enough are there.
        tokens=0 only asks whether one is there."""
        if self.rate <= 0:
            return 0
        now = time.monotonic() if now is None else now
        with self._lock:
            have, at = self._buckets.pop(key, (self.burst, now))
            have = min(self.burst, have + (now - at) * self.rate)
            ok = have >= max(tokens, 1)
            self._buckets[key] = (have - tokens if ok else have, now)
            if len(self._buckets) > self.max_keys:
                self._buckets.popitem(last=False)
        return 0 if ok else (max(tokens, 1) - have) / self.rate


class BodyLimit:
    """ASGI middleware that answers 413 instead of buffering a huge body. A
    Content-Length is believed when it is too large, but never when it is
    small: the bytes are counted as they arrive."""

    def __init__(self, app, max_bytes: int):
        self.app = app
        self.max_bytes = max_bytes

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] != "http" or self.max_bytes <= 0:
            return await self.app(scope, receive, send)
        refuse = JSONResponse({"detail": f"the request is larger than {self.max_bytes} bytes; send smaller batches"},
                              status_code=413, headers={"Connection": "close"})
        length = dict(scope["headers"]).get(b"content-length", b"")
        if length.isdigit() and int(length) > self.max_bytes:
            return await refuse(scope, receive, send)

        # Read the body here, up to the limit, and replay it to the app.
        messages, seen = [], 0
        while True:
            m = await receive()
            messages.append(m)
            if m["type"] != "http.request":
                break
            seen += len(m.get("body", b""))
            if seen > self.max_bytes:
                return await refuse(scope, receive, send)
            if not m.get("more_body"):
                break
        messages.reverse()

        async def replay():
            return messages.pop() if messages else await receive()

        await self.app(scope, replay, send)


class QuerySlots:
    """At most max_queries at a time; the rest wait their turn for a while."""

    def __init__(self, limits: Limits):
        self.wait = limits.queue_seconds
        self._slots = threading.BoundedSemaphore(limits.max_queries) if limits.max_queries > 0 else None

    @contextmanager
    def slot(self) -> Iterator[None]:
        if self._slots is None:
            yield
            return
        if not self._slots.acquire(timeout=self.wait):
            raise too_many("too many queries are running; try again in a moment")
        try:
            yield
        finally:
            self._slots.release()


@contextmanager
def query_deadline(conn: duckdb.DuckDBPyConnection, seconds: float) -> Iterator[None]:
    """Interrupt whatever conn is running once the time is up, and answer 400:
    sending the same query again would not help."""
    if seconds <= 0:
        yield
        return
    lock = threading.Lock()
    state = {"done": False, "late": False}

    def interrupt() -> None:
        with lock:
            if not state["done"]:
                state["late"] = True
                conn.interrupt()

    timer = threading.Timer(seconds, interrupt)
    timer.daemon = True
    timer.start()
    try:
        yield
    except (duckdb.Error, HTTPException):
        if state["late"]:
            raise HTTPException(400, f"the query was stopped after {seconds:g} seconds") from None
        raise
    finally:
        timer.cancel()
        with lock:
            state["done"] = True
