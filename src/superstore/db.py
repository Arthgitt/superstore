"""Connections to the metadata cluster that survive losing a node.

CockroachDB keeps working when one of three nodes dies, but clients still
notice: connections to that node break, statements in flight get no answer,
and the ranges it was leading are unavailable for a few seconds until another
node takes over. Everything that talks to the cluster goes through Database,
which retries in all three cases, on whichever nodes are left.

A lost answer leaves it open whether the transaction committed. So callers
must be safe to repeat: reads are, and writes either find what the first try
stored (unique keys) or detect that their work is already done.
"""

from __future__ import annotations

import itertools
import logging
import os
import random
import socket
import threading
import time
from contextlib import contextmanager
from typing import Any, Callable, Iterator, TypeVar

import psycopg
from psycopg import errors as pgerr
from psycopg_pool import ConnectionPool, PoolTimeout

from . import metrics

log = logging.getLogger("superstore.db")

T = TypeVar("T")


class MetadataUnavailable(Exception):
    """The metadata cluster did not answer in time. A write may or may not
    have been committed; repeating it with the same idempotency key is safe."""


def _env_seconds(key: str, default: float) -> float:
    return float(os.environ.get(key) or default)


# Connecting to a node that does not answer gives up after connect_timeout and
# tries the next. tcp_user_timeout and keepalives notice a machine that
# disappeared from the network without closing its connections.
CONNECT_ARGS: dict[str, Any] = {
    "autocommit": False,
    "connect_timeout": 3,
    "tcp_user_timeout": 8000,
    "keepalives_idle": 5,
    "keepalives_interval": 2,
    "keepalives_count": 3,
}

_RETRYABLE_STATES = {
    "40003",  # statement completion unknown (the ambiguous commit)
    "57P01",  # the node is shutting down
    "57P02",
    "57P03",  # the node does not accept connections yet
}


def _is_retryable(e: psycopg.Error, conn: psycopg.Connection | None) -> bool:
    if isinstance(e, (pgerr.SerializationFailure, PoolTimeout)):
        return True
    if not isinstance(e, psycopg.OperationalError):
        return False
    state = e.sqlstate
    return state is None or state in _RETRYABLE_STATES or state.startswith("08") or (conn is not None and conn.closed)


class _Watchdog:
    """Cuts connections whose work takes longer than allowed.

    A node that hangs, rather than dies, still accepts packets, so no TCP
    timeout fires and libpq waits forever. Server-side timeouts do not help
    either, since the server is what hangs. Shutting the socket down from
    another thread makes the blocked call fail like any lost connection."""

    TICK = 0.5  # seconds between looks; waking up for every query would cost more than it helps

    def __init__(self) -> None:
        self._active: dict[int, tuple[float, psycopg.Connection]] = {}
        self._lock = threading.Lock()
        self._ids = itertools.count()
        self._stop = threading.Event()
        threading.Thread(target=self._run, daemon=True, name="db-watchdog").start()

    @contextmanager
    def limit(self, conn: psycopg.Connection, seconds: float) -> Iterator[None]:
        token = next(self._ids)
        self._active[token] = (time.monotonic() + seconds, conn)
        try:
            yield
        finally:
            with self._lock:  # so a connection is never cut after its work is done
                self._active.pop(token, None)

    def close(self) -> None:
        self._stop.set()

    def _run(self) -> None:
        while not self._stop.wait(self.TICK):
            with self._lock:
                now = time.monotonic()
                for token, (deadline, conn) in list(self._active.items()):
                    if now >= deadline:
                        del self._active[token]
                        self._cut(conn)

    @staticmethod
    def _cut(conn: psycopg.Connection) -> None:
        try:
            fd = os.dup(conn.fileno())
        except (psycopg.Error, OSError):
            return  # it is closed already
        log.warning("a metadata node did not answer in time; dropping the connection")
        with socket.socket(fileno=fd) as s:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


class Database:
    def __init__(self, dsn: str, min_size: int = 2, max_size: int = 32,
                 op_timeout: float | None = None, retry_for: float | None = None):
        """op_timeout is how long one attempt may take, retry_for how long to
        keep trying before giving up with MetadataUnavailable."""
        self.dsn = dsn
        self.op_timeout = op_timeout or _env_seconds("SUPERSTORE_META_OP_TIMEOUT", 6)
        self.retry_for = retry_for or _env_seconds("SUPERSTORE_META_RETRY_SECONDS", 25)
        self.pool = ConnectionPool(dsn, min_size=min_size, max_size=max_size, kwargs=CONNECT_ARGS, open=True)
        self.pool.wait(timeout=60)
        self._watchdog = _Watchdog()

    def close(self) -> None:
        self.pool.close()
        self._watchdog.close()

    def call(self, fn: Callable[[psycopg.Connection], T], *, op_timeout: float | None = None) -> T:
        """Run fn with a connection. If the cluster asks for a retry, or the
        connection is lost, run it again on another connection, for as long
        as retry_for allows. fn must be safe to repeat."""
        limit = op_timeout or self.op_timeout
        deadline = time.monotonic() + max(self.retry_for, limit)
        for attempt in itertools.count():
            conn: psycopg.Connection | None = None
            try:
                with self.pool.connection(timeout=max(0.1, deadline - time.monotonic())) as conn:
                    with self._watchdog.limit(conn, limit):
                        return fn(conn)
            except psycopg.Error as e:
                if not _is_retryable(e, conn):
                    raise
                conflict = isinstance(e, pgerr.SerializationFailure)
                metrics.RETRIES.labels(metrics.service, "conflict" if conflict else "connection").inc()
                pause = min(0.5, 0.002 * 2 ** min(attempt, 10)) * random.random()
                if time.monotonic() + pause >= deadline:
                    raise MetadataUnavailable(f"metadata store unavailable: {e}") from e
                if not conflict:
                    log.info("metadata connection failed (%s); retrying", (str(e) or type(e).__name__).splitlines()[0])
            time.sleep(pause)
        raise RuntimeError("unreachable")
