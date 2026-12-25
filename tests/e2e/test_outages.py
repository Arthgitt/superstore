"""Outage tests: take away a CockroachDB node, the whole metadata quorum or
the object store while writers are busy, then check that every acknowledged
batch is there exactly once.

They stop and start the docker-compose containers of this project, so they
only run when asked to:

    make chaos          # or: SUPERSTORE_E2E=1 SUPERSTORE_CHAOS=1 pytest tests/e2e/test_outages.py -v
"""

from __future__ import annotations

import os
import random
import subprocess
import threading
import time
from collections import Counter
from contextlib import contextmanager

import httpx
import psycopg
import pytest

from conftest import META_DSN, batch

pytestmark = pytest.mark.skipif(not os.environ.get("SUPERSTORE_CHAOS"),
                                reason="set SUPERSTORE_CHAOS=1 to let tests stop database containers")

ROWS = 5


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], check=True, capture_output=True, timeout=120)


@contextmanager
def outage(stack, *services: str, how: str = "kill"):
    """kill is SIGKILL: no shutdown, no goodbye to clients. pause freezes the
    processes instead: connections stay open, but nothing answers."""
    compose(how, *services)
    try:
        yield
    finally:
        compose("unpause" if how == "pause" else "start", *services)
        wait_healthy(stack)


def wait_healthy(stack, timeout: float = 90) -> None:
    """Every node answers SQL, and a write goes all the way through."""
    deadline = time.monotonic() + timeout
    while True:
        try:
            for port in (26257, 26258, 26259):
                dsn = psycopg.conninfo.make_conninfo(META_DSN, host="localhost", port=port, connect_timeout=3)
                with psycopg.connect(dsn) as conn:
                    conn.execute("SELECT count(*) FROM tables")
            stack.blobs.put("health/check", b"ok")
            return
        except Exception:  # noqa: BLE001
            if time.monotonic() > deadline:
                raise
            time.sleep(1)


class Load:
    """Writers that append without retrying, and keep track of every answer."""

    def __init__(self, stack, table: str, writers: int = 8, rows: int = ROWS):
        self.stack, self.table, self.rows = stack, table, rows
        self.acked: list[str] = []
        self.failed: dict[str, int | str] = {}  # batch -> HTTP status, or the exception's name
        self.slowest = 0.0
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._threads = [threading.Thread(target=self._run, args=(w,)) for w in range(writers)]

    def __enter__(self) -> Load:
        for t in self._threads:
            t.start()
        time.sleep(1)
        assert self.acked, "no writes before the outage"
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        for t in self._threads:
            t.join()

    def _run(self, w: int) -> None:
        with httpx.Client(timeout=60, headers=self.stack.auth()) as client:
            i = 0
            while not self._stop.is_set():
                key, i = f"w{w}-{i}", i + 1
                body = batch(key, self.rows, 1)
                for row in body["rows"]:
                    row["px"] = random.random()  # does not compress
                start = time.monotonic()
                try:
                    r = client.post(f"{self.stack.write}/v1/tables/{self.table}/append", json=body)
                    status = r.status_code
                except httpx.HTTPError as e:
                    status = type(e).__name__
                with self._lock:
                    self.slowest = max(self.slowest, time.monotonic() - start)
                    if status == 200:
                        self.acked.append(key)
                    else:
                        self.failed[key] = status
                time.sleep(0.02)

    def report(self) -> str:
        return (f"{len(self.acked)} acknowledged, {len(self.failed)} failed "
                f"{dict(Counter(self.failed.values()))}, slowest answer {self.slowest:.1f}s")


def check_nothing_lost(stack, load: Load) -> None:
    """Acknowledged batches are stored exactly once. A batch that failed may
    have been stored (the answer got lost) but never twice, and repeating it
    with the same key stores it exactly once."""
    print("\n" + load.report())
    for key in load.failed:
        stack.append(load.table, key, load.rows, 1)
    # The compactor that was just told to stop may still win the race for a
    # batch, so once is not always enough.
    deadline = time.monotonic() + 30
    while (t := stack.meta.get_table(load.table)).visible_seq < t.last_seq and time.monotonic() < deadline:
        stack.compactor().compact_pending()
        time.sleep(0.1)
    assert stack.rows_per_batch(load.table) == {k: load.rows for k in [*load.acked, *load.failed]}


@pytest.mark.parametrize("node", ["roach1", "roach2", "roach3"])
def test_killed_database_node(stack, node):
    """Two of three nodes are a quorum, so nobody should notice more than a pause."""
    table = stack.new_table()
    _, stop = stack.compactor().run_in_thread()
    with Load(stack, table) as load:
        with outage(stack, node):
            time.sleep(12)
            during = len(load.acked)
            time.sleep(3)
            assert len(load.acked) > during, "writes did not come back while the node was down"
            assert stack.count(table)[0] > 0
        time.sleep(2)
    stop.set()
    check_nothing_lost(stack, load)
    assert not load.failed


def test_frozen_database_node(stack):
    """A node that hangs is worse than one that dies: its connections stay open."""
    table = stack.new_table()
    _, stop = stack.compactor().run_in_thread()
    with Load(stack, table) as load:
        with outage(stack, "roach2", how="pause"):
            time.sleep(20)
            during = len(load.acked)
            time.sleep(3)
            assert len(load.acked) > during, "writes did not come back while the node was frozen"
            assert stack.count(table)[0] > 0
        time.sleep(2)
    stop.set()
    check_nothing_lost(stack, load)
    assert not load.failed


def test_lost_quorum(stack):
    """With two of three nodes gone nothing can be committed. Writes must fail
    with a clear 503, not be acknowledged, and work again afterwards."""
    table = stack.new_table()
    _, stop = stack.compactor().run_in_thread()
    with Load(stack, table) as load:
        with outage(stack, "roach2", "roach3"):
            time.sleep(3)
            before = len(load.acked)
            time.sleep(30)
            assert len(load.acked) == before, "a write was acknowledged without a quorum"
        time.sleep(3)
        assert len(load.acked) > before, "writes did not come back with the quorum"
    stop.set()
    check_nothing_lost(stack, load)
    assert set(load.failed.values()) <= {503}


def test_small_appends_do_not_need_the_object_store(stack):
    """Their bytes are in the metadata store, and are published once the
    object store is back."""
    table = stack.new_table()
    _, stop = stack.compactor().run_in_thread()
    with Load(stack, table) as load:
        with outage(stack, "s3"):
            time.sleep(1)
            before = len(load.acked)
            time.sleep(8)
            assert len(load.acked) > before
        time.sleep(1)
    stop.set()
    check_nothing_lost(stack, load)
    assert not load.failed


def test_killed_object_store(stack):
    """Files cannot be stored, so appends must fail and leave nothing behind."""
    table = stack.new_table()
    _, stop = stack.compactor().run_in_thread()
    with Load(stack, table, rows=6000) as load:
        with outage(stack, "s3"):
            time.sleep(1)
            before = len(load.acked)
            time.sleep(8)
            assert len(load.acked) == before, "a write was acknowledged without its file"
        time.sleep(3)
        assert len(load.acked) > before, "writes did not come back with the object store"
    stop.set()
    check_nothing_lost(stack, load)
    assert load.failed and set(load.failed.values()) <= {502, 503}
