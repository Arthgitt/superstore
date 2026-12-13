"""End-to-end tests: the write API and read gateway run in-process (real
uvicorn servers) against the real CockroachDB cluster and object store.

    docker compose up -d roach1 roach2 roach3 roach-init s3
    SUPERSTORE_E2E=1 pytest tests/e2e -v
"""

from __future__ import annotations

import os
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import httpx
import pytest
import uvicorn

from superstore import read_api, write_api
from superstore.blob import BlobStore, S3Config
from superstore.meta import MetaStore

pytestmark = pytest.mark.skipif(not os.environ.get("SUPERSTORE_E2E"),
                                reason="set SUPERSTORE_E2E=1 with the docker-compose stack running")


def _serve(app) -> tuple[str, uvicorn.Server]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.05)
    return f"http://127.0.0.1:{port}", server


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    meta = MetaStore(os.environ.get("SUPERSTORE_META_DSN",
                                    "postgresql://root@localhost:26257/superstore?sslmode=disable"))
    meta.migrate()
    blobs = BlobStore(S3Config(endpoint=os.environ.get("SUPERSTORE_S3_ENDPOINT", "http://localhost:8333")))
    blobs.ensure_bucket()
    w_url, w = _serve(write_api.create_app(meta, blobs))
    r_url, r = _serve(read_api.create_app(meta, blobs, str(tmp_path_factory.mktemp("cache"))))
    yield w_url, r_url
    w.should_exit = r.should_exit = True
    meta.close()


def new_table(write_url: str) -> str:
    name = f"trades_{time.time_ns()}"
    r = httpx.post(f"{write_url}/v1/tables", json={"name": name, "columns": [
        {"name": "ts", "type": "timestamp"}, {"name": "sym", "type": "string"},
        {"name": "px", "type": "float64"}, {"name": "qty", "type": "int64"},
    ]})
    assert r.status_code == 201, r.text
    return name


def batch(key: str, n: int, qty: int) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    return {"idempotency_key": key,
            "rows": [{"ts": now, "sym": "AAPL", "px": 200.0, "qty": qty} for _ in range(n)]}


def count(read_url: str, table: str, version: int | None = None) -> tuple[int, int]:
    body = {"sql": f"SELECT count(*), coalesce(sum(qty), 0)::BIGINT FROM {table}"}
    if version is not None:
        body["versions"] = {table: version}
    r = httpx.post(f"{read_url}/v1/query", json=body)
    assert r.status_code == 200, r.text
    n, s = r.json()["rows"][0]
    return n, s


def test_append_and_read_by_version(stack):
    w, r = stack
    table = new_table(w)
    a1 = httpx.post(f"{w}/v1/tables/{table}/append", json=batch("k1", 3, 1)).json()
    a2 = httpx.post(f"{w}/v1/tables/{table}/append", json=batch("k2", 5, 10)).json()
    dup = httpx.post(f"{w}/v1/tables/{table}/append", json=batch("k1", 3, 1)).json()

    assert (a1["version"], a2["version"]) == (1, 2)
    assert dup == {"table": table, "version": 1, "rows": 3, "duplicate": True}
    assert count(r, table, 0) == (0, 0)
    assert count(r, table, 1) == (3, 3)
    assert count(r, table, 2) == (8, 53)
    assert count(r, table) == (8, 53)

    missing = httpx.post(f"{r}/v1/query", json={"sql": f"SELECT * FROM {table}", "versions": {table: 99}})
    assert missing.status_code == 404


def test_bad_rows_are_rejected(stack):
    w, _ = stack
    table = new_table(w)
    r = httpx.post(f"{w}/v1/tables/{table}/append", json={"rows": [{"sym": "X", "bogus": 1}]})
    assert r.status_code == 400 and "unknown column" in r.text


def test_concurrent_appends_are_ordered(stack):
    """Concurrent appends to one table are totally ordered: versions are
    exactly 1..N with no gaps or repeats, and every row is visible once."""
    w, r = stack
    table = new_table(w)
    writers = 24

    def write(i: int) -> int:
        # Each writer retries its own batch once, as a flaky client would.
        with httpx.Client(timeout=30) as c:
            for _ in range(2):
                resp = c.post(f"{w}/v1/tables/{table}/append", json=batch(f"w{i}", 10, 1))
                assert resp.status_code == 200, resp.text
            return resp.json()["version"]

    with ThreadPoolExecutor(writers) as pool:
        versions = sorted(pool.map(write, range(writers)))
    assert versions == list(range(1, writers + 1))
    assert count(r, table) == (writers * 10, writers * 10)


def test_read_surface_is_locked_down(stack):
    _, r = stack
    for sql in ["SELECT * FROM read_parquet('/etc/passwd')",
                "SELECT * FROM information_schema.tables",
                "DROP TABLE x"]:
        assert httpx.post(f"{r}/v1/query", json={"sql": sql}).status_code == 400, sql
