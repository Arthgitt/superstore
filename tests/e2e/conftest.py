"""Shared fixtures for end-to-end tests. They run the write API and read
gateway in-process (real uvicorn servers) against the real CockroachDB
cluster and object store from docker-compose:

    docker compose up -d roach1 roach2 roach3 roach-init s3
    SUPERSTORE_E2E=1 pytest tests/e2e -v
"""

from __future__ import annotations

import os
import socket
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone

import httpx
import pytest
import uvicorn

from superstore import read_api, write_api
from superstore.blob import BlobStore, S3Config
from superstore.compactor import Compactor, CompactorConfig
from superstore.meta import MetaStore

META_DSN = os.environ.get("SUPERSTORE_META_DSN", "postgresql://root@localhost:26257/superstore?sslmode=disable")
S3_ENDPOINT = os.environ.get("SUPERSTORE_S3_ENDPOINT", "http://localhost:8333")


def pytest_collection_modifyitems(config, items):
    if os.environ.get("SUPERSTORE_E2E"):
        return
    skip = pytest.mark.skip(reason="set SUPERSTORE_E2E=1 with the docker-compose stack running")
    for item in items:
        if "e2e" in str(item.fspath):
            item.add_marker(skip)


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


@dataclass
class Stack:
    write: str
    read: str
    meta: MetaStore
    blobs: BlobStore

    def compactor(self, **cfg) -> Compactor:
        return Compactor(self.meta, self.blobs, CompactorConfig(**cfg))

    def new_table(self) -> str:
        name = f"trades_{time.time_ns()}"
        r = httpx.post(f"{self.write}/v1/tables", json={"name": name, "columns": [
            {"name": "ts", "type": "timestamp"}, {"name": "batch", "type": "string"},
            {"name": "px", "type": "float64"}, {"name": "qty", "type": "int64"},
        ]})
        assert r.status_code == 201, r.text
        return name

    def table_id(self, name: str) -> int:
        return self.meta.get_table(name).id

    def append(self, table: str, key: str, n: int, qty: int, client: httpx.Client | None = None,
               **extra) -> dict:
        body = batch(key, n, qty) | extra
        r = (client or httpx).post(f"{self.write}/v1/tables/{table}/append", json=body, timeout=30)
        assert r.status_code == 200, r.text
        return r.json()

    def query(self, sql: str, versions: dict | None = None) -> httpx.Response:
        body = {"sql": sql} | ({"versions": versions} if versions else {})
        return httpx.post(f"{self.read}/v1/query", json=body, timeout=30)

    def count(self, table: str, version: int | None = None) -> tuple[int, int]:
        r = self.query(f"SELECT count(*), coalesce(sum(qty), 0)::BIGINT FROM {table}",
                       {table: version} if version is not None else None)
        assert r.status_code == 200, r.text
        n, s = r.json()["rows"][0]
        return n, s

    def rows_per_batch(self, table: str) -> dict[str, int]:
        r = self.query(f"SELECT batch, count(*) FROM {table} GROUP BY batch")
        assert r.status_code == 200, r.text
        return {b: n for b, n in r.json()["rows"]}


def batch(key: str, n: int, qty: int) -> dict:
    now = datetime.now(timezone.utc).isoformat()
    return {"idempotency_key": key,
            "rows": [{"ts": now, "batch": key, "px": 200.0, "qty": qty} for _ in range(n)]}


@pytest.fixture(scope="session")
def stack(tmp_path_factory) -> Stack:
    meta = MetaStore(META_DSN)
    meta.migrate()
    blobs = BlobStore(S3Config(endpoint=S3_ENDPOINT))
    blobs.ensure_bucket()
    w_url, w = _serve(write_api.create_app(meta, blobs))
    r_url, r = _serve(read_api.create_app(meta, blobs, str(tmp_path_factory.mktemp("cache"))))
    yield Stack(w_url, r_url, meta, blobs)
    w.should_exit = r.should_exit = True
    meta.close()
