"""The SQL read gateway.

Clients send SQL that names warehouse tables. The gateway resolves each name
to a pinned snapshot (a list of immutable Parquet files), fetches those files
into a local cache, and runs the query in an embedded DuckDB. Clients never
see file paths.
"""

from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import duckdb
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .blob import BlobStore
from .schema import valid_ident
from .meta import DataFile, MetaStore, NoSuchVersion, NotFound
from .sqlrefs import QueryRejected, parse_refs

DEFAULT_MAX_ROWS = 10_000


class QueryIn(BaseModel):
    sql: str
    versions: dict[str, int] | None = None  # pin table -> version; default latest
    max_rows: int | None = None


class FileCache:
    """Local copies of data files. Files are immutable, so a cached copy never
    goes stale. Concurrent requests for the same file share one download."""

    def __init__(self, root: str, blobs: BlobStore):
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self.blobs = blobs
        self._lock = threading.Lock()
        self._key_locks: dict[str, threading.Lock] = {}
        self._pool = ThreadPoolExecutor(max_workers=8)

    def _path(self, key: str) -> str:
        path = os.path.abspath(os.path.join(self.root, key))
        if not path.startswith(self.root + os.sep):
            raise ValueError(f"bad file key {key!r}")
        return path

    def _ensure(self, key: str) -> str:
        path = self._path(key)
        if os.path.exists(path):
            return path
        with self._lock:
            lock = self._key_locks.setdefault(key, threading.Lock())
        with lock:
            if not os.path.exists(path):
                self.blobs.download(key, path)
        with self._lock:
            self._key_locks.pop(key, None)
        return path

    def fetch(self, files: list[DataFile]) -> list[str]:
        return list(self._pool.map(lambda f: self._ensure(f.key), files))


def _sql_str(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _jsonable(v: Any) -> Any:
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, bytes):
        return v.hex()
    return v


class Gateway:
    def __init__(self, meta: MetaStore, blobs: BlobStore, cache_dir: str):
        self.meta = meta
        self.cache = FileCache(cache_dir, blobs)
        # Locked down: queries can only read files inside the cache directory,
        # cannot load extensions, and cannot change these settings.
        self.db = duckdb.connect(":memory:")
        for stmt in (  # order matters: allowed_directories must be set first
            f"SET allowed_directories = [{_sql_str(self.cache.root)}]",
            "SET enable_external_access = false",
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET lock_configuration = true",
        ):
            self.db.execute(stmt)

    def query(self, req: QueryIn) -> dict[str, Any]:
        start = time.perf_counter()
        if not req.sql.strip():
            raise HTTPException(400, "sql is required")
        max_rows = req.max_rows if req.max_rows and 0 < req.max_rows <= DEFAULT_MAX_ROWS else DEFAULT_MAX_ROWS
        pins = req.versions or {}

        # cursor() opens a new connection to the same database. Temp views are
        # private to it, so concurrent queries can read different versions of
        # the same table.
        conn = self.db.cursor()
        try:
            try:
                tables = parse_refs(conn, req.sql)
            except QueryRejected as e:
                raise HTTPException(400, str(e)) from None
            for name in pins:
                if name not in tables:
                    raise HTTPException(400, f"versions names {name!r}, which the query does not read")

            resolved: dict[str, int] = {}
            for name in tables:
                try:
                    table = self.meta.get_table(name)
                except NotFound:
                    raise HTTPException(404, f"table {name!r} not found") from None
                version = pins.get(name, table.current_version)
                try:
                    files = self.meta.snapshot(table.id, version)
                except NoSuchVersion:
                    raise HTTPException(
                        404, f"table {name!r} has no version {version} (latest is {table.current_version})"
                    ) from None
                if files:
                    try:
                        paths = self.cache.fetch(files)
                    except Exception as e:  # noqa: BLE001
                        raise HTTPException(502, f"fetching data files: {e}") from None
                    body = f"SELECT * FROM read_parquet([{', '.join(_sql_str(p) for p in paths)}])"
                else:
                    body = table.schema.select_empty()
                conn.execute(f"CREATE OR REPLACE TEMP VIEW {name} AS {body}")
                resolved[name] = version

            try:
                cur = conn.execute(req.sql)
                columns = [d[0] for d in cur.description]
                types = [str(d[1]) for d in cur.description]
                rows = cur.fetchmany(max_rows + 1)
            except duckdb.Error as e:
                raise HTTPException(400, str(e)) from None
        finally:
            conn.close()

        truncated = len(rows) > max_rows
        return {
            "columns": columns,
            "types": types,
            "rows": [[_jsonable(v) for v in r] for r in rows[:max_rows]],
            "truncated": truncated,
            "versions": resolved,  # the snapshot each table was read at
            "elapsed_ms": round((time.perf_counter() - start) * 1000, 3),
        }


def create_app(meta: MetaStore, blobs: BlobStore, cache_dir: str) -> FastAPI:
    gw = Gateway(meta, blobs, cache_dir)
    app = FastAPI(title="Superstore-lite read gateway")
    app.state.gateway = gw

    @app.get("/healthz")
    def healthz() -> str:
        return "ok"

    @app.get("/v1/tables")
    def list_tables() -> dict:
        return {"tables": [t.to_dict() for t in meta.list_tables()]}

    @app.get("/v1/tables/{name}")
    def describe(name: str) -> dict:
        try:
            t = meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None
        return {"table": t.to_dict(), "recent_versions": meta.versions(t.id)}

    @app.get("/v1/tables/{name}/rows")
    def rows(name: str, version: int | None = None, limit: int | None = None) -> dict:
        """Convenience for SELECT * FROM name at an optional version."""
        if not valid_ident(name):
            raise HTTPException(400, f"invalid table name {name!r}")
        pins = {name: version} if version is not None else None
        return gw.query(QueryIn(sql=f"SELECT * FROM {name}", versions=pins, max_rows=limit))

    @app.post("/v1/query")
    def query(req: QueryIn) -> dict:
        return gw.query(req)

    return app
