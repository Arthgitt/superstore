"""The SQL read gateway.

Clients send SQL that names warehouse tables. The gateway resolves each name
to a pinned snapshot (a list of immutable Parquet files), fetches those files
into a local cache, and runs the query in an embedded DuckDB. Clients never
see file paths.

Every request is authenticated, every table a query touches must be readable
by the caller, and every query is logged with the columns it read.
"""

from __future__ import annotations

import contextlib
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import uuid

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel

from .acl import AccessStore, Principal, auth_dependency
from .blob import BlobStore
from .errors import answer_503_when_unavailable
from .limits import BodyLimit, Limits, QuerySlots, query_deadline
from .lineage import Lineage
from .meta import DataFile, MetaStore, NoSuchVersion, NotFound, Table, VersionExpired
from .schema import valid_ident
from .sqlrefs import QueryRejected, parse_refs
from .usage import ReadEvent, UsageLog, readers_report, recent_reads

DEFAULT_MAX_ROWS = 10_000

Scalar = bool | int | float | str | None


class QueryIn(BaseModel):
    sql: str
    # Values for ? (a list) or $name (an object) placeholders in sql.
    params: list[Scalar] | dict[str, Scalar] | None = None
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
    def __init__(self, meta: MetaStore, blobs: BlobStore, cache_dir: str,
                 access: AccessStore, usage: UsageLog, limits: Limits):
        self.limits = limits
        self.slots = QuerySlots(limits)
        self.meta = meta
        self.access = access
        self.usage = usage
        self.cache = FileCache(cache_dir, blobs)
        self.lineage = Lineage(os.path.join(self.cache.root, "_shadow"))
        # Locked down: queries can only read files inside the cache directory,
        # cannot load extensions, and cannot change these settings.
        self.db = duckdb.connect(":memory:")
        spill = os.path.join(self.cache.root, "_spill")
        for stmt in (  # order matters: directories must be set before access is cut
            f"SET temp_directory = {_sql_str(spill)}",
            f"SET max_temp_directory_size = {_sql_str(limits.query_temp_disk)}",
            f"SET memory_limit = {_sql_str(limits.query_memory)}",
            f"SET allowed_directories = [{_sql_str(self.cache.root)}]",
            "SET enable_external_access = false",
            "SET autoinstall_known_extensions = false",
            "SET autoload_known_extensions = false",
            "SET lock_configuration = true",
        ):
            self.db.execute(stmt)

    def query(self, req: QueryIn, who: Principal) -> dict[str, Any]:
        with self.slots.slot():
            return self._query(req, who)

    def _query(self, req: QueryIn, who: Principal) -> dict[str, Any]:
        start = time.perf_counter()
        if not req.sql.strip():
            raise HTTPException(400, "sql is required")
        max_rows = req.max_rows if req.max_rows and 0 < req.max_rows <= DEFAULT_MAX_ROWS else DEFAULT_MAX_ROWS
        pins = req.versions or {}
        query_id = uuid.uuid4()

        # cursor() opens a new connection to the same database. Temp views are
        # private to it, so concurrent queries can read different versions of
        # the same table.
        conn = self.db.cursor()
        try:
            try:
                names = parse_refs(conn, req.sql)
            except QueryRejected as e:
                raise HTTPException(400, str(e)) from None
            for name in pins:
                if name not in names:
                    raise HTTPException(400, f"versions names {name!r}, which the query does not read")
            tables = []
            for name in names:
                try:
                    tables.append(self.meta.get_table(name))
                except NotFound:
                    raise HTTPException(404, f"table {name!r} not found") from None

            # Access control: every table must be readable, or nothing runs.
            privs = self.access.privileges(who, [t.id for t in tables])
            denied = [t for t in tables if "read" not in privs[t.id]]
            if denied:
                self.usage.record([ReadEvent(query_id, who.name, t.id, t.name, None, [], False, None, None, req.sql)
                                   for t in denied])
                raise HTTPException(403, f"{who.name} does not have read on table {denied[0].name!r}")

            try:
                columns_read = self.lineage.columns_read(conn, req.sql, tables, req.params) if tables else {}
            except duckdb.Error as e:  # e.g. a column that does not exist: the user's error
                raise HTTPException(400, str(e)) from None

            resolved: dict[str, int] = {}
            for table in tables:
                version = pins.get(table.name, table.current_version)
                try:
                    files = self.meta.snapshot(table.id, version)
                except VersionExpired:
                    raise HTTPException(
                        410, f"version {version} of table {table.name!r} is older than the retention period "
                             f"and its files were deleted (latest is {table.current_version})") from None
                except NoSuchVersion:
                    raise HTTPException(
                        404, f"table {table.name!r} has no version {version} (latest is {table.current_version})"
                    ) from None
                if files:
                    try:
                        paths = self.cache.fetch(files)
                    except Exception as e:  # noqa: BLE001
                        raise HTTPException(502, f"fetching data files: {e}") from None
                    body = f"SELECT * FROM read_parquet([{', '.join(_sql_str(p) for p in paths)}])"
                else:
                    body = table.schema.select_empty()
                conn.execute(f"CREATE OR REPLACE TEMP VIEW {table.name} AS {body}")
                resolved[table.name] = version

            try:
                with query_deadline(conn, self.limits.query_seconds):
                    cur = conn.execute(req.sql, req.params)
                    columns = [d[0] for d in cur.description]
                    types = [str(d[1]) for d in cur.description]
                    rows = cur.fetchmany(max_rows + 1)
            except duckdb.Error as e:
                raise HTTPException(400, str(e)) from None
        finally:
            conn.close()

        truncated = len(rows) > max_rows
        elapsed = round((time.perf_counter() - start) * 1000, 3)
        returned = min(len(rows), max_rows)
        self.usage.record([ReadEvent(query_id, who.name, t.id, t.name, resolved[t.name], columns_read[t.name],
                                     True, returned, elapsed, req.sql) for t in tables])
        return {
            "query_id": str(query_id),
            "columns": columns,
            "types": types,
            "rows": [[_jsonable(v) for v in r] for r in rows[:max_rows]],
            "truncated": truncated,
            "versions": resolved,       # the snapshot each table was read at
            "columns_read": columns_read,  # what the usage log recorded
            "elapsed_ms": elapsed,
        }


def create_app(meta: MetaStore, blobs: BlobStore, cache_dir: str, limits: Limits | None = None) -> FastAPI:
    limits = limits or Limits()
    access = AccessStore(meta)
    usage = UsageLog(meta)
    gw = Gateway(meta, blobs, cache_dir, access, usage, limits)
    current = auth_dependency(access, limits.read_rate, limits.bad_key_rate)

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        usage.close()  # write out buffered usage events on shutdown

    app = FastAPI(title="Superstore-lite read gateway", lifespan=lifespan)
    app.add_middleware(BodyLimit, max_bytes=limits.max_query_bytes)
    answer_503_when_unavailable(app)
    app.state.gateway = gw
    app.state.usage = usage

    def readable_table(name: str, who: Principal) -> Table:
        try:
            t = meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None
        access.require(who, t, "read")
        return t

    @app.get("/healthz")
    def healthz() -> str:
        return "ok"

    @app.get("/v1/whoami")
    def whoami(who: Principal = Depends(current)) -> dict:
        return {"name": who.name, "is_admin": who.is_admin}

    @app.get("/v1/tables")
    def list_tables(who: Principal = Depends(current)) -> dict:
        """Tables the caller can read."""
        allowed = access.readable_table_ids(who)
        return {"tables": [t.to_dict() for t in meta.list_tables() if allowed is None or t.id in allowed]}

    @app.get("/v1/tables/{name}")
    def describe(name: str, who: Principal = Depends(current)) -> dict:
        t = readable_table(name, who)
        return {"table": t.to_dict(), "recent_versions": meta.versions(t.id)}

    @app.get("/v1/tables/{name}/rows")
    def rows(name: str, version: int | None = None, limit: int | None = None,
             who: Principal = Depends(current)) -> dict:
        """Convenience for SELECT * FROM name at an optional version."""
        if not valid_ident(name):
            raise HTTPException(400, f"invalid table name {name!r}")
        pins = {name: version} if version is not None else None
        return gw.query(QueryIn(sql=f"SELECT * FROM {name}", versions=pins, max_rows=limit), who)

    @app.post("/v1/query")
    def query(req: QueryIn, who: Principal = Depends(current)) -> dict:
        return gw.query(req, who)

    @app.get("/v1/tables/{name}/readers")
    def readers(name: str, days: int = Query(30, ge=1, le=3650), who: Principal = Depends(current)) -> dict:
        """Who reads this table, which columns, and which columns nobody reads.
        For the table's owner and admins."""
        try:
            t = meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None
        access.require_owner(who, t)
        return readers_report(meta, t, days)

    @app.get("/v1/usage")
    def usage_log(principal: str | None = None, table: str | None = None,
                  limit: int = Query(50, ge=1, le=1000), who: Principal = Depends(current)) -> dict:
        """Recent reads. Admins see everyone's; others see only their own."""
        if not who.is_admin:
            if principal not in (None, who.name):
                raise HTTPException(403, "only admins can see other principals' reads")
            principal = who.name
        t = None
        if table:
            try:
                t = meta.get_table(table)
            except NotFound as e:
                raise HTTPException(404, str(e)) from None
        return {"reads": recent_reads(meta, principal, t, limit)}

    return app
