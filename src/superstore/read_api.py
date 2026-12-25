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
import dataclasses
import os
import time
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import uuid

import duckdb
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel

from . import metrics
from .acl import AccessStore, Principal, auth_dependency
from .blob import BlobStore
from .cache import FileCache, Lease
from .errors import add_error_handlers
from .limits import BodyLimit, Limits, QuerySlots, query_deadline
from .lineage import Lineage
from .meta import MetaStore, NoSuchVersion, NotFound, Table, VersionExpired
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
                 access: AccessStore, usage: UsageLog, limits: Limits, cache_bytes: int):
        self.limits = limits
        self.slots = QuerySlots(limits)
        self.meta = meta
        self.access = access
        self.usage = usage
        self.cache = FileCache(cache_dir, blobs, cache_bytes)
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

    def _scan(self, conn: duckdb.DuckDBPyConnection, table: Table, paths: list[str]) -> str:
        """The SELECT that reads a table from its files."""
        if not table.schema.evolved:
            return f"SELECT * FROM read_parquet([{', '.join(_sql_str(p) for p in paths)}])"
        # Files from before a column was added do not have it. An empty file
        # that has all columns gives the missing ones their type.
        cols = table.schema.columns
        full = os.path.join(self.lineage.dir, f"full{table.id}_{len(cols)}.parquet")
        if not os.path.exists(full):
            tmp = f"{full}.{uuid.uuid4().hex}.tmp"
            conn.execute(f"COPY ({table.schema.select_empty()}) TO {_sql_str(tmp)} (FORMAT parquet)")
            os.replace(tmp, full)
        files = ", ".join(_sql_str(p) for p in [full, *paths])
        names = ", ".join(f'"{c.name}"' for c in cols)
        return f"SELECT {names} FROM read_parquet([{files}], union_by_name = true)"

    def query(self, req: QueryIn, who: Principal) -> dict[str, Any]:
        # The lease keeps the files this query reads in the cache until it is done.
        with self.slots.slot(), metrics.QUERIES.track_inprogress(), self.cache.lease() as files_in_use:
            return self._query(req, who, files_in_use)

    def _query(self, req: QueryIn, who: Principal, files_in_use: Lease) -> dict[str, Any]:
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
                except NotFound as e:
                    raise HTTPException(404, str(e)) from None

            # Access control: every table must be readable, or nothing runs.
            privs = self.access.privileges(who, [t.id for t in tables])
            denied = [t for t in tables if "read" not in privs[t.id]]
            if denied:
                self.usage.record([ReadEvent(query_id, who.name, t.id, t.name, None, [], False, None, None, req.sql)
                                   for t in denied])
                raise HTTPException(403, f"{who.name} does not have read on table {denied[0].name!r}")

            resolved: dict[str, int] = {}
            snapshots = []
            for i, table in enumerate(tables):
                version = pins.get(table.name, table.current_version)
                try:
                    snapshots.append(self.meta.snapshot(table.id, version))
                except VersionExpired:
                    raise HTTPException(
                        410, f"version {version} of table {table.name!r} is older than the retention period "
                             f"and its files were deleted (latest is {table.current_version})") from None
                except NoSuchVersion:
                    raise HTTPException(
                        404, f"table {table.name!r} has no version {version} (latest is {table.current_version})"
                    ) from None
                # A version keeps the columns it had.
                tables[i] = dataclasses.replace(table, schema=table.schema.at(version))
                resolved[table.name] = version

            try:
                columns_read = self.lineage.columns_read(conn, req.sql, tables, req.params) if tables else {}
            except duckdb.Error as e:  # e.g. a column that does not exist: the user's error
                raise HTTPException(400, str(e)) from None

            for table, files in zip(tables, snapshots):
                if files:
                    try:
                        paths = files_in_use.fetch(files)
                    except Exception as e:  # noqa: BLE001
                        raise HTTPException(502, f"fetching data files: {e}") from None
                    body = self._scan(conn, table, paths)
                else:
                    body = table.schema.select_empty()
                conn.execute(f'CREATE OR REPLACE TEMP VIEW "{table.name}" AS {body}')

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


def create_app(meta: MetaStore, blobs: BlobStore, cache_dir: str, limits: Limits | None = None,
               cache_bytes: int = 10 << 30) -> FastAPI:
    limits = limits or Limits()
    access = AccessStore(meta)
    usage = UsageLog(meta)
    gw = Gateway(meta, blobs, cache_dir, access, usage, limits, cache_bytes)
    current = auth_dependency(access, limits.read_rate, limits.bad_key_rate)

    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        usage.close()  # write out buffered usage events on shutdown

    app = FastAPI(title="Superstore-lite read gateway", lifespan=lifespan)
    app.add_middleware(BodyLimit, max_bytes=limits.max_query_bytes)
    app.add_middleware(metrics.HttpMetrics, name="read-api")
    add_error_handlers(app)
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
    def list_tables(retired: bool = False, who: Principal = Depends(current)) -> dict:
        """Tables the caller can read. With retired=true, retired tables the
        caller can restore."""
        if retired:
            return {"tables": [t.to_dict() for t in meta.list_tables(retired=True)
                               if who.is_admin or t.owner == who.name]}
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
        return gw.query(QueryIn(sql=f'SELECT * FROM "{name}"', versions=pins, max_rows=limit), who)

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

    @app.get("/v1/tables/{name}/writers")
    def writers(name: str, days: int = Query(30, ge=1, le=3650), who: Principal = Depends(current)) -> dict:
        """Who appends to this table, and everything else that was done to it.
        For the table's owner and admins, also once it is retired."""
        t = meta.get_table(name, retired=True)
        access.require_owner(who, t)
        return {"table": t.name, "window_days": days, "writers": meta.writers(t.id, days),
                "events": meta.events(t.id)}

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
