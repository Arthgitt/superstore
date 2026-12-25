"""The write side: create tables and append batches of rows. Writers never
touch object storage or the metadata store directly."""

from __future__ import annotations

import secrets
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import metrics, parquet_writer
from .acl import PRIVILEGES, AccessStore, Principal, auth_dependency
from .blob import BlobStore
from .compactor import wait_visible
from .errors import add_error_handlers
from .groupcommit import GroupCommitter
from .limits import BodyLimit, Limits, too_many
from .meta import (AlreadyExists, Conflict, DataFile, MetaStore, NoSuchVersion, NotFound, Table, VersionExpired,
                   inline_file)
from .schema import Column, Schema, SchemaError, valid_ident

MAX_BATCH_ROWS = 1_000_000
MAX_PARTS = 10_000


class ColumnIn(BaseModel):
    name: str
    type: str


class CreateTableIn(BaseModel):
    name: str
    columns: list[ColumnIn]


class AppendIn(BaseModel):
    idempotency_key: str | None = Field(default=None, max_length=200)
    rows: list[dict[str, Any]]
    # Seconds to wait for the batch to become readable before answering.
    # 0 (default) answers as soon as the batch is committed.
    wait_visible: float = Field(default=0, ge=0, le=60)


class AddColumnsIn(BaseModel):
    columns: list[ColumnIn]
    if_not_exists: bool = False


class BeginReplaceIn(BaseModel):
    # The version the new content was made from. The commit fails if rows were
    # appended after it. Default: the table as it is now.
    version: int | None = None


class PartIn(BaseModel):
    rows: list[dict[str, Any]]


class CommitReplaceIn(BaseModel):
    parts: int = Field(ge=0)
    force: bool = False  # discard rows that were appended in the meantime


class RollbackIn(BaseModel):
    version: int


class PrincipalIn(BaseModel):
    name: str
    is_admin: bool = False


class GrantIn(BaseModel):
    principal: str
    privilege: str


def create_app(meta: MetaStore, blobs: BlobStore, group_commit: bool = True,
               limits: Limits | None = None) -> FastAPI:
    """group_commit batches concurrent appends to the same table into one
    metadata transaction (see groupcommit.py). Turn it off only to compare."""
    limits = limits or Limits()
    app = FastAPI(title="Superstore-lite write API")
    app.add_middleware(BodyLimit, max_bytes=limits.max_append_bytes)
    app.add_middleware(metrics.HttpMetrics, name="write-api")
    committer = GroupCommitter(meta) if group_commit else None
    app.state.committer = committer
    add_error_handlers(app)
    access = AccessStore(meta)
    current = auth_dependency(access, limits.write_rate, limits.bad_key_rate)

    def get_table(name: str) -> Table:
        try:
            return meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None

    def owned_table(name: str, who: Principal, retired: bool = False) -> Table:
        table = meta.get_table(name, retired=retired)
        access.require_owner(who, table)
        return table

    def encode(table: Table, rows: list[dict[str, Any]]) -> tuple[bytes, int]:
        if not 1 <= len(rows) <= MAX_BATCH_ROWS:
            raise HTTPException(400, f"batch must have 1 to {MAX_BATCH_ROWS} rows")
        try:
            arrow = table.schema.to_arrow(rows)
        except SchemaError as e:
            raise HTTPException(400, str(e)) from None
        return parquet_writer.encode(arrow), arrow.num_rows

    def new_key(table: Table, kind: str) -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"tables/{table.id}/{kind}/{stamp}-{secrets.token_hex(8)}.parquet"

    def upload(table: Table, kind: str, data: bytes) -> str:
        key = new_key(table, kind)
        try:
            blobs.put(key, data)
        except Exception as e:  # noqa: BLE001 - surface storage failures as 502
            raise HTTPException(502, f"upload failed: {e}") from None
        return key

    @app.get("/healthz")
    def healthz() -> str:
        return "ok"

    # Plain `def` handlers run in FastAPI's thread pool, which suits the
    # blocking database and S3 clients.
    @app.post("/v1/tables", status_code=201)
    def create_table(req: CreateTableIn, who: Principal = Depends(current)) -> dict:
        """Any principal can create a table and becomes its owner."""
        if not valid_ident(req.name):
            raise HTTPException(400, f"invalid table name {req.name!r}")
        schema = Schema(tuple(Column(c.name, c.type) for c in req.columns))
        try:
            schema.validate()
        except SchemaError as e:
            raise HTTPException(400, str(e)) from None
        try:
            return meta.create_table(req.name, schema, owner=who.name).to_dict()
        except AlreadyExists as e:
            raise HTTPException(409, str(e)) from None

    @app.post("/v1/tables/{name}/append")
    def append(name: str, req: AppendIn, who: Principal = Depends(current)) -> dict:
        """validate -> encode Parquet -> upload to staging -> commit.

        A small batch skips the upload: its bytes are part of the commit, so
        many small appends do not leave as many small objects behind.

        The answer means the batch is committed: durable, and ordered after
        every earlier batch to this table (its seq). It becomes readable once
        the compactor publishes it, which `visible` reports, and which
        wait_visible can wait for.

        The upload happens before the commit, so a crash between the two
        leaves an unreferenced file (harmless, collected later) but never a
        staged batch that points at a missing file.
        """
        table = get_table(name)
        access.require(who, table, "write")

        seq, duplicate, f = None, False, None
        # Fast path for retries: skip the encode and upload entirely.
        if req.idempotency_key:
            seq = meta.lookup_stage(table.id, req.idempotency_key)
            duplicate = seq is not None

        if seq is None:
            if limits.max_pending and table.last_seq - table.visible_seq >= limits.max_pending:
                raise too_many(f"{table.last_seq - table.visible_seq} batches of table {name!r} wait to be published; "
                               "send fewer and larger batches", 5)
            data, rows = encode(table, req.rows)
            if len(data) <= limits.inline_bytes:
                f = inline_file(data, rows, who.name)
            else:
                f = DataFile(upload(table, "staging", data), rows, len(data), who.name)
            res = (committer.stage(table.id, req.idempotency_key, f) if committer
                   else meta.stage_append(table.id, req.idempotency_key, f))
            seq, duplicate = res.seq, res.duplicate
            if not duplicate:
                metrics.ROWS.inc(rows)

        visible = (wait_visible(meta, table.id, seq, req.wait_visible) if req.wait_visible
                   else meta.get_table_by_id(table.id).visible_seq >= seq)
        out = {"table": name, "seq": seq, "rows": len(req.rows), "duplicate": duplicate,
               "committed": True, "visible": visible}
        if f and not f.inline and not duplicate:
            out["staged_file"] = f.key
        return out

    # ---- changing tables --------------------------------------------------

    @app.post("/v1/tables/{name}/columns")
    def add_columns(name: str, req: AddColumnsIn, who: Principal = Depends(current)) -> dict:
        """Add columns. Rows from before have NULL there."""
        table = owned_table(name, who)
        columns = [Column(c.name, c.type) for c in req.columns]
        try:
            Schema(tuple(columns)).validate()  # the new columns by themselves
            return meta.add_columns(table, columns, who.name, req.if_not_exists).to_dict()
        except SchemaError as e:
            raise HTTPException(400, str(e)) from None
        except AlreadyExists as e:
            raise HTTPException(409, str(e)) from None

    # Replacing the content of a table: begin, send the parts, commit. Readers
    # see the old rows until the commit and all new ones after it.

    @app.post("/v1/tables/{name}/replace", status_code=201)
    def begin_replace(name: str, req: BeginReplaceIn, who: Principal = Depends(current)) -> dict:
        table = owned_table(name, who)
        try:
            return {"table": name, "replace_id": meta.begin_replace(table, req.version)}
        except NoSuchVersion:
            raise HTTPException(404, f"table {name!r} has no version {req.version}") from None

    @app.put("/v1/tables/{name}/replace/{replace_id}/parts/{part}")
    def add_part(name: str, replace_id: uuid.UUID, part: int, req: PartIn, who: Principal = Depends(current)) -> dict:
        """Parts are numbered from 0. Sending one again changes nothing."""
        if not 0 <= part < MAX_PARTS:
            raise HTTPException(400, f"part must be from 0 to {MAX_PARTS - 1}")
        table = owned_table(name, who)
        data, rows = encode(table, req.rows)
        fresh = meta.add_part(table.id, str(replace_id), part, DataFile(upload(table, "data", data), rows, len(data)))
        return {"part": part, "rows": rows, "duplicate": not fresh}

    @app.post("/v1/tables/{name}/replace/{replace_id}/commit")
    def commit_replace(name: str, replace_id: uuid.UUID, req: CommitReplaceIn, who: Principal = Depends(current)) -> dict:
        table = owned_table(name, who)
        return {"table": name, "version": meta.commit_replace(table, str(replace_id), req.parts, who.name, req.force)}

    @app.post("/v1/tables/{name}/rollback")
    def rollback(name: str, req: RollbackIn, who: Principal = Depends(current)) -> dict:
        """Give a table the rows it had at an older version, as a new version.
        This is itself a replacement, so it can be undone the same way."""
        table = owned_table(name, who)
        try:
            files = meta.snapshot(table.id, req.version)
        except VersionExpired:
            raise HTTPException(410, f"the files of version {req.version} were already deleted") from None
        except NoSuchVersion:
            raise HTTPException(404, f"table {name!r} has no version {req.version}") from None
        replace_id = meta.begin_replace(table)

        def copy(item: tuple[int, DataFile]) -> None:
            part, f = item
            key = new_key(table, "data")
            try:
                blobs.copy(f.key, key)
            except Exception as e:  # noqa: BLE001
                raise HTTPException(502, f"copying {f.key} failed: {e}") from None
            meta.add_part(table.id, replace_id, part, DataFile(key, f.row_count, f.size_bytes))

        with ThreadPoolExecutor(max_workers=8) as pool:
            list(pool.map(copy, enumerate(files)))
        return {"table": name, "version": meta.commit_replace(table, replace_id, len(files), who.name)}

    @app.delete("/v1/tables/{name}")
    def retire(name: str, force: bool = False, who: Principal = Depends(current)) -> dict:
        """Hide a table from everyone. It can be restored until the compactor
        deletes it for good some days later."""
        table = owned_table(name, who, retired=True)
        if not table.retired_at:
            others = [] if force else meta.used_by_others(table.id, who.name)
            if others:
                raise Conflict(f"table {name!r} was used in the last 30 days by {', '.join(others)}; "
                               "use force to retire it anyway")
            meta.retire(table, who.name)
        return meta.get_table_by_id(table.id).to_dict()

    @app.post("/v1/tables/{name}/restore")
    def restore(name: str, who: Principal = Depends(current)) -> dict:
        table = owned_table(name, who, retired=True)
        meta.restore_table(table, who.name)
        return meta.get_table_by_id(table.id).to_dict()

    @app.post("/v1/tables/{name}/purge")
    def purge(name: str, who: Principal = Depends(current)) -> dict:
        """Delete a retired table for good, without waiting. No way back."""
        table = owned_table(name, who, retired=True)
        meta.start_purge(table.id, who.name)
        return {"table": name, "purged": True}

    # ---- access control ---------------------------------------------------

    @app.post("/v1/principals", status_code=201)
    def create_principal(req: PrincipalIn, who: Principal = Depends(current)) -> dict:
        """Admins create principals. The API key is returned once and never stored."""
        if not who.is_admin:
            raise HTTPException(403, "only admins can create principals")
        if not valid_ident(req.name):
            raise HTTPException(400, f"invalid principal name {req.name!r}")
        try:
            key = access.create_principal(req.name, req.is_admin)
        except AlreadyExists as e:
            raise HTTPException(409, str(e)) from None
        return {"name": req.name, "is_admin": req.is_admin, "api_key": key}

    @app.get("/v1/tables/{name}/grants")
    def list_grants(name: str, who: Principal = Depends(current)) -> dict:
        table = get_table(name)
        access.require_owner(who, table)
        return {"table": name, "owner": table.owner, "grants": access.list_grants(table)}

    @app.post("/v1/tables/{name}/grants", status_code=201)
    def grant(name: str, req: GrantIn, who: Principal = Depends(current)) -> dict:
        table = get_table(name)
        access.require_owner(who, table)
        if req.privilege not in PRIVILEGES:
            raise HTTPException(400, f"privilege must be one of {PRIVILEGES}")
        if not access.principal_exists(req.principal):
            raise HTTPException(404, f"principal {req.principal!r} not found")
        access.grant(table, req.principal, req.privilege, who.name)
        return {"table": name, "principal": req.principal, "privilege": req.privilege}

    @app.delete("/v1/tables/{name}/grants/{principal}/{privilege}")
    def revoke(name: str, principal: str, privilege: str, who: Principal = Depends(current)) -> dict:
        table = get_table(name)
        access.require_owner(who, table)
        if not access.revoke(table, principal, privilege, who.name):
            raise HTTPException(404, "no such grant")
        return {"revoked": True}

    return app
