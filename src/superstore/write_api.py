"""The write side: create tables and append batches of rows. Writers never
touch object storage or the metadata store directly."""

from __future__ import annotations

import secrets
from datetime import datetime, timezone
from typing import Any

from fastapi import Depends, FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import metrics, parquet_writer
from .acl import PRIVILEGES, AccessStore, Principal, auth_dependency
from .blob import BlobStore
from .compactor import wait_visible
from .errors import answer_503_when_unavailable
from .groupcommit import GroupCommitter
from .limits import BodyLimit, Limits
from .meta import AlreadyExists, DataFile, MetaStore, NotFound, Table
from .schema import Column, Schema, SchemaError, valid_ident

MAX_BATCH_ROWS = 1_000_000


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
    answer_503_when_unavailable(app)
    access = AccessStore(meta)
    current = auth_dependency(access, limits.write_rate, limits.bad_key_rate)

    def get_table(name: str) -> Table:
        try:
            return meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None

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

        The answer means the batch is committed: durable, and ordered after
        every earlier batch to this table (its seq). It becomes readable once
        the compactor publishes it, which `visible` reports, and which
        wait_visible can wait for.

        The upload happens before the commit, so a crash between the two
        leaves an unreferenced file (harmless, collected later) but never a
        staged batch that points at a missing file.
        """
        if not 1 <= len(req.rows) <= MAX_BATCH_ROWS:
            raise HTTPException(400, f"batch must have 1 to {MAX_BATCH_ROWS} rows")
        table = get_table(name)
        access.require(who, table, "write")

        seq, duplicate, key = None, False, None
        # Fast path for retries: skip the encode and upload entirely.
        if req.idempotency_key:
            seq = meta.lookup_stage(table.id, req.idempotency_key)
            duplicate = seq is not None

        if seq is None:
            try:
                arrow = table.schema.to_arrow(req.rows)
            except SchemaError as e:
                raise HTTPException(400, str(e)) from None
            data = parquet_writer.encode(arrow)
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
            key = f"tables/{table.id}/staging/{stamp}-{secrets.token_hex(8)}.parquet"
            try:
                blobs.put(key, data)
            except Exception as e:  # noqa: BLE001 - surface storage failures as 502
                raise HTTPException(502, f"upload failed: {e}") from None
            f = DataFile(key, arrow.num_rows, len(data))
            res = (committer.stage(table.id, req.idempotency_key, f) if committer
                   else meta.stage_append(table.id, req.idempotency_key, f))
            seq, duplicate = res.seq, res.duplicate
            if not duplicate:
                metrics.ROWS.inc(arrow.num_rows)

        visible = (wait_visible(meta, table.id, seq, req.wait_visible) if req.wait_visible
                   else meta.get_table_by_id(table.id).visible_seq >= seq)
        out = {"table": name, "seq": seq, "rows": len(req.rows), "duplicate": duplicate,
               "committed": True, "visible": visible}
        if key and not duplicate:
            out["staged_file"] = key
        return out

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
        if not access.revoke(table, principal, privilege):
            raise HTTPException(404, "no such grant")
        return {"revoked": True}

    return app
