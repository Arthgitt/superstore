"""The write side: create tables and append batches of rows. Writers never
touch object storage or the metadata store directly."""

from __future__ import annotations

import secrets
from datetime import datetime, timezone
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import parquet_writer
from .blob import BlobStore
from .compactor import wait_visible
from .meta import AlreadyExists, DataFile, MetaStore, NotFound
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


def create_app(meta: MetaStore, blobs: BlobStore) -> FastAPI:
    app = FastAPI(title="Superstore-lite write API")

    @app.get("/healthz")
    def healthz() -> str:
        return "ok"

    # Plain `def` handlers run in FastAPI's thread pool, which suits the
    # blocking database and S3 clients.
    @app.post("/v1/tables", status_code=201)
    def create_table(req: CreateTableIn) -> dict:
        if not valid_ident(req.name):
            raise HTTPException(400, f"invalid table name {req.name!r}")
        schema = Schema(tuple(Column(c.name, c.type) for c in req.columns))
        try:
            schema.validate()
        except SchemaError as e:
            raise HTTPException(400, str(e)) from None
        try:
            return meta.create_table(req.name, schema).to_dict()
        except AlreadyExists as e:
            raise HTTPException(409, str(e)) from None

    @app.post("/v1/tables/{name}/append")
    def append(name: str, req: AppendIn) -> dict:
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
        try:
            table = meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None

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
            res = meta.stage_append(table.id, req.idempotency_key, DataFile(key, arrow.num_rows, len(data)))
            seq, duplicate = res.seq, res.duplicate

        visible = (wait_visible(meta, table.id, seq, req.wait_visible) if req.wait_visible
                   else meta.get_table_by_id(table.id).visible_seq >= seq)
        out = {"table": name, "seq": seq, "rows": len(req.rows), "duplicate": duplicate,
               "committed": True, "visible": visible}
        if key and not duplicate:
            out["staged_file"] = key
        return out

    return app
