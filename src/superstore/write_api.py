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
        """validate -> encode Parquet -> upload -> commit metadata.

        The upload happens before the commit, so a crash between the two
        leaves an unreferenced file (harmless, collected later) but never a
        version that points at a missing file.
        """
        if not 1 <= len(req.rows) <= MAX_BATCH_ROWS:
            raise HTTPException(400, f"batch must have 1 to {MAX_BATCH_ROWS} rows")
        try:
            table = meta.get_table(name)
        except NotFound as e:
            raise HTTPException(404, str(e)) from None

        # Fast path for retries: skip the encode and upload entirely.
        if req.idempotency_key:
            v = meta.lookup_append(table.id, req.idempotency_key)
            if v is not None:
                return {"table": name, "version": v, "rows": len(req.rows), "duplicate": True}

        try:
            arrow = table.schema.to_arrow(req.rows)
        except SchemaError as e:
            raise HTTPException(400, str(e)) from None
        data = parquet_writer.encode(arrow)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        key = f"tables/{table.id}/data/{stamp}-{secrets.token_hex(8)}.parquet"
        try:
            blobs.put(key, data)
        except Exception as e:  # noqa: BLE001 - surface storage failures as 502
            raise HTTPException(502, f"upload failed: {e}") from None

        res = meta.commit_append(table.id, req.idempotency_key,
                                 DataFile(key, arrow.num_rows, len(data)))
        out = {"table": name, "version": res.version, "rows": arrow.num_rows, "duplicate": res.duplicate}
        if not res.duplicate:
            out["file"] = key
        return out

    return app
