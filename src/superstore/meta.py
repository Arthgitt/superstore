"""The metadata store: table definitions, versions (snapshots), the data files
in each version, and idempotency keys. It lives in CockroachDB, so every
commit is a serializable, Raft-replicated transaction."""

from __future__ import annotations

import json
import random
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, TypeVar

import psycopg
from psycopg import errors as pgerr
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .schema import Schema

T = TypeVar("T")


class NotFound(LookupError):
    pass


class AlreadyExists(Exception):
    pass


class NoSuchVersion(LookupError):
    pass


DDL = """
CREATE TABLE IF NOT EXISTS tables (
    id              INT8        PRIMARY KEY DEFAULT unique_rowid(),
    name            STRING      NOT NULL UNIQUE,
    schema          JSONB       NOT NULL,
    current_version INT8        NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per committed version of a table. Version 0 is the empty table.
CREATE TABLE IF NOT EXISTS table_versions (
    table_id     INT8        NOT NULL REFERENCES tables (id),
    version      INT8        NOT NULL,
    kind         STRING      NOT NULL,
    row_count    INT8        NOT NULL DEFAULT 0,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (table_id, version)
);

-- A data file is live in versions [added_version, removed_version).
-- Compaction retires small files by setting removed_version.
CREATE TABLE IF NOT EXISTS data_files (
    table_id        INT8   NOT NULL REFERENCES tables (id),
    file_key        STRING NOT NULL,
    added_version   INT8   NOT NULL,
    removed_version INT8   NULL,
    row_count       INT8   NOT NULL,
    size_bytes      INT8   NOT NULL,
    PRIMARY KEY (table_id, file_key)
);

-- Idempotency keys: a retried append returns the original version instead
-- of adding the rows twice.
CREATE TABLE IF NOT EXISTS appends (
    table_id        INT8        NOT NULL REFERENCES tables (id),
    idempotency_key STRING      NOT NULL,
    version         INT8        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (table_id, idempotency_key)
);
"""


@dataclass
class Table:
    id: int
    name: str
    schema: Schema
    current_version: int
    created_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": str(self.id),  # INT8 ids exceed JavaScript's safe integer range
            "name": self.name,
            "schema": self.schema.to_dict(),
            "current_version": self.current_version,
            "created_at": self.created_at.isoformat(),
        }


@dataclass
class DataFile:
    key: str
    row_count: int
    size_bytes: int


@dataclass
class CommitResult:
    version: int
    duplicate: bool = False


class MetaStore:
    def __init__(self, dsn: str, min_size: int = 2, max_size: int = 32):
        self.pool = ConnectionPool(dsn, min_size=min_size, max_size=max_size,
                                   kwargs={"autocommit": False}, open=True)
        self.pool.wait(timeout=60)

    def close(self) -> None:
        self.pool.close()

    def run_tx(self, fn: Callable[[psycopg.Cursor], T], max_retries: int = 20) -> T:
        """Run fn in a transaction, retrying CockroachDB's serialization
        failures (SQLSTATE 40001) with jittered exponential backoff. These are
        expected under contention: Cockroach aborts one of two conflicting
        transactions and asks the client to try again."""
        for attempt in range(max_retries):
            with self.pool.connection() as conn:
                try:
                    with conn.transaction():
                        with conn.cursor(row_factory=dict_row) as cur:
                            return fn(cur)
                except pgerr.SerializationFailure:
                    if attempt == max_retries - 1:
                        raise
            time.sleep(min(0.5, 0.002 * 2**attempt) * random.random())
        raise RuntimeError("unreachable")

    def migrate(self) -> None:
        with self.pool.connection() as conn:
            conn.execute(DDL)
            conn.commit()

    def create_table(self, name: str, schema: Schema) -> Table:
        def tx(cur: psycopg.Cursor) -> dict:
            cur.execute("INSERT INTO tables (name, schema) VALUES (%s, %s) RETURNING id, created_at",
                        (name, json.dumps(schema.to_dict())))
            row = cur.fetchone()
            cur.execute("INSERT INTO table_versions (table_id, version, kind) VALUES (%s, 0, 'create')",
                        (row["id"],))
            return row

        try:
            row = self.run_tx(tx)
        except pgerr.UniqueViolation:
            raise AlreadyExists(f"table {name!r} already exists") from None
        return Table(row["id"], name, schema, 0, row["created_at"])

    @staticmethod
    def _table(row: dict) -> Table:
        sc = row["schema"]
        if isinstance(sc, str):
            sc = json.loads(sc)
        return Table(row["id"], row["name"], Schema.from_dict(sc), row["current_version"], row["created_at"])

    def get_table(self, name: str) -> Table:
        with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT id, name, schema, current_version, created_at FROM tables WHERE name = %s",
                        (name,))
            row = cur.fetchone()
            conn.rollback()
        if row is None:
            raise NotFound(f"table {name!r} not found")
        return self._table(row)

    def list_tables(self) -> list[Table]:
        with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT id, name, schema, current_version, created_at FROM tables ORDER BY name")
            rows = cur.fetchall()
            conn.rollback()
        return [self._table(r) for r in rows]

    def lookup_append(self, table_id: int, key: str) -> int | None:
        """The version an idempotency key was committed in, if any."""
        with self.pool.connection() as conn:
            row = conn.execute("SELECT version FROM appends WHERE table_id = %s AND idempotency_key = %s",
                               (table_id, key)).fetchone()
            conn.rollback()
        return row[0] if row else None

    def commit_append(self, table_id: int, key: str | None, f: DataFile) -> CommitResult:
        """Atomically make f part of a new table version.

        Every append to a table reads and updates that table's row in
        `tables`. This orders writes per table, and it is also the single-table
        bottleneck that the benchmarks measure: all commits to one table
        contend on one row, and so on one Raft range.

        If key was already committed nothing changes and duplicate is True;
        the caller's uploaded file is then an orphan for garbage collection.
        """
        def tx(cur: psycopg.Cursor) -> CommitResult:
            if key:
                cur.execute("SELECT version FROM appends WHERE table_id = %s AND idempotency_key = %s",
                            (table_id, key))
                row = cur.fetchone()
                if row:
                    return CommitResult(row["version"], duplicate=True)
            cur.execute("SELECT current_version FROM tables WHERE id = %s FOR UPDATE", (table_id,))
            version = cur.fetchone()["current_version"] + 1
            cur.execute("INSERT INTO table_versions (table_id, version, kind, row_count) "
                        "VALUES (%s, %s, 'append', %s)", (table_id, version, f.row_count))
            cur.execute("INSERT INTO data_files (table_id, file_key, added_version, row_count, size_bytes) "
                        "VALUES (%s, %s, %s, %s, %s)", (table_id, f.key, version, f.row_count, f.size_bytes))
            if key:
                cur.execute("INSERT INTO appends (table_id, idempotency_key, version) VALUES (%s, %s, %s)",
                            (table_id, key, version))
            cur.execute("UPDATE tables SET current_version = %s WHERE id = %s", (version, table_id))
            return CommitResult(version)

        return self.run_tx(tx)

    def snapshot(self, table_id: int, version: int) -> list[DataFile]:
        """The files that make up a table at a version. Files are immutable and
        versions append-only, so a committed snapshot never changes: readers
        that pin a version get repeatable reads."""
        with self.pool.connection() as conn:
            exists = conn.execute(
                "SELECT 1 FROM table_versions WHERE table_id = %s AND version = %s",
                (table_id, version)).fetchone()
            if not exists:
                conn.rollback()
                raise NoSuchVersion(version)
            rows = conn.execute(
                """SELECT file_key, row_count, size_bytes FROM data_files
                   WHERE table_id = %s AND added_version <= %s
                     AND (removed_version IS NULL OR removed_version > %s)
                   ORDER BY added_version, file_key""",
                (table_id, version, version)).fetchall()
            conn.rollback()
        return [DataFile(*r) for r in rows]

    def versions(self, table_id: int, limit: int = 20) -> list[dict[str, Any]]:
        with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute("""SELECT version, kind, row_count, committed_at FROM table_versions
                           WHERE table_id = %s ORDER BY version DESC LIMIT %s""", (table_id, limit))
            rows = cur.fetchall()
            conn.rollback()
        for r in rows:
            r["committed_at"] = r["committed_at"].isoformat()
        return rows
