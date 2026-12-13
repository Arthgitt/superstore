"""The metadata store: table definitions, staged write batches, versions
(snapshots), the data files in each version, and idempotency keys. It lives
in CockroachDB, so every commit is a serializable, Raft-replicated
transaction.

Two kinds of commit happen here:

- stage_append (write path): a batch is durably committed and given the
  next sequence number for its table. It is not readable yet.
- publish (compactor): staged batches are merged into a Parquet file and a
  new table version that includes them is published. Readers see it from
  then on.
"""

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


class PublishConflict(Exception):
    """Another compactor already published some of these batches or files."""


DDL = """
CREATE TABLE IF NOT EXISTS tables (
    id              INT8        PRIMARY KEY DEFAULT unique_rowid(),
    name            STRING      NOT NULL UNIQUE,
    schema          JSONB       NOT NULL,
    current_version INT8        NOT NULL DEFAULT 0,
    last_seq        INT8        NOT NULL DEFAULT 0,  -- last staged batch
    visible_seq     INT8        NOT NULL DEFAULT 0,  -- batches <= this are readable
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
ALTER TABLE tables ADD COLUMN IF NOT EXISTS last_seq INT8 NOT NULL DEFAULT 0;
ALTER TABLE tables ADD COLUMN IF NOT EXISTS visible_seq INT8 NOT NULL DEFAULT 0;
ALTER TABLE tables ADD COLUMN IF NOT EXISTS owner STRING NULL;

-- One row per committed version of a table. Version 0 is the empty table.
CREATE TABLE IF NOT EXISTS table_versions (
    table_id     INT8        NOT NULL REFERENCES tables (id),
    version      INT8        NOT NULL,
    kind         STRING      NOT NULL,   -- create | compact | merge
    row_count    INT8        NOT NULL DEFAULT 0,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (table_id, version)
);

-- A data file is live in versions [added_version, removed_version).
CREATE TABLE IF NOT EXISTS data_files (
    table_id        INT8   NOT NULL REFERENCES tables (id),
    file_key        STRING NOT NULL,
    added_version   INT8   NOT NULL,
    removed_version INT8   NULL,
    row_count       INT8   NOT NULL,
    size_bytes      INT8   NOT NULL,
    PRIMARY KEY (table_id, file_key)
);

-- Write batches that are committed (durable, ordered by seq) but may not be
-- visible yet. compacted_in is the version that made the batch readable.
-- The unique idempotency key means a retried append is never staged twice.
CREATE TABLE IF NOT EXISTS staged_batches (
    table_id        INT8        NOT NULL REFERENCES tables (id),
    seq             INT8        NOT NULL,
    file_key        STRING      NOT NULL,
    row_count       INT8        NOT NULL,
    size_bytes      INT8        NOT NULL,
    idempotency_key STRING      NULL,
    committed_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    compacted_in    INT8        NULL,
    PRIMARY KEY (table_id, seq),
    UNIQUE INDEX staged_idem (table_id, idempotency_key),
    INDEX staged_pending (table_id, seq) WHERE compacted_in IS NULL
);
"""


@dataclass
class Table:
    id: int
    name: str
    schema: Schema
    current_version: int
    created_at: datetime
    last_seq: int = 0
    visible_seq: int = 0
    owner: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": str(self.id),  # INT8 ids exceed JavaScript's safe integer range
            "name": self.name,
            "schema": self.schema.to_dict(),
            "current_version": self.current_version,
            "last_seq": self.last_seq,
            "visible_seq": self.visible_seq,
            "owner": self.owner,
            "created_at": self.created_at.isoformat(),
        }


@dataclass
class DataFile:
    key: str
    row_count: int
    size_bytes: int


@dataclass
class StageResult:
    seq: int
    duplicate: bool = False


@dataclass
class StagedBatch:
    seq: int
    key: str
    row_count: int
    size_bytes: int


_TABLE_COLS = "id, name, schema, current_version, created_at, last_seq, visible_seq, owner"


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

    def _read(self, sql: str, params: tuple = (), one: bool = False) -> Any:
        with self.pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            cur.execute(sql, params)
            rows = cur.fetchone() if one else cur.fetchall()
            conn.rollback()
        return rows

    def migrate(self) -> None:
        from .acl import ACL_DDL
        from .usage import USAGE_DDL

        with self.pool.connection() as conn:
            for stmt in (DDL + ACL_DDL + USAGE_DDL).split(";"):
                if stmt.strip():
                    conn.execute(stmt)
            conn.commit()

    # ---- tables -----------------------------------------------------------

    def create_table(self, name: str, schema: Schema, owner: str | None = None) -> Table:
        """Create a table. The owner gets read and write grants in the same
        transaction, so a new table is never left without anyone who can use it."""
        def tx(cur: psycopg.Cursor) -> dict:
            cur.execute("INSERT INTO tables (name, schema, owner) VALUES (%s, %s, %s) RETURNING id, created_at",
                        (name, json.dumps(schema.to_dict()), owner))
            row = cur.fetchone()
            cur.execute("INSERT INTO table_versions (table_id, version, kind) VALUES (%s, 0, 'create')",
                        (row["id"],))
            if owner:
                for priv in ("read", "write"):
                    cur.execute("INSERT INTO grants (table_id, principal, privilege, granted_by) "
                                "VALUES (%s, %s, %s, %s)", (row["id"], owner, priv, owner))
            return row

        try:
            row = self.run_tx(tx)
        except pgerr.UniqueViolation:
            raise AlreadyExists(f"table {name!r} already exists") from None
        return Table(row["id"], name, schema, 0, row["created_at"], owner=owner)

    @staticmethod
    def _table(row: dict) -> Table:
        sc = row["schema"]
        if isinstance(sc, str):
            sc = json.loads(sc)
        return Table(row["id"], row["name"], Schema.from_dict(sc), row["current_version"],
                     row["created_at"], row["last_seq"], row["visible_seq"], row["owner"])

    def get_table(self, name: str) -> Table:
        row = self._read(f"SELECT {_TABLE_COLS} FROM tables WHERE name = %s", (name,), one=True)
        if row is None:
            raise NotFound(f"table {name!r} not found")
        return self._table(row)

    def get_table_by_id(self, table_id: int) -> Table:
        row = self._read(f"SELECT {_TABLE_COLS} FROM tables WHERE id = %s", (table_id,), one=True)
        if row is None:
            raise NotFound(f"table id {table_id} not found")
        return self._table(row)

    def list_tables(self) -> list[Table]:
        return [self._table(r) for r in self._read(f"SELECT {_TABLE_COLS} FROM tables ORDER BY name")]

    # ---- write path -------------------------------------------------------

    def lookup_stage(self, table_id: int, key: str) -> int | None:
        """The seq an idempotency key was staged as, if any."""
        row = self._read("SELECT seq FROM staged_batches WHERE table_id = %s AND idempotency_key = %s",
                         (table_id, key), one=True)
        return row["seq"] if row else None

    def stage_append(self, table_id: int, key: str | None, f: DataFile) -> StageResult:
        """Durably commit a batch and give it the table's next sequence number.

        Every append to a table reads and updates that table's row in
        `tables`. This orders writes per table, and it is also the single-table
        bottleneck that the benchmarks measure: all commits to one table
        contend on one row, and so on one Raft range.

        A seq is assigned and its batch inserted in the same transaction, so
        once seq N is committed every seq below N is committed too. The
        compactor relies on this to publish batches strictly in order.
        """
        def tx(cur: psycopg.Cursor) -> StageResult:
            if key:
                cur.execute("SELECT seq FROM staged_batches WHERE table_id = %s AND idempotency_key = %s",
                            (table_id, key))
                row = cur.fetchone()
                if row:
                    return StageResult(row["seq"], duplicate=True)
            cur.execute("UPDATE tables SET last_seq = last_seq + 1 WHERE id = %s RETURNING last_seq",
                        (table_id,))
            seq = cur.fetchone()["last_seq"]
            cur.execute("""INSERT INTO staged_batches
                           (table_id, seq, file_key, row_count, size_bytes, idempotency_key)
                           VALUES (%s, %s, %s, %s, %s, %s)""",
                        (table_id, seq, f.key, f.row_count, f.size_bytes, key))
            return StageResult(seq)

        return self.run_tx(tx)

    def stage_append_many(self, table_id: int, items: list[tuple[str | None, DataFile]]) -> list[StageResult]:
        """Stage several batches for one table in a single transaction.

        This is what group commit uses: N waiting appends cost one round of
        consensus and one update of the table row instead of N. Sequence
        numbers are handed out in list order, so arrival order is kept.
        Idempotency still holds per item: keys already staged (or repeated
        within the list) get their existing seq back and stage nothing.
        """
        keys = [k for k, _ in items if k]

        def tx(cur: psycopg.Cursor) -> list[StageResult]:
            known: dict[str, int] = {}
            if keys:
                cur.execute("SELECT idempotency_key, seq FROM staged_batches "
                            "WHERE table_id = %s AND idempotency_key = ANY(%s)", (table_id, keys))
                known = {r["idempotency_key"]: r["seq"] for r in cur.fetchall()}
            # Decide, item by item, whether it is new or a repeat of a known key.
            fresh: list[tuple[str | None, DataFile]] = []
            slot: list[int | str] = []      # index into fresh, or the repeated key
            seen: set[str] = set()
            for k, f in items:
                if k and k in known:
                    slot.append(k)
                elif k and k in seen:
                    slot.append(k)          # repeated within this group
                else:
                    if k:
                        seen.add(k)
                    slot.append(len(fresh))
                    fresh.append((k, f))
            first = 0
            if fresh:
                cur.execute("UPDATE tables SET last_seq = last_seq + %s WHERE id = %s RETURNING last_seq",
                            (len(fresh), table_id))
                first = cur.fetchone()["last_seq"] - len(fresh) + 1
                cur.execute(
                    """INSERT INTO staged_batches
                       (table_id, seq, file_key, row_count, size_bytes, idempotency_key)
                       SELECT %s, * FROM unnest(%s::INT8[], %s::STRING[], %s::INT8[], %s::INT8[], %s::STRING[])""",
                    (table_id, list(range(first, first + len(fresh))), [f.key for _, f in fresh],
                     [f.row_count for _, f in fresh], [f.size_bytes for _, f in fresh], [k for k, _ in fresh]))
            for i, (k, _) in enumerate(fresh):
                if k:
                    known.setdefault(k, first + i)
            out = []
            for sl in slot:
                if isinstance(sl, int):
                    out.append(StageResult(first + sl))
                else:
                    out.append(StageResult(known[sl], duplicate=True))
            return out

        return self.run_tx(tx)

    # ---- compactor --------------------------------------------------------

    def tables_with_pending(self) -> list[int]:
        rows = self._read("SELECT id FROM tables WHERE last_seq > visible_seq ORDER BY id")
        return [r["id"] for r in rows]

    def pending_batches(self, table_id: int, limit: int) -> list[StagedBatch]:
        rows = self._read("""SELECT seq, file_key, row_count, size_bytes FROM staged_batches
                             WHERE table_id = %s AND compacted_in IS NULL
                             ORDER BY seq LIMIT %s""", (table_id, limit))
        return [StagedBatch(r["seq"], r["file_key"], r["row_count"], r["size_bytes"]) for r in rows]

    def live_files(self, table_id: int) -> list[DataFile]:
        rows = self._read("""SELECT file_key, row_count, size_bytes FROM data_files
                             WHERE table_id = %s AND removed_version IS NULL
                             ORDER BY added_version, file_key""", (table_id,))
        return [DataFile(r["file_key"], r["row_count"], r["size_bytes"]) for r in rows]

    def publish(self, table_id: int, new_file: DataFile, *, batches: list[StagedBatch] = (),
                replaces: list[DataFile] = ()) -> int:
        """Atomically publish a new table version.

        - batches: staged batches whose rows are in new_file; they become
          visible and visible_seq moves to the last of them.
        - replaces: live data files whose rows are in new_file (small-file
          merging); they leave the snapshot in this version.

        Raises PublishConflict if any batch was already compacted or any file
        already replaced, which is how two compactors racing on one table are
        kept from publishing the same rows twice. The loser's file is an
        orphan for garbage collection.
        """
        seqs = [b.seq for b in batches]
        keys = [f.key for f in replaces]

        def tx(cur: psycopg.Cursor) -> int:
            cur.execute("SELECT current_version, visible_seq FROM tables WHERE id = %s FOR UPDATE",
                        (table_id,))
            t = cur.fetchone()
            if seqs:
                if seqs[0] != t["visible_seq"] + 1 or seqs != list(range(seqs[0], seqs[0] + len(seqs))):
                    raise PublishConflict(f"batches {seqs[0]}..{seqs[-1]} do not follow visible_seq {t['visible_seq']}")
                cur.execute("""SELECT count(*) AS n FROM staged_batches
                               WHERE table_id = %s AND seq = ANY(%s) AND compacted_in IS NULL""",
                            (table_id, seqs))
                if cur.fetchone()["n"] != len(seqs):
                    raise PublishConflict("some batches were already compacted")
            if keys:
                cur.execute("""SELECT count(*) AS n FROM data_files
                               WHERE table_id = %s AND file_key = ANY(%s) AND removed_version IS NULL""",
                            (table_id, keys))
                if cur.fetchone()["n"] != len(keys):
                    raise PublishConflict("some files were already replaced")

            version = t["current_version"] + 1
            kind = "compact" if seqs else "merge"
            added_rows = sum(b.row_count for b in batches)
            cur.execute("INSERT INTO table_versions (table_id, version, kind, row_count) VALUES (%s, %s, %s, %s)",
                        (table_id, version, kind, added_rows))
            cur.execute("""INSERT INTO data_files (table_id, file_key, added_version, row_count, size_bytes)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (table_id, new_file.key, version, new_file.row_count, new_file.size_bytes))
            if keys:
                cur.execute("""UPDATE data_files SET removed_version = %s
                               WHERE table_id = %s AND file_key = ANY(%s)""", (version, table_id, keys))
            if seqs:
                cur.execute("""UPDATE staged_batches SET compacted_in = %s
                               WHERE table_id = %s AND seq = ANY(%s)""", (version, table_id, seqs))
                cur.execute("UPDATE tables SET current_version = %s, visible_seq = %s WHERE id = %s",
                            (version, seqs[-1], table_id))
            else:
                cur.execute("UPDATE tables SET current_version = %s WHERE id = %s", (version, table_id))
            return version

        return self.run_tx(tx)

    # ---- read path --------------------------------------------------------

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
        rows = self._read("""SELECT version, kind, row_count, committed_at FROM table_versions
                             WHERE table_id = %s ORDER BY version DESC LIMIT %s""", (table_id, limit))
        for r in rows:
            r["committed_at"] = r["committed_at"].isoformat()
        return rows
