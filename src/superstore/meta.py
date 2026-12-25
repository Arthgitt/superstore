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
import secrets
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Callable, TypeVar

import psycopg
from psycopg import errors as pgerr
from psycopg.rows import dict_row

from .db import Database
from .schema import Column, Schema

T = TypeVar("T")


class NotFound(LookupError):
    pass


class AlreadyExists(Exception):
    pass


class Retired(NotFound):
    """The table was deleted, but can still be restored."""


class Conflict(Exception):
    """Someone else changed the table in the meantime."""


class NoSuchVersion(LookupError):
    pass


class VersionExpired(NoSuchVersion):
    """The version needs a data file that garbage collection already deleted."""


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
    kind         STRING      NOT NULL,   -- create | compact | merge | columns | replace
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
-- Set once garbage collection has deleted the object of a replaced file.
ALTER TABLE data_files ADD COLUMN IF NOT EXISTS purged_at TIMESTAMPTZ NULL;
CREATE INDEX IF NOT EXISTS data_files_gc ON data_files (table_id, removed_version)
    WHERE removed_version IS NOT NULL AND purged_at IS NULL;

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
    UNIQUE INDEX staged_idem (table_id, idempotency_key)
);
-- Pending batches are the ones with seq > tables.visible_seq, which the
-- primary key already finds. An index over them only cost appends a write.
DROP INDEX IF EXISTS staged_batches@staged_pending;
-- Set once garbage collection has deleted the staging object of a batch that
-- was compacted. The row itself stays: it holds the idempotency key.
ALTER TABLE staged_batches ADD COLUMN IF NOT EXISTS staging_purged_at TIMESTAMPTZ NULL;
CREATE INDEX IF NOT EXISTS staged_gc ON staged_batches (table_id, compacted_in)
    WHERE compacted_in IS NOT NULL AND staging_purged_at IS NULL;

-- Who wrote a batch. Together with table_events this is the write log, and it
-- costs appends nothing extra.
ALTER TABLE staged_batches ADD COLUMN IF NOT EXISTS principal STRING NULL;
-- The Parquet bytes of a small batch, kept here instead of in an object of
-- its own until the compactor has published it.
ALTER TABLE staged_batches ADD COLUMN IF NOT EXISTS inline_data BYTES NULL CREATE IF NOT EXISTS FAMILY inline_data;

-- The last batch that a version includes.
ALTER TABLE table_versions ADD COLUMN IF NOT EXISTS seq INT8 NULL;

-- A retired table is hidden but complete. purging means that it is being
-- deleted for good, and its name is free again.
ALTER TABLE tables ADD COLUMN IF NOT EXISTS retired_at TIMESTAMPTZ NULL;
ALTER TABLE tables ADD COLUMN IF NOT EXISTS retired_by STRING NULL;
ALTER TABLE tables ADD COLUMN IF NOT EXISTS purging BOOL NOT NULL DEFAULT false;

-- Everything that changed a table other than appends. No foreign key: the
-- log outlives the table.
CREATE TABLE IF NOT EXISTS table_events (
    table_id   INT8        NOT NULL,
    at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    id         UUID        NOT NULL DEFAULT gen_random_uuid(),
    table_name STRING      NOT NULL,
    principal  STRING      NULL,
    action     STRING      NOT NULL,   -- create | add_columns | replace | grant | revoke | retire | restore | purge
    detail     JSONB       NOT NULL DEFAULT '{}',
    PRIMARY KEY (table_id, at, id)
);

-- A replacement of a whole table, uploaded in parts and then committed at once.
CREATE TABLE IF NOT EXISTS uploads (
    id         UUID        PRIMARY KEY,
    table_id   INT8        NOT NULL REFERENCES tables (id),
    base_seq   INT8        NOT NULL,   -- the table must not have changed since
    version    INT8        NULL,       -- set by the commit
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    INDEX uploads_by_table (table_id)
);
CREATE TABLE IF NOT EXISTS upload_parts (
    upload_id  UUID   NOT NULL REFERENCES uploads (id),
    part       INT8   NOT NULL,
    file_key   STRING NOT NULL,
    row_count  INT8   NOT NULL,
    size_bytes INT8   NOT NULL,
    PRIMARY KEY (upload_id, part)
);

-- At most one row: when this warehouse was last restored from a backup.
CREATE TABLE IF NOT EXISTS last_restore (
    id INT8        PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    at TIMESTAMPTZ NOT NULL
);
"""

INLINE = "inline/"  # file keys of batches whose bytes are in inline_data
UPLOAD_HOURS = 24   # an unfinished replacement is dropped after this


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
    retired_at: datetime | None = None
    retired_by: str | None = None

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
        } | ({"retired_at": self.retired_at.isoformat(), "retired_by": self.retired_by} if self.retired_at else {})


@dataclass
class DataFile:
    key: str
    row_count: int
    size_bytes: int
    writer: str | None = None     # the principal, for the write log
    inline: bytes | None = None   # the content, if it is not an object in the store


def inline_file(data: bytes, rows: int, writer: str | None = None) -> DataFile:
    return DataFile(INLINE + secrets.token_hex(16), rows, len(data), writer, data)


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
    inline: bytes | None = None


_TABLE_COLS = "id, name, schema, current_version, created_at, last_seq, visible_seq, owner, retired_at, retired_by"


def log_event(cur: psycopg.Cursor, table_id: int, name: str, by: str | None, action: str, **detail: Any) -> None:
    cur.execute("INSERT INTO table_events (table_id, table_name, principal, action, detail) VALUES (%s, %s, %s, %s, %s)",
                (table_id, name, by, action, json.dumps(detail)))


class MetaStore:
    def __init__(self, dsn: str, min_size: int = 2, max_size: int = 32):
        self.db = Database(dsn, min_size, max_size)

    @property
    def pool(self):
        return self.db.pool

    def close(self) -> None:
        self.db.close()

    def run_tx(self, fn: Callable[[psycopg.Cursor], T], op_timeout: float | None = None) -> T:
        """Run fn in a transaction, and again if CockroachDB aborts it
        (SQLSTATE 40001, expected when transactions conflict) or the
        connection is lost. After a lost connection the first try may have
        committed, so fn must notice work that is already done."""
        def once(conn: psycopg.Connection) -> T:
            with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
                return fn(cur)

        return self.db.call(once, op_timeout=op_timeout)

    def _read(self, sql: str, params: tuple | dict = (), one: bool = False, op_timeout: float | None = None) -> Any:
        def tx(cur: psycopg.Cursor) -> Any:
            cur.execute(sql, params)
            return cur.fetchone() if one else cur.fetchall()

        return self.run_tx(tx, op_timeout=op_timeout)

    def migrate(self) -> None:
        from .acl import ACL_DDL
        from .backup import BACKUP_DDL
        from .usage import USAGE_DDL

        with self.pool.connection() as conn:
            for stmt in (DDL + ACL_DDL + USAGE_DDL + BACKUP_DDL).split(";"):
                if stmt.strip():
                    conn.execute(stmt)
            conn.commit()

    # ---- tables -----------------------------------------------------------

    def create_table(self, name: str, schema: Schema, owner: str | None = None) -> Table:
        """Create a table. The owner gets read and write grants in the same
        transaction, so a new table is never left without anyone who can use it."""
        # The id is fixed up front, so a try that runs into the name can tell
        # whether an earlier try, whose answer got lost, created the table.
        table_id = self._read("SELECT unique_rowid() AS id", one=True)["id"]

        def tx(cur: psycopg.Cursor) -> dict:
            cur.execute("INSERT INTO tables (id, name, schema, owner) VALUES (%s, %s, %s, %s) RETURNING id, created_at",
                        (table_id, name, json.dumps(schema.to_storage()), owner))
            row = cur.fetchone()
            cur.execute("INSERT INTO table_versions (table_id, version, kind) VALUES (%s, 0, 'create')",
                        (row["id"],))
            if owner:
                for priv in ("read", "write"):
                    cur.execute("INSERT INTO grants (table_id, principal, privilege, granted_by) "
                                "VALUES (%s, %s, %s, %s)", (row["id"], owner, priv, owner))
            log_event(cur, table_id, name, owner, "create", columns=schema.to_dict()["columns"])
            return row

        try:
            row = self.run_tx(tx)
        except pgerr.UniqueViolation:
            t = self.get_table(name, retired=True)
            if t.id == table_id:
                return t
            if t.retired_at:
                raise AlreadyExists(f"a retired table still has the name {name!r}; restore or purge it") from None
            raise AlreadyExists(f"table {name!r} already exists") from None
        return Table(row["id"], name, schema, 0, row["created_at"], owner=owner)

    @staticmethod
    def _table(row: dict) -> Table:
        sc = row["schema"]
        if isinstance(sc, str):
            sc = json.loads(sc)
        return Table(row["id"], row["name"], Schema.from_dict(sc), row["current_version"],
                     row["created_at"], row["last_seq"], row["visible_seq"], row["owner"],
                     row["retired_at"], row["retired_by"])

    def get_table(self, name: str, retired: bool = False) -> Table:
        """A table by name. Retired ones raise Retired unless asked for."""
        row = self._read(f"SELECT {_TABLE_COLS} FROM tables WHERE name = %s", (name,), one=True)
        if row is None:
            raise NotFound(f"table {name!r} not found")
        if row["retired_at"] and not retired:
            raise Retired(f"table {name!r} was retired by {row['retired_by']} on {row['retired_at']:%Y-%m-%d}; "
                          "its owner can restore it")
        return self._table(row)

    def get_table_by_id(self, table_id: int) -> Table:
        row = self._read(f"SELECT {_TABLE_COLS} FROM tables WHERE id = %s", (table_id,), one=True)
        if row is None:
            raise NotFound(f"table id {table_id} not found")
        return self._table(row)

    def list_tables(self, retired: bool = False) -> list[Table]:
        """All tables in use, or all retired ones."""
        return [self._table(r) for r in self._read(
            f"SELECT {_TABLE_COLS} FROM tables WHERE NOT purging AND (retired_at IS NOT NULL) = %s ORDER BY name",
            (retired,))]

    def add_columns(self, table: Table, columns: list[Column], by: str | None = None,
                    if_not_exists: bool = False) -> Table:
        """Add columns. Existing files stay as they are: rows from before read
        as NULL. This makes a new version, and older versions keep their
        columns, so a pinned query never changes its result."""
        tries = 0

        def tx(cur: psycopg.Cursor) -> None:
            nonlocal tries
            tries += 1
            cur.execute("SELECT schema, current_version, visible_seq, retired_at FROM tables WHERE id = %s FOR UPDATE",
                        (table.id,))
            t = cur.fetchone()
            if t is None or t["retired_at"]:
                raise NotFound(f"table {table.name!r} not found")
            schema = Schema.from_dict(t["schema"])
            have = {c.name: c.type for c in schema.columns}
            new = [c for c in columns if c.name not in have]
            same = all(have[c.name] == c.type for c in columns if c.name in have)
            if len(new) < len(columns) and not (same and (if_not_exists or (tries > 1 and not new))):
                taken = [c.name for c in columns if c.name in have]
                raise AlreadyExists(f"table {table.name!r} already has a column {taken[0]!r}")
            if not new:
                return
            version = t["current_version"] + 1
            schema = Schema(schema.columns + tuple(Column(c.name, c.type, version) for c in new))
            schema.validate()
            cur.execute("INSERT INTO table_versions (table_id, version, kind, seq) VALUES (%s, %s, 'columns', %s)",
                        (table.id, version, t["visible_seq"]))
            cur.execute("UPDATE tables SET schema = %s, current_version = %s WHERE id = %s",
                        (json.dumps(schema.to_storage()), version, table.id))
            log_event(cur, table.id, table.name, by, "add_columns", columns=[c.to_dict() for c in new], version=version)

        self.run_tx(tx)
        return self.get_table_by_id(table.id)

    # ---- write path -------------------------------------------------------

    def lookup_stage(self, table_id: int, key: str) -> int | None:
        """The seq an idempotency key was staged as, if any."""
        row = self._read("SELECT seq FROM staged_batches WHERE table_id = %s AND idempotency_key = %s",
                         (table_id, key), one=True)
        return row["seq"] if row else None

    def _statement(self, sql: str, params: dict) -> list[tuple]:
        """Run one statement as its own (implicit) transaction.

        A single statement is one round trip, where BEGIN, statements and
        COMMIT are one each, and CockroachDB can retry it on the server when
        it hits a conflict before any result has been sent. Conflicts it
        cannot retry, and lost connections, are retried here."""
        def once(conn: psycopg.Connection) -> list[tuple]:
            conn.autocommit = True
            try:
                return conn.execute(sql, params).fetchall()
            finally:
                if not conn.closed:
                    conn.autocommit = False

        return self.db.call(once)

    # A commit whose answer got lost is repeated, and the idempotency key is
    # what keeps the repeat from staging the batch again. So every batch gets
    # one, also when the client sent none.
    @staticmethod
    def _own_key(key: str | None) -> str:
        return key if key is not None else "auto-" + secrets.token_hex(16)

    # The whole append is one statement: look up the idempotency key, bump the
    # table's last_seq unless the key was seen, and insert the batch with the
    # new seq. Every append to a table still updates that table's row in
    # `tables`, which orders writes per table, and it is also the single-table
    # bottleneck that the benchmarks measure: all commits to one table contend
    # on one row. A seq is assigned and its batch inserted atomically, so once
    # seq N is committed every seq below N is committed too. The compactor
    # relies on this to publish batches strictly in order.
    _STAGE_ONE = """
        WITH dup AS (SELECT seq, file_key FROM staged_batches
                     WHERE table_id = %(t)s AND idempotency_key = %(k)s),
             bump AS (UPDATE tables SET last_seq = last_seq + 1
                      WHERE id = %(t)s AND retired_at IS NULL AND NOT EXISTS (SELECT 1 FROM dup)
                      RETURNING last_seq),
             ins AS (INSERT INTO staged_batches
                         (table_id, seq, file_key, row_count, size_bytes, idempotency_key, principal, inline_data)
                     SELECT %(t)s, last_seq, %(f)s, %(r)s, %(b)s, %(k)s, %(p)s::STRING, %(d)s::BYTES FROM bump
                     RETURNING seq)
        SELECT seq, false FROM ins UNION ALL SELECT seq, file_key != %(f)s FROM dup"""

    def stage_append(self, table_id: int, key: str | None, f: DataFile) -> StageResult:
        """Durably commit a batch and give it the table's next sequence number.

        A key found with this very file is not a duplicate from a client but
        this call's own first try, whose answer got lost."""
        params = {"t": table_id, "k": self._own_key(key), "f": f.key, "r": f.row_count, "b": f.size_bytes,
                  "p": f.writer, "d": f.inline}
        for _ in range(3):
            try:
                rows = self._statement(self._STAGE_ONE, params)
            except pgerr.UniqueViolation:
                continue  # the same key was staged concurrently; the next try finds it
            if not rows:
                raise NotFound(f"table id {table_id} not found")
            return StageResult(rows[0][0], duplicate=rows[0][1])
        raise RuntimeError(f"idempotency key {key!r} kept conflicting")

    # Group commit: the same as _STAGE_ONE for a list of batches, in one
    # statement. Keys already staged are left out; the rest get consecutive
    # seqs in list order (ord).
    _STAGE_MANY = """
        WITH items AS (SELECT * FROM unnest(%(ord)s::INT8[], %(k)s::STRING[], %(f)s::STRING[],
                                            %(r)s::INT8[], %(b)s::INT8[], %(p)s::STRING[], %(d)s::BYTES[])
                                       AS u (ord, k, f, r, b, p, d)),
             dup AS (SELECT idempotency_key AS k, seq, file_key AS f FROM staged_batches
                     WHERE table_id = %(t)s AND idempotency_key = ANY(%(k)s::STRING[])),
             fresh AS (SELECT * FROM items WHERE k NOT IN (SELECT k FROM dup)),
             n AS (SELECT count(*) AS c FROM fresh),
             bump AS (UPDATE tables SET last_seq = last_seq + (SELECT c FROM n)
                      WHERE id = %(t)s AND retired_at IS NULL AND (SELECT c FROM n) > 0
                      RETURNING last_seq),
             ins AS (INSERT INTO staged_batches
                         (table_id, seq, file_key, row_count, size_bytes, idempotency_key, principal, inline_data)
                     SELECT %(t)s, bump.last_seq - n.c + row_number() OVER (ORDER BY fresh.ord),
                            fresh.f, fresh.r, fresh.b, fresh.k, fresh.p, fresh.d
                     FROM fresh, bump, n
                     RETURNING idempotency_key, seq, file_key)
        SELECT * FROM ins UNION ALL SELECT k, seq, f FROM dup"""

    def stage_append_many(self, table_id: int, items: list[tuple[str | None, DataFile]]) -> list[StageResult]:
        """Stage several batches for one table in a single transaction.

        This is what group commit uses: N waiting appends cost one round of
        consensus and one update of the table row instead of N. Sequence
        numbers are handed out in list order, so arrival order is kept.
        Idempotency still holds per item: keys already staged (or repeated
        within the list) get their existing seq back and stage nothing.
        """
        items = [(self._own_key(k), f) for k, f in items]
        # A key repeated within the list is staged once, at its first position.
        unique = list({k: (k, f) for k, f in reversed(items)}.values())[::-1]
        params = {"t": table_id, "ord": list(range(len(unique))), "k": [k for k, _ in unique],
                  "f": [f.key for _, f in unique], "r": [f.row_count for _, f in unique],
                  "b": [f.size_bytes for _, f in unique], "p": [f.writer for _, f in unique],
                  "d": [f.inline for _, f in unique]}
        for _ in range(3):
            try:
                rows = self._statement(self._STAGE_MANY, params)
                break
            except pgerr.UniqueViolation:
                continue  # some key was staged concurrently; the next try finds it
        else:
            raise RuntimeError("idempotency keys kept conflicting")

        if not rows:
            raise NotFound(f"table id {table_id} not found")
        # As in stage_append, a key is a duplicate unless it is stored with
        # the file this call brought.
        stored = {k: (seq, file_key) for k, seq, file_key in rows}
        if any(k not in stored for k, _ in items):  # retired; only keys from before are still known
            raise NotFound(f"table id {table_id} not found")
        return [StageResult(stored[k][0], duplicate=stored[k][1] != f.key) for k, f in items]

    # ---- compactor --------------------------------------------------------

    def tables_with_pending(self) -> list[int]:
        rows = self._read("SELECT id FROM tables WHERE last_seq > visible_seq AND NOT purging ORDER BY id")
        return [r["id"] for r in rows]

    def pending_batches(self, table_id: int, limit: int) -> list[StagedBatch]:
        rows = self._read("""SELECT seq, file_key, row_count, size_bytes, inline_data FROM staged_batches
                             WHERE table_id = %s AND seq > (SELECT visible_seq FROM tables WHERE id = %s)
                             ORDER BY seq LIMIT %s""", (table_id, table_id, limit))
        return [StagedBatch(r["seq"], r["file_key"], r["row_count"], r["size_bytes"], r["inline_data"]) for r in rows]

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

        tries = 0

        def tx(cur: psycopg.Cursor) -> int:
            nonlocal tries
            tries += 1
            cur.execute("SELECT current_version, visible_seq, purging FROM tables WHERE id = %s FOR UPDATE",
                        (table_id,))
            t = cur.fetchone()
            if t is None or t["purging"]:
                raise PublishConflict("the table was deleted")
            if tries > 1:  # an earlier try may have committed before its connection broke
                cur.execute("SELECT added_version FROM data_files WHERE table_id = %s AND file_key = %s",
                            (table_id, new_file.key))
                done = cur.fetchone()
                if done:
                    return done["added_version"]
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
            cur.execute("INSERT INTO table_versions (table_id, version, kind, row_count, seq) VALUES (%s, %s, %s, %s, %s)",
                        (table_id, version, kind, added_rows, seqs[-1] if seqs else t["visible_seq"]))
            cur.execute("""INSERT INTO data_files (table_id, file_key, added_version, row_count, size_bytes)
                           VALUES (%s, %s, %s, %s, %s)""",
                        (table_id, new_file.key, version, new_file.row_count, new_file.size_bytes))
            if keys:
                cur.execute("""UPDATE data_files SET removed_version = %s
                               WHERE table_id = %s AND file_key = ANY(%s)""", (version, table_id, keys))
            if seqs:
                self._mark_compacted(cur, table_id, version, "seq = ANY(%s)", seqs)
                cur.execute("UPDATE tables SET current_version = %s, visible_seq = %s WHERE id = %s",
                            (version, seqs[-1], table_id))
            else:
                cur.execute("UPDATE tables SET current_version = %s WHERE id = %s", (version, table_id))
            return version

        return self.run_tx(tx, op_timeout=15)

    @staticmethod
    def _mark_compacted(cur: psycopg.Cursor, table_id: int, version: int, which: str, arg: Any) -> None:
        """Bytes kept inline are dropped here; objects are left to garbage collection."""
        cur.execute(f"""UPDATE staged_batches SET compacted_in = %s, inline_data = NULL,
                            staging_purged_at = CASE WHEN file_key LIKE '{INLINE}%%' THEN now() END
                        WHERE table_id = %s AND {which}""", (version, table_id, arg))

    # ---- replacing a whole table ------------------------------------------

    def begin_replace(self, table: Table, version: int | None = None) -> str:
        """Start replacing all rows of a table. The commit fails if anything
        was appended after `version`, or after now if it is not given."""
        upload_id = str(uuid.uuid4())

        def tx(cur: psycopg.Cursor) -> None:
            if version is None:
                cur.execute("SELECT last_seq AS seq FROM tables WHERE id = %s", (table.id,))
            else:  # versions from before seq was recorded: the last batch they include
                cur.execute("""SELECT coalesce(v.seq, (SELECT max(s.seq) FROM staged_batches AS s
                                                       WHERE s.table_id = v.table_id AND s.compacted_in > 0
                                                         AND s.compacted_in <= v.version), 0) AS seq
                               FROM table_versions AS v WHERE v.table_id = %s AND v.version = %s""",
                            (table.id, version))
            row = cur.fetchone()
            if row is None:
                raise NoSuchVersion(version)
            cur.execute("INSERT INTO uploads (id, table_id, base_seq) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING",
                        (upload_id, table.id, row["seq"]))

        self.run_tx(tx)
        return upload_id

    def _upload(self, cur: psycopg.Cursor, table_id: int, upload_id: str) -> dict:
        cur.execute("SELECT base_seq, version FROM uploads WHERE id = %s AND table_id = %s FOR UPDATE",
                    (upload_id, table_id))
        u = cur.fetchone()
        if u is None:
            raise NotFound(f"no such replacement; one that is not finished within {UPLOAD_HOURS} hours is dropped")
        return u

    def add_part(self, table_id: int, upload_id: str, part: int, f: DataFile) -> bool:
        """Record an uploaded part. A part sent twice counts once; returns
        False for the second."""
        def tx(cur: psycopg.Cursor) -> bool:
            if self._upload(cur, table_id, upload_id)["version"] is not None:
                raise Conflict("this replacement is already committed")
            cur.execute("""INSERT INTO upload_parts (upload_id, part, file_key, row_count, size_bytes)
                           VALUES (%s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                        (upload_id, part, f.key, f.row_count, f.size_bytes))
            cur.execute("SELECT file_key FROM upload_parts WHERE upload_id = %s AND part = %s", (upload_id, part))
            return cur.fetchone()["file_key"] == f.key

        return self.run_tx(tx)

    def commit_replace(self, table: Table, upload_id: str, parts: int, by: str | None = None,
                       force: bool = False) -> int:
        """Make the uploaded parts the whole content of the table, in one new
        version. Until this commits, readers see the old rows, and afterwards
        the old version stays readable for the time garbage collection grants
        it. Committing again returns the same version.

        The replacement takes the next sequence number, like a batch. So
        appends are either before it, and replaced, or after it, and kept."""
        def tx(cur: psycopg.Cursor) -> int:
            cur.execute("SELECT current_version, last_seq, visible_seq, retired_at FROM tables WHERE id = %s FOR UPDATE",
                        (table.id,))
            t = cur.fetchone()
            u = self._upload(cur, table.id, upload_id)
            if u["version"] is not None:
                return u["version"]
            if t["retired_at"]:
                raise NotFound(f"table {table.name!r} not found")
            cur.execute("SELECT count(*) AS n, coalesce(max(part), -1) AS last, coalesce(sum(row_count), 0)::INT8 AS rows "
                        "FROM upload_parts WHERE upload_id = %s", (upload_id,))
            p = cur.fetchone()
            if p["n"] != parts or p["last"] != parts - 1:
                raise Conflict(f"expected parts 0 to {parts - 1}, but {p['n']} arrived; send the missing ones first")
            if t["last_seq"] != u["base_seq"] and not force:
                raise Conflict(f"table {table.name!r} got new rows since this replacement started; "
                               "start again from the new data, or use force to discard them")
            version, seq = t["current_version"] + 1, t["last_seq"] + 1
            cur.execute("INSERT INTO table_versions (table_id, version, kind, row_count, seq) "
                        "VALUES (%s, %s, 'replace', %s, %s)", (table.id, version, p["rows"], seq))
            cur.execute("UPDATE data_files SET removed_version = %s WHERE table_id = %s AND removed_version IS NULL",
                        (version, table.id))
            self._mark_compacted(cur, table.id, version, "seq > %s", t["visible_seq"])
            cur.execute("""INSERT INTO data_files (table_id, file_key, added_version, row_count, size_bytes)
                           SELECT %s, file_key, %s, row_count, size_bytes FROM upload_parts WHERE upload_id = %s""",
                        (table.id, version, upload_id))
            cur.execute("UPDATE tables SET current_version = %s, last_seq = %s, visible_seq = %s WHERE id = %s",
                        (version, seq, seq, table.id))
            cur.execute("UPDATE uploads SET version = %s WHERE id = %s", (version, upload_id))
            log_event(cur, table.id, table.name, by, "replace", rows=p["rows"], version=version, forced=force)
            return version

        return self.run_tx(tx, op_timeout=15)

    def drop_old_uploads(self) -> int:
        """Forget replacements nobody finished, and old finished ones. Their
        files are then left over, or belong to the table."""
        def tx(cur: psycopg.Cursor) -> int:
            cur.execute("SELECT id FROM uploads WHERE created_at < now() - %s * INTERVAL '1 hour' LIMIT 100",
                        (UPLOAD_HOURS,))
            ids = [r["id"] for r in cur.fetchall()]
            if ids:
                cur.execute("DELETE FROM upload_parts WHERE upload_id = ANY(%s)", (ids,))
                cur.execute("DELETE FROM uploads WHERE id = ANY(%s)", (ids,))
            return len(ids)

        return self.run_tx(tx, op_timeout=30)

    # ---- retiring and deleting --------------------------------------------

    def retire(self, table: Table, by: str | None = None) -> None:
        """Hide a table. Nothing is deleted yet."""
        def tx(cur: psycopg.Cursor) -> None:
            cur.execute("UPDATE tables SET retired_at = now(), retired_by = %s WHERE id = %s AND retired_at IS NULL",
                        (by, table.id))
            if cur.rowcount:
                log_event(cur, table.id, table.name, by, "retire")

        self.run_tx(tx)

    def restore_table(self, table: Table, by: str | None = None) -> None:
        def tx(cur: psycopg.Cursor) -> None:
            cur.execute("SELECT retired_at, purging FROM tables WHERE id = %s FOR UPDATE", (table.id,))
            t = cur.fetchone()
            if t is None or t["purging"]:
                raise NotFound(f"table {table.name!r} is already deleted")
            if t["retired_at"]:
                cur.execute("UPDATE tables SET retired_at = NULL, retired_by = NULL WHERE id = %s", (table.id,))
                log_event(cur, table.id, table.name, by, "restore")

        self.run_tx(tx)

    def start_purge(self, table_id: int, by: str | None = None) -> None:
        """The point of no return for a retired table. Frees its name; the
        compactor then deletes the rest."""
        def tx(cur: psycopg.Cursor) -> None:
            cur.execute("SELECT name, retired_at, purging FROM tables WHERE id = %s FOR UPDATE", (table_id,))
            t = cur.fetchone()
            if t is None or t["purging"]:
                return
            if not t["retired_at"]:
                raise Conflict(f"table {t['name']!r} is in use; retire it first")
            cur.execute("UPDATE tables SET purging = true, name = %s WHERE id = %s", (f"!purged-{table_id}", table_id))
            log_event(cur, table_id, t["name"], by, "purge")

        self.run_tx(tx)

    def purge_retired(self, keep_seconds: float) -> int:
        """Purge tables that were retired long enough ago, and carry on with
        purges that have started. The metadata goes in small steps, the row in
        `tables` last, so this can stop anywhere. The files are then no longer
        referenced, and the sweep for leftovers deletes them. Returns the
        number of tables that are gone."""
        if self.backup_running():
            return 0
        # A restore can bring back tables that were retired long ago. They get
        # their time again, so that there is a chance to look at them.
        for r in self._read("""SELECT id FROM tables WHERE retired_at IS NOT NULL AND NOT purging AND greatest(retired_at,
                                   (SELECT at FROM last_restore)) < now() - %s * INTERVAL '1 second'""",
                            (keep_seconds,)):
            self.start_purge(r["id"])
        done = 0
        for r in self._read("SELECT id FROM tables WHERE purging"):
            table_id = r["id"]
            self.run_tx(lambda cur: cur.execute(
                "DELETE FROM upload_parts WHERE upload_id IN (SELECT id FROM uploads WHERE table_id = %s)", (table_id,)))
            for child in ("uploads", "staged_batches", "data_files", "table_versions", "grants"):
                while self.run_tx(lambda cur: cur.execute(
                        f"DELETE FROM {child} WHERE table_id = %s LIMIT 2000", (table_id,)).rowcount, op_timeout=30):
                    pass
            self.run_tx(lambda cur: cur.execute("DELETE FROM tables WHERE id = %s", (table_id,)))
            done += 1
        return done

    # ---- the write log ----------------------------------------------------

    def writers(self, table_id: int, days: int = 30) -> list[dict[str, Any]]:
        """Who appended to a table, how much, and when last."""
        rows = self._read("""SELECT principal, count(*) AS batches, sum(row_count)::INT8 AS rows,
                                    max(committed_at) AS last_write
                             FROM staged_batches
                             WHERE table_id = %s AND committed_at > now() - %s * INTERVAL '1 day'
                             GROUP BY principal ORDER BY last_write DESC""", (table_id, days), op_timeout=30)
        return [r | {"last_write": r["last_write"].isoformat()} for r in rows]

    def events(self, table_id: int, limit: int = 50) -> list[dict[str, Any]]:
        rows = self._read("""SELECT at, principal, action, detail FROM table_events
                             WHERE table_id = %s ORDER BY at DESC LIMIT %s""", (table_id, limit))
        return [r | {"at": r["at"].isoformat()} for r in rows]

    def used_by_others(self, table_id: int, me: str, days: int = 30) -> list[str]:
        """Who else read or wrote a table lately."""
        rows = self._read("""SELECT DISTINCT principal FROM read_log
                             WHERE table_id = %(t)s AND allowed AND at > now() - %(d)s * INTERVAL '1 day'
                             UNION SELECT DISTINCT principal FROM staged_batches
                             WHERE table_id = %(t)s AND committed_at > now() - %(d)s * INTERVAL '1 day'""",
                          {"t": table_id, "d": days}, op_timeout=30)
        return sorted(r["principal"] for r in rows if r["principal"] not in (None, me))

    # ---- read path --------------------------------------------------------

    def snapshot(self, table_id: int, version: int) -> list[DataFile]:
        """The files that make up a table at a version. Files are immutable and
        versions append-only, so a committed snapshot never changes: readers
        that pin a version get repeatable reads."""
        def tx(cur: psycopg.Cursor) -> list[dict]:
            cur.execute("SELECT 1 FROM table_versions WHERE table_id = %s AND version = %s", (table_id, version))
            if not cur.fetchone():
                raise NoSuchVersion(version)
            cur.execute("""SELECT file_key, row_count, size_bytes, purged_at IS NOT NULL AS purged FROM data_files
                           WHERE table_id = %s AND added_version <= %s
                             AND (removed_version IS NULL OR removed_version > %s)
                           ORDER BY added_version, file_key""", (table_id, version, version))
            return cur.fetchall()

        rows = self.run_tx(tx)
        if any(r["purged"] for r in rows):
            raise VersionExpired(version)
        return [DataFile(r["file_key"], r["row_count"], r["size_bytes"]) for r in rows]

    def health(self) -> dict[str, Any]:
        """What monitoring wants to know, in one query."""
        return self._read("""
            SELECT (SELECT count(*) FROM tables WHERE NOT purging) AS tables, count(s.seq) AS pending,
                   coalesce(extract(epoch FROM now() - min(s.committed_at)), 0)::FLOAT8 AS oldest_seconds,
                   coalesce((SELECT extract(epoch FROM finished_at) FROM last_backup), 0)::FLOAT8 AS last_backup
            FROM tables AS t JOIN staged_batches AS s ON s.table_id = t.id AND s.seq > t.visible_seq
            WHERE t.last_seq > t.visible_seq""", one=True)

    # ---- garbage collection -----------------------------------------------

    def backup_running(self) -> bool:
        return self._read("SELECT 1 FROM backup_lease WHERE expires_at > now()", one=True) is not None

    def gc_candidates(self, grace_seconds: float, replaced_seconds: float | None = None, limit: int = 1000,
                      ) -> tuple[list[tuple[int, str]], list[tuple[int, int, str]]]:
        """Objects that no new query can need, and no running query should.

        - data files replaced by a merge: only versions before the merge read
          them;
        - staging files of compacted batches: their rows are in a data file.

        Both only once the version that made them unneeded committed more than
        grace_seconds ago, so a query that resolved its snapshot before that
        version still has grace_seconds to fetch its files. Older versions
        that need a deleted file stop being readable (VersionExpired), so the
        grace period is also how far back time travel reaches after a merge.

        Files that a replacement of the whole table took out are kept for
        replaced_seconds instead, since that is how a mistake is noticed.

        While a backup runs there are no candidates: it may still have to
        copy files that were replaced after it started.
        """
        if self.backup_running():
            return [], []
        data = self._read("""SELECT d.table_id, d.file_key FROM data_files AS d
                             JOIN table_versions AS v ON v.table_id = d.table_id AND v.version = d.removed_version
                             WHERE d.removed_version IS NOT NULL AND d.purged_at IS NULL
                               AND v.committed_at < now() - INTERVAL '1 second'
                                                            * CASE v.kind WHEN 'replace' THEN %s ELSE %s END
                             LIMIT %s""", (grace_seconds if replaced_seconds is None else replaced_seconds,
                                           grace_seconds, limit))
        # compacted_in = 0 marks batches that were never compacted into a file
        # (the commit benchmark uses it); their objects are not ours to delete.
        staging = self._read("""SELECT s.table_id, s.seq, s.file_key FROM staged_batches AS s
                                JOIN table_versions AS v ON v.table_id = s.table_id AND v.version = s.compacted_in
                                WHERE s.compacted_in > 0 AND s.staging_purged_at IS NULL
                                  AND v.committed_at < now() - %s * INTERVAL '1 second'
                                LIMIT %s""", (grace_seconds, limit))
        return ([(r["table_id"], r["file_key"]) for r in data],
                [(r["table_id"], r["seq"], r["file_key"]) for r in staging])

    def mark_purged(self, data: list[tuple[int, str]], staging: list[tuple[int, int, str]]) -> None:
        def tx(cur: psycopg.Cursor) -> None:
            for table_id, key in data:
                cur.execute("UPDATE data_files SET purged_at = now() WHERE table_id = %s AND file_key = %s",
                            (table_id, key))
            for table_id, seq, _ in staging:
                cur.execute("UPDATE staged_batches SET staging_purged_at = now() WHERE table_id = %s AND seq = %s",
                            (table_id, seq))

        self.run_tx(tx, op_timeout=60)

    def referenced(self, table_id: int) -> set[str] | None:
        """Every object a table still needs, now or for older versions. Empty
        for a table that was purged; None for one this warehouse never had."""
        rows = self._read("""SELECT file_key FROM data_files WHERE table_id = %(t)s AND purged_at IS NULL
                             UNION ALL SELECT file_key FROM staged_batches
                             WHERE table_id = %(t)s AND staging_purged_at IS NULL
                             UNION ALL SELECT p.file_key FROM upload_parts AS p JOIN uploads AS u ON u.id = p.upload_id
                             WHERE u.table_id = %(t)s""", {"t": table_id}, op_timeout=60)
        known = self._read("""SELECT EXISTS (SELECT 1 FROM tables WHERE id = %(t)s) OR
                                     EXISTS (SELECT 1 FROM table_events WHERE table_id = %(t)s AND action = 'purge')
                                     AS known""", {"t": table_id}, one=True)["known"]
        return {r["file_key"] for r in rows} if known else None

    def last_restore(self) -> datetime | None:
        row = self._read("SELECT at FROM last_restore", one=True)
        return row["at"] if row else None

    def versions(self, table_id: int, limit: int = 20) -> list[dict[str, Any]]:
        rows = self._read("""SELECT version, kind, row_count, committed_at FROM table_versions
                             WHERE table_id = %s ORDER BY version DESC LIMIT %s""", (table_id, limit))
        for r in rows:
            r["committed_at"] = r["committed_at"].isoformat()
        return rows
