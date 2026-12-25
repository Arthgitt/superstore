"""Backup and restore of a whole warehouse: metadata and data files.

A backup is a point in time. All metadata is read in one transaction pinned
to a single timestamp, without blocking writers, and then every file that
state needs is copied. Files are immutable, so copying them later than the
metadata is fine as long as they still exist, and the lease below keeps
garbage collection from deleting any until the backup is done.

Layout of a backup location, which can hold many backups:

    files/<file key>            data files, shared by all backups
    backups/<id>/<table>.gz     one metadata table, a JSON array per line
    backups/<id>/manifest.json  what the backup consists of, with checksums

Backups are incremental without depending on each other: a file that an
earlier backup already copied is not copied again, but every manifest lists
everything it needs. The manifest is written last, so a backup that died half
way is not a backup, and never looks like one.

What is not kept: files that only versions before a merge read. Those
versions answer "older than the retention period" after a restore, as they
would have some minutes later anyway.
"""

from __future__ import annotations

import gzip
import hashlib
import io
import json
import logging
import os
import secrets
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Iterator

import psycopg
from botocore.exceptions import ClientError

from .blob import BlobStore
from .meta import INLINE, MetaStore

log = logging.getLogger("superstore.backup")

FORMAT = 1

# In the order that foreign keys need on restore.
TABLES = ("tables", "table_versions", "data_files", "staged_batches", "principals", "grants", "read_log",
          "table_events")

LEASE_SECONDS = 60
INSERT_ROWS = 500

BACKUP_DDL = """
-- At most one row: the backup that is running now. While it is there and has
-- not expired, garbage collection deletes nothing.
CREATE TABLE IF NOT EXISTS backup_lease (
    id         INT8        PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    holder     UUID        NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL
);
-- At most one row, for monitoring.
CREATE TABLE IF NOT EXISTS last_backup (
    id          INT8        PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    backup_id   STRING      NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL
);
"""


class BackupError(Exception):
    pass


# ---- places to keep backups ----------------------------------------------


class DirTarget:
    """A directory, ideally on another disk or machine."""

    def __init__(self, root: str):
        self.root = os.path.abspath(root)

    def __str__(self) -> str:
        return self.root

    def _path(self, key: str) -> str:
        path = os.path.abspath(os.path.join(self.root, key))
        if not path.startswith(self.root + os.sep):
            raise BackupError(f"bad key {key!r}")
        return path

    def put(self, key: str, data: bytes) -> None:
        """Write, sync, then rename: a file is complete or not there."""
        path = self._path(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            os.unlink(tmp)
            raise
        dir_fd = os.open(os.path.dirname(path), os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)

    def get(self, key: str) -> bytes | None:
        try:
            with open(self._path(key), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def size(self, key: str) -> int | None:
        try:
            return os.stat(self._path(key)).st_size
        except FileNotFoundError:
            return None

    def list(self, prefix: str) -> list[str]:
        out = []
        for d, _, names in os.walk(os.path.join(self.root, prefix)):
            out += [os.path.relpath(os.path.join(d, n), self.root) for n in names if not n.startswith(".tmp-")]
        return sorted(out)

    def delete(self, key: str) -> None:
        try:
            os.unlink(self._path(key))
        except FileNotFoundError:
            pass


class S3Target:
    """A bucket, ideally with another provider or in another account."""

    def __init__(self, blobs: BlobStore, prefix: str = ""):
        self.blobs = blobs
        self.prefix = prefix.strip("/") + "/" if prefix.strip("/") else ""

    def __str__(self) -> str:
        return f"s3://{self.blobs.bucket}/{self.prefix}"

    def put(self, key: str, data: bytes) -> None:
        self.blobs.s3.put_object(Bucket=self.blobs.bucket, Key=self.prefix + key, Body=data)

    def get(self, key: str) -> bytes | None:
        try:
            return self.blobs.s3.get_object(Bucket=self.blobs.bucket, Key=self.prefix + key)["Body"].read()
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise

    def size(self, key: str) -> int | None:
        try:
            return self.blobs.s3.head_object(Bucket=self.blobs.bucket, Key=self.prefix + key)["ContentLength"]
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise

    def list(self, prefix: str) -> list[str]:
        pages = self.blobs.s3.get_paginator("list_objects_v2").paginate(
            Bucket=self.blobs.bucket, Prefix=self.prefix + prefix)
        return sorted(o["Key"][len(self.prefix):] for p in pages for o in p.get("Contents", []))

    def delete(self, key: str) -> None:
        self.blobs.s3.delete_object(Bucket=self.blobs.bucket, Key=self.prefix + key)


Target = DirTarget | S3Target


# ---- the lease ------------------------------------------------------------


class _Lease:
    """Held for the length of a backup. It stops garbage collection, and
    keeps a second backup (and its pruning) from running at the same time."""

    def __init__(self, meta: MetaStore):
        self.meta = meta
        self.holder = uuid.uuid4()
        self._stop = threading.Event()
        self._lost = False
        self._thread = threading.Thread(target=self._keep, daemon=True, name="backup-lease")

    def __enter__(self) -> _Lease:
        if not self._renew(acquire=True):
            raise BackupError("another backup is running (if it crashed, its lease ends within a minute)")
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()
        try:
            self.meta.run_tx(lambda cur: cur.execute("DELETE FROM backup_lease WHERE holder = %s", (self.holder,)))
        except Exception:  # noqa: BLE001 - it expires by itself
            log.warning("could not release the backup lease; it expires in %d s", LEASE_SECONDS)

    def _renew(self, acquire: bool = False) -> bool:
        def tx(cur: psycopg.Cursor) -> bool:
            cur.execute("SELECT holder, expires_at > now() AS valid FROM backup_lease WHERE id = 1 FOR UPDATE")
            row = cur.fetchone()
            mine = row is not None and row["holder"] == self.holder
            if not (mine and row["valid"]) and not (acquire and (mine or row is None or not row["valid"])):
                return False
            cur.execute("UPSERT INTO backup_lease (id, holder, expires_at) VALUES (1, %s, now() + %s * INTERVAL '1 second')",
                        (self.holder, LEASE_SECONDS))
            return True

        return self.meta.run_tx(tx)

    def _keep(self) -> None:
        while not self._stop.wait(LEASE_SECONDS / 4):
            try:
                if not self._renew():
                    self._lost = True
                    return
            except Exception as e:  # noqa: BLE001 - try again until it has expired
                log.warning("renewing the backup lease failed: %s", e)

    def check(self) -> None:
        """Raise unless the lease was held without a gap until now."""
        if self._lost or not self._renew():
            raise BackupError("lost the backup lease, so files may have been deleted meanwhile; run the backup again")


# ---- metadata as lines of JSON --------------------------------------------


def _columns(cur: psycopg.Cursor, table: str) -> list[tuple[str, str]]:
    cur.execute("""SELECT column_name, crdb_sql_type FROM information_schema.columns
                   WHERE table_schema = 'public' AND table_name = %s AND is_hidden = 'NO'
                   ORDER BY ordinal_position""", (table,))
    return [(r["column_name"], r["crdb_sql_type"]) for r in cur.fetchall()]


def _plain(v: Any) -> Any:
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, dict):  # JSONB
        return json.dumps(v)
    if isinstance(v, bytes):
        return "\\x" + v.hex()
    return v


class _Lines:
    """Collects gzipped JSON lines in memory (or a temp file once large)."""

    def __init__(self) -> None:
        self._spool = tempfile.SpooledTemporaryFile(max_size=32 << 20)
        self._gz = gzip.GzipFile(fileobj=self._spool, mode="wb", mtime=0)
        self.rows = 0

    def add(self, row: list[Any]) -> None:
        self._gz.write(json.dumps(row, separators=(",", ":")).encode() + b"\n")
        self.rows += 1

    def finish(self) -> bytes:
        self._gz.close()
        self._spool.seek(0)
        with self._spool:
            return self._spool.read()


def _lines(data: bytes) -> Iterator[list[Any]]:
    with gzip.GzipFile(fileobj=io.BytesIO(data)) as f:
        for line in f:
            yield json.loads(line)


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---- backup ---------------------------------------------------------------


def _manifests(target: Target) -> list[dict[str, Any]]:
    """All complete backups, oldest first."""
    out = []
    for key in target.list("backups/"):
        if key.endswith("/manifest.json"):
            data = target.get(key)
            if data is not None:
                out.append(json.loads(data))
    return sorted(out, key=lambda m: m["id"])


def _find(target: Target, backup_id: str | None) -> dict[str, Any]:
    found = [m for m in _manifests(target) if backup_id in (None, m["id"])]
    if not found:
        raise BackupError(f"no backup {backup_id} in {target}" if backup_id else f"no complete backup in {target}")
    if found[-1]["format"] != FORMAT:
        raise BackupError(f"backup {found[-1]['id']} has format {found[-1]['format']}, this version reads {FORMAT}")
    return found[-1]


def _summary(m: dict[str, Any]) -> dict[str, Any]:
    return {"id": m["id"], "as_of": m["as_of"], "tables": m["metadata"]["tables"]["rows"],
            "rows": m["rows"], "files": len(m["files"]), "bytes": sum(f["size"] for f in m["files"].values())}


def list_backups(target: Target) -> list[dict[str, Any]]:
    return [_summary(m) for m in _manifests(target)]


@contextmanager
def _pool(n: int = 16) -> Iterator[Callable[[Callable, Iterable], list]]:
    ex = ThreadPoolExecutor(max_workers=n, thread_name_prefix="backup-io")
    try:
        yield lambda fn, items: list(ex.map(fn, items))
    finally:
        ex.shutdown(cancel_futures=True)


def _read_metadata(meta: MetaStore) -> tuple[str, dict[str, _Lines], dict[str, list], dict[str, int], int]:
    """Everything in the metadata store as of one moment, and the files (key
    -> size) and rows that make up that state."""
    # Taken in its own statement, so every write that was acknowledged before
    # the backup started has an older timestamp and is included.
    ts = meta._read("SELECT cluster_logical_timestamp()::STRING AS ts", one=True)["ts"]

    def read(conn: psycopg.Connection) -> tuple:
        lines, columns, files, rows = {}, {}, {}, 0
        with conn.transaction(), conn.cursor(row_factory=psycopg.rows.dict_row) as cur:
            cur.execute(f"SET TRANSACTION AS OF SYSTEM TIME {ts}")
            cur.execute("SELECT now() AS at")
            as_of = cur.fetchone()["at"].astimezone(timezone.utc).isoformat()
            visible: dict[int, int] = {}
            deleted: set[int] = set()
            for table in TABLES:
                cols = columns[table] = _columns(cur, table)
                out = lines[table] = _Lines()
                for r in cur.stream(f"SELECT {', '.join(c for c, _ in cols)} FROM {table}"):
                    if table == "tables" and r["purging"]:
                        deleted.add(r["id"])
                        continue
                    if table not in ("read_log", "table_events") and r.get("table_id") in deleted:
                        continue
                    if table == "tables":
                        visible[r["id"]] = r["visible_seq"]
                    elif table == "data_files":
                        if r["removed_version"] is None:
                            files[r["file_key"]] = r["size_bytes"]
                            rows += r["row_count"]
                        elif r["purged_at"] is None:
                            r["purged_at"] = as_of  # not in this backup
                    elif table == "staged_batches":
                        if r["seq"] > visible[r["table_id"]]:
                            if not r["file_key"].startswith(INLINE):
                                files[r["file_key"]] = r["size_bytes"]
                            rows += r["row_count"]
                        elif r["compacted_in"] and r["staging_purged_at"] is None:
                            r["staging_purged_at"] = as_of
                    out.add([_plain(r[c]) for c, _ in cols])
        return as_of, lines, columns, files, rows

    # Large read logs take a while; the limit is only there for a node that hangs.
    return meta.db.call(read, op_timeout=1800)


def create_backup(meta: MetaStore, blobs: BlobStore, target: Target, keep: int | None = None) -> dict[str, Any]:
    """Back up everything to target. With keep, delete all but the newest
    `keep` backups afterwards."""
    if keep is not None and keep < 1:
        raise BackupError("keep must be at least 1")
    start = time.monotonic()
    with _Lease(meta) as lease:
        as_of, lines, columns, files, rows = _read_metadata(meta)
        backup_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "-" + secrets.token_hex(2)
        have = {k: f for m in _manifests(target) for k, f in m["files"].items()}
        copied_bytes = 0
        copied = 0
        lock = threading.Lock()

        def copy(item: tuple[str, int]) -> tuple[str, dict[str, Any]]:
            nonlocal copied_bytes, copied
            key, size = item
            known = have.get(key)
            if known and known["size"] == size and target.size(f"files/{key}") == size:
                return key, known
            try:
                data = blobs.get(key)
            except ClientError as e:
                raise BackupError(f"cannot read {key}: {e}") from e
            if len(data) != size:
                raise BackupError(f"{key} has {len(data)} bytes, the metadata says {size}")
            target.put(f"files/{key}", data)
            with lock:
                copied, copied_bytes = copied + 1, copied_bytes + size
            return key, {"size": size, "sha256": _sha(data)}

        with _pool() as each:
            stored = dict(each(copy, files.items()))

        metadata = {}
        for table, out in lines.items():
            data = out.finish()
            target.put(f"backups/{backup_id}/{table}.gz", data)
            metadata[table] = {"rows": out.rows, "columns": columns[table], "sha256": _sha(data)}
        manifest = {"format": FORMAT, "id": backup_id, "as_of": as_of, "rows": rows,
                    "metadata": metadata, "files": stored}
        lease.check()
        target.put(f"backups/{backup_id}/manifest.json", json.dumps(manifest, indent=1).encode())
        meta.run_tx(lambda cur: cur.execute(
            "UPSERT INTO last_backup (id, backup_id, finished_at) VALUES (1, %s, now())", (backup_id,)))
        deleted = _prune(target, keep, lease) if keep else 0

    out = _summary(manifest) | {"copied_files": copied, "copied_bytes": copied_bytes, "deleted_backups": deleted,
                                "seconds": round(time.monotonic() - start, 1)}
    log.info("backup %s: %d tables, %d rows, %d files (%d new, %d bytes) in %.1f s", backup_id, out["tables"],
             rows, len(stored), copied, copied_bytes, out["seconds"])
    return out


def due_in(meta: MetaStore, target: Target, every: float) -> float:
    """Seconds until the next scheduled backup. It counts from the newest one
    there is, so restarts do not add backups that push older ones out. And an
    empty warehouse is never due: after a loss, backups of nothing must not
    replace the ones to restore from."""
    if not meta.list_tables() and not meta.list_tables(retired=True):
        return 60
    newest = _manifests(target)[-1:]
    if not newest:
        return 0
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(newest[0]["as_of"])).total_seconds()
    return max(0.0, every - age)


def run_schedule(meta: MetaStore, blobs: BlobStore, target: Target, every: float, keep: int | None) -> None:
    while True:
        pause = 300.0  # after a failure
        try:
            pause = due_in(meta, target, every)
            if pause == 0:
                create_backup(meta, blobs, target, keep)
                continue
        except Exception:  # noqa: BLE001 - the next one may work
            log.exception("backup failed")
        time.sleep(min(pause, 300.0))


def _prune(target: Target, keep: int, lease: _Lease) -> int:
    """Delete all but the newest backups, then files that none of the rest
    lists. Manifests go first: a pass that dies half way leaves unused files,
    never a backup with missing ones."""
    manifests = _manifests(target)
    old, rest = manifests[:-keep], manifests[-keep:]
    lease.check()
    for m in old:
        target.delete(f"backups/{m['id']}/manifest.json")
    kept = {m["id"] for m in rest}
    used = {f"files/{k}" for m in rest for k in m["files"]}
    # Also what backups that died before their manifest left behind.
    unused = [k for k in target.list("backups/") if k.split("/")[1] not in kept]
    unused += [k for k in target.list("files/") if k not in used]
    with _pool() as each:
        each(target.delete, unused)
    return len(old)


# ---- verify and restore ---------------------------------------------------


def _get_checked(target: Target, key: str, sha256: str) -> bytes:
    data = target.get(key)
    if data is None:
        raise BackupError(f"{key} is missing from the backup")
    if _sha(data) != sha256:
        raise BackupError(f"{key} is damaged: its checksum does not match")
    return data


def _metadata(target: Target, manifest: dict[str, Any]) -> dict[str, bytes]:
    return {t: _get_checked(target, f"backups/{manifest['id']}/{t}.gz", d["sha256"])
            for t, d in manifest["metadata"].items()}


def verify_backup(target: Target, backup_id: str | None = None) -> dict[str, Any]:
    """Read a whole backup back and compare every checksum."""
    m = _find(target, backup_id)
    _metadata(target, m)

    def check(item: tuple[str, dict[str, Any]]) -> None:
        _get_checked(target, f"files/{item[0]}", item[1]["sha256"])

    with _pool() as each:
        each(check, m["files"].items())
    return _summary(m)


def restore_backup(meta: MetaStore, blobs: BlobStore, target: Target, backup_id: str | None = None) -> dict[str, Any]:
    """Load a backup (the newest by default) into an empty warehouse.

    Files go first, then all metadata in one transaction. So the warehouse
    stays empty until everything is there, and a restore that died can simply
    run again. API keys keep working: their hashes are part of the metadata.
    An existing principal, such as the admin that `migrate` made, stays as it is.
    """
    start = time.monotonic()
    m = _find(target, backup_id)
    meta.migrate()

    def refuse_unless_empty(cur: psycopg.Cursor) -> None:
        cur.execute("SELECT count(*) AS n FROM tables")
        n = cur.fetchone()["n"]
        if n:
            raise BackupError(f"the warehouse already has {n} tables; restore only works into an empty one")

    meta.run_tx(refuse_unless_empty)
    lines = _metadata(target, m)

    def copy(item: tuple[str, dict[str, Any]]) -> None:
        key, f = item
        blobs.put(key, _get_checked(target, f"files/{key}", f["sha256"]))

    with _pool() as each:
        each(copy, m["files"].items())

    tries = 0

    def load(cur: psycopg.Cursor) -> None:
        nonlocal tries
        tries += 1
        if tries > 1:  # did an earlier try commit before its connection broke?
            cur.execute("SELECT count(*) AS n FROM tables")
            if m["metadata"]["tables"]["rows"] and cur.fetchone()["n"] == m["metadata"]["tables"]["rows"]:
                return
        refuse_unless_empty(cur)
        for table in TABLES:
            if table not in m["metadata"]:  # from before there was such a table
                continue
            cols = m["metadata"][table]["columns"]
            missing = {c for c, _ in cols} - {c for c, _ in _columns(cur, table)}
            if missing:
                raise BackupError(f"the backup has columns this version does not know: {table}.{sorted(missing)[0]}")
            conflict = " ON CONFLICT DO NOTHING" if table in ("principals", "read_log", "table_events") else ""
            one = "(" + ", ".join(f"%s::{t}" for _, t in cols) + ")"
            batch: list[list[Any]] = []

            def insert() -> None:
                cur.execute(f"INSERT INTO {table} ({', '.join(c for c, _ in cols)}) VALUES "
                            + ", ".join([one] * len(batch)) + conflict, [v for r in batch for v in r])
                batch.clear()

            for row in _lines(lines[table]):
                batch.append(row)
                if len(batch) == INSERT_ROWS:
                    insert()
            if batch:
                insert()
        cur.execute("UPSERT INTO last_restore (id, at) VALUES (1, now())")

    meta.run_tx(load, op_timeout=1800)
    meta.run_tx(lambda cur: cur.execute(
        "UPSERT INTO last_backup (id, backup_id, finished_at) VALUES (1, %s, %s)", (m["id"], m["as_of"])))
    out = _summary(m) | {"seconds": round(time.monotonic() - start, 1)}
    log.info("restored backup %s: %d tables, %d rows, %d files in %.1f s", m["id"], out["tables"], out["rows"],
             out["files"], out["seconds"])
    return out
