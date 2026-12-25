"""Backup and restore. Each test makes a warehouse of its own (a database and
a bucket), destroys it, and restores it, so nothing else on the cluster is
touched. See conftest.py."""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg
import pytest

from conftest import META_DSN
from superstore import backup, parquet_writer
from superstore.acl import AccessStore
from superstore.backup import BackupError, DirTarget, S3Target
from superstore.blob import BlobStore
from superstore.config import s3_config
from superstore.compactor import Compactor, CompactorConfig
from superstore.meta import DataFile, MetaStore, VersionExpired, inline_file
from superstore.schema import Column, Schema

SCHEMA = Schema((Column("ts", "timestamp"), Column("batch", "string"), Column("n", "int64")))


@dataclass
class Warehouse:
    name: str
    meta: MetaStore
    blobs: BlobStore

    @classmethod
    def create(cls) -> Warehouse:
        name = f"wh_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(META_DSN, autocommit=True) as conn:
            conn.execute(f"CREATE DATABASE {name}")
        meta = MetaStore(META_DSN.replace("/superstore?", f"/{name}?") if "/superstore?" in META_DSN
                         else psycopg.conninfo.make_conninfo(META_DSN, dbname=name))
        meta.migrate()
        blobs = BlobStore(s3_config(bucket=name.replace("_", "-")))
        blobs.ensure_bucket()
        return cls(name, meta, blobs)

    def destroy(self) -> None:
        self.meta.close()
        with psycopg.connect(META_DSN, autocommit=True) as conn:
            conn.execute(f"DROP DATABASE IF EXISTS {self.name} CASCADE")
        for page in self.blobs.s3.get_paginator("list_objects_v2").paginate(Bucket=self.blobs.bucket):
            for o in page.get("Contents", []):
                self.blobs.delete(o["Key"])
        self.blobs.s3.delete_bucket(Bucket=self.blobs.bucket)

    def compactor(self, **cfg) -> Compactor:
        return Compactor(self.meta, self.blobs, CompactorConfig(**cfg))

    def append(self, table_id: int, key: str, rows: int = 3) -> int:
        """What the write API does, without HTTP."""
        now = datetime.now(timezone.utc).isoformat()
        arrow = SCHEMA.to_arrow([{"ts": now, "batch": key, "n": i} for i in range(rows)])
        data = parquet_writer.encode(arrow)
        file_key = f"tables/{table_id}/staging/{uuid.uuid4().hex}.parquet"
        self.blobs.put(file_key, data)
        return self.meta.stage_append(table_id, key, DataFile(file_key, rows, len(data))).seq

    def rows(self, table: str, version: int | None = None) -> list[tuple]:
        """The readable rows, straight from the files."""
        t = self.meta.get_table(table)
        c = self.compactor()
        out: list[tuple] = []
        for f in self.meta.snapshot(t.id, t.current_version if version is None else version):
            out += [tuple(r.values()) for r in c._read_parquet(f.key).to_pylist()]
        return sorted(out)


@pytest.fixture
def make():
    made: list[Warehouse] = []

    def new() -> Warehouse:
        made.append(Warehouse.create())
        return made[-1]

    yield new
    for w in made:
        try:
            w.destroy()
        except Exception:  # noqa: BLE001 - the test may have destroyed it already
            pass


@pytest.fixture(params=["dir", "s3"])
def target(request, tmp_path, make):
    return DirTarget(str(tmp_path / "backups")) if request.param == "dir" else S3Target(make().blobs, "nightly")


def test_restore_after_losing_everything(make, target):
    """Two tables with merged, compacted and still staged batches, users and
    grants: all of it survives the loss of both the database and the files."""
    a = make()
    access = AccessStore(a.meta)
    access.ensure_admin("admin", "old-admin-key")
    ana_key = access.create_principal("ana")
    trades = a.meta.create_table("trades", SCHEMA, owner="ana")
    quotes = a.meta.create_table("quotes", SCHEMA, owner="admin")
    access.grant(quotes, "ana", "read", "admin")
    c = a.compactor(min_small_files=4)
    for i in range(4):
        a.append(trades.id, f"t{i}")
        c.compact_table(trades.id)
    assert c.merge_small_files(trades.id) == 5
    a.append(trades.id, "t4")
    c.compact_table(trades.id)
    a.append(quotes.id, "q0", rows=7)
    c.compact_table(quotes.id)
    a.append(trades.id, "staged")  # acknowledged, but not readable yet
    before = {t: a.rows(t) for t in ("trades", "quotes")}
    assert len(before["trades"]) == 15

    made = backup.create_backup(a.meta, a.blobs, target)
    assert (made["tables"], made["rows"], made["files"]) == (2, 25, 4)
    assert backup.verify_backup(target)["id"] == made["id"]
    a.destroy()

    b = make()
    AccessStore(b.meta).ensure_admin("admin", "new-admin-key")
    backup.restore_backup(b.meta, b.blobs, target)
    assert {t: b.rows(t) for t in before} == before
    got = b.meta.get_table("trades")
    assert (got.id, got.owner, got.current_version, got.last_seq, got.visible_seq) == (trades.id, "ana", 6, 6, 5)
    assert b.rows("trades", 5) == [r for r in before["trades"] if r[1] != "t4"]
    with pytest.raises(VersionExpired):  # its files were already replaced
        b.meta.snapshot(trades.id, 3)

    # Users keep their keys and grants; the new warehouse's admin stays.
    access = AccessStore(b.meta)
    ana = access.authenticate(ana_key)
    assert ana.name == "ana" and not ana.is_admin
    assert access.privileges(ana, [trades.id, quotes.id]) == {trades.id: {"read", "write"}, quotes.id: {"read"}}
    assert access.authenticate("new-admin-key").is_admin
    assert access.authenticate("old-admin-key") is None

    # And it is a working warehouse: the staged batch is published, a retry
    # from before the disaster is still recognised, and new batches follow.
    assert b.append(trades.id, "t2") == 3
    assert b.append(trades.id, "new") == 7
    b.compactor().run_once()
    assert len(b.rows("trades")) == 15 + 3 + 3
    assert b.compactor(gc_grace_seconds=0).collect_garbage() == 2  # only what was staged after the restore


def test_changed_and_retired_tables_are_kept(make, tmp_path):
    """Small batches that are only in the metadata, added columns, replaced
    content, retired tables and the write log. Deleted tables are left out."""
    a, target = make(), DirTarget(str(tmp_path))
    AccessStore(a.meta).create_principal("ana")
    t = a.meta.create_table("t", SCHEMA, owner="ana")
    a.append(t.id, "old")
    a.compactor().compact_table(t.id)
    t = a.meta.add_columns(t, [Column("extra", "string")], "ana")
    upload = a.meta.begin_replace(t)
    data = parquet_writer.encode(t.schema.to_arrow([{"batch": "new", "n": 1, "extra": "x"}]))
    a.blobs.put(f"tables/{t.id}/data/part", data)
    a.meta.add_part(t.id, upload, 0, DataFile(f"tables/{t.id}/data/part", 1, len(data)))
    a.meta.commit_replace(t, upload, 1, "ana")
    a.meta.stage_append(t.id, "small", inline_file(data, 1, "feed"))
    gone = a.meta.create_table("gone", SCHEMA)
    a.append(gone.id, "x")
    a.meta.retire(gone)
    a.meta.start_purge(gone.id)
    old = a.meta.create_table("old", SCHEMA)
    a.append(old.id, "y")
    a.meta.retire(old, "ana")

    made = backup.create_backup(a.meta, a.blobs, target)
    assert (made["tables"], made["rows"], made["files"]) == (2, 5, 2)
    b = make()
    backup.restore_backup(b.meta, b.blobs, target)
    assert [x.name for x in b.meta.list_tables()] == ["t"]
    assert [(x.name, x.retired_by) for x in b.meta.list_tables(retired=True)] == [("old", "ana")]
    assert b.compactor().compact_table(t.id) == 4
    assert [r[1:] for r in b.rows("t")] == [("new", 1, "x")] * 2
    assert [w["principal"] for w in b.meta.writers(t.id)] == ["feed", None]
    assert [e["action"] for e in b.meta.events(t.id)] == ["replace", "add_columns", "create"]
    with pytest.raises(VersionExpired):
        b.rows("t", 1)
    assert b.meta.last_restore()
    # Retired long ago, but only just restored: not deleted yet.
    b.meta.run_tx(lambda cur: cur.execute("UPDATE tables SET retired_at = now() - INTERVAL '30 days' WHERE name = 'old'"))
    assert b.meta.purge_retired(86400) == 0
    b.meta.run_tx(lambda cur: cur.execute("UPDATE last_restore SET at = now() - INTERVAL '2 days'"))
    assert b.meta.purge_retired(86400) == 1


def test_restore_of_a_backup_without_newer_metadata_tables(make, tmp_path):
    """As made by a version that did not have them yet."""
    a, target = make(), DirTarget(str(tmp_path))
    t = a.meta.create_table("t", SCHEMA)
    a.append(t.id, "k")
    made = backup.create_backup(a.meta, a.blobs, target)
    path = tmp_path / "backups" / made["id"] / "manifest.json"
    manifest = json.loads(path.read_text())
    del manifest["metadata"]["table_events"]
    path.write_text(json.dumps(manifest))
    b = make()
    backup.restore_backup(b.meta, b.blobs, target)
    b.compactor().compact_table(t.id)
    assert len(b.rows("t")) == 3


def test_backup_while_everything_is_moving(make, tmp_path):
    """Writers, compaction, merging and garbage collection without a grace
    period all keep running. The backup is still one consistent moment that
    includes every write acknowledged before it."""
    a = make()
    t = a.meta.create_table("events", SCHEMA)
    target = DirTarget(str(tmp_path))
    stop = threading.Event()
    acked: list[list[str]] = [[] for _ in range(4)]
    errors: list[Exception] = []

    def guard(fn):
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    def write(w: int) -> None:
        while not stop.is_set():
            key = f"w{w}-{len(acked[w])}"
            a.append(t.id, key)
            acked[w].append(key)

    def compact() -> None:
        c = a.compactor(min_small_files=2, gc_grace_seconds=0)
        while not stop.is_set():
            c.run_once()
            c.collect_garbage()

    threads = [threading.Thread(target=guard, args=(lambda w=w: write(w),)) for w in range(4)]
    threads.append(threading.Thread(target=guard, args=(compact,)))
    for th in threads:
        th.start()
    seen = []
    for _ in range(4):
        time.sleep(1)
        before = [list(k) for k in acked]
        seen.append((backup.create_backup(a.meta, a.blobs, target)["id"], before))
    stop.set()
    for th in threads:
        th.join()
    assert not errors

    for backup_id, before in (seen[0], seen[-1]):
        backup.verify_backup(target, backup_id)
        b = make()
        backup.restore_backup(b.meta, b.blobs, target, backup_id)
        b.compactor().run_once()
        per_batch: dict[str, int] = {}
        for _, key, _ in b.rows("events"):
            per_batch[key] = per_batch.get(key, 0) + 1
        assert set(per_batch.values()) == {3}, "a batch is there twice or in part"
        for w, keys in enumerate(before):
            mine = [k for k in per_batch if k.startswith(f"w{w}-")]
            assert set(keys) <= set(mine), "an acknowledged batch is missing"
            # Each writer's batches are there without gaps up to some point.
            assert set(mine) == {f"w{w}-{i}" for i in range(len(mine))}


def test_backups_share_files_and_prune(make, tmp_path):
    a = make()
    t = a.meta.create_table("events", SCHEMA)
    target = DirTarget(str(tmp_path))
    ids = []
    for i in range(4):
        a.append(t.id, f"b{i}")
        a.compactor().compact_table(t.id)
        made = backup.create_backup(a.meta, a.blobs, target)
        assert made["copied_files"] == 1 and made["files"] == i + 1
        ids.append(made["id"])

    # Replace all of it with one file, and leave the remains of a dead backup.
    a.compactor(min_small_files=2).merge_small_files(t.id)
    target.put("backups/20200101T000000000000Z-dead/tables.gz", b"half a backup")
    target.put("files/tables/1/data/unused.parquet", b"left over")
    made = backup.create_backup(a.meta, a.blobs, target, keep=2)
    assert made["deleted_backups"] == 3
    assert [m["id"] for m in backup.list_backups(target)] == [ids[3], made["id"]]
    assert len(target.list("files/")) == 4 + 1
    assert not [k for k in target.list("backups/") if "dead" in k]
    for i in (ids[3], made["id"]):
        backup.verify_backup(target, i)


def test_damage_is_found_and_never_restored(make, tmp_path):
    a = make()
    t = a.meta.create_table("events", SCHEMA)
    a.append(t.id, "b0")
    target = DirTarget(str(tmp_path))
    with pytest.raises(BackupError, match="no complete backup"):
        backup.verify_backup(target)
    backup.create_backup(a.meta, a.blobs, target)
    with pytest.raises(BackupError, match="only works into an empty one"):
        backup.restore_backup(a.meta, a.blobs, target)

    path = os.path.join(target.root, target.list("files/")[0])
    data = bytearray(open(path, "rb").read())
    data[len(data) // 2] ^= 1  # one flipped bit
    open(path, "wb").write(data)
    b = make()
    with pytest.raises(BackupError, match="damaged"):
        backup.verify_backup(target)
    with pytest.raises(BackupError, match="damaged"):
        backup.restore_backup(b.meta, b.blobs, target)
    assert b.meta.list_tables() == []
    os.unlink(path)
    with pytest.raises(BackupError, match="missing"):
        backup.restore_backup(b.meta, b.blobs, target)


def test_a_missing_file_fails_the_backup(make, tmp_path):
    a = make()
    t = a.meta.create_table("events", SCHEMA)
    a.append(t.id, "b0")
    a.blobs.delete(a.meta.pending_batches(t.id, 1)[0].key)
    target = DirTarget(str(tmp_path))
    with pytest.raises(BackupError, match="cannot read"):
        backup.create_backup(a.meta, a.blobs, target)
    assert backup.list_backups(target) == []


def test_schedule_counts_from_the_newest_backup(make, tmp_path):
    a = make()
    target = DirTarget(str(tmp_path))
    assert backup.due_in(a.meta, target, 3600) > 0  # nothing to back up yet
    a.meta.create_table("events", SCHEMA)
    assert backup.due_in(a.meta, target, 3600) == 0
    backup.create_backup(a.meta, a.blobs, target)
    assert 3500 < backup.due_in(a.meta, target, 3600) <= 3600
    assert backup.due_in(a.meta, target, 0) == 0
    assert a.meta.health()["last_backup"] > time.time() - 60

    b = make()  # an empty replacement must not push the good backups out
    assert backup.due_in(b.meta, target, 0) > 0


def test_one_backup_at_a_time_and_a_crashed_one_expires(make, tmp_path, monkeypatch):
    a = make()
    t = a.meta.create_table("events", SCHEMA)
    a.append(t.id, "b0")
    c = a.compactor(gc_grace_seconds=0)
    c.compact_table(t.id)
    target = DirTarget(str(tmp_path))
    monkeypatch.setattr(backup, "LEASE_SECONDS", 2)
    dead = backup._Lease(a.meta)
    assert dead._renew(acquire=True)  # and never renewed: its process died
    with pytest.raises(BackupError, match="another backup is running"):
        backup.create_backup(a.meta, a.blobs, target)
    assert c.collect_garbage() == 0  # held back by the lease
    time.sleep(2.5)
    backup.create_backup(a.meta, a.blobs, target)
    assert c.collect_garbage() == 1
    with pytest.raises(BackupError, match="lost the backup lease"):
        dead.check()
