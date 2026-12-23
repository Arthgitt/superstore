"""Command line entry point.

    superstore migrate     create the metadata schema in CockroachDB
    superstore write-api   serve the write API (create tables, append rows)
    superstore read-api    serve the SQL read gateway
    superstore compactor   run the background compactor
    superstore ingest      stream synthetic trades and quotes, report latency
    superstore bench-commits  measure metadata commit throughput (plain vs group commit)

    superstore backup --to PLACE          copy everything to PLACE while the warehouse keeps running
    superstore list-backups --from PLACE  show the backups in PLACE
    superstore verify-backup --from PLACE read a backup back and check every checksum
    superstore restore --from PLACE       load a backup into an empty warehouse

PLACE is a directory or s3://bucket/prefix. For a bucket with another provider
than the warehouse's own, set SUPERSTORE_BACKUP_S3_ENDPOINT, _ACCESS_KEY and
_SECRET_KEY.

Configuration comes from SUPERSTORE_* environment variables.
"""

from __future__ import annotations

import argparse
import logging
import os
import time

import uvicorn

from .blob import BlobStore, S3Config
from .limits import Limits
from .meta import MetaStore

log = logging.getLogger("superstore")


def _env(key: str, default: str) -> str:
    return os.environ.get(key) or default


def _retry(what: str, fn, attempts: int = 30, delay: float = 2.0):
    """The metadata cluster and object store may still be starting."""
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            if i == attempts - 1:
                raise
            log.warning("waiting for %s: %s", what, e)
            time.sleep(delay)


# All three CockroachDB nodes, in random order per connection. Any node can
# serve any query, so this spreads the SQL work (parsing, planning, running
# the transaction) over the cluster instead of putting all of it on the first
# node, and a node that is down is skipped.
DEFAULT_META_DSN = ("postgresql://root@localhost:26257,localhost:26258,localhost:26259/superstore"
                    "?sslmode=disable&load_balance_hosts=random")


def meta_dsn() -> str:
    return _env("SUPERSTORE_META_DSN", DEFAULT_META_DSN)


def open_meta(max_size: int = 32) -> MetaStore:
    return _retry("metadata store", lambda: MetaStore(meta_dsn(), max_size=max_size))


def open_blobs() -> BlobStore:
    cfg = S3Config(
        endpoint=_env("SUPERSTORE_S3_ENDPOINT", "http://localhost:8333"),
        access_key=_env("SUPERSTORE_S3_ACCESS_KEY", "superstore"),
        secret_key=_env("SUPERSTORE_S3_SECRET_KEY", "superstore-secret"),
        bucket=_env("SUPERSTORE_S3_BUCKET", "superstore"),
    )
    store = BlobStore(cfg)
    _retry("object store", store.ensure_bucket)
    return store


def backup_target(place: str):
    from .backup import DirTarget, S3Target

    if not place.startswith("s3://"):
        return DirTarget(place)
    bucket, _, prefix = place.removeprefix("s3://").partition("/")
    main = S3Config(endpoint=_env("SUPERSTORE_S3_ENDPOINT", S3Config.endpoint),
                    access_key=_env("SUPERSTORE_S3_ACCESS_KEY", S3Config.access_key),
                    secret_key=_env("SUPERSTORE_S3_SECRET_KEY", S3Config.secret_key))
    cfg = S3Config(endpoint=_env("SUPERSTORE_BACKUP_S3_ENDPOINT", main.endpoint),
                   access_key=_env("SUPERSTORE_BACKUP_S3_ACCESS_KEY", main.access_key),
                   secret_key=_env("SUPERSTORE_BACKUP_S3_SECRET_KEY", main.secret_key), bucket=bucket)
    if cfg.endpoint == main.endpoint:
        log.warning("the backup goes to the same object store as the data; losing that store loses both")
        if bucket == _env("SUPERSTORE_S3_BUCKET", "superstore"):
            raise SystemExit("the backup needs a bucket of its own")
    return S3Target(BlobStore(cfg), prefix)


def run_backup_command(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    import json

    from . import backup

    place = args.to if args.command == "backup" else getattr(args, "from")
    if not place:
        parser.error(f"{args.command} needs {'--to' if args.command == 'backup' else '--from'}")
    target = backup_target(place)
    try:
        if args.command == "list-backups":
            out = backup.list_backups(target)
        elif args.command == "verify-backup":
            out = backup.verify_backup(target, args.id)
        elif args.command == "restore":
            out = backup.restore_backup(open_meta(), open_blobs(), target, args.id)
        else:
            if isinstance(target, backup.S3Target):
                target.blobs.ensure_bucket()
            meta, blobs = open_meta(), open_blobs()
            while args.every:
                started = time.monotonic()
                try:
                    print(json.dumps(backup.create_backup(meta, blobs, target, args.keep)), flush=True)
                except Exception:  # noqa: BLE001 - the next one may work
                    log.exception("backup failed")
                time.sleep(max(0, args.every * 3600 - (time.monotonic() - started)))
            out = backup.create_backup(meta, blobs, target, args.keep)
    except backup.BackupError as e:
        raise SystemExit(f"error: {e}") from None
    print(json.dumps(out, indent=2))


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(prog="superstore")
    p.add_argument("command", choices=["migrate", "write-api", "read-api", "compactor", "ingest", "bench-commits",
                                       "backup", "list-backups", "verify-backup", "restore"])
    p.add_argument("--host", default=_env("SUPERSTORE_HOST", "0.0.0.0"))
    p.add_argument("--port", type=int)
    g = p.add_argument_group("ingest")
    g.add_argument("--write-url", default=_env("SUPERSTORE_WRITE_URL", "http://localhost:7001"))
    g.add_argument("--read-url", default=_env("SUPERSTORE_READ_URL", "http://localhost:7002"))
    g.add_argument("--api-key", default=_env("SUPERSTORE_API_KEY", _env("SUPERSTORE_ADMIN_KEY", "dev-admin-key")))
    g.add_argument("--duration", type=float, default=30, help="seconds to send for")
    g.add_argument("--rate", type=float, default=5, help="batches per second, per table")
    g.add_argument("--trade-rows", type=int, default=200, help="rows per trades batch")
    g.add_argument("--quote-rows", type=int, default=1000, help="rows per quotes batch")
    g.add_argument("--trades-table", default="live_trades")
    g.add_argument("--quotes-table", default="live_quotes")
    g.add_argument("--producer", default="feed-1", help="producer id used in idempotency keys")
    g.add_argument("--json", action="store_true", help="print the report as JSON")
    b = p.add_argument_group("bench-commits")
    b.add_argument("--modes", default="plain,group")
    b.add_argument("--table-counts", default="1,100")
    b.add_argument("--writers", default="1,4,16,64")
    b.add_argument("--seconds", type=float, default=10, help="measured seconds per point")
    b.add_argument("--warmup", type=float, default=3, help="unmeasured seconds before each point")
    b.add_argument("--repeat", type=int, default=3, help="runs per point; the median run is reported")
    b.add_argument("--settle", type=float, default=60, help="unmeasured seconds of load on new tables")
    b.add_argument("--out", help="also write the results as JSON to this file")
    k = p.add_argument_group("backup, list-backups, verify-backup, restore")
    k.add_argument("--to", help="where to put the backup: a directory or s3://bucket/prefix")
    k.add_argument("--from", help="where the backups are")
    k.add_argument("--id", help="which backup; default the newest")
    k.add_argument("--keep", type=int, help="after a backup, delete all but this many of the newest")
    k.add_argument("--every", type=float, metavar="HOURS", help="keep running, with a backup this often")
    args = p.parse_args()

    if args.command in ("backup", "list-backups", "verify-backup", "restore"):
        run_backup_command(args, p)
        return

    if args.command == "ingest":
        import json

        from .ingest import IngestConfig, Ingester

        logging.getLogger("httpx").setLevel(logging.WARNING)
        report = Ingester(IngestConfig(
            write_url=args.write_url, read_url=args.read_url, api_key=args.api_key,
            duration=args.duration, rate=args.rate, trade_rows=args.trade_rows,
            quote_rows=args.quote_rows, producer=args.producer,
            trades_table=args.trades_table, quotes_table=args.quotes_table,
        )).run()
        print(json.dumps(report.to_dict(), indent=2) if args.json else report.pretty())
        return

    if args.command == "migrate":
        from .acl import AccessStore

        meta = open_meta()
        meta.migrate()
        admin_key = _env("SUPERSTORE_ADMIN_KEY", "dev-admin-key")
        if admin_key == "dev-admin-key":
            log.warning("using the default admin key; set SUPERSTORE_ADMIN_KEY outside local development")
        AccessStore(meta).ensure_admin("admin", admin_key)
        meta.close()
        log.info("metadata schema is up to date; admin principal ready")
        return

    meta, blobs = open_meta(), open_blobs()
    if args.command == "bench-commits":
        import json

        from .bench import CommitBench, markdown

        ints = lambda v: [int(x) for x in v.split(",")]  # noqa: E731
        writers = ints(args.writers)
        meta.close()
        meta = open_meta(max_size=max(writers) + 8)
        bench = CommitBench(meta, blobs)
        points = []
        log.info("each table set first gets %.0fs of unmeasured load to settle", args.settle)
        try:
            sets = []
            for n_tables in ints(args.table_counts):
                tables = bench.make_tables(n_tables)
                # New tables start with their range leases wherever CockroachDB put
                # them; give the cluster time to settle before measuring anything.
                # Lease placement in particular takes tens of seconds to follow the load.
                bench.run_point("plain", tables, max(writers), args.settle, warmup=0)
                sets.append(tables)
            # Every repeat walks all table sets, writer counts and modes, so no
            # configuration is always measured on a younger or older cluster.
            # Results on a shared laptop-sized cluster are noisy, so each point
            # runs several times and the median is kept.
            runs: dict[tuple[int, str, int], list] = {}
            for _ in range(args.repeat):
                for tables in sets:
                    for w in writers:
                        for mode in args.modes.split(","):
                            pt = bench.run_point(mode, tables, w, args.seconds, warmup=args.warmup)
                            log.info("%s", pt.row())
                            runs.setdefault((len(tables), mode, w), []).append(pt)
            for rs in runs.values():
                points.append(sorted(rs, key=lambda p: p.rate)[len(rs) // 2])
        finally:
            bench.cleanup()
            meta.close()
        print(markdown(points))
        if args.out:
            with open(args.out, "w") as f:
                json.dump([pt.row() for pt in points], f, indent=2)
        return
    if args.command == "compactor":
        from .compactor import Compactor, CompactorConfig

        cfg = CompactorConfig(min_small_files=int(_env("SUPERSTORE_MIN_SMALL_FILES", "8")),
                              gc_grace_seconds=float(_env("SUPERSTORE_GC_GRACE_SECONDS", "600")))
        Compactor(meta, blobs, cfg).run_forever(interval=float(_env("SUPERSTORE_COMPACT_INTERVAL", "0.05")))
        return
    if args.command == "write-api":
        from .write_api import create_app

        group = _env("SUPERSTORE_GROUP_COMMIT", "on").lower() not in ("off", "0", "false")
        app, port = create_app(meta, blobs, group, Limits.from_env()), args.port or int(_env("SUPERSTORE_WRITE_PORT", "7001"))
    else:
        from .read_api import create_app

        cache = _env("SUPERSTORE_CACHE_DIR", "./cache")
        app, port = create_app(meta, blobs, cache, Limits.from_env()), args.port or int(_env("SUPERSTORE_READ_PORT", "7002"))
    uvicorn.run(app, host=args.host, port=port, log_level="info")


if __name__ == "__main__":
    main()
