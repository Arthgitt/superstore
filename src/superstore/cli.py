"""Command line entry point.

    superstore migrate     create the metadata schema in CockroachDB
    superstore write-api   serve the write API (create tables, append rows)
    superstore read-api    serve the SQL read gateway
    superstore compactor   run the background compactor
    superstore ingest      stream synthetic trades and quotes, report latency

Configuration comes from SUPERSTORE_* environment variables.
"""

from __future__ import annotations

import argparse
import logging
import os
import time

import uvicorn

from .blob import BlobStore, S3Config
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


def open_meta() -> MetaStore:
    dsn = _env("SUPERSTORE_META_DSN", "postgresql://root@localhost:26257/superstore?sslmode=disable")
    return _retry("metadata store", lambda: MetaStore(dsn))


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


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    p = argparse.ArgumentParser(prog="superstore")
    p.add_argument("command", choices=["migrate", "write-api", "read-api", "compactor", "ingest"])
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
    args = p.parse_args()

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
    if args.command == "compactor":
        from .compactor import Compactor, CompactorConfig

        cfg = CompactorConfig(min_small_files=int(_env("SUPERSTORE_MIN_SMALL_FILES", "8")))
        Compactor(meta, blobs, cfg).run_forever(interval=float(_env("SUPERSTORE_COMPACT_INTERVAL", "0.05")))
        return
    if args.command == "write-api":
        from .write_api import create_app

        app, port = create_app(meta, blobs), args.port or int(_env("SUPERSTORE_WRITE_PORT", "7001"))
    else:
        from .read_api import create_app

        cache = _env("SUPERSTORE_CACHE_DIR", "./cache")
        app, port = create_app(meta, blobs, cache), args.port or int(_env("SUPERSTORE_READ_PORT", "7002"))
    uvicorn.run(app, host=args.host, port=port, log_level="info")


if __name__ == "__main__":
    main()
