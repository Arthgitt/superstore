"""Command line entry point.

    superstore migrate     create the metadata schema in CockroachDB
    superstore write-api   serve the write API (create tables, append rows)
    superstore read-api    serve the SQL read gateway
    superstore compactor   run the background compactor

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
    p.add_argument("command", choices=["migrate", "write-api", "read-api", "compactor"])
    p.add_argument("--host", default=_env("SUPERSTORE_HOST", "0.0.0.0"))
    p.add_argument("--port", type=int)
    args = p.parse_args()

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
        Compactor(meta, blobs, cfg).run_forever(interval=float(_env("SUPERSTORE_COMPACT_INTERVAL", "0.2")))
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
