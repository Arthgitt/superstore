"""Settings from SUPERSTORE_* environment variables, or from .env in the
current directory, which `make up` creates and docker compose reads too."""

from __future__ import annotations

import os
from pathlib import Path

from .blob import S3Config

# All three CockroachDB nodes, in random order per connection. Any node can
# serve any query, so this spreads the SQL work (parsing, planning, running
# the transaction) over the cluster instead of putting all of it on the first
# node, and a node that is down is skipped.
LOCAL_META_DSN = ("postgresql://superstore@localhost:26257,localhost:26258,localhost:26259/superstore"
                  "?sslmode=verify-full&sslrootcert={ca}&load_balance_hosts=random")

# Was the default once, and is in the public history of this repository.
KNOWN_KEYS = {"dev-admin-key"}


class ConfigError(Exception):
    pass


def load_env_file(path: str = ".env") -> None:
    """Take over SUPERSTORE_* lines, unless the environment already has them."""
    try:
        lines = Path(path).read_text().splitlines()
    except (FileNotFoundError, PermissionError):
        return
    for line in lines:
        key, sep, value = line.strip().partition("=")
        if sep and key.startswith("SUPERSTORE_") and value:
            os.environ.setdefault(key, value.strip("\"'"))


def env(key: str, default: str) -> str:
    return os.environ.get(key) or default


def required(key: str) -> str:
    value = os.environ.get(key)
    if not value:
        raise ConfigError(f"{key} is not set; run this from the repository after `make setup`, which creates .env")
    return value


def admin_key() -> str:
    key = required("SUPERSTORE_ADMIN_KEY")
    if key in KNOWN_KEYS or len(key) < 16:
        raise ConfigError("SUPERSTORE_ADMIN_KEY is public or too short; delete its line in .env and run `make setup`")
    return key


def ca_file() -> str:
    return env("SUPERSTORE_CA", "certs/ca.crt")


def meta_dsn() -> str:
    """The password goes to libpq on the side, so that it is never part of a
    DSN that ends up in a log."""
    if password := os.environ.get("SUPERSTORE_DB_PASSWORD"):
        os.environ.setdefault("PGPASSWORD", password)
    return os.environ.get("SUPERSTORE_META_DSN") or LOCAL_META_DSN.format(ca=ca_file())


def s3_config(bucket: str | None = None) -> S3Config:
    endpoint = env("SUPERSTORE_S3_ENDPOINT", "https://localhost:8333")
    ca = ca_file()
    return S3Config(endpoint=endpoint, access_key=env("SUPERSTORE_S3_ACCESS_KEY", "superstore"),
                    secret_key=required("SUPERSTORE_S3_SECRET_KEY"),
                    bucket=bucket or env("SUPERSTORE_S3_BUCKET", "superstore"),
                    # The local store's certificate is signed by our own CA; a
                    # real provider's is not, and has no such file next to it.
                    ca=ca if os.path.exists(ca) and _is_local(endpoint) else None)


def _is_local(endpoint: str) -> bool:
    host = endpoint.split("://", 1)[-1].split("/")[0].split(":")[0]
    return "." not in host or host == "127.0.0.1"
