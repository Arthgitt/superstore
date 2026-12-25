"""Principals, API keys and per-table grants.

Every request carries `Authorization: Bearer <api key>`. Keys are stored only
as SHA-256 hashes. A principal can hold `read` and `write` on a table; the
table's owner (its creator) and admins can grant and revoke. Admins can do
everything.

Because readers never touch files directly (see read_api), these checks
cannot be bypassed: the gateway is the only way to read a table.
"""

from __future__ import annotations

import hashlib
import secrets
import threading
import time
from dataclasses import dataclass

from fastapi import Header, HTTPException, Request

from .limits import RateLimiter, too_many
from .meta import AlreadyExists, MetaStore, Table, log_event

PRIVILEGES = ("read", "write")
MAX_CACHED_KEYS = 10_000

ACL_DDL = """
CREATE TABLE IF NOT EXISTS principals (
    name       STRING      PRIMARY KEY,
    key_hash   STRING      NOT NULL UNIQUE,
    is_admin   BOOL        NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS grants (
    table_id   INT8        NOT NULL REFERENCES tables (id),
    principal  STRING      NOT NULL REFERENCES principals (name),
    privilege  STRING      NOT NULL CHECK (privilege IN ('read', 'write')),
    granted_by STRING      NOT NULL,
    granted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (table_id, principal, privilege),
    INDEX grants_by_principal (principal)
);
"""


def hash_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def new_key() -> str:
    return "sk_" + secrets.token_urlsafe(24)


@dataclass(frozen=True)
class Principal:
    name: str
    is_admin: bool = False


class AccessStore:
    def __init__(self, meta: MetaStore, cache_ttl: float = 5.0):
        self.meta = meta
        self._cache: dict[str, tuple[float, Principal | None]] = {}
        self._lock = threading.Lock()
        self._ttl = cache_ttl

    # ---- principals -------------------------------------------------------

    def ensure_admin(self, name: str, key: str) -> None:
        """Create or update the bootstrap admin (used by `superstore migrate`)."""
        self.meta.run_tx(lambda cur: cur.execute(
            "UPSERT INTO principals (name, key_hash, is_admin) VALUES (%s, %s, true)", (name, hash_key(key))))

    def create_principal(self, name: str, is_admin: bool = False) -> str:
        """Create a principal and return its API key. The key is shown once."""
        key = new_key()

        def tx(cur) -> str | None:
            cur.execute("INSERT INTO principals (name, key_hash, is_admin) VALUES (%s, %s, %s) "
                        "ON CONFLICT (name) DO NOTHING", (name, hash_key(key), is_admin))
            cur.execute("SELECT key_hash FROM principals WHERE name = %s", (name,))
            return cur.fetchone()["key_hash"]

        if self.meta.run_tx(tx) != hash_key(key):
            raise AlreadyExists(f"principal {name!r} already exists")
        return key

    def principal_exists(self, name: str) -> bool:
        return self.meta._read("SELECT 1 AS x FROM principals WHERE name = %s", (name,), one=True) is not None

    def authenticate(self, key: str) -> Principal | None:
        """Look up a key, with a short in-process cache so most requests skip
        a metadata round trip. Revoking a key takes effect within the TTL."""
        h = hash_key(key)
        now = time.monotonic()
        with self._lock:
            hit = self._cache.get(h)
            if hit and hit[0] > now:
                return hit[1]
        row = self.meta._read("SELECT name, is_admin FROM principals WHERE key_hash = %s", (h,), one=True)
        p = Principal(row["name"], row["is_admin"]) if row else None
        with self._lock:
            if len(self._cache) >= MAX_CACHED_KEYS:  # someone is guessing keys
                self._cache.clear()
            self._cache[h] = (now + self._ttl, p)
        return p

    def is_known(self, key: str) -> bool:
        """Whether a key was valid moments ago, without asking the metadata
        store. Keeps users working who share an address with an attacker."""
        with self._lock:
            hit = self._cache.get(hash_key(key))
        return hit is not None and hit[1] is not None

    # ---- grants -----------------------------------------------------------

    def privileges(self, p: Principal, table_ids: list[int]) -> dict[int, set[str]]:
        """Privileges p holds on each table. Not cached: a revoke is immediate."""
        if not table_ids:
            return {}
        if p.is_admin:
            return {t: set(PRIVILEGES) for t in table_ids}
        rows = self.meta._read("SELECT table_id, privilege FROM grants WHERE principal = %s AND table_id = ANY(%s)",
                               (p.name, table_ids))
        out: dict[int, set[str]] = {t: set() for t in table_ids}
        for r in rows:
            out[r["table_id"]].add(r["privilege"])
        return out

    def readable_table_ids(self, p: Principal) -> set[int] | None:
        """Ids of tables p can read; None means all (admin)."""
        if p.is_admin:
            return None
        rows = self.meta._read("SELECT table_id FROM grants WHERE principal = %s AND privilege = 'read'", (p.name,))
        return {r["table_id"] for r in rows}

    def require(self, p: Principal, table: Table, privilege: str) -> None:
        if privilege not in self.privileges(p, [table.id])[table.id]:
            raise HTTPException(403, f"{p.name} does not have {privilege} on table {table.name!r}")

    def require_owner(self, p: Principal, table: Table) -> None:
        if not (p.is_admin or table.owner == p.name):
            raise HTTPException(403, f"only the owner of {table.name!r} or an admin can do this")

    def grant(self, table: Table, principal: str, privilege: str, by: str) -> None:
        def tx(cur) -> None:
            cur.execute("INSERT INTO grants (table_id, principal, privilege, granted_by) VALUES (%s, %s, %s, %s) "
                        "ON CONFLICT DO NOTHING", (table.id, principal, privilege, by))
            if cur.rowcount:
                log_event(cur, table.id, table.name, by, "grant", principal=principal, privilege=privilege)

        self.meta.run_tx(tx)

    def revoke(self, table: Table, principal: str, privilege: str, by: str | None = None) -> bool:
        revoked = False

        def tx(cur) -> bool:
            nonlocal revoked
            cur.execute("DELETE FROM grants WHERE table_id = %s AND principal = %s AND privilege = %s",
                        (table.id, principal, privilege))
            if cur.rowcount == 0:
                return revoked  # by an earlier try whose answer got lost
            revoked = True
            log_event(cur, table.id, table.name, by, "revoke", principal=principal, privilege=privilege)
            return True

        return self.meta.run_tx(tx)

    def list_grants(self, table: Table) -> list[dict]:
        rows = self.meta._read("""SELECT principal, privilege, granted_by, granted_at FROM grants
                                  WHERE table_id = %s ORDER BY principal, privilege""", (table.id,))
        for r in rows:
            r["granted_at"] = r["granted_at"].isoformat()
        return rows


def auth_dependency(access: AccessStore, rate: float = 0, bad_key_rate: float = 0):
    """A FastAPI dependency that turns the Authorization header into a
    Principal, and holds each to `rate` requests per second. An address that
    keeps sending wrong keys is refused before the key is even looked up."""
    requests, bad_keys = RateLimiter(rate), RateLimiter(bad_key_rate)

    def current_principal(request: Request, authorization: str | None = Header(default=None)) -> Principal:
        address = request.client.host if request.client else ""
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(401, "missing API key (Authorization: Bearer <key>)",
                                headers={"WWW-Authenticate": "Bearer"})
        key = authorization[7:].strip()
        if (wait := bad_keys.take(address, tokens=0)) and not access.is_known(key):
            raise too_many("too many requests with an invalid API key", wait)
        p = access.authenticate(key)
        if p is None:
            bad_keys.take(address)
            raise HTTPException(401, "invalid API key", headers={"WWW-Authenticate": "Bearer"})
        if wait := requests.take(p.name):
            raise too_many(f"{p.name} sent more than {rate:g} requests per second", wait)
        return p

    return current_principal
