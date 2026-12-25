"""Exceptions. Everything the client raises on purpose is a SuperstoreError,
except for bad arguments, which are ValueError or TypeError as usual."""

from __future__ import annotations

import httpx


class SuperstoreError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status  # HTTP status, or None if there was no answer


class BadRequest(SuperstoreError):
    """Invalid SQL, a row that does not fit the schema, a bad name, ..."""


class AuthError(SuperstoreError):
    """The API key is missing or wrong."""


class PermissionDenied(SuperstoreError):
    """The key is valid but may not do this."""


class NotFound(SuperstoreError):
    """No such table or table version."""


class Conflict(SuperstoreError):
    """The table is not in the state this needs: it got new rows during a
    replace, others still use it, a column already exists, ..."""


class TableExists(Conflict):
    """create_table on a name that is taken."""


class SchemaMismatch(TableExists):
    """create_table(if_not_exists=True), but the table has other columns."""


class VersionExpired(SuperstoreError):
    """The pinned version is too old; its files were already deleted."""


class Unavailable(SuperstoreError):
    """No usable answer after all retries. An append may still have been
    committed; repeat it with the same idempotency key to find out safely."""


class RateLimited(SuperstoreError):
    """Still over a rate limit after all retries. Nothing was stored."""


_BY_STATUS = {400: BadRequest, 401: AuthError, 403: PermissionDenied, 404: NotFound, 409: Conflict,
              410: VersionExpired, 413: BadRequest, 422: BadRequest, 429: RateLimited}


def from_response(r: httpx.Response) -> SuperstoreError:
    try:
        detail = r.json()["detail"]
    except (ValueError, KeyError, TypeError):
        detail = r.text or r.reason_phrase
    if isinstance(detail, list):  # request validation errors: one entry per field
        detail = "; ".join(f"{'.'.join(str(p) for p in d.get('loc', ()))}: {d.get('msg')}" for d in detail)
    cls = _BY_STATUS.get(r.status_code, Unavailable if r.status_code >= 500 else SuperstoreError)
    return cls(str(detail), r.status_code)
