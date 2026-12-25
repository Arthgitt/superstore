"""Python client for Superstore-lite.

    from superstore_client import Superstore

    with Superstore(api_key="...") as db:
        db.create_table("runs", {"agent": str, "score": float}, if_not_exists=True)
        db.append("runs", [{"agent": "a1", "score": 0.9}], wait=5)
        for row in db.query("SELECT agent, avg(score) AS score FROM runs GROUP BY agent"):
            print(row["agent"], row["score"])
"""

from .client import AppendResult, Superstore
from .errors import (AuthError, BadRequest, Conflict, NotFound, PermissionDenied, RateLimited,
                     SchemaMismatch, SuperstoreError, TableExists, Unavailable, VersionExpired)
from .result import QueryResult, TruncatedResult
from .writer import BatchWriter

__all__ = [
    "AppendResult", "AuthError", "BadRequest", "BatchWriter", "Conflict", "NotFound", "PermissionDenied",
    "QueryResult", "RateLimited", "SchemaMismatch", "Superstore", "SuperstoreError", "TableExists", "TruncatedResult",
    "Unavailable", "VersionExpired",
]
