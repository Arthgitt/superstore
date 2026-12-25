# superstore-client

Python client for Superstore-lite. It only needs `httpx`, not the server's dependencies.

```bash
pip install ./client              # from the repository root
pip install "./client[pandas]"    # adds to_pandas()
```

## Quick start

Start the stack with `make up`, and use the admin key that `make key` prints:

```python
from datetime import datetime, timezone
from superstore_client import Superstore

with Superstore(api_key="sk_...") as db:
    db.create_table("runs", {"ts": datetime, "agent": str, "score": float}, if_not_exists=True)

    db.append("runs", [
        {"ts": datetime.now(timezone.utc), "agent": "planner", "score": 0.9},
        {"ts": datetime.now(timezone.utc), "agent": "coder", "score": 0.7},
    ], wait=5)

    for row in db.query("SELECT agent, avg(score) AS score FROM runs GROUP BY agent"):
        print(row["agent"], row["score"])
```

Settings can also come from the environment: `SUPERSTORE_API_KEY`, `SUPERSTORE_WRITE_URL` (default `http://localhost:7001`) and `SUPERSTORE_READ_URL` (default `http://localhost:7002`).

## Writing

`append` stores its rows as one batch, all or nothing. When it returns, the rows are committed, but queries see them only after the compactor has published them, usually well under a second later. `wait=5` waits up to 5 seconds for that; check `visible` on the result.

Failed requests are retried, and every batch carries an idempotency key, so a retry never stores rows twice. To get the same guarantee when your whole program runs again, pass your own key:

```python
db.append("runs", rows, idempotency_key="import-2026-12-23")
```

Every append is a file and a commit, so do not append rows one by one. Use a writer:

```python
with db.writer("runs", batch_rows=1000) as w:
    for event in events:
        w.write(event)
```

It sends a batch when it is full, on `w.flush()` and at the end of the `with` block. Rows still in its buffer are lost if the process dies.

Column types are `int`, `float`, `str`, `bool` and `datetime`. Datetimes need a time zone and come back in UTC. NaN and infinity are not accepted; use `None`.

## Querying

Queries are single `SELECT` statements in DuckDB's SQL. Pass values as parameters:

```python
db.query("SELECT * FROM runs WHERE agent = ? AND score > ?", ["planner", 0.5])
db.query("SELECT * FROM runs WHERE agent = $name", {"name": "planner"})
```

On the result:

| | |
| --- | --- |
| `for row in result` | rows as dicts |
| `result.rows`, `result.columns` | rows as tuples, and the column names |
| `result.scalar()` | the single value of a query like `SELECT count(*) ...` |
| `result.to_pandas()` | a DataFrame |
| `result.versions` | the version each table was read at |

Pass `versions` back to read the same data again later: `db.query(sql, versions=result.versions)`. Old versions expire once their files have been merged away, and then raise `VersionExpired`.

One answer holds at most 10,000 rows. If a result had to be cut, you get a `TruncatedResult` warning.

## Errors

All are subclasses of `SuperstoreError`: `BadRequest`, `AuthError`, `PermissionDenied`, `NotFound`, `TableExists`, `SchemaMismatch`, `VersionExpired`, `RateLimited` (too many requests, also after waiting and retrying) and `Unavailable` (no answer after all retries).
