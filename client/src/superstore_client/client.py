"""The Superstore client."""

from __future__ import annotations

import itertools
import json
import os
import random
import time
import uuid
import warnings
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any
from urllib.parse import quote

import httpx

from .errors import Conflict, SchemaMismatch, TableExists, Unavailable, from_response
from .result import QueryResult, TruncatedResult
from .writer import BatchWriter

_PY_TYPES = {int: "int64", float: "float64", str: "string", bool: "bool", datetime: "timestamp"}


@dataclass(frozen=True)
class AppendResult:
    seq: int  # position of the batch in the table's order of appends
    rows: int
    # True if the server already had this idempotency key. That includes the
    # client's own retry after an answer got lost.
    duplicate: bool
    visible: bool  # True if queries can already see the rows


class Superstore:
    """A connection to Superstore. Safe to share between threads.

    Arguments left out come from SUPERSTORE_WRITE_URL, SUPERSTORE_READ_URL and
    SUPERSTORE_API_KEY; the URLs default to the local docker-compose stack.

    Requests that fail for a temporary reason (no connection, timeout, server
    error) are tried again up to `retries` times with growing pauses.
    """

    def __init__(self, api_key: str | None = None, *, write_url: str | None = None, read_url: str | None = None,
                 timeout: float = 30.0, retries: int = 4, transport: httpx.BaseTransport | None = None):
        api_key = api_key or os.environ.get("SUPERSTORE_API_KEY")
        if not api_key:
            raise ValueError("no API key: pass api_key or set SUPERSTORE_API_KEY")
        self._write = (write_url or os.environ.get("SUPERSTORE_WRITE_URL") or "http://localhost:7001").rstrip("/")
        self._read = (read_url or os.environ.get("SUPERSTORE_READ_URL") or "http://localhost:7002").rstrip("/")
        self._timeout, self._retries = timeout, retries
        self._http = httpx.Client(headers={"Authorization": f"Bearer {api_key}"}, timeout=timeout,
                                  transport=transport)

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Superstore:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # ---- tables -----------------------------------------------------------

    def create_table(self, name: str, columns: Mapping[str, str | type], *, if_not_exists: bool = False) -> None:
        """Create a table. You become its owner.

        columns maps names to types: int, float, str, bool and datetime, or
        the server's names "int64", "float64", "string", "bool", "timestamp".

        With if_not_exists, an existing table with the same columns is fine;
        one with different columns raises SchemaMismatch.
        """
        want = [{"name": c, "type": _type_name(t)} for c, t in columns.items()]
        try:
            # Repeating a create whose answer got lost would report the table
            # as taken, so without if_not_exists only failures to connect are retried.
            self._call("POST", f"{self._write}/v1/tables", {"name": name, "columns": want}, repeatable=if_not_exists)
        except Conflict as e:
            if not if_not_exists:
                raise TableExists(str(e), 409) from None
            have = self.table(name)["schema"]["columns"]
            if have != want:
                raise SchemaMismatch(f"table {name!r} exists with different columns: {_describe(have)}", 409) from None

    def add_columns(self, table: str, columns: Mapping[str, str | type], *, if_not_exists: bool = False) -> None:
        """Add columns to a table you own. Rows from before have NULL there.
        With if_not_exists, columns the table already has with the same type
        are left out."""
        self._call("POST", self._table_url(table, "/columns"),
                   {"columns": [{"name": c, "type": _type_name(t)} for c, t in columns.items()],
                    "if_not_exists": if_not_exists}, repeatable=if_not_exists)

    def tables(self, *, retired: bool = False) -> list[dict[str, Any]]:
        """The tables you can read, or the retired ones you can restore."""
        return self._call("GET", f"{self._read}/v1/tables{'?retired=true' if retired else ''}")["tables"]

    def table(self, name: str) -> dict[str, Any]:
        """One table's schema, owner and current version."""
        return self._call("GET", f"{self._read}/v1/tables/{quote(name, safe='')}")["table"]

    def writers(self, table: str, days: int = 30) -> dict[str, Any]:
        """Who appended to a table you own ("writers"), and everything else
        that was done to it ("events")."""
        return self._call("GET", f"{self._read}/v1/tables/{quote(table, safe='')}/writers?days={int(days)}")

    def readers(self, table: str, days: int = 30) -> dict[str, Any]:
        """Who reads a table you own, and which of its columns."""
        return self._call("GET", f"{self._read}/v1/tables/{quote(table, safe='')}/readers?days={int(days)}")

    def retire_table(self, table: str, *, force: bool = False) -> None:
        """Take a table you own out of use. Nobody can read or write it any
        more, but restore_table brings it back until the server deletes it,
        by default after 7 days. Raises Conflict if others used it in the
        last 30 days, unless force is set."""
        self._call("DELETE", self._table_url(table, "?force=true" if force else ""))

    def restore_table(self, table: str) -> None:
        """Bring a retired table back as it was."""
        self._call("POST", self._table_url(table, "/restore"))

    def purge_table(self, table: str) -> None:
        """Delete a retired table for good now. There is no way back."""
        self._call("POST", self._table_url(table, "/purge"), repeatable=False)

    # ---- writing ----------------------------------------------------------

    def append(self, table: str, rows: Iterable[Mapping[str, Any]], *, wait: float = 0,
               idempotency_key: str | None = None) -> AppendResult:
        """Append rows as one batch: either all of them are stored or none.

        When this returns, the rows are committed. Queries see them a moment
        later; wait=5 waits up to 5 seconds (at most 60) for that, and the
        result's `visible` says whether it happened.

        Each call gets its own idempotency key, so the client's retries never
        store the rows twice. Pass your own key (a run id, a file name) to
        make that hold when your program itself runs again.

        Columns missing from a row are NULL. datetimes need a time zone.
        """
        rows = [dict(r) for r in rows]
        if not rows:
            raise ValueError("append needs at least one row")
        if not 0 <= wait <= 60:
            raise ValueError("wait must be between 0 and 60 seconds")
        body = {"idempotency_key": idempotency_key or uuid.uuid4().hex, "rows": rows, "wait_visible": wait}
        d = self._call("POST", f"{self._write}/v1/tables/{quote(table, safe='')}/append", body,
                       timeout=self._timeout + wait)
        return AppendResult(d["seq"], d["rows"], d["duplicate"], d["visible"])

    def replace(self, table: str, rows: Iterable[Mapping[str, Any]], *, version: int | None = None,
                force: bool = False, allow_empty: bool = False, batch_rows: int = 20_000) -> int:
        """Replace everything in a table you own. Returns the new version.

        Queries see all of the old rows until the end and only the new ones
        after it, never a mix. If anything fails, the table stays as it was.
        rows can be a generator: it is sent in parts of batch_rows.

        If someone appends to the table meanwhile, Conflict is raised, unless
        force says to discard their rows. If you made the new rows from a
        query, pass the version it read as version, to include everything
        since then in that check.

        The old rows stay readable at their version for some days (7 by
        default), and rollback brings them back.
        """
        if batch_rows < 1:
            raise ValueError("batch_rows must be at least 1")
        url = self._table_url(table, "/replace")
        # First of all, so that appends count from before the rows are made.
        replace_id = self._call("POST", url, {"version": version})["replace_id"]
        rows, parts = iter(rows), 0
        while True:
            part = [dict(r) for r in itertools.islice(rows, batch_rows)]
            if not part and not parts and not allow_empty:
                raise ValueError("replace got no rows; pass allow_empty=True to empty the table")
            if not part:
                break
            self._call("PUT", f"{url}/{replace_id}/parts/{parts}", {"rows": part})
            parts += 1
        return self._call("POST", f"{url}/{replace_id}/commit", {"parts": parts, "force": force})["version"]

    def rollback(self, table: str, version: int) -> int:
        """Give a table you own the rows it had at an older version, for
        example after a wrong replace. Returns the new version."""
        return self._call("POST", self._table_url(table, "/rollback"), {"version": version}, repeatable=False)["version"]

    def writer(self, table: str, batch_rows: int = 1000) -> BatchWriter:
        """A BatchWriter, for rows that come one at a time:

            with db.writer("events") as w:
                for event in events:
                    w.write(event)
        """
        return BatchWriter(self, table, batch_rows)

    # ---- reading ----------------------------------------------------------

    def query(self, sql: str, params: Sequence[Any] | Mapping[str, Any] | None = None, *,
              versions: Mapping[str, int] | None = None, max_rows: int | None = None) -> QueryResult:
        """Run one SELECT (DuckDB SQL).

        Pass values through params instead of formatting them into the SQL:
        a list for `?`, or a dict for `$name`.

        versions pins tables to older versions, e.g. {"runs": 12}.

        The server returns at most 10,000 rows. If it had to cut the result
        short of what you asked for, a TruncatedResult warning is issued.
        """
        if isinstance(params, (str, bytes)):
            raise TypeError("params must be a list or a dict, not a string")
        body: dict[str, Any] = {"sql": sql}
        if params is not None:
            body["params"] = dict(params) if isinstance(params, Mapping) else list(params)
        if versions:
            body["versions"] = dict(versions)
        if max_rows is not None:
            if max_rows < 1:
                raise ValueError("max_rows must be at least 1")
            body["max_rows"] = max_rows
        res = QueryResult.from_json(self._call("POST", f"{self._read}/v1/query", body))
        if res.truncated and (max_rows is None or len(res) < max_rows):
            warnings.warn(f"only the first {len(res)} rows were returned; aggregate, or page with ORDER BY and LIMIT",
                          TruncatedResult, stacklevel=2)
        return res

    # ---- transport --------------------------------------------------------

    def _table_url(self, table: str, rest: str) -> str:
        return f"{self._write}/v1/tables/{quote(table, safe='')}{rest}"

    def _call(self, method: str, url: str, body: dict | None = None, *, repeatable: bool = True,
              timeout: float | None = None) -> Any:
        """Send a request, retrying temporary failures. repeatable=False means
        a second delivery is not harmless, so only failures to connect are retried."""
        content = None if body is None else json.dumps(body, default=_encode, allow_nan=False).encode()
        headers = {} if body is None else {"Content-Type": "application/json"}
        asked_to_wait = 0.0
        for attempt in range(self._retries + 1):
            if attempt:
                time.sleep(max(asked_to_wait, min(0.1 * 2 ** (attempt - 1), 2.0) * random.uniform(0.5, 1.0)))
                asked_to_wait = 0.0
            try:
                r = self._http.request(method, url, content=content, headers=headers,
                                       timeout=self._timeout if timeout is None else timeout)
            except httpx.TransportError as e:
                error = Unavailable(f"{method} {url}: {type(e).__name__}: {e}")
                error.__cause__ = e
                if not (repeatable or isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout))):
                    raise error
                continue
            if r.is_success:
                return r.json()
            error = from_response(r)
            if r.status_code == 429:  # over a rate limit: nothing was done, so any call can be repeated
                after = r.headers.get("Retry-After", "")
                asked_to_wait = min(float(after), 10.0) if after.isdigit() else 0.0
                continue
            if r.status_code < 500 or not repeatable:
                raise error
        raise error


def _type_name(t: str | type) -> str:
    if isinstance(t, str):
        return t
    try:
        return _PY_TYPES[t]
    except (KeyError, TypeError):
        raise TypeError(f"no column type for {t!r}; use int, float, str, bool or datetime") from None


def _describe(columns: list[dict[str, str]]) -> str:
    return ", ".join(f"{c['name']} {c['type']}" for c in columns)


def _encode(v: Any) -> Any:
    """Values json does not know."""
    if isinstance(v, datetime):
        if v.tzinfo is None:
            raise ValueError(f"datetime without a time zone: {v!r}; use datetime.now(timezone.utc) or similar")
        return v.astimezone(timezone.utc).isoformat()
    if isinstance(v, date):
        return v.isoformat()
    if hasattr(v, "item"):  # numpy scalars
        return v.item()
    raise TypeError(f"cannot send a {type(v).__name__}: {v!r}")
