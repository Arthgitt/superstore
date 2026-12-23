"""Query results."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any


class TruncatedResult(UserWarning):
    """The query had more rows than the server returns in one answer."""


def _parse_timestamp(v: str) -> datetime:
    # Superstore stores timestamps in UTC and sends them without an offset.
    ts = datetime.fromisoformat(v)
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts


def _parser(sql_type: str):
    if sql_type.startswith("TIMESTAMP") and not sql_type.endswith("]"):
        return _parse_timestamp
    return date.fromisoformat if sql_type == "DATE" else None


@dataclass(frozen=True)
class QueryResult:
    """Rows of a query. Iterating yields one dict per row; `rows` has the same
    rows as tuples, which also keeps columns that share a name apart."""

    columns: list[str]
    types: list[str]  # DuckDB type names
    rows: list[tuple]
    truncated: bool  # True if the query had more rows than these
    versions: dict[str, int]  # the version each table was read at
    elapsed_ms: float  # time spent on the server

    @classmethod
    def from_json(cls, d: dict[str, Any]) -> QueryResult:
        parsers = [_parser(t) for t in d["types"]]
        rows = [tuple(p(v) if p and v is not None else v for p, v in zip(parsers, row)) for row in d["rows"]]
        return cls(d["columns"], d["types"], rows, d["truncated"], d["versions"], d["elapsed_ms"])

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return (dict(zip(self.columns, row)) for row in self.rows)

    def __len__(self) -> int:
        return len(self.rows)

    def scalar(self) -> Any:
        """The value of a one-row, one-column result, such as a count."""
        if len(self.rows) != 1 or len(self.columns) != 1:
            raise ValueError(f"scalar() needs a 1x1 result, got {len(self.rows)} rows x {len(self.columns)} columns")
        return self.rows[0][0]

    def to_pandas(self):
        """A pandas DataFrame (pip install 'superstore-client[pandas]')."""
        import pandas as pd

        return pd.DataFrame(self.rows, columns=self.columns)
