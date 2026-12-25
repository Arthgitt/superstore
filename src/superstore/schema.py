"""Table schemas, and turning loosely typed JSON rows into typed columns."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa

# Column type -> (DuckDB SQL type, Arrow type)
TYPES: dict[str, tuple[str, pa.DataType]] = {
    "int64": ("BIGINT", pa.int64()),
    "float64": ("DOUBLE", pa.float64()),
    "string": ("VARCHAR", pa.string()),
    "bool": ("BOOLEAN", pa.bool_()),
    "timestamp": ("TIMESTAMP", pa.timestamp("us")),
}

_IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


class SchemaError(ValueError):
    """A schema or a row does not satisfy the rules."""


def valid_ident(s: str) -> bool:
    """Table and column names are plain lower-case identifiers, so they can be
    placed in SQL without quoting surprises."""
    return isinstance(s, str) and bool(_IDENT.match(s))


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    since: int = 0  # the table version that added it; 0 = there from the start

    def to_dict(self) -> dict[str, str]:
        return {"name": self.name, "type": self.type}


@dataclass(frozen=True)
class Schema:
    columns: tuple[Column, ...] = field(default_factory=tuple)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Schema":
        return cls(tuple(Column(c["name"], c["type"], c.get("since", 0)) for c in d["columns"]))

    def to_dict(self) -> dict[str, Any]:
        return {"columns": [c.to_dict() for c in self.columns]}

    def to_storage(self) -> dict[str, Any]:
        """Like to_dict, with what the metadata store needs on top."""
        return {"columns": [c.to_dict() | ({"since": c.since} if c.since else {}) for c in self.columns]}

    def at(self, version: int) -> "Schema":
        """The columns the table had at a version."""
        return Schema(tuple(c for c in self.columns if c.since <= version))

    @property
    def evolved(self) -> bool:
        """Whether columns were added, so that older files may lack some."""
        return any(c.since for c in self.columns)

    def conform(self, t: pa.Table) -> pa.Table:
        """A file's rows with exactly these columns. Columns the file is older
        than become NULL. An unknown column is an error, never dropped."""
        unknown = set(t.column_names) - {c.name for c in self.columns}
        if unknown:
            raise SchemaError(f"a data file has columns the schema lacks: {sorted(unknown)}")
        want = self.arrow_schema()
        have = set(t.column_names)
        return pa.table({f.name: t[f.name] if f.name in have else pa.nulls(t.num_rows, f.type) for f in want},
                        schema=want)

    def validate(self) -> None:
        if not self.columns:
            raise SchemaError("schema needs at least one column")
        seen: set[str] = set()
        for c in self.columns:
            if not valid_ident(c.name):
                raise SchemaError(f"invalid column name {c.name!r} (want [a-z_][a-z0-9_]*)")
            if c.name in seen:
                raise SchemaError(f"duplicate column {c.name!r}")
            seen.add(c.name)
            if c.type not in TYPES:
                raise SchemaError(f"column {c.name!r}: unknown type {c.type!r}")

    def arrow_schema(self) -> pa.Schema:
        return pa.schema([pa.field(c.name, TYPES[c.type][1]) for c in self.columns])

    def to_arrow(self, rows: list[dict[str, Any]]) -> pa.Table:
        """Validate and convert JSON rows into an Arrow table in schema order.

        Unknown columns are rejected so that a typo never silently becomes a
        NULL. Missing columns are NULL.
        """
        known = {c.name for c in self.columns}
        cols: dict[str, list[Any]] = {c.name: [] for c in self.columns}
        for i, row in enumerate(rows):
            if not isinstance(row, dict):
                raise SchemaError(f"row {i}: expected an object")
            extra = row.keys() - known
            if extra:
                raise SchemaError(f"row {i}: unknown column {sorted(extra)[0]!r}")
            for c in self.columns:
                try:
                    cols[c.name].append(coerce(c.type, row.get(c.name)))
                except SchemaError as e:
                    raise SchemaError(f"row {i}, column {c.name!r}: {e}") from None
        return pa.table(
            {c.name: pa.array(cols[c.name], type=TYPES[c.type][1]) for c in self.columns},
            schema=self.arrow_schema(),
        )

    def select_empty(self) -> str:
        """A DuckDB SELECT that yields zero rows with this schema's columns.
        Used to expose a table that has no data files yet."""
        parts = [f'NULL::{TYPES[c.type][0]} AS "{c.name}"' for c in self.columns]
        return "SELECT " + ", ".join(parts) + " WHERE false"


def coerce(t: str, v: Any) -> Any:
    if v is None:
        return None
    # bool is a subclass of int in Python; never accept it as a number.
    if t == "int64":
        if isinstance(v, int) and not isinstance(v, bool):
            if not -(2**63) <= v < 2**63:
                raise SchemaError(f"out of int64 range: {v}")
            return v
        if isinstance(v, float) and not isinstance(v, bool) and v.is_integer():
            return int(v)
        raise SchemaError(f"not an integer: {v!r}")
    if t == "float64":
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            f = float(v)
            if math.isnan(f) or math.isinf(f):
                raise SchemaError("NaN and infinity are not allowed")
            return f
        raise SchemaError(f"not a number: {v!r}")
    if t == "string":
        if isinstance(v, str):
            return v
        raise SchemaError(f"not a string: {v!r}")
    if t == "bool":
        if isinstance(v, bool):
            return v
        raise SchemaError(f"not a boolean: {v!r}")
    if t == "timestamp":
        if isinstance(v, str):
            try:
                ts = datetime.fromisoformat(v.replace("Z", "+00:00"))
            except ValueError:
                raise SchemaError(f"timestamp must be ISO 8601 / RFC 3339: {v!r}") from None
            if ts.tzinfo is None:
                raise SchemaError(f"timestamp needs a time zone (e.g. Z): {v!r}")
            return ts.astimezone(timezone.utc).replace(tzinfo=None)
        raise SchemaError(f"not a timestamp string: {v!r}")
    raise SchemaError(f"unknown type {t!r}")
