"""Find the tables a query reads, using DuckDB's own parser."""

from __future__ import annotations

import json
from typing import Any

import duckdb


class QueryRejected(ValueError):
    pass


def parse_refs(conn: duckdb.DuckDBPyConnection, query: str) -> list[str]:
    """Return the sorted warehouse tables a query reads.

    Uses json_serialize_sql (DuckDB's real parser, not regexes), so CTEs,
    subqueries and joins are all seen correctly. Also enforces the read-only
    surface:

    - exactly one statement, and it must be a SELECT;
    - no table functions (read_parquet, read_csv, ...), so users cannot reach
      files directly and get around the catalog (and, later, ACLs);
    - no schema- or catalog-qualified names (keeps system catalogs out);
    - no AT (...) clauses; versions are pinned through the API instead.
    """
    raw = conn.execute("SELECT json_serialize_sql(?::VARCHAR)::VARCHAR", [query]).fetchone()[0]
    doc = json.loads(raw)
    if doc.get("error"):
        if doc.get("error_type") == "not implemented":
            raise QueryRejected("only SELECT queries are allowed")
        raise QueryRejected(f"{doc.get('error_type')}: {doc.get('error_message')}")
    stmts = doc.get("statements", [])
    if len(stmts) != 1:
        raise QueryRejected(f"expected exactly one statement, got {len(stmts)}")

    tables: set[str] = set()
    ctes: set[str] = set()

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            kind = node.get("type")
            if kind == "BASE_TABLE":
                if node.get("schema_name"):
                    raise QueryRejected(f"schema-qualified names are not allowed ({node['schema_name']})")
                if node.get("catalog_name"):
                    raise QueryRejected(f"catalog-qualified names are not allowed ({node['catalog_name']})")
                if node.get("at_clause") is not None:
                    raise QueryRejected("AT clauses are not supported; pin versions with the versions field")
                if node.get("table_name"):
                    tables.add(node["table_name"])
            elif kind == "TABLE_FUNCTION":
                raise QueryRejected("table functions are not allowed; query tables by name")
            cte_map = node.get("cte_map")
            if isinstance(cte_map, dict):
                for entry in cte_map.get("map", []):
                    if isinstance(entry, dict) and isinstance(entry.get("key"), str):
                        ctes.add(entry["key"])
            for child in node.values():
                walk(child)
        elif isinstance(node, list):
            for child in node:
                walk(child)

    walk(stmts[0])
    return sorted(tables - ctes)
