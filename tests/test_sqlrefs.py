import duckdb
import pytest

from superstore.sqlrefs import QueryRejected, parse_refs


@pytest.fixture(scope="module")
def conn():
    return duckdb.connect()


@pytest.mark.parametrize("sql,want", [
    ("select * from trades", ["trades"]),
    ("select t.sym from trades t join quotes q using (sym)", ["quotes", "trades"]),
    ("with recent as (select * from trades) select * from recent", ["trades"]),
    ("select * from trades where sym in (select sym from watchlist)", ["trades", "watchlist"]),
    ("select 1", []),
    ("select * from trades union all select * from trades_archive", ["trades", "trades_archive"]),
])
def test_refs(conn, sql, want):
    assert parse_refs(conn, sql) == want


@pytest.mark.parametrize("sql,msg", [
    ("insert into trades values (1)", "only SELECT"),
    ("select * from read_parquet('/etc/x')", "table functions"),
    ("select * from information_schema.tables", "schema-qualified"),
    ("select 1; select 2", "exactly one statement"),
    ("selec 1", "syntax"),
])
def test_rejected(conn, sql, msg):
    with pytest.raises(QueryRejected, match=f"(?i){msg}"):
        parse_refs(conn, sql)
