from datetime import datetime, timezone

import duckdb
import pytest

from superstore.lineage import Lineage
from superstore.meta import Table
from superstore.schema import Column, Schema

NOW = datetime.now(timezone.utc)
TRADES = Table(101, "trades", Schema((Column("ts", "timestamp"), Column("sym", "string"),
                                       Column("px", "float64"), Column("qty", "int64"))), 0, NOW)
QUOTES = Table(202, "quotes", Schema((Column("ts", "timestamp"), Column("sym", "string"),
                                       Column("bid", "float64"), Column("ask", "float64"))), 0, NOW)


@pytest.fixture()
def env(tmp_path):
    # Same lockdown as the gateway: writes and reads only inside the cache dir.
    db = duckdb.connect()
    db.execute(f"SET allowed_directories = ['{tmp_path}']")
    db.execute("SET enable_external_access = false")
    db.execute("SET lock_configuration = true")
    return db.cursor(), Lineage(str(tmp_path / "_shadow"))


@pytest.mark.parametrize("sql,tables,want", [
    ("SELECT * FROM trades", [TRADES], {"trades": ["px", "qty", "sym", "ts"]}),
    ("SELECT sym FROM trades WHERE px > 100 ORDER BY ts", [TRADES], {"trades": ["px", "sym", "ts"]}),
    ("SELECT count(*) FROM trades", [TRADES], {"trades": []}),
    # Shared column names (ts, sym) are still attributed to the right table.
    ("SELECT t.sym, t.px, q.bid FROM trades t JOIN quotes q USING (sym)", [TRADES, QUOTES],
     {"trades": ["px", "sym"], "quotes": ["bid", "sym"]}),
    ("WITH big AS (SELECT sym, qty FROM trades WHERE qty > 1000) SELECT sym FROM big", [TRADES],
     {"trades": ["qty", "sym"]}),
    ("SELECT (SELECT max(ask) FROM quotes) AS a, sum(qty) FROM trades", [TRADES, QUOTES],
     {"trades": ["qty"], "quotes": ["ask"]}),
])
def test_columns_read(env, sql, tables, want):
    conn, lineage = env
    assert lineage.columns_read(conn, sql, tables) == want


def test_shadow_views_are_dropped(env):
    conn, lineage = env
    lineage.columns_read(conn, "SELECT * FROM trades", [TRADES])
    with pytest.raises(duckdb.CatalogException):
        conn.execute("SELECT * FROM trades")
