from superstore.ingest import percentile, summarize
from superstore.marketdata import Market


def test_market_is_reproducible():
    a, b = Market(seed=1), Market(seed=1)
    ta, tb = a.trades(50), b.trades(50)
    assert [(t["sym"], t["px"], t["qty"]) for t in ta] == [(t["sym"], t["px"], t["qty"]) for t in tb]
    assert [t["trade_id"] for t in ta] == list(range(1, 51))
    assert [t["trade_id"] for t in a.trades(2)] == [51, 52]  # ids keep increasing


def test_quotes_are_sane():
    for q in Market(seed=3).quotes(500):
        assert 0 < q["bid"] < q["ask"]
        assert q["bid_sz"] % 100 == 0 and q["ask_sz"] > 0


def test_trades_print_at_the_touch():
    for t in Market(seed=4).trades(200):
        assert t["side"] in ("buy", "sell") and t["qty"] >= 1 and t["px"] > 0


def test_percentiles():
    xs = list(range(1, 101))
    assert percentile(xs, 50) == 50.5
    assert percentile(xs, 99) == 99.01
    assert percentile([], 50) is None
    s = summarize([10.0, 20.0, 30.0])
    assert s["n"] == 3 and s["p50_ms"] == 20.0 and s["max_ms"] == 30.0
