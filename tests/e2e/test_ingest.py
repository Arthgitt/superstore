"""Streaming ingest end to end: a feed sends batches at a steady rate while
the compactor runs in the background. See conftest.py."""

from __future__ import annotations

import itertools
import time

import httpx

from conftest import ADMIN_KEY
from superstore.ingest import IngestConfig, Ingester


def config(stack, **kw) -> IngestConfig:
    tag = time.time_ns()
    return IngestConfig(write_url=stack.write, read_url=stack.read, api_key=ADMIN_KEY,
                        trades_table=f"live_trades_{tag}", quotes_table=f"live_quotes_{tag}",
                        producer=f"feed-{tag}", **kw)


def test_stream_is_visible_within_a_second(stack):
    thread, stop = stack.compactor().run_in_thread(interval=0.05)
    try:
        cfg = config(stack, duration=4, rate=5, trade_rows=50, quote_rows=200)
        report = Ingester(cfg).run()
    finally:
        stop.set()
        thread.join()

    assert report.batches == 40 and report.not_visible == 0
    assert report.visible_latency["p95_ms"] < 1000, report.pretty()
    assert stack.count(cfg.trades_table)[0] == 20 * 50
    n = stack.query(f"SELECT count(*), count(DISTINCT trade_id) FROM {cfg.trades_table}").json()["rows"][0]
    assert n == [1000, 1000]  # no duplicate trades


class DropEveryThirdAck(httpx.BaseTransport):
    """Delivers every request, but for every third append throws the
    response away and reports a timeout, as if the network dropped the ack.
    The client must retry, and the retry must not add the rows twice."""

    def __init__(self):
        self.inner = httpx.HTTPTransport()
        self.counter = itertools.count(1)
        self.dropped = 0

    def handle_request(self, request):
        response = self.inner.handle_request(request)
        if request.url.path.endswith("/append") and next(self.counter) % 3 == 0:
            response.read()
            response.close()
            self.dropped += 1
            raise httpx.ReadTimeout("ack lost", request=request)
        return response


def test_lost_acks_are_retried_without_duplicates(stack):
    flaky = DropEveryThirdAck()
    cfg = config(stack, duration=2, rate=5, trade_rows=20, quote_rows=20)
    thread, stop = stack.compactor().run_in_thread(interval=0.05)
    try:
        report = Ingester(cfg, transport=flaky).run()
    finally:
        stop.set()
        thread.join()

    assert flaky.dropped >= 5 and report.retries == flaky.dropped
    assert report.not_visible == 0
    for table in (cfg.trades_table, cfg.quotes_table):
        assert stack.query(f"SELECT count(*) FROM {table}").json()["rows"] == [[10 * 20]], table
    ids = stack.query(f"SELECT count(*), count(DISTINCT trade_id) FROM {cfg.trades_table}").json()["rows"][0]
    assert ids[0] == ids[1] == 200
