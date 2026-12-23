"""The limits on running servers. See conftest.py."""

from __future__ import annotations

import httpx
import pytest

from conftest import _serve, batch
from superstore import read_api, write_api
from superstore.limits import Limits


@pytest.fixture
def small(stack, tmp_path):
    """Servers with tight limits, next to the normal ones."""
    limits = Limits(max_append_bytes=2000, write_rate=2, read_rate=50, bad_key_rate=1,
                    query_seconds=0.5, query_memory="200MB", query_temp_disk="1MB")
    w_url, w = _serve(write_api.create_app(stack.meta, stack.blobs, limits=limits))
    r_url, r = _serve(read_api.create_app(stack.meta, stack.blobs, str(tmp_path), limits))
    yield w_url, r_url
    w.should_exit = r.should_exit = True


def test_large_appends_are_refused(stack, small):
    table = stack.new_table()
    url = f"{small[0]}/v1/tables/{table}/append"
    assert httpx.post(url, json=batch("small", 3, 1), headers=stack.auth()).status_code == 200
    r = httpx.post(url, json=batch("big", 100, 1), headers=stack.auth())
    assert r.status_code == 413 and "smaller batches" in r.json()["detail"]
    assert stack.meta.get_table(table).last_seq == 1


def test_one_user_cannot_use_up_anothers_rate(stack, small):
    table = stack.new_table()
    _, key = stack.new_principal()
    url = f"{small[0]}/v1/tables/{table}/grants"
    with httpx.Client() as c:
        answers = [c.get(url, headers=stack.auth(key)) for _ in range(12)]
        assert {r.status_code for r in answers} == {403, 429}
        assert int(answers[-1].headers["Retry-After"]) >= 1
        assert c.get(url, headers=stack.auth()).status_code == 200


def test_guessing_keys_is_slowed_down_but_users_get_through(stack, small):
    url = f"{small[1]}/v1/whoami"
    with httpx.Client() as c:
        assert c.get(url, headers=stack.auth()).status_code == 200
        codes = [c.get(url, headers=stack.auth(f"guess-{i}")).status_code for i in range(10)]
        assert codes[:2] == [401, 401] and codes[-1] == 429
        assert c.get(url, headers=stack.auth()).status_code == 200  # same address, valid key


def test_runaway_queries_are_stopped(stack, small):
    table = stack.new_table()
    stack.append(table, "a", 5000, 1)
    stack.compactor().run_once()

    def query(sql: str) -> httpx.Response:
        return httpx.post(f"{small[1]}/v1/query", json={"sql": sql}, headers=stack.auth(), timeout=30)

    slow = query(f"SELECT sum(random() * a.qty) FROM {table} a, {table} b, {table} c")
    assert slow.status_code == 400 and "stopped after 0.5 seconds" in slow.json()["detail"], slow.text
    big = query(f"SELECT list(a.batch || b.batch || a.ts::VARCHAR) FROM {table} a, {table} b")
    assert big.status_code == 400, big.text  # out of time or out of memory, but the server lives
    assert query(f"SELECT count(*) FROM {table}").json()["rows"] == [[5000]]
