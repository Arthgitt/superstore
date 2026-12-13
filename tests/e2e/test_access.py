"""Access control and read usage logging, end to end. See conftest.py."""

from __future__ import annotations

import httpx

from conftest import ADMIN_KEY


def grant(stack, table, principal, privilege, key=ADMIN_KEY):
    return httpx.post(f"{stack.write}/v1/tables/{table}/grants", headers=stack.auth(key),
                      json={"principal": principal, "privilege": privilege})


def test_requests_need_a_valid_key(stack):
    assert httpx.post(f"{stack.read}/v1/query", json={"sql": "SELECT 1"}).status_code == 401
    assert stack.query("SELECT 1", api_key="sk_wrong").status_code == 401
    assert httpx.post(f"{stack.write}/v1/tables", json={"name": "x", "columns": []}).status_code == 401
    assert stack.query("SELECT 1").status_code == 200


def test_owner_grants_and_revokes(stack):
    alice, alice_key = stack.new_principal("alice")
    bob, bob_key = stack.new_principal("bob")
    table = stack.new_table(key=alice_key)
    stack.append(table, "k1", 3, 1, api_key=alice_key, wait_visible=0)
    stack.compactor().compact_table(stack.table_id(table))

    # Owner reads; bob cannot read, write or see the table.
    assert stack.query(f"SELECT count(*) FROM {table}", api_key=alice_key).json()["rows"] == [[3]]
    r = stack.query(f"SELECT count(*) FROM {table}", api_key=bob_key)
    assert r.status_code == 403 and "read" in r.text
    r = httpx.post(f"{stack.write}/v1/tables/{table}/append", headers=stack.auth(bob_key),
                   json={"rows": [{"qty": 1}]})
    assert r.status_code == 403
    listed = httpx.get(f"{stack.read}/v1/tables", headers=stack.auth(bob_key)).json()["tables"]
    assert table not in {t["name"] for t in listed}

    # Bob cannot grant himself access; the owner can.
    assert grant(stack, table, bob, "read", key=bob_key).status_code == 403
    assert grant(stack, table, bob, "read", key=alice_key).status_code == 201
    assert stack.query(f"SELECT count(*) FROM {table}", api_key=bob_key).status_code == 200
    listed = httpx.get(f"{stack.read}/v1/tables", headers=stack.auth(bob_key)).json()["tables"]
    assert table in {t["name"] for t in listed}
    # Read does not imply write.
    r = httpx.post(f"{stack.write}/v1/tables/{table}/append", headers=stack.auth(bob_key),
                   json={"rows": [{"qty": 1}]})
    assert r.status_code == 403

    # Revocation takes effect on the next query.
    r = httpx.delete(f"{stack.write}/v1/tables/{table}/grants/{bob}/read", headers=stack.auth(alice_key))
    assert r.status_code == 200
    assert stack.query(f"SELECT count(*) FROM {table}", api_key=bob_key).status_code == 403


def test_one_unreadable_table_blocks_the_whole_query(stack):
    carol, carol_key = stack.new_principal("carol")
    mine = stack.new_table(key=carol_key)
    theirs = stack.new_table()  # owned by admin
    r = stack.query(f"SELECT * FROM {mine} JOIN {theirs} USING (batch)", api_key=carol_key)
    assert r.status_code == 403 and theirs in r.text


def test_usage_log_records_columns_and_denials(stack):
    dave, dave_key = stack.new_principal("dave")
    erin, erin_key = stack.new_principal("erin")
    table = stack.new_table()
    stack.append(table, "k1", 4, 5)
    stack.compactor().compact_table(stack.table_id(table))
    grant(stack, table, dave, "read")

    r = stack.query(f"SELECT batch FROM {table} WHERE qty > 1", api_key=dave_key)
    assert r.status_code == 200
    assert r.json()["columns_read"] == {table: ["batch", "qty"]}  # the filter column counts
    stack.query(f"SELECT count(*) FROM {table}", api_key=dave_key)
    assert stack.query(f"SELECT * FROM {table}", api_key=erin_key).status_code == 403
    stack.flush_usage()

    reads = httpx.get(f"{stack.read}/v1/usage", params={"table": table},
                      headers=stack.auth()).json()["reads"]
    assert len(reads) == 3
    by_who = {(x["principal"], x["allowed"]): x for x in reads}
    assert by_who[(erin, False)]["columns"] == []
    assert any(x["columns"] == ["batch", "qty"] and x["version"] == 1 and x["rows_returned"] == 4
               for x in reads if x["principal"] == dave)

    # Non-admins see only their own reads.
    own = httpx.get(f"{stack.read}/v1/usage", headers=stack.auth(dave_key)).json()["reads"]
    assert {x["principal"] for x in own} == {dave}
    assert httpx.get(f"{stack.read}/v1/usage", params={"principal": erin},
                     headers=stack.auth(dave_key)).status_code == 403


def test_who_reads_this_table_report(stack):
    fran, fran_key = stack.new_principal("fran")
    gus, gus_key = stack.new_principal("gus")
    table = stack.new_table()
    stack.append(table, "k1", 2, 1)
    stack.compactor().compact_table(stack.table_id(table))
    for p in (fran, gus):
        grant(stack, table, p, "read")

    stack.query(f"SELECT batch, qty FROM {table}", api_key=fran_key)
    stack.query(f"SELECT sum(qty) FROM {table}", api_key=fran_key)
    stack.query(f"SELECT batch FROM {table}", api_key=gus_key)
    stack.flush_usage()

    rep = httpx.get(f"{stack.read}/v1/tables/{table}/readers", headers=stack.auth()).json()
    assert [(r["principal"], r["queries"]) for r in rep["readers"]] == [(fran, 2), (gus, 1)]
    cols = {c["column"]: c for c in rep["columns"]}
    assert cols["qty"]["queries"] == 2 and cols["qty"]["readers"] == [fran]
    assert cols["batch"]["readers"] == sorted([fran, gus])
    assert sorted(rep["unused_columns"]) == ["px", "ts"]  # candidates to drop

    # Only the owner or an admin may see who reads a table.
    assert httpx.get(f"{stack.read}/v1/tables/{table}/readers", headers=stack.auth(fran_key)).status_code == 403


def test_bad_column_is_a_client_error(stack):
    table = stack.new_table()
    r = stack.query(f"SELECT no_such_column FROM {table}")
    assert r.status_code == 400 and "no_such_column" in r.text
