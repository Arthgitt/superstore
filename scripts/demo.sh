#!/usr/bin/env bash
# Walks through the main features against a running stack (make up).
set -euo pipefail
W=${WRITE_API:-http://localhost:7001}
R=${READ_API:-http://localhost:7002}
T=demo_trades_$(date +%s)
ADMIN=${SUPERSTORE_ADMIN_KEY:-$(make -s -C "$(dirname "$0")/.." key)}
KEY=$ADMIN   # the key the helpers below send; switched to the analyst's later

jpost() { curl -sf -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" -XPOST "$@"; echo; }
jpost_any() { curl -s -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" -XPOST "$@"; echo; }
jget() { curl -sf -H "Authorization: Bearer $KEY" "$@"; echo; }
say() { printf '\n\033[1m# %s\033[0m\n' "$*"; }

say "Create table $T"
jpost "$W/v1/tables" -d @- <<EOF
{"name":"$T","columns":[
  {"name":"ts","type":"timestamp"},{"name":"sym","type":"string"},
  {"name":"px","type":"float64"},{"name":"qty","type":"int64"}]}
EOF

say "Append batch 1 and wait until the compactor makes it readable"
jpost "$W/v1/tables/$T/append" -d '{"idempotency_key":"batch-1","wait_visible":5,"rows":[
  {"ts":"2026-12-12T14:30:00Z","sym":"AAPL","px":201.50,"qty":100},
  {"ts":"2026-12-12T14:30:01Z","sym":"MSFT","px":450.25,"qty":50}]}'

say "Retry batch 1 with the same idempotency key (no new version, no double count)"
jpost "$W/v1/tables/$T/append" -d '{"idempotency_key":"batch-1","rows":[
  {"ts":"2026-12-12T14:30:00Z","sym":"AAPL","px":201.50,"qty":100},
  {"ts":"2026-12-12T14:30:01Z","sym":"MSFT","px":450.25,"qty":50}]}'

V1=$(curl -sf -H "Authorization: Bearer $KEY" "$R/v1/tables/$T" | python3 -c 'import json,sys; print(json.load(sys.stdin)["table"]["current_version"])')

say "Append batch 2 without waiting: committed (has a seq) but maybe not visible yet"
jpost "$W/v1/tables/$T/append" -d '{"idempotency_key":"batch-2","rows":[
  {"ts":"2026-12-12T14:31:00Z","sym":"AAPL","px":202.00,"qty":10}]}'

sleep 1
say "SQL at the latest version"
jpost "$R/v1/query" -d "{\"sql\":\"SELECT sym, sum(qty) AS qty, round(avg(px), 2) AS avg_px FROM $T GROUP BY sym ORDER BY sym\"}"

say "Same SQL pinned to version $V1 (before batch 2)"
jpost "$R/v1/query" -d "{\"sql\":\"SELECT sym, sum(qty) AS qty FROM $T GROUP BY sym ORDER BY sym\",\"versions\":{\"$T\":$V1}}"

say "Version history"
jget "$R/v1/tables/$T"

say "Add a column; the rows from before have NULL there"
jpost "$W/v1/tables/$T/columns" -d '{"columns":[{"name":"venue","type":"string"}]}'
jpost "$R/v1/query" -d "{\"sql\":\"SELECT sym, qty, venue FROM $T ORDER BY ts\"}"

say "Replace the whole table in one step: begin, send the parts, commit"
ID=$(jpost "$W/v1/tables/$T/replace" -d '{}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["replace_id"])')
jpost "$W/v1/tables/$T/replace/$ID/parts/0" -XPUT -d '{"rows":[
  {"ts":"2026-12-12T14:30:00Z","sym":"NVDA","px":180.00,"qty":40,"venue":"XNAS"}]}'
jpost "$W/v1/tables/$T/replace/$ID/commit" -d '{"parts":1}'
jpost "$R/v1/query" -d "{\"sql\":\"SELECT * FROM $T\"}"

say "...and take it back; the old rows are kept for 7 days"
jpost "$W/v1/tables/$T/rollback" -d "{\"version\":$V1}"
jpost "$R/v1/query" -d "{\"sql\":\"SELECT * FROM $T ORDER BY ts\"}"

say "Direct file access is refused"
jpost_any "$R/v1/query" -d "{\"sql\":\"SELECT * FROM read_parquet('/etc/passwd')\"}"
echo

say "Create an analyst (admin only); the API key is shown once"
ANALYST=analyst_$(date +%s)
RESP=$(jpost "$W/v1/principals" -d "{\"name\":\"$ANALYST\"}")
echo "$RESP"
ANALYST_KEY=$(echo "$RESP" | python3 -c 'import json,sys; print(json.load(sys.stdin)["api_key"])')

say "The analyst cannot read the table yet"
KEY=$ANALYST_KEY jpost_any "$R/v1/query" -d "{\"sql\":\"SELECT count(*) FROM $T\"}"

say "The owner grants read"
jpost "$W/v1/tables/$T/grants" -d "{\"principal\":\"$ANALYST\",\"privilege\":\"read\"}"

say "Now the analyst can query; columns_read shows what the usage log records"
KEY=$ANALYST_KEY jpost "$R/v1/query" -d "{\"sql\":\"SELECT sym FROM $T WHERE qty > 20\"}"

say "...but still cannot write"
KEY=$ANALYST_KEY jpost_any "$W/v1/tables/$T/append" -d '{"rows":[{"sym":"X","qty":1}]}'

sleep 1   # usage events are written in the background, in batches
say "Who reads this table? (owner or admin)"
jget "$R/v1/tables/$T/readers"

say "Who writes to it, and what else was done to it?"
jget "$R/v1/tables/$T/writers"

say "Someone else reads it, so it is not retired by accident"
curl -s -H "Authorization: Bearer $KEY" -XDELETE "$W/v1/tables/$T"; echo
