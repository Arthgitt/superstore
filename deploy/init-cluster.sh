#!/bin/bash
# Runs on every start and only changes what differs, so editing the password or
# the license key in .env and starting again is how to change them.
set -euo pipefail
cd /cockroach
conn=(--certs-dir=/certs --host=roach1)
sql() { ./cockroach sql "${conn[@]}" "$@"; }

for _ in $(seq 60); do
  out=$(./cockroach init "${conn[@]}" 2>&1) && break
  grep -q "already been initialized" <<< "$out" && break
  sleep 2
done
until sql -e "SELECT 1" >/dev/null 2>&1; do sleep 2; done

[[ $DB_PASSWORD =~ ^[A-Za-z0-9_-]{16,}$ ]] || { echo "SUPERSTORE_DB_PASSWORD needs 16 or more letters and digits"; exit 1; }
sql <<SQL
CREATE DATABASE IF NOT EXISTS superstore;
CREATE USER IF NOT EXISTS superstore;
ALTER USER superstore WITH PASSWORD '$DB_PASSWORD';
ALTER DATABASE superstore OWNER TO superstore;
GRANT CREATE ON SCHEMA superstore.public TO superstore;
SQL

# Clusters from before there were users: root owns the tables.
sql --database=superstore --format=tsv -e \
  "SELECT tablename FROM pg_catalog.pg_tables WHERE schemaname = 'public' AND tableowner != 'superstore'" |
  tail -n +2 | while read -r t; do echo "ALTER TABLE \"$t\" OWNER TO superstore;"; done > /tmp/owners.sql
if [ -s /tmp/owners.sql ]; then sql --database=superstore < /tmp/owners.sql; fi

if [ -n "$LICENSE" ]; then
  [[ $LICENSE =~ ^[A-Za-z0-9+/=_-]+$ ]] || { echo "COCKROACH_LICENSE in .env does not look like a license key"; exit 1; }
  # The error would repeat the key, so it stays out of the log.
  sql <<< "SET CLUSTER SETTING enterprise.license = '$LICENSE'" 2>/dev/null || echo "WARNING: CockroachDB did not accept COCKROACH_LICENSE"
fi
