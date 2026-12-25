.PHONY: install setup test e2e chaos up infra down reset demo ingest bench backup verify-backup restore monitoring online sql key

# Settings and passwords, for the commands that run outside Docker.
-include .env
export

install:
	pip install -e ".[dev]" -e "./client[pandas]"

# Creates .env with random passwords; keeps what is already in it.
setup:
	@./scripts/setup.sh
	@[ -f certs/ca.crt ] || docker compose run --rm certs   # before other containers mount it

test:
	pytest -q --ignore=tests/e2e

# Needs the infrastructure containers: make infra
e2e: test-user
	SUPERSTORE_E2E=1 pytest tests/e2e -v

# Kills and freezes database nodes and the object store under load (about 4 minutes).
chaos: test-user
	SUPERSTORE_E2E=1 SUPERSTORE_CHAOS=1 pytest tests/e2e/test_outages.py -v -s

# Tests run their own servers, and some make a database of their own.
.PHONY: test-user
test-user:
	docker compose stop compactor write-api read-api daily-backup 2>/dev/null || true
	docker compose run --rm -T sql -e "ALTER USER superstore CREATEDB"

# Copy everything to ./backups while the stack keeps running; keeps the newest 7.
# The daily-backup service does the same once a day.
backup:
	docker compose run --rm backup backup --to /backups --keep 7

# Read the newest backup back and check every checksum.
verify-backup:
	docker compose run --rm backup verify-backup --from /backups

# Load the newest backup into an empty stack (after make reset, or on a new machine).
restore:
	docker compose run --rm backup restore --from /backups

# Whole stack in Docker (CockroachDB x3, SeaweedFS, write API, read gateway).
up: setup
	docker compose up -d --build --wait

# Only CockroachDB and the object store, for running the services from source.
infra: setup
	docker compose up -d roach1 roach2 roach3 roach-init s3
	docker compose wait roach-init

# Prometheus, alerts and a dashboard at http://localhost:3000 (user admin,
# password GRAFANA_PASSWORD in .env).
monitoring: setup
	docker compose --profile monitoring up -d

# Serve https://write.DOMAIN and https://read.DOMAIN to the internet. Both names
# must point to this machine, with ports 80 and 443 open.
online: up
	@grep -q '^DOMAIN=.' .env || { echo "Set DOMAIN in .env first"; exit 1; }
	docker compose --profile online up -d

# A SQL shell on the metadata database, as root.
sql:
	docker compose run --rm sql

# The admin API key.
key:
	@grep '^SUPERSTORE_ADMIN_KEY=' .env | cut -d= -f2-

down:
	docker compose --profile monitoring --profile online down

# Wipe all data except ./backups and start a fresh cluster.
reset: setup
	docker compose down -v
	docker compose up -d roach1 roach2 roach3 roach-init s3
	docker compose run --rm migrate

demo:
	./scripts/demo.sh

# Stream synthetic trades and quotes for 30 s and print write-to-visible latency.
ingest:
	superstore ingest --duration 30

# Metadata commit throughput, plain vs group commit (stop the compactor first).
bench:
	docker compose stop compactor
	superstore bench-commits --out bench-results.json
