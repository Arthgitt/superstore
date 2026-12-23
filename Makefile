.PHONY: install test e2e up infra down reset demo ingest bench

install:
	pip install -e ".[dev]" -e "./client[pandas]"

test:
	pytest -q --ignore=tests/e2e

# Needs the infrastructure containers: make infra
e2e:
	docker compose stop compactor write-api read-api 2>/dev/null || true  # tests run their own
	SUPERSTORE_E2E=1 pytest tests/e2e -v

# Whole stack in Docker (CockroachDB x3, SeaweedFS, write API, read gateway).
up:
	docker compose up -d --build

# Only CockroachDB and the object store, for running the services from source.
infra:
	docker compose up -d roach1 roach2 roach3 roach-init s3

down:
	docker compose down

# Wipe all data and start a fresh cluster. CockroachDB without a license key
# limits a cluster to 5 open transactions once it is 7 days old, which breaks
# the benchmarks; a fresh local cluster starts a new 7 days.
reset:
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
