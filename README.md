# Superstore-lite

A small columnar data warehouse in Python: Parquet files on S3-compatible object storage, table metadata in a 3-node CockroachDB cluster, and SQL reads through an embedded DuckDB.

Inspired by Jane Street's Superstore, as described on the *Signals and Threads* podcast. This is an independent learning project at laptop scale, not affiliated with Jane Street.

Work in progress. Full documentation will be added when the project is complete.

## Run

```bash
make up      # the first time, this also creates passwords (.env) and certificates
./scripts/demo.sh
```

Running it for others, backups, alerts and upgrades: [OPERATIONS.md](OPERATIONS.md).
