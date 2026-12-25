# Running Superstore

## Start

```bash
make up       # builds and starts everything
make key      # prints the admin API key
```

The first `make up` writes random passwords to `.env` and certificates to `certs/`. Git ignores both. Keep a copy of `.env` somewhere safe, and never commit it.

To change a password, a key or the license, edit `.env` and run `make up` again. For a new admin key, delete the `SUPERSTORE_ADMIN_KEY` line first and a new one is made.

## What is protected

| Connection | Encryption | Who gets in |
| --- | --- | --- |
| Services to CockroachDB | TLS, certificate checked | user `superstore` with a password; it cannot change cluster settings or users |
| CockroachDB nodes to each other | TLS | node certificates |
| Services to the object store | TLS, certificate checked | access key |
| Clients to the two APIs | HTTPS through `make online` | API keys |

All ports are bound to `127.0.0.1`. Data files on disk are not encrypted: use disk encryption on the host if that matters.

## Put it on the internet

1. Point `write.example.com` and `read.example.com` to the server and open ports 80 and 443.
2. Set `DOMAIN=example.com` in `.env`.
3. Run `make online`. The certificates are requested and renewed automatically.

Clients then use `Superstore(api_key=..., write_url="https://write.example.com", read_url="https://read.example.com")`. Give every user a principal of their own instead of the admin key.

## Backups

A backup is made every day into `./backups`, and the newest 7 are kept. `make backup` makes one now, and `make verify-backup` checks every checksum of the newest.

`./backups` is on the same disk as the data, so copy it to another machine, or back up to a bucket with `superstore backup --to s3://bucket/prefix`.

To restore onto a new machine, copy `backups/` and `.env` there, then:

```bash
make reset      # deletes all current data, but not ./backups
make restore
make up
```

## Monitoring

`make monitoring` adds a dashboard at http://localhost:3000 (user `admin`, password `GRAFANA_PASSWORD` in `.env`).

For alerts in Slack, set `ALERT_WEBHOOK` in `.env` to an incoming webhook URL and run `make monitoring` again. For Discord, use the webhook URL with `/slack` at the end. Alerts cover a service or database node that is down, data that does not become readable, failing requests, a missing backup, a full disk and a license that is about to end.

## How long things are kept

| What | Kept for | Setting |
| --- | --- | --- |
| Files replaced by a merge, which only older versions read | 10 minutes | `SUPERSTORE_GC_GRACE_SECONDS` |
| The old content of a replaced table | 7 days | `SUPERSTORE_REPLACED_KEEP_DAYS` |
| A retired table | 7 days, then it is deleted for good | `SUPERSTORE_RETIRED_KEEP_DAYS` |
| A replacement that was never committed | 24 hours | |
| Files that nothing refers to, for example after a crash | 24 hours | |

The settings go in the environment of `compactor` in `docker-compose.yml`.

A backup holds the current content of every table, including retired ones, but not older versions. So after a restore, a replaced table can only be rolled back by restoring an older backup.

Never point two warehouses at the same bucket: each would delete files of the other that it does not know. For a week after a restore no unknown files are deleted, so that a wrong restore can be repeated.

## Small writes

Appends up to 32 KB (`SUPERSTORE_INLINE_BYTES`, as Parquet) are stored in CockroachDB until the compactor writes them into one file together, so they make no files of their own. A table that gets appends all the time is published at most 5 times per second (`SUPERSTORE_PUBLISH_RATE`); a lower rate makes fewer files, a higher one makes rows readable sooner. When 20,000 batches of a table wait to be published (`SUPERSTORE_MAX_PENDING`), further appends to it get a 429 until the compactor has caught up.

## CockroachDB license

A cluster of several nodes without a license is limited to 5 open transactions after 7 days. Free licenses for small companies: https://cockroachlabs.cloud. Put the key in `.env` as `COCKROACH_LICENSE`, so that a new cluster gets it too.

## Limits

Set any of these in the environment of `write-api` or `read-api` in `docker-compose.yml`: `SUPERSTORE_MAX_APPEND_BYTES`, `SUPERSTORE_WRITE_RATE`, `SUPERSTORE_READ_RATE`, `SUPERSTORE_QUERY_SECONDS`, `SUPERSTORE_QUERY_MEMORY`, `SUPERSTORE_MAX_QUERIES`. `limits.py` describes them all. The read cache is limited to 10 GB; change that with `SUPERSTORE_CACHE_BYTES` in `.env`.

## Upgrading from a version without passwords

`make up` converts an existing cluster in place. Tables, API keys and cluster settings, including the license, are kept. Only the admin key changes: `dev-admin-key` stops working, and `make key` prints the new one.
