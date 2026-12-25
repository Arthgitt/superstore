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

## CockroachDB license

A cluster of several nodes without a license is limited to 5 open transactions after 7 days. Free licenses for small companies: https://cockroachlabs.cloud. Put the key in `.env` as `COCKROACH_LICENSE`, so that a new cluster gets it too.

## Limits

Set any of these in the environment of `write-api` or `read-api` in `docker-compose.yml`: `SUPERSTORE_MAX_APPEND_BYTES`, `SUPERSTORE_WRITE_RATE`, `SUPERSTORE_READ_RATE`, `SUPERSTORE_QUERY_SECONDS`, `SUPERSTORE_QUERY_MEMORY`, `SUPERSTORE_MAX_QUERIES`. `limits.py` describes them all. The read cache is limited to 10 GB; change that with `SUPERSTORE_CACHE_BYTES` in `.env`.

## Upgrading from a version without passwords

`make up` converts an existing cluster in place. Tables, API keys and cluster settings, including the license, are kept. Only the admin key changes: `dev-admin-key` stops working, and `make key` prints the new one.
