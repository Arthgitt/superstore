#!/usr/bin/env bash
# Creates .env with random passwords. Lines that are already there stay.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
touch .env; chmod 600 .env
if [ -s .env ] && [ -n "$(tail -c1 .env)" ]; then echo >> .env; fi

add() { if ! grep -q "^$1=" .env; then echo "$1=$2" >> .env; echo "added $1 to .env"; fi; }
add SUPERSTORE_ADMIN_KEY "sk_$(openssl rand -hex 24)"
add SUPERSTORE_DB_PASSWORD "$(openssl rand -hex 24)"
add SUPERSTORE_S3_SECRET_KEY "$(openssl rand -hex 24)"
add GRAFANA_PASSWORD "$(openssl rand -hex 12)"
add COCKROACH_LICENSE ""   # free keys: https://cockroachlabs.cloud
add ALERT_WEBHOOK ""       # Slack webhook, or Discord webhook + /slack
add DOMAIN ""              # for make online
mkdir -p certs backups
