#!/bin/bash
# Creates what is missing in /certs. Each service only gets the directory it
# needs, so a break-in at one does not hand over the keys of the others:
#   ca/    the authority's own key, used only here
#   node/  for the CockroachDB nodes      s3/  for the object store
#   root/  the database's root user       ca.crt  what clients check against
set -euo pipefail
cd /cockroach
umask 077
[ -f /certs/ca/ca.key ] || ./cockroach cert create-ca --certs-dir=/certs/ca --ca-key=/certs/ca/ca.key

issue() {  # directory, then the arguments of `cockroach cert`
  local dir=/certs/$1; shift
  [ -f "$dir/.done" ] && return
  rm -rf "$dir"; mkdir -p "$dir"
  cp /certs/ca/ca.crt "$dir/"
  ./cockroach cert "$@" --certs-dir="$dir" --ca-key=/certs/ca/ca.key
  touch "$dir/.done"
}
issue node create-node roach1 roach2 roach3 localhost 127.0.0.1
issue s3 create-node s3 localhost 127.0.0.1
issue root create-client root
cp /certs/ca/ca.crt /certs/ca.crt
chmod 755 /certs; chmod 644 /certs/ca.crt   # not a secret
