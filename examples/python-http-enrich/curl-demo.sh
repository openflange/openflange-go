#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# The HTTP Pipe Protocol with nothing but curl and jq, against server.py.
# Usage: curl-demo.sh [base-url]   (default http://127.0.0.1:8765)
set -eu
B=${1:-http://127.0.0.1:8765}
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

# 1. Open a session: which ports we will attach.
ID=$(curl -sS -X POST "$B/pipes/enrich-email/sessions" -H 'Content-Type: application/json' \
       -d '{"version":"0.1.0","inputs":["records"],"outputs":["enriched"],"parameters":{}}' | jq -r .sessionId)

# 2. Attach the output reader FIRST, in the background…
curl -sSN --max-time 60 "$B/sessions/$ID/outputs/enriched" > "$tmp/enriched.ndjson" &

# 3. …then stream the input (chunked). 204 arrives when the whole body was read.
printf '%s\n' '{"id":1,"email":"Alice@Example.COM"}' '{"id":2,"email":"not-an-address"}' \
  | curl -sS -o /dev/null -w 'input:  HTTP %{http_code}\n' -X POST -H 'Content-Type: application/x-ndjson' -T - "$B/sessions/$ID/inputs/records"
wait

# 4. The output body alone proves nothing: the session status is authoritative.
echo "status: $(curl -sS "$B/sessions/$ID" | jq -r .state)"
cat "$tmp/enriched.ndjson"
