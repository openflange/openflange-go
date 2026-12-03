#!/bin/sh
# The HTTP Pipe Protocol (openflange.org/http/v0.1) with nothing but curl.
#
# Starts `openflange serve` on the email example (loopback, random port,
# bearer token from the environment), then walks through the documented
# sequence — list, definition, session, concurrent POST/GET, status, DELETE —
# and asserts the results. Needs: sh, curl, jq, and go (or OPENFLANGE=<binary>).
#
#   scripts/http-protocol-curl-demo.sh
set -eu

cd "$(dirname "$0")/.."
work=$(mktemp -d)
server=""
cleanup() {
	[ -n "$server" ] && kill "$server" 2>/dev/null && wait "$server" 2>/dev/null || true
	rm -rf "$work"
}
trap cleanup EXIT INT TERM

OPENFLANGE=${OPENFLANGE:-}
if [ -z "$OPENFLANGE" ]; then
	OPENFLANGE="$work/openflange"
	go build -o "$OPENFLANGE" ./cmd/openflange
fi

say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
expect() { # expect <label> <actual> <expected>
	[ "$2" = "$3" ] || fail "$1: expected '$3', got '$2'"
	printf 'ok   %s\n' "$1"
}

# The token lives in the environment, never on a command line. curl reads it
# from a config file for the same reason.
OPENFLANGE_SERVE_TOKEN=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
export OPENFLANGE_SERVE_TOKEN
umask 077
printf 'header = "Authorization: Bearer %s"\n' "$OPENFLANGE_SERVE_TOKEN" > "$work/deploy.curlrc"

say "openflange serve ./examples/email --addr 127.0.0.1:0"
"$OPENFLANGE" serve ./examples/email --addr 127.0.0.1:0 --json --no-color > "$work/serve.json" 2> "$work/serve.log" &
server=$!
i=0
until jq -e .url "$work/serve.json" >/dev/null 2>&1; do
	i=$((i + 1))
	[ "$i" -lt 100 ] || { cat "$work/serve.log" >&2; fail "the server did not start"; }
	kill -0 "$server" 2>/dev/null || { cat "$work/serve.log" >&2; fail "the server exited"; }
	sleep 0.1
done
BASE=$(jq -r .url "$work/serve.json")
echo "serving at $BASE (auth: $(jq -r .auth "$work/serve.json"))"

say "GET {base}/pipes"
curl -sS -K "$work/deploy.curlrc" "$BASE/pipes" | tee "$work/list.json" | jq -c '{spec, pipes: [.pipes[] | {id, version}]}'
expect "protocol" "$(jq -r .spec "$work/list.json")" "openflange.org/http/v0.1"
expect "pipes served" "$(jq -r '[.pipes[].id] | join(" ")' "$work/list.json")" "lowercase mask-email normalize-and-mask-email normalize-and-mask-email-branching"

say "without the token: 401"
expect "status" "$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/pipes")" "401"

PIPE=normalize-and-mask-email-branching
say "GET {base}/pipes/$PIPE"
curl -sS -K "$work/deploy.curlrc" "$BASE/pipes/$PIPE" | tee "$work/def.json" | jq -c '{id, version, revision, inputs: (.inputs | keys), outputs: (.outputs | keys)}'
VERSION=$(jq -r .version "$work/def.json")

say "POST {base}/pipes/$PIPE/sessions"
curl -sS -K "$work/deploy.curlrc" -X POST -H 'Content-Type: application/json' \
	-d "{\"version\":\"$VERSION\",\"inputs\":[\"email\"],\"outputs\":[\"masked\",\"normalized\",\"rejected\"],\"parameters\":{}}" \
	-w '%{http_code}\n' -o "$work/session.json" "$BASE/pipes/$PIPE/sessions" > "$work/code"
expect "status" "$(cat "$work/code")" "201"
jq -c '{sessionId: (.sessionId[0:6] + "…"), sessionToken: "<redacted>", expiresAt, urls}' "$work/session.json" | sed "s/$(jq -r .sessionId "$work/session.json")/<id>/g"
SID=$(jq -r .sessionId "$work/session.json")
printf 'header = "Authorization: Bearer %s"\n' "$(jq -r .sessionToken "$work/session.json")" > "$work/session.curlrc"
S="$BASE/sessions/$SID"

say "attach every port concurrently: 3 x GET outputs, 1 x POST input"
for out in masked normalized rejected; do
	curl -sS -N -K "$work/session.curlrc" -H 'Accept: application/x-ndjson' "$S/outputs/$out" > "$work/$out.ndjson" &
	eval "pid_$out=$!"
done
printf '%s\n' '"Alice@Example.COM"' '"not an address"' '"BOB@example.org"' > "$work/in.ndjson"
# -T streams the file as a chunked body; -X POST because -T alone means PUT
curl -sS -K "$work/session.curlrc" -X POST -H 'Content-Type: application/x-ndjson' -T "$work/in.ndjson" \
	-o /dev/null -w '%{http_code}\n' "$S/inputs/email" > "$work/code"
expect "input accepted to its end" "$(cat "$work/code")" "204"
wait "$pid_masked" "$pid_normalized" "$pid_rejected"
for out in masked normalized rejected; do
	printf '%s:\n' "$out"; sed 's/^/    /' "$work/$out.ndjson"
done
expect "masked" "$(tr '\n' ' ' < "$work/masked.ndjson")" '"a***e@example.com" "b*b@example.org" '
expect "normalized" "$(tr '\n' ' ' < "$work/normalized.ndjson")" '"alice@example.com" "not an address" "bob@example.org" '
expect "rejected" "$(jq -r .value "$work/rejected.ndjson")" "not an address"

say "GET {base}/sessions/{id} — the authoritative result"
curl -sS -K "$work/session.curlrc" "$S" | tee "$work/status.json" | jq -c '{state, partialOutput, ports}'
expect "state" "$(jq -r .state "$work/status.json")" "completed"
expect "records in" "$(jq -r .ports.inputs.email.records "$work/status.json")" "3"
expect "records out (masked)" "$(jq -r .ports.outputs.masked.records "$work/status.json")" "2"

say "misuse is answered precisely"
expect "PUT on an input is 405" "$(curl -sS -K "$work/session.curlrc" -o /dev/null -w '%{http_code} %header{allow}' -T "$work/in.ndjson" "$S/inputs/email")" "405 POST"
expect "token in the query string is 400" "$(curl -sS -o /dev/null -w '%{http_code}' "$S?token=x")" "400"
expect "the session token does not list pipes" "$(curl -sS -K "$work/session.curlrc" -o /dev/null -w '%{http_code}' "$BASE/pipes")" "401"

say "DELETE {base}/sessions/{id} — cancel a running session"
curl -sS -K "$work/deploy.curlrc" -X POST -H 'Content-Type: application/json' \
	-d "{\"version\":\"$VERSION\",\"inputs\":[\"email\"],\"outputs\":[\"masked\",\"normalized\",\"rejected\"]}" "$BASE/pipes/$PIPE/sessions" > "$work/session2.json"
S2="$BASE/sessions/$(jq -r .sessionId "$work/session2.json")"
printf 'header = "Authorization: Bearer %s"\n' "$(jq -r .sessionToken "$work/session2.json")" > "$work/session2.curlrc"
curl -sS -N -K "$work/session2.curlrc" "$S2/outputs/masked" > "$work/cut.ndjson" 2> "$work/cut.err" &
reader=$!
sleep 0.3
expect "running" "$(curl -sS -K "$work/session2.curlrc" "$S2" | jq -r .state)" "running"
expect "DELETE" "$(curl -sS -K "$work/session2.curlrc" -X DELETE -o /dev/null -w '%{http_code}' "$S2")" "204"
expect "DELETE again (idempotent)" "$(curl -sS -K "$work/session2.curlrc" -X DELETE -o /dev/null -w '%{http_code}' "$S2")" "204"
if wait "$reader"; then fail "the open output should have been aborted, but curl saw a normal end"; fi
echo "ok   the attached output was aborted: $(sed 's/^curl: ([0-9]*) //' "$work/cut.err" | head -1)"
curl -sS -K "$work/session2.curlrc" "$S2" | jq -c '{state, error: {code: .error.code, message: .error.message}}' | tee "$work/status2.json"
expect "state" "$(jq -r .state "$work/status2.json")" "cancelled"

say "SIGTERM: graceful shutdown"
kill -TERM "$server"
wait "$server" && expect "exit status" "0" "0"
server=""
printf '\nPASS: HTTP Pipe Protocol curl demo\n'
