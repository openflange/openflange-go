#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Validates and tests every example under examples/.
#
#   scripts/run-examples.sh              # builds openflange, runs everything it can
#   OPENFLANGE=/path/to/openflange scripts/run-examples.sh
#   OPENFLANGE_EXAMPLES_OFFLINE=1 scripts/run-examples.sh   # never touch the network
#   OPENFLANGE_EXAMPLES_REQUIRE_ALL=1 scripts/run-examples.sh  # a skip fails (CI)
#
# Runs `openflange validate` on every examples/**/OPENFLANGE.md and
# `openflange test` on every examples/**/*.test.yaml. An example whose
# runtime is missing is SKIPPED, visibly and with the reason — a skip is not a
# pass. A test file states what it needs on its first line:
#
#   # requires: Rscript, python3
#
# Known requirements: Rscript, duckdb, node, node_modules, python3, go,
# multi-port, http-client, server.
#
# Exit status: 0 nothing failed (skips allowed, unless
# OPENFLANGE_EXAMPLES_REQUIRE_ALL=1), 1 something failed.
set -u

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root" || exit 1

tmp=$(mktemp -d)
server_pid=
cleanup() {
  [ -n "$server_pid" ] && kill "$server_pid" 2>/dev/null
  rm -rf "$tmp"
}
trap cleanup EXIT
trap 'exit 1' INT TERM

passed=0 failed=0 skipped=0
say()  { printf '%s\n' "$*"; }
ok()   { passed=$((passed + 1)); say "ok    $*"; }
fail() { failed=$((failed + 1)); say "FAIL  $*"; }
skip() { skipped=$((skipped + 1)); say "SKIP  $*"; }
have() { command -v "$1" >/dev/null 2>&1; }

# ---- the runner -----------------------------------------------------------
if [ -n "${OPENFLANGE:-}" ]; then
  of=$OPENFLANGE
else
  of=$tmp/openflange
  say "building openflange …"
  go build -o "$of" ./cmd/openflange || { say "cannot build ./cmd/openflange (set OPENFLANGE=<binary> to use an existing one)"; exit 1; }
fi
say "runner: $("$of" version | head -n 1)"
caps=$("$of" version --capabilities 2>/dev/null)

# ---- what is available here -------------------------------------------------
# Each line of $missing is "<requirement>: <reason>".
missing=
need() { missing="$missing$1: $2
"; }

if have Rscript; then
  Rscript --vanilla -e 'library(jsonlite)' >/dev/null 2>&1 || need Rscript "the R package jsonlite is not installed"
else
  need Rscript "Rscript is not on PATH"
fi
have duckdb  || need duckdb "the duckdb CLI is not on PATH"
have node    || need node "node is not on PATH"
have python3 || need python3 "python3 is not on PATH"

# The Go multi-port example needs its binary built.
if have go; then
  go build -o examples/go-multiport-validate/bin/validate-email ./examples/go-multiport-validate 2>"$tmp/gobuild.log" \
    || need go "go build of examples/go-multiport-validate failed"
else
  need go "go is not on PATH (needed to build examples/go-multiport-validate)"
fi

# Runner capabilities, from the FEATURES list of `openflange version --capabilities`.
has_feature() { printf '%s\n' "$caps" | grep -Eq "^[[:space:]]+$1[[:space:]]+yes[[:space:]]*$"; }
if ! has_feature multi-port; then
  need multi-port "this openflange has no multi-port executable support (see: openflange version --capabilities)"
fi
if ! has_feature http-client; then
  need http-client "this openflange has no HTTP client adapter (see: openflange version --capabilities)"
fi

# npm-wrapper needs its one pinned dependency installed (never with lifecycle scripts).
if [ ! -d examples/npm-wrapper/node_modules/ms ]; then
  if ! have npm; then
    need node_modules "npm is not on PATH, so examples/npm-wrapper cannot be installed"
  elif [ -n "${OPENFLANGE_EXAMPLES_OFFLINE:-}" ]; then
    need node_modules "examples/npm-wrapper is not installed and OPENFLANGE_EXAMPLES_OFFLINE is set (run: cd examples/npm-wrapper && npm ci --ignore-scripts)"
  else
    say "installing examples/npm-wrapper (npm ci --ignore-scripts) …"
    (cd examples/npm-wrapper && npm ci --ignore-scripts >"$tmp/npm.log" 2>&1) \
      || need node_modules "npm ci --ignore-scripts failed in examples/npm-wrapper (no network?)"
  fi
fi

# The HTTP example needs its server; start it only if it can be used.
http_port=8765
start_server() {
  [ -n "$server_pid" ] && return 0
  python3 examples/python-http-enrich/server.py 2>"$tmp/server.log" &
  server_pid=$!
  i=0
  while [ $i -lt 50 ]; do
    curl -fsS -o /dev/null "http://127.0.0.1:$http_port/pipes" 2>/dev/null && kill -0 "$server_pid" 2>/dev/null && return 0
    kill -0 "$server_pid" 2>/dev/null || break
    sleep 0.1; i=$((i + 1))
  done
  server_pid=
  return 1
}
if ! have python3 || ! have curl; then
  need server "python3 and curl are needed to start examples/python-http-enrich/server.py"
elif curl -fsS -o /dev/null "http://127.0.0.1:$http_port/pipes" 2>/dev/null; then
  need server "port $http_port is already in use; not starting a second server"
elif ! start_server; then
  need server "examples/python-http-enrich/server.py did not start on 127.0.0.1:$http_port"
fi

# why_skip "<requirements, comma separated>" prints the first missing one's reason.
why_skip() {
  for r in $(printf '%s' "$1" | tr ',' ' '); do
    reason=$(printf '%s' "$missing" | sed -n "s/^$r: //p" | head -n 1)
    [ -n "$reason" ] && { printf 'needs %s — %s' "$r" "$reason"; return 0; }
  done
  return 1
}
requires_of() { sed -n '1s/^# requires: *//p' "$1"; }

say
say "available: $(for r in Rscript duckdb node node_modules python3 go multi-port http-client server; do printf '%s' "$missing" | grep -q "^$r: " || printf '%s ' "$r"; done)"
[ -n "$missing" ] && { say "missing:"; printf '%s' "$missing" | sed 's/^/  /'; }
say

# ---- protocol check that needs no runner support ---------------------------
if [ -n "$server_pid" ] && have jq; then
  expected='input:  HTTP 204
status: completed
{"id":1,"email":"Alice@Example.COM","domain":"example.com"}
{"id":2,"email":"not-an-address","domain":null}'
  if [ "$(sh examples/python-http-enrich/curl-demo.sh 2>&1)" = "$expected" ]; then
    ok "curl      examples/python-http-enrich (HTTP Pipe Protocol with plain curl)"
  else
    fail "curl      examples/python-http-enrich (HTTP Pipe Protocol with plain curl)"
  fi
else
  skip "curl      examples/python-http-enrich — $(why_skip server || echo 'needs jq — jq is not on PATH')"
fi

# ---- every manifest validates ----------------------------------------------
run() { # run <label> <path> <command...>
  label=$1 path=$2; shift 2
  if "$@" >"$tmp/out.log" 2>&1; then
    ok "$label  $path"
  else
    fail "$label  $path"
    sed 's/^/        /' "$tmp/out.log"
  fi
}

find examples -name OPENFLANGE.md -not -path '*/node_modules/*' -not -path '*/.*' | sort >"$tmp/manifests"
while IFS= read -r manifest; do
  dir=$(dirname "$manifest")
  tests=$(ls "$dir"/tests/*.test.yaml 2>/dev/null)
  if [ -z "$tests" ]; then
    fail "tests     $dir — no tests/*.test.yaml beside the manifest"
    continue
  fi
  # A manifest needs what all of its test files need.
  all=$(for t in $tests; do requires_of "$t"; done | tr '\n' ',')
  if reason=$(why_skip "$all"); then
    skip "validate  $dir — $reason"
  else
    run validate "$dir" "$of" validate "$dir"
  fi
done <"$tmp/manifests"

# ---- pipeline files that are not a manifest's implementation ---------------
for entry in "examples/llm/feedback-routing/pipeline.rules.yaml:python3" \
             "examples/python-http-enrich/pipeline.yaml:python3,http-client"; do
  file=${entry%%:*} reqs=${entry#*:}
  if reason=$(why_skip "$reqs"); then
    skip "validate  $file — $reason"
  else
    run validate "$file" "$of" validate "$file"
  fi
done

# ---- every portable test file ----------------------------------------------
find examples -name '*.test.yaml' -not -path '*/node_modules/*' -not -path '*/.*' | sort >"$tmp/tests"
while IFS= read -r t; do
  if reason=$(why_skip "$(requires_of "$t")"); then
    skip "test      $t — $reason"
  else
    run "test    " "$t" "$of" test "$t" --offline
  fi
done <"$tmp/tests"

say
say "examples: $passed passed, $failed failed, $skipped skipped"
[ "$skipped" -gt 0 ] && say "skipped checks did NOT run; they are not passes."
if [ "$skipped" -gt 0 ] && [ "${OPENFLANGE_EXAMPLES_REQUIRE_ALL:-}" = 1 ]; then
  say "OPENFLANGE_EXAMPLES_REQUIRE_ALL=1: $skipped skipped check(s) count as failures."
  exit 1
fi
[ "$failed" -eq 0 ]
