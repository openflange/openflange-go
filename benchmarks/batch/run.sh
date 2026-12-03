#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Measures every cell of the batch-size benchmark and rewrites results.json,
# charts/*.svg and the generated tables of README.md.
#
#   benchmarks/batch/run.sh                 # everything
#   benchmarks/batch/run.sh -only 'r/'      # any flag of `go run ./benchmarks/batch -help`
#   benchmarks/batch/run.sh -dedicated      # on a machine that is yours alone
#
# Safe on a shared machine: the benchmark pins itself and everything it
# starts to two CPUs at the lowest priority, writes to
# ~/.cache/openflange-bench (never /tmp), limits memory and time per run, and
# waits until the machine is quiet (see limits.go). The build of the
# benchmark itself is held back the same way here.
#
# Needs Go, and Rscript (with jsonlite), python3, node and duckdb on PATH; the
# cells of a runtime that is missing are recorded as not measured.
set -eu
cd "$(dirname "$0")/../.."
tmp="${XDG_CACHE_HOME:-$HOME/.cache}/openflange-bench"
mkdir -p "$tmp"
export GOTMPDIR="$tmp" TMPDIR="$tmp"
case " $* " in
*" -dedicated "*) exec go run ./benchmarks/batch "$@" ;;
esac
export GOMAXPROCS=2 GOFLAGS=-p=2
polite="nice -n 19"
command -v ionice >/dev/null 2>&1 && polite="$polite ionice -c 3"
exec $polite go run ./benchmarks/batch "$@"
