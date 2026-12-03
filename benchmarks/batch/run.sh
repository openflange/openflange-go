#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Measures every cell of the batch-size benchmark and rewrites results.json,
# charts/*.svg and the generated tables of README.md.
#
#   benchmarks/batch/run.sh              # everything (about 20 minutes)
#   benchmarks/batch/run.sh -runs 3      # any flag of `go run ./benchmarks/batch -help`
#
# Needs Go, and Rscript (with jsonlite), python3, node and duckdb on PATH; the
# cells of a runtime that is missing are recorded as skipped.
set -eu
cd "$(dirname "$0")/../.."
exec go run ./benchmarks/batch -runs 5 "$@"
