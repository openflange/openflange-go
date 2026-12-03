#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
#
# Runs the batch-size benchmark: checks the prerequisites, records the
# environment, measures every cell, writes results.json and regenerates
# charts/*.svg and the tables in README.md. See RUNNING.md.
#
#   benchmarks/batch/run.sh --quick     # smoke test, a few minutes: run this first
#   benchmarks/batch/run.sh             # the full run (estimated 15-40 minutes)
#   benchmarks/batch/run.sh --check     # only check the prerequisites
#   benchmarks/batch/run.sh --shared …  # on a machine shared with others
#
# By default the machine is assumed to be DEDICATED to the benchmark: no
# CPU pinning, no priorities, no waiting for a quiet machine (the Go
# program's -dedicated). Keep it otherwise idle while this runs.
#
# --shared confines the benchmark instead (Linux only): two CPUs via
# taskset, nice 19, idle I/O priority, GOMAXPROCS=2, and it waits before
# every cell until the 1-minute load average is below 4. Numbers measured
# that way are lower and are labelled as such.
#
# Every other argument goes to the Go program (`go run ./benchmarks/batch
# -help` lists them), for example -only 'python/' -update.
set -eu
cd "$(dirname "$0")/../.."

mode=dedicated quick= check=
for a in "$@"; do
  case "$a" in
  --quick) quick=1 ;;
  --shared) mode=shared ;;
  --check) check=1 ;;
  esac
done
args=
for a in "$@"; do
  case "$a" in
  --quick | --shared | --check) ;;
  *) args="$args $a" ;;
  esac
done

# ---- prerequisites --------------------------------------------------------------
os=$(uname -s)
missing=0
need() { # need <what> <debian/ubuntu command> <macOS command>
  missing=$((missing + 1))
  printf '\nMISSING: %s\n' "$1"
  if [ "$os" = Darwin ]; then
    printf '  install (macOS, Homebrew): %s\n' "$3"
  else
    printf '  install (Debian/Ubuntu):   %s\n' "$2"
  fi
}
have() { command -v "$1" >/dev/null 2>&1; }

gomod=$(sed -n 's/^go \([0-9.]*\).*/\1/p' go.mod)
if have go; then
  gov=$(go env GOVERSION | sed 's/^go//')
  if [ "$(printf '%s\n%s\n' "$gomod" "$gov" | sort -V | head -n 1)" != "$gomod" ]; then
    need "Go $gomod or newer (found $gov)" \
      "see https://go.dev/doc/install — e.g. curl -LO https://go.dev/dl/go$gomod.linux-amd64.tar.gz && sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go$gomod.linux-amd64.tar.gz && export PATH=/usr/local/go/bin:\$PATH" \
      "brew install go"
  fi
else
  need "Go $gomod or newer" \
    "see https://go.dev/doc/install — e.g. curl -LO https://go.dev/dl/go$gomod.linux-amd64.tar.gz && sudo tar -C /usr/local -xzf go$gomod.linux-amd64.tar.gz && export PATH=/usr/local/go/bin:\$PATH" \
    "brew install go"
fi
if have Rscript; then
  Rscript --vanilla -e 'library(jsonlite)' >/dev/null 2>&1 ||
    need "the R package jsonlite" "sudo apt-get install -y r-cran-jsonlite" \
      "Rscript -e 'install.packages(\"jsonlite\", repos = \"https://cloud.r-project.org\")'"
else
  need "R (Rscript) with jsonlite" "sudo apt-get install -y r-base-core r-cran-jsonlite" \
    "brew install r && Rscript -e 'install.packages(\"jsonlite\", repos = \"https://cloud.r-project.org\")'"
fi
have python3 || need "Python 3" "sudo apt-get install -y python3" "brew install python"
have node || need "Node.js" "sudo apt-get install -y nodejs" "brew install node"
have duckdb || need "the DuckDB CLI" \
  "curl https://install.duckdb.org | sh   # then: export PATH=\$HOME/.duckdb/cli/latest:\$PATH" \
  "brew install duckdb"
have git || need "git" "sudo apt-get install -y git" "xcode-select --install"
if [ "$mode" = shared ]; then
  if [ "$os" != Linux ]; then
    printf '\n--shared needs Linux (taskset, CPU affinity). On %s run on an idle machine without --shared.\n' "$os"
    exit 2
  fi
  have taskset || need "taskset" "sudo apt-get install -y util-linux" "-"
fi
if [ "$missing" -gt 0 ]; then
  printf '\n%d prerequisite(s) missing: install them and run this again.\n' "$missing"
  exit 2
fi
printf 'prerequisites: ok (%s; R %s; Python %s; Node.js %s; DuckDB %s)\n' "$(go env GOVERSION)" \
  "$(Rscript --vanilla -e 'cat(paste(R.version$major, R.version$minor, sep="."))' 2>/dev/null)" \
  "$(python3 -c 'import platform; print(platform.python_version())')" "$(node --version)" \
  "$(duckdb -version 2>/dev/null | head -n 1)"
[ -n "$check" ] && exit 0

# ---- run ------------------------------------------------------------------------
tmp="${XDG_CACHE_HOME:-$HOME/.cache}/openflange-bench"
mkdir -p "$tmp"
export GOTMPDIR="$tmp" TMPDIR="$tmp"
flags=
[ -n "$quick" ] && flags="-quick"
if [ "$mode" = dedicated ]; then
  if [ -z "$quick" ]; then
    printf 'full run, machine assumed dedicated: estimated 15-40 minutes. Keep it otherwise idle.\n'
  fi
  # shellcheck disable=SC2086
  exec go run ./benchmarks/batch -dedicated $flags $args
fi
export GOMAXPROCS=2 GOFLAGS=-p=2
polite="nice -n 19"
have ionice && polite="$polite ionice -c 3"
# shellcheck disable=SC2086
exec $polite go run ./benchmarks/batch $flags $args
