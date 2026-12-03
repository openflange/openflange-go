# Running the batch-size benchmark on a clean machine

The published numbers in [README.md](README.md) must come from a machine
that does nothing else while the benchmark runs. This page explains how to
produce them: by hand ([Linux](#linux-debian-or-ubuntu),
[macOS](#macos)) or by
[handing the job to an AI coding agent](#prompt-for-an-ai-coding-agent).

## What you need

- **A machine of your own for about an hour.** It can be a fresh cloud VM.
  4 or more CPUs and 8 GiB of memory are plenty; 2 CPUs work but leave
  less headroom. Nothing else should run on it during the measurement: no
  builds, no browsers, no other benchmarks. A VM on shared hardware
  (most cloud instances) is acceptable. The results record that it was
  virtualised.
- About **2 GiB free disk** in your home directory. Working files go to
  `~/.cache/openflange-bench` and are removed after every cell.
- **Go** (the version in `go.mod`, 1.27 or newer), **R** with the
  **jsonlite** package, **Python 3**, **Node.js**, the **DuckDB CLI** and
  **git**. `run.sh --check` tells you what is missing and how to install
  it.

Duration: **the full run is estimated at 15–40 minutes** on a dedicated
machine. The last lines print the real duration, which is also stored in
`results.json`. `--quick` takes about a minute.

## Linux (Debian or Ubuntu)

```sh
# 1. prerequisites
sudo apt-get update
sudo apt-get install -y git curl python3 nodejs r-base-core r-cran-jsonlite
curl https://install.duckdb.org | sh                 # DuckDB CLI into ~/.duckdb/cli/latest
export PATH="$HOME/.duckdb/cli/latest:$PATH"
# Go: the version in go.mod or newer, from https://go.dev/doc/install, for example:
curl -LO https://go.dev/dl/go1.27.1.linux-amd64.tar.gz
sudo rm -rf /usr/local/go && sudo tar -C /usr/local -xzf go1.27.1.linux-amd64.tar.gz
export PATH="/usr/local/go/bin:$PATH"

# 2. the code, at the commit you were asked to measure
git clone https://github.com/openflange/openflange-go.git
cd openflange-go
git checkout <commit>                                # or stay on main

# 3. check, smoke-test, measure
benchmarks/batch/run.sh --check                      # prerequisites (prints install commands for anything missing)
benchmarks/batch/run.sh --quick                      # about a minute; must end with "15 cells measured and verified, 0 not measured"
benchmarks/batch/run.sh                              # the full run: keep the machine idle
go run ./benchmarks/batch -summary                   # sanity check of results.json (exit 0 = ok)
```

## macOS

```sh
brew install git go r python node duckdb
Rscript -e 'install.packages("jsonlite", repos = "https://cloud.r-project.org")'
git clone https://github.com/openflange/openflange-go.git
cd openflange-go && git checkout <commit>
benchmarks/batch/run.sh --check
benchmarks/batch/run.sh --quick
benchmarks/batch/run.sh
go run ./benchmarks/batch -summary
```

On macOS the benchmark cannot read `/proc`, so peak memory (RSS) is not
measured: those fields are 0, and the 2 GiB memory cap is not enforced.
Throughput is measured the same way. `--shared` (CPU pinning) is
Linux-only.

## What the run does

`run.sh` checks the prerequisites and builds `openflange` from the
checkout. It records the environment: CPU, memory, OS, kernel, the versions
of Go, R, jsonlite, Python, Node.js and DuckDB, the commit, and the load
average. It then measures 44 cells, grouped by runtime: every cell of a
runtime is calibrated and its output verified, then its 3 timed runs go
round-robin across the batch sizes. Finally it writes
`benchmarks/batch/results.json`, `benchmarks/batch/charts/*.svg` (light and
dark) and the tables in `benchmarks/batch/README.md`. Progress goes to the
terminal: one line per runtime (`[3/6] tidy/node: …`) and one per cell.

The machine is assumed to be dedicated: no CPU pinning and no waiting for
a quiet machine (`-dedicated`). Each run is still stopped after 20 seconds
or 2 GiB, and its cell is then recorded as "not measured". On a machine you
share with others, use `run.sh --shared` instead. It pins the benchmark to 2
CPUs at the lowest priority and waits until the load average is below 4.
Its numbers are lower and are labelled as confined.

## Checking the results

`go run ./benchmarks/batch -summary` prints one line per problem and exits
with status 1 if there is any:

- a cell **not measured** (a limit, a missing runtime);
- a cell **not verified**: cannot happen silently, because the benchmark
  stops with `WRONG OUTPUT` when an output's SHA-256 differs from the
  reference;
- a **noisy** cell: the load average was above 4 around one of its runs,
  so something else was running;
- **short batches**: the average batch was under 90 % of `maxItems`;
- runs **spread** more than 20 % around the median;
- a **dirty** checkout or fewer than 3 runs per cell.

To fix a few cells, make the machine idle and measure them again. Their
values are replaced in `results.json`, and charts and README are
regenerated:

```sh
benchmarks/batch/run.sh -only '^tidy/r/' -update     # a regular expression over scenario/runtime/mode/maxItems
```

## Sending the results back

The files to return are `benchmarks/batch/results.json`,
`benchmarks/batch/charts/` and `benchmarks/batch/README.md`. Do not change
anything else.

```sh
git switch -c bench/results-$(date +%Y-%m-%d)
git add benchmarks/batch/results.json benchmarks/batch/charts benchmarks/batch/README.md
git commit -m "bench(batch): results from <machine description>"
git push -u origin HEAD                              # needs write access, or push to your fork
gh pr create --repo openflange/openflange-go --title "bench(batch): results $(date +%Y-%m-%d)" \
  --body "Measured with benchmarks/batch/run.sh on <machine>. Output of -summary: <paste>"
```

Without push access, attach `results.json` to an issue or send it. The
charts and tables can be regenerated from it with
`go run ./benchmarks/batch -render`.

## Prompt for an AI coding agent

Paste this into Claude Code (or a similar agent) running **on the clean
machine**. Replace `<commit>` with the commit to measure.

````text
You are running the OpenFlange batch-size benchmark on this machine, which
is dedicated to the job. Work in your home directory.

Rules:
- Do NOT change any code of the runner or the benchmark (anything under
  cmd/, pipeline/, adapter/, stream/, std/, runner/, benchmarks/batch/*.go,
  benchmarks/batch/pipes/, benchmarks/batch/run.sh). If something fails,
  stop and report the exact command and output instead of working around it.
- Keep the machine otherwise idle while measuring: do not build, test,
  install or download anything while `run.sh` (without --quick) is running,
  and do not run several benchmarks at once.
- Only the files benchmarks/batch/results.json, benchmarks/batch/charts/*
  and benchmarks/batch/README.md may change, and only by the benchmark
  itself.
- Report real output only; never invent or edit numbers.

Steps:
1. Install the prerequisites if missing: git, Go (the version in go.mod or
   newer, from https://go.dev/doc/install), R with the jsonlite package,
   Python 3, Node.js and the DuckDB CLI. On Debian/Ubuntu:
   `sudo apt-get install -y git curl python3 nodejs r-base-core r-cran-jsonlite`
   and `curl https://install.duckdb.org | sh` (then add
   ~/.duckdb/cli/latest to PATH). On macOS:
   `brew install git go r python node duckdb` and
   `Rscript -e 'install.packages("jsonlite", repos = "https://cloud.r-project.org")'`.
2. `git clone https://github.com/openflange/openflange-go.git && cd openflange-go && git checkout <commit>`
3. `benchmarks/batch/run.sh --check` must print "prerequisites: ok". If it
   prints MISSING lines, run the install commands it shows and repeat.
4. `benchmarks/batch/run.sh --quick` must end with
   "quick: 15 cells measured and verified, 0 not measured". If it does not,
   stop and report.
5. Make sure nothing else is running (`uptime`: the 1-minute load average
   should be well below the number of CPUs; wait a few minutes if it is
   not). Then run `benchmarks/batch/run.sh` and wait for it to finish
   (estimated 15-40 minutes). Do not interrupt it.
6. `go run ./benchmarks/batch -summary`. If it reports noisy, spread or
   not-measured cells, wait until the machine is idle and measure those
   cells again once with `benchmarks/batch/run.sh -only '<regexp>' -update`
   (e.g. -only '^tidy/r/'), then run -summary again. Do not repeat more
   than twice; report what remains.
7. `git status` must show changes only in benchmarks/batch/results.json,
   benchmarks/batch/charts/ and benchmarks/batch/README.md.
8. Create a branch `bench/results-YYYY-MM-DD` (today's date), commit those
   files with the message "bench(batch): results from <CPU model, CPUs,
   RAM, OS from results.json>", push it, and open a pull request to
   openflange/openflange-go with `gh pr create`. Put the full output of
   -summary and the "Throughput" table from the README in the PR body.
   If you cannot push or open a PR, say so and give the absolute paths of
   results.json and the charts so the user can send them.
9. Report: the commit measured, the machine (from results.json), the
   duration, the -summary output, the PR URL or the file paths, and
   anything that went wrong.
````
