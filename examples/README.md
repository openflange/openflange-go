# OpenFlange examples

Small, runnable examples. Each one answers **one question**, and its README
shows the literal input, the command and the output — copied from a real run.

Run any command from the repository root. Build the runner once:

```sh
go build -o openflange ./cmd/openflange && export PATH="$PWD:$PATH"
```

| example | the question it answers | runtime needed | status |
|---|---|---|---|
| [`email/`](email) | What do a pipe, a composite pipe and a branching pipeline look like? | none | verified |
| [`starlark-transform/`](starlark-transform) | How do I write a multi-statement transformation that runs in-process, with no permissions? | none | verified |
| [`r-summary/`](r-summary) | Can the R script I already have be a pipe, unchanged? | Rscript + jsonlite | verified |
| [`r-moving-window/`](r-moving-window) | How do I run window statistics in R without loading the whole stream? | Rscript + jsonlite | verified |
| [`duckdb-sql/`](duckdb-sql) | Can a SQL query (aggregation, window functions) be a pipe? | duckdb CLI | verified |
| [`npm-package/`](npm-package) | How do I ship a pipe as an npm package? | Node.js | verified |
| [`npm-wrapper/`](npm-wrapper) | How do I wrap a library that is already on npm, safely pinned? | Node.js, npm (network once) | verified |
| [`go-multiport-validate/`](go-multiport-validate) | How does one program write several output streams? | Go (to build it) | verified |
| [`python-http-enrich/`](python-http-enrich) | Can a pipe run on another server, behind HTTP? | python3, curl, jq | verified (plain curl, and through the runner's HTTP adapter) |
| [`llm/`](llm) | Do I need an "AI workflow" product to route data with a language model? | python3 (Rscript for one pipeline) | verified with **mock** providers |
| [`llm/llm-summarise-anthropic/`](llm/llm-summarise-anthropic) | How do I swap the mock for a real, paid model? | python3 + `anthropic` SDK, an API key | **not run** — opt-in, costs money, sends data |
| [`llm/llm-summarise-ollama/`](llm/llm-summarise-ollama) | Can the model run on my own machine? | python3, an Ollama server | **untested** against a real server |
| [`tugql/`](tugql) | Can a TugQL query feed a pipeline? | DataTug | **in development** — README only |

"verified" means: `openflange validate` and `openflange test` pass, and the
commands in the example's README were run and their output pasted in.

## Run everything

```sh
scripts/run-examples.sh        # or: go test ./examples/...
```

Both validate every manifest and run every portable test with the real
binary. An example whose runtime is missing (Rscript, duckdb, node, an
uninstalled npm dependency, a runner capability) is **skipped, visibly, with
the reason** — a skip is not a pass. With every runtime present:

```
examples: 57 passed, 0 failed, 0 skipped
```

Without R and DuckDB, the same script reports for example:

```
SKIP  test      examples/r-summary/tests/r-summary.test.yaml — needs Rscript — Rscript is not on PATH
```

A test file says what it needs on its first line (`# requires: Rscript, python3`).

## Same contract, three ways

One manifest — [`email/pipes/lowercase/OPENFLANGE.md`](email/pipes/lowercase/OPENFLANGE.md),
input `text`, output `text` — is everything a host needs. The contract does
not change with the place it runs.

**1. The command line** (available):

```sh
printf '"Alice@Example.COM"\n' | openflange run ./examples/email/pipes/lowercase
```
```json
"alice@example.com"
```

**2. HTTP** (server side planned; client side available). The HTTP Pipe
Protocol exposes the same ports as URLs: open a session, `POST` the input
`text`, `GET` the output `text`.

- *Calling* a remote pipe from a pipeline works today — see
  [`python-http-enrich`](python-http-enrich), where the remote end is a
  small standard-library Python server and the curl exchange is spelled out.
- *Serving* `lowercase` itself with `openflange serve ./examples/email/pipes/lowercase`
  is **not available in this build**: `openflange help serve` says
  "not yet implemented". When it is, the exchange is the one shown in
  `python-http-enrich/curl-demo.sh` with `lowercase` and `text` in the URLs.

**3. DataTug** (in development). DataTug imports this repository's Go
implementation rather than re-implementing the contract, so the same
`OPENFLANGE.md` is what its pipe library and designer load. Because
`lowercase` is *function-like* (one input, one output, one-to-one,
deterministic), a query language such as TugQL may also call it as a scalar
function — see [`tugql/`](tugql). Nothing DataTug-specific is in this
repository.

## Conventions used by every example

- A manifest (`OPENFLANGE.md`) with the licence (Apache-2.0), honest
  `permissions`, the processing `scope`, and `cardinality` / `deterministic`
  only where they are true.
- Portable tests in `tests/*.test.yaml`, including the awkward inputs (empty
  stream, bad records) and the permission refusal.
- Pinned dependencies wherever there are any (`DESCRIPTION`,
  `package-lock.json`, `requirements.txt`).
- Records that cannot be processed are **data** on a named output, or they
  fail the run. Nothing is dropped silently.
- Mock providers are labelled as mocks. Nothing here needs a paid service.
