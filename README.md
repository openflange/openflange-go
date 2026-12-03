# openflange-go

The Go reference implementation of [OpenFlange](https://openflange.org/) v0.1:
an SDK, a bounded streaming runner and the standalone `openflange` command.

OpenFlange describes **pipes** — small, typed stream processors declared in an
`OPENFLANGE.md` manifest — and **pipelines** that connect them. This repository
validates, plans, tests and runs both, with no other product required.

> Status: **v0.1, experimental.** Local repository only; nothing here is
> published or deployed. The specification lives in the sibling `spec`
> repository. See the [status table](#status) for what works and what does not.

## Quick start

```sh
go build -o openflange ./cmd/openflange

printf '"Alice@Example.COM"\n' | ./openflange run ./examples/email/normalize-and-mask-email
# "a***e@example.com"

./openflange validate ./examples/email/normalize-and-mask-email-branching --plan
./openflange inspect  ./examples/email/pipes/mask-email
./openflange test     ./examples
./openflange init     ./my-pipe        # scaffold a working pipe with a test
```

Data goes to stdout, diagnostics to stderr; colour only on a terminal
(`NO_COLOR` and `--no-color` are honoured); every reporting command accepts
`--json`. Exit status: `0` success, `1` a run or test failed or was cancelled,
`2` usage or validation error (nothing ran). `openflange help <command>` shows
flags and examples; [docs/cli.md](docs/cli.md) documents the JSON shapes.

Errors are meant to be acted on — every problem in one pass, with a location
and a suggestion:

```
E_REF: unknown pipe "std:mapp" (pipeline.yaml:15:5, at nodes.shout.pipe)
     |
  15 |     pipe: std:mapp
     |     ^
  hint: did you mean `std:map`?
```

## Use as a library

```go
eng := openflange.New() // standard library + Starlark, exec and composite adapters
plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email", openflange.CompileOptions{})
out := &stream.Collector{}
report, err := eng.Run(ctx, plan, runner.Options{
    Inputs:  map[string]stream.Reader{"email": stream.FromItems(stream.String("Alice@Example.COM"))},
    Outputs: map[string]stream.Writer{"email": out},
})
```

[docs/architecture.md](docs/architecture.md) describes the packages and how to
register a builtin pipe or an adapter, run a plan with in-memory streams and
preview taps, call a function-like pipe as a scalar function, and add port
transports to the exec adapter. `example_test.go` holds the same examples as
tested code.

| Package | Purpose |
|---|---|
| `openflange` (root) | `Engine`: everything wired together |
| `manifest` | parse and validate `OPENFLANGE.md`; permissions; safe paths; attribution |
| `pipeline` | parse `pipeline.yaml`, compile to an explicit `Plan`, compatibility checks |
| `runner` | execute a `Plan`: bounded buffers, broadcast, cancellation, run report, preview taps, `Func` |
| `stream` | lossless JSON items, batches, bounded pipes, NDJSON / CSV / text codecs |
| `adapter` | adapter interface, registry, builtin pipes |
| `adapter/starlark`, `adapter/exec`, `adapter/composite` | in-process Starlark; subprocesses (CLI protocol, multi-port endpoints); nested pipelines |
| `adapter/httppipe` | HTTP Pipe Protocol client: remote pipes as nodes |
| `httpserver` | HTTP Pipe Protocol server (`openflange serve`), an `http.Handler` |
| `std` | the 28 standard pipes with their embedded manifests |
| `resolve`, `registry` | references, `openflange.lock.yaml`, registry index |
| `pipetest` | portable tests (`*.test.yaml`) |
| `conformance` | harness for the spec repository's fixtures |
| `errs` | structured errors and the `E_*` code registry |

## Status

Verified by this repository's tests unless noted. "Not implemented" means the
runner refuses with `E_UNSUPPORTED` rather than pretending.

| Area | Status | Notes |
|---|---|---|
| Manifests: safe YAML, schema rules, attribution link, safe paths | implemented | all errors reported in one pass |
| `cardinality` / `deterministic`, function-like pipes | implemented | one-to-one enforced at run time; `runner.NewFunc` |
| String parameter constraints (`minLength`, `maxLength`, `pattern`) | implemented | |
| Pipelines: consumer-side mappings, broadcast, variadic inputs, discard, optional ports | implemented | |
| Composite pipes (pipeline as implementation), any depth | implemented | cycle detection; children bounded by parent grants |
| Parameter bindings `$param`, `$env`, `$expr`; secrets by reference | implemented | secret values never reach plans, reports or logs |
| Execution plan (`validate --plan`, `--json`) | implemented | validated against the spec's plan schema in tests |
| Runner: bounded buffers, backpressure, cancellation, timeouts, run report | implemented | 1M-record and bounded-memory tests; goroutine-leak checks |
| Starlark expressions and scripts | implemented | in-process; step-limited; **no memory limit** |
| Executables and scripts (`python`, `node`, `r`) over the CLI protocol | implemented | stdin/stdout plus the multi-port endpoint protocol below |
| Batch mode (`batch: {maxItems, maxWaitMs, delivery}`) | implemented (experimental) | Starlark `process_batch`; executables: one JSON array per line, or NDJSON batch files (long-running process or one process per batch); two-slot accumulation; see [docs/performance.md](docs/performance.md#batch-mode) for where it helps |
| Multi-port CLI endpoint protocol | implemented | loopback HTTP endpoints, per-execution token in the 0600 config file; tested with a Go helper and with `sh` + `curl` |
| `http` implementations and `https://…/pipes/<id>` references (HTTP Pipe Protocol client) | implemented | needs `network` + `remoteData` grants; HTTPS only (HTTP for loopback); lockable |
| `openflange serve` (HTTP Pipe Protocol server), package `httpserver` | implemented | plain HTTP: TLS termination is the operator's job; see [docs/cli.md](docs/cli.md#openflange-serve) |
| `wasm` implementations | not implemented | `E_UNSUPPORTED` |
| Standard library: 28 pipes | implemented | manifests match the std v0.1 spec |
| Windows (`std:window`, `std:window-processing-time`) | implemented | proposed feature of the spec |
| Arrow IPC (`std:ndjson-to-arrow`, `std:arrow-to-ndjson`) | implemented | subset of types; build with `-tags openflange_noarrow` to omit |
| Permissions: declare / grant / refuse | implemented | **not a sandbox**: a granted subprocess is not confined |
| Run-time validation of items against port schemas | not implemented | off by default in the spec; use `std:validate-schema` |
| References: local, `std:`, `npm:`, `git:` | implemented | npm and git tested against a fake npm and `file://` repositories only |
| Registry references and `search` | implemented | the default registry is `https://openflange.com/index.json` (live); a local index path works offline |
| `pypi:`, `cran:`, `oci:` references | not implemented | `E_UNSUPPORTED` |
| Lockfile, `--locked`, integrity | implemented | spec worked example pinned in a test |
| Portable tests (`openflange test`) | implemented | |
| Conformance fixtures of the spec repository | passing | 130 manifests, 88 pipelines, 52 run files (279 tests); see below |
| Platforms | Linux tested | process-group handling is Unix-only; other systems are untested |

Known limitations:

- `std:merge` in `concat` mode over two branches of one upstream stream can
  stall once the buffer of the waiting branch is full (the runner has no
  deadlock detection); cancel the run or use `interleave`.
- Numbers that pass through Starlark arithmetic follow Starlark's types
  (exact integers, float64 otherwise). Items passed through unchanged keep
  their bytes.
- Subprocess pipes run with a minimal environment and are killed as a process
  group, but they are **not sandboxed**; `--trusted` and `--grant` are consent,
  not confinement.

## Conformance

```sh
go test ./conformance -v                                  # finds ../spec next to this repository
go test ./conformance -v -spec-dir "$PWD/../spec/conformance"   # or name it (relative paths are relative to ./conformance)
```

runs every manifest, pipeline and run fixture of the specification repository
and prints a pass/fail table. Without the fixtures the tests are skipped with
a message.

## Development

```sh
go build ./... && go vet ./... && go test -race ./...
go test -run '^$' -bench . .          # benchmarks, see docs/performance.md
```

The race detector needs a C toolchain (`CGO_ENABLED=1`).

## Security

Manifests, pipelines, packages and stream data are treated as untrusted
input: a safe YAML subset, bounded sizes and depths, no path may leave its
package, no shell is ever involved in starting a process, fetches are
HTTPS-only and refuse private address ranges, and nothing runs that the
consumer has not granted. Please report problems privately to the maintainers
before publishing them.

## Licence

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
