# Architecture and public API

`openflange-go` is a library first; the `openflange` command is a thin layer
over it. This page shows how the packages fit together and the supported
extension points. The examples marked *tested* are compiled and run as
`example_test.go`.

```
 OPENFLANGE.md / pipeline.yaml
        │  manifest.Load, pipeline.Load        (untrusted input: safe YAML, bounded)
        ▼
 pipeline.Compile ── resolve.Resolver ── registry / lockfile
        │  validation: every error in one pass (errs.List)
        ▼
 pipeline.Plan  (explicit: nodes, edges, media types, grants, enabled ports)
        │
        ▼
 runner.Run ── adapter.Registry ── builtin (std) | starlark | exec | composite
        │  bounded stream.Pipe per edge, broadcast, cancellation
        ▼
 runner.Report
```

Rules that hold everywhere:

- **Nothing runs before validation succeeded.** `Compile` returns either a
  complete `Plan` or an `errs.List` with every problem found.
- **A plan is explicit.** The runner makes no decisions that are not in the
  plan: which ports are enabled, which outputs are discarded, which media
  type an edge uses, what each node was granted.
- **Items are immutable bytes** (`stream.Item`); batches are immutable;
  edges are bounded `stream.Pipe`s. A slow consumer blocks its producer.
- **Errors are `*errs.Error`**: a registered code (`E_*`), message, optional
  file/line/column, pipeline path, node, port and hint. Secret values never
  appear in errors, plans, reports or diagnostics.

## The engine

```go
eng := openflange.New()
```

wires the default `adapter.Registry` (the standard library and the
`starlark`, `exec` and `composite` adapters) with a resolver for local and
`std:` references. For remote references and lockfiles replace
`eng.Resolver` with a `*resolve.Resolver`:

```go
eng.Resolver = &resolve.Resolver{Registry: eng.Registry, Root: projectDir, AllowNetwork: true}
```

| Call | Purpose |
|---|---|
| `eng.Compile(ctx, target, openflange.CompileOptions) (*pipeline.Plan, error)` | target: pipe directory, manifest, `pipeline.yaml` or a reference such as `std:filter` |
| `eng.CompileManifest(ctx, m, opts)` | the same for an in-memory `*manifest.Manifest` |
| `eng.Run(ctx, plan, runner.Options) (*runner.Report, error)` | execute; the report is returned even when the run failed |
| `eng.NewFunc(ctx, m, params) (*runner.Func, error)` | a function-like pipe as a scalar function |
| `eng.Capabilities()` | what this runner supports |

`CompileOptions` carries what the *consumer* decides: `Params`, `Grants`
(or `Trusted`), `DisabledOutputs`, `DisconnectedInputs`, and the `Env` /
`Secrets` lookups used by `$env` and `$secret` bindings. `ValidateOnly`
tolerates secret values that are not available (a plan for inspection never
contains them anyway).

## Running a plan with in-memory streams and preview taps (*tested*: `Example`)

```go
plan, err := eng.Compile(ctx, "./examples/email/normalize-and-mask-email-branching", openflange.CompileOptions{})

masked, normalized := &stream.Collector{}, &stream.Collector{}
preview := runner.NewPreview(20)            // first 20 items of every output port
report, err := eng.Run(ctx, plan, runner.Options{
    Inputs:   map[string]stream.Reader{"email": stream.FromItems(stream.String("Alice@Example.COM"))},
    Outputs:  map[string]stream.Writer{"masked": masked, "normalized": normalized},
    Tap:      preview,
    Progress: func(s runner.Snapshot) { /* live counters, every ProgressInterval */ },
})
preview.Items(runner.TapPoint{Node: "lowercase", Port: "text"})
```

- `Inputs` / `Outputs` are keyed by the plan's external port names
  (`plan.Inputs`, `plan.Outputs`). Any `stream.Reader` / `stream.Writer`
  works: `stream.NewDecoder(mediaType, ioReader)`, `stream.NewEncoder`,
  `stream.FromItems`, `stream.Collector`, `stream.Discard`, or your own.
- An unbound required output is an error (`E_UNCONNECTED`) unless
  `DiscardUnbound` is set; an unbound optional output is simply not
  produced.
- A `Tap` sees every batch written to a node output or read from a pipeline
  input. `Observe` runs on the producing goroutine, so it must be quick and
  must not retain more than it needs; returning `false` stops observation of
  that point. `runner.Preview` is the ready-made bounded implementation.
- Cancelling `ctx` stops the run: the report's state is `cancelled`, child
  processes are terminated and all goroutines have exited when `Run`
  returns.
- `Report` marshals to the run-report JSON of the specification. `Inputs`,
  `Outputs`, `Buffers` (capacity and high-water mark per edge) and
  `Duration` are extra fields for Go callers.

## Function-like pipes (*tested*: `ExampleEngine_NewFunc`)

A pipe with one input, one output, `cardinality: one-to-one` and
`deterministic: true` (`Manifest.IsFunctionLike()`) can be called per item:

```go
f, err := eng.NewFunc(ctx, m, params)   // compiled once
defer f.Close()
out, err := f.Call(ctx, stream.String("Alice"))
```

Starlark expression pipes are evaluated directly on the calling goroutine
(about 1 µs per call); every other implementation is driven through a
long-running single-node plan. A `Func` is for sequential use.

## Registering a builtin pipe (*tested*: `ExampleEngine_registerBuiltin`)

A builtin is a Go function with an ordinary manifest:

```go
m, err := manifest.Parse(doc, manifest.ParseOptions{}) // implementation: {type: builtin, name: "builtin:acme/reverse"}
err = eng.Registry.RegisterBuiltin(&adapter.Builtin{
    Name:     "builtin:acme/reverse",
    Manifest: m,
    Check:    func(ctx context.Context, n *adapter.Node) error { /* validate n.Params; may set n.Prepared */ },
    Run:      func(ctx context.Context, n *adapter.Node, io *adapter.IO) error { /* ... */ },
})
```

- The name must start with `builtin:` (applications) or `std:` (reserved
  for the standard library). Registering a name again replaces the pipe.
- `Check` runs at validation time and reports parameter problems as
  `E_PARAM`. `Permissions`, when set, returns permissions derived from the
  parameters (the way `std:file-source` needs `filesystem.read` for its
  `path`).
- `Run` reads `io.In(port)` (or `io.Ins(port)` for a variadic input) until
  `io.EOF` and writes batches to `io.Out(port)`. Check `io.Enabled(port)`
  before doing work for an optional output. Return when the inputs are
  exhausted; the runner closes the outputs. Return `ctx.Err()` promptly on
  cancellation. A write that returns `stream.ErrClosed` means no consumer
  wants more data: stop and return nil.
- The pipe is then referenced as `pipe: builtin:acme/reverse` in pipelines
  and can be compiled directly by that name.

## Registering an adapter

An adapter executes one kind of `implementation`:

```go
type Adapter interface {
    Name() string
    Supports(impl *manifest.Implementation) bool
    Location(impl *manifest.Implementation) Location // adapter.LocalGo | Subprocess | RemoteHTTP
    Capabilities() []Capability
    Check(ctx context.Context, n *Node) error   // validation time; may fill n.Prepared
    Run(ctx context.Context, n *Node, io *IO) error
}

eng.Registry.Register(myAdapter)
```

Adapters registered later are asked first, and registering an adapter whose
`Name()` is already present replaces it, so an application can override a
default. `Node` gives the adapter everything the plan decided: the manifest,
resolved parameters, secrets (never log them), the node's grants, the
negotiated media type of each port and `BaseDir` for relative paths.

Optional interfaces:

- `adapter.PermissionDeriver` — permissions that depend on parameters.
- `adapter.ScalarAdapter` — a direct per-item path used by `runner.NewFunc`.

A remote adapter (HTTP Pipe Protocol) is an `Adapter` whose `Supports`
accepts `type: http` and whose `Location` is `adapter.RemoteHTTP`; the compiler
already checks the `network` permission of such nodes against the declared
URL's host. It is not included in v0.1.

## Extending the exec adapter with extra port transports

The exec adapter runs executables and scripts with the CLI protocol. Out of
the box it connects one input to stdin and one output to stdout and refuses
anything else with `E_UNSUPPORTED`. Further ports are provided by an
`exec.ExtraPorts` implementation:

```go
type ExtraPorts interface {
    Start(ctx context.Context, n *adapter.Node, io *adapter.IO, inputs, outputs []string) (ExtraSession, error)
}
type ExtraSession interface {
    Port(name string) PortConfig          // {enabled, transport, url, mediaType} written to the config file
    Token() string                        // per-execution credential; only ever written to the 0600 config file
    Finish(ctx context.Context, procErr error) error
    Close() error
}

ex := exec.New()
ex.Extra = myEndpoints
eng.Registry.Register(ex)                 // replaces the default "exec" adapter
```

`Start` is called once per node execution with the names of the enabled
ports that do not fit stdin/stdout. It starts whatever serves them (for the
multi-port CLI endpoint protocol: a loopback HTTP listener), reading from
`io.In(name)` and writing to `io.Out(name)`. The adapter writes
`OPENFLANGE_CONFIG` (`exec.Config`) including each `Port(name)` and the
token, starts the process, and after it exits calls `Finish` (complete the
streams; report the first transport error) and always `Close`.
`Adapter.Capabilities` (and `openflange version --capabilities`) reports
the extra transport when `Extra` is set.

What the exec adapter guarantees regardless of transport: the command is
started directly (never through a shell), relative commands cannot leave the
package directory, the environment is reduced to a small allow-list plus
`OPENFLANGE_*`, the granted variables and `OPENFLANGE_PARAM_*` (secret
parameters are passed only through the config file), the process runs in its
own process group and is sent SIGTERM then SIGKILL after `Grace` on
cancellation, and stderr is captured as bounded diagnostics.

## References and lockfiles

`resolve.Resolver` implements `pipeline.Resolver` for local, `std:`,
`builtin:`, `npm:`, `git:`, registry and HTTPS definition references.

```go
r := &resolve.Resolver{Registry: eng.Registry, Root: dir, AllowNetwork: true}
lock, err := r.LockAll(ctx, []string{dir})   // resolve everything, compute integrity
lock.Path = filepath.Join(dir, resolve.LockFileName)
err = lock.Save()

r.Lock, r.Locked = lock, true                // from now on: only locked versions, verified
err = r.Verify(ctx, []string{dir})           // E_LOCK on any difference
```

Integrity is `sha256-` over `<path> 0x00 <byte length> 0x00 <content>` for
every file of the package in sorted path order (`resolve.Integrity`).

## Portable tests

```go
sum, err := pipetest.Run(ctx, "./examples", pipetest.Options{Registry: eng.Registry, Resolver: eng.Resolver, EvalExpr: openflange.EvalExpr})
```

runs every `*.test.yaml` below the target and returns per-test results with
structured failures (expected/actual item, index, port).

## Concurrency model

Each node runs in one goroutine (subprocess nodes add I/O pumps). An output
with one consumer is wired straight to that consumer's bounded pipe; an
output with several consumers gets a broadcast goroutine that writes each
batch to every live branch, so the slowest branch sets the pace and memory
stays bounded. A consumer that returns early closes its side; when every
consumer of an output is gone the producer's next write returns
`stream.ErrClosed` and the producer stops (this is how `std:limit` ends an
endless source). The first node error cancels the run; the report says
which node failed and whether output had already been produced
(`partialOutput`).

Known gap: the runner does not detect a pipeline that blocks itself, such as
`std:merge` in `concat` mode over two branches of the same broadcast when
the waiting branch outgrows its buffer.
