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

The HTTP Pipe Protocol client, `adapter/httppipe`, is such an adapter: it
accepts `type: http`, its `Location` is `adapter.RemoteHTTP`, and it is
registered by `openflange.New()`. See [Remote pipes](#remote-pipes-http-pipe-protocol).

## Extending the exec adapter with extra port transports

The exec adapter runs executables and scripts with the CLI protocol. One
input goes to stdin and one output to stdout; every further enabled port is
served by `exec.Endpoints` (the default `Extra` of `exec.New()`), the
multi-port CLI endpoint protocol: one loopback HTTP listener per node
execution on `127.0.0.1:<random port>`, `GET /inputs/<name>` and
`POST /outputs/<name>`, authorised by a random per-execution bearer token
that is written only to the 0600 config file. A request with another `Host`
is refused (DNS rebinding), each port accepts one attachment, an output POST
that is cut off fails the node with `E_PROTOCOL`, and an enabled output that
was never posted is an empty completed stream after exit 0. An adapter built
as `&exec.Adapter{}` has no transport and refuses additional ports with
`E_UNSUPPORTED`. Another transport is an `exec.ExtraPorts` implementation:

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

ex := exec.New()                          // Extra: exec.NewEndpoints()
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

## Batch mode

A manifest may declare `batch: {maxItems, maxWaitMs, delivery}` (pipe
specification 5.7). Only `executable` and `script` implementations can; a Go
builtin already reads `stream.Batch` values and controls its own reads.

| Piece | Where |
|---|---|
| `manifest.Batch`, `manifest.BatchOverride`, `Batch.Tighten` | declared settings, consumer overrides (a node, `CompileOptions.Batch`, a test's `batch`) — tighten only, `E_PARAM` otherwise |
| `pipeline.Node.Batch` | the effective settings, in the plan document |
| `stream.Slicer` | the batcher: a `stream.Reader` whose every `Read` is one batch |
| `adapter.BatchAdapter` | optional adapter interface; without it a batch-mode pipe is `E_UNSUPPORTED` |
| `adapter.IO.BatchIn(n)`, `IO.SetSpool` | what an adapter reads; hook to take items as they accumulate (returning `kept` makes the slicer drop its copy: `stream.SpooledBatch`) |
| `pipeline.Options.NodeBatch`, `manifest.ParseBatchFlag` | `--batch [node=]maxItems[,maxWaitMs]`: settings addressed to nodes by path, tighten only |
| `stream.SlicerStats`, `runner.BatchReport` | per-node batch statistics in the run report (`batch`) |
| `runner.Options.Clock` | injected clock for the `maxWaitMs` timers (tests) |

`stream.Slicer` implements the delivery rule with **two slots**: the batch
*in flight* (returned by the last `Read`, being processed) and the batch
*accumulating*. A helper goroutine reads upstream into the accumulating batch
the whole time. `Read` — the adapter saying "the previous batch is done" —
returns the accumulating batch as soon as it is ready: full, or `maxWait`
elapsed since its first item (also when that item arrived during
processing), or end of input. A ready batch keeps growing up to `maxItems`
until it is asked for. When it is full and the consumer is busy the helper
stops reading: backpressure, and never more than 2 × `maxItems` items.

```go
s := stream.NewSlicer(reader, 100, 200*time.Millisecond)   // usable on its own in any Go host
defer s.CloseRead()
for {
	batch, err := s.Read(ctx)   // 1..100 items
	…
}
```

Adapters and batches:

- `adapter/starlark` calls `process_batch(items, params)` once per `Read`.
- `adapter/exec` (`batchio.go`) frames batches for a process and waits for
  the answer to one batch before it sends the next:
  - `delivery: lines` — one JSON array per stdin line, exactly one JSON array
    per stdout line;
  - `delivery: file` — `IO.SetSpool` writes the accumulating batch to an
    NDJSON file while the previous one is processed; a long-running process
    gets `{"input","output","items"}` lines and answers `{"ok":true}`; a
    command containing `{batch.input}` is started once per batch
    (`runPerBatch`). The files live in a `batch/` subdirectory of the node's
    private temporary directory, which is removed when `Run` returns. The
    spool keeps the items (`kept == true`), so a file-delivery batch exists
    on disk only: the runner's memory does not grow with `maxItems`
    (`TestBatchFileDoesNotHoldTheBatchInMemory`: 200,000 records in one
    batch, heap growth about a seventh of the payload). `batchCheck`
    refuses file delivery at compile time (`E_UNSUPPORTED`, with the
    directory and a hint) when `TMPDIR` is missing, not writable or has
    characters that are unsafe in a command line.
  - An answer line is split in place (`Item.ValidElements`): the line
    reader has validated it, and the items share its memory.
  - On a `windows` input one window frame is one item of a batch.
- **Usage endpoint** (`endpoints.go`, `/usage`): the loopback session that
  serves additional ports also accepts usage counters; it is started for a
  single-port pipe only when the manifest says `implementation.usage:
  true`. Bodies are size-limited, parsed all-or-nothing and never logged;
  a bad report is answered with a status code and never fails the node.
- `cardinality: one-to-one` is checked per batch by the adapter (the runner
  cannot know which outputs answer which batch).
- `Engine.NewFunc` forces `maxWaitMs: 0` for a batch-mode function-like pipe:
  a scalar call is never held back.

## Remote pipes (HTTP Pipe Protocol)

**Client** — `adapter/httppipe`. A node whose manifest says
`implementation: {type: http, url: https://host/base, pipe: id}`, or whose
`pipe:` is `https://host/base/pipes/<id>`, runs on that server. Per node
execution the adapter fetches the definition and checks it against the local
contract (`E_PROTOCOL` when a port is missing, has another kind, or the
remote requires a port the contract lacks), opens a session with the enabled
ports and the parameters, attaches every output (`GET`) and input (`POST`,
chunked) concurrently, and finally reads the session status, which decides
the outcome: `failed` and `cancelled` become the node's error with the
remote's code, message and port. The session is `DELETE`d when the node is
cancelled, fails locally, or every local consumer has gone away. The node's
report carries `usage.http` (`server`, `pipe`, `version`, `revision`, final
`state`, the server's port counters) — never a session id or token.

Rules it enforces: the node needs `network: [host:port]` and
`remoteData: [host]` (the error names the exact `--grant` flags); HTTPS only,
plain HTTP for loopback hosts; public names that resolve to private address
ranges are refused (`internal/safehttp`); redirects are never followed; JSON
responses are bounded to 1 MiB. The bearer token is the single secret the
manifest declares under `permissions.secrets` (bound on the node with
`secrets: {NAME: {$secret: REF}}`), or `httppipe.Adapter.Credentials` /
`resolve.Resolver.Credentials` per `host:port` (the CLI's
`--credential host=ENV_NAME`). It is sent only in the `Authorization`
header.

```go
eng := openflange.New()                                   // registers httppipe.New()
eng.Registry.Register(&httppipe.Adapter{Credentials: func(hostport string) (string, bool) { … }})
```

**Server** — `httpserver`. A `Server` is an `http.Handler`:

```go
srv := httpserver.New(httpserver.Config{Registry: eng.Registry, Resolver: eng.Resolver,
    EvalExpr: openflange.EvalExpr, Grants: grants, Token: token})
info, err := srv.Add(ctx, "./examples/email/pipes/lowercase") // or AddDir, AddManifest
err = srv.Serve(ctx, listener)                              // until ctx is done; cancels sessions
```

Every session compiles the pipe with the client's parameters and port
selection and runs it with `runner.Run`; each port is a bounded
`stream.Pipe` between the HTTP request and the run, so a slow output reader
blocks the pipe and a slow pipe stops the server reading the input. Served
pipes run with exactly `Config.Grants`/`Trusted`. Limits: `IdleTTL`
(expiry before attachment and the deadline for attaching the remaining ports
once started), `Retention` (terminal sessions, then `410`), `MaxDuration`,
`MaxSessions` (`429`), `MaxRequestBytes`, `MaxInputBytes`. A failed or
cancelled session aborts its open output responses (the client sees a
truncated transfer) — the `OpenFlange-Status: completed` trailer is sent
only on a normal end, and the session status is authoritative either way.
Requests with any query string are rejected with `400`, so that a credential
can never be put in a URL.

## References and lockfiles

`resolve.Resolver` implements `pipeline.Resolver` for local, `std:`,
`builtin:`, `npm:`, `git:`, registry and remote pipe (`https://…/pipes/<id>`)
references. A remote reference resolves to the served definition bound to an
`http` implementation on that server; its lock entry records the definition's
`version` and `revision` and the integrity of the served bytes, and a
`--locked` run still fetches the definition to verify it (`--offline` refuses).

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

`std:merge` in `concat` mode reads its producers one after the other, so two
producers that descend from one source (two branches of a broadcast, two
outputs of one node, or the same pipeline input) would deadlock as soon as
the stream outgrows the bounded buffers. The compiler refuses that shape
with `E_UNSUPPORTED` and suggests `mode: interleave`. Known gap: there is no
general run-time detection of a pipeline that blocks itself (the std
specification asks for `E_RESOURCE` at run time); a custom pipe that reads
its inputs strictly in sequence can still stall behind a broadcast.
