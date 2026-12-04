# The `openflange` command: output contract

`openflange help` and `openflange help <command>` are the reference for
commands, flags and examples. This page documents what scripts may rely on.

## Streams, colour, exit status

- **stdout carries data only**: the records of a run, or the one JSON
  document of a reporting command given `--json`. Everything else
  (diagnostics, progress, summaries, notices) goes to stderr.
- Colour, symbols and the live status line appear only when the stream is a
  terminal. `NO_COLOR` (any value) or `--no-color` disables them. Piped
  output is plain, one finding per line, and starts with the error code:

  ```
  E_PARAM: unknown parameter "charcter" (pipeline.yaml:13:7, at nodes.mask.parameters.charcter)
  ```

  followed by indented context lines (source snippet with a caret, `hint:`).
- `--quiet` prints errors only; `--verbose` adds debug diagnostics.
- Exit status: **0** success · **1** a run failed or was cancelled, or a test
  failed · **2** usage or validation error — nothing was executed.
- Ctrl-C cancels a run: child processes are terminated, temporary files
  removed, `cancelled` is printed and the status is 1.
- A closed stdout (`openflange run … | head -1`) ends the run quietly with
  status 0.

## JSON shapes (`--json`)

Members may be added in later versions; members listed here keep their
meaning within v0.x.

### Errors (every command)

A command that cannot do its work prints, on stdout:

```json
{"ok": false, "errors": [ <error>, ... ], "warnings": [ <error>, ... ]}
```

`<error>`:

| Member | Type | |
|---|---|---|
| `code` | string | `E_*` or `W_SCHEMA`, from the specification's registry |
| `message` | string | one sentence, no location |
| `file`, `line`, `column` | string, int, int | source position, when known |
| `path` | string | location inside the document, e.g. `nodes.mask.inputs.email` |
| `node`, `port` | string | for run-time errors |
| `hint` | string | a concrete suggestion |
| `details` | object | code-specific data |

All but `code` and `message` are optional.

### `validate [--plan] --json`

```json
{"valid": true, "errors": [], "warnings": [], "plan": { ... }}
```

`plan` is present with `--plan` when the target is valid. It follows the
plan schema of the pipeline specification (`spec`, `nodes` keyed by node id
with `pipe`, `resolved`, `version`, `adapter`, `location`, `parameters`,
`enabledInputs`, `enabledOutputs`, `discardedOutputs`; `edges` with `from`,
`to`, `mediaType`, `conversion`; `inputs`; `outputs`; `warnings`) plus
these additions: `target`, `pipe`, `order` (execution order), `parameters`,
and per node `pipeId`, `implementation`, `language`, `grants`, and `plan`
for a nested pipeline. Values of secret parameters are `"<redacted>"`.

### `run --json`

Data still goes to stdout. The run report is written to **stderr** as one
JSON document (the same document `--report <file>` writes):

```json
{"runId": "…", "state": "completed|failed|cancelled", "startedAt": "RFC 3339",
 "durationMs": 12, "partialOutput": false, "error": <error>,
 "nodes": {"<id>": {"state": "…", "durationMs": 3, "error": <error>,
            "ports": {"inputs":  {"<port>": {"state": "…", "records": 1, "bytes": 7}},
                      "outputs": {"<port>": {"state": "…", "records": 1, "bytes": 7}}}}},
 "conversions": []}
```

Errors found before the run starts use the error shape above, on stdout.

### `inspect --json`

The pipe's definition as declared (`spec`, `id`, `version`, `title`,
`description`, `inputs`, `outputs`, `parameters`, `implementation`,
`permissions`, `cardinality`, `deterministic`, …) plus: `pipeKind`
(`pipe` | `source` | `sink`), `functionLike`, `effectiveCardinality`,
`inputOrder`, `outputOrder`, `requiredPermissions`, `location`, `run` (a
command line that runs it).

### `test --json`

```json
{"passed": 4, "failed": 0, "files": 1,
 "results": [{"file": "…", "name": "…", "line": 4, "passed": true, "durationMs": 0,
              "status": "completed", "error": "E_RUNTIME",
              "failures": [{"port": "text", "message": "…", "diff": "…"}]}],
 "errors": [ <error> ]}
```

`status` and `error` are what the run actually did; `failures` is present
for a failed test; `errors` lists test files that could not be loaded.

### `resolve --json`, `update --json`

```json
{"lockfile": "/abs/openflange.lock.yaml", "added": 4, "changed": 0,
 "dependencies": [{"ref": "./pipes/lowercase", "resolved": "pipes/lowercase",
                   "version": "0.1.0", "integrity": "sha256-…"}]}
```

### `search --json`

```json
{"registry": "<location>", "query": "email", "results": [ <registry entry>, ... ]}
```

### `version --json`

```json
{"version": "0.0.2", "go": "go1.27.1", "os": "linux", "arch": "amd64",
 "capabilities": {"specs": [], "adapters": [], "builtins": [], "std": [], "features": {}}}
```

`capabilities` is present with `--capabilities`. Each adapter entry has
`adapter`, `type`, `language`, `location`, `available`, `detail`.

### `init --json`

```json
{"id": "my-pipe", "created": ["/abs/my-pipe/OPENFLANGE.md", "/abs/my-pipe/tests/my-pipe.test.yaml"]}
```

### `serve --json`

One document on stdout once the listener is bound, then nothing more on
stdout:

```json
{"spec": "openflange.org/http/v0.1", "address": "127.0.0.1:8080", "url": "http://127.0.0.1:8080",
 "auth": "bearer token from OPENFLANGE_SERVE_TOKEN",
 "pipes": [{"id": "lowercase", "version": "0.1.0", "title": "Lowercase", "revision": "…",
            "target": "./examples/email/pipes/lowercase", "inputs": ["text"], "outputs": ["text"]}]}
```

With `--verbose --json` each access-log entry is one JSON line on stderr:
`{"time", "method", "path", "status", "bytes", "durationMs", "remote", "aborted"}`.

## `openflange serve`

```
openflange serve <pipe|pipeline|dir> [--addr 127.0.0.1:8080] [--base-path /v1] [--public-url URL]
                 [--grant …] [--trusted] [--max-sessions n] [--session-ttl 60s] [--max-duration d]
                 [--token T | OPENFLANGE_SERVE_TOKEN] [--insecure-no-auth] [--verbose] [--json]
```

- **What is served.** A pipe directory, a `pipeline.yaml` (its id is the
  directory name, version `0.0.0`), a reference such as `std:filter`, or a
  directory tree, in which case every pipe found below it is served. Every
  pipe is compiled once at startup; a pipe that cannot run with the given
  grants stops the command with exit status 2.
- **Token.** `OPENFLANGE_SERVE_TOKEN` (preferred) or `--token` (visible in
  the process list; a warning says so). The value is never printed or
  logged. Without a token the command refuses any non-loopback address
  unless `--insecure-no-auth` is given. Each session also gets its own
  random token, returned once in the session response.
- **TLS.** None: the server speaks plain HTTP. Terminate TLS in a reverse
  proxy that does not buffer requests or responses and pass `--public-url`.
- **Permissions.** Served pipes run with exactly `--grant` / `--trusted`.
  Clients choose ports and parameters only.
- **Output.** The startup card (address, auth mode, pipes with versions and
  ports, ready-to-paste curl commands) goes to stderr; `--json` prints the
  document above on stdout instead; `--quiet` prints neither. `--verbose`
  adds one access-log line per finished request:
  `2026-12-03T14:10:26.123Z POST /sessions/t-rGk1…/inputs/email 204 0B 12ms 127.0.0.1` —
  session ids are abbreviated, credentials never appear.
- **Shutdown.** SIGINT or SIGTERM stops accepting requests, cancels every
  open session (their streams are aborted) and exits 0.

Talking to it with curl (replace `$BASE`; add
`-H "Authorization: Bearer $OPENFLANGE_SERVE_TOKEN"` to the first three when
the server has a token):

```sh
curl -s $BASE/pipes                                  # what is served
curl -s $BASE/pipes/lowercase                        # the definition (contract)
curl -s -X POST -H 'Content-Type: application/json' \
     -d '{"version":"0.1.0","inputs":["text"],"outputs":["text"],"parameters":{}}' \
     $BASE/pipes/lowercase/sessions > session.json   # 201: sessionId, sessionToken, urls
S=$BASE/sessions/$(jq -r .sessionId session.json); AUTH="Authorization: Bearer $(jq -r .sessionToken session.json)"
curl -s -N -H "$AUTH" $S/outputs/text &              # attach outputs first, do not wait
curl -s -H "$AUTH" -X POST -H 'Content-Type: application/x-ndjson' -T in.ndjson $S/inputs/text   # 204 at the end
wait
curl -s -H "$AUTH" $S                                # authoritative: state, error, port counters
curl -s -H "$AUTH" -X DELETE $S                      # cancel (idempotent, 204)
```

`-T` streams the body; without `-X POST` curl would send `PUT` (answered
`405`, `Allow: POST`). `scripts/http-protocol-curl-demo.sh` runs this
sequence against the email example and asserts every result.

Status codes: `400` malformed request, unknown port, bad parameter
(`E_PARAM`) or any query string · `401` missing or wrong token · `404`
unknown pipe, session or port · `405` wrong method · `406`/`415` media type ·
`409` version mismatch, second attachment, or session already over · `410`
expired or cleaned-up session · `413` input larger than the server allows ·
`422` a required port is not enabled · `429` too many sessions · `503`
shutting down. Error bodies are the usual error objects.

## Remote pipes on the client side

`openflange run`, `validate`, `inspect`, `test` and `resolve` accept
`https://host/base/pipes/<id>` (and `http://` for loopback) wherever a pipe
reference is accepted, and manifests with `implementation.type: http`.

- Record data leaves the machine, so the node needs both grants:
  `--grant network=host:port --grant remoteData=host` (or the node's
  `grants:`). The refusal names the exact flags.
- `--credential host[:port]=ENV_NAME` supplies the bearer token for a server
  from an environment variable of the runner. A value that is not a variable
  name is refused without being echoed. A manifest of type `http` can
  instead declare one secret under `permissions.secrets`; the node binds it
  with `secrets: {NAME: {$secret: REF}}`.
- `openflange resolve` locks a remote reference with the integrity of the
  served definition and its `revision`. `--locked` still fetches the
  definition (and fails with `E_LOCK` when it changed; a changed `revision`
  alone is a warning); `--offline` refuses remote pipes.
- `validate --plan` shows such nodes with `location: remote-http`.

## Behaviour beyond the CLI specification

- `run` binds stdin/stdout by default not only for a target with a single
  port but also for the **only required** input or output when no
  `--input` / `--output` flag is given (so a pipe with one main output and
  an optional `rejected` output works in a shell pipeline).
- `validate` compiles the target **exactly as `run` would** with the same
  `--input` / `--output` flags, which it accepts (nothing is read or
  written): unbound optional ports are disconnected, required ones count
  as bound. Without any `--output`, outputs the target needs are a note:

  ```
  $ openflange validate std:partition --param 'key=item["id"]' --param partitions=3
  note: run will need --output p0=<path|-> --output p1=<path|-> --output p2=<path|->
  valid: std:partition (1 node, 4 edges)
  ```

  An error about a port bound or unbound on the command line has a
  command-line hint (`--output p1=-`, `--output p1=/dev/null`, "remove
  `--output p3=…`"), in `run` as well.
- `--output name=path` and `--report path` **create missing parent
  directories** (`--output records=out/2026/a.ndjson` works in an empty
  directory). An output file is created — and truncated — before the run
  starts.
- A `script` pipe in `r`, `python` or `node` with several ports reads its
  **first-declared input** on standard input and writes its **first-declared
  output** to standard output (pipe specification 8.3); the other enabled
  ports use the loopback endpoints. `openflange inspect` prints the binding,
  and a connected input that the program never fetches from its endpoint is
  discarded with a warning that names it (CLI specification 6.3). `stdin:` / `stdout:` are keys of
  `executable` implementations only; on a script they are `E_MANIFEST`
  with a hint. (An `executable` with several ports and no `stdin`/`stdout`
  binds nothing to that stream.)
- A standalone pipeline file's inputs are always `records` (pipeline
  specification 3.6). Feeding one to a `text` input — CSV into
  `std:csv-decode`, say — is `E_SCHEMA`, and the hint says how to do it:
  give the pipeline an `OPENFLANGE.md` (`implementation: {type: pipeline}`)
  that declares the input as `kind: text`.
- `validate <pipe>` checks a pipe on its own as if the consumer granted what
  the pipe declares, and reports unset required parameters as a note rather
  than an error. `run` applies the real rules.
- `--grant` accepts `*` as a value (for example `--grant network=*`).
- `--credential host[:port]=ENV_NAME` (run, validate, inspect, test, serve)
  and the whole `serve` flag set beyond `--addr` and `--token` are additions.
- `version --capabilities` lists feature flags; `multi-port`, `http-client`
  and `http-server` say whether the three protocol pieces are present;
  `batch` says that batch mode is supported, and the adapter lines carry
  `"batch": true` for the implementation types that can declare it
  (Starlark scripts, executables and interpreter scripts).
- `inspect` shows a pipe's batch settings and how batches reach it;
  `validate --plan` shows the effective settings of every node (`batch`
  line; `"batch"` member in `--json`).
- `--batch [<node>=]<maxItems>[,<maxWaitMs>]` on `run` and `validate`
  **tightens** batch settings for one invocation (CLI specification 9.1):
  `--batch 500` or `--batch .=500` for a target pipe that declares batch
  mode, `--batch tidy=500,100` for the node `tidy` of a pipeline
  (`outer/inner` for a node inside a subpipeline), `--batch ,50` for the
  wait alone. It is applied after the node's own `batch` and can only make
  values smaller: loosening, an unknown node, and a target or node without
  batch mode are `E_PARAM` (exit status 2). `validate --plan --batch …`
  shows the result. `test --batch <maxItems>[,<maxWaitMs>]` re-runs a suite
  at another batch size: it applies to tests without a `batch` of their own
  whose target declares batch mode, and leaves every other test alone.
- The run report (`--report`, `run --json`) has a `batch` object for every
  node that ran in batch mode — `batches`, `maxBatchItems`,
  `avgBatchItems`, `maxFlushes`, `waitFlushes`, `eofFlushes`,
  `highWaterItems` (pipeline specification 10) — and `run --verbose` prints
  it under the node: `batch: 40 batches, avg 500 items (max 500); 40 full,
  0 wait, 0 eof; high water 1000`. Mostly `wait` flushes mean the producer
  is the limit, not `maxItems`; see
  [choosing maxItems and maxWaitMs](performance.md#choosing-maxitems-and-maxwaitms).
- **Usage counters.** A subprocess pipe reports counters for the run
  report's `usage` by `POST`ing JSON objects to `usage.url` of
  `OPENFLANGE_CONFIG` with the configuration's bearer token (CLI
  specification 5.3). The endpoint exists for every multi-port executable
  and, for others, when the manifest says `implementation: {…, usage:
  true}`. Numbers are summed, strings (labels such as a model name) are
  kept; bodies are never logged. One line `usage {…}` on standard error
  at the end of the run is still read, for programs that must also work
  where the endpoint is absent.
- `openflange test` understands `minLength`, `maxLength` and `pattern` on
  `text` outputs (test specification 5); `pattern` is RE2.
