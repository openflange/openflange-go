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
{"version": "0.1.0", "go": "go1.27.1", "os": "linux", "arch": "amd64",
 "capabilities": {"specs": [], "adapters": [], "builtins": [], "std": [], "features": {}}}
```

`capabilities` is present with `--capabilities`. Each adapter entry has
`adapter`, `type`, `language`, `location`, `available`, `detail`.

### `init --json`

```json
{"id": "my-pipe", "created": ["/abs/my-pipe/OPENFLANGE.md", "/abs/my-pipe/tests/my-pipe.test.yaml"]}
```

## Behaviour beyond the CLI specification

- `run` binds stdin/stdout by default not only for a target with a single
  port but also for the **only required** input or output when no
  `--input` / `--output` flag is given (so a pipe with one main output and
  an optional `rejected` output works in a shell pipeline).
- `validate <pipe>` checks a pipe on its own as if the consumer granted what
  the pipe declares, and reports unset required parameters as a note rather
  than an error. `run` applies the real rules.
- `--grant` accepts `*` as a value (for example `--grant network=*`).
