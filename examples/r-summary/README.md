# r-summary — an R script as a pipe

**Question:** can I use the R script I already have as a pipe, without
rewriting it? **Yes** — a script that reads NDJSON on stdin and writes NDJSON
on stdout already *is* one. The manifest only describes it.

Needs: `Rscript` with `jsonlite` (versions pinned in [`DESCRIPTION`](DESCRIPTION)).
Commands run from the repository root.

## Input → command → output

As an ordinary Unix pipe — no OpenFlange software involved:

```sh
printf '%s\n' '{"value":10}' '{"value":20}' '{"value":30}' | Rscript --vanilla examples/r-summary/summary.R
```
```json
{"count":3,"mean":20,"median":20,"sd":10}
```

The same script through the runner (which checks the contract, the
parameters and the `subprocess` permission):

```sh
printf '%s\n' '{"value":10}' '{"value":20}' '{"value":30}' | openflange run ./examples/r-summary --grant subprocess
```
```json
{"count":3,"mean":20,"median":20,"sd":10}
```

## The awkward inputs, decided on purpose

| input | result |
|---|---|
| nothing at all | `{"count":0,"mean":null,"median":null,"sd":null}` |
| one value (`42`) | `{"count":1,"mean":42,"median":42,"sd":null}` — one value has no deviation |
| `value` missing, `null` or not a number | the run **fails** and names the record (default) |
| the same, with `--param onInvalid=skip` | the record is left out and counted in `skipped` |

```sh
printf '%s\n' '{"value":10}' '{"value":"n/a"}' '{"value":30}' | openflange run ./examples/r-summary --grant subprocess --param onInvalid=skip
```
```json
{"count":2,"mean":20,"median":20,"sd":14.142135623731,"skipped":1}
```

Without the parameter the same input stops the run (exit status 1):

```
E_RUNTIME: Rscript exited with status 1: Execution halted (node r-summary)
  stderr: Error: record 2: `value` is missing or not a number (set onInvalid=skip to leave such records out)
```

Outside the runner the parameter is the environment variable
`OPENFLANGE_PARAM_ON_INVALID=skip`.

## Good to know

- **Dataset scope.** The script reads *all* input before it answers; memory
  grows with the input. The bounded, streaming variant is
  [`../r-moving-window`](../r-moving-window).
- **Permissions.** `subprocess` only. Without `--grant subprocess` the runner
  refuses (`E_PERMISSION`, exit status 2). A subprocess is not a sandbox.
- **Pinned dependencies.** Verified with R 4.5.3 and jsonlite 2.0.0.

## Test

```sh
openflange test ./examples/r-summary
```
```
ok 9 tests passed in 1 file
```
