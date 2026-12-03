# r-moving-window — a moving average in R, without loading the stream

**Question:** how do I run window statistics in R over a stream that never
fits in memory? **Let `std:window` cut the stream into windows and have R
answer one window at a time.**

Needs: `Rscript` with `jsonlite` (versions pinned in [`DESCRIPTION`](DESCRIPTION)).
Commands run from the repository root.

## Input → command → output

```sh
printf '%s\n' '{"value":10}' '{"value":20}' '{"value":30}' '{"value":40}' '{"value":50}' | openflange run ./examples/r-moving-window --grant subprocess
```
```json
{"index":0,"start":0,"end":2,"count":3,"mean":20}
{"index":1,"start":1,"end":3,"count":3,"mean":30}
{"index":2,"start":2,"end":4,"count":3,"mean":40}
```

`--param size=2 --param step=2` gives tumbling windows instead of sliding ones.

## How it works

```
records ─▶ std:window (size 3, step 1) ─▶ window-mean (R) ─▶ means
```

[`pipeline.yaml`](pipeline.yaml) has two nodes. `std:window` emits one
*window frame* per line — this is what the R script receives on stdin:

```json
{"window":{"index":0,"partition":null,"start":0,"end":2,"final":false,"partial":false},"items":[{"value":10},{"value":20},{"value":30}]}
{"window":{"index":1,"partition":null,"start":1,"end":3,"final":false,"partial":false},"items":[{"value":20},{"value":30},{"value":40}]}
```

[`window-mean.R`](window-mean/window-mean.R) reads **one line**, prints one
mean, flushes, and forgets the line. Memory is bounded by the window size.
Feed it one record per second and one mean per second comes out, starting
with the third record — the stream is never materialised.

## Good to know

- Only full windows are emitted (`emitPartial: false`): fewer than `size`
  records give no output.
- A `value` that is missing or not a number fails the run and names the window.
- These are *stream* windows: logical groups of records. They are not SQL
  window functions (see [`../duckdb-sql`](../duckdb-sql)) and not transport
  batches. Window framing is a **proposed** part of the specification.
- Permissions: `subprocess`, for the R node only.

## Test

```sh
openflange test ./examples/r-moving-window ./examples/r-moving-window/window-mean
```
```
ok 8 tests passed in 2 files
```
