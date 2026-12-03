# batch-starlark — a Starlark pipe in batch mode

`mask-email` from `examples/email`, declared with `batch: {maxItems: 256}` and
implemented as `process_batch(items, params)`.

```sh
printf '"alice@example.com"\n"bob@example.org"\n' | openflange run ./examples/batch-starlark
# "a***e@example.com"
# "b*b@example.org"
openflange inspect ./examples/batch-starlark     # shows the batch settings
openflange test ./examples/batch-starlark
```

## What batch mode is, and is not

- The runner collects items and calls the script when `maxItems` are there,
  when `maxWaitMs` has passed since the first of them arrived (0 here: never
  wait), or at the end of the input. There is no minimum size.
- While the script works on one batch the runner keeps collecting the next,
  so under load batches fill up by themselves.
- Batch boundaries mean nothing. The same items in the same order come out
  for every batch size; a pipeline node or a test may only *tighten* the
  settings (`batch: {maxItems: 16}`).

## Does it make this pipe faster?

A little: one interpreter call per 256 addresses instead of one per address
saves the call overhead, not the work per address (see
`docs/performance.md` for the measurement). Batch mode is really for pipes
that live in another process — R, Python, a database CLI — where one line or
one file per batch replaces a round trip per record: see `examples/batch-python`,
`examples/batch-r` and `examples/batch-file-duckdb`.
