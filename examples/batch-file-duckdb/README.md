# batch-file-duckdb — a file-in/file-out tool, started once per batch

Many tools already do "read a file, write a file". With batch **file
delivery** such a tool becomes a pipe without a line of glue code:

```yaml
batch:
  maxItems: 50000
  maxWaitMs: 1000
  delivery: file
implementation:
  type: executable
  command: [duckdb, -no-init, -bail, -c,
            "copy (select …, qty * unitCents as netCents, … from read_json('{batch.input}', …)) to '{batch.output}' (format json)"]
```

Because the command contains `{batch.input}`, the runner starts it **once per
batch**:

1. it writes the batch to a private NDJSON file (one record per line) while
   the previous batch is still being processed;
2. it substitutes the absolute paths for `{batch.input}` and `{batch.output}`
   inside the arguments — plain text substitution, no shell; `{{` is a literal
   `{` (used above for DuckDB's `columns = {…}`);
3. exit status 0 means the batch is done; the output file is read back,
   checked (NDJSON, same number of records because the pipe is one-to-one)
   and both files are deleted.

Without `{batch.output}` the batch's output would be read from standard
output instead.

```sh
printf '%s\n' '{"id":1,"qty":2,"unitCents":1250,"taxRate":0.2}' \
  | openflange run ./examples/batch-file-duckdb --grant subprocess
# {"id":1,"qty":2,"unitCents":1250,"taxRate":0.2,"netCents":2500,"taxCents":500,"grossCents":3000}
openflange test ./examples/batch-file-duckdb
```

## Things to know

- **A process start per batch.** DuckDB starts in a few tens of
  milliseconds; that is negligible for 50,000 records and ruinous for 10. Use
  large batches, or a long-running process (`examples/batch-r/file`).
- **Batch boundaries are not semantic.** The query here is row-wise: every
  output row depends on one input row. Do *not* put a `GROUP BY`, a window
  function or `ORDER BY` over the batch into a batch pipe — the batches are cut
  by size and time, so `sum(total) … group by customer` would give one partial
  total per batch. For an aggregate over the whole input declare
  `scope: dataset` instead (`examples/duckdb-sql/total-by-customer`).
- The batch directory is private to the node (mode 0700 under `TMPDIR`) and is
  removed when the node ends, however it ends. No `filesystem` permission has
  to be declared for it. It is not a sandbox.

Requires the `duckdb` CLI (verified with DuckDB 2.0.1). Throughput is in
`docs/performance.md`.
