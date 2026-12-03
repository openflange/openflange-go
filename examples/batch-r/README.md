# batch-r — vectorised R over batches

R is fast when it works on vectors and slow when it is called once per record.
Batch mode gives an R script a bounded group of records at a time, so that
`toupper`, `nchar`, `cut` and friends run once per batch.

Two pipes do the same row-wise transformation (trim and upper-case `name`, add
`nameLength` and a `grade` for `score`):

| pipe | manifest | how a batch arrives |
|---|---|---|
| [`lines/`](lines) | `batch: {maxItems: 1000, maxWaitMs: 200}` | one JSON array per stdin line; one JSON array per stdout line |
| [`file/`](file) | `batch: {maxItems: 50000, maxWaitMs: 1000, delivery: file}` | an NDJSON file; its path arrives as `{"input", "output", "items"}` on stdin, the answer is `{"ok":true}` |

```sh
printf '%s\n' '{"name":" ada ","score":95}' '{"name":"bob","score":70}' \
  | openflange run ./examples/batch-r/lines --grant subprocess
# {"name":"ADA","score":95,"nameLength":3,"grade":"A"}
# {"name":"BOB","score":70,"nameLength":3,"grade":"C"}
openflange test ./examples/batch-r/lines
openflange test ./examples/batch-r/file
```

The core of the `lines` script:

```r
while (length(line <- readLines(con, n = 1)) > 0) {
  df <- fromJSON(line)                 # batch -> data frame
  cat(toJSON(tidy(df)), "\n", sep = "")
}
```

and of the `file` script:

```r
req <- fromJSON(line)
df  <- stream_in(file(req$input))      # NDJSON file -> data frame
stream_out(tidy(df), file(req$output))
cat('{"ok":true}\n')
```

## Batch boundaries are not semantic

The transformation here is row-wise on purpose: the result does not depend on
which records share a batch (the tests run it with `maxItems: 1` to prove it).
Do **not** compute something *across* a batch — a mean, a z-score, a rank —
in a batch pipe: batches are cut by size and time, so the answer would change
from run to run. For a statistic over the whole input declare `scope: dataset`
(see `examples/r-summary`); for groups with meaning use windows
(`examples/r-moving-window`).

Requires `Rscript` with `jsonlite` (versions in [DESCRIPTION](DESCRIPTION)).
Measurements are in `docs/performance.md`.
