# Batch-size benchmarks

What does [batch mode](../../docs/performance.md#batch-mode) buy, and at
which batch size? This directory measures it end to end: the **same
row-wise transformation** written in R, Python, Node.js, DuckDB SQL and
Starlark, run by the real `openflange` binary

- without batch mode (one record per call),
- with batches as **array lines** (`delivery: lines`) of at most 1, 10, 100,
  1,000 and 10,000 records,
- with batches as **files** (`delivery: file`) of at most 100, 1,000 and
  10,000 records — and 100,000 for DuckDB, which is started once per file,

plus one scenario that is the reason batch mode exists: a pipe whose every
**call costs 5 ms**, however many records the call carries.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/throughput-dark.svg">
  <img src="charts/throughput-light.svg" alt="Line charts of median records per second against maxItems on logarithmic axes, one line per runtime: array lines on the left (R, Python, Node.js, Starlark), batch files on the right (R, Python, Node.js, DuckDB). The numbers are in the tables below.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="charts/slow-call-dark.svg">
  <img src="charts/slow-call-light.svg" alt="Line chart of median records per second against maxItems for a Python pipe that sleeps 5 ms per call, with the ceiling of 200 calls per second times maxItems. The numbers are in the tables below.">
</picture>

Machine-readable results: [`results.json`](results.json). The charts
([`charts/`](charts)) and the tables below are generated from it.

## Results

<!-- BEGIN GENERATED RESULTS (go run ./benchmarks/batch -render) -->
<!-- END GENERATED RESULTS -->
