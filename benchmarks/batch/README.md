# Batch-size benchmarks

<!-- BEGIN GENERATED RESULTS (go run ./benchmarks/batch -render) -->

Measured 2026-12-03 on commit `e4c6855ba2c6` — AMD EPYC 9655P 96-Core Processor, 8 logical CPUs, 15.6 GiB RAM, Debian GNU/Linux 13 (trixie) (Linux 6.12.118+deb13-amd64), virtualised; 1-minute load average 25.7 at the start and 18.8 at the end. openflange 0.1.0 (go1.27.1 linux/amd64); go1.27.1; R 4.5.3 (2026-03-11) with jsonlite 2.0.0; Python 3.13.5; Node.js 22.23.4; DuckDB v2.0.1. Batch files in `/tmp` (tmpfs). 1 runs per cell.

### Throughput: median records per second, by `maxItems`

| Runtime | Delivery | no batch mode | 1 | 10 | 100 | 1,000 | 10,000 | 100,000 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| R | `lines` | 1,180 | 436 | 2,720 | 3,590 | 3,500 | 5,130 | — |
| R | `file` | 1,180 | — | — | 3,220 | 5,190 | 4,320 | — |
| Python | `lines` | 21,500 | 8,640 | 19,800 | 30,100 | 10,800 | 13,600 | — |
| Python | `file` | 21,500 | — | — | 12,400 | 24,700 | 28,300 | — |
| Node.js | `lines` | 11,600 | 7,820 | 10,700 | 16,800 | 16,000 | 16,700 | — |
| Node.js | `file` | 11,600 | — | — | 15,800 | 17,700 | 15,800 | — |
| DuckDB | `file` | 9,990 | — | — | 796 | 6,130 | 10,700 | 11,000 |
| Starlark | `process_batch` | 31,600 | 17,700 | 18,600 | 30,100 | 31,200 | 36,100 | — |

The “no batch mode” column is the same transformation as a plain pipe: one record per line for R, Python and Node.js, `process(item, params)` for Starlark. For DuckDB it is **not** a streaming mode but one `duckdb` process over the whole input (`scope: dataset`) — the ceiling that per-batch invocation approaches.

### The expensive call: 5 ms per call, median records per second

| Runtime | Delivery | no batch mode | 1 | 10 | 100 | 1,000 | 10,000 | 100,000 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Python | `lines` | 180 | 166 | 1,360 | 11,000 | 18,100 | 15,400 | — |

Without batch mode the pipe makes one call per record. The ceiling of a call that takes 5 ms is 200 × `maxItems` records per second; at large batches the cost of the records themselves takes over.

### Every cell

`n` is the number of records of the run (the first `n` of the dataset); min–max are the slowest and fastest of the runs; “avg batch” is the mean batch size the run report recorded; RSS is the peak resident set size of the runner and of the largest process it started.

| Scenario | Runtime | Mode | maxItems | n | median records/s | min – max | median wall s | avg batch | runner RSS MiB | child RSS MiB |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| tidy | R | none | — | 2,000 | 1,180 | 1,180 – 1,180 | 1.69 | — | 21 | 74 |
| tidy | R | lines | 1 | 2,000 | 436 | 436 – 436 | 4.59 | 1 | 20 | 75 |
| tidy | R | lines | 10 | 2,000 | 2,720 | 2,720 – 2,720 | 0.73 | 10 | 19 | 75 |
| tidy | R | lines | 100 | 2,000 | 3,590 | 3,590 – 3,590 | 0.56 | 100 | 20 | 76 |
| tidy | R | lines | 1,000 | 2,000 | 3,500 | 3,500 – 3,500 | 0.57 | 1,000 | 20 | 76 |
| tidy | R | lines | 10,000 | 2,000 | 5,130 | 5,130 – 5,130 | 0.39 | 2,000 | 20 | 76 |
| tidy | R | file | 100 | 2,000 | 3,220 | 3,220 – 3,220 | 0.62 | 100 | 20 | 76 |
| tidy | R | file | 1,000 | 2,000 | 5,190 | 5,190 – 5,190 | 0.39 | 1,000 | 19 | 75 |
| tidy | R | file | 10,000 | 2,000 | 4,320 | 4,320 – 4,320 | 0.46 | 2,000 | 20 | 75 |
| tidy | Python | none | — | 2,000 | 21,500 | 21,500 – 21,500 | 0.09 | — | 19 | 10 |
| tidy | Python | lines | 1 | 2,000 | 8,640 | 8,640 – 8,640 | 0.23 | 1 | 20 | 10 |
| tidy | Python | lines | 10 | 2,000 | 19,800 | 19,800 – 19,800 | 0.10 | 10 | 19 | 10 |
| tidy | Python | lines | 100 | 2,000 | 30,100 | 30,100 – 30,100 | 0.07 | 100 | 19 | 10 |
| tidy | Python | lines | 1,000 | 2,000 | 10,800 | 10,800 – 10,800 | 0.18 | 1,000 | 20 | 18 |
| tidy | Python | lines | 10,000 | 2,000 | 13,600 | 13,600 – 13,600 | 0.15 | 2,000 | 20 | 12 |
| tidy | Python | file | 100 | 2,000 | 12,400 | 12,400 – 12,400 | 0.16 | 100 | 20 | 10 |
| tidy | Python | file | 1,000 | 2,000 | 24,700 | 24,700 – 24,700 | 0.08 | 1,000 | 20 | 10 |
| tidy | Python | file | 10,000 | 2,000 | 28,300 | 28,300 – 28,300 | 0.07 | 2,000 | 19 | 10 |
| tidy | Node.js | none | — | 2,000 | 11,600 | 11,600 – 11,600 | 0.17 | — | 19 | 50 |
| tidy | Node.js | lines | 1 | 2,000 | 7,820 | 7,820 – 7,820 | 0.26 | 1 | 20 | 51 |
| tidy | Node.js | lines | 10 | 2,000 | 10,700 | 10,700 – 10,700 | 0.19 | 10 | 20 | 45 |
| tidy | Node.js | lines | 100 | 2,000 | 16,800 | 16,800 – 16,800 | 0.12 | 100 | 19 | 45 |
| tidy | Node.js | lines | 1,000 | 2,000 | 16,000 | 16,000 – 16,000 | 0.13 | 1,000 | 20 | 45 |
| tidy | Node.js | lines | 10,000 | 2,000 | 16,700 | 16,700 – 16,700 | 0.12 | 2,000 | 20 | 45 |
| tidy | Node.js | file | 100 | 2,000 | 15,800 | 15,800 – 15,800 | 0.13 | 100 | 20 | 45 |
| tidy | Node.js | file | 1,000 | 2,000 | 17,700 | 17,700 – 17,700 | 0.11 | 1,000 | 20 | 45 |
| tidy | Node.js | file | 10,000 | 2,000 | 15,800 | 15,800 – 15,800 | 0.13 | 2,000 | 18 | 45 |
| tidy | DuckDB | none | — | 2,000 | 9,990 | 9,990 – 9,990 | 0.20 | — | 19 | 52 |
| tidy | DuckDB | file | 100 | 2,000 | 796 | 796 – 796 | 2.51 | 100 | 20 | 50 |
| tidy | DuckDB | file | 1,000 | 2,000 | 6,130 | 6,130 – 6,130 | 0.33 | 1,000 | 19 | 53 |
| tidy | DuckDB | file | 10,000 | 2,000 | 10,700 | 10,700 – 10,700 | 0.19 | 2,000 | 20 | 52 |
| tidy | DuckDB | file | 100,000 | 2,000 | 11,000 | 11,000 – 11,000 | 0.18 | 2,000 | 19 | 51 |
| tidy | Starlark | none | — | 2,000 | 31,600 | 31,600 – 31,600 | 0.06 | — | 20 | — |
| tidy | Starlark | list | 1 | 2,000 | 17,700 | 17,700 – 17,700 | 0.11 | 1 | 20 | — |
| tidy | Starlark | list | 10 | 2,000 | 18,600 | 18,600 – 18,600 | 0.11 | 10 | 21 | — |
| tidy | Starlark | list | 100 | 2,000 | 30,100 | 30,100 – 30,100 | 0.07 | 100 | 24 | — |
| tidy | Starlark | list | 1,000 | 2,000 | 31,200 | 31,200 – 31,200 | 0.06 | 1,000 | 25 | — |
| tidy | Starlark | list | 10,000 | 2,000 | 36,100 | 36,100 – 36,100 | 0.06 | 2,000 | 24 | — |
| slow-call | Python | none | — | 2,000 | 180 | 180 – 180 | 11.10 | — | 24 | 10 |
| slow-call | Python | lines | 1 | 2,000 | 166 | 166 – 166 | 12.02 | 1 | 20 | 10 |
| slow-call | Python | lines | 10 | 2,000 | 1,360 | 1,360 – 1,360 | 1.47 | 10 | 21 | 10 |
| slow-call | Python | lines | 100 | 2,000 | 11,000 | 11,000 – 11,000 | 0.18 | 100 | 21 | 10 |
| slow-call | Python | lines | 1,000 | 2,000 | 18,100 | 18,100 – 18,100 | 0.11 | 1,000 | 22 | 11 |
| slow-call | Python | lines | 10,000 | 2,000 | 15,400 | 15,400 – 15,400 | 0.13 | 2,000 | 22 | 20 |

<!-- END GENERATED RESULTS -->
