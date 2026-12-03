# duckdb-sql — a SQL query as a pipe

**Question:** can I drop a SQL query into a pipeline without writing any
glue code? **Yes** — the `duckdb` shell reads NDJSON on stdin and writes
NDJSON on stdout, so a `.sql` file plus a manifest is a pipe.

Needs: the `duckdb` CLI on `PATH` (verified with v2.0.1). Commands run from
the repository root. Input for both examples, [`orders.ndjson`](orders.ndjson):

```json
{"customer":"ada","day":"2026-12-01","amount":10}
{"customer":"bob","day":"2026-12-01","amount":5.5}
{"customer":"ada","day":"2026-12-02","amount":32}
{"customer":"bob","day":"2026-12-03","amount":20}
```

## 1. Aggregation — [`total-by-customer`](total-by-customer/query.sql)

```sh
openflange run ./examples/duckdb-sql/total-by-customer --grant subprocess < examples/duckdb-sql/orders.ndjson
```
```json
{"customer":"ada","orders":2,"total":42.00}
{"customer":"bob","orders":2,"total":25.50}
```

## 2. Analytical window functions — [`running-total`](running-total/query.sql)

`sum(...) OVER (PARTITION BY customer ORDER BY day)` and `rank() OVER (ORDER BY amount DESC)`:

```sh
openflange run ./examples/duckdb-sql/running-total --grant subprocess < examples/duckdb-sql/orders.ndjson
```
```json
{"customer":"ada","day":"2026-12-01","amount":10.00,"running_total":10.00,"amount_rank":3}
{"customer":"ada","day":"2026-12-02","amount":32.00,"running_total":42.00,"amount_rank":1}
{"customer":"bob","day":"2026-12-01","amount":5.50,"running_total":5.50,"amount_rank":4}
{"customer":"bob","day":"2026-12-03","amount":20.00,"running_total":25.50,"amount_rank":2}
```

Without the runner it is the same command the manifest declares:

```sh
cd examples/duckdb-sql/running-total && duckdb -no-init -bail -f query.sql < ../orders.ndjson
```

## Read this before using it on a large stream

- **This materialises the dataset.** Both pipes are `scope: dataset`: DuckDB
  reads *all* of stdin before the first row comes out. That is what a
  `GROUP BY` or an `OVER (...)` needs, and DuckDB is good at it — but it is
  not streaming.
- **SQL window functions are not stream windows.** `OVER (...)` is evaluated
  over the whole materialised dataset. An OpenFlange `windows` stream
  (`std:window`, see [`../r-moving-window`](../r-moving-window)) groups
  records as they flow, in bounded memory. Same word, different thing.
- Amounts are `DECIMAL(18,2)`, so `0.1 + 0.2` is exactly `0.30`.
- Empty input gives empty output. A value that cannot be converted
  (`"amount":"abc"`) fails the run; a missing `amount` is SQL `NULL`.
- Permissions: `subprocess` only — an in-memory database, no files, no network.

## Test

```sh
openflange test ./examples/duckdb-sql/total-by-customer ./examples/duckdb-sql/running-total
```
```
ok 10 tests passed in 2 files
```
