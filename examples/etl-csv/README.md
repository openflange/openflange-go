# etl-csv — CSV in, clean, validate, aggregate, CSV out

**Question:** what does a small, complete ETL job look like when every step
is a pipe? **One `pipeline.yaml`**: seven standard pipes and one 15-line
Starlark script, a lockfile, and portable tests. Nothing is installed besides
`openflange`, and no node needs a permission.

Needs: nothing but `openflange`. Commands run **from this directory** (it is
its own project: `openflange.yaml` marks the root, so `openflange resolve`
writes the lockfile here).

Verified with `openflange 0.0.1` built from the openflange-go commit that
added this directory (go1.27.1, linux/amd64). Every output below is copied
from that run; only durations differ between runs. `scripts/run-examples.sh`
validates the pipes and runs the tests on every change.

```
csv ─▶ decode ─▶ clean ─▶ check ─┬─▶ typed ─▶ paid ─▶ group ─▶ total ─▶ encode ─▶ totals
                                 └─▶ rejected (optional)
```

| node | pipe | what it does |
|---|---|---|
| `decode` | `std:csv-decode` | CSV text to records; every value is a string |
| `clean` | `std:map` | trims and lower-cases `customer` |
| `check` | `std:validate-schema` | routes rows that break the schema to `rejected` |
| `typed` | `std:cast` | `order_id`, `amount_cents` to integers, exactly |
| `paid` | `std:filter` | keeps `status == "paid"` |
| `group` | `std:window` | one window frame per customer |
| `total` | [`./pipes/total-per-group`](pipes/total-per-group) | orders and sum of cents per frame (Starlark) |
| `encode` | `std:csv-encode` | records to CSV text |

## Input → command → output

[`orders.csv`](orders.csv): nine rows — a name with spaces and capitals, an
amount that is not an integer, an empty customer, a date in the wrong format,
a refunded order.

```csv
order_id,customer,day,amount_cents,status
1001, Ada ,2026-11-30,1000,paid
1002,bob,2026-11-30,550,paid
1003,ADA,2026-12-01,3200,paid
1004,bob,2026-12-01,12.5,paid
1005,cy,2026-12-01,900,refunded
1006,,2026-12-02,700,paid
1007,bob,2026-12-02,2000,paid
1008,cy,02/12/2026,1500,paid
1009,cy,2026-12-02,450,paid
```

```sh
openflange validate .
```
```
valid: . (8 nodes, 10 edges)
```

```sh
openflange run . --input csv=orders.csv --output totals=totals.csv --output rejected=rejected.ndjson
```
```
completed in 1ms — totals: 1 chunk, rejected: 3 records
```

`totals.csv`:
```csv
customer,orders,total_cents
ada,2,4200
bob,2,2550
cy,1,450
```

`rejected.ndjson` — the three bad rows, each with the reason:
```json
{"item":{"order_id":"1004","customer":"bob","day":"2026-12-01","amount_cents":"12.5","status":"paid"},"errors":[{"path":"/amount_cents","message":"'12.5' does not match pattern '^[0-9]+$'"}]}
{"item":{"order_id":"1006","customer":"","day":"2026-12-02","amount_cents":"700","status":"paid"},"errors":[{"path":"/customer","message":"minLength: got 0, want 1"}]}
{"item":{"order_id":"1008","customer":"cy","day":"02/12/2026","amount_cents":"1500","status":"paid"},"errors":[{"path":"/day","message":"'02/12/2026' does not match pattern '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'"}]}
```

## Bad rows are data, or they stop the run

Without a consumer for `rejected`, the first bad row fails the run (exit
status 1) instead of disappearing:

```sh
openflange run . --input csv=orders.csv
```
```
E_RUNTIME: item 4 does not match the schema: /amount_cents: '12.5' does not match pattern '^[0-9]+$' (node check)
  hint: connect the output `rejected` to receive invalid items as data instead of failing
failed in 1ms — totals: 0 chunks
```

## Lockfile

[`openflange.lock.yaml`](openflange.lock.yaml) was written by:

```sh
openflange resolve
```
```
ok: 9 references locked in openflange.lock.yaml (9 added, 0 changed)
```

(With the lockfile already present the same command prints `0 added, 0 changed`.)
`--locked` then refuses anything that differs from it:

```sh
openflange run . --locked --input csv=orders.csv --output totals=- --output rejected=rejected.ndjson
```
```
customer,orders,total_cents
ada,2,4200
bob,2,2550
cy,1,450
completed in 3ms — totals: 1 chunk, rejected: 3 records
```

Change one byte of a pipe and the same command stops before anything runs
(exit status 2):

```sh
printf '# edited\n' >> pipes/total-per-group/total.star
openflange run . --locked --input csv=orders.csv --output totals=- --output rejected=rejected.ndjson
```
```
E_LOCK: reference "./pipes/total-per-group" does not match openflange.lock.yaml: ./pipes/total-per-group/OPENFLANGE.md now hashes to sha256-6cee713922d0…, the lockfile has sha256-bbbd35fdcece… (pipeline.yaml, at nodes.total.pipe)
  hint: run `openflange update ./pipes/total-per-group` if the change is intended
```

Undo the edit (`git checkout pipes/total-per-group/total.star`) before going on.

## Test

```sh
openflange test . ./pipes/total-per-group
```
```
tests/orders-etl.test.yaml
  ok    cleans names, routes bad rows, totals paid orders per customer
  ok    a header row alone gives empty output
  ok    large totals stay exact
  ok    without a rejected consumer a bad row fails the run
  ok    a ragged CSV row is a format error
pipes/total-per-group/tests/total-per-group.test.yaml
  ok    one record per frame
  ok    an amount that is not an integer fails the run
ok 7 tests passed in 2 files (18ms)
```

## Read this before using it on a large file

- **The aggregate holds the input in memory.** `std:window` with
  `partitionBy` and `size: 1000000` keeps every paid order until the end of
  the input and then emits one frame per customer, in order of first
  appearance. A customer with more than 1,000,000 paid orders would get more
  than one row, and more than 10,000 customers fail the run with
  `E_RESOURCE` (`maxPartitions`). Window framing is a *proposed* feature of
  the specification.
- **For real volumes, swap the aggregate for a database.** Replace the nodes
  `group` and `total` with one node that runs a `GROUP BY`, for example
  [`../duckdb-sql/total-by-customer`](../duckdb-sql/total-by-customer) (needs
  the `duckdb` CLI and `grants: {subprocess: true}`; its columns are
  `customer`, `day`, `amount`, so adapt the query to `amount_cents`). **That
  variant was not run for this example**; `duckdb-sql` itself is verified.
- Money is integer cents, so sums are exact at any size (see the test
  "large totals stay exact").
- A row with the wrong number of fields is not a bad record but a broken
  file: it fails the run with `E_FORMAT`.
- OpenFlange does not schedule anything. Run the command from cron, CI or an
  orchestrator.
