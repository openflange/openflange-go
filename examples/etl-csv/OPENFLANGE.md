---
spec: openflange.org/pipe/v0.1
id: orders-etl
version: 0.1.0
title: Orders ETL
description: Reads an orders CSV, cleans and validates every row, and writes the number of paid orders and the paid total per customer as CSV; rows that fail validation are routed to `rejected`.
license: Apache-2.0
keywords: [etl, csv, validate, aggregate, example]
maturity: experimental
scope: dataset
requires: [windows]
inputs:
  csv:
    kind: text
    mediaTypes: [text/csv]
    description: 'Orders with a header row: order_id,customer,day,amount_cents,status.'
outputs:
  totals:
    kind: text
    mediaTypes: [text/csv]
    description: 'CSV with a header row: customer,orders,total_cents — one row per customer, in order of first appearance.'
  rejected:
    required: false
    description: 'Rows that fail validation, as {"item", "errors"}. If not connected, the first invalid row fails the run.'
implementation:
  type: pipeline
  path: pipeline.yaml
---
# Orders ETL

Implements the [OpenFlange](https://openflange.org/) specification.

CSV in, CSV out: decode, clean, validate, cast, keep paid orders, total per
customer. See [README.md](README.md) for the commands and their output.

```
csv ─▶ decode ─▶ clean ─▶ check ─┬─▶ typed ─▶ paid ─▶ group ─▶ total ─▶ encode ─▶ totals
                                 └─▶ rejected (optional)
```

- **The whole input is held in memory by `group`.** `std:window` with
  `partitionBy` and a size of 1,000,000 keeps every paid order until the end
  of the input, then emits one frame per customer. A customer with more than
  1,000,000 paid orders would be split into several rows. For large inputs
  replace `group` + `total` with a database pipe (see the README).
- Money is integer cents; sums are exact.
- Permissions: none. Every node runs in-process.
