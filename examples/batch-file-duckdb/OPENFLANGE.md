---
spec: openflange.org/pipe/v0.1
id: order-lines-duckdb
version: 0.1.0
title: Order line amounts (DuckDB, one process per batch)
description: Computes net, tax and gross amount of every order line with a row-wise DuckDB SQL query; DuckDB is started once per batch file.
license: Apache-2.0
keywords: [duckdb, sql, batch, file, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 50000
  maxWaitMs: 1000
  delivery: file
inputs:
  lines:
    description: 'Order lines: {"id": integer, "qty": integer, "unitCents": integer, "taxRate": number}.'
    schema:
      format: json-schema
      definition:
        type: object
        required: [id, qty, unitCents, taxRate]
outputs:
  lines:
    description: The same lines, in order, with `netCents`, `taxCents` and `grossCents` added.
    schema:
      format: json-schema
      definition:
        type: object
        required: [id, netCents, taxCents, grossCents]
implementation:
  type: executable
  command:
    - duckdb
    - -no-init
    - -bail
    - -c
    - >-
      copy (
        select id, qty, unitCents, taxRate,
               qty * unitCents as netCents,
               cast(round(qty * unitCents * taxRate) as bigint) as taxCents,
               qty * unitCents + cast(round(qty * unitCents * taxRate) as bigint) as grossCents
        from read_json('{batch.input}', format = 'newline_delimited',
                       columns = {{id: 'BIGINT', qty: 'BIGINT', unitCents: 'BIGINT', taxRate: 'DOUBLE'})
      ) to '{batch.output}' (format json)
permissions:
  subprocess: true
---
# Order line amounts (DuckDB, one process per batch)

Implements the [OpenFlange](https://openflange.org/) specification.

A file-in/file-out tool wrapped with **no protocol code at all**. The command
contains `{batch.input}` and `{batch.output}`, so the runner starts it once per
batch with the two paths filled in: DuckDB reads an NDJSON file of up to 50,000
order lines and writes an NDJSON file. See the [README](README.md).
