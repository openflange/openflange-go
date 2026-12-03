---
spec: openflange.org/pipe/v0.1
id: bench-duckdb-file
version: 0.1.0
title: tidy — DuckDB, one process per batch file
description: 'Benchmark pipe: trims and upper-cases `name`, adds `nameLength`, `total` = qty × unitCents and a `tier`.'
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 1000000
  maxWaitMs: 1000
  delivery: file
inputs:
  records:
    description: '{"id", "name", "qty", "unitCents"} records.'
outputs:
  records:
    description: '{"id", "name", "nameLength", "total", "tier"} records, in input order.'
implementation:
  type: executable
  command:
    - duckdb
    - -no-init
    - -bail
    - -c
    - "copy (select id, upper(trim(name)) as name, length(trim(name)) as nameLength, qty * unitCents as total, case when qty * unitCents >= 500000 then 'A' when qty * unitCents >= 50000 then 'B' else 'C' end as tier from read_json('{batch.input}', format = 'newline_delimited', columns = {{id: 'BIGINT', name: 'VARCHAR', qty: 'BIGINT', unitCents: 'BIGINT'})) to '{batch.output}' (format json)"
permissions:
  subprocess: true
---
# tidy — DuckDB, one process per batch file

Implements the [OpenFlange](https://openflange.org/) specification.

A benchmark pipe of [`benchmarks/batch`](../../../README.md): the row-wise
`tidy` transformation. Not an example to copy — see `examples/batch-*`.
