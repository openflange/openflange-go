---
spec: openflange.org/pipe/v0.1
id: bench-duckdb-none
version: 0.1.0
title: tidy — DuckDB, one process over the whole input
description: 'Benchmark pipe: trims and upper-cases `name`, adds `nameLength`, `total` = qty × unitCents and a `tier`.'
license: Apache-2.0
maturity: experimental
scope: dataset
cardinality: one-to-one
deterministic: true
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
    - "copy (select id, upper(trim(name)) as name, length(trim(name)) as nameLength, qty * unitCents as total, case when qty * unitCents >= 500000 then 'A' when qty * unitCents >= 50000 then 'B' else 'C' end as tier from read_json('/dev/stdin', format = 'newline_delimited', columns = {id: 'BIGINT', name: 'VARCHAR', qty: 'BIGINT', unitCents: 'BIGINT'})) to '/dev/stdout' (format json)"
permissions:
  subprocess: true
---
# tidy — DuckDB, one process over the whole input

Implements the [OpenFlange](https://openflange.org/) specification.

A benchmark pipe of [`benchmarks/batch`](../../../README.md): the row-wise
`tidy` transformation. Not an example to copy — see `examples/batch-*`.
