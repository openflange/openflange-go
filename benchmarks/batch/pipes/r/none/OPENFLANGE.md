---
spec: openflange.org/pipe/v0.1
id: bench-r-none
version: 0.1.0
title: tidy — R, no batch mode
description: 'Benchmark pipe: trims and upper-cases `name`, adds `nameLength`, `total` = qty × unitCents and a `tier`.'
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  records:
    description: '{"id", "name", "qty", "unitCents"} records.'
outputs:
  records:
    description: '{"id", "name", "nameLength", "total", "tier"} records, in input order.'
implementation:
  type: script
  language: r
  path: tidy.R
permissions:
  subprocess: true
---
# tidy — R, no batch mode

Implements the [OpenFlange](https://openflange.org/) specification.

A benchmark pipe of [`benchmarks/batch`](../../../README.md): the row-wise
`tidy` transformation. Not an example to copy — see `examples/batch-*`.
