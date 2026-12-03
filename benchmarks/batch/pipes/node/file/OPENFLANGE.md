---
spec: openflange.org/pipe/v0.1
id: bench-node-file
version: 0.1.0
title: tidy — Node.js, batch files
description: 'Benchmark pipe: trims and upper-cases `name`, adds `nameLength`, `total` = qty × unitCents and a `tier`.'
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 100000
  maxWaitMs: 1000
  delivery: file
inputs:
  records:
    description: '{"id", "name", "qty", "unitCents"} records.'
outputs:
  records:
    description: '{"id", "name", "nameLength", "total", "tier"} records, in input order.'
implementation:
  type: script
  language: node
  path: tidy.js
permissions:
  subprocess: true
---
# tidy — Node.js, batch files

Implements the [OpenFlange](https://openflange.org/) specification.

A benchmark pipe of [`benchmarks/batch`](../../../README.md): the row-wise
`tidy` transformation. Not an example to copy — see `examples/batch-*`.
