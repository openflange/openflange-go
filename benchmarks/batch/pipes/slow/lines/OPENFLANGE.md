---
spec: openflange.org/pipe/v0.1
id: bench-slow-lines
version: 0.1.0
title: expensive call — Python, one call per batch
description: 'Benchmark pipe: trims and upper-cases `name`, adds `nameLength`, `total` = qty × unitCents and a `tier`.'
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 100000
  maxWaitMs: 1000
inputs:
  records:
    description: '{"id", "name", "qty", "unitCents"} records.'
outputs:
  records:
    description: '{"id", "name", "nameLength", "total", "tier"} records, in input order.'
implementation:
  type: script
  language: python
  path: call.py
permissions:
  subprocess: true
---
# expensive call — Python, one call per batch

Implements the [OpenFlange](https://openflange.org/) specification.

A benchmark pipe of [`benchmarks/batch`](../../../README.md): the row-wise
`tidy` transformation. Not an example to copy — see `examples/batch-*`.
