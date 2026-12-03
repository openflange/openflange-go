---
spec: openflange.org/pipe/v0.1
id: r-tidy-lines
version: 0.1.0
title: Tidy records (R, batch mode)
description: 'Vectorised R over batches: trims and upper-cases `name`, adds its length and a grade for `score`. One JSON array per line.'
license: Apache-2.0
keywords: [r, vectorised, batch, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 1000
  maxWaitMs: 200
inputs:
  records:
    description: 'Records with a `name` (string) and a `score` (number) member.'
    schema:
      format: json-schema
      definition:
        type: object
        required: [name, score]
        properties:
          name: {type: string}
          score: {type: number}
outputs:
  records:
    description: 'The same records, in order, with `name` trimmed and upper-cased, plus `nameLength` and `grade` (A ≥ 90, B ≥ 75, C otherwise).'
    schema:
      format: json-schema
      definition:
        type: object
        required: [name, score, nameLength, grade]
implementation:
  type: script
  language: r
  path: tidy.R
permissions:
  subprocess: true
---
# Tidy records (R, batch mode)

Implements the [OpenFlange](https://openflange.org/) specification.

Each line on standard input is a JSON array of up to 1000 records, which
`jsonlite::fromJSON` turns into a data frame; the vectorised functions run once
per batch, not once per record. See the [README](../README.md).
