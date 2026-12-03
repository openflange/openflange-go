---
spec: openflange.org/pipe/v0.1
id: r-tidy-file
version: 0.1.0
title: Tidy records (R, batch files)
description: 'Vectorised R over batch files: trims and upper-cases `name`, adds its length and a grade for `score`. Each batch is an NDJSON file.'
license: Apache-2.0
keywords: [r, vectorised, batch, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 50000
  maxWaitMs: 1000
  delivery: file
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
  path: tidy-file.R
permissions:
  subprocess: true
---
# Tidy records (R, batch files)

Implements the [OpenFlange](https://openflange.org/) specification.

With `delivery: file` each batch of up to 50,000 records is an NDJSON file.
The script is told its path on standard input, reads it with
`jsonlite::stream_in`, writes the result with `stream_out` and acknowledges.
See the [README](../README.md).
