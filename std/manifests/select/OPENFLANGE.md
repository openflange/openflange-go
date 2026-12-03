---
spec: openflange.org/pipe/v0.1
id: select
version: 0.1.0
title: Select
description: Keeps only the listed top-level fields of each record.
license: Apache-2.0
keywords: [std, select, project]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  in: {kind: records, description: "JSON objects."}
outputs:
  out: {kind: records, description: "Objects with only the selected fields, in the order listed."}
parameters:
  fields:
    type: array
    required: true
    description: Field names to keep, in output order.
implementation:
  type: builtin
  name: "std:select"
---
# std:select

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

For each JSON object, emits a new object containing only the top-level
fields named in `fields`, in that order. Field values are copied as raw bytes,
so nested values and number literals are preserved exactly. A field that is
missing from a record is simply absent from the output. A non-object item
fails the run with `E_RUNTIME`.
