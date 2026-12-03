---
spec: openflange.org/pipe/v0.1
id: select
version: 0.1.0
title: Select fields
description: Keeps only the listed members of each record.
license: Apache-2.0
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
parameters:
  fields: {type: array, required: true, description: "Member names to keep, in output order."}
implementation: {type: builtin, name: "std:select"}
---
# std:select

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

For each JSON object, emits a new object containing only the top-level
fields named in `fields`, in that order. Field values are copied as raw bytes,
so nested values and number literals are preserved exactly. A field that is
missing from a record is simply absent from the output. A non-object item
fails the run with `E_RUNTIME`.
