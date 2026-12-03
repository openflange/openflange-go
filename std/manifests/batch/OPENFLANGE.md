---
spec: openflange.org/pipe/v0.1
id: batch
version: 0.1.0
title: Batch
description: Groups consecutive items into JSON arrays of `size` items.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records, description: One JSON array per item.}
parameters:
  size: {type: integer, required: true, minimum: 1, maximum: 1000000}
implementation: {type: builtin, name: "std:batch"}
---
# std:batch

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Collects consecutive items into JSON arrays of `size` items and emits each
array as one item. At end of stream a final shorter array is emitted if items
remain; an empty input produces no output. Elements are copied as raw bytes.

These arrays are ordinary data. They are unrelated to the runner's transport
batches and carry no window semantics — use `std:window` for logical windows
with framing metadata. `std:unbatch` is the inverse.

State is bounded by `size` (at most `size − 1` pending items).
