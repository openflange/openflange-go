---
spec: openflange.org/pipe/v0.1
id: unbatch
version: 0.1.0
title: Unbatch
description: Flattens array items into their elements.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records, description: One JSON array per item.}
outputs:
  out: {kind: records}
implementation: {type: builtin, name: "std:unbatch"}
---
# std:unbatch

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Emits every element of every input array as its own item, in order. Elements
are copied as raw bytes (nested values and number literals are preserved).
An empty array contributes nothing. An item that is not an array fails the
run with `E_RUNTIME`. Only one level is flattened. Inverse of `std:batch`.
