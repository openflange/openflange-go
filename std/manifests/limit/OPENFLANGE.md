---
spec: openflange.org/pipe/v0.1
id: limit
version: 0.1.0
title: Limit
description: Passes the first `count` items and stops.
license: Apache-2.0
keywords: [std, limit, head]
maturity: experimental
scope: record
deterministic: true
inputs:
  in: {kind: records, description: "Items."}
outputs:
  out: {kind: records, description: "The first `count` items, unchanged."}
parameters:
  count:
    type: integer
    required: true
    minimum: 0
    description: Number of items to pass.
implementation:
  type: builtin
  name: "std:limit"
---
# std:limit

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Passes the first `count` items unchanged (they are never decoded) and then
completes. The runner tells the upstream producer that nobody reads the
stream any more, so an unbounded source ends too — like `head` in a Unix
pipeline. `count: 0` emits nothing.
