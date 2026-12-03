---
spec: openflange.org/pipe/v0.1
id: limit
version: 0.1.0
title: Limit
description: Emits at most the first `count` items.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
parameters:
  count: {type: integer, required: true, minimum: 0}
implementation: {type: builtin, name: "std:limit"}
---
# std:limit

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Passes the first `count` items unchanged (they are never decoded) and then
completes. The runner tells the upstream producer that nobody reads the
stream any more, so an unbounded source ends too — like `head` in a Unix
pipeline. `count: 0` emits nothing.
