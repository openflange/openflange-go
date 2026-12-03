---
spec: openflange.org/pipe/v0.1
id: skip
version: 0.1.0
title: Skip
description: Discards the first `count` items.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
parameters:
  count: {type: integer, required: true, minimum: 0}
implementation: {type: builtin, name: "std:skip"}
---
# std:skip

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Drops the first `count` items and passes every later item unchanged (items
are never decoded).
