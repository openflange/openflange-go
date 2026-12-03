---
spec: openflange.org/pipe/v0.1
id: skip
version: 0.1.0
title: Skip
description: Drops the first `count` items and passes the rest.
license: Apache-2.0
keywords: [std, skip, offset]
maturity: experimental
scope: record
deterministic: true
inputs:
  in: {kind: records, description: "Items."}
outputs:
  out: {kind: records, description: "Everything after the first `count` items, unchanged."}
parameters:
  count:
    type: integer
    required: true
    minimum: 0
    description: Number of items to drop.
implementation:
  type: builtin
  name: "std:skip"
---
# std:skip

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Drops the first `count` items and passes every later item unchanged (items
are never decoded).
