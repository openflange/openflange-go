---
spec: openflange.org/pipe/v0.1
id: split
version: 0.1.0
title: Split
description: Routes each item to `matched` or `unmatched` by a boolean expression.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  matched: {kind: records}
  unmatched: {kind: records}
parameters:
  expr: {type: string, required: true, description: Starlark expression over `item` and `params`.}
implementation: {type: builtin, name: "std:split"}
---
# std:split

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Evaluates `expr` for every item and routes the unchanged item to `matched`
(truthy) or `unmatched` (falsy). Each output preserves the input order of its
items. Both outputs are required: each needs a consumer or an explicit
`discard: true` (use `std:filter` when only one side is wanted).

v0.1 has exactly these two outputs. For more branches chain several splits or
use `std:partition`.

```yaml
nodes:
  route:
    pipe: std:split
    inputs: {in: {from: inputs.orders}}
    parameters: {expr: "item['total'] >= 100"}
outputs:
  large: {from: route.outputs.matched}
  small: {from: route.outputs.unmatched}
```
