---
spec: openflange.org/pipe/v0.1
id: filter
version: 0.1.0
title: Filter
description: Keeps the items for which a Starlark expression is truthy.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
  rejected: {kind: records, required: false, description: Items for which the expression is falsy.}
parameters:
  expr: {type: string, required: true, description: Starlark expression over `item` and `params`.}
implementation: {type: builtin, name: "std:filter"}
---
# std:filter

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Evaluates `expr` for every item. Truthy → the item is passed to `out`
byte-for-byte (it is not re-encoded, so number literals are preserved).
Falsy → the item goes to the optional output `rejected` when that port is
connected, and is dropped otherwise. Dropping is this pipe's documented
purpose; it is not an error.

```yaml
nodes:
  adults:
    pipe: std:filter
    inputs: {in: {from: inputs.people}}
    parameters: {expr: "item['age'] >= 18"}
```
