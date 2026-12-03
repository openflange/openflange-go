---
spec: openflange.org/pipe/v0.1
id: map
version: 0.1.0
title: Map
description: Emits the value of a Starlark expression for every input item.
license: Apache-2.0
keywords: [std, transform, map]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  in:
    kind: records
    description: Items to transform (any JSON value).
outputs:
  out:
    kind: records
    description: One result per input item, in input order.
parameters:
  expr:
    type: string
    required: true
    description: Starlark expression over `item` (the current item) and `params`. Its value is emitted.
implementation:
  type: builtin
  name: "std:map"
---
# std:map

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Evaluates the Starlark expression `expr` once per input item and emits its
value on `out`. Exactly one item is emitted per input item (a `None` result is
emitted as JSON `null`), so the pipe is one-to-one and, because Starlark
expressions have no side effects, deterministic.

Inside the expression `item` is the current item: JSON objects are dicts
(insertion-ordered), arrays are lists, integers have arbitrary precision and
other numbers are 64-bit floats. `json` and `math` modules are available;
`load`, files and the network are not.

```yaml
nodes:
  upper:
    pipe: std:map
    inputs: {in: {from: inputs.names}}
    parameters:
      expr: "item.upper()"
```

An expression that fails for an item fails the run with `E_RUNTIME`; use
`std:filter` or `std:validate-schema` first to route unwanted items.
