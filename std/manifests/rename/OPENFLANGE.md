---
spec: openflange.org/pipe/v0.1
id: rename
version: 0.1.0
title: Rename fields
description: Renames members of each record.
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
  mapping: {type: object, required: true, description: "Map of old member name to new member name."}
implementation: {type: builtin, name: "std:rename"}
---
# std:rename

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Renames the top-level fields listed in `mapping` (`old: new`). Fields keep
their position, and values are copied as raw bytes, so nested values and
number literals are preserved exactly. A field that is absent from a record
is ignored. One object in, one object out.

Errors:

- two entries of `mapping` with the same new name → `E_PARAM` (before the run);
- a rename that would give one record the same field name twice → `E_RUNTIME`;
- a non-object item → `E_RUNTIME`.

```yaml
nodes:
  tidy:
    pipe: std:rename
    inputs: {in: {from: inputs.rows}}
    parameters:
      mapping: {fname: firstName, lname: lastName}
```
