---
spec: openflange.org/pipe/v0.1
id: cast
version: 0.1.0
title: Cast fields
description: Converts members of each record to a JSON type, exactly or not at all.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
  rejected: {kind: records, required: false, description: "Items with un-castable members, wrapped as {item, errors}."}
parameters:
  fields: {type: object, required: true, description: "Map of member name to string|integer|number|boolean."}
  onError: {type: string, enum: [fail, reject], default: fail}
implementation: {type: builtin, name: "std:cast"}
---
# std:cast

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Converts the top-level members named in `fields` to the given JSON type. All
other members, and values that already have the target type, are copied as
raw bytes. A listed member that is absent or `null` is left as it is.

Conversions are exact or they do not happen:

| target | accepted | result |
|---|---|---|
| `string` | string; number; boolean | the string; the number's literal text (`1.50` → `"1.50"`); `"true"`/`"false"` |
| `integer` | integer number; number with a zero fractional part (`3.0`, `2e3`); string matching `[-+]?[0-9]+` | the integer, exactly, at any size (`"12345678901234567890123"` → `12345678901234567890123`, `"007"` → `7`) |
| `number` | number; string that is a JSON number literal (no leading `+`) | the literal, unchanged (`"0.10"` → `0.10`) |
| `boolean` | boolean; the strings `"true"` and `"false"` (exactly) | `true` / `false` |

Everything else is *un-castable* — for example `"1.5"` or `"1e3"` → integer,
`"abc"` → number, `1` or `"TRUE"` → boolean, objects and arrays. Strings are
not trimmed (`" 42"` is un-castable).

When an item has at least one un-castable member:

- `onError: fail` (default): the run fails with `E_RUNTIME`.
- `onError: reject`: the whole original item is emitted on the optional
  output `rejected` as
  `{"item": <original>, "errors": [{"field": "<name>", "message": "<text>"}]}`
  and nothing is emitted on `out` for it. If `rejected` is not connected the
  run fails as with `fail` — errors are never dropped silently.

Message texts are informative, not portable. A non-object item fails the run.

```yaml
nodes:
  typed:
    pipe: std:cast
    inputs: {in: {from: csv.outputs.out}}
    parameters:
      fields: {age: integer, score: number, active: boolean}
```
