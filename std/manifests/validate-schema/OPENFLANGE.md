---
spec: openflange.org/pipe/v0.1
id: validate-schema
version: 0.1.0
title: Validate schema
description: Routes items by validity against a JSON Schema.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  valid: {kind: records}
  rejected: {kind: records, required: false, description: "Invalid items wrapped as {item, errors}."}
parameters:
  schema: {type: object, required: true, description: JSON Schema 2020-12 for one item.}
implementation: {type: builtin, name: "std:validate-schema"}
---
# std:validate-schema

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Validates every item against `schema`. Valid items pass to `valid`
byte-for-byte. An invalid item is emitted on the optional output `rejected`
as

```json
{"item": <the original item>, "errors": [{"path": "/age", "message": "minimum: got -1, want 0"}]}
```

where `path` is a JSON Pointer into the item (`""` for the item itself) and
`message` is informative text that is not portable — assert on the
structure. If
`rejected` is not connected, the first invalid item fails the run with
`E_RUNTIME` — record errors are routed as data or they stop the run; they are
never dropped silently.

The schema is compiled once before the run (an invalid schema is `E_PARAM`).
Numbers are validated from their literals, so large integers and decimals
are not rounded. External `$ref`s (files, URLs) are refused: the schema must
be self-contained. `format` is an annotation, not an assertion.
