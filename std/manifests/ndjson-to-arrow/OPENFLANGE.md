---
spec: openflange.org/pipe/v0.1
id: ndjson-to-arrow
version: 0.1.0
title: NDJSON to Arrow
description: Converts records to Arrow record batches, refusing lossy values.
license: Apache-2.0
maturity: experimental
scope: record
requires: [arrow]
inputs:
  in: {kind: records}
outputs:
  out: {kind: batches}
parameters:
  schema: {type: object, required: true, description: "Arrow schema: {fields: [{name, type, nullable}]}."}
  batchSize: {type: integer, default: 1024, minimum: 1, maximum: 1000000}
implementation: {type: builtin, name: "std:ndjson-to-arrow"}
---
# std:ndjson-to-arrow

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit conversion from JSON records to typed Arrow record batches
(media type `application/vnd.apache.arrow.stream`). It is an **optional
capability** (`arrow`): a runner without it rejects the pipe with
`E_UNSUPPORTED`; check `openflange version --capabilities`.

`schema` lists the columns as `{fields: [{name, type, nullable}]}`
(`nullable` defaults to `true`); a schema is never inferred. Supported types:
`int8` … `int64`, `uint8` … `uint64`, `float64`, `utf8`, `bool`, `binary`,
`decimal128(p,s)`, `timestamp[s|ms|us|ns, UTC]`, `date32`. Any other type is
`E_PARAM`.

The conversion is exact or it fails — nothing is rounded, truncated or
coerced:

| type | accepted JSON | refused (`E_FORMAT`) |
|---|---|---|
| `int*`, `uint*` | integer literal within the range of the type | fractions, exponents (`1.0`, `1e3`), out-of-range integers, strings |
| `float64` | a number literal that survives the round trip: the shortest literal of the stored double is the same number (`0.1`, `1.50`, `1e3`) | literals that would be rounded, e.g. `0.1234567890123456789` or `12345678901234567890123`; out-of-range values |
| `utf8` | string | anything else |
| `bool` | `true` / `false` | anything else |
| `binary` | string holding standard, padded base64 | invalid base64 |
| `decimal128(p,s)` | number whose value has at most `s` fraction digits and fits `p` digits (`1.5`, `15e-1`, `2e3`) | more fraction digits, too many digits |
| `timestamp[unit, UTC]` | RFC 3339 string ending in `Z`, no finer than the unit | other zones or offsets, finer precision, other formats |
| `date32` | `YYYY-MM-DD` string | other formats |

`null` or a missing member is accepted only for nullable columns. A member
that is not in the schema is an error (it would be lost); so is a non-object
item. Rows are grouped into record batches of at most `batchSize` rows (the
bound on this pipe's state); batches are transport units and imply no window
boundaries. An empty input still produces a valid stream carrying the schema.

Number literals are normalised by the round trip (`1.50` in a `float64`
column comes back as `1.5`); the *value* is preserved, the spelling is not.
Use `decimal128` when the scale matters.
