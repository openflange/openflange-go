---
spec: openflange.org/pipe/v0.1
id: arrow-to-ndjson
version: 0.1.0
title: Arrow to NDJSON
description: Converts Arrow record batches to records, refusing lossy values.
license: Apache-2.0
maturity: experimental
scope: record
requires: [arrow]
inputs:
  in: {kind: batches}
outputs:
  out: {kind: records}
implementation: {type: builtin, name: "std:arrow-to-ndjson"}
---
# std:arrow-to-ndjson

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit conversion from Arrow record batches (media type
`application/vnd.apache.arrow.stream`) to JSON records. It is an **optional
capability** (`arrow`): a runner without it rejects the pipe with
`E_UNSUPPORTED`.

Every row becomes one JSON object with the columns in schema order.
Supported column types and their JSON form (the inverse of
`std:ndjson-to-arrow`):

| Arrow type | JSON |
|---|---|
| `int8` … `int64`, `uint8` … `uint64` | integer literal, full precision |
| `float64` | shortest number literal that round-trips; non-finite values are refused |
| `utf8` | string |
| `bool` | `true` / `false` |
| `binary` | base64 string |
| `decimal128(p,s)` | number literal with exactly `s` fraction digits |
| `timestamp[unit, UTC]` | RFC 3339 string with the unit's fraction digits (0, 3, 6 or 9), `Z` suffix |
| `date32` | `YYYY-MM-DD` string |

Null values become JSON `null`. A stream containing any other column type
(nested types, dictionaries, `float32`, timestamps without the UTC zone …)
is refused with `E_UNSUPPORTED` rather than converted approximately. A
malformed or empty stream is `E_FORMAT`, as are two columns with the same
name. State is bounded by one record batch of the input.
