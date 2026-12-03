---
spec: openflange.org/pipe/v0.1
id: csv-decode
version: 0.1.0
title: CSV decode
description: Parses CSV text into records of strings.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: text, mediaTypes: [text/csv, "text/plain; charset=utf-8"]}
outputs:
  out: {kind: records}
parameters:
  header: {type: boolean, default: true}
  delimiter: {type: string, default: ","}
  fields: {type: array, description: Member names when header is false.}
implementation: {type: builtin, name: "std:csv-decode"}
---
# std:csv-decode

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit conversion from CSV text to records (it is never inserted
automatically). Decoding is streaming. Quoting follows RFC 4180: quoted
fields may contain the delimiter, doubled quotes (`""`) and line breaks.
Rows end with LF or CRLF; a final row without a line terminator is accepted;
a leading UTF-8 byte order mark is discarded. `delimiter` is exactly one
character.

- `header: true` (default): the first row names the members; every later row
  becomes an object with those members in header order. Duplicate or empty
  header names fail with `E_FORMAT`.
- `header: false` with `fields`: `fields` names the members.
- `header: false` without `fields`: every row becomes an array of strings.

**Every value is a string**, exactly as it appears after unquoting — nothing
is type-guessed, so `007` and `1.50` arrive intact and an empty field is
`""`. Use `std:cast` to convert members. A row whose number of fields differs
from the header (or from `fields`) fails with `E_FORMAT`. Empty input, or
only a header row, produces no records.

Limitations of this implementation: completely empty lines are skipped, and
a CRLF inside a quoted field is read as LF.
