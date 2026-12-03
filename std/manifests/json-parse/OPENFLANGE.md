---
spec: openflange.org/pipe/v0.1
id: json-parse
version: 0.1.0
title: JSON parse
description: Parses NDJSON text into items.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: text}
outputs:
  out: {kind: records}
implementation: {type: builtin, name: "std:json-parse"}
---
# std:json-parse

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit conversion from a `text` stream to JSON items. The text is
NDJSON: one JSON value per `\n`-terminated line. Lines may span text chunks;
a missing final newline is tolerated. Each value is kept as its original
bytes, so number literals are preserved.

Blank lines, invalid JSON, invalid UTF-8, a byte order mark, or a line longer
than 64 MiB fail the run with `E_FORMAT` (naming the line). Inverse of
`std:json-format`.
