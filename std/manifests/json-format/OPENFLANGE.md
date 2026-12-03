---
spec: openflange.org/pipe/v0.1
id: json-format
version: 0.1.0
title: JSON format
description: Serialises items as NDJSON text.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: text}
implementation: {type: builtin, name: "std:json-format"}
---
# std:json-format

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit conversion from JSON items to a `text` stream: every item
becomes one compact line followed by `\n` (the final newline is always
written). Insignificant whitespace is removed; everything else — number
literals, member order, string escapes — is copied byte for byte. An empty input produces an
empty text stream. Inverse of `std:json-parse`.
