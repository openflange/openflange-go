---
spec: openflange.org/pipe/v0.1
id: stdin
version: 0.1.0
title: Standard input
description: "Source: the runner's standard input as NDJSON."
license: Apache-2.0
maturity: experimental
outputs:
  out: {kind: records}
implementation: {type: builtin, name: "std:stdin"}
---
# std:stdin

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A source that reads NDJSON from the standard input of the runner process and
emits one item per line (UTF-8, one JSON value per line, blank lines and
invalid JSON are `E_FORMAT`). It ends at end of input.

Use it inside a pipeline that should read stdin itself. For a pipeline with a
declared input you do not need it: `openflange run` binds the sole input to
stdin by default. A pipeline must not contain more than one `std:stdin` node, and a runner refuses it (`E_UNSUPPORTED`) where standard input is already bound. It needs
no permission grant.
