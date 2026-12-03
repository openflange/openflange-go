---
spec: openflange.org/pipe/v0.1
id: stdout
version: 0.1.0
title: Standard output
description: "Sink: the runner's standard output as NDJSON."
license: Apache-2.0
maturity: experimental
inputs:
  in: {kind: records}
implementation: {type: builtin, name: "std:stdout"}
---
# std:stdout

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A sink that writes every item as one NDJSON line to the standard output of
the runner process (items are copied byte-for-byte; each batch is written
with a single write). Diagnostics never go to standard output.

For a pipeline with a declared output you do not need it: `openflange run`
binds the sole output to stdout by default. Do not combine it with an output
bound to `-`; the lines would interleave. It needs no permission grant.
