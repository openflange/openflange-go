---
spec: openflange.org/pipe/v0.1
id: discard
version: 0.1.0
title: Discard
description: "Sink: consumes and discards its input."
license: Apache-2.0
maturity: experimental
inputs:
  in: {kind: records}
implementation: {type: builtin, name: "std:discard"}
---
# std:discard

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A sink that reads its input to the end and drops every item, like
`/dev/null`. Items are not decoded. To drop a single required output of a
node, the consumer-side control `outputs: {<port>: {discard: true}}` is
simpler; `std:discard` is for an explicit sink node in the graph.
