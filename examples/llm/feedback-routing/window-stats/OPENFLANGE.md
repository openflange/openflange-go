---
spec: openflange.org/pipe/v0.1
id: window-stats
version: 0.1.0
title: Window statistics (Starlark)
description: Count, mean, minimum and maximum of the `value` member of each window frame.
license: Apache-2.0
keywords: [statistics, window, aggregate, starlark, example]
maturity: experimental
scope: window
requires: [windows]
cardinality: one-to-one
deterministic: true
inputs:
  windows:
    kind: windows
    description: 'Window frames whose items are records with a numeric `value`.'
outputs:
  stats:
    description: 'One record per window: {"count", "mean", "min", "max"}.'
implementation:
  type: script
  language: starlark
  path: stats.star
---
# Window statistics (Starlark)

Implements the [OpenFlange](https://openflange.org/) specification.

The in-process stand-in for `r-summary` in the R-free variant of
`feedback-routing`: Starlark has no end-of-stream hook, so the aggregate is
taken over one large window produced by `std:window`. Permissions: none.
