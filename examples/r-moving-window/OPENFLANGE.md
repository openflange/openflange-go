---
spec: openflange.org/pipe/v0.1
id: r-moving-window
version: 0.1.0
title: R moving-window mean
description: Moving average of the `value` member over a sliding count window, computed in R without materialising the stream.
license: Apache-2.0
keywords: [r, statistics, window, moving-average, streaming, composite]
maturity: experimental
scope: window
requires: [windows]
deterministic: true
inputs:
  records:
    description: 'Records with a numeric `value` member, e.g. {"value": 10}.'
outputs:
  means:
    description: 'One record per full window: {"index", "start", "end", "count", "mean"}.'
parameters:
  size: {type: integer, default: 3, minimum: 1, maximum: 10000, description: Items per window.}
  step: {type: integer, default: 1, minimum: 1, maximum: 10000, description: "Distance between window starts; must not exceed size."}
implementation:
  type: pipeline
  path: pipeline.yaml
permissions:
  subprocess: true
---
# R moving-window mean

Implements the [OpenFlange](https://openflange.org/) specification.

A composite pipe: `std:window` (sliding, `size` 3, `step` 1) cuts the stream
into window frames; the R script in `window-mean/` answers each frame as it
arrives. See [README.md](README.md) for input → command → output.

Windows that are still incomplete at the end of the stream are discarded
(`emitPartial: false`), so every mean covers exactly `size` items; fewer than
`size` records therefore produce no output. That is a documented consumption,
not a silent drop.

Permissions: `subprocess`, for the R node only. Window framing is a
*proposed* feature of the specification.
