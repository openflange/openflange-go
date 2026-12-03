---
spec: openflange.org/pipe/v0.1
id: window-processing-time
version: 0.1.0
title: Processing-time window (draft)
description: Draft. Groups items by arrival time. Non-deterministic.
license: Apache-2.0
maturity: proposed
scope: record
requires: [windows, processing-time-windows]
inputs:
  in: {kind: records}
outputs:
  out: {kind: windows}
parameters:
  durationMs: {type: integer, required: true, minimum: 1}
  maxItems: {type: integer, default: 100000, minimum: 1}
implementation: {type: builtin, name: "std:window-processing-time"}
---
# std:window-processing-time

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

> **Draft / proposed.** Processing-time semantics are not settled in v0.1 and
> may change or be removed without a deprecation period. This pipe is **not
> deterministic**: window contents depend on when items arrive, so results
> are not reproducible. It needs the runner capabilities `windows` and
> `processing-time-windows`.

Groups items by the wall-clock time at which the runner receives them. A
window opens when its first item arrives and closes `durationMs` milliseconds
later, when it holds `maxItems` items, or at end of stream — whichever comes
first.

Frames: there is a single partition (`partition: null`); `index` counts
emitted windows from 0; `start`/`end` are the stream ordinals of the first
and last item in the frame. A window closed by the timer or by `maxItems` has
`partial: false, final: false`; the window flushed at end of stream has
`partial: true, final: true`. No frame is emitted for a period in which no
item arrived.

There is no event time, no watermark, no lateness handling and no
partitioning. State is bounded by `maxItems` items.
