---
spec: openflange.org/pipe/v0.1
id: window
version: 0.1.0
title: Window
description: Record-count tumbling, sliding and partitioned windows.
license: Apache-2.0
maturity: proposed
scope: record
requires: [windows]
inputs:
  in: {kind: records}
outputs:
  out: {kind: windows}
parameters:
  size: {type: integer, required: true, minimum: 1, maximum: 1000000}
  step: {type: integer, minimum: 1, maximum: 1000000, description: "Default: size (tumbling). Must not exceed size."}
  partitionBy: {type: string, description: Starlark expression over `item` and `params`.}
  emitPartial: {type: boolean, default: true}
  maxPartitions: {type: integer, default: 10000, minimum: 1}
implementation: {type: builtin, name: "std:window"}
---
# std:window

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Groups items into logical windows by count: tumbling, sliding and
partitioned. The output port has kind `windows`: each line is one complete
window frame (the framing is **proposed** in v0.1):

```json
{"window": {"index": 0, "partition": null, "start": 0, "end": 2, "final": false, "partial": false}, "items": ["a", "b", "c"]}
```

## Semantics

- **Partitions and ordinals.** Without `partitionBy` there is one partition
  whose value is `null`; with it, the partition of an item is the JSON value
  of the expression (JSON value equality, as for `std:distinct`). Items are
  numbered per partition from 0 (*ordinals*) in arrival order.
- **Membership.** Window `k` of a partition covers the ordinals `k·step` …
  `k·step + size − 1`. `step` defaults to `size` (tumbling); `step < size`
  gives sliding windows in which an item belongs to several windows.
  `step > size` is rejected with `E_PARAM`.
- **Emission.** A window is emitted as soon as its last item arrives, with
  `partial: false, final: false`. Frames of different partitions appear in
  the order in which their windows fill. `index` is `k`, `start`/`end` are
  the partition ordinals of the first and last item in the frame.
- **End of stream.** Every window that has started (contains at least one
  item) but has not filled is emitted with the items it has,
  `partial: true, final: true` — partitions in order of first appearance,
  windows in increasing `index`. With `emitPartial: false` these windows are
  discarded instead (a documented consumption).
- Empty windows are never emitted, and there is no end marker frame: the end
  of the window stream is the stream's EOF.

Example, `size: 3, step: 1`, input `"a" "b" "c" "d"`: frames `[a,b,c]` and
`[b,c,d]`, then at end of stream the started windows `[c,d]` (index 2) and
`[d]` (index 3), both partial and final.

## Bounded state

At most `size` items are buffered per partition, and state is held for at
most `maxPartitions` partitions; one partition more fails the run with
`E_RESOURCE`. Partitions are never evicted. Note that with a small `step`
the end-of-stream flush emits up to `size / step` partial frames per
partition.

Runner transport batches and `std:batch` arrays never imply window
boundaries; only these frames do.
