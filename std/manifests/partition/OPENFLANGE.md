---
spec: openflange.org/pipe/v0.1
id: partition
version: 0.1.0
title: Partition
description: Routes items to one of up to eight outputs by key.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  p0: {kind: records, required: false}
  p1: {kind: records, required: false}
  p2: {kind: records, required: false}
  p3: {kind: records, required: false}
  p4: {kind: records, required: false}
  p5: {kind: records, required: false}
  p6: {kind: records, required: false}
  p7: {kind: records, required: false}
parameters:
  key: {type: string, required: true, description: Starlark expression over `item` and `params`.}
  partitions: {type: integer, required: true, minimum: 1, maximum: 8}
implementation: {type: builtin, name: "std:partition"}
---
# std:partition

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Evaluates `key` for every item and sends the unchanged item to one of the
outputs `p0` … `p(n-1)`, where `n` is `partitions` (1 to 8). Items with equal
keys (JSON value equality, as for `std:distinct`) always share an output
within a run, and each output preserves input order.

Assignment:

- a key that is a **non-negative integer** `k` goes to `p(k mod n)` — this is
  normative and portable (an integral number such as `4.0` counts as `4`);
- any other key is assigned by an implementation-defined function. This
  runner uses the 64-bit FNV-1a hash of the key's canonical JSON, which is
  stable across runs but not portable to other runners. Compute an integer
  key when the layout matters.

Connections are checked before the run: every output `p(i)` with `i < n`
must be connected or explicitly discarded (`E_UNCONNECTED` otherwise, since
its items would be lost), and an output with `i ≥ n` must not be connected
(`E_PARAM`).

```yaml
nodes:
  shard:
    pipe: std:partition
    inputs: {in: {from: inputs.events}}
    parameters: {key: "item['user_id']", partitions: 2}
outputs:
  a: {from: shard.outputs.p0}
  b: {from: shard.outputs.p1}
```
