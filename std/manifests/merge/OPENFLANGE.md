---
spec: openflange.org/pipe/v0.1
id: merge
version: 0.1.0
title: Merge
description: Merges several streams into one, interleaved or concatenated.
license: Apache-2.0
maturity: experimental
scope: record
requires: [variadic]
inputs:
  in: {kind: records, variadic: true}
outputs:
  out: {kind: records}
parameters:
  mode: {type: string, enum: [interleave, concat], default: interleave}
implementation: {type: builtin, name: "std:merge"}
---
# std:merge

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit way to feed one input from several producers. Items pass through
unchanged and are never decoded; nothing is dropped and nothing is buffered
beyond the runner's bounded edges.

- `mode: interleave` (default) — items are forwarded as they arrive. The
  relative order of the items **of each producer** is preserved; how the
  producers interleave is unspecified and may differ between runs (the pipe
  is therefore not declared deterministic).
- `mode: concat` — deterministic: everything from the first listed producer,
  then everything from the second, and so on. A later producer is not read
  until the earlier ones have ended, so it is held back by backpressure.

**Concat and shared upstreams.** If one producer broadcasts both to a later
`concat` input and, through a blocking path, to an earlier input of the same
merge, holding back the later branch also holds back the shared producer once
the bounded buffers fill, and the earlier input never ends. The specification
requires a runner to detect that every node is blocked and fail with
`E_RESOURCE`. Prefer `concat` for independent sources and `interleave` for
branches of a common upstream.

`in` is a variadic input, so the pipe declares `requires: [variadic]`. A
producer that is a disconnected optional pipeline input contributes nothing.

```yaml
nodes:
  both:
    pipe: std:merge
    inputs:
      in: {from: [first.outputs.out, second.outputs.out]}
    parameters: {mode: concat}
```
