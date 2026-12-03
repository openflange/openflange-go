---
spec: openflange.org/pipe/v0.1
id: distinct
version: 0.1.0
title: Distinct
description: Keeps the first item for every distinct key; bounded by maxKeys.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: records}
parameters:
  fields: {type: array, description: Member names forming the key. Default is the whole item.}
  maxKeys: {type: integer, default: 1000000, minimum: 1}
implementation: {type: builtin, name: "std:distinct"}
---
# std:distinct

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

Passes an item only the first time its key is seen; later items with the same
key are consumed (that is this pipe's purpose, not a silent drop). Passed
items are not re-encoded.

The key is the whole item, or — with `fields` — the tuple of those top-level
members (an absent member is distinct from a `null` member). Keys are
compared as **JSON values**: objects are equal regardless of member order,
numbers are equal when they are mathematically equal (`1`, `1.0` and `10e-1`
are one key; the comparison is exact, not floating point), strings are
compared by code point without Unicode normalisation.

**Bounded state.** The pipe remembers at most `maxKeys` keys (keys longer
than 32 bytes are kept as SHA-256 digests). One key more fails the run with
`E_RESOURCE`; keys are never evicted. With `fields`, a non-object item fails
with `E_RUNTIME`.
