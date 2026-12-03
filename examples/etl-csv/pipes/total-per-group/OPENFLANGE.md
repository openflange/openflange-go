---
spec: openflange.org/pipe/v0.1
id: total-per-group
version: 0.1.0
title: Total per group
description: Turns each window frame of orders into one record with the group key, the number of orders and the sum of `amount_cents`.
license: Apache-2.0
keywords: [aggregate, sum, window, starlark, example]
maturity: experimental
scope: window
requires: [windows]
cardinality: one-to-one
deterministic: true
inputs:
  groups:
    kind: windows
    description: 'Window frames whose items are orders with an integer `amount_cents`; the partition value is the group key.'
outputs:
  totals:
    kind: records
    description: 'One record per frame: {"customer", "orders", "total_cents"}.'
implementation:
  type: script
  language: starlark
  path: total.star
---
# Total per group

Implements the [OpenFlange](https://openflange.org/) specification.

A Starlark script pipe, run in-process with no permissions. Put it after
`std:window` with `partitionBy`: every frame becomes one record. Amounts are
integer cents, so the sum is exact. An item whose `amount_cents` is not an
integer fails the run with `E_RUNTIME`.
