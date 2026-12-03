---
spec: openflange.org/pipe/v0.1
id: mask-email-batch
version: 0.1.0
title: Mask email (batch mode)
description: Masks the middle of the local part of e-mail addresses; routes invalid addresses to `rejected`.
license: Apache-2.0
keywords: [email, mask, privacy, pii, batch, example]
maturity: experimental
scope: record
deterministic: true
batch:
  maxItems: 256
inputs:
  email:
    description: E-mail addresses, one JSON string per NDJSON line.
    schema:
      format: json-schema
      definition: {type: string}
outputs:
  email:
    description: Masked addresses, in input order (invalid inputs are not included).
    schema:
      format: json-schema
      definition: {type: string}
  rejected:
    required: false
    description: Inputs that are not valid addresses, as {"value", "reason"}. If this port is not connected an invalid input fails the run.
    schema:
      format: json-schema
      definition:
        type: object
        properties:
          value: {}
          reason: {type: string}
        required: [value, reason]
parameters:
  character:
    type: string
    default: "*"
    minLength: 1
    maxLength: 1
    description: Masking character; exactly one Unicode code point.
  preserveFirst:
    type: integer
    default: 1
    minimum: 0
    maximum: 8
    description: Number of leading characters of the local part to keep.
  preserveLast:
    type: integer
    default: 1
    minimum: 0
    maximum: 8
    description: Number of trailing characters of the local part to keep.
implementation:
  type: script
  language: starlark
  path: mask.star
---
# Mask email (batch mode)

Implements the [OpenFlange](https://openflange.org/) specification.

The `mask-email` pipe of `examples/email`, rewritten for **batch mode**: the
manifest declares `batch: {maxItems: 256}` and the script defines
`process_batch(items, params)`, which the runner calls with a list of 1 to 256
addresses instead of once per address.

Batch boundaries carry no meaning: the output is the same, in the same order,
for every batch size (the tests pin `maxItems` to 1 and 3 to show it).

See the [README](README.md) for what this buys in Starlark (little) and where
batch mode pays off (subprocess pipes).
