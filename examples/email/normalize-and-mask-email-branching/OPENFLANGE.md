---
spec: openflange.org/pipe/v0.1
id: normalize-and-mask-email-branching
version: 0.1.0
title: Normalize and mask email (branching)
description: Lower-cases e-mail addresses once and emits both the normalised and the masked form; invalid addresses are routed as data.
license: Apache-2.0
keywords: [email, mask, privacy, composite, broadcast]
maturity: experimental
scope: record
inputs:
  email:
    description: E-mail addresses, one JSON string per NDJSON line.
    schema:
      format: json-schema
      definition: {type: string}
outputs:
  masked:
    description: Lower-cased, masked addresses (valid inputs only).
    schema:
      format: json-schema
      definition: {type: string}
  normalized:
    description: Lower-cased addresses (every input).
    schema:
      format: json-schema
      definition: {type: string}
  rejected:
    required: false
    description: Inputs that are not valid addresses, as {"value", "reason"}. If not connected, an invalid input fails the run.
    schema:
      format: json-schema
      definition:
        type: object
        properties:
          value: {}
          reason: {type: string}
        required: [value, reason]
implementation:
  type: pipeline
  path: pipeline.yaml
---
# Normalize and mask email — branching variant

Implements the [OpenFlange](https://openflange.org/) specification.

`lowercase` runs **once**; its output is consumed twice — by the `mask` node
and by the pipeline output `normalized`. Two consumers of one output mean
broadcast, not repeated execution, and there is no producer-side mapping:
both consumers simply reference `lowercase.outputs.text`.

```
inputs.email ─▶ lowercase ─┬─▶ mask ─┬─▶ outputs.masked
                           │         └─▶ outputs.rejected (optional)
                           └─────────▶ outputs.normalized
```

```sh
printf '"Alice@Example.COM"\n' | \
  openflange run ./normalize-and-mask-email-branching \
    --output masked=- --output normalized=normalized.ndjson
# "a***e@example.com"            (stdout)
# "alice@example.com"            (normalized.ndjson)
```

`rejected` is optional. When a consumer connects it (`--output
rejected=rejected.ndjson`), invalid addresses arrive there as
`{"value", "reason"}` and the run completes; when nobody connects it, the
first invalid address fails the run — errors are never dropped silently.

Masking is not anonymisation: the domain and edge characters are preserved.
