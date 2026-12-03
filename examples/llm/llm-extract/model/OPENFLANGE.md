---
spec: openflange.org/pipe/v0.1
id: llm-extract-model
version: 0.1.0
title: LLM extraction, unvalidated (mock provider)
description: Asks a language model for rating, topic and e-mail address of each feedback text. The output is NOT validated; use llm-extract.
license: Apache-2.0
keywords: [llm, ai, extraction, structured-output, mock, example]
maturity: experimental
scope: record
cardinality: one-to-one
inputs:
  feedback:
    description: 'Feedback records: {"id", "text"}.'
outputs:
  candidates:
    description: 'Whatever the model returned, as an object with the record "id" added. Not validated.'
implementation:
  type: script
  language: python
  path: extract.py
  usage: true
permissions:
  subprocess: true
---
# LLM extraction, unvalidated (mock provider)

Implements the [OpenFlange](https://openflange.org/) specification.

The model half of `llm-extract`: one model call per record. Its output is
whatever the model said — possibly `"rating": null`, possibly `"rating": 9`.
The parent pipeline validates it with `std:validate-schema`.

The provider in [`extract.py`](extract.py) is a **mock** (regular
expressions; deterministic, offline, free; not a real model). Usage is
reported to the runner's usage endpoint (`usage: true`; the fallback is one
`usage {...}` line on stderr); texts are never logged.

Permissions: `subprocess` (it starts `python3`). No network, no secrets.
