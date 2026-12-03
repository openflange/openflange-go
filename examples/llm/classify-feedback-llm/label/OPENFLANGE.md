---
spec: openflange.org/pipe/v0.1
id: llm-label
version: 0.1.0
title: LLM sentiment label (mock provider)
description: Adds the sentiment label a language model gives to each feedback record. Ships with a deterministic mock provider.
license: Apache-2.0
keywords: [llm, ai, classification, sentiment, mock, example]
maturity: experimental
scope: record
cardinality: one-to-one
inputs:
  feedback:
    description: 'Feedback records: {"id", "text"}.'
outputs:
  labelled:
    description: 'The same records with "label" (positive, negative or uncertain), "confidence" (0–1) and "reason" added.'
    schema:
      format: json-schema
      definition:
        type: object
        required: [label, confidence, reason]
        properties:
          label: {enum: [positive, negative, uncertain]}
          confidence: {type: number, minimum: 0, maximum: 1}
          reason: {type: string}
implementation:
  type: script
  language: python
  path: label.py
  usage: true
permissions:
  subprocess: true
---
# LLM sentiment label (mock provider)

Implements the [OpenFlange](https://openflange.org/) specification.

One model call per record; the answer is added to the record. The provider in
[`label.py`](label.py) is a **mock**: deterministic, offline, free. It is not
a language model and its answers say nothing about real model quality.

- The model's reply is treated as untrusted text. A reply that is not the
  requested JSON gives `label: uncertain`, `reason: "unusable model reply"` —
  the record is kept, the failure is visible.
- Not declared `deterministic`: a real provider would not be.
- **Usage** (request and token counts) is reported once at the end to the
  runner's usage endpoint (`usage: true` in the manifest) and appears under
  `usage` in the run report; without the endpoint it is one `usage {...}`
  line on stderr. Prompts, replies and records are never logged.

Permissions: `subprocess` (it starts `python3`). No network, no secrets.
