---
spec: openflange.org/pipe/v0.1
id: route-by-label
version: 0.1.0
title: Route by label
description: Sends each labelled record to the output named by its label; labels below the confidence threshold go to uncertain.
license: Apache-2.0
keywords: [routing, classification, starlark, example]
maturity: experimental
scope: record
deterministic: true
inputs:
  labelled:
    description: 'Records with "label", "confidence" and "reason".'
outputs:
  positive:
    description: Feedback classified as positive.
    schema:
      format: json-schema
      definition:
        type: object
        required: [text, label, confidence, reason]
        properties:
          label: {const: positive}
          confidence: {type: number, minimum: 0, maximum: 1}
          reason: {type: string}
  negative:
    description: Feedback classified as negative.
    schema:
      format: json-schema
      definition:
        type: object
        required: [text, label, confidence, reason]
        properties:
          label: {const: negative}
          confidence: {type: number, minimum: 0, maximum: 1}
          reason: {type: string}
  uncertain:
    description: Feedback the classifier could not decide. Explicit data for a human or another pipe; never dropped, never guessed.
    schema:
      format: json-schema
      definition:
        type: object
        required: [text, label, confidence, reason]
        properties:
          label: {const: uncertain}
          confidence: {type: number, minimum: 0, maximum: 1}
          reason: {type: string}
parameters:
  minConfidence:
    type: number
    default: 0.7
    minimum: 0
    maximum: 1
    description: A positive or negative label below this confidence is routed to uncertain.
implementation:
  type: script
  language: starlark
  path: route.star
---
# Route by label

Implements the [OpenFlange](https://openflange.org/) specification.

The deterministic half of `classify-feedback-llm`: the model proposes a
label, this pipe decides where the record goes. A label is trusted only at or
above `minConfidence`; a low-confidence label, or one outside the contract,
is routed to `uncertain` with the reason. Nothing is dropped.

Permissions: none (in-process Starlark).
