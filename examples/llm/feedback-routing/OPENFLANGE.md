---
spec: openflange.org/pipe/v0.1
id: feedback-routing
version: 0.1.0
title: Feedback routing
description: Classifies feedback and routes it — positive to R statistics, negative to an LLM summariser, uncertain to human review. Ships with deterministic mock providers.
license: Apache-2.0
keywords: [llm, ai, routing, classification, summarisation, statistics, composite, mock, example]
maturity: experimental
scope: dataset
inputs:
  feedback:
    description: 'Feedback records: {"id", "text"}.'
outputs:
  positiveStats:
    description: 'One record: count, mean, median and sd of the confidence of positive feedback.'
  negativeSummary:
    kind: text
    description: A text summary of the negative feedback.
  review:
    description: Feedback the classifier could not decide, for human review. A required output — it cannot be forgotten.
implementation:
  type: pipeline
  path: pipeline.yaml
permissions:
  subprocess: true
---
# Feedback routing

Implements the [OpenFlange](https://openflange.org/) specification.

"AI decision routing" is not a special kind of workflow: it is a pipeline of
ordinary pipes. A classifier with three outputs feeds three ordinary
consumers. See [../README.md](../README.md) for input → command → output.

```
feedback ─▶ classify ─┬─ positive ──▶ R statistics ───▶ positiveStats
                      ├─ negative ──▶ LLM summariser ─▶ negativeSummary
                      └─ uncertain ──────────────────▶ review
```

- `pipeline.yaml` uses the LLM classifier and R. `pipeline.rules.yaml` is the
  same graph with the deterministic rules classifier and a Starlark aggregate
  — no R needed. The classifiers share one contract, so swapping them is a
  one-line change.
- **Uncertain feedback is data.** It leaves on the required output `review`;
  bind it to a file (`--output review=review.ndjson`) or connect a sink. A
  pipeline that ignores it does not validate (`E_UNCONNECTED`).
- All model providers are **mocks** (deterministic, offline, free).

Permissions: `subprocess` (Python for the mock models, Rscript for the statistics).
