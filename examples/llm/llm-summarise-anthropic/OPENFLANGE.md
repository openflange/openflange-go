---
spec: openflange.org/pipe/v0.1
id: llm-summarise-anthropic
version: 0.1.0
title: LLM summarise (Anthropic API — opt-in, paid)
description: Summarises feedback records as streamed text with a Claude model through the Anthropic Messages API. Sends record text to Anthropic and costs money.
license: Apache-2.0
keywords: [llm, ai, summarisation, text, streaming, anthropic, claude, example]
maturity: experimental
scope: dataset
inputs:
  feedback:
    description: 'Feedback records: {"id", "text"}; `text` must be a string.'
outputs:
  summary:
    kind: text
    description: The summary as UTF-8 text, streamed as it is generated.
parameters:
  model:
    type: string
    default: claude-haiku-5-5
    description: Anthropic model id.
  maxOutputTokens:
    type: integer
    default: 4000
    minimum: 256
    maximum: 64000
    description: Upper bound on generated tokens (a cost cap). A summary cut off at this bound fails the run.
implementation:
  type: script
  language: python
  path: summarise.py
permissions:
  subprocess: true
  network: ["api.anthropic.com:443"]
  remoteData: ["api.anthropic.com"]
  secrets: ["ANTHROPIC_API_KEY"]
---
# LLM summarise (Anthropic API — opt-in, paid)

Implements the [OpenFlange](https://openflange.org/) specification.

The **same contract** as `../llm-summarise` (records in, streamed text out),
backed by a real model. Read [README.md](README.md) before running it: it
**transmits your data** and **costs money**.

- `remoteData: api.anthropic.com` — the `text` of every input record leaves
  your machine.
- `secrets: ANTHROPIC_API_KEY` — passed to the process only when granted;
  never a parameter, never logged.
- `network: api.anthropic.com:443` — a subprocess is not a sandbox: the
  runner cannot confine the process to that destination, so granting it means
  trusting this code.
- Never run by the test suite. Not declared `deterministic`.
