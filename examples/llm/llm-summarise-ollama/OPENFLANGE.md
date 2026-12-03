---
spec: openflange.org/pipe/v0.1
id: llm-summarise-ollama
version: 0.1.0
title: LLM summarise (local Ollama model)
description: Summarises feedback records as streamed text with a model served by Ollama on this machine. Not verified against a real Ollama server.
license: Apache-2.0
keywords: [llm, ai, summarisation, text, streaming, ollama, local-model, example]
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
    default: llama3.2
    description: Name of a model already pulled into Ollama (`ollama pull llama3.2`).
implementation:
  type: script
  language: python
  path: summarise.py
permissions:
  subprocess: true
  network: ["127.0.0.1:11434"]
---
# LLM summarise (local Ollama model)

Implements the [OpenFlange](https://openflange.org/) specification.

The **same contract** as `../llm-summarise` (records in, streamed text out),
backed by a model running locally under [Ollama](https://ollama.com/). See
[README.md](README.md).

- **Status: untested against a real server.** The request and response
  handling was exercised only against a local stub that imitates Ollama's
  `/api/generate` streaming format. Treat it as a starting point.
- `network: 127.0.0.1:11434` — loopback only. No `remoteData`: record text is
  sent to a process on this machine and does not leave it (provided your
  Ollama server is local, which the fixed URL assumes).
- No secrets, no cost. Not declared `deterministic`.
