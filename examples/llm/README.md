# llm — generative AI as ordinary pipes

**Question:** do I need a separate "AI workflow" product to put a language
model in a pipeline? **No.** A model call is a pipe like any other: records
in, records or text out, a contract, permissions, tests. A classifier is a
pipe with three outputs.

Everything here runs with **deterministic mock providers**: no network, no
API key, no cost. The mocks are not models and say nothing about model
quality — they exist so the examples and their tests are repeatable.

Needs: `python3` (standard library only); `Rscript` for the first example
only. Commands run from the repository root. Sample input,
[`feedback.ndjson`](feedback.ndjson):

```json
{"id":1,"text":"Great service, I love the new dashboard!"}
{"id":2,"text":"The delivery was late and the box arrived broken."}
{"id":3,"text":"It arrived on Tuesday."}
{"id":4,"text":"Fast delivery, but the support was terrible."}
{"id":5,"text":"Not good at all, I want a refund."}
{"id":6,"text":"Excellent quality, fast and friendly support. Thank you!"}
```

## 1. Decision routing — [`feedback-routing`](feedback-routing/pipeline.yaml)

```
feedback ─▶ classify ─┬─ positive ──▶ R statistics ───▶ positiveStats
                      ├─ negative ──▶ LLM summariser ─▶ negativeSummary
                      └─ uncertain ──────────────────▶ review (for a human)
```

```sh
openflange run ./examples/llm/feedback-routing --grant subprocess --input feedback=examples/llm/feedback.ndjson --output positiveStats=- --output negativeSummary=summary.txt --output review=review.ndjson
```
stdout (statistics of the positive feedback, from [`../r-summary`](../r-summary)):
```json
{"count":2,"mean":0.91,"median":0.91,"sd":0.0848528137423857}
```
`summary.txt` (the negative feedback, summarised):
```
2 feedback item(s). Most mentioned: arrived (1), box (1), broken (1), delivery (1), good (1). [mock summary - no model was called]
```
`review.ndjson` (what the classifier could not decide):
```json
{"id":3,"text":"It arrived on Tuesday.","label":"uncertain","confidence":0.9,"reason":"model reply"}
{"id":4,"text":"Fast delivery, but the support was terrible.","label":"uncertain","confidence":0.5,"reason":"model reply"}
```

**Uncertain results are explicit data, not silent failures.** `uncertain` is
a required output of the classifier: leave it unconnected and the pipeline
does not validate. Here it is the pipeline output `review`, bound to a file
by the command; a `std:file-sink` node would do the same inside the graph.

No R? [`pipeline.rules.yaml`](feedback-routing/pipeline.rules.yaml) is the
same graph with the rules classifier and a Starlark aggregate:

```sh
openflange run ./examples/llm/feedback-routing/pipeline.rules.yaml --grant subprocess --input feedback=examples/llm/feedback.ndjson --output positiveStats=- --output negativeSummary=summary.txt --output review=review.ndjson
```
```json
{"count":2,"mean":0.9,"min":0.9,"max":0.9}
```

## 2. One contract, two classifiers

[`classify-feedback-rules`](classify-feedback-rules) (a deterministic
Starlark decision tree, no permissions) and
[`classify-feedback-llm`](classify-feedback-llm) (a model call, then a
deterministic router) have **the same ports and the same record shape**.
Swapping one for the other is a one-line change in a pipeline.

```sh
openflange run ./examples/llm/classify-feedback-rules --input feedback=examples/llm/feedback.ndjson --output positive=positive.ndjson --output negative=negative.ndjson --output uncertain=uncertain.ndjson
```
```
completed in 782µs — positive: 2 records, negative: 1 record, uncertain: 3 records
```
`uncertain.ndjson` — the tree says *why* it would not decide:
```json
{"id":3,"text":"It arrived on Tuesday.","label":"uncertain","confidence":0,"reason":"no sentiment words"}
{"id":4,"text":"Fast delivery, but the support was terrible.","label":"uncertain","confidence":0,"reason":"mixed signals"}
{"id":5,"text":"Not good at all, I want a refund.","label":"uncertain","confidence":0,"reason":"negation next to a positive word"}
```

The same command with `classify-feedback-llm` (add `--grant subprocess`):
```
completed in 86ms — positive: 2 records, negative: 2 records, uncertain: 2 records
```
The (mock) model reads "Not good at all" as negative; the rules would not
guess. Different quality, same contract. In the LLM variant the model only
*proposes* a label: a deterministic node routes it, and sends low-confidence
labels and unusable replies to `uncertain`.

## 3. Text streaming — [`llm-summarise`](llm-summarise)

Records in, plain text out (`kind: text`), written piece by piece:

```sh
openflange run ./examples/llm/llm-summarise --grant subprocess < examples/llm/feedback.ndjson
```
```
6 feedback item(s). Most mentioned: arrived (2), delivery (2), fast (2), support (2), box (1). [mock summary - no model was called]
```

## 4. Structured extraction, validated — [`llm-extract`](llm-extract/pipeline.yaml)

A model's "structured output" is a promise. `std:validate-schema` behind the
model turns it into a guarantee: what does not match the schema is routed to
`rejected`, with the errors.

```sh
printf '%s\n' '{"id":1,"text":"4/5. Delivery was quick. Reach me at ada@example.com"}' '{"id":2,"text":"I was charged twice."}' | openflange run ./examples/llm/llm-extract --grant subprocess --output extracted=- --output rejected=rejected.ndjson
```
```json
{"id":1,"rating":4,"topic":"delivery","email":"ada@example.com"}
```
`rejected.ndjson`:
```json
{"item":{"id":2,"rating":null,"topic":"billing","email":null},"errors":[{"path":"/rating","message":"got null, want integer"}]}
```

## 5. Embeddings — [`embeddings`](embeddings)

One vector per record, in order (a mock embedder: word hashing, not a model):

```sh
printf '%s\n' '{"id":1,"text":"late delivery"}' '{"id":2,"text":"delivery was late"}' '{"id":3,"text":"great dashboard"}' | openflange run ./examples/llm/embeddings --grant subprocess
```
```json
{"id":1,"embedding":[0.0,0.0,0.0,0.707107,0.0,0.707107,0.0,0.0]}
{"id":2,"embedding":[0.0,0.0,0.0,0.57735,0.0,0.57735,0.57735,0.0]}
{"id":3,"embedding":[0.707107,0.0,0.0,0.0,0.0,0.0,0.707107,0.0]}
```

## Real models (opt-in, never used by tests)

| pipe | provider | what you must know |
|---|---|---|
| [`llm-summarise-anthropic`](llm-summarise-anthropic) | Anthropic Messages API (default `claude-haiku-5-5`) | **costs money, sends record text to Anthropic**, needs the secret `ANTHROPIC_API_KEY`; not run here |
| [`llm-summarise-ollama`](llm-summarise-ollama) | a local model under Ollama | free, data stays on the machine; **untested against a real server** |

Both have exactly the contract of `llm-summarise`; only the permissions differ.

## How these pipes are tested, and what they log

- Tests of model-backed pipes assert **structure** (`schema`, `count`), not
  exact text. Exact values appear only where a test says "because the mock is
  deterministic".
- **Usage** (request and token counts) goes to the runner's **usage
  endpoint** (experimental): the four mock pipes declare
  `implementation.usage: true`, find `usage.url` in the configuration
  document and `POST` their counters to it once, so they appear under the
  node's `usage` in the run report (`openflange run … --report -`). When the
  endpoint is not offered — the script is run by hand — they fall back to
  one `usage {...}` line on stderr. The two real-provider variants still use
  the stderr line only.
- Prompts, replies, record contents and keys are never written to logs.

## Test

One of the test files needs `Rscript` (the R variant of the routing pipeline).

```sh
openflange test ./examples/llm
```
```
ok 36 tests passed in 13 files
```
