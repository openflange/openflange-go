# llm-summarise-anthropic — the same pipe with a real model (opt-in)

**Question:** how do I swap the mock for a real model? **Use another pipe
with the same contract** — and grant, explicitly, what it needs.

> **This example was not run while building this repository** (no paid API
> calls are made here). The request code follows the official Anthropic
> Python SDK (`anthropic` 2.16.0) and was checked to import, to validate and
> to be refused without grants — not to produce a summary.

## Before you run it

- **Your data leaves your machine.** The `text` of every input record is
  sent to `api.anthropic.com` in one request. Do not feed it records you may
  not share with a third party. Retention and use of API data are governed by
  Anthropic's terms, not by this example.
- **It costs money.** One request per run, billed to your key. With the
  default model `claude-haiku-5-5` the list price was **$0.10 per million
  input tokens and $0.50 per million output tokens** (prompts up to 100K
  tokens; $0.50 / $2.50 beyond) when this was written — check
  <https://platform.claude.com/docs/en/about-claude/pricing> for current
  prices. `maxOutputTokens` (default 4000) caps the output of one run. An
  empty input makes no request.
- **Your key is a secret.** It is read from the environment variable
  `ANTHROPIC_API_KEY`, which the runner hands to the process only when you
  grant `secrets=ANTHROPIC_API_KEY`. It is never a parameter, never in a
  file, never logged.
- **Nothing is logged** except request and token counts (one `usage {...}`
  line on stderr) and error status codes: no prompts, no records, no keys.
- **Never run by tests.** The two tests here only check that the runner
  *refuses* the pipe without grants.

## Install (pinned)

```sh
cd examples/llm/llm-summarise-anthropic && python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt && cd -
```

[`requirements.txt`](requirements.txt) pins the SDK and every transitive
dependency to an exact version. Keep the virtual environment active when you
run the pipe: the runner starts `python3` from `PATH`.

## Run

```sh
export ANTHROPIC_API_KEY=...   # your own key; do not put it in a file in this repository
openflange run ./examples/llm/llm-summarise-anthropic --grant subprocess --grant network=api.anthropic.com:443 --grant remoteData=api.anthropic.com --grant secrets=ANTHROPIC_API_KEY < examples/llm/feedback.ndjson
```

Output: a short plain-text summary, streamed as the model writes it. It
differs from run to run — no output is recorded here because none was
produced.

Leave out any one grant and the runner refuses before anything starts
(`E_PERMISSION`); forget to export the key and it stops with `E_PARAM`
("secret … is not available") — both without contacting the API.

Parameters: `--param model=<model id>` (default `claude-haiku-5-5`),
`--param maxOutputTokens=<n>`. A response that the model declines or that is
cut off at `maxOutputTokens` fails the run rather than passing as a summary.

In a pipeline, the grants and the secret go on the node:

```yaml
summarise:
  pipe: ../llm-summarise-anthropic
  inputs:
    feedback: {from: classify.outputs.negative}
  grants:
    subprocess: true
    network: ["api.anthropic.com:443"]
    remoteData: ["api.anthropic.com"]
    secrets: ["ANTHROPIC_API_KEY"]
  secrets:
    ANTHROPIC_API_KEY: {$secret: ANTHROPIC_API_KEY}
```

A subprocess is not a sandbox: the runner cannot confine the process to the
declared destination. Granting `network` means trusting this code.
