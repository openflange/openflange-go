# llm-summarise-ollama — the same pipe with a local model

**Question:** can I use a model that runs on my own machine, so that no data
leaves it? **Yes** — same contract as [`../llm-summarise`](../llm-summarise),
talking to [Ollama](https://ollama.com/) on loopback.

> **Status: untested against a real Ollama server.** No Ollama is installed
> where this repository was built. The script was exercised only against a
> small local stub imitating Ollama's `/api/generate` streaming format (it
> printed the stub's text and usage counts). Treat it as a starting point and
> expect to adjust it.

Needs: `python3` (standard library only), an Ollama server on
`127.0.0.1:11434`, and a pulled model (`ollama pull llama3.2`).

```sh
openflange run ./examples/llm/llm-summarise-ollama --grant subprocess --grant network=127.0.0.1:11434 < examples/llm/feedback.ndjson
```

Output: a short plain-text summary, streamed as the model writes it (not
recorded here — see the status above). Without a server the run fails
cleanly, which *was* verified:

```
E_RUNTIME: python3 exited with status 1: llm-summarise-ollama: no Ollama server on 127.0.0.1:11434 (node llm-summarise-ollama)
```

- Permissions: `subprocess` and `network: 127.0.0.1:11434`. No `remoteData`
  (the text goes to a process on this machine), no secrets, no cost.
- `--param model=<name>` selects another pulled model.
- Only counts are logged (`usage {...}` on stderr): no prompts, no records.
- The one test here checks the permission refusal; no test calls a model.
