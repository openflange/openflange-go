#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""llm-summarise — summarises feedback records as streamed text.

NDJSON records in; plain UTF-8 text out, written piece by piece as the
"model" produces it. The provider here is a deterministic MOCK (no network,
no key, no cost). The real-provider variants in ../llm-summarise-anthropic
and ../llm-summarise-ollama have the same contract.
"""
import json
import os
import sys
from collections import Counter

STOPWORDS = {"the", "and", "was", "but", "a", "an", "i", "it", "at", "all", "to", "of", "on", "in", "is", "my", "we", "for"}


def complete(texts):
    """MOCK provider: yields the summary in small pieces, like a streaming model."""
    words = Counter()
    for text in texts:
        for word in "".join(c.lower() if c.isalnum() else " " for c in text).split():
            if word not in STOPWORDS and len(word) > 2:
                words[word] += 1
    top = sorted(words.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
    summary = f"{len(texts)} feedback item(s)."
    if top:
        summary += " Most mentioned: " + ", ".join(f"{w} ({n})" for w, n in top) + "."
    summary += " [mock summary - no model was called]\n"
    for piece in summary.split(" "):
        yield piece if piece.endswith("\n") else piece + " "


def report_usage(usage):
    """Reports usage counters to the runner (CLI protocol, usage endpoint).

    Counts and labels only — never prompts, replies or records. The runner
    offers the endpoint because the manifest says `usage: true`; the counters
    then appear under `usage` in the run report. Without the endpoint (run by
    hand, or by a runner that does not offer it) the fallback is one
    `usage {...}` line on stderr.
    """
    try:
        import urllib.request
        with open(os.environ["OPENFLANGE_CONFIG"], encoding="utf-8") as f:
            cfg = json.load(f)
        request = urllib.request.Request(
            cfg["usage"]["url"], data=json.dumps(usage).encode(), method="POST",
            headers={"Authorization": "Bearer " + cfg["token"], "Content-Type": "application/json"})
        urllib.request.urlopen(request, timeout=5).close()
    except (KeyError, OSError, ValueError):
        print("usage " + json.dumps(usage, separators=(",", ":")), file=sys.stderr)


def main() -> int:
    texts = []
    for n, line in enumerate(sys.stdin, 1):          # a summary needs every record
        record = json.loads(line)
        text = record.get("text") if isinstance(record, dict) else None
        if not isinstance(text, str):
            print(f"llm-summarise: item {n} has no text", file=sys.stderr)
            return 1
        texts.append(text)

    usage = {"provider": "mock", "model": "mock-summary-1", "requests": 1,
             "inputTokens": sum(len(t.split()) for t in texts), "outputTokens": 0}
    for piece in complete(texts):
        sys.stdout.write(piece)
        sys.stdout.flush()                           # text streaming: piece by piece
        usage["outputTokens"] += 1

    report_usage(usage)                              # counts only — never the texts
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
