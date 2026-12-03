#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""llm-extract-model — asks a language model to pull structured fields out of
free text. NDJSON in, NDJSON out, one object per record.

The provider is a deterministic MOCK (no network, no key, no cost). Like a
real model it does not always return what the schema wants — which is why the
pipeline puts std:validate-schema right behind it.
"""
import json
import os
import re
import sys

TOPICS = {"delivery": ("delivery", "shipping", "arrived", "courier"),
          "billing": ("refund", "invoice", "charged", "price"),
          "support": ("support", "agent", "helpdesk")}


def complete(text: str) -> str:
    """MOCK provider: returns the model's reply as raw text."""
    rating = re.search(r"(\d+)\s*(?:/\s*5|stars?)", text)
    email = re.search(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+", text)
    lower = text.lower()
    topic = next((t for t, words in TOPICS.items() if any(w in lower for w in words)), "other")
    return json.dumps({
        "rating": int(rating.group(1)) if rating else None,   # may be null, or 9: not checked here
        "topic": topic,
        "email": email.group(0) if email else None,
    })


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
    usage = {"provider": "mock", "model": "mock-extract-1", "requests": 0, "inputTokens": 0, "outputTokens": 0}
    for n, line in enumerate(sys.stdin, 1):
        record = json.loads(line)
        text = record.get("text") if isinstance(record, dict) else None
        if not isinstance(text, str):
            print(f"llm-extract-model: item {n} has no text", file=sys.stderr)
            return 1
        reply = complete(text)
        usage["requests"] += 1
        usage["inputTokens"] += len(text.split())
        usage["outputTokens"] += len(reply.split())
        try:
            fields = json.loads(reply)
            if not isinstance(fields, dict):
                raise ValueError
        except ValueError:
            fields = {"error": "unusable model reply"}        # fails validation downstream, visibly
        out = {"id": record.get("id"), **fields}
        sys.stdout.write(json.dumps(out, ensure_ascii=False, separators=(",", ":")) + "\n")
        sys.stdout.flush()
    report_usage(usage)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
