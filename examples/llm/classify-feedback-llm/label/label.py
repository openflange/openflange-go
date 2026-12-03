#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""llm-label — asks a language model for the sentiment of each record.

NDJSON in, NDJSON out, one answer per record. The provider here is a
deterministic MOCK (no network, no key, no cost) so that tests are repeatable.
A real provider would replace `complete()` and nothing else: the reply is
treated as untrusted text either way.
"""
import json
import os
import sys

PROMPT = ('Classify the sentiment of this customer feedback. Reply with JSON only: '
          '{"label": "positive" | "negative" | "uncertain", "confidence": 0..1}\n\n')

POSITIVE = {"great", "love", "excellent", "good", "fast", "friendly", "thank", "thanks", "happy", "perfect"}
NEGATIVE = {"late", "broken", "terrible", "bad", "refund", "slow", "rude", "awful", "disappointed"}
NEGATIONS = {"not", "no", "never", "hardly"}


def complete(prompt: str) -> str:
    """MOCK provider: returns what a model might reply, as raw text.

    Deterministic. Unlike the rules pipe it reads a negation ("not good" is
    negative) — and, like a real model, it sometimes replies with something
    that is not the JSON it was asked for.
    """
    text = prompt[len(PROMPT):]
    words = "".join(c.lower() if c.isalnum() else " " for c in text).split()
    if not words:
        return "I'm sorry, there is no feedback to classify."        # not JSON
    score = 0
    for i, word in enumerate(words):
        sign = -1 if i > 0 and words[i - 1] in NEGATIONS else 1
        if word in POSITIVE:
            score += sign
        elif word in NEGATIVE:
            score -= sign
    if score == 0:
        mixed = any(w in POSITIVE or w in NEGATIVE for w in words)
        return json.dumps({"label": "uncertain", "confidence": 0.5 if mixed else 0.9})
    confidence = round(min(0.45 + 0.2 * abs(score), 0.97), 2)
    return json.dumps({"label": "positive" if score > 0 else "negative", "confidence": confidence})


def parse_reply(reply: str):
    """A model's reply is untrusted text. Anything unexpected becomes None."""
    try:
        data = json.loads(reply)
        label, confidence = data["label"], data["confidence"]
    except (ValueError, KeyError, TypeError):
        return None
    if label not in ("positive", "negative", "uncertain"):
        return None
    if isinstance(confidence, bool) or not isinstance(confidence, (int, float)) or not 0 <= confidence <= 1:
        return None
    return label, confidence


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
    usage = {"provider": "mock", "model": "mock-sentiment-1", "requests": 0, "inputTokens": 0, "outputTokens": 0}
    for n, line in enumerate(sys.stdin, 1):
        record = json.loads(line)
        if not isinstance(record, dict):
            print(f"llm-label: item {n} is not an object", file=sys.stderr)
            return 1
        text = record.get("text")
        prompt = PROMPT + (text if isinstance(text, str) else "")
        reply = complete(prompt)
        usage["requests"] += 1
        usage["inputTokens"] += len(prompt.split())      # mock token count: words
        usage["outputTokens"] += len(reply.split())

        parsed = parse_reply(reply)
        if parsed is None:
            # Never guess and never drop: say that the reply was unusable.
            record.update(label="uncertain", confidence=0.0, reason="unusable model reply")
        else:
            record.update(label=parsed[0], confidence=parsed[1], reason="model reply")
        sys.stdout.write(json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n")
        sys.stdout.flush()                               # streams: one answer per record

    report_usage(usage)                                  # counts only — never prompts, replies or records
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
