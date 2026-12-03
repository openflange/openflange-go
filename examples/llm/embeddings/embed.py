#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""embeddings — one vector per record. NDJSON in, NDJSON out.

The embedder is a deterministic MOCK (feature hashing with SHA-256: no model,
no network, no key, no cost). Texts that share words get similar vectors, so
it is enough to demonstrate the contract — not to do real semantic search.
"""
import hashlib
import json
import math
import os
import sys

DIMENSIONS = int(os.environ.get("OPENFLANGE_PARAM_DIMENSIONS", "8"))


def embed(text: str):
    """MOCK embedder: hash each word into a bucket, then L2-normalise."""
    vector = [0.0] * DIMENSIONS
    for word in "".join(c.lower() if c.isalnum() else " " for c in text).split():
        digest = hashlib.sha256(word.encode("utf-8")).digest()
        bucket = int.from_bytes(digest[:4], "big") % DIMENSIONS
        vector[bucket] += 1.0 if digest[4] % 2 == 0 else -1.0
    norm = math.sqrt(sum(v * v for v in vector))
    return [round(v / norm, 6) if norm else 0.0 for v in vector]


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
    count = 0
    for n, line in enumerate(sys.stdin, 1):
        record = json.loads(line)
        text = record.get("text") if isinstance(record, dict) else None
        if not isinstance(text, str):
            print(f"embeddings: item {n} has no text", file=sys.stderr)
            return 1
        out = {"id": record.get("id"), "embedding": embed(text)}
        sys.stdout.write(json.dumps(out, separators=(",", ":")) + "\n")
        sys.stdout.flush()
        count += 1
    report_usage({"provider": "mock", "model": "mock-hash-embedding-1", "requests": count})
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BrokenPipeError:
        sys.exit(0)
