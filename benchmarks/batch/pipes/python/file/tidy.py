#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""benchmarks/batch — the tidy transformation in Python (standard library), one NDJSON file per batch."""
import json
import sys


def tidy(r):
    name = r["name"].strip().upper()
    total = r["qty"] * r["unitCents"]
    return {"id": r["id"], "name": name, "nameLength": len(name), "total": total,
            "tier": "A" if total >= 500000 else "B" if total >= 50000 else "C"}


dumps = json.JSONEncoder(separators=(",", ":")).encode
out = sys.stdout
for line in sys.stdin:                      # batch mode, delivery file: a path per batch
    req = json.loads(line)
    with open(req["input"], encoding="utf-8") as src, open(req["output"], "w", encoding="utf-8") as dst:
        for record in src:
            dst.write(dumps(tidy(json.loads(record))) + "\n")
    out.write('{"ok":true}\n')
    out.flush()
