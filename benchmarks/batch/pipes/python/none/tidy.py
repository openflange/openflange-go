#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""benchmarks/batch — the tidy transformation in Python (standard library), one record per line."""
import json
import sys


def tidy(r):
    name = r["name"].strip().upper()
    total = r["qty"] * r["unitCents"]
    return {"id": r["id"], "name": name, "nameLength": len(name), "total": total,
            "tier": "A" if total >= 500000 else "B" if total >= 50000 else "C"}


dumps = json.JSONEncoder(separators=(",", ":")).encode
out = sys.stdout
for line in sys.stdin:                      # plain streaming: a record per line
    out.write(dumps(tidy(json.loads(line))) + "\n")
