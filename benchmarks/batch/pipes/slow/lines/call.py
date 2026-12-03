#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""benchmarks/batch — the tidy transformation in Python (standard library), with a 5 ms call per batch."""
import json
import sys
import time

def tidy(r):
    name = r["name"].strip().upper()
    total = r["qty"] * r["unitCents"]
    return {"id": r["id"], "name": name, "nameLength": len(name), "total": total,
            "tier": "A" if total >= 500000 else "B" if total >= 50000 else "C"}


dumps = json.JSONEncoder(separators=(",", ":")).encode
out = sys.stdout
for line in sys.stdin:
    batch = json.loads(line)
    time.sleep(0.005)                       # the "remote call": 5 ms, the whole batch
    out.write(dumps([tidy(r) for r in batch]) + "\n")
    out.flush()
