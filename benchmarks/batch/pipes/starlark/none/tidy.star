# SPDX-License-Identifier: Apache-2.0
# benchmarks/batch — the tidy transformation in Starlark (in-process), one call per record.

def _tidy(r):
    name = r["name"].strip().upper()
    total = r["qty"] * r["unitCents"]
    tier = "A" if total >= 500000 else ("B" if total >= 50000 else "C")
    return {"id": r["id"], "name": name, "nameLength": len(name), "total": total, "tier": tier}

def process(item, params):
    return _tidy(item)
