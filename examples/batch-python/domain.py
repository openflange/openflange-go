#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""email-domain-batch: adds `domain` to every record.

Batch mode, delivery `lines`: every line on stdin is a JSON array of records
(a batch); every line on stdout is the JSON array of the results, same length,
same order. Works without OpenFlange too:

    printf '%s\n' '[{"email":"Alice@Example.COM"},{"email":"nope"}]' | python3 domain.py
    [{"email": "Alice@Example.COM", "domain": "example.com"}, {"email": "nope", "domain": null}]
"""
import json
import sys


def domain(record):
    email = record.get("email") if isinstance(record, dict) else None
    if isinstance(email, str) and email.count("@") == 1 and not email.endswith("@"):
        return email.rsplit("@", 1)[1].lower()
    return None


for line in sys.stdin:
    batch = json.loads(line)
    out = [{**r, "domain": domain(r)} if isinstance(r, dict) else {"value": r, "domain": None} for r in batch]
    sys.stdout.write(json.dumps(out, ensure_ascii=False, separators=(",", ":")))
    sys.stdout.write("\n")
    sys.stdout.flush()  # one answer per batch: the runner waits for it
