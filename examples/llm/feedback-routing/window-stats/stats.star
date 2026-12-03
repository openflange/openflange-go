# SPDX-License-Identifier: Apache-2.0
# window-stats: count, mean, min and max of the `value` member of one window.

def process(item, params):
    values = [r["value"] for r in item["items"]]
    total = 0.0
    for v in values:
        total += v
    return {
        "count": len(values),
        "mean": total / len(values),
        "min": min(values),
        "max": max(values),
    }
