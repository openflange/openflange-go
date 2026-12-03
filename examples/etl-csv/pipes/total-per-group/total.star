# SPDX-License-Identifier: Apache-2.0
# total-per-group: one record per window frame. Money is integer cents.

def process(frame, params):
    total = 0
    for order in frame["items"]:
        cents = order["amount_cents"]
        if type(cents) != "int":
            fail("amount_cents must be an integer, got %r" % cents)
        total += cents
    return {
        "customer": frame["window"]["partition"],
        "orders": len(frame["items"]),
        "total_cents": total,
    }
