# SPDX-License-Identifier: Apache-2.0
# order-totals: sums the line items of an order. Money is kept in integer
# cents, so the arithmetic is exact.

def _problem(order):
    """Returns why the order cannot be processed, or None."""
    if type(order) != "dict":
        return "not an object"
    if "id" not in order:
        return "missing id"
    lines = order.get("lines")
    if type(lines) != "list" or len(lines) == 0:
        return "no lines"
    for line in lines:
        if type(line) != "dict":
            return "line is not an object"
        if type(line.get("qty")) != "int" or line["qty"] <= 0:
            return "qty must be a positive integer"
        if type(line.get("cents")) != "int" or line["cents"] < 0:
            return "cents must be a non-negative integer"
    return None

def process(item, params):
    reason = _problem(item)
    if reason != None:
        if enabled("rejected"):
            emit("rejected", {"order": item, "reason": reason})
            return
        fail("malformed order (%s) and the rejected output is not connected" % reason)

    total = 0
    count = 0
    for line in item["lines"]:
        total += line["qty"] * line["cents"]
        count += line["qty"]
    out = {
        "id": item["id"],
        "items": count,
        "totalCents": total,
        "currency": params["currency"],
    }
    if total > params["largeAbove"]:
        out["large"] = True
    emit("totals", out)
