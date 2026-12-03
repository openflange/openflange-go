# SPDX-License-Identifier: Apache-2.0
# mask-email-batch: masks the local part of an email address (reference fixture,
# contract baseline section 10). All lengths are in Unicode code points.

def _invalid(item):
    """Returns the rejection reason, or None when the item is a valid address."""
    if type(item) != "string":
        return "not a string"
    if item.count("@") != 1:
        return "expected exactly one @"
    local, _, domain = item.rpartition("@")
    if local == "":
        return "empty local part"
    if domain == "":
        return "empty domain"
    for c in item.codepoints():
        if c.isspace():
            return "contains whitespace"
    return None

def _mask(item, character, first, last):
    local, _, domain = item.rpartition("@")
    cps = list(local.codepoints())
    n = len(cps)
    if n > first + last:
        masked = "".join(cps[:first]) + character * (n - first - last) + "".join(cps[n - last:])
    else:
        masked = character * n
    return masked + "@" + domain

def process_batch(items, params):
    """Called once per batch with a list of 1..maxItems addresses."""
    character = params["character"]
    if len(list(character.codepoints())) != 1:
        fail("parameter character must be exactly one Unicode code point")
    first = params["preserveFirst"]
    last = params["preserveLast"]

    out = []
    for item in items:
        reason = _invalid(item)
        if reason != None:
            # Record-level errors are data. If `rejected` is not connected
            # this emit fails the run (E_RUNTIME).
            emit("rejected", {"value": item, "reason": reason})
        else:
            out.append(_mask(item, character, first, last))
    return out  # goes to the required output `email`, in order
