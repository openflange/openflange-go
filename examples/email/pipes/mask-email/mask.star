# mask-email: masks the middle of the local part of an e-mail address.
# Contract: see OPENFLANGE.md next to this file. Lengths are in Unicode
# code points (Starlark strings are UTF-8; elems via codepoints()).

def _reason(item):
    """Returns why item is not a valid address, or None if it is valid."""
    if type(item) != "string":
        return "not a string"
    for c in item.codepoints():
        if c.isspace():
            return "contains whitespace"
    n = item.count("@")
    if n == 0:
        return "missing @"
    if n > 1:
        return "more than one @"
    at = item.rfind("@")
    if at == 0:
        return "empty local part"
    if at == len(item) - 1:
        return "empty domain"
    return None

def process(item, params):
    ch = params["character"]
    if len(list(ch.codepoints())) != 1:
        fail("E_PARAM: parameter `character` must be exactly one Unicode code point")

    reason = _reason(item)
    if reason != None:
        if enabled("rejected"):
            emit("rejected", {"value": item, "reason": reason})
            return None
        fail("invalid e-mail address (%s) and output `rejected` is not connected" % reason)

    at = item.rfind("@")
    local = list(item[:at].codepoints())
    domain = item[at:]
    first = params["preserveFirst"]
    last = params["preserveLast"]
    n = len(local)
    if n <= first + last:
        # short local part: never reveal it entirely
        return ch * n + domain
    return "".join(local[:first]) + ch * (n - first - last) + "".join(local[n - last:]) + domain
