# SPDX-License-Identifier: Apache-2.0
# classify-feedback-rules: a deterministic decision tree. Same ports and
# record shape as classify-feedback-llm — a consumer cannot tell them apart.

POSITIVE = ["great", "love", "excellent", "good", "fast", "friendly", "thank", "thanks", "happy", "perfect"]
NEGATIVE = ["late", "broken", "terrible", "bad", "refund", "slow", "rude", "awful", "disappointed", "never"]
NEGATIONS = ["not", "no", "never", "hardly"]

def _words(text):
    out = []
    word = ""
    for c in text.lower().elems():
        if c.isalnum():
            word += c
        elif word:
            out.append(word)
            word = ""
    if word:
        out.append(word)
    return out

def _decide(text):
    """The decision tree. Returns (label, confidence, reason)."""
    if type(text) != "string" or text.strip() == "":
        return ("uncertain", 0.0, "no text")
    words = _words(text)
    pos = len([w for w in words if w in POSITIVE])
    neg = len([w for w in words if w in NEGATIVE])
    if len([w for w in words if w in NEGATIONS]) > 0 and pos > 0:
        # "not good": word counting cannot read this. Say so instead of guessing.
        return ("uncertain", 0.0, "negation next to a positive word")
    if pos > 0 and neg > 0:
        return ("uncertain", 0.0, "mixed signals")
    if pos == 0 and neg == 0:
        return ("uncertain", 0.0, "no sentiment words")
    hits = pos + neg
    confidence = 0.9 if hits >= 2 else 0.7
    if pos > 0:
        return ("positive", confidence, "%d positive word(s)" % pos)
    return ("negative", confidence, "%d negative word(s)" % neg)

def process(item, params):
    if type(item) != "dict":
        fail("feedback must be an object with `id` and `text`")
    label, confidence, reason = _decide(item.get("text"))
    out = dict(item)
    out["label"] = label
    out["confidence"] = confidence
    out["reason"] = reason
    emit(label, out)   # the label is the name of the output port
