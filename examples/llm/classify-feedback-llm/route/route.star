# SPDX-License-Identifier: Apache-2.0
# route-by-label: sends each labelled record to the output named by its label.
# A label is only trusted above `minConfidence`; everything else — including
# labels that are not in the contract — goes to `uncertain`, with the reason.

def process(item, params):
    label = item.get("label")
    confidence = item.get("confidence")
    out = dict(item)
    if label not in ("positive", "negative", "uncertain") or type(confidence) not in ("int", "float"):
        out["label"] = "uncertain"
        out["confidence"] = 0.0
        out["reason"] = "label outside the contract"
    elif label != "uncertain" and confidence < params["minConfidence"]:
        out["label"] = "uncertain"
        out["reason"] = "low confidence: model said %s" % label
    emit(out["label"], out)
