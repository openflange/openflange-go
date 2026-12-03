---
spec: openflange.org/pipe/v0.1
id: email-domain-batch
version: 0.1.0
title: E-mail domain (Python, batch mode)
description: Adds the lower-cased domain of the `email` member to every record; a Python process that receives one JSON array per line.
license: Apache-2.0
keywords: [python, email, domain, batch, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 500
  maxWaitMs: 100
inputs:
  records:
    description: 'Records with an `email` member, e.g. {"id": 1, "email": "Alice@Example.COM"}.'
    schema:
      format: json-schema
      definition: {type: object}
outputs:
  records:
    description: The same records, in order, with `domain` added (null when `email` is not an address).
    schema:
      format: json-schema
      definition:
        type: object
        required: [domain]
        properties:
          domain: {type: [string, "null"]}
implementation:
  type: script
  language: python
  path: domain.py
permissions:
  subprocess: true
---
# E-mail domain (Python, batch mode)

Implements the [OpenFlange](https://openflange.org/) specification.

A Python script (standard library only) in **batch mode**. The runner writes
one JSON array of up to 500 records per line to its standard input; the script
answers each line with one JSON array of the same length. See the
[README](README.md).
