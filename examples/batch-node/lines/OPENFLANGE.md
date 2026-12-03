---
spec: openflange.org/pipe/v0.1
id: slug-batch
version: 0.1.0
title: Slug (Node.js, batch mode)
description: 'Adds a URL slug of `title` to every record; a Node.js process that receives one JSON array per line.'
license: Apache-2.0
keywords: [node, javascript, slug, batch, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 1000
  maxWaitMs: 100
inputs:
  records:
    description: 'Records with a `title` member, e.g. {"id": 1, "title": "Crème Brûlée!"}.'
    schema:
      format: json-schema
      definition: {type: object}
outputs:
  records:
    description: The same records, in order, with `slug` added (null when `title` is not a string).
    schema:
      format: json-schema
      definition:
        type: object
        required: [slug]
        properties:
          slug: {type: [string, "null"]}
implementation:
  type: script
  language: node
  path: slug.js
permissions:
  subprocess: true
---
# Slug (Node.js, batch mode)

Implements the [OpenFlange](https://openflange.org/) specification.

A Node.js script (no dependencies) in **batch mode**. The runner writes one
JSON array of up to 1000 records per line to its standard input; the script
answers each line with one JSON array of the same length. See the
[README](../README.md).
