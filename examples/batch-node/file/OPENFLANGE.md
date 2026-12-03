---
spec: openflange.org/pipe/v0.1
id: slug-batch-file
version: 0.1.0
title: Slug (Node.js, batch files)
description: 'Adds a URL slug of `title` to every record; a Node.js process that receives each batch as an NDJSON file.'
license: Apache-2.0
keywords: [node, javascript, slug, batch, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
batch:
  maxItems: 10000
  maxWaitMs: 500
  delivery: file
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
  path: slug-file.js
permissions:
  subprocess: true
---
# Slug (Node.js, batch files)

Implements the [OpenFlange](https://openflange.org/) specification.

With `delivery: file` each batch of up to 10,000 records is an NDJSON file.
The script is told its path on standard input, reads the file, writes the
result to the `output` path and acknowledges with `{"ok":true}`. See the
[README](../README.md).
