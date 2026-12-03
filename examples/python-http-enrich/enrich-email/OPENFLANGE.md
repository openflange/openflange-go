---
spec: openflange.org/pipe/v0.1
id: enrich-email
version: 0.1.0
title: Enrich email (remote HTTP pipe)
description: Adds `domain` (the lower-cased part after @) to each record; null when `email` is not an address. Runs on a server speaking the HTTP Pipe Protocol.
license: Apache-2.0
keywords: [http, remote, python, email, enrichment, example]
maturity: experimental
scope: record
cardinality: one-to-one
deterministic: true
inputs:
  records:
    kind: records
    description: 'Records with an `email` member, e.g. {"id": 1, "email": "alice@example.com"}.'
outputs:
  enriched:
    kind: records
    description: 'The same records, in order, with "domain" added (a string, or null).'
implementation:
  type: http
  url: http://127.0.0.1:8765
  pipe: enrich-email
permissions:
  network: ["127.0.0.1:8765"]
  remoteData: ["127.0.0.1"]
---
# Enrich email (remote HTTP pipe)

Implements the [OpenFlange](https://openflange.org/) specification.

This manifest is the **client-side contract** of a pipe that runs somewhere
else: `implementation.type: http` points at a server speaking the HTTP Pipe
Protocol — here [`../server.py`](../server.py) on loopback. A pipeline uses it
like any local pipe. See [../README.md](../README.md).

- `network: 127.0.0.1:8765` and `remoteData: 127.0.0.1` — every record is
  sent to the server. On loopback the data stays on this machine; point `url`
  at another host and it does not, which is exactly what `remoteData` is for.
- A contract `version` does not pin the server's implementation: the server
  reports a `revision` that changes when its code changes.
- One-to-one: a record that has no valid address still comes back, with
  `"domain": null`.
