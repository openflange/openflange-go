---
spec: openflange.org/pipe/v0.1
id: http-source
version: 0.1.0
title: HTTP source
description: "Source: NDJSON fetched with one HTTP GET. Needs a network grant for the URL's host:port."
license: Apache-2.0
maturity: experimental
outputs:
  out: {kind: records}
parameters:
  url: {type: string, required: true}
  timeoutMs: {type: integer, default: 30000, minimum: 1}
implementation: {type: builtin, name: "std:http-source"}
---
# std:http-source

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A source that performs one HTTP `GET` on `url` and streams the response body
as NDJSON (one JSON value per line), emitting items while the download is in
progress. A response status other than 200 fails the run with `E_RUNTIME`;
malformed lines are `E_FORMAT`. `timeoutMs` bounds the whole exchange
including the body; exceeding it fails with `E_TIMEOUT`.

## Permission and safety

The permission depends on the `url` parameter (a *dynamic permission
requirement* of the standard library): `network` for the URL's `host:port`
(default ports 443/80). The consumer must grant it and the runner
**enforces** it, refusing with `E_PERMISSION` otherwise:

- HTTPS only; plain HTTP is accepted for loopback addresses only;
- the address actually connected to is checked after DNS resolution: a public
  host name can never reach loopback, private or link-local addresses (SSRF
  protection);
- redirects are limited, re-checked per hop against the grant (a redirect to
  another host needs that host granted too), and may not downgrade to HTTP;
- no cookies, no proxy from the environment, no credentials. Authenticated
  sources are out of scope for the standard library in v0.1.

```sh
openflange run pipeline.yaml --grant network=data.example.org:443
```
