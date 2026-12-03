# python-http-enrich — a pipe that runs on another server

**Question:** my transformation lives in a service I cannot (or do not want
to) ship as code — can it still be a pipe? **Yes.** Serve it over the HTTP
Pipe Protocol: open a session, POST the input stream, GET the output stream.
A pipeline then uses it like a local pipe, with explicit grants for where the
data goes.

Needs: `python3` (standard library only), `curl`, `jq`. Commands run from the
repository root.

## Input → command → output (plain curl, no OpenFlange software)

```sh
python3 examples/python-http-enrich/server.py & sleep 1; examples/python-http-enrich/curl-demo.sh; kill %1
```
```
input:  HTTP 204
status: completed
{"id":1,"email":"Alice@Example.COM","domain":"example.com"}
{"id":2,"email":"not-an-address","domain":null}
```

[`curl-demo.sh`](curl-demo.sh) is the whole protocol in four steps:

```sh
B=http://127.0.0.1:8765
# 1. open a session
ID=$(curl -sS -X POST "$B/pipes/enrich-email/sessions" -H 'Content-Type: application/json' \
       -d '{"version":"0.1.0","inputs":["records"],"outputs":["enriched"],"parameters":{}}' | jq -r .sessionId)
# 2. attach the output reader first, in the background
curl -sSN "$B/sessions/$ID/outputs/enriched" > enriched.ndjson &
# 3. stream the input; 204 arrives when the whole body has been read
printf '%s\n' '{"id":1,"email":"Alice@Example.COM"}' '{"id":2,"email":"not-an-address"}' \
  | curl -sS -X POST -H 'Content-Type: application/x-ndjson' -T - "$B/sessions/$ID/inputs/records"
wait
# 4. the session status is the authoritative outcome
curl -sS "$B/sessions/$ID" | jq -r .state     # completed
```

Discovery, from a real run:

```sh
curl -sS http://127.0.0.1:8765/pipes
```
```json
{"pipes": [{"id": "enrich-email", "title": "Enrich email", "url": "pipes/enrich-email", "version": "0.1.0"}], "spec": "openflange.org/http/v0.1"}
```

## It streams

Feeding one record per second, each enriched record arrived within the same
second, before the input was finished (timestamps are seconds):

```
28.229 {"id":1,"email":"u1@x.io","domain":"x.io"}
29.227 {"id":2,"email":"u2@x.io","domain":"x.io"}
30.231 {"id":3,"email":"u3@x.io","domain":"x.io"}
input done 204
```

## When things go wrong (all observed with curl)

| situation | what the server does |
|---|---|
| a line is not JSON | input answered `400` `E_FORMAT`; the open output is **reset** (`curl: (56) Recv failure: Connection reset by peer`), so a truncated stream cannot pass for a complete one; status `failed` |
| second reader on the same output | `409` `E_PROTOCOL` |
| wrong `Content-Type` on the input | `415` `E_MEDIA` |
| a required port left out of the session | `422` `E_UNCONNECTED` |
| unknown parameter | `400` `E_PARAM` |
| version not served (`"version":"2.0.0"`) | `409` `E_UNSUPPORTED` |
| the output reader disconnects | session `cancelled` (`E_CANCELLED`) |
| `DELETE /sessions/{id}` | `204`, session `cancelled`; repeating it is also `204` |

## In a pipeline

[`pipeline.yaml`](pipeline.yaml) references the remote pipe through the
client-side manifest [`enrich-email/OPENFLANGE.md`](enrich-email/OPENFLANGE.md)
(`implementation.type: http`), grants it exactly the loopback destination,
and filters the result with a local pipe:

```yaml
enrich:
  pipe: ./enrich-email
  inputs:
    records: {from: inputs.records}
  grants:
    network: ["127.0.0.1:8765"]
    remoteData: ["127.0.0.1"]
```

```sh
python3 examples/python-http-enrich/server.py & sleep 1; printf '%s\n' '{"id":1,"email":"Alice@Example.COM"}' '{"id":2,"email":"not-an-address"}' '{"id":3,"email":"bob@example.org"}' | openflange run ./examples/python-http-enrich/pipeline.yaml; kill %1
```
```json
{"id":1,"email":"Alice@Example.COM","domain":"example.com"}
{"id":3,"email":"bob@example.org","domain":"example.org"}
```

The run report (`--report`) records where the node ran and which revision
answered, for example
`"server":"127.0.0.1:8765","revision":"eefd7d08dcfa","version":"0.1.0"` (the
revision is a hash of `server.py`, so it changes whenever the server's code does).

Without the grants the runner refuses before any connection is made:

```
E_PERMISSION: node "enrich-email": pipe "enrich-email" needs permissions that were not granted: network: 127.0.0.1:8765; remoteData: 127.0.0.1
```

and without the server the run fails, it does not hang:

```
E_RUNTIME: request to 127.0.0.1:8765 failed: dial tcp 127.0.0.1:8765: connect: connection refused (node enrich)
```

This part needs a runner whose `openflange version --capabilities` lists the
`http` adapter; an older build answers `E_UNSUPPORTED`, and
`scripts/run-examples.sh` then skips these tests and says why.

## Test

The tests need the server running (the two harnesses start it themselves):

```sh
python3 examples/python-http-enrich/server.py & sleep 1; openflange test ./examples/python-http-enrich/tests/python-http-enrich.test.yaml ./examples/python-http-enrich/enrich-email; kill %1
```
```
ok 5 tests passed in 2 files
```

## Good to know

- **Loopback only, no authentication.** The server binds `127.0.0.1` and
  issues unguessable session ids (192 random bits) instead of tokens. Do not
  expose it to a network as it is; put TLS and authentication in front.
- `remoteData` is declared even on loopback: the manifest should stay true
  when `url` is changed to a real host.
- The server logs one line per request (method and path, session ids
  elided) — never record contents.
- Not implemented in this small server: a maximum session duration,
  trailers, HTTP/2.
