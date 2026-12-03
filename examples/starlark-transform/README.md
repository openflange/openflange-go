# starlark-transform — a small script pipe that runs in-process

**Question:** how do I write a transformation that is more than a one-line
expression, without starting a subprocess or granting any permission?
**Write a Starlark script**: a `process(item, params)` function, run inside
the runner, sandboxed, with no I/O.

Needs: nothing but `openflange`. Commands run from the repository root.

## Input → command → output

```sh
printf '%s\n' '{"id":1,"lines":[{"sku":"a","qty":2,"cents":1250},{"sku":"b","qty":1,"cents":99}]}' | openflange run ./examples/starlark-transform
```
```json
{"id":1,"items":3,"totalCents":2599,"currency":"EUR"}
```

## A second output for records that cannot be processed

```sh
printf '%s\n' '{"id":1,"lines":[{"sku":"a","qty":2,"cents":1250}]}' '{"id":2,"lines":[]}' | openflange run ./examples/starlark-transform --output totals=- --output rejected=rejected.ndjson
```
```json
{"id":1,"items":2,"totalCents":2500,"currency":"EUR"}
```
`rejected.ndjson`:
```json
{"order":{"id":2,"lines":[]},"reason":"no lines"}
```

If nobody connects `rejected`, a malformed order **fails the run** (exit
status 1) instead of disappearing:

```
E_RUNTIME: item 1: malformed order (no lines) and the rejected output is not connected (node order-totals)
```

## What [`totals.star`](totals.star) shows

- `process(item, params)` is called once per record, in order;
- `emit(port, value)` writes to a named output; `enabled(port)` tells whether
  an optional output is connected;
- integers are exact — totals are computed in cents, and a 30-digit quantity
  keeps every digit (see `tests/big.ndjson`);
- parameters (`currency`, `largeAbove`) are validated before the run starts.

Permissions: none. The contract is in [`OPENFLANGE.md`](OPENFLANGE.md).

## Test

```sh
openflange test ./examples/starlark-transform
```
```
ok 7 tests passed in 1 file
```
