# tugql — TugQL queries as sources

**Status: In development.** There is nothing to run in this directory yet.

**Question:** can a TugQL query feed an OpenFlange pipeline? **That is the
plan, inside DataTug** — not in the standalone `openflange` runner.

- TugQL sources run **inside DataTug**, which provides them as the
  runtime-specific pipe `builtin:datatug/query`. A `builtin:<runtime>/…`
  reference is, by design, not portable: the standalone runner in this
  repository rejects it with `E_UNSUPPORTED`. DataTug reuses its own
  connections and query execution; the query result becomes an ordinary
  `records` stream that any pipe here can consume.
- In the other direction, [RFC 0002 — Pipes as query-language
  functions](https://github.com/openflange/spec/blob/main/rfcs/0002-pipes-as-query-functions.md)
  (state: *proposed*) describes how a query language such as TugQL can call
  *function-like* pipes — one input, one output, `cardinality: one-to-one`,
  `deterministic: true` — as scalar functions. `lowercase` in
  [`../email/pipes/lowercase`](../email/pipes/lowercase) is such a pipe.

Nothing in this directory is implemented or tested. The RFC is a proposal,
and any TugQL syntax it shows is illustrative.

Implements nothing yet; see the [OpenFlange](https://openflange.org/) specification.
