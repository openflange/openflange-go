---
spec: openflange.org/pipe/v0.1
id: csv-encode
version: 0.1.0
title: CSV encode
description: Serialises records as CSV text.
license: Apache-2.0
maturity: experimental
scope: record
inputs:
  in: {kind: records}
outputs:
  out: {kind: text, mediaTypes: [text/csv, "text/plain; charset=utf-8"]}
parameters:
  header: {type: boolean, default: true}
  delimiter: {type: string, default: ","}
  fields: {type: array, description: Column names. Default is the first record's member names.}
implementation: {type: builtin, name: "std:csv-encode"}
---
# std:csv-encode

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

The explicit — and lossy with respect to types — conversion from records to
CSV text (it is never inserted automatically: in CSV everything is text, and
`null` and `""` coincide).

Columns are `fields`, or the member names of the **first** record in their
order. With `header: true` (default) a header row is written first.

- Rows end with LF (`\n`), including the last one.
- A string is written as it is, quoted with `"` (embedded quotes doubled)
  only when it contains the delimiter, a quote, CR or LF.
- A number is written as its original literal; `true`/`false` as those
  words; `null` and absent members as an empty field.
- A member holding an array or an object fails the run (`E_RUNTIME`): CSV
  cannot represent it losslessly, convert it first.
- When the columns came from the first record, a later record with a member
  that is not a column fails the run instead of losing it. With `fields`,
  other members are ignored (an explicit projection).
- An item that is not an object fails.
- Empty input: with `fields` and `header: true` only the header row is
  written; otherwise the output is empty.

**CSV injection.** Values beginning with `=`, `+`, `-` or `@` can be
evaluated as formulas by spreadsheet software. The encoder never alters data
to prevent this; sanitise before handing CSV to spreadsheet users.
