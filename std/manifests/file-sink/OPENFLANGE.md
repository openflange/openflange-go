---
spec: openflange.org/pipe/v0.1
id: file-sink
version: 0.1.0
title: File sink
description: "Sink: an NDJSON file. Needs a filesystem.write grant covering `path`."
license: Apache-2.0
maturity: experimental
inputs:
  in: {kind: records}
parameters:
  path: {type: string, required: true}
  append: {type: boolean, default: false}
implementation: {type: builtin, name: "std:file-sink"}
---
# std:file-sink

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A sink that writes every item as one NDJSON line (final newline included) to
`path`. The file is created with mode 0644 if needed and truncated unless
`append: true`. Parent directories are not created. Items are copied
byte-for-byte.

**No rollback.** Writes are buffered and flushed at end of stream and on
failure. If the run fails or is cancelled, the file keeps whatever was
written up to that point; the run report's terminal state and
`partialOutput` are authoritative.

## Permission

The permission this pipe needs depends on its `path` parameter, which a
static manifest cannot express; it is a *dynamic permission requirement* of
the standard library: `filesystem.write` covering `path`. The consumer must grant it
and the runner **enforces** it — a granted path covers itself and, for a
directory, everything beneath it, after both are made absolute and symbolic
links are resolved. Without a covering grant the run is refused with
`E_PERMISSION` before the file is touched.

```sh
openflange run pipeline.yaml --grant fs.write=./out
```

`path` must be a literal or a `$param` binding. A relative `path`
resolves against the directory of the pipeline file that contains the node
(the working directory when the pipe is run directly).
