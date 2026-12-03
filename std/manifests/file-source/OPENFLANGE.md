---
spec: openflange.org/pipe/v0.1
id: file-source
version: 0.1.0
title: File source
description: "Source: an NDJSON file. Needs a filesystem.read grant covering `path`."
license: Apache-2.0
maturity: experimental
outputs:
  out: {kind: records}
parameters:
  path: {type: string, required: true}
implementation: {type: builtin, name: "std:file-source"}
---
# std:file-source

Part of the [OpenFlange](https://openflange.org/) standard library (`std`, version 0.1).

A source that reads an NDJSON file (UTF-8, one JSON value per line; blank
lines and invalid JSON are `E_FORMAT`) and emits one item per line. A missing
final newline is tolerated.

## Permission

The permission this pipe needs depends on its `path` parameter, which a
static manifest cannot express; it is a *dynamic permission requirement* of
the standard library: `filesystem.read` covering `path`. The consumer must grant it
and the runner **enforces** it — a granted path covers itself and, for a
directory, everything beneath it, after both are made absolute and symbolic
links are resolved. Without a covering grant the run is refused with
`E_PERMISSION` before the file is touched.

```sh
openflange run pipeline.yaml --grant fs.read=./data
```

`path` must be a literal or a `$param` binding. A relative `path`
resolves against the directory of the pipeline file that contains the node
(the working directory when the pipe is run directly).
