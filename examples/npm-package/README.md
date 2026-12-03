# npm-package — an npm package that is a pipe

**Question:** how do I ship a pipe as an npm package? **Add a manifest and
one line to `package.json`.** The code stays an ordinary Node.js script that
reads stdin and writes stdout.

Needs: Node.js ≥ 18. No dependencies, nothing to install. Commands run from
the repository root.

## Input → command → output

```sh
printf '%s\n' '"Hello, World!"' '"Crème Brûlée"' | openflange run ./examples/npm-package --grant subprocess
```
```json
"hello-world"
"creme-brulee"
```

Without the runner it is just a Node.js filter:

```sh
printf '%s\n' '"Hello, World!"' '"Crème Brûlée"' | node examples/npm-package/slugify.js
```
```json
"hello-world"
"creme-brulee"
```

## The three files

| file | what it is |
|---|---|
| [`slugify.js`](slugify.js) | the pipe: 30 lines, line in → line out, no dependencies |
| [`OPENFLANGE.md`](OPENFLANGE.md) | the contract: input `text`, output `slug`, one-to-one, deterministic |
| [`package.json`](package.json) | points at the manifest: `"openflange": {"manifest": "OPENFLANGE.md"}` |

The package is marked `"private": true` and is **not published** to npm; it
is a local example. To wrap a package that already exists on npm, see
[`../npm-wrapper`](../npm-wrapper).

A non-string item fails the run (`E_RUNTIME`). Permissions: `subprocess`
(the runner starts `node`).

## Test

```sh
openflange test ./examples/npm-package
```
```
ok 4 tests passed in 1 file
```
