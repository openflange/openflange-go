# npm-wrapper — an existing npm package behind a pipe contract

**Question:** how do I use a library that is already on npm as a pipe?
**Write a ten-line wrapper and pin the dependency.** Here the library is
[`ms`](https://www.npmjs.com/package/ms) (MIT, zero dependencies), which
parses durations.

Needs: Node.js ≥ 18 and npm; network access **once**, for the install.
Commands run from the repository root.

## Input → command → output

```sh
(cd examples/npm-wrapper && npm ci --ignore-scripts) && printf '%s\n' '"2 days"' '"1.5h"' '"soon"' | openflange run ./examples/npm-wrapper --grant subprocess
```
```json
{"text":"2 days","ms":172800000}
{"text":"1.5h","ms":5400000}
{"text":"soon","ms":null}
```

Text that is not a duration gets an explicit `"ms": null` — it is answered,
not dropped.

## Supply chain, stated plainly

- **Exact version, committed lockfile.** `package.json` pins `ms` to `2.1.3`
  (no range) and [`package-lock.json`](package-lock.json) records the tarball
  URL and its `sha512` integrity hash. `npm ci` installs exactly that or fails.
- **Lifecycle scripts are never run.** Always install with
  `npm ci --ignore-scripts`: no `preinstall`/`install`/`postinstall` code of
  any package is executed. (`ms` has none; the flag is the rule, not a
  workaround.) OpenFlange itself never runs package lifecycle scripts.
- **Offline after install.** Once `node_modules/` exists, running and testing
  need no network; the pipe declares only the `subprocess` permission.
  `node_modules/` is not committed.
- Without the install the run fails with `E_RUNTIME` ("Cannot find module 'ms'").
- Licences: the wrapper is Apache-2.0; `ms` stays MIT.

## Test

```sh
openflange test ./examples/npm-wrapper --offline
```
```
ok 4 tests passed in 1 file
```
