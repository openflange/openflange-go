# batch-node — a Node.js process in batch mode

Batch mode hands a Node.js script a bounded group of records at a time instead
of one line per record. Two pipes do the same row-wise transformation (add a
URL `slug` of `title`), with no dependencies:

| pipe | manifest | how a batch arrives |
|---|---|---|
| [`lines/`](lines) | `batch: {maxItems: 1000, maxWaitMs: 100}` | one JSON array per stdin line; one JSON array per stdout line |
| [`file/`](file) | `batch: {maxItems: 10000, maxWaitMs: 500, delivery: file}` | an NDJSON file; its path arrives as `{"input", "output", "items"}` on stdin, the answer is `{"ok":true}` |

```sh
printf '%s\n' '{"id":1,"title":"Crème Brûlée!"}' '{"id":2,"title":"Hello, World"}' \
  | openflange run ./examples/batch-node/lines --grant subprocess
# {"id":1,"title":"Crème Brûlée!","slug":"creme-brulee"}
# {"id":2,"title":"Hello, World","slug":"hello-world"}
openflange test ./examples/batch-node
```

The core of the `lines` script — one `JSON.parse` and one `JSON.stringify` per
batch:

```js
lines.on('line', (line) => {
  const batch = JSON.parse(line);
  process.stdout.write(JSON.stringify(batch.map(withSlug)) + '\n');
});
```

and of the `file` script:

```js
lines.on('line', (line) => {
  const request = JSON.parse(line);          // {"input", "output", "items"}
  const out = fs.readFileSync(request.input, 'utf8').split('\n').filter((l) => l !== '')
    .map((l) => JSON.stringify(withSlug(JSON.parse(l))) + '\n');
  fs.writeFileSync(request.output, out.join(''));
  process.stdout.write('{"ok":true}\n');
});
```

Both are ordinary programs: the `lines` script can be fed array lines by hand
(`printf '%s\n' '[{"title":"x"}]' | node lines/slug.js`).

Rules that matter (CLI specification, sections 5.1 and 5.2):

- exactly one answer line per request line — that line is how the runner knows
  the batch is done; `process.stdout.write` on a pipe is flushed for you;
- both pipes declare `cardinality: one-to-one`, so every answer (or output
  file) must have exactly as many items as its batch;
- batch boundaries carry no meaning: the tests run the same data with one and
  with two records per batch and expect the same output. Try it on any pipe:
  `openflange test ./examples/batch-node --batch 3`.

How much batching buys a Node.js pipe — less than it buys R, more than
nothing — is measured in [`benchmarks/batch`](../../benchmarks/batch/README.md).

Requires Node.js (verified with v22.23.4).
