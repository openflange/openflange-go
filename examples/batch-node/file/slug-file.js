#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// slug-file.js — batch mode, delivery `file`. For every batch the runner
// writes one line to stdin:
//     {"input": "<path>", "output": "<path>", "items": <n>}
// The input file is plain NDJSON (one record per line). The script writes its
// output as NDJSON to the `output` path and then prints {"ok":true}.
'use strict';
const fs = require('node:fs');
const readline = require('node:readline');

function slugify(text) {
  return text
    .normalize('NFKD')
    .replace(/\p{M}/gu, '')
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, '-')
    .replace(/^-+|-+$/g, '');
}

const withSlug = (record) => ({ ...record, slug: typeof record.title === 'string' ? slugify(record.title) : null });

const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
lines.on('line', (line) => {
  const request = JSON.parse(line);
  const out = fs.readFileSync(request.input, 'utf8')
    .split('\n')
    .filter((l) => l !== '')
    .map((l) => JSON.stringify(withSlug(JSON.parse(l))) + '\n');
  fs.writeFileSync(request.output, out.join(''));   // an empty file for no output
  process.stdout.write('{"ok":true}\n');            // the batch is done
});
process.stdout.on('error', (err) => { if (err.code === 'EPIPE') process.exit(0); });
