#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// benchmarks/batch — the tidy transformation in Node.js (no dependencies), one NDJSON file per batch.
'use strict';
const fs = require('node:fs');

function tidy(r) {
  const name = r.name.trim().toUpperCase();
  const total = r.qty * r.unitCents;
  return { id: r.id, name, nameLength: name.length, total, tier: total >= 500000 ? 'A' : total >= 50000 ? 'B' : 'C' };
}

const lines = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
lines.on('line', (line) => {                 // batch mode, delivery file: a path per batch
  const req = JSON.parse(line);
  const out = fs.readFileSync(req.input, 'utf8').split('\n').filter((l) => l !== '')
    .map((l) => JSON.stringify(tidy(JSON.parse(l))) + '\n');
  fs.writeFileSync(req.output, out.join(''));
  process.stdout.write('{"ok":true}\n');
});
