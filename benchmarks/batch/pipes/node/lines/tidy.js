#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// benchmarks/batch — the tidy transformation in Node.js (no dependencies), one JSON array per line.
'use strict';

function tidy(r) {
  const name = r.name.trim().toUpperCase();
  const total = r.qty * r.unitCents;
  return { id: r.id, name, nameLength: name.length, total, tier: total >= 500000 ? 'A' : total >= 50000 ? 'B' : 'C' };
}

const lines = require('node:readline').createInterface({ input: process.stdin, crlfDelay: Infinity });
lines.on('line', (line) => {                 // batch mode: an array per line, an array back
  process.stdout.write(JSON.stringify(JSON.parse(line).map(tidy)) + '\n');
});
