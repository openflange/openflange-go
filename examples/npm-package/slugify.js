#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// slugify — turns each string into a URL slug. One JSON string per line in,
// one JSON string per line out. No dependencies; streams line by line.
'use strict';
const readline = require('node:readline');

function slugify(text) {
  return text
    .normalize('NFKD')                 // "é" → "e" + combining accent
    .replace(/\p{M}/gu, '')            // drop the accents
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, '-')  // anything else becomes one hyphen
    .replace(/^-+|-+$/g, '');
}

const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
let n = 0;
lines.on('line', (line) => {
  n += 1;
  const value = JSON.parse(line);
  if (typeof value !== 'string') {
    console.error(`slugify: item ${n} is not a string`);
    process.exit(1);                   // never guess, never drop silently
  }
  process.stdout.write(JSON.stringify(slugify(value)) + '\n');
});
process.stdout.on('error', (err) => { if (err.code === 'EPIPE') process.exit(0); });
