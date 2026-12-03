#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// slug.js — batch mode, delivery `lines`. Every line on stdin is a JSON array
// of records (a batch); every line on stdout is the JSON array of the results,
// same length, same order. No dependencies. Works without OpenFlange too:
//
//   printf '%s\n' '[{"title":"Crème Brûlée!"},{"title":"x"}]' | node slug.js
//   [{"title":"Crème Brûlée!","slug":"creme-brulee"},{"title":"x","slug":"x"}]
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

const withSlug = (record) => ({ ...record, slug: typeof record.title === 'string' ? slugify(record.title) : null });

const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
lines.on('line', (line) => {
  const batch = JSON.parse(line);                                   // 1..maxItems records
  process.stdout.write(JSON.stringify(batch.map(withSlug)) + '\n'); // one answer per batch
});
process.stdout.on('error', (err) => { if (err.code === 'EPIPE') process.exit(0); });
