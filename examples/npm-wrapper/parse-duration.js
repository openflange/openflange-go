#!/usr/bin/env node
// SPDX-License-Identifier: Apache-2.0
// parse-duration — wraps the npm package `ms` (https://www.npmjs.com/package/ms,
// MIT) as a pipe: "2 days" → {"text":"2 days","ms":172800000}.
// The wrapper is only the plumbing: read a line, call the library, write a line.
'use strict';
const readline = require('node:readline');
const ms = require('ms');

const lines = readline.createInterface({ input: process.stdin, crlfDelay: Infinity });
let n = 0;
lines.on('line', (line) => {
  n += 1;
  const text = JSON.parse(line);
  if (typeof text !== 'string') {
    console.error(`parse-duration: item ${n} is not a string`);
    process.exit(1);
  }
  // `ms` returns undefined for text it does not understand, and throws for an
  // empty or very long string. Either way the answer is an explicit null.
  let value = null;
  try {
    const parsed = ms(text);
    if (typeof parsed === 'number' && Number.isFinite(parsed)) value = parsed;
  } catch (_) { /* not a duration */ }
  process.stdout.write(JSON.stringify({ text, ms: value }) + '\n');
});
process.stdout.on('error', (err) => { if (err.code === 'EPIPE') process.exit(0); });
