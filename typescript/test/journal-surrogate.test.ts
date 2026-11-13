/** Journal append rejects unpaired surrogates and keeps well-formed UTF-16 text. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-surrogate-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function units(value: string): number[] {
  const codes: number[] = [];
  for (let index = 0; index < value.length; index += 1) codes.push(value.charCodeAt(index));
  return codes;
}

function open(t: TestContext): { path: string; journal: Journal } {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'kept', value: 'seed' }]);
  return { path, journal };
}

/** A rejected batch must not publish, and the file must stay byte-identical. */
function rejectsUnpaired(journal: Journal, path: string, value: unknown): void {
  const before = readFileSync(path);
  const seq = journal.seq;
  assert.throws(
    () => journal.append([{ id: 'bad', value }, { id: 'also', value: 'not-written' }]),
    (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'invalid-json');
      assert.equal(error.status, 400);
      return true;
    },
  );
  assert.equal(journal.seq, seq);
  assert.equal(journal.records.get('kept'), 'seed');
  assert.equal(journal.records.has('bad'), false);
  assert.equal(journal.records.has('also'), false);
  assert.deepEqual(readFileSync(path), before);
}

test('a lone high surrogate is invalid-json and appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, 'x\uD800y');
});

test('a lone low surrogate is invalid-json and appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, '\uDC00');
});

test('well-formed pairs and BMP text round-trip code unit for code unit', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  const samples = {
    emoji: '😀',
    pair: '\uD83D\uDE00',
    astral: '\uD800\uDC00',
    max: '\uDBFF\uDFFF',
    text: '中文',
    replacement: '\uFFFD',
    mixed: 'a😀b中\uFFFD\uD800\uDC00',
    literalEscape: '\\uD800',
    emojiKey: { '😀': 'value' },
  };
  journal.append([
    { id: 'emoji', value: samples.emoji },
    { id: 'pair', value: samples.pair },
    { id: 'astral', value: samples.astral },
    { id: 'max', value: samples.max },
    { id: 'text', value: samples.text },
    { id: 'replacement', value: samples.replacement },
    { id: 'mixed', value: samples.mixed },
    { id: 'literalEscape', value: samples.literalEscape },
    { id: 'emojiKey', value: samples.emojiKey },
  ]);
  assert.equal(journal.seq, 1);
  journal.close();

  const cold = new Journal(path);
  t.after(() => cold.close());
  for (const [id, value] of Object.entries(samples)) {
    const read = cold.records.get(id);
    if (typeof value === 'string') {
      assert.equal(typeof read, 'string');
      assert.deepEqual(units(read as string), units(value));
    } else {
      assert.deepEqual(read, value);
    }
  }
});

test('a lone surrogate nested in an object or array appends nothing', t => {
  const { path, journal } = open(t);
  rejectsUnpaired(journal, path, { level: [{ inner: { text: 'no\uD800' } }] });
  rejectsUnpaired(journal, path, ['ok', { deep: ['\uDC00'] }]);
  rejectsUnpaired(journal, path, { '\uD800': 'key' });
  rejectsUnpaired(journal, path, '😀\uD800');
});
