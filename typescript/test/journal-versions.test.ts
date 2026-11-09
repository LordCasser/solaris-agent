/** Single-record versions preserve committed physical history without mutable aliases. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-versions-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

test('versions enumerate one id in commit order with a fixed upper bound and cold replay', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  assert.deepEqual(journal.versions('shared'), []);
  journal.append([{ id: 'shared', value: { round: 1 } }]);
  journal.append([{ id: 'other', value: 'unrelated' }]);
  journal.append([{ id: 'shared', value: null }, { id: 'other', value: 2 }]);
  const upper = journal.seq;
  const fixed = journal.versions('shared', { untilSeq: upper });
  const expected = [{ commitSeq: 1, value: { round: 1 } }, { commitSeq: 3, value: null }];
  assert.deepEqual(fixed, expected);
  journal.append([{ id: 'shared', value: { round: 2 } }]);
  assert.deepEqual(fixed, expected);
  assert.deepEqual(journal.versions('shared', { untilSeq: upper }), expected);
  assert.deepEqual(journal.versions('shared', { untilSeq: 0 }), []);
  assert.deepEqual(journal.versions('missing'), []);
  const latest = [...expected, { commitSeq: 4, value: { round: 2 } }];
  assert.deepEqual(journal.versions('shared'), latest);
  assert.deepEqual(journal.versions('shared', { untilSeq: undefined }), latest);
  assert.deepEqual(journal.versions('shared', { untilSeq: 100 }), latest);
  const bytes = readFileSync(path);
  journal.close();
  assert.deepEqual(journal.versions('shared'), latest);
  const cold = new Journal(path);
  t.after(() => cold.close());
  assert.deepEqual(cold.versions('shared'), latest);
  assert.deepEqual(cold.versions('shared', { untilSeq: upper }), expected);
  assert.deepEqual(readFileSync(path), bytes);
});

test('versions do not alias append changes, current records, or previous reads', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  const value = { nested: { count: 1 }, items: [{ count: 1 }] };
  const changes = [{ id: 'shared', value }];
  journal.append(changes);
  const expected = [{ commitSeq: 1, value: { nested: { count: 1 }, items: [{ count: 1 }] } }];
  const first = journal.versions('shared');
  value.nested.count = 2;
  changes[0].id = 'changed';
  changes.push({ id: 'shared', value: { nested: { count: 9 }, items: [] } });
  const record = journal.records.get('shared') as typeof value;
  record.items[0].count = 3;
  assert.deepEqual(first, expected);
  const returned = first[0].value as typeof value;
  returned.nested.count = 4;
  returned.items[0].count = 4;
  assert.equal(record.nested.count, 2);
  assert.equal(record.items[0].count, 3);
  assert.deepEqual(journal.versions('shared'), expected);
  assert.deepEqual(journal.snapshot().get('shared'), expected[0].value);
});

test('real oversized batch rejection adds no version and leaves durable history unchanged', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'shared', value: 'accepted' }]);
  const before = journal.versions('shared');
  const bytes = readFileSync(path);
  assert.throws(() => journal.append([
    { id: 'shared', value: 'rejected' },
    { id: 'oversized', value: 'x'.repeat(MAX_RECORD_BYTES) },
  ]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'record-too-large');
    assert.equal(error.status, 413);
    return true;
  });
  assert.equal(journal.seq, 1);
  assert.equal(journal.records.get('shared'), 'accepted');
  assert.deepEqual(journal.versions('shared'), before);
  assert.deepEqual(journal.versions('oversized'), []);
  assert.deepEqual(readFileSync(path), bytes);
  journal.append([{ id: 'shared', value: 'next' }]);
  const expected = [...before, { commitSeq: 2, value: 'next' }];
  assert.deepEqual(journal.versions('shared'), expected);
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  assert.deepEqual(cold.versions('shared'), expected);
});
