/** Journal snapshots preserve selected physical commit versions. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-snapshot-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

test('snapshot replays the last selected version and excludes other physical commits', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  journal.append([
    { id: 'shared', value: { version: 'A1' } },
    { id: 'base', value: 'A1' },
  ]);
  journal.append([
    { id: 'shared', value: { version: 'A2' } },
    { id: 'sibling', value: 'A2' },
  ]);
  journal.append([
    { id: 'shared', value: { version: 'A3' } },
    { id: 'branch', value: 'B3' },
  ]);
  journal.append([{ id: 'later', value: 'A4' }]);

  const snapshot = journal.snapshot({ seqs: new Set([1, 3, 4]), untilSeq: 3 });
  assert.deepEqual(snapshot, new Map<string, unknown>([
    ['shared', { version: 'A3' }],
    ['base', 'A1'],
    ['branch', 'B3'],
  ]));
  assert.deepEqual(journal.snapshot(), new Map<string, unknown>([
    ['shared', { version: 'A3' }],
    ['base', 'A1'],
    ['sibling', 'A2'],
    ['branch', 'B3'],
    ['later', 'A4'],
  ]));
  assert.deepEqual(journal.snapshot({ seqs: new Set() }), new Map());
});

test('live and cold snapshots match after repairing complete and dropping residual tails', t => {
  const path = tempPath(t);
  const opened: Journal[] = [];
  t.after(() => {
    for (const journal of opened) journal.close();
  });
  const live = new Journal(path);
  opened.push(live);
  live.append([{ id: 'shared', value: { version: 1 } }]);
  live.append([{ id: 'shared', value: { version: 2 } }, { id: 'tail', value: true }]);
  const expected = live.snapshot({ seqs: new Set([1, 2]), untilSeq: 2 });
  const expectedLatest = live.snapshot();
  live.close();

  const bytes = readFileSync(path);
  assert.equal(bytes.at(-1), 0x0a);
  writeFileSync(path, bytes.subarray(0, -1));
  const cold = new Journal(path);
  opened.push(cold);
  assert.deepEqual(cold.snapshot({ seqs: new Set([1, 2]), untilSeq: 2 }), expected);
  assert.deepEqual(cold.snapshot(), expectedLatest);
  assert.equal(readFileSync(path).at(-1), 0x0a);
  cold.close();

  const completeLog = readFileSync(path);
  writeFileSync(path, Buffer.concat([completeLog, Buffer.from('{"version":1', 'utf8')]));
  const afterTornTail = new Journal(path);
  opened.push(afterTornTail);
  assert.equal(afterTornTail.seq, 2);
  assert.deepEqual(afterTornTail.snapshot(), expectedLatest);
  assert.deepEqual(readFileSync(path), completeLog);
});

test('record-too-large rejection leaves records, sequence, and physical snapshots unchanged', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());

  assert.throws(
    () => journal.append([{ id: 'oversized', value: 'x'.repeat(MAX_RECORD_BYTES) }]),
    (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'record-too-large');
      assert.equal(error.status, 413);
      return true;
    },
  );
  assert.equal(journal.seq, 0);
  assert.equal(journal.records.size, 0);
  assert.deepEqual(journal.snapshot(), new Map());
  assert.equal(readFileSync(path).length, 0);

  journal.append([{ id: 'accepted', value: true }]);
  assert.equal(journal.seq, 1);
  assert.deepEqual(journal.snapshot(), new Map([['accepted', true]]));
});

test('snapshot mutations stay isolated from append inputs, records, and other snapshots', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  const original = { nested: { count: 1 }, items: [{ count: 1 }] };
  journal.append([{ id: 'value', value: original }]);
  const originalSnapshot = journal.snapshot();
  const committed = { nested: { count: 1 }, items: [{ count: 1 }] };

  original.nested.count = 2;
  original.items[0].count = 2;
  assert.deepEqual(originalSnapshot.get('value'), committed);

  const record = journal.records.get('value') as typeof committed;
  record.nested.count = 3;
  record.items[0].count = 3;
  assert.deepEqual(originalSnapshot.get('value'), committed);

  const returned = journal.snapshot();
  const returnedValue = returned.get('value') as typeof committed;
  returnedValue.nested.count = 4;
  returnedValue.items[0].count = 4;
  assert.deepEqual(originalSnapshot.get('value'), committed);
  assert.equal(record.nested.count, 3);
  assert.deepEqual(journal.snapshot().get('value'), committed);
});
