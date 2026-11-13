/** Read-index equivalence: append invalidation, corruption still rejected, replay differential. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-index-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function isCorrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

function logicalLine(seq: number, changes: readonly Change[]): string {
  return JSON.stringify({ version: 1, seq, changes }, (_key, value) => {
    if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('non-finite number');
    return value;
  });
}

/** The pre-index reader: parse every retained logical line from seq 1. */
function replaySnapshot(batches: readonly string[], options: { seqs?: ReadonlySet<number>; untilSeq?: number } = {}): Map<string, unknown> {
  const snapshot = new Map<string, unknown>();
  const untilSeq = options.untilSeq ?? batches.length;
  for (let seq = 1; seq <= batches.length && seq <= untilSeq; seq += 1) {
    if (options.seqs !== undefined && !options.seqs.has(seq)) continue;
    const row = JSON.parse(batches[seq - 1]) as { changes: Change[] };
    for (const change of row.changes) snapshot.set(change.id, change.value);
  }
  return snapshot;
}

function replayVersions(batches: readonly string[], identifier: string, options: { untilSeq?: number } = {}): { commitSeq: number; value: unknown }[] {
  const versions: { commitSeq: number; value: unknown }[] = [];
  const untilSeq = options.untilSeq ?? batches.length;
  for (let seq = 1; seq <= batches.length && seq <= untilSeq; seq += 1) {
    const row = JSON.parse(batches[seq - 1]) as { changes: Change[] };
    for (const change of row.changes) {
      if (change.id === identifier) versions.push({ commitSeq: seq, value: change.value });
    }
  }
  return versions;
}

function assertSnapshot(actual: Map<string, unknown>, expected: Map<string, unknown>): void {
  assert.deepEqual([...actual], [...expected]);
}

test('append publishes a new view and leaves the previous return values unchanged', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  journal.append([{ id: 'a', value: { n: 1, items: [{ n: 1 }] } }]);
  const before = journal.snapshot();
  const versions = journal.versions('a');
  const held = journal.snapshot();
  held.set('a', { n: 99 });
  held.set('extra', true);
  const versionList = versions as { commitSeq: number; value: unknown }[];
  versionList.push({ commitSeq: 9, value: 'nope' });
  (versionList[0].value as { n: number }).n = 8;

  journal.append([{ id: 'a', value: { n: 2, items: [{ n: 2 }] } }, { id: 'b', value: true }]);

  assert.deepEqual([...before], [['a', { n: 1, items: [{ n: 1 }] }]]);
  assert.deepEqual(versions, [
    { commitSeq: 1, value: { n: 8, items: [{ n: 1 }] } },
    { commitSeq: 9, value: 'nope' },
  ]);
  assertSnapshot(journal.snapshot(), new Map<string, unknown>([
    ['a', { n: 2, items: [{ n: 2 }] }],
    ['b', true],
  ]));
  assert.deepEqual(journal.versions('a'), [
    { commitSeq: 1, value: { n: 1, items: [{ n: 1 }] } },
    { commitSeq: 2, value: { n: 2, items: [{ n: 2 }] } },
  ]);
  assert.deepEqual(journal.versions('a', { untilSeq: 1 }), [
    { commitSeq: 1, value: { n: 1, items: [{ n: 1 }] } },
  ]);
  assert.deepEqual(journal.versions('b'), [{ commitSeq: 2, value: true }]);
  assert.deepEqual(journal.snapshot({ untilSeq: 1 }).get('b'), undefined);

  const first = journal.snapshot();
  const second = journal.snapshot();
  assert.notEqual(first, second);
  assert.notEqual(first.get('a'), second.get('a'));
  const listed = journal.versions('a');
  const again = journal.versions('a');
  assert.notEqual(listed, again);
  assert.notEqual(listed[0], again[0]);
  assert.notEqual(listed[0].value, again[0].value);
});

test('a damaged complete line is still corrupt-session and does not change the file', t => {
  const path = tempPath(t);
  const good = `${JSON.stringify({ version: 1, seq: 1, changes: [{ id: 'a', value: 1 }] })}\n`;
  const samples = [
    good + '{broken\n' + `${JSON.stringify({ version: 1, seq: 2, changes: [{ id: 'b', value: 2 }] })}\n`,
    good + `${JSON.stringify({ version: 1, seq: 3, changes: [{ id: 'b', value: 2 }] })}\n`,
  ];
  for (const sample of samples) {
    writeFileSync(path, sample);
    const before = readFileSync(path);
    assert.throws(() => new Journal(path), isCorrupt);
    assert.deepEqual(readFileSync(path), before);
  }
});

test('a failed write does not publish the index and faults later appends', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  t.after(() => journal.close());
  journal.append([{ id: 'kept', value: { n: 1 } }]);
  const before = readFileSync(path);
  const snapshot = journal.snapshot();
  const versions = journal.versions('kept');
  const seam = journal as unknown as { handle: number; writeAll: (handle: number, buffer: Buffer) => void };
  const fd = seam.handle;
  seam.writeAll = () => { throw new Error('disk full'); };
  assert.throws(() => journal.append([{ id: 'kept', value: { n: 2 } }, { id: 'new', value: true }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    assert.equal(error.status, 503);
    return true;
  });
  assert.equal(journal.seq, 1);
  assertSnapshot(journal.snapshot(), snapshot);
  assert.deepEqual(journal.versions('kept'), versions);
  assert.deepEqual(journal.versions('new'), []);
  assert.deepEqual(readFileSync(path), before);
  assert.throws(() => journal.append([{ id: 'later', value: true }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.equal(journal.seq, 1);
  assertSnapshot(journal.snapshot(), snapshot);
  // The seam replaced writeAll; a later successful write must still be refused.
  seam.writeAll = (_handle, buffer) => { writeSync(fd, buffer); };
  assert.throws(() => journal.append([{ id: 'later', value: true }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.deepEqual(readFileSync(path), before);
});

test('cached snapshot and versions match full replay across a random append sequence', t => {
  const path = tempPath(t);
  const journal = new Journal(path);
  const batches: string[] = [];
  const ids = Array.from({ length: 24 }, (_value, index) => `id${index}`);
  let seed = 20261113;
  const random = (): number => {
    seed = Math.imul(seed ^ (seed >>> 15), seed | 1);
    seed ^= seed + Math.imul(seed ^ (seed >>> 7), seed | 61);
    return ((seed ^ (seed >>> 14)) >>> 0) / 4294967296;
  };
  const pick = <T>(items: readonly T[]): T => items[Math.floor(random() * items.length)]!;
  let comparisons = 0;

  const valueAt = (batch: number, slot: number): unknown => {
    const kind = (batch + slot) % 6;
    if (kind === 0) return batch * 10 + slot;
    if (kind === 1) return `v${batch}.${slot}`;
    if (kind === 2) return null;
    if (kind === 3) return slot % 2 === 0;
    if (kind === 4) return { nested: { n: batch, tag: `t${slot}` }, items: [batch, { n: slot }] };
    return [batch, { id: slot, ok: true }];
  };

  const compare = (untilSeq?: number, seqs?: ReadonlySet<number>): void => {
    const options = { ...(untilSeq === undefined ? {} : { untilSeq }), ...(seqs === undefined ? {} : { seqs }) };
    assertSnapshot(journal.snapshot(options), replaySnapshot(batches, options));
    comparisons += 1;
  };

  const compareVersions = (identifier: string, untilSeq?: number): void => {
    const options = untilSeq === undefined ? {} : { untilSeq };
    assert.deepEqual(journal.versions(identifier, options), replayVersions(batches, identifier, options));
    comparisons += 1;
  };

  for (let batch = 1; batch <= 200; batch += 1) {
    const width = 1 + Math.floor(random() * 4);
    const chosen: string[] = [];
    while (chosen.length < width) {
      const id = pick(ids);
      if (!chosen.includes(id)) chosen.push(id);
    }
    const changes = chosen.map((id, slot) => ({ id, value: valueAt(batch, slot) }));
    batches.push(logicalLine(batch, changes));
    journal.append(changes);
    compare();
    compare(undefined, new Set<number>());
    const until = [0, batch - 0.5, batch, batch + 3, Number.NaN][batch % 5]!;
    compare(until);
    const selected = new Set<number>();
    for (let seq = 1; seq <= batch; seq += 1) if (random() < 0.3) selected.add(seq);
    selected.add(batch + 5);
    compare(until, selected);
    compareVersions(pick(ids), until);
    compareVersions(chosen[0]!);
    compareVersions('missing', until);
    if (batch % 17 === 0) {
      assert.throws(() => journal.append([{ id: 'bad id', value: 1 }, { id: 'bad id', value: 2 }]), (error: unknown) => {
        assert.ok(error instanceof ServiceError);
        assert.equal(error.code, 'invalid-change');
        return true;
      });
      compare();
      compareVersions(chosen[0]!);
    }
  }

  assert.equal(journal.seq, 200);
  assert.equal(batches.length, 200);
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  assertSnapshot(cold.snapshot(), replaySnapshot(batches));
  comparisons += 1;
  assertSnapshot(cold.snapshot({ seqs: new Set([1, 50, 200, 999]), untilSeq: 100 }), replaySnapshot(batches, { seqs: new Set([1, 50, 200, 999]), untilSeq: 100 }));
  comparisons += 1;
  for (const id of ids) {
    assert.deepEqual(cold.versions(id), replayVersions(batches, id));
    assert.deepEqual(cold.versions(id, { untilSeq: 40 }), replayVersions(batches, id, { untilSeq: 40 }));
    comparisons += 2;
  }
  // 200 batches × (4 snapshots + 3 versions) + 11 rejected batches × 2 + cold (2 + 24×2).
  assert.equal(comparisons, 200 * 7 + 11 * 2 + 2 + ids.length * 2);
});
