/** Shared prefix reads: incremental bounds, aliased values, caller-owned maps. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { Journal } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-journal-shared-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function publishedBatches(journal: Journal): Change[][] {
  return (journal as unknown as { batches: Change[][] }).batches;
}

function valueAt(batches: readonly Change[][], seq: number, id: string): unknown {
  const change = batches[seq - 1]?.find(item => item.id === id);
  assert.ok(change, `${id} missing from batch ${seq}`);
  return change.value;
}

/** Twenty increasing bounds. Full replay visits Σ untilSeq; the shared path visits each batch once. */
const BOUNDS = Array.from({ length: 20 }, (_, index) => index + 1);
const FULL_BATCH_VISITS = BOUNDS.reduce((sum, until) => sum + until, 0);
const FULL_CLONE_VISITS = BOUNDS.reduce((sum, until) => sum + until + 1, 0);

test('shared snapshots match a full replay and visit each batch once', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  for (let seq = 1; seq <= 20; seq += 1) {
    journal.append([
      { id: 'anchor', value: { n: seq, nested: { n: seq } } },
      { id: `k${seq}`, value: { n: seq, tag: 'fresh' } },
    ]);
  }

  journal.traceReads();
  const shared = BOUNDS.map(until => journal.sharedSnapshot({ untilSeq: until }));
  const incremental = journal.takeTracedReads();

  journal.traceReads();
  const replayed = BOUNDS.map(until => journal.snapshot({ untilSeq: until }));
  const full = journal.takeTracedReads();

  assert.equal(full.batches, FULL_BATCH_VISITS);
  assert.equal(full.clones, FULL_CLONE_VISITS);
  assert.equal(incremental.batches, 20);
  assert.equal(incremental.clones, 0);
  const batches = publishedBatches(journal);
  for (let index = 0; index < BOUNDS.length; index += 1) {
    const until = BOUNDS[index]!;
    assert.deepEqual([...shared[index]!], [...replayed[index]!]);
    assert.deepEqual([...shared[index]!.keys()], ['anchor', ...BOUNDS.slice(0, until).map(seq => `k${seq}`)]);
    assert.equal(Object.is(shared[index]!.get('anchor'), valueAt(batches, until, 'anchor')), true);
    assert.equal(Object.is(shared[index]!.get('k1'), valueAt(batches, 1, 'k1')), true);
    assert.equal(Object.is(shared[index]!.get('anchor'), replayed[index]!.get('anchor')), false);
    assert.equal(Object.is(shared[index]!.get('anchor'), journal.records.get('anchor')), false);
  }

  journal.traceReads();
  const again = journal.sharedSnapshot({ untilSeq: 20 });
  const warm = journal.takeTracedReads();
  assert.equal(warm.batches, 0);
  assert.equal(warm.clones, 0);
  assert.notEqual(again, shared[19]);
  assert.deepEqual([...again], [...shared[19]!]);
});

test('append keeps an earlier shared map and extends only the new bound', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  journal.append([{ id: 'anchor', value: { n: 1 } }, { id: 'k1', value: { n: 1 } }]);
  const held = journal.sharedSnapshot({ untilSeq: 1 });
  const heldAnchor = held.get('anchor');
  const picture = [...held];

  journal.append([{ id: 'anchor', value: { n: 2 } }, { id: 'k2', value: { n: 2 } }]);
  assert.deepEqual([...held], picture);
  assert.equal(Object.is(held.get('anchor'), heldAnchor), true);
  assert.equal(held.has('k2'), false);

  journal.traceReads();
  const next = journal.sharedSnapshot({ untilSeq: 2 });
  const traced = journal.takeTracedReads();
  assert.equal(traced.batches, 1);
  assert.equal(traced.clones, 0);
  assert.deepEqual([...next], [...journal.snapshot({ untilSeq: 2 })]);
  assert.equal(Object.is(next.get('anchor'), valueAt(publishedBatches(journal), 2, 'anchor')), true);
  assert.equal(Object.is(held.get('anchor'), valueAt(publishedBatches(journal), 1, 'anchor')), true);
  assert.notEqual(held.get('anchor'), next.get('anchor'));

  next.set('intruder', true);
  next.delete('k1');
  const reread = journal.sharedSnapshot({ untilSeq: 2 });
  assert.equal(reread.has('intruder'), false);
  assert.equal(reread.has('k1'), true);
  assert.deepEqual([...reread], [...journal.snapshot({ untilSeq: 2 })]);
  assert.deepEqual([...journal.sharedSnapshot({ untilSeq: 1 })], [...journal.snapshot({ untilSeq: 1 })]);
});

test('a repaired or truncated tail does not reuse the previous instance base', t => {
  const path = tempPath(t);
  const opened: Journal[] = [];
  t.after(() => {
    for (const journal of opened) journal.close();
  });
  const live = new Journal(path);
  opened.push(live);
  live.append([{ id: 'anchor', value: { n: 1 } }, { id: 'k1', value: { n: 1 } }]);
  live.append([{ id: 'anchor', value: { n: 2 } }, { id: 'k2', value: { n: 2 } }]);
  live.append([{ id: 'anchor', value: { n: 3 } }, { id: 'kept', value: { n: 3 } }]);
  const warm = live.sharedSnapshot();
  assert.equal(warm.has('kept'), true);
  live.close();

  const bytes = readFileSync(path);
  assert.equal(bytes.at(-1), 0x0a);
  writeFileSync(path, bytes.subarray(0, -1));
  const repaired = new Journal(path);
  opened.push(repaired);
  repaired.traceReads();
  const repairedShared = repaired.sharedSnapshot();
  const repairedTrace = repaired.takeTracedReads();
  assert.equal(repaired.seq, 3);
  assert.equal(repairedTrace.batches, 3);
  assert.equal(repairedTrace.clones, 0);
  assert.deepEqual([...repairedShared], [...repaired.snapshot()]);
  assert.equal(Object.is(repairedShared.get('kept'), valueAt(publishedBatches(repaired), 3, 'kept')), true);
  repaired.close();

  const complete = readFileSync(path);
  const lineEnd = complete.lastIndexOf(0x0a, complete.length - 2);
  writeFileSync(path, complete.subarray(0, lineEnd + 1));
  const truncated = new Journal(path);
  opened.push(truncated);
  truncated.traceReads();
  const truncatedShared = truncated.sharedSnapshot();
  const truncatedTrace = truncated.takeTracedReads();
  assert.equal(truncated.seq, 2);
  assert.equal(truncatedTrace.batches, 2);
  assert.equal(truncatedTrace.clones, 0);
  assert.equal(truncatedShared.has('kept'), false);
  assert.deepEqual([...truncatedShared], [...truncated.snapshot()]);
  assert.equal(Object.is(truncatedShared.get('anchor'), valueAt(publishedBatches(truncated), 2, 'anchor')), true);
  truncated.close();

  writeFileSync(path, Buffer.concat([readFileSync(path), Buffer.from('{"version":1', 'utf8')]));
  const torn = new Journal(path);
  opened.push(torn);
  torn.traceReads();
  const tornShared = torn.sharedSnapshot();
  const tornTrace = torn.takeTracedReads();
  assert.equal(torn.seq, 2);
  assert.equal(tornTrace.batches, 2);
  assert.deepEqual([...tornShared], [...torn.snapshot()]);
});

test('snapshot still isolates after a shared prefix was retained', t => {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  journal.append([{ id: 'anchor', value: { n: 1, nested: { n: 1 } } }]);
  const shared = journal.sharedSnapshot();
  journal.traceReads();
  const isolated = journal.snapshot();
  const traced = journal.takeTracedReads();
  assert.equal(traced.batches, 1);
  assert.equal(traced.clones, 1);
  assert.deepEqual(isolated.get('anchor'), { n: 1, nested: { n: 1 } });
  assert.equal(Object.is(shared.get('anchor'), isolated.get('anchor')), false);
  const mutated = isolated.get('anchor') as { n: number; nested: { n: number } };
  mutated.n = 9;
  mutated.nested.n = 9;
  assert.deepEqual(journal.snapshot().get('anchor'), { n: 1, nested: { n: 1 } });
  assert.deepEqual(shared.get('anchor'), { n: 1, nested: { n: 1 } });
});
