/** `firstCommitSeq` matches the first published version and does not copy it. */
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { performance } from 'node:perf_hooks';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { ServiceError } from '../src/errors/serviceError.js';
import { Journal } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

function tempPath(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-birth-seq-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return join(directory, 'session.jsonl');
}

function open(t: TestContext): Journal {
  const journal = new Journal(tempPath(t));
  t.after(() => journal.close());
  return journal;
}

test('firstCommitSeq is the published first version, including bounds, rejection and cold open', t => {
  const journal = open(t);
  assert.equal(journal.firstCommitSeq('input:a'), undefined);
  journal.append([
    { id: 'input:a', value: { n: 1, body: 'a' } },
    { id: 'input:b', value: { n: 1, body: 'b' } },
  ]);
  journal.append([{ id: 'note', value: { n: 1 } }]);
  journal.append([{ id: 'input:a', value: { n: 2, body: 'later' } }]);
  const born = journal.versions('input:a')[0]?.commitSeq;
  assert.equal(journal.firstCommitSeq('input:a'), born);
  assert.equal(journal.firstCommitSeq('input:b'), journal.versions('input:b')[0]?.commitSeq);
  assert.equal(journal.firstCommitSeq('input:a', { untilSeq: born }), born);
  assert.equal(journal.firstCommitSeq('input:a', { untilSeq: (born ?? 1) - 1 }), undefined);
  assert.equal(journal.firstCommitSeq('input:a', { untilSeq: Number.NaN }), undefined);
  assert.equal(journal.firstCommitSeq('missing'), undefined);
  assert.equal(journal.firstCommitSeq('note'), journal.versions('note')[0]?.commitSeq);
  const seq = journal.seq;
  assert.throws(() => journal.append([{ id: 'input:a', value: 1 }, { id: 'input:a', value: 2 }]),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-change');
  assert.equal(journal.seq, seq);
  assert.equal(journal.firstCommitSeq('input:a'), born);

  const path = journal.path;
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  assert.equal(cold.firstCommitSeq('input:a'), born);
  assert.equal(cold.firstCommitSeq('input:b'), journal.firstCommitSeq('input:b'));
  assert.equal(cold.versions('input:a')[0]?.commitSeq, born);
});

test('firstCommitSeq touches the target first slot only', t => {
  const journal = open(t);
  const body = 'x'.repeat(4096);
  for (let version = 0; version < 12; version += 1) {
    const changes: Change[] = [{ id: 'input:target', value: { version, body } }];
    for (let other = 0; other < 8; other += 1) changes.push({ id: `input:other-${other}`, value: { version, body } });
    changes.push({ id: `note:${version}`, value: { body } });
    journal.append(changes);
  }
  journal.traceReads();
  assert.equal(journal.firstCommitSeq('input:target'), 1);
  const trace = journal.takeTracedReads();
  journal.stopTrace();
  assert.deepEqual(trace.births, ['input:target']);
  assert.deepEqual(trace.versions, []);
  assert.equal(trace.ids, 1);
  assert.equal(trace.slots, 1);
  assert.equal(trace.batches, 0);
  assert.equal(trace.clones, 0);
  assert.equal(journal.takeTracedReads().ids, 0);
});

/** The sibling scan `capture` used to do: one cloned first version per other id. */
function previousBirths(journal: Journal, ids: readonly string[], until: number): number[] {
  const births = ids.map(id => journal.versions(id, { untilSeq: until })[0]?.commitSeq ?? 0);
  const next: number[] = [];
  for (let index = 0; index < ids.length; index += 1) {
    let bound = Infinity;
    for (let other = 0; other < ids.length; other += 1) {
      if (other === index) continue;
      const born = journal.versions(ids[other], { untilSeq: until })[0];
      if (born !== undefined && born.commitSeq > births[index]) bound = Math.min(bound, born.commitSeq);
    }
    next.push(bound);
  }
  return next;
}

/** The scan `capture` does now: one scalar birth per id, then a successor search. */
function indexedBirths(journal: Journal, ids: readonly string[], until: number): number[] {
  const seqs: number[] = [];
  for (const id of ids) {
    const seq = journal.firstCommitSeq(id, { untilSeq: until });
    if (seq !== undefined) seqs.push(seq);
  }
  seqs.sort((left, right) => left - right);
  const unique: number[] = [];
  for (const seq of seqs) {
    if (unique.length === 0 || unique[unique.length - 1] !== seq) unique.push(seq);
  }
  return ids.map(id => {
    const birth = journal.firstCommitSeq(id, { untilSeq: until }) ?? 0;
    let low = 0;
    let high = unique.length;
    while (low < high) {
      const mid = (low + high) >>> 1;
      if (unique[mid] <= birth) low = mid + 1;
      else high = mid;
    }
    return low === unique.length ? Infinity : unique[low];
  });
}

function milliseconds(work: () => void, repeats = 1): number {
  const start = performance.now();
  for (let count = 0; count < repeats; count += 1) work();
  return (performance.now() - start) / repeats;
}

test('nextBirth stays the same value and drops the quadratic sibling copies', { timeout: 180_000 }, t => {
  const journal = open(t);
  const body = 'x'.repeat(2048);
  const ids: string[] = [];
  for (let index = 0; index < 200; index += 1) {
    const id = `input:n${index}`;
    ids.push(id);
    journal.append([{ id, value: { index, body } }]);
    if (index % 5 === 0) journal.append([{ id: `note:${index}`, value: { body } }]);
  }
  const until = journal.seq;
  const sample = ids.slice(0, 40);
  journal.traceReads();
  const before = previousBirths(journal, sample, until);
  const previousTrace = journal.takeTracedReads();
  const after = indexedBirths(journal, sample, until);
  const indexedTrace = journal.takeTracedReads();
  journal.stopTrace();
  assert.deepEqual(after, before);
  assert.equal(previousTrace.versions.length, sample.length * sample.length);
  assert.equal(previousTrace.clones, sample.length * sample.length);
  assert.equal(previousTrace.batches, 0);
  assert.deepEqual(indexedTrace.versions, []);
  assert.equal(indexedTrace.births.length, sample.length * 2);
  assert.equal(indexedTrace.clones, 0);
  assert.equal(indexedTrace.batches, 0);
  assert.equal(indexedTrace.slots, sample.length * 2);

  const measured: { size: number; oldMs: number; newMs: number }[] = [];
  for (const size of [50, 100, 200]) {
    const slice = ids.slice(0, size);
    assert.deepEqual(indexedBirths(journal, slice, until), previousBirths(journal, slice, until));
    const oldMs = milliseconds(() => previousBirths(journal, slice, until));
    const newMs = milliseconds(() => indexedBirths(journal, slice, until), 20);
    measured.push({ size, oldMs, newMs });
  }
  console.log(`NEXT_BIRTH ${measured.map(row => `N=${row.size} old=${row.oldMs.toFixed(2)}ms new=${row.newMs.toFixed(3)}ms`).join(' ')}`);
  const small = measured[0];
  const large = measured[2];
  assert.ok(large !== undefined && small !== undefined);
  assert.ok(large.oldMs > large.newMs * 8, `old ${large.oldMs}ms should dominate new ${large.newMs}ms`);
  assert.ok(large.oldMs / small.oldMs > large.newMs / Math.max(small.newMs, 0.001), 'indexed growth should be flatter than the sibling scan');
});
