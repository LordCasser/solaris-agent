/** Explicit workflow request caches through the real Journal encoding boundary. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

type Block = { type: 'text' | 'reasoning'; text: string };
type Result = { text: string; blocks: Block[]; stop: 'stop' | 'tools' | 'length' };
type Row = { version: number; seq: number; changes: Change[] };
type Damage = [string, (changes: Change[]) => void];

function object(value: unknown): Record<string, unknown> {
  assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}
function value(changes: readonly Change[], id: string): Record<string, unknown> {
  return object(changes.find(change => change.id === id)?.value);
}
function entries(checkpoint: unknown): Record<string, unknown> { return object(object(checkpoint).requests); }
function entry(changes: readonly Change[], key = 'q'): Record<string, unknown> { return object(entries(value(changes, 'workflow'))[key]); }
function corrupt(error: unknown): boolean {
  assert.ok(error instanceof ServiceError); assert.equal(error.code, 'corrupt-session'); assert.equal(error.status, 503); return true;
}
function space(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-cache-codec-'));
  const path = join(directory, 'session.jsonl'); const journal = new Journal(path);
  t.after(() => { journal.close(); rmSync(directory, { recursive: true, force: true }); });
  return { path, journal, bodies: join(directory, 'session.artifacts') };
}
function response(large = false): Result {
  const blocks: Block[] = [{ type: 'reasoning', text: 'why🙂\n"' }, { type: 'text', text: '' },
    { type: 'text', text: large ? '雪🙂"\\\n'.repeat(32_000) : '雪🙂"\\\n' },
    { type: 'reasoning', text: '' }, { type: 'text', text: 'e\u0301終' }];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}
function fixture(result = response(), kind = 'workflow', inputRef = 'A', ref = 'r'): Change[] {
  return [
    { id: 'session', value: { kind } },
    { id: `input:${inputRef}`, value: { requestId: inputRef, round: 2 } },
    { id: `request:${ref}`, value: { requestRef: ref, purpose: 'answer', origin: kind === 'loop' ? 'loop-round' : 'investigation',
      owner: { submissionId: inputRef, unknown: { kept: [null, true, 1] } }, result } },
    { id: `attempt:${ref}:1`, value: { requestRef: ref, number: 1, status: 'succeeded', responseRef: ref, ...result } },
    { id: 'workflow', value: { inputRef, round: 2, revision: 1, state: { kept: true }, saved: {},
      requests: { q: { status: 'completed', text: result.text, responseRef: ref, metadata: { nested: [null, true, 1] }, optional: null } } } },
  ];
}
function rows(path: string): Row[] { return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row); }
function values(changes: readonly Change[]): Map<string, unknown> { return new Map(changes.map(change => [change.id, structuredClone(change.value)])); }
function coldEquals(path: string, expected: Map<string, unknown>): void {
  // 片 4 hydrate 路径：有 manifest 的 loop journal 打开为按需物化的记录视图
  //（LazyRecords）。恢复窗口内的整表迭代给出物理值，因此先做一次公开读
  //（snapshot，同时断言与 dense 值一致）翻转到稳态，再比较物化后的记录序列。
  const cold = new Journal(path);
  try { assert.deepEqual(cold.snapshot(), expected); assert.deepEqual([...cold.records], [...expected]); }
  finally { cold.close(); }
}
function noIo<T>(t: TestContext, operation: () => T): T {
  for (const method of ['readFileSync', 'openSync', 'writeSync', 'fsyncSync', 'mkdirSync', 'renameSync', 'unlinkSync'] as const) {
    t.mock.method(fs, method, () => { throw new Error(`unexpected I/O: ${method}`); });
  }
  syncBuiltinESMExports();
  try { return operation(); } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
}
function node(id: string, parent: string | null, seq: number, depth: number): Change {
  return { id: `node:${id}`, value: { nodeId: id, parent, seq, depth } };
}
function branch(id: string, head: string, baseHead: string, createdSeq: number): Change {
  return { id: `branch:${id}`, value: { branchId: id, head, baseHead, createdSeq } };
}
function current(branchId: string, head: string): Change { return { id: 'current', value: { branchId, head } }; }
/** A3 is seq 3 with a gap at seq 2; A4 later overwrites the same stable key. */
function history(journal: Journal, result = response()): Change[] {
  journal.append([{ id: 'session', value: { kind: 'workflow' } }, { id: 'input:A', value: { requestId: 'A' } },
    node('A1', null, 1, 1), branch('A', 'A1', 'A1', 1), current('A', 'A1')]);
  journal.append([{ id: 'gap', value: { notOnPath: true } }]);
  const source = fixture(result).filter(change => !['session', 'input:A'].includes(change.id));
  journal.append([...source, node('A3', 'A1', 3, 2), branch('A', 'A3', 'A1', 1), current('A', 'A3')]);
  const later = fixture(result, 'workflow', 'A', 'later').filter(change => !['session', 'input:A'].includes(change.id));
  journal.append([...later, node('A4', 'A3', 4, 3), branch('A', 'A4', 'A1', 1), current('A', 'A4')]);
  return source;
}
function continuation(checkpoint: unknown, inputRef = 'B', source = 'A', head = 'A3', seq = 5, depth = 3): Change[] {
  return [{ id: `input:${inputRef}`, value: { requestId: inputRef, branchId: inputRef, continuation: { requestId: source, head } } },
    node(`${inputRef}${seq}`, head, seq, depth), branch(inputRef, `${inputRef}${seq}`, head, seq), current(inputRef, `${inputRef}${seq}`),
    { id: 'workflow', value: { ...structuredClone(object(checkpoint)), inputRef } }];
}

test('same-batch own workflow and loop caches encode in either order without snapshot calls or input mutation', async t => {
  for (const kind of ['workflow', 'loop']) for (const reverse of [false, true]) await t.test(`${kind}, reverse=${reverse}`, child => {
    const { path, journal } = space(child); const changes = fixture(response(), kind);
    entries(value(changes, 'workflow')).second = { ...structuredClone(entry(changes)), marker: 'second' };
    if (reverse) changes.reverse();
    const before = structuredClone(changes); const expected = values(changes);
    const mock = child.mock.method(Journal.prototype, 'snapshot', () => { throw new Error('own input must not read history'); });
    journal.append(changes);
    const cold = new Journal(path); cold.close(); mock.mock.restore();
    assert.deepEqual(changes, before);
    for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
    assert.deepEqual([...journal.records.keys()], changes.map(change => change.id));
    const physical = value(rows(path)[0].changes, 'workflow');
    for (const [key, item] of Object.entries(entries(physical))) {
      const { text: _text, ...metadata } = object(entries(value(changes, 'workflow'))[key]);
      assert.deepEqual(item, metadata);
    }
    assert.deepEqual(journal.snapshot(), expected); journal.close(); coldEquals(path, expected);
  });
});

test('cross-batch caches and same-batch canonical revisions use the complete candidate and preserve independent versions', t => {
  const { path, journal } = space(t); const changes = fixture();
  journal.append(changes.slice(0, -1)); journal.append(changes.slice(-1));
  const first = structuredClone(value(changes, 'workflow'));
  const revised = fixture({ text: 'later', blocks: [{ type: 'reasoning', text: '' }, { type: 'text', text: 'later' }], stop: 'stop' });
  journal.append([revised[4], revised[3], revised[2]]);
  const versions = [{ commitSeq: 2, value: first }, { commitSeq: 3, value: revised[4].value }];
  noIo(t, () => { assert.deepEqual(journal.versions('workflow'), versions); assert.deepEqual(journal.snapshot({ untilSeq: 2 }).get('workflow'), first); });
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

const invalid: Damage[] = [
  ['missing request', changes => { entry(changes).responseRef = 'missing'; }],
  ...['', null, 1, false, {}].map(ref => [`invalid ref ${JSON.stringify(ref)}`, (changes: Change[]) => { entry(changes).responseRef = ref; }] as Damage),
  ['request key/ref mismatch', changes => { value(changes, 'request:r').requestRef = 'wrong'; }],
  ['missing result', changes => { delete value(changes, 'request:r').result; }],
  ['noncanonical result', changes => { object(value(changes, 'request:r').result).extra = true; }],
  ['cache not completed', changes => { entry(changes).status = 'pending'; }],
  ['cache wrong text', changes => { entry(changes).text = 'wrong'; }],
  ['cache nonstring text', changes => { entry(changes).text = null; }],
  ['cache missing text', changes => { delete entry(changes).text; }],
  ...['inputRef', 'round'].map(key => [`missing checkpoint ${key}`, (changes: Change[]) => { delete value(changes, 'workflow')[key]; }] as Damage),
  ['missing input', changes => { changes.splice(changes.findIndex(change => change.id === 'input:A'), 1); }],
  ['input key mismatch', changes => { value(changes, 'input:A').requestId = 'wrong'; }],
  ['input not object', changes => { changes.find(change => change.id === 'input:A')!.value = []; }],
  ['wrong owner', changes => { object(value(changes, 'request:r').owner).submissionId = 'other'; }],
  ['empty owner', changes => { object(value(changes, 'request:r').owner).submissionId = ''; }],
  ...['turnId', 'conversationKey'].flatMap(key => [null, 'owned'].map(field => [`owner ${key}=${field}`, (changes: Change[]) => {
    object(value(changes, 'request:r').owner)[key] = field;
  }] as Damage)),
  ['wrong purpose', changes => { value(changes, 'request:r').purpose = 'summary'; }],
  ['wrong origin', changes => { value(changes, 'request:r').origin = 'investigation'; }],
  ['wrong session kind', changes => { value(changes, 'session').kind = 'interactive'; }],
  ['nonstop result', changes => {
    object(value(changes, 'request:r').result).stop = 'length'; value(changes, 'attempt:r:1').stop = 'length';
  }],
  ...[0, -1, null, '2', true, Number.MAX_SAFE_INTEGER + 1, 3].map(round => [`loop round ${JSON.stringify(round)}`, (changes: Change[]) => {
    value(changes, 'input:A').round = round;
  }] as Damage),
];

test('invalid explicit cache batches reject before large body I/O with no seq, records, order, versions or byte changes', async t => {
  for (const [name, damage] of invalid) await t.test(name, child => {
    const { path, journal, bodies } = space(child); journal.append([{ id: 'existing', value: { kept: true } }]);
    const bytes = readFileSync(path); const snapshot = journal.snapshot(); const mirror = journal.records.get('existing');
    const changes = fixture(response(true), 'loop'); damage(changes);
    // The latest loop mirror cannot repair the canonical input's round.
    changes.push({ id: 'loop', value: { round: 2 } });
    noIo(child, () => assert.throws(() => journal.append(changes), corrupt));
    assert.deepEqual(readFileSync(path), bytes); assert.equal(journal.seq, 1);
    assert.equal(journal.records.get('existing'), mirror); assert.deepEqual(journal.records, snapshot);
    assert.deepEqual([...journal.records.keys()], [...snapshot.keys()]); assert.deepEqual(journal.snapshot(), snapshot);
    assert.deepEqual(journal.versions('workflow'), []); assert.equal(fs.existsSync(bodies), false);
    journal.append([{ id: 'failure', value: true }]); assert.equal(journal.seq, 2);
  });
});

test('exact A3 continuation inherits the same key despite A4 overwrite and receives only committed noncontinuous seqs', t => {
  const { path, journal } = space(t); const source = history(journal);
  const pending = continuation(value(source, 'workflow'));
  const original = journal.snapshot.bind(journal); let calls = 0;
  const mock = t.mock.method(journal, 'snapshot', (options: Parameters<Journal['snapshot']>[0]) => {
    calls++; assert.deepEqual(options?.seqs, new Set([1, 3])); assert.equal(options?.untilSeq, 3); assert.equal(journal.seq, 4);
    const snapshot = original(options); assert.equal(snapshot.has('input:B'), false); assert.equal(snapshot.has('gap'), false); return snapshot;
  });
  journal.append(pending); mock.mock.restore(); assert.equal(calls, 1);
  assert.equal(entry(pending).responseRef, 'r'); assert.deepEqual(object(journal.records.get('workflow')), value(pending, 'workflow'));
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

test('nested C continuation inherits B head containing original A reference without recursive source authentication', t => {
  const { path, journal } = space(t); const source = history(journal);
  const b = continuation(value(source, 'workflow')); journal.append(b);
  // B's later cache and sibling history must not enter C's B5 source.
  const later = fixture(response(), 'workflow', 'B', 'b-later').filter(change => !['session', 'input:B'].includes(change.id));
  journal.append([...later, node('B6', 'B5', 6, 4), branch('B', 'B6', 'A3', 5), current('B', 'B6')]);
  const c = continuation(value(b, 'workflow'), 'C', 'B', 'B5', 7, 4);
  const original = journal.snapshot.bind(journal); const seen: number[][] = [];
  const mock = t.mock.method(journal, 'snapshot', (options: Parameters<Journal['snapshot']>[0]) => { seen.push([...options!.seqs!]); return original(options); });
  journal.append(c); mock.mock.restore(); assert.deepEqual(seen, [[1, 3, 5]]);
  assert.equal(entry(c).responseRef, 'r'); const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

const inheritanceDamage: Damage[] = [
  ['same text from A4 after head', changes => { entry(changes).responseRef = 'later'; }],
  ['same entry under another key', changes => { const requests = entries(value(changes, 'workflow')); requests.other = requests.q; delete requests.q; }],
  ['missing continuation', changes => { delete value(changes, 'input:B').continuation; }],
  ['null continuation', changes => { value(changes, 'input:B').continuation = null; }],
  ['continuation source input', changes => { object(value(changes, 'input:B').continuation).requestId = 'other'; }],
  ['continuation head differs from base', changes => { object(value(changes, 'input:B').continuation).head = 'A4'; }],
  ['empty continuation head', changes => { object(value(changes, 'input:B').continuation).head = ''; }],
  ['empty continuation source', changes => { object(value(changes, 'input:B').continuation).requestId = ''; }],
  ['missing branch', changes => { delete value(changes, 'input:B').branchId; }],
  ['missing branch record', changes => { value(changes, 'input:B').branchId = 'missing'; }],
  ['metadata missing vs null', changes => { delete entry(changes).optional; }],
  ['metadata added', changes => { entry(changes).extra = null; }],
  ['metadata boolean vs number', changes => { object(entry(changes).metadata).nested = [null, 1, 1]; }],
  ['metadata number vs boolean', changes => { object(entry(changes).metadata).nested = [null, true, true]; }],
  ['metadata array order', changes => { object(entry(changes).metadata).nested = [1, true, null]; }],
];

test('cross-input cannot claim another key, A4, invalid continuation or changed complete JSON metadata', async t => {
  for (const [name, damage] of inheritanceDamage) await t.test(name, child => {
    const { path, journal } = space(child); const source = history(journal); const pending = continuation(value(source, 'workflow')); damage(pending);
    const bytes = readFileSync(path); const snapshot = journal.snapshot(); const versions = journal.versions('workflow');
    noIo(child, () => assert.throws(() => journal.append(pending), corrupt));
    assert.equal(journal.seq, 4); assert.deepEqual(readFileSync(path), bytes); assert.deepEqual(journal.snapshot(), snapshot);
    assert.deepEqual(journal.versions('workflow'), versions);
  });
});

test('sibling cache and source checkpoints lacking the exact input or same key are rejected', async t => {
  for (const variant of ['sibling', 'source-input-missing', 'source-input-wrong', 'source-checkpoint-wrong', 'source-key-missing']) await t.test(variant, child => {
    const { journal } = space(child);
    if (variant === 'sibling') {
      const source = history(journal);
      const sibling = continuation(value(source, 'workflow'), 'S');
      const own = fixture(response(), 'workflow', 'S', 'sibling').filter(change => ['request:sibling', 'attempt:sibling:1'].includes(change.id));
      entry(sibling).responseRef = 'sibling'; journal.append([...sibling, ...own]);
      const pending = continuation(value(source, 'workflow'), 'B', 'A', 'A3', 6); entry(pending).responseRef = 'sibling';
      noIo(child, () => assert.throws(() => journal.append(pending), corrupt));
    } else {
      // A source with only legacy data is valid on its own but cannot prove this explicit membership.
      const changes = fixture(); const logical = structuredClone(value(changes, 'workflow'));
      if (variant === 'source-input-missing') changes.splice(1, 1);
      if (variant === 'source-input-wrong') value(changes, 'input:A').requestId = 'wrong';
      delete entry(changes).responseRef;
      if (variant === 'source-checkpoint-wrong') value(changes, 'workflow').inputRef = 'wrong';
      if (variant === 'source-key-missing') delete entries(value(changes, 'workflow')).q;
      journal.append([...changes, node('A3', null, 1, 1), branch('A', 'A3', 'A3', 1), current('A', 'A3')]);
      const pending = continuation(logical, 'B', 'A', 'A3', 2, 2);
      noIo(child, () => assert.throws(() => journal.append(pending), corrupt));
    }
  });
});

test('source membership uses immutable logical batches despite mutable mirrors and detached snapshot damage', t => {
  const { path, journal } = space(t); const source = history(journal); const pending = continuation(value(source, 'workflow'));
  entries(journal.records.get('workflow')).q = null; object(journal.records.get('input:A')).requestId = 'mirror damage';
  const detached = journal.snapshot({ seqs: new Set([1, 3]), untilSeq: 3 }); entries(detached.get('workflow')).q = null;
  object(journal.versions('workflow')[0].value).requests = {};
  journal.append(pending); const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

test('300KB Unicode caches, later checkpoints and continuation store one canonical artifact with isolated cold versions', t => {
  const { path, journal, bodies } = space(t); const result = response(true); assert.ok(Buffer.byteLength(result.text) >= 300_000);
  const source = history(journal, result); const b = continuation(value(source, 'workflow')); journal.append(b);
  const own = fixture(result, 'workflow', 'B', 'own').filter(change => !['session', 'input:B'].includes(change.id));
  entries(value(own, 'workflow')).second = structuredClone(entry(own));
  assert.ok(Buffer.byteLength(JSON.stringify({ version: 1, seq: 6, changes: own })) > MAX_RECORD_BYTES);
  journal.append(own);
  journal.append([{ id: 'workflow', value: { ...structuredClone(value(own, 'workflow')), revision: 2 } }]);
  const body = Buffer.from(JSON.stringify({ blocks: result.blocks })); const digest = createHash('sha256').update(body).digest('hex');
  assert.deepEqual(readdirSync(bodies), [`${digest}.json`]); assert.deepEqual(readFileSync(join(bodies, `${digest}.json`)), body);
  for (const row of rows(path)) {
    assert.ok(Buffer.byteLength(JSON.stringify(row) + '\n') < MAX_RECORD_BYTES);
    const checkpoint = row.changes.find(change => change.id === 'workflow');
    if (checkpoint) for (const item of Object.values(entries(checkpoint.value))) assert.equal('text' in object(item), false);
  }
  const expected = journal.snapshot(); const versions = journal.versions('workflow'); const before = structuredClone(versions);
  object(versions[0].value).requests = {}; object(expected.get('workflow')).state = null;
  noIo(t, () => assert.deepEqual(journal.versions('workflow'), before));
  const stable = journal.snapshot(); journal.close(); const cold = new Journal(path);
  try { noIo(t, () => { assert.deepEqual(cold.snapshot(), stable); assert.deepEqual(cold.versions('workflow'), before); }); }
  finally { cold.close(); }
});

test('cache-only append and queries need zero artifact I/O while mandatory missing canonical bodies reject cold open', t => {
  const { path, journal, bodies } = space(t); const changes = fixture(response(true)); journal.append(changes);
  const body = join(bodies, readdirSync(bodies)[0]); const hidden = `${body}.hidden`; fs.renameSync(body, hidden);
  const originalRead = fs.readFileSync; const originalOpen = fs.openSync; let artifactIo = 0;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => {
    if (String(args[0]).includes('.artifacts')) { artifactIo++; throw new Error('unexpected body read'); }
    return Reflect.apply(originalRead, fs, args);
  });
  t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
    if (String(args[0]).includes('.artifacts')) { artifactIo++; throw new Error('unexpected body open'); }
    return Reflect.apply(originalOpen, fs, args);
  });
  syncBuiltinESMExports();
  try {
    journal.append([{ id: 'workflow', value: { ...structuredClone(value(changes, 'workflow')), revision: 2 } }]);
    assert.equal(artifactIo, 0);
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
  noIo(t, () => { journal.snapshot(); journal.versions('workflow'); });
  journal.close(); const bytes = readFileSync(path); assert.throws(() => new Journal(path), corrupt); assert.deepEqual(readFileSync(path), bytes);
  fs.renameSync(hidden, body); coldEquals(path, journal.snapshot());
});

test('known physical cache damage rejects complete LF and no-LF batches without modifying bytes', async t => {
  const damages: Damage[] = [
    ['residual text', changes => { entry(changes).text = response().text; }],
    ['residual null text', changes => { entry(changes).text = null; }],
    ['missing ref target', changes => { entry(changes).responseRef = 'missing'; }],
    ['bad inputRef', changes => { value(changes, 'workflow').inputRef = null; }],
    ['bad owner turn', changes => { object(value(changes, 'request:r').owner).turnId = null; }],
    ['bad loop round', changes => { value(changes, 'workflow').round = 3; }],
  ];
  for (const tail of [false, true]) for (const [name, damage] of damages) await t.test(`${name}, no-LF=${tail}`, child => {
    const { path, journal } = space(child); journal.append(fixture(response(), 'loop')); journal.close();
    const row = rows(path)[0]; damage(row.changes); const bytes = Buffer.from(JSON.stringify(row) + (tail ? '' : '\n'));
    writeFileSync(path, bytes); assert.throws(() => new Journal(path), corrupt); assert.deepEqual(readFileSync(path), bytes);
  });
  for (const tail of [false, true]) await t.test(`inherited metadata, no-LF=${tail}`, child => {
    const { path, journal } = space(child); const source = history(journal); journal.append(continuation(value(source, 'workflow'))); journal.close();
    const data = rows(path); entry(data.at(-1)!.changes).optional = false;
    const bytes = Buffer.from(data.map(row => JSON.stringify(row)).join('\n') + (tail ? '' : '\n'));
    writeFileSync(path, bytes); assert.throws(() => new Journal(path), corrupt); assert.deepEqual(readFileSync(path), bytes);
  });
});

test('complete cache tail hydrates before repair, torn outer tail repairs, physical cap and body failure preserve the original journal rules', t => {
  const { path, journal, bodies } = space(t); const changes = fixture(); journal.append(changes);
  const expected = journal.snapshot(); const bytes = readFileSync(path); journal.close(); writeFileSync(path, bytes.subarray(0, -1));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), bytes);
  writeFileSync(path, Buffer.concat([bytes, Buffer.from('{"version":1,"seq":2,"changes":[')])); coldEquals(path, expected);
  assert.deepEqual(readFileSync(path), bytes);
  const live = new Journal(path);
  try {
    assert.throws(() => live.append([{ id: 'workflow', value: value(changes, 'workflow') }, { id: 'large', value: 'x'.repeat(MAX_RECORD_BYTES) }]),
      (error: unknown) => error instanceof ServiceError && error.code === 'record-too-large' && error.status === 413);
    assert.equal(live.seq, 1); assert.deepEqual(live.snapshot(), expected); assert.deepEqual(readFileSync(path), bytes);
    writeFileSync(bodies, 'blocked directory');
    assert.throws(() => live.append(fixture(response(true), 'workflow', 'A', 'large')),
      (error: unknown) => error instanceof ServiceError && error.code === 'storage-failed' && error.status === 503);
    assert.equal(live.seq, 1); assert.deepEqual(live.snapshot(), expected); assert.deepEqual(readFileSync(path), bytes);
    live.append([{ id: 'failure', value: { status: 'failed', error: 'storage-failed' } }]); assert.equal(live.seq, 2);
  } finally { live.close(); }
});

test('legacy entries and deeper state, saved, candidate and other business responseRef JSON remain opaque', t => {
  const { path, journal } = space(t); const opaque = { responseRef: 'missing', text: 'business' };
  const changes: Change[] = [{ id: 'workflow', value: { state: opaque, saved: { 1: opaque }, candidate: opaque,
    requests: { legacy: { status: 'completed', text: 'legacy' }, nested: { custom: opaque }, primitive: null, array: [opaque] },
    investigations: { q: { candidate: opaque } }, custom: { requests: { q: opaque } } } },
  { id: 'business', value: { requests: { q: opaque }, responseRef: 'missing' } },
  { id: 'workflow:other', value: { requests: { q: opaque } } }];
  journal.append(changes); assert.deepEqual(rows(path)[0].changes, changes);
  const expected = values(changes); journal.close(); coldEquals(path, expected);
});
