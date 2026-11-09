/** Explicit main completed turns through the real Journal encoding boundary. */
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

function value(changes: Change[], id: string): Record<string, unknown> {
  return object(changes.find(change => change.id === id)?.value);
}

function code(expected = 'corrupt-session', status = 503): (error: unknown) => boolean {
  return error => {
    assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); assert.equal(error.status, status); return true;
  };
}

function space(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-terminal-codec-'));
  const path = join(directory, 'session.jsonl'); const journal = new Journal(path);
  t.after(() => { journal.close(); rmSync(directory, { recursive: true, force: true }); });
  return { path, journal, bodies: join(directory, 'session.artifacts') };
}

function response(large = false): Result {
  const blocks: Block[] = [
    { type: 'reasoning', text: 'why🙂\n"' }, { type: 'reasoning', text: '' },
    { type: 'text', text: '' }, { type: 'text', text: large ? '雪🙂"\\\n'.repeat(32_000) : '雪"\\\n' },
    { type: 'text', text: 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}

function fixture(result = response()): Change[] {
  return [
    { id: 'request:r', value: { requestRef: 'r', purpose: 'answer', origin: 'interactive', model: 'provider/model',
      owner: { submissionId: 'input', turnId: 'turn', conversationKey: 'conversation' },
      historySource: { branchId: null, head: null, untilCommit: 0, conversationKey: 'conversation', conversationId: 'main' },
      result, custom: { responseRef: 'business' } } },
    { id: 'attempt:r:1', value: { requestRef: 'r', number: 1, status: 'succeeded', responseRef: 'r', ...result,
      usage: { inputTokens: 2 }, finalFields: ['inputTokens'], finishedAt: 'attempt-time' } },
    { id: 'message:1', value: { index: 1, role: 'assistant', turnId: 'turn', requestId: 'input', responseRef: 'r',
      content: result.text, blocks: result.blocks, createdAt: 'message-time', custom: { nested: [true, null] } } },
    { id: 'turn:turn', value: { turnId: 'turn', requestId: 'input', status: 'completed', responseRef: 'r', output: result.text,
      acceptedAt: 'accepted-time', startedAt: 'start-time', finishedAt: 'turn-time', inputIds: ['input', 'steer'],
      custom: { responseRef: 'opaque', output: ['business'] }, optional: null } },
  ];
}

function rows(path: string): Row[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

function values(changes: Change[]): Map<string, unknown> {
  return new Map(changes.map(change => [change.id, structuredClone(change.value)]));
}

function noIo<T>(t: TestContext, operation: () => T): T {
  for (const method of ['readFileSync', 'openSync', 'writeSync', 'fsyncSync', 'mkdirSync', 'renameSync', 'unlinkSync'] as const) {
    t.mock.method(fs, method, () => { throw new Error(`unexpected I/O: ${method}`); });
  }
  syncBuiltinESMExports();
  try { return operation(); } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
}

function coldEquals(path: string, expected: Map<string, unknown>): void {
  const cold = new Journal(path);
  try { assert.deepEqual(cold.records, expected); assert.deepEqual(cold.snapshot(), expected); }
  finally { cold.close(); }
}

test('inline main terminal references preserve independent metadata and change order in either batch order', async t => {
  for (const reverse of [false, true]) await t.test(`reverse=${reverse}`, child => {
    const { path, journal } = space(child); const changes = fixture(); if (reverse) changes.reverse();
    const before = structuredClone(changes); assert.equal(journal.append(changes), 1);
    assert.deepEqual(changes, before); assert.deepEqual([...journal.records.keys()], changes.map(change => change.id));
    for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
    const physical = rows(path)[0]; assert.deepEqual(physical.changes.map(change => change.id), changes.map(change => change.id));
    const { output: _output, ...metadata } = value(changes, 'turn:turn');
    assert.deepEqual(value(physical.changes, 'turn:turn'), metadata);
    assert.deepEqual(value(physical.changes, 'request:r').result, { blocks: response().blocks, stop: 'stop' });
    assert.deepEqual(journal.snapshot(), values(before)); journal.close(); coldEquals(path, values(before));
  });
  await t.test('no paired message/attempt required, optional requestRef absent, empty string canonical', child => {
    const { path, journal } = space(child); const changes = fixture({ text: '', blocks: [], stop: 'stop' });
    delete value(changes, 'request:r').requestRef;
    journal.append([changes[3], changes[0]]); const expected = values([changes[3], changes[0]]);
    journal.close(); coldEquals(path, expected);
  });
});

test('300KB Unicode ordered response has one artifact, output-only physical omission, and isolated zero-I/O snapshots/versions', t => {
  const { path, journal, bodies } = space(t); const result = response(true); const changes = fixture(result);
  assert.ok(Buffer.byteLength(result.text) >= 300_000);
  assert.ok(Buffer.byteLength(JSON.stringify({ version: 1, seq: 1, changes })) > MAX_RECORD_BYTES);
  const before = structuredClone(changes); journal.append(changes);
  const body = Buffer.from(JSON.stringify({ blocks: result.blocks })); const digest = createHash('sha256').update(body).digest('hex');
  assert.deepEqual(readdirSync(bodies), [`${digest}.json`]); assert.deepEqual(readFileSync(join(bodies, `${digest}.json`)), body);
  const physical = rows(path)[0]; const { output: _output, ...metadata } = value(changes, 'turn:turn');
  assert.deepEqual(value(physical.changes, 'turn:turn'), metadata);
  assert.deepEqual(value(physical.changes, 'request:r').resultBody, { artifactRef: digest, bytes: body.length });
  assert.ok(readFileSync(path).length < MAX_RECORD_BYTES); assert.deepEqual(changes, before);
  const snapshot = journal.snapshot(); const versions = journal.versions('turn:turn');
  result.blocks[0].text = 'caller mutation'; value(changes, 'turn:turn').output = 'mirror mutation';
  object(snapshot.get('turn:turn')).custom = null; object(versions[0].value).inputIds = [];
  const expected = values(before);
  noIo(t, () => {
    assert.deepEqual(journal.snapshot(), expected);
    assert.deepEqual(journal.versions('turn:turn'), [{ commitSeq: 1, value: before[3].value }]);
  });
  journal.close(); const cold = new Journal(path);
  try {
    assert.deepEqual(cold.records, expected);
    assert.notEqual(object(cold.records.get('message:1')).blocks, object(object(cold.records.get('request:r')).result).blocks);
    noIo(t, () => {
      assert.deepEqual(cold.snapshot(), expected);
      assert.deepEqual(cold.versions('turn:turn'), [{ commitSeq: 1, value: before[3].value }]);
    });
  } finally { cold.close(); }
});

test('cross-batch and revised same-batch canonicals hydrate independently of order while old turn versions retain original text', async t => {
  for (const reverse of [false, true]) await t.test(`revision reverse=${reverse}`, child => {
    const { path, journal } = space(child); const first = fixture();
    journal.append(first.slice(0, 3)); journal.append([first[3]]);
    const original = structuredClone(first[3].value); const next = fixture({ text: 'later', blocks: [{ type: 'text', text: 'later' }], stop: 'stop' });
    if (reverse) next.reverse(); journal.append(next);
    const expected = journal.snapshot(); const versions = [{ commitSeq: 2, value: original }, { commitSeq: 3, value: value(next, 'turn:turn') }];
    const check = (source: Journal) => noIo(child, () => {
      assert.deepEqual(source.versions('turn:turn'), versions);
      assert.deepEqual(source.versions('turn:turn', { untilSeq: 2 }), versions.slice(0, 1));
      assert.deepEqual(source.snapshot({ seqs: new Set([2]) }), new Map([['turn:turn', original]]));
      assert.deepEqual(source.snapshot({ untilSeq: 2 }).get('turn:turn'), original);
    });
    check(journal); journal.close(); const cold = new Journal(path);
    try { assert.deepEqual(cold.records, expected); check(cold); } finally { cold.close(); }
  });
});

const badIdentity: Damage[] = [
  ['turn key mismatch', changes => { changes[3].id = 'turn:other'; }],
  ...['turnId', 'requestId', 'responseRef'].flatMap(field => [
    [`${field} missing`, (changes: Change[]) => { delete value(changes, 'turn:turn')[field]; }] as Damage,
    ...['', null, 1, {}, 'other'].map(item => [`${field}=${JSON.stringify(item)}`, (changes: Change[]) => { value(changes, 'turn:turn')[field] = item; }] as Damage),
  ]).filter(([name]) => name !== 'responseRef missing'),
  ...[undefined, null, 'running', 'cancelled', 'failed', 'blocked'].map(status => [`status ${String(status)}`, (changes: Change[]) => {
    if (status === undefined) delete value(changes, 'turn:turn').status; else value(changes, 'turn:turn').status = status;
  }] as Damage),
  ['request key mismatch', changes => { changes[0].id = 'request:other'; }],
  ['requestRef mismatch', changes => { value(changes, 'request:r').requestRef = 'other'; }],
  ...['generation', 'direct', 'ask', 'summary', null, ''].map(purpose => [`purpose ${String(purpose)}`, (changes: Change[]) => { value(changes, 'request:r').purpose = purpose; }] as Damage),
  ['owner missing', changes => { delete value(changes, 'request:r').owner; }],
  ['owner shape', changes => { value(changes, 'request:r').owner = []; }],
  ...['submissionId', 'turnId', 'conversationKey'].flatMap(field => [undefined, null, '', 1, 'other'].map(item =>
    [`owner ${field}=${String(item)}`, (changes: Change[]) => {
      const owner = object(value(changes, 'request:r').owner); if (item === undefined) delete owner[field]; else owner[field] = item;
    }] as Damage)),
  ['source missing', changes => { delete value(changes, 'request:r').historySource; }],
  ['source shape', changes => { value(changes, 'request:r').historySource = []; }],
  ...['conversationKey', 'conversationId'].flatMap(field => [undefined, null, '', 1, 'other'].map(item =>
    [`source ${field}=${String(item)}`, (changes: Change[]) => {
      const source = object(value(changes, 'request:r').historySource); if (item === undefined) delete source[field]; else source[field] = item;
    }] as Damage)),
  ...['conversation:child', 'conversation:investigation'].map(key => [`foreign ${key} with equal text`, (changes: Change[]) => {
    object(value(changes, 'request:r').owner).conversationKey = key;
    Object.assign(object(value(changes, 'request:r').historySource), { conversationKey: key, conversationId: 'child' });
  }] as Damage),
];
const badBody: Damage[] = [
  ['output missing', changes => { delete value(changes, 'turn:turn').output; }],
  ...[null, false, 1, {}, 'other'].map(output => [`output ${JSON.stringify(output)}`, (changes: Change[]) => { value(changes, 'turn:turn').output = output; }] as Damage),
  ['result absent', changes => { delete value(changes, 'request:r').result; }],
  ['result null', changes => { value(changes, 'request:r').result = null; }],
  ['result extra', changes => { object(value(changes, 'request:r').result).extra = true; }],
  ['result text mismatch', changes => { object(value(changes, 'request:r').result).text = 'other'; }],
  ['result blocks null', changes => { object(value(changes, 'request:r').result).blocks = null; }],
  ['result block extra', changes => { object((object(value(changes, 'request:r').result).blocks as unknown[])[0]).extra = true; }],
  ...['tools', 'length', 'other', null].map(stop => [`result stop ${String(stop)}`, (changes: Change[]) => { object(value(changes, 'request:r').result).stop = stop; }] as Damage),
];

test('bad terminal identity, source, purpose and logical body reject pre-I/O without bytes, seq, order, versions or snapshot adoption', async t => {
  const related: Damage[] = [
    ['attempt mismatch', changes => { value(changes, 'attempt:r:1').text = 'other'; }],
    ['message mismatch', changes => { value(changes, 'message:1').content = 'other'; }],
    ['nested payload mismatch', changes => { value(changes, 'request:r').messages = [{ responseRef: 'missing' }]; }],
    ['cache mismatch', changes => { changes.push({ id: 'workflow', value: { requests: { q: { responseRef: 'missing' } } } }); }],
  ];
  for (const [name, damage] of [...badIdentity, ...badBody, ...related]) await t.test(name, child => {
    const { path, journal, bodies } = space(child); journal.append([{ id: 'existing', value: { keep: true } }]);
    const before = readFileSync(path); const snapshot = journal.snapshot(); const mirror = journal.records.get('existing');
    const changes = fixture(response(true)); damage(changes);
    // Isolate terminal validation from otherwise independent message/attempt rules.
    if (!related.some(([relatedName]) => relatedName === name)) changes.splice(1, 2);
    noIo(child, () => assert.throws(() => journal.append(changes), code()));
    assert.deepEqual(readFileSync(path), before); assert.equal(journal.seq, 1); assert.equal(journal.records.get('existing'), mirror);
    assert.deepEqual(journal.records, snapshot); assert.deepEqual([...journal.records.keys()], [...snapshot.keys()]);
    assert.deepEqual(journal.snapshot(), snapshot); assert.deepEqual(journal.versions('turn:turn'), []); assert.equal(fs.existsSync(bodies), false);
    journal.append([{ id: 'failure', value: true }]); assert.equal(journal.seq, 2);
  });
});

test('known physical terminal damage rejects complete LF and no-LF rows without tail truncation', async t => {
  const damages: Damage[] = [...badIdentity,
    ['residual output', changes => { value(changes, 'turn:turn').output = response().text; }],
    ['residual null output', changes => { value(changes, 'turn:turn').output = null; }],
    ['physical result nonstop', changes => { object(value(changes, 'request:r').result).stop = 'tools'; }],
    ['physical result extra', changes => { object(value(changes, 'request:r').result).text = response().text; }],
  ];
  for (const noLf of [false, true]) for (const [name, damage] of damages) await t.test(`${name}, no-LF=${noLf}`, child => {
    const { path, journal } = space(child); journal.append(fixture()); journal.close();
    const row = rows(path)[0]; damage(row.changes); const bytes = Buffer.from(JSON.stringify(row) + (noLf ? '' : '\n'));
    writeFileSync(path, bytes); assert.throws(() => new Journal(path), code()); assert.deepEqual(readFileSync(path), bytes);
  });
});

test('mandatory terminal artifact failures reject cold replay and preserve both complete tail forms', async t => {
  for (const noLf of [false, true]) for (const damage of ['missing', 'digest', 'length']) await t.test(`${damage}, no-LF=${noLf}`, child => {
    const { path, journal, bodies } = space(child); journal.append(fixture(response(true))); journal.close();
    const row = rows(path)[0]; const body = join(bodies, readdirSync(bodies)[0]);
    if (damage === 'missing') fs.renameSync(body, `${body}.hidden`);
    else if (damage === 'digest') { const bytes = readFileSync(body); bytes[0] ^= 1; writeFileSync(body, bytes); }
    else object(value(row.changes, 'request:r').resultBody).bytes = 1;
    const bytes = Buffer.from(JSON.stringify(row) + (noLf ? '' : '\n')); writeFileSync(path, bytes);
    assert.throws(() => new Journal(path), code()); assert.deepEqual(readFileSync(path), bytes);
  });
});

test('complete large terminal tails hydrate before newline repair and torn outer tails still truncate', t => {
  const { path, journal } = space(t); const changes = fixture(response(true)).reverse(); journal.append(changes);
  const expected = journal.snapshot(); journal.close(); const bytes = readFileSync(path);
  writeFileSync(path, bytes.subarray(0, -1)); coldEquals(path, expected); assert.deepEqual(readFileSync(path), bytes);
  writeFileSync(path, Buffer.concat([bytes, Buffer.from('{"version":1,"seq":2,"changes":[')]));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), bytes);
});

test('legacy terminal output, generation, host finish and deeper business refs remain opaque without inferred references', t => {
  const { path, journal } = space(t); const opaque = { responseRef: 'missing', output: 'business' }; const result = response();
  const canonical = fixture(result); journal.append(canonical.slice(0, 2));
  const changes: Change[] = [
    { id: 'turn:legacy', value: { turnId: 'legacy', status: 'completed', output: result.text } },
    { id: 'turn:end', value: { turnId: 'end', status: 'completed', output: opaque, metadata: opaque } },
    { id: 'turn:finish', value: { status: 'completed', output: result.text, metadata: opaque } },
    { id: 'input:generation', value: { status: 'completed', output: opaque, responseRef: 'missing' } },
    { id: 'generation', value: { responseRef: 'missing', output: result.text } },
    { id: 'business', value: { responseRef: 'missing', candidate: opaque, output: opaque } },
  ];
  journal.append(changes); assert.deepEqual(rows(path)[1].changes, changes);
  assert.equal('responseRef' in object(journal.records.get('turn:legacy')), false);
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

test('body fsync failure allows a small failed batch and unrelated nonbody data retains the original physical row cap', t => {
  const { path, journal } = space(t); journal.append([{ id: 'existing', value: true }]);
  const bytes = readFileSync(path); const snapshot = journal.snapshot(); const originalOpen = fs.openSync; const originalSync = fs.fsyncSync;
  const bodies = new Set<number>();
  t.mock.method(fs, 'openSync', (...args: Parameters<typeof fs.openSync>) => {
    const fd = originalOpen(...args); if (String(args[0]).includes('.response-')) bodies.add(fd); return fd;
  });
  t.mock.method(fs, 'fsyncSync', (fd: number) => { if (bodies.has(fd)) throw new Error('body fsync failed'); return originalSync(fd); });
  syncBuiltinESMExports();
  try { assert.throws(() => journal.append(fixture(response(true))), code('storage-failed')); }
  finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
  assert.equal(journal.seq, 1); assert.deepEqual(readFileSync(path), bytes); assert.deepEqual(journal.records, snapshot);
  assert.deepEqual(journal.snapshot(), snapshot); assert.deepEqual(journal.versions('turn:turn'), []);
  journal.append([{ id: 'turn:turn', value: { status: 'failed', error: { code: 'storage-failed' } } }]); assert.equal(journal.seq, 2);
  const beforeCap = readFileSync(path); const beforeCapSnapshot = journal.snapshot();
  assert.throws(() => journal.append([...fixture(), { id: 'business', value: 'x'.repeat(MAX_RECORD_BYTES) }]), code('record-too-large', 413));
  assert.equal(journal.seq, 2); assert.deepEqual(readFileSync(path), beforeCap); assert.deepEqual(journal.snapshot(), beforeCapSnapshot);
  journal.append([{ id: 'after-cap', value: true }]); assert.equal(journal.seq, 3);
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});
