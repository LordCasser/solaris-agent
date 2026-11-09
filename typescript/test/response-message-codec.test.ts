/** Explicit original assistant responses through the real Journal boundary. */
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

function object(value: unknown): Record<string, unknown> {
  assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

function space(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-message-codec-'));
  const path = join(directory, 'session.jsonl');
  const journal = new Journal(path);
  t.after(() => { journal.close(); rmSync(directory, { recursive: true, force: true }); });
  return { path, journal, bodies: join(directory, 'session.artifacts') };
}

function result(large = false): Result {
  const blocks: Block[] = [
    { type: 'reasoning', text: 'why🙂\n"' }, { type: 'reasoning', text: '' },
    { type: 'text', text: '' }, { type: 'text', text: large ? '雪🙂"\\\n'.repeat(32_000) : '雪"\\\n' },
    { type: 'text', text: 'e\u0301終' }, { type: 'reasoning', text: 'after' },
  ];
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'tools' };
}

function batch(response = result(), key = 'conversation', cid = 'main', index = 1, ref = 'r'): Change[] {
  return [
    { id: `request:${ref}`, value: { requestRef: ref, purpose: 'answer', model: 'provider/model',
      owner: { submissionId: 'input', turnId: 'turn', conversationKey: key },
      historySource: { branchId: null, head: null, untilCommit: 0, conversationKey: key, conversationId: cid },
      result: response } },
    { id: `attempt:${ref}:1`, value: { requestRef: ref, number: 1, status: 'succeeded', responseRef: ref, ...response } },
    { id: key === 'conversation' ? `message:${index}` : `message:${cid}:${index}`, value: {
      index, role: 'assistant', turnId: 'turn', requestId: 'input', responseRef: ref,
      content: response.text, blocks: response.blocks, createdAt: 'original-time', callRef: 'outer-call',
      toolCalls: [{ callRef: 'call', id: 'wire-call', name: 'work', arguments: '{"a":"雪\\n"}' }],
      custom: { responseRef: 'opaque', blocks: ['metadata'] },
    } },
  ];
}

function rows(path: string): Row[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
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

test('inline main/scoped messages hydrate independently of batch order with exact blocks and metadata', async t => {
  for (const scoped of [false, true]) for (const reverse of [false, true]) {
    await t.test(`scoped=${scoped}, reverse=${reverse}`, child => {
      const { path, journal } = space(child);
      const changes = batch(result(), scoped ? 'conversation:child' : 'conversation', scoped ? 'child:cid' : 'main');
      if (reverse) changes.reverse();
      const before = structuredClone(changes);
      assert.equal(journal.append(changes), 1);
      assert.deepEqual(changes, before);
      for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
      assert.deepEqual([...journal.records.keys()], changes.map(change => change.id));
      const physical = rows(path)[0];
      const message = object(physical.changes.find(change => change.id.startsWith('message:'))?.value);
      const logicalMessage = object(changes.find(change => change.id.startsWith('message:'))?.value);
      const { content: _content, blocks: _blocks, ...metadata } = logicalMessage;
      assert.deepEqual(message, metadata);
      assert.deepEqual(object(physical.changes.find(change => change.id.startsWith('request:'))?.value).result,
        { blocks: result().blocks, stop: 'tools' });
      const expected = new Map(before.map(change => [change.id, change.value]));
      assert.deepEqual(journal.snapshot(), expected);
      journal.close(); coldEquals(path, expected);
    });
  }
  await t.test('empty result, zero index, maximum safe index and optional request identities', child => {
    const { path, journal } = space(child);
    const empty: Result = { text: '', blocks: [], stop: 'length' };
    const changes = batch(empty, 'conversation', 'main', 0);
    delete object(changes[0].value).requestRef;
    delete object(changes[2].value).requestId;
    journal.append(changes);
    journal.append(batch(empty, 'conversation:child', 'child', Number.MAX_SAFE_INTEGER, 'max'));
    const identityOnly = batch(empty, 'saved-key', 'saved-cid', 0, 'identity-only');
    object(identityOnly[0].value).historySource = { conversationKey: 'saved-key', conversationId: 'saved-cid' };
    journal.append(identityOnly); // Full source coordinates belong to Session's read boundary.
    const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
  });
});

test('300KB Unicode/escaping response uses one canonical artifact and independent logical clones with zero query I/O', t => {
  const { path, journal, bodies } = space(t);
  const response = result(true);
  assert.ok(Buffer.byteLength(response.text) >= 300_000);
  const changes = batch(response);
  const before = structuredClone(changes);
  assert.ok(Buffer.byteLength(JSON.stringify({ version: 1, seq: 1, changes })) > MAX_RECORD_BYTES);
  journal.append(changes);
  const body = Buffer.from(JSON.stringify({ blocks: response.blocks }));
  const digest = createHash('sha256').update(body).digest('hex');
  assert.deepEqual(readdirSync(bodies), [`${digest}.json`]);
  assert.deepEqual(readFileSync(join(bodies, `${digest}.json`)), body);
  const physical = rows(path)[0];
  assert.deepEqual(object(physical.changes[0].value).resultBody, { artifactRef: digest, bytes: body.length });
  assert.equal('content' in object(physical.changes[2].value), false);
  assert.equal('blocks' in object(physical.changes[2].value), false);
  assert.equal(readFileSync(path, 'utf8').includes(response.text.slice(0, 20)), false);
  assert.ok(readFileSync(path).length < MAX_RECORD_BYTES);
  assert.deepEqual(changes, before);
  for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
  const fixed = journal.snapshot(); const versions = journal.versions('message:1');
  response.blocks[0].text = 'caller mutation';
  object(journal.records.get('message:1')).content = 'mirror mutation';
  object(fixed.get('message:1')).blocks = [];
  object(versions[0].value).custom = null;
  const expected = new Map(before.map(change => [change.id, change.value]));
  noIo(t, () => {
    assert.deepEqual(journal.snapshot(), expected);
    assert.deepEqual(journal.versions('message:1'), [{ commitSeq: 1, value: before[2].value }]);
  });
  journal.close();
  const cold = new Journal(path);
  try {
    assert.notEqual(object(cold.records.get('message:1')).blocks, object(object(cold.records.get('request:r')).result).blocks);
    noIo(t, () => {
      assert.deepEqual(cold.snapshot(), expected);
      assert.deepEqual(cold.versions('message:1'), [{ commitSeq: 1, value: before[2].value }]);
    });
  } finally { cold.close(); }
});

test('cross-batch message revisions replay against original request versions and preserve selected snapshots', t => {
  const { path, journal } = space(t);
  const first = batch();
  journal.append(first.slice(0, 2));
  journal.append([first[2]]);
  const original = structuredClone(first[2].value);
  const next = batch({ text: 'later', blocks: [{ type: 'text', text: 'later' }], stop: 'stop' });
  journal.append([next[2], next[0], next[1]]);
  const expected = journal.snapshot();
  const versions = [{ commitSeq: 2, value: original }, { commitSeq: 3, value: next[2].value }];
  const selected = new Map([['message:1', original]]);
  noIo(t, () => {
    assert.deepEqual(journal.versions('message:1'), versions);
    assert.deepEqual(journal.versions('message:1', { untilSeq: 2 }), versions.slice(0, 1));
    assert.deepEqual(journal.snapshot({ seqs: new Set([2]) }), selected);
    assert.deepEqual(journal.snapshot({ untilSeq: 2 }).get('message:1'), original);
  });
  journal.close();
  const cold = new Journal(path);
  try {
    assert.deepEqual(cold.records, expected);
    noIo(t, () => {
      assert.deepEqual(cold.versions('message:1'), versions);
      assert.deepEqual(cold.snapshot({ seqs: new Set([2]) }), selected);
    });
  } finally { cold.close(); }
});

test('saved key/CID owns old lifecycles even when latest conversation mirrors change or reuse a CID', t => {
  const { path, journal } = space(t);
  const oldKey = 'conversation:old'; const oldCid = 'saved:cid';
  const changes = batch(result(), oldKey, oldCid);
  journal.append([{ id: oldKey, value: { conversationId: oldCid } }, changes[0]]);
  journal.append([{ id: oldKey, value: { conversationId: 'new-cid' } },
    { id: 'conversation:recovered', value: { conversationId: oldCid } },
    { id: 'conversation', value: { conversationId: 'latest-main-mirror' } }]);
  noIo(t, () => { /* No body access: the original result is already logical. */
    assert.deepEqual(journal.snapshot({ untilSeq: 1 }).get(oldKey), { conversationId: oldCid });
  });
  journal.append([changes[2]]);
  journal.append(batch()); // Main identity comes from the saved source, too.
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

type Damage = [string, (changes: Change[]) => void];
const badIdentity: Damage[] = [
  ['request optional ref mismatch', changes => { object(changes[0].value).requestRef = 'other'; }],
  ['request key mismatch', changes => { changes[0].id = 'request:other'; }],
  ...['generation', 'direct', 'ask', 'summary', '', null].map(purpose =>
    [`purpose ${String(purpose)}`, (changes: Change[]) => { object(changes[0].value).purpose = purpose; }] as Damage),
  ['owner absent', changes => { delete object(changes[0].value).owner; }],
  ['owner shape', changes => { object(changes[0].value).owner = []; }],
  ...['submissionId', 'turnId', 'conversationKey'].flatMap(field => [
    [`owner ${field} empty`, (changes: Change[]) => { object(object(changes[0].value).owner)[field] = ''; }] as Damage,
    [`owner ${field} type`, (changes: Change[]) => { object(object(changes[0].value).owner)[field] = 1; }] as Damage,
  ]),
  ['history source absent', changes => { delete object(changes[0].value).historySource; }],
  ['history source shape', changes => { object(changes[0].value).historySource = []; }],
  ...['conversationKey', 'conversationId'].flatMap(field => [
    [`source ${field} absent`, (changes: Change[]) => { delete object(object(changes[0].value).historySource)[field]; }] as Damage,
    [`source ${field} empty`, (changes: Change[]) => { object(object(changes[0].value).historySource)[field] = ''; }] as Damage,
    [`source ${field} type`, (changes: Change[]) => { object(object(changes[0].value).historySource)[field] = 1; }] as Damage,
  ]),
  ['owner/source key mismatch', changes => { object(object(changes[0].value).historySource).conversationKey = 'conversation:other'; }],
  ['main source wrong CID', changes => { object(object(changes[0].value).historySource).conversationId = 'child'; }],
  ['scoped key with main CID', changes => {
    object(object(changes[0].value).historySource).conversationKey = 'conversation:child';
    object(object(changes[0].value).owner).conversationKey = 'conversation:child'; changes[2].id = 'message:main:1';
  }],
  ['scoped message from main key', changes => { changes[2].id = 'message:main:1'; }],
  ['main message from scoped key', changes => {
    object(object(changes[0].value).historySource).conversationKey = 'conversation:child';
    object(object(changes[0].value).historySource).conversationId = 'child';
    object(object(changes[0].value).owner).conversationKey = 'conversation:child';
  }],
  ['scoped CID mismatch', changes => { changes[2].id = 'message:other:1'; }],
  ...['user', 'tool', 'system', '', null].map(role =>
    [`role ${String(role)}`, (changes: Change[]) => { object(changes[2].value).role = role; }] as Damage),
  ['message turn absent', changes => { delete object(changes[2].value).turnId; }],
  ['message turn mismatch', changes => { object(changes[2].value).turnId = 'other'; }],
  ['message input mismatch', changes => { object(changes[2].value).requestId = 'other'; }],
  ['message input null', changes => { object(changes[2].value).requestId = null; }],
  ...['', null, 1, {}, 'missing'].map(ref =>
    [`ref ${JSON.stringify(ref)}`, (changes: Change[]) => { object(changes[2].value).responseRef = ref; }] as Damage),
  ...[-1, 1.5, '1', null, Number.MAX_SAFE_INTEGER + 1].map(index =>
    [`index ${String(index)}`, (changes: Change[]) => { object(changes[2].value).index = index; }] as Damage),
  ['index/key mismatch', changes => { changes[2].id = 'message:2'; }],
  ['ordinal leading zero', changes => { changes[2].id = 'message:01'; }],
  ['ordinal nonnumeric', changes => { changes[2].id = 'message:one'; }],
  ['ordinal suffix', changes => { changes[2].id = 'message:1:extra'; }],
];
const badBody: Damage[] = [
  ['content missing', changes => { delete object(changes[2].value).content; }],
  ['content type', changes => { object(changes[2].value).content = []; }],
  ['content mismatch', changes => { object(changes[2].value).content = 'other'; }],
  ['blocks absent', changes => { delete object(changes[2].value).blocks; }],
  ['blocks null', changes => { object(changes[2].value).blocks = null; }],
  ['blocks same text different structure', changes => { object(changes[2].value).blocks = [{ type: 'text', text: result(true).text }]; }],
  ['canonical extra field', changes => { object(object(changes[0].value).result).extra = true; }],
  ['canonical missing', changes => { delete object(changes[0].value).result; }],
  ['canonical null', changes => { object(changes[0].value).result = null; }],
  ['canonical text mismatch', changes => { object(object(changes[0].value).result).text = 'other'; }],
  ['canonical block extra', changes => { object((object(object(changes[0].value).result).blocks as unknown[])[0]).extra = true; }],
  ['attempt body mismatch', changes => { object(changes[1].value).text = 'other'; }],
];

test('invalid identity, role, reference and logical body reject the whole batch before any body I/O or publication', async t => {
  for (const [name, damage] of [...badIdentity, ...badBody]) await t.test(name, child => {
    const { path, journal } = space(child);
    journal.append([{ id: 'existing', value: { keep: true } }]);
    const before = readFileSync(path); const snapshot = journal.snapshot();
    const mirror = journal.records.get('existing');
    const changes = batch(result(true)); damage(changes);
    noIo(child, () => assert.throws(() => journal.append(changes), code('corrupt-session')));
    assert.deepEqual(readFileSync(path), before); assert.equal(journal.seq, 1);
    assert.equal(journal.records.get('existing'), mirror);
    assert.deepEqual(journal.records, snapshot); assert.deepEqual(journal.snapshot(), snapshot);
    assert.deepEqual(journal.versions('message:1'), []);
    assert.equal(fs.existsSync(join(path, '..', 'session.artifacts')), false);
    journal.append([{ id: 'failure', value: true }]); assert.equal(journal.seq, 2);
  });
});

test('equal text from another main or child request never supplies missing message ownership', async t => {
  for (const foreign of ['main-turn', 'main-input', 'child']) await t.test(foreign, child => {
    const { path, journal } = space(child);
    const other = batch(result(), foreign === 'child' ? 'conversation:child' : 'conversation',
      foreign === 'child' ? 'child' : 'main', 1, 'foreign');
    const owner = object(object(other[0].value).owner);
    if (foreign === 'main-turn') owner.turnId = 'other-turn';
    if (foreign === 'main-input') owner.submissionId = 'other-input';
    journal.append([other[0]]);
    const changes = batch(); object(changes[2].value).responseRef = 'foreign';
    const before = readFileSync(path); const snapshot = journal.snapshot();
    noIo(child, () => assert.throws(() => journal.append(changes), code('corrupt-session')));
    assert.deepEqual(readFileSync(path), before); assert.equal(journal.seq, 1);
    assert.deepEqual(journal.snapshot(), snapshot); assert.deepEqual(journal.records, snapshot);
  });
});

test('complete physical identity/ref damage and residual bodies reject both terminated and no-LF tails unchanged', async t => {
  const physicalDamage: Damage[] = [...badIdentity,
    ['physical canonical content', changes => { object(changes[2].value).content = result().text; }],
    ['physical canonical blocks', changes => { object(changes[2].value).blocks = result().blocks; }],
  ];
  for (const tail of [false, true]) for (const [name, damage] of physicalDamage) {
    await t.test(`${name}, no-LF=${tail}`, child => {
      const { path, journal } = space(child); journal.append(batch()); journal.close();
      const row = rows(path)[0]; damage(row.changes);
      const bytes = Buffer.from(JSON.stringify(row) + (tail ? '' : '\n'));
      writeFileSync(path, bytes);
      assert.throws(() => new Journal(path), code('corrupt-session'));
      assert.deepEqual(readFileSync(path), bytes);
    });
  }
});

test('complete reference tails hydrate before newline repair while torn outer tails still truncate', t => {
  const { path, journal } = space(t);
  const changes = batch(result(true)); changes.reverse(); journal.append(changes);
  const expected = journal.snapshot(); journal.close();
  const complete = readFileSync(path); writeFileSync(path, complete.subarray(0, -1));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), complete);
  writeFileSync(path, Buffer.concat([complete, Buffer.from('{"version":1,"seq":2,"changes":[')]));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), complete);
});

test('unreferenced legacy messages and nested business JSON remain opaque without synthesized blocks', t => {
  const { path, journal } = space(t);
  const changes: Change[] = [
    { id: 'message:0', value: { role: 'system', content: 'legacy' } },
    { id: 'message:1', value: { role: 'assistant', content: 'legacy', metadata: { responseRef: 'missing' } } },
    { id: 'business', value: { responseRef: 'missing', content: 'same', blocks: ['business'],
      messages: [{ role: 'assistant', responseRef: 'missing', content: 'same' }] } },
    { id: 'request:opaque', value: { messages: [{ role: 'assistant', content: 'same',
      custom: { responseRef: 'missing' } }], custom: { responseRef: 'missing' } } },
    { id: 'turn:opaque', value: { output: { metadata: { responseRef: 'missing' } } } },
  ];
  journal.append(changes); assert.deepEqual(rows(path)[0].changes, changes);
  const expected = new Map(changes.map(change => [change.id, change.value]));
  assert.deepEqual(journal.snapshot(), expected);
  assert.equal('blocks' in object(journal.records.get('message:1')), false);

  const rejected: Change[] = [
    { id: 'request:rejected', value: { requestRef: 'missing', messages: [{ role: 'assistant',
      responseRef: 'missing', content: 'same' }] } },
    { id: 'business:rejected', value: { responseRef: 'missing', content: 'same' } },
  ];
  const beforeBytes = readFileSync(path); const beforeSnapshot = journal.snapshot();
  assert.throws(() => journal.append(rejected), code('corrupt-session'));
  assert.equal(journal.seq, 1);
  assert.deepEqual(journal.snapshot(), beforeSnapshot);
  assert.deepEqual(journal.records, beforeSnapshot);
  assert.deepEqual(readFileSync(path), beforeBytes);

  const rejectedTurn: Change[] = [
    { id: 'turn:rejected', value: { responseRef: 'missing', output: { responseRef: 'missing' } } },
  ];
  const turnBytes = readFileSync(path); const turnSnapshot = journal.snapshot();
  const turnOrder = [...journal.records.keys()];
  assert.throws(() => journal.append(rejectedTurn), error => {
    assert.ok(error instanceof ServiceError); assert.equal(error.code, 'corrupt-session');
    assert.equal(error.status, 503); return true;
  });
  assert.equal(journal.seq, 1); assert.deepEqual(readFileSync(path), turnBytes);
  assert.deepEqual(journal.snapshot(), turnSnapshot); assert.deepEqual(journal.records, turnSnapshot);
  assert.deepEqual([...journal.records.keys()], turnOrder);
  journal.close(); coldEquals(path, expected);
});
