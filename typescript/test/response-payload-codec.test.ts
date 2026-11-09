/** Explicit frozen history references through the real Journal encoding boundary. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import fs, { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import type { ModelPayload } from '../src/llm/types.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';

type Block = { type: 'text' | 'reasoning'; text: string };
type Result = { text: string; blocks: Block[]; stop: 'stop' | 'tools' | 'length' };
type Row = { version: number; seq: number; changes: Change[] };

function object(value: unknown): Record<string, unknown> {
  assert.ok(typeof value === 'object' && value !== null && !Array.isArray(value));
  return value as Record<string, unknown>;
}

function code(error: unknown): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, 'corrupt-session'); assert.equal(error.status, 503); return true;
}

function space(t: TestContext) {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-payload-codec-'));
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
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'tools' };
}

function fixture(result = response(), key = 'conversation', cid = 'main'): Change[] {
  const source = { branchId: null, head: null, untilCommit: 0, conversationKey: key, conversationId: cid };
  const message = { index: 1, role: 'assistant', turnId: 'old-turn', requestId: 'old-input', responseRef: 'old',
    createdAt: 'original-time', content: result.text, blocks: result.blocks,
    toolCalls: [{ callRef: 'paired-call', id: 'provider-call', name: 'work', arguments: '{"雪":"\\n"}' }],
    callRef: 'metadata-call', custom: { responseRef: 'business', text: 'same', nested: [1, 2] } };
  return [
    { id: 'request:old', value: { requestRef: 'old', purpose: 'answer', model: 'provider/model',
      owner: { submissionId: 'old-input', turnId: 'old-turn', conversationKey: key }, historySource: source, result } },
    { id: 'attempt:old:1', value: { requestRef: 'old', number: 1, status: 'succeeded', responseRef: 'old', ...result } },
    { id: key === 'conversation' ? 'message:1' : `message:${cid}:1`, value: message },
    { id: 'request:next', value: { requestRef: 'next', purpose: 'answer', model: 'provider/model', maxOutputTokens: 100,
      owner: { submissionId: 'new-input', turnId: 'new-turn', conversationKey: key }, historySource: source,
      messages: [structuredClone(message)] } },
  ];
}

function message(changes: Change[]): Record<string, unknown> { return object(changes[2].value); }
function next(changes: Change[]): Record<string, unknown> { return object(changes[3].value); }
function nested(changes: Change[]): Record<string, unknown> { return object((next(changes).messages as unknown[])[0]); }
function metadata(value: Record<string, unknown>): Record<string, unknown> {
  const { content: _content, blocks: _blocks, ...rest } = value; return rest;
}
function rows(path: string): Row[] { return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row); }
function values(changes: Change[]): Map<string, unknown> { return new Map(changes.map(change => [change.id, structuredClone(change.value)])); }
function coldEquals(path: string, expected: Map<string, unknown>): void {
  const cold = new Journal(path);
  try { assert.deepEqual(cold.records, expected); assert.deepEqual(cold.snapshot(), expected); }
  finally { cold.close(); }
}
function noIo<T>(t: TestContext, operation: () => T): T {
  for (const method of ['readFileSync', 'openSync', 'writeSync', 'fsyncSync', 'mkdirSync', 'renameSync', 'unlinkSync'] as const) {
    t.mock.method(fs, method, () => { throw new Error(`unexpected I/O: ${method}`); });
  }
  syncBuiltinESMExports();
  try { return operation(); } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
}

test('same-batch canonical response, original message and nested payload hydrate in either order for main/scoped ids', async t => {
  for (const scoped of [false, true]) for (const reverse of [false, true]) await t.test(`scoped=${scoped}, reverse=${reverse}`, child => {
    const { path, journal } = space(child);
    const changes = fixture(response(), scoped ? 'conversation:child' : 'conversation', scoped ? 'child:cid' : 'main');
    const expectedMessage = structuredClone(nested(changes));
    (next(changes).messages as unknown[]).push({ role: 'assistant', content: 'legacy without blocks' },
      { role: 'user', content: 'next input', metadata: { responseRef: 'opaque' } });
    if (reverse) changes.reverse();
    const expected = values(changes); const before = structuredClone(changes);
    journal.append(changes);
    assert.deepEqual(changes, before);
    for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
    assert.deepEqual([...journal.records.keys()], changes.map(change => change.id));
    const physicalNext = object(rows(path)[0].changes.find(change => change.id === 'request:next')?.value);
    assert.deepEqual(object((physicalNext.messages as unknown[])[0]), metadata(expectedMessage));
    assert.deepEqual(journal.snapshot(), expected);
    journal.close(); coldEquals(path, expected);
  });
});

test('300KB Unicode response shared by original and multiple frozen payloads stores one artifact and preserves logical payload/E', t => {
  const { path, journal, bodies } = space(t); const result = response(true);
  assert.ok(Buffer.byteLength(result.text) >= 300_000);
  const changes = fixture(result);
  changes.push({ id: 'request:another', value: { ...structuredClone(next(changes)), requestRef: 'another' } });
  const before = structuredClone(changes); const expected = values(changes);
  const originalPayload = next(changes) as unknown as ModelPayload;
  const estimate = estimateInputTokens(originalPayload);
  assert.ok(Buffer.byteLength(JSON.stringify({ version: 1, seq: 1, changes })) > MAX_RECORD_BYTES);
  journal.append(changes);
  const body = Buffer.from(JSON.stringify({ blocks: result.blocks }));
  const digest = createHash('sha256').update(body).digest('hex');
  assert.deepEqual(readdirSync(bodies), [`${digest}.json`]);
  assert.deepEqual(readFileSync(join(bodies, `${digest}.json`)), body);
  for (const row of rows(path)) assert.ok(Buffer.byteLength(JSON.stringify(row) + '\n') < MAX_RECORD_BYTES);
  for (const change of rows(path)[0].changes.filter(change => ['request:next', 'request:another'].includes(change.id))) {
    const item = object((object(change.value).messages as unknown[])[0]);
    assert.equal('content' in item, false); assert.equal('blocks' in item, false);
    assert.deepEqual(item.toolCalls, nested(changes).toolCalls);
  }
  assert.deepEqual(changes, before);
  for (const change of changes) assert.equal(journal.records.get(change.id), change.value);
  const fixed = journal.snapshot(); const versions = journal.versions('request:next');
  nested(changes).content = 'caller mutation'; object(journal.records.get('request:next')).messages = [];
  object(fixed.get('request:next')).messages = []; object(versions[0].value).messages = [];
  noIo(t, () => {
    assert.deepEqual(journal.snapshot(), expected);
    assert.deepEqual(journal.versions('request:next'), [{ commitSeq: 1, value: before[3].value }]);
    assert.equal(estimateInputTokens(journal.snapshot().get('request:next') as ModelPayload), estimate);
  });
  journal.close();
  const cold = new Journal(path);
  try {
    noIo(t, () => {
      assert.deepEqual(cold.snapshot(), expected);
      assert.equal(estimateInputTokens(cold.snapshot().get('request:next') as ModelPayload), estimate);
      assert.deepEqual(cold.versions('request:next')[0].value, before[3].value);
    });
    const original = object(cold.records.get('message:1'));
    const frozen = object((object(cold.records.get('request:next')).messages as unknown[])[0]);
    assert.notEqual(frozen, original); assert.notEqual(frozen.blocks, original.blocks); assert.notEqual(frozen.custom, original.custom);
    frozen.custom = null; assert.notEqual(original.custom, null);
  } finally { cold.close(); }
});

test('cross-batch and revised nested requests retain old versions while same-batch canonical/message revisions replace stale candidates', t => {
  const { path, journal } = space(t); const first = fixture();
  journal.append(first.slice(0, 3)); journal.append([first[3]]);
  const old = structuredClone(first[3].value);
  const revised = fixture({ text: 'later', blocks: [{ type: 'reasoning', text: '' }, { type: 'text', text: 'later' }], stop: 'stop' });
  next(revised).result = { text: 'own result', blocks: [{ type: 'text', text: 'own result' }], stop: 'stop' };
  // A request may carry both its own canonical result and older frozen history.
  journal.append([revised[3], revised[2], revised[1], revised[0]]);
  journal.append([{ id: 'request:third', value: { ...structuredClone(next(revised)), requestRef: 'third' } }]);
  const expected = journal.snapshot();
  const history = [{ commitSeq: 2, value: old }, { commitSeq: 3, value: revised[3].value }];
  noIo(t, () => {
    assert.deepEqual(journal.versions('request:next'), history);
    assert.deepEqual(journal.versions('request:next', { untilSeq: 2 }), history.slice(0, 1));
    assert.deepEqual(journal.snapshot({ seqs: new Set([2]) }), new Map([['request:next', old]]));
  });
  journal.close(); const cold = new Journal(path);
  try {
    assert.deepEqual(cold.records, expected);
    noIo(t, () => { assert.deepEqual(cold.versions('request:next'), history); assert.deepEqual(cold.snapshot({ untilSeq: 2 }).get('request:next'), old); });
  } finally { cold.close(); }
});

test('cross-turn and ask target history use saved key/CID rather than new owner or latest/recovered conversation mirrors', t => {
  const { path, journal } = space(t);
  const changes = fixture(response(), 'conversation:old', 'saved:cid');
  journal.append(changes.slice(0, 3));
  journal.append([{ id: 'conversation:old', value: { conversationId: 'new-cid' } },
    { id: 'conversation:recovered', value: { conversationId: 'saved:cid' } }]);
  journal.append([changes[3]]);
  const ask = structuredClone(next(changes)); ask.requestRef = 'ask'; ask.purpose = 'ask';
  ask.owner = { submissionId: 'sender-input', turnId: 'sender-turn', conversationKey: 'conversation' };
  ask.historySource = { conversationKey: 'conversation:old', conversationId: 'saved:cid' };
  ask.messages = [...ask.messages as unknown[], { role: 'user', content: 'instruction' }, { role: 'user', content: 'question' }];
  journal.append([{ id: 'request:ask', value: ask }]);
  const expected = journal.snapshot(); journal.close(); coldEquals(path, expected);
});

type Damage = [string, (changes: Change[]) => void];
const bad: Damage[] = [
  ['new source absent', changes => { delete next(changes).historySource; }],
  ['new source shape', changes => { next(changes).historySource = []; }],
  ['new source key', changes => { object(next(changes).historySource).conversationKey = 'another-key'; }],
  ['new source CID', changes => { object(next(changes).historySource).conversationId = 'another-cid'; }],
  ['new source empty key', changes => { object(next(changes).historySource).conversationKey = ''; }],
  ['new source nonstring CID', changes => { object(next(changes).historySource).conversationId = 1; }],
  ...['generation', 'direct', 'summary'].map(purpose => [`${purpose} without source`, (changes: Change[]) => {
    next(changes).purpose = purpose; delete next(changes).historySource;
  }] as Damage),
  ['original message absent', changes => { changes[2].id = 'message:2'; message(changes).index = 2; }],
  ['original message wrong shape', changes => { changes[2].value = null; }],
  ['original message unreferenced', changes => { delete message(changes).responseRef; }],
  ['original body mismatch', changes => { message(changes).content = 'wrong'; }],
  ['original blocks differ', changes => { message(changes).blocks = [{ type: 'text', text: response().text }]; }],
  ['original answer purpose', changes => { object(changes[0].value).purpose = 'ask'; }],
  ['original answer owner', changes => { object(object(changes[0].value).owner).conversationKey = 'other'; }],
  ['original request optional ref', changes => { object(changes[0].value).requestRef = 'wrong'; }],
  ['original result missing', changes => { delete object(changes[0].value).result; }],
  ['original result extra field', changes => { object(object(changes[0].value).result).extra = true; }],
  ...['user', 'tool', 'system'].map(role => [`nested ${role} role`, (changes: Change[]) => { nested(changes).role = role; }] as Damage),
  ['nested wrong index', changes => { nested(changes).index = 2; }],
  ['nested unsafe index', changes => { nested(changes).index = Number.MAX_SAFE_INTEGER + 1; }],
  ['nested object index cannot coerce', changes => { nested(changes).index = { toString: null, valueOf: null }; }],
  ['nested wrong turn', changes => { nested(changes).turnId = 'new-turn'; }],
  ['nested wrong input', changes => { nested(changes).requestId = 'new-input'; }],
  ['nested drops optional input', changes => { delete nested(changes).requestId; }],
  ['nested missing ref', changes => { nested(changes).responseRef = 'missing'; }],
  ['nested empty ref', changes => { nested(changes).responseRef = ''; }],
  ['nested nonstring ref', changes => { nested(changes).responseRef = null; }],
  ['nested drops createdAt', changes => { delete nested(changes).createdAt; }],
  ['nested changes createdAt', changes => { nested(changes).createdAt = 'later-time'; }],
  ['nested changes tool pairing', changes => { object((nested(changes).toolCalls as unknown[])[0]).callRef = 'other-call'; }],
  ['nested changes tool arguments', changes => { object((nested(changes).toolCalls as unknown[])[0]).arguments = '{}'; }],
  ['nested changes callRef', changes => { nested(changes).callRef = 'other-call'; }],
  ['nested changes business metadata', changes => { object(nested(changes).custom).nested = [2, 1]; }],
  ['nested adds metadata', changes => { nested(changes).extra = true; }],
  ['nested lacks content', changes => { delete nested(changes).content; }],
  ['nested wrong content', changes => { nested(changes).content = 'wrong'; }],
  ['nested nonstring content', changes => { nested(changes).content = []; }],
  ['nested lacks blocks', changes => { delete nested(changes).blocks; }],
  ['nested same text different blocks', changes => { nested(changes).blocks = [{ type: 'text', text: response(true).text }]; }],
];

test('invalid two-level identities, original messages, metadata and bodies reject whole batches before any I/O', async t => {
  for (const [name, damage] of bad) await t.test(name, child => {
    const { path, journal, bodies } = space(child);
    journal.append([{ id: 'existing', value: { keep: true } }]);
    const bytes = readFileSync(path); const snapshot = journal.snapshot(); const mirror = journal.records.get('existing');
    const changes = fixture(response(true)); damage(changes);
    noIo(child, () => assert.throws(() => journal.append(changes), code));
    assert.deepEqual(readFileSync(path), bytes); assert.equal(journal.seq, 1);
    assert.equal(journal.records.get('existing'), mirror); assert.deepEqual(journal.records, snapshot);
    assert.deepEqual(journal.snapshot(), snapshot); assert.deepEqual(journal.versions('request:next'), []);
    assert.equal(fs.existsSync(bodies), false);
    journal.append([{ id: 'failure', value: true }]); assert.equal(journal.seq, 2);
  });
});

test('equal canonical text from another message/response cannot replace original identity or ordered blocks', async t => {
  for (const variant of ['other-ref', 'other-index', 'other-blocks']) await t.test(variant, child => {
    const { path, journal } = space(child); const original = fixture();
    journal.append(original.slice(0, 3));
    const foreign = structuredClone(object(original[0].value)); foreign.requestRef = 'foreign';
    if (variant === 'other-blocks') foreign.result = { text: response().text, blocks: [{ type: 'text', text: response().text }], stop: 'tools' };
    journal.append([{ id: 'request:foreign', value: foreign }]);
    const pending = structuredClone(original[3]);
    const item = object((object(pending.value).messages as unknown[])[0]);
    if (variant === 'other-index') item.index = 2;
    else item.responseRef = 'foreign';
    const before = readFileSync(path); const snapshot = journal.snapshot();
    noIo(child, () => assert.throws(() => journal.append([pending]), code));
    assert.deepEqual(readFileSync(path), before); assert.equal(journal.seq, 2); assert.deepEqual(journal.snapshot(), snapshot);
  });
});

test('known physical nested ref/metadata/body damage rejects complete lines and complete no-LF tails without truncation', async t => {
  const damages: Damage[] = [
    ['ref', changes => { nested(changes).responseRef = 'missing'; }],
    ['source', changes => { object(next(changes).historySource).conversationKey = 'wrong'; }],
    ['role', changes => { nested(changes).role = 'user'; }],
    ['index', changes => { nested(changes).index = 2; }],
    ['object index cannot coerce', changes => { nested(changes).index = { toString: null, valueOf: null }; }],
    ['turn', changes => { nested(changes).turnId = 'new-turn'; }],
    ['metadata', changes => { nested(changes).createdAt = 'wrong'; }],
    ['pairing', changes => { object((nested(changes).toolCalls as unknown[])[0]).id = 'wrong'; }],
    ['residual canonical content', changes => { nested(changes).content = response().text; }],
    ['residual canonical blocks', changes => { nested(changes).blocks = response().blocks; }],
  ];
  for (const tail of [false, true]) for (const [name, damage] of damages) await t.test(`${name}, no-LF=${tail}`, child => {
    const { path, journal } = space(child); journal.append(fixture()); journal.close();
    const row = rows(path)[0]; damage(row.changes);
    const bytes = Buffer.from(JSON.stringify(row) + (tail ? '' : '\n')); writeFileSync(path, bytes);
    assert.throws(() => new Journal(path), code); assert.deepEqual(readFileSync(path), bytes);
  });
});

test('complete nested-reference tail hydrates before newline repair while a torn outer tail still truncates', t => {
  const { path, journal } = space(t); const changes = fixture(response(true)); changes.reverse();
  journal.append(changes); const expected = journal.snapshot(); journal.close();
  const complete = readFileSync(path); writeFileSync(path, complete.subarray(0, -1));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), complete);
  writeFileSync(path, Buffer.concat([complete, Buffer.from('{"version":1,"seq":2,"changes":[')]));
  coldEquals(path, expected); assert.deepEqual(readFileSync(path), complete);
});

test('unreferenced payload items and deeper business JSON/summary strings remain opaque and preserve their original representation', t => {
  const { path, journal } = space(t);
  const business = { responseRef: 'missing', content: 'business', blocks: ['opaque'] };
  const changes: Change[] = [
    { id: 'request:legacy', value: { messages: [
      { role: 'assistant', content: 'legacy' }, { role: 'assistant', content: 'legacy', blocks: [{ type: 'text', text: 'legacy' }] },
      { role: 'user', content: JSON.stringify({ messages: [{ role: 'assistant', ...business }] }) },
      { role: 'tool', content: 'receipt', custom: business }, { role: 'system', content: 'instructions' },
      { role: 'assistant', content: 'legacy', custom: business },
    ], custom: { messages: [{ role: 'assistant', ...business }] } } },
    { id: 'business', value: { messages: [{ role: 'assistant', ...business }], responseRef: 'missing' } },
    { id: 'turn:opaque', value: { output: { metadata: { responseRef: 'missing' } } } },
  ];
  journal.append(changes); assert.deepEqual(rows(path)[0].changes, changes);
  const expected = values(changes); assert.deepEqual(journal.snapshot(), expected);

  const rejectedTurn: Change[] = [
    { id: 'turn:rejected', value: { responseRef: 'missing', output: { responseRef: 'missing' } } },
  ];
  const beforeBytes = readFileSync(path); const beforeSnapshot = journal.snapshot();
  const beforeOrder = [...journal.records.keys()];
  assert.throws(() => journal.append(rejectedTurn), code);
  assert.equal(journal.seq, 1); assert.deepEqual(readFileSync(path), beforeBytes);
  assert.deepEqual(journal.snapshot(), beforeSnapshot); assert.deepEqual(journal.records, beforeSnapshot);
  assert.deepEqual([...journal.records.keys()], beforeOrder);
  journal.close(); coldEquals(path, expected);
});
