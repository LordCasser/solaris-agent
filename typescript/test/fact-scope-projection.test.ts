/** Pure facts over the TypeScript writer's input, owner, opening and parent identities. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { toolFacts } from '../src/core/surface/facts.js';
import type { ToolFactOptions } from '../src/core/surface/facts.js';
import { selectFactCalls } from '../src/core/surface/factScope.js';
import { ServiceError } from '../src/errors/serviceError.js';

type Records = Map<string, unknown>;
const ROOT = 'conversation:investigation:scan';
const CHILD = 'conversation:child:old-turn:kid';
const mainScope = { requestId: 'r1', conversationId: 'main' };
function error(code: string, status: number) {
  return (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
}
function input(records: Records, id: string, turnId?: string) {
  records.set(`input:${id}`, { requestId: id, status: turnId === undefined ? 'completed' : 'included', ...(turnId === undefined ? {} : { turnId }) });
}
function owner(records: Records, ref: string, submissionId: string, turnId: string, conversationKey: string) {
  records.set(`request:${ref}`, { purpose: 'answer', owner: { submissionId, turnId, conversationKey } });
}
function call(records: Records, callRef: string, turnId: string, requestId = 'r1', extra: Record<string, unknown> = {}) {
  records.set(`call:${callRef}`, { callRef, name: 'look', rawArguments: 'not JSON', prepared: {}, status: 'succeeded', turnId, requestId, ...extra });
}
function opening(records: Records, cid: string, turnId: string, requestId = 'r1') {
  records.set(`message:${cid}:1`, { index: 1, role: 'user', turnId, requestId });
}
function root(records: Records, key = ROOT, cid = 'root', turnId = 'root-turn', requestId = 'r1') {
  records.set(key, { key, conversationId: cid, turnId, configuration: 'scan' });
  opening(records, cid, turnId, requestId);
}
function child(records: Records, key: string, cid: string, turnId: string, parentKey: string, parentCid: string, parentTurn: string, requestId = 'r1') {
  records.set(key, { key, conversationId: cid, turnId, requestId, parent: { conversationKey: parentKey, conversationId: parentCid, turnId: parentTurn } });
}
function pair(records: Records, ref: string, turnId: string, cid = 'main', index = 2, isError = false) {
  const prefix = cid === 'main' ? 'message:' : `message:${cid}:`;
  records.set(`${prefix}${index}`, { index, role: 'assistant', turnId, toolCalls: [{ callRef: ref, id: 'provider-id', name: 'look', arguments: 'not JSON' }] });
  records.set(`${prefix}${index + 1}`, { index: index + 1, role: 'tool', turnId, callRef: ref, name: 'look', isError });
}
function interactive(): Records {
  const records: Records = new Map([['session', { kind: 'interactive' }], ['conversation', { conversationId: 'main' }]]);
  input(records, 'r1', 't1');
  records.set('turn:t1', { turnId: 't1', requestId: 'r1', status: 'running', startedAt: '2026-01-01T00:00:00Z' });
  owner(records, 'q1', 'r1', 't1', 'conversation');
  return records;
}
function program(): Records {
  const records: Records = new Map([['session', { kind: 'workflow' }]]);
  input(records, 'r1');
  root(records);
  owner(records, 'q1', 'r1', 'root-turn', ROOT);
  return records;
}

test('interactive reads retain the old main turn, shared steer tree and exact child turn', () => {
  const records = interactive();
  input(records, 'steer', 't1');
  owner(records, 'steer-q', 'steer', 't1', 'conversation');
  call(records, 'a-main', 't1');
  pair(records, 'a-main', 't1');
  child(records, CHILD, 'kid', 'kid-turn', 'conversation', 'main', 't1');
  owner(records, 'kid-q', 'r1', 'kid-turn', CHILD);
  call(records, 'b-kid', 'kid-turn');
  pair(records, 'b-kid', 'kid-turn', 'kid');
  child(records, `${CHILD}:deep`, 'deep', 'deep-turn', CHILD, 'kid', 'kid-turn');
  owner(records, 'deep-q', 'r1', 'deep-turn', `${CHILD}:deep`);
  call(records, 'c-deep', 'deep-turn');
  pair(records, 'c-deep', 'deep-turn', 'deep');
  input(records, 'r2', 't2');
  records.set('turn:t2', { turnId: 't2', requestId: 'r2' });
  owner(records, 'q2', 'r2', 't2', 'conversation');
  call(records, 'z-later', 't2', 'r2');
  pair(records, 'z-later', 't2', 'main', 10);
  child(records, 'conversation:child:t2:other', 'other', 'other-turn', 'conversation', 'main', 't2', 'r2');
  for (const requestId of ['r1', 'steer']) {
    const main = toolFacts(records, 9, { scope: { requestId, conversationId: 'main' } });
    assert.deepEqual(main.items.map(item => [item.callRef, item.turnId]), [['a-main', 't1']]);
    assert.ok(!('investigationRef' in main.items[0]));
    assert.deepEqual(toolFacts(records, 9, { scope: { requestId, conversationId: 'kid' } }).items.map(item => [item.callRef, item.turnId]), [['b-kid', 'kid-turn']]);
    assert.deepEqual(toolFacts(records, 9, { scope: { requestId, conversationId: 'deep' } }).items.map(item => item.callRef), ['c-deep']);
    assert.throws(() => toolFacts(records, 9, { scope: { requestId, conversationId: 'other' } }), error('investigation-forbidden', 403));
  }
  assert.deepEqual(toolFacts(records, 9, { scope: { requestId: 'r2', conversationId: 'main' } }).items.map(item => item.callRef), ['z-later']);
  assert.throws(() => toolFacts(records, 9, { scope: { requestId: 'r2', conversationId: 'kid' } }), error('investigation-forbidden', 403));
});

test('unbound queued and discarded inputs do not gain a conversation scope', () => {
  const records = interactive();
  for (const status of ['queued', 'discarded']) {
    records.set(`input:${status}`, { requestId: status, status });
    assert.throws(() => toolFacts(records, 1, { scope: { requestId: status, conversationId: 'main' } }), error('investigation-forbidden', 403));
  }
});

test('program roots include frozen descendants but no sibling roots or aliases', () => {
  const records = program();
  call(records, 'a-root', 'root-turn');
  pair(records, 'a-root', 'root-turn', 'root');
  child(records, CHILD, 'kid', 'kid-turn', ROOT, 'root', 'root-turn');
  owner(records, 'kid-q', 'r1', 'kid-turn', CHILD);
  call(records, 'b-kid', 'kid-turn');
  pair(records, 'b-kid', 'kid-turn', 'kid');
  child(records, `${CHILD}:deep`, 'deep', 'deep-turn', CHILD, 'kid', 'kid-turn');
  owner(records, 'deep-q', 'r1', 'deep-turn', `${CHILD}:deep`);
  call(records, 'c-deep', 'deep-turn');
  pair(records, 'c-deep', 'deep-turn', 'deep');
  root(records, `${ROOT}-sibling`, 'sibling', 'sibling-turn');
  owner(records, 'sibling-q', 'r1', 'sibling-turn', `${ROOT}-sibling`);
  call(records, 'z-sibling', 'sibling-turn');
  const scope = { requestId: 'r1', investigationRef: ROOT };
  const nestedRoot = `${ROOT}-not-a-root`;
  root(records, nestedRoot, 'nested', 'nested-turn');
  records.set(nestedRoot, { ...records.get(nestedRoot) as object, parent: { conversationKey: ROOT, conversationId: 'root', turnId: 'root-turn' } });
  assert.deepEqual(toolFacts(records, 5, { scope }).items.map(item => item.callRef), ['a-root', 'b-kid', 'c-deep']);
  for (const investigationRef of ['conversation', CHILD, 'scan', 'root', 'kid', nestedRoot]) {
    assert.throws(() => toolFacts(records, 5, { scope: { requestId: 'r1', investigationRef } }), error('investigation-forbidden', 403));
  }
  for (const entry of selectFactCalls(records, scope)) assert.equal(entry.call, records.get(`call:${entry.call.callRef}`));
});

test('loop rounds use distinct actual root keys even when their local keys match', () => {
  const records = program();
  records.set('session', { kind: 'loop' });
  records.delete(ROOT);
  const first = 'conversation:investigation:r1:scan';
  const second = 'conversation:investigation:r2:scan';
  root(records, first, 'round1', 'round1-turn');
  owner(records, 'q1', 'r1', 'round1-turn', first);
  call(records, 'a-round1', 'round1-turn');
  input(records, 'r2');
  root(records, second, 'round2', 'round2-turn', 'r2');
  owner(records, 'q2', 'r2', 'round2-turn', second);
  call(records, 'b-round2', 'round2-turn', 'r2');
  assert.deepEqual(toolFacts(records, 6, { scope: { requestId: 'r1', investigationRef: first } }).items.map(item => item.callRef), ['a-round1']);
  assert.deepEqual(toolFacts(records, 6, { scope: { requestId: 'r2', investigationRef: second } }).items.map(item => item.callRef), ['b-round2']);
  assert.throws(() => toolFacts(records, 6, { scope: { requestId: 'r1', investigationRef: second } }), error('investigation-forbidden', 403));
});

test('valid zero-call scopes return an explicit terminal empty page', () => {
  assert.deepEqual(toolFacts(interactive(), 4, { scope: mainScope }), { untilCommit: 4, items: [], nextCursor: null });
  const records = program();
  records.delete('request:q1');
  assert.deepEqual(toolFacts(records, 4, { scope: { requestId: 'r1', investigationRef: ROOT } }), { untilCommit: 4, items: [], nextCursor: null });
});

test('scope shape, paging range and unreachable targets have distinct errors', () => {
  const records = interactive();
  const badScopes: unknown[] = [undefined, null, [], {}, { requestId: 'r1' }, { conversationId: 'main' },
    { requestId: 'r1', conversationId: 'main', investigationRef: ROOT }, { requestId: '', conversationId: 'main' },
    { requestId: 'r1', conversationId: '' }, { requestId: 2, conversationId: 'main' }, { requestId: 'r1', conversationId: null },
    { requestId: 'r1', conversationId: 'main', extra: true }, { requestId: 'r1', conversationId: 'main', investigationRef: undefined },
    { ...mainScope, [Symbol('extra')]: true }, Object.assign(Object.create({ extra: true }) as object, mainScope)];
  for (const scope of badScopes) {
    assert.throws(() => toolFacts(records, 1, { scope } as ToolFactOptions), error('invalid-fact-scope', 400));
  }
  for (const range of [{ cursor: -1 }, { cursor: 1.5 }, { cursor: Number.MAX_SAFE_INTEGER + 1 }, { cursor: null },
    { limit: 0 }, { limit: 101 }, { limit: NaN }, { limit: '1' }, { limit: null }, { forceRefs: 1 }]) {
    assert.throws(() => toolFacts(records, 1, { scope: mainScope, ...range } as ToolFactOptions), error('invalid-fact-range', 400));
  }
  for (const scope of [{ requestId: 'missing', conversationId: 'main' }, { requestId: 'r1', conversationId: 'unknown' }, { requestId: 'r1', investigationRef: ROOT }]) {
    assert.throws(() => toolFacts(records, 1, { scope }), error('investigation-forbidden', 403));
  }
  const generation = new Map(records);
  generation.set('session', { kind: 'generation' });
  assert.throws(() => toolFacts(generation, 1, { scope: mainScope }), error('investigation-forbidden', 403));
});

test('all statuses respect declaration pairing, actual dispatch and unknown closing codes', () => {
  const records = interactive();
  const cases = [
    ['a-paired', { status: 'succeeded', evidence: { value: 1 } }, 'completed'], ['b-evidence-only', { status: 'succeeded', evidence: { value: 1 } }, 'unknown'],
    ['c-undeployed', { status: 'running', dispatchStarted: false }, 'not-executed'],
    ['d-live', { status: 'running', dispatchStarted: true }, 'running'], ['e-lost', { status: 'running' }, 'unknown'],
    ['f-result', { status: 'failed', error: { code: 'result-unknown' } }, 'unknown'], ['g-stop', { status: 'failed', error: { code: 'stop-unknown' } }, 'unknown'],
    ['h-cancel', { status: 'failed', error: { code: 'cancelled' } }, 'cancelled'], ['i-failed', { status: 'failed', error: { code: 'tool-error' } }, 'failed'],
    ['j-skipped', { status: 'not-executed', evidence: { value: 1 } }, 'not-executed'], ['k-error-receipt', { status: 'succeeded' }, 'unknown'],
  ] as const;
  for (const [ref, extra] of cases) call(records, ref, 't1', 'r1', extra);
  pair(records, 'a-paired', 't1');
  pair(records, 'k-error-receipt', 't1', 'main', 4, true);
  const page = toolFacts(records, 5, { scope: mainScope, runtime: { activeToolCalls: ['c-undeployed', 'd-live', 'a-paired', 'i-failed'] } });
  assert.deepEqual(page.items.map(item => [item.callRef, item.status]), cases.map(([ref, , status]) => [ref, status]));
  assert.equal(page.items.find(item => item.callRef === 'f-result')?.code, 'result-unknown');
  assert.equal(page.items.find(item => item.callRef === 'h-cancel')?.code, 'cancelled');
  for (const activeToolCalls of ['c1', [4], ['']]) {
    assert.throws(() => toolFacts(records, 5, { scope: mainScope, runtime: { activeToolCalls } } as ToolFactOptions), error('invalid-input', 400));
  }
});

test('a receipt without an assistant declaration cannot complete a succeeded record', () => {
  const records = interactive();
  call(records, 'c1', 't1');
  pair(records, 'c1', 't1');
  records.delete('message:2');
  assert.equal(toolFacts(records, 1, { scope: mainScope }).items[0].status, 'unknown');
});

test('mismatched or duplicate declaration/receipt identities are corrupt', () => {
  for (const [id, patch] of [
    ['message:2', { turnId: 'foreign' }], ['message:3', { turnId: 'foreign' }], ['message:3', { name: 'foreign' }],
    ['message:2', { toolCalls: [{ callRef: 'c1', id: 'p', name: 'foreign', arguments: '{}' }] }],
    ['message:3', { callRef: 'foreign' }], ['message:3', { isError: undefined }],
  ] as const) {
    const records = interactive();
    call(records, 'c1', 't1'); pair(records, 'c1', 't1');
    records.set(id, { ...records.get(id) as object, ...patch });
    assert.throws(() => toolFacts(records, 1, { scope: mainScope }), error('corrupt-session', 503));
  }
  for (const role of ['assistant', 'tool']) {
    const records = interactive(); call(records, 'c1', 't1'); pair(records, 'c1', 't1');
    const original = records.get(role === 'assistant' ? 'message:2' : 'message:3');
    records.set('message:4', { ...original as object, index: 4 });
    assert.throws(() => toolFacts(records, 1, { scope: mainScope }), error('corrupt-session', 503));
  }
  const wrongNamespace = interactive(); call(wrongNamespace, 'c1', 't1'); pair(wrongNamespace, 'c1', 't1', 'foreign');
  assert.throws(() => toolFacts(wrongNamespace, 1, { scope: mainScope }), error('corrupt-session', 503));
});

test('UTF-8 callRef ordering and offset pages are stable across insertion order', () => {
  const records = interactive();
  const refs = ['𐀀', '\uE000', 'z', 'é', 'a'];
  for (const ref of refs) call(records, ref, 't1');
  const expected = [...refs].sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  const first = toolFacts(records, 7, { scope: mainScope, limit: 2 });
  const second = toolFacts(records, 7, { scope: mainScope, cursor: first.nextCursor!, limit: 2 });
  const third = toolFacts(records, 7, { scope: mainScope, cursor: second.nextCursor!, limit: 2 });
  assert.deepEqual([...first.items, ...second.items, ...third.items].map(item => item.callRef), expected);
  assert.equal(third.nextCursor, null);
  assert.deepEqual(toolFacts(records, 7, { scope: mainScope, cursor: Number.MAX_SAFE_INTEGER }).items, []);
});

function reference(callRef: string, field: 'arguments' | 'evidence', value: unknown) {
  const text = JSON.stringify(value);
  return { callRef, field, bytes: Buffer.byteLength(text), sha256: createHash('sha256').update(text).digest('hex') };
}

test('prepared is inline through 8192 canonical bytes; larger values and forceRefs use exact addresses', () => {
  const records = interactive();
  const boundary = 'a'.repeat(8190);
  const large = '界'.repeat(2731);
  call(records, 'a-boundary', 't1', 'r1', { prepared: boundary });
  call(records, 'b-large', 't1', 'r1', { prepared: large });
  call(records, 'c-null', 't1', 'r1', { prepared: null });
  call(records, 'd-marker', 't1', 'r1', { prepared: { preparedRef: 'b'.repeat(64), bytes: 9999 } });
  const page = toolFacts(records, 3, { scope: mainScope });
  assert.deepEqual(page.items[0].prepared, { value: boundary });
  assert.deepEqual(page.items[1].prepared, { ref: reference('b-large', 'arguments', large) });
  assert.ok(!('prepared' in page.items[2]));
  const forced = toolFacts(records, 3, { scope: mainScope, forceRefs: true });
  assert.deepEqual(forced.items[0].prepared, { ref: reference('a-boundary', 'arguments', boundary) });
  assert.deepEqual(forced.items[3].prepared, { ref: { callRef: 'd-marker', field: 'arguments', bytes: 9999, sha256: 'b'.repeat(64) } });
});

test('inline evidence uses writer JSON ordering/UTF-8 bytes and never exposes the value', () => {
  const records = interactive();
  const value = { z: '界😀', a: [2, 1] };
  call(records, 'c1', 't1', 'r1', { evidence: { value } });
  const item = toolFacts(records, 1, { scope: mainScope }).items[0];
  assert.deepEqual(item.evidence, { ref: reference('c1', 'evidence', value) });
  assert.equal(JSON.stringify(item).includes('界'), false);
  assert.equal(item.status, 'unknown');
});

test('malformed addresses, byte counts and unserializable values are corrupt', () => {
  for (const field of ['prepared', 'evidence']) {
    const refKey = field === 'prepared' ? 'preparedRef' : 'artifactRef';
    for (const marker of [
      { [refKey]: 'wrong', bytes: 20 }, { [refKey]: 'A'.repeat(64), bytes: 20 }, { [refKey]: 'a'.repeat(64) },
      { [refKey]: 'a'.repeat(64), bytes: -1 }, { [refKey]: 'a'.repeat(64), bytes: 1.1 },
      { [refKey]: 'a'.repeat(64), bytes: Number.MAX_SAFE_INTEGER + 1 }, { [refKey]: 'a'.repeat(64), bytes: 20, extra: true },
    ]) {
      const records = interactive(); call(records, 'c1', 't1', 'r1', { [field]: marker });
      assert.throws(() => toolFacts(records, 1, { scope: mainScope }), error('corrupt-session', 503));
    }
    const cyclic: Record<string, unknown> = {}; cyclic.self = cyclic;
    for (const value of [1n, cyclic]) {
      const records = interactive(); call(records, 'c1', 't1', 'r1', { [field]: field === 'evidence' ? { value } : value });
      assert.throws(() => toolFacts(records, 1, { scope: mainScope }), error('corrupt-session', 503));
    }
  }
});

test('damaged frozen owners and historical parent identities cannot be relabelled', () => {
  const records = program();
  root(records, ROOT, 'old', 'old-turn');
  owner(records, 'old-q', 'r1', 'old-turn', ROOT);
  call(records, 'old-call', 'old-turn');
  child(records, CHILD, 'kid', 'kid-turn', ROOT, 'wrong-old-cid', 'old-turn');
  root(records, ROOT, 'new', 'new-turn');
  owner(records, 'q1', 'r1', 'new-turn', ROOT);
  assert.throws(() => toolFacts(records, 1, { scope: { requestId: 'r1', investigationRef: ROOT } }), error('corrupt-session', 503));
  const wrongOwner = interactive(); call(wrongOwner, 'c1', 't1', 'foreign');
  assert.throws(() => toolFacts(wrongOwner, 1, { scope: mainScope }), error('corrupt-session', 503));
});

test('facts perform no artifact I/O, arguments parsing or input/runtime mutation and return value copies', t => {
  const records = interactive();
  const prepared = { nested: { value: 'kept' } };
  call(records, 'a-inline', 't1', 'r1', { prepared });
  call(records, 'b-artifact', 't1', 'r1', { prepared: { preparedRef: 'a'.repeat(64), bytes: 9000 }, evidence: { artifactRef: 'b'.repeat(64), bytes: 9001 } });
  const before = structuredClone(records);
  const runtime = Object.freeze({ activeToolCalls: Object.freeze(['a-inline']) });
  for (const method of ['readFileSync', 'writeFileSync', 'existsSync', 'mkdirSync'] as const) {
    t.mock.method(fs, method, () => { throw new Error(`unexpected artifact I/O: ${method}`); });
  }
  syncBuiltinESMExports();
  try {
    const page = toolFacts(records, 9, { scope: mainScope, runtime });
    assert.deepEqual(records, before);
    assert.deepEqual(runtime, { activeToolCalls: ['a-inline'] });
    const returned = page.items[0].prepared;
    assert.ok(returned && 'value' in returned);
    (returned.value as typeof prepared).nested.value = 'changed';
    assert.equal(prepared.nested.value, 'kept');
    assert.equal(page.items[1].evidence?.ref.sha256, 'b'.repeat(64));
  } finally {
    t.mock.restoreAll();
    syncBuiltinESMExports();
  }
});

test('unknown investigation is forbidden instead of a successful empty filter', () => {
  const records = program();
  assert.throws(() => toolFacts(records, 5, { scope: { requestId: 'r1', investigationRef: `${ROOT}-missing` } }), error('investigation-forbidden', 403));
});

test('a real investigation belonging to another input is forbidden', () => {
  const records = program();
  input(records, 'r2');
  root(records, `${ROOT}-other`, 'other', 'other-turn', 'r2');
  assert.throws(() => toolFacts(records, 5, { scope: { requestId: 'r1', investigationRef: `${ROOT}-other` } }), error('investigation-forbidden', 403));
});

test('unpaired succeeded evidence never proves completion', () => {
  const records = interactive();
  call(records, 'c1', 't1', 'r1', { evidence: { value: { ok: true } } });
  assert.equal(toolFacts(records, 5, { scope: mainScope }).items[0].status, 'unknown');
});

test('recovery keeps old root calls and old child parent identities', () => {
  const records = program();
  root(records, ROOT, 'old-root', 'old-turn');
  owner(records, 'old-q', 'r1', 'old-turn', ROOT);
  call(records, 'a-old', 'old-turn');
  pair(records, 'a-old', 'old-turn', 'old-root');
  child(records, CHILD, 'kid', 'kid-turn', ROOT, 'old-root', 'old-turn');
  owner(records, 'kid-q', 'r1', 'kid-turn', CHILD);
  call(records, 'b-kid', 'kid-turn');
  pair(records, 'b-kid', 'kid-turn', 'kid');
  root(records, ROOT, 'new-root', 'new-turn');
  owner(records, 'new-q', 'r1', 'new-turn', ROOT);
  call(records, 'c-new', 'new-turn');
  pair(records, 'c-new', 'new-turn', 'new-root');
  const page = toolFacts(records, 8, { scope: { requestId: 'r1', investigationRef: ROOT } });
  assert.deepEqual(page.items.map(item => [item.callRef, item.conversationId, item.investigationRef]), [
    ['a-old', 'old-root', ROOT], ['b-kid', 'kid', ROOT], ['c-new', 'new-root', ROOT],
  ]);
});
