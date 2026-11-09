/** Lazy tool metadata: original identity, conservative pairs and no body reads.

    The scenarios use the writer's real record shapes for all four channels and
    the original recovery/parent identities. They assert the fixed eleven fields,
    exact `remaining`, original order and that a caller reaching an event — not
    the snapshot — is what interprets it. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { toolEventCursor } from '../src/core/surface/toolEvents.js';
import type { ToolEvent } from '../src/core/surface/toolEvents.js';
import { ServiceError } from '../src/errors/serviceError.js';

type Entry = readonly [string, unknown];
const NOW = '2026-03-01T00:00:00+00:00';
const LATER = '2026-03-01T00:00:02+00:00';
const ROOT = 'conversation:investigation:scan';
const OLD_ROOT = 'conversation:investigation:r1:scan';
const NEW_ROOT = 'conversation:investigation:r2:scan';
const CHILD = 'conversation:child:t-root:kid';
const MARKER = `{"argumentsRef":"${'a'.repeat(64)}","bytes":3}`;

const digest = (text: string): string => createHash('sha256').update(text, 'utf8').digest('hex');
const session = (kind = 'interactive'): Entry => ['session', { sessionId: 's1', channel: 'ch', kind }];
const main: Entry = ['conversation', { conversationId: 'main', kind: 'interactive', createdAt: NOW }];
const input = (id: string, status = 'included', turnId: string | undefined = 't1', extra: object = {}): Entry =>
  [`input:${id}`, { requestId: id, status, ...(status === 'included' && turnId !== undefined ? { turnId } : {}), ...extra }];
const turn = (id = 't1', requestId = 'r1', status = 'running', extra: object = {}): Entry =>
  [`turn:${id}`, { turnId: id, requestId, status, startedAt: NOW,
    ...(status === 'completed' ? { output: 'private output' } : {}),
    ...(['failed', 'blocked'].includes(status) ? { code: 'authorization-unavailable' } : {}), ...extra }];
const request = (ref = 'q1', submissionId = 'r1', turnId: string | null = 't1', conversationKey: string | null = 'conversation', extra: object = {}): Entry =>
  [`request:${ref}`, { model: 'p/m', wireModel: 'm', origin: 'interactive-turn', purpose: 'answer',
    owner: { submissionId, ...(turnId === null ? {} : { turnId, conversationKey }) },
    messages: [{ content: 'private prompt' }], frozenAt: NOW, ...extra }];
const call = (ref = 'c1', name = 'lookup', extra: object = {}): Entry =>
  [`call:${ref}`, { callRef: ref, name, status: 'running', turnId: 't1', requestId: 'r1',
    rawArguments: '{"q":"x"}', prepared: null, ...extra }];
const declared = (index: number, ref = 'c1', name = 'lookup', turnId = 't1', prefix = 'message:'): Entry =>
  [`${prefix}${index}`, { index, role: 'assistant', turnId, requestId: 'r1', content: '',
    toolCalls: [{ callRef: ref, name }] }];
const receipt = (index: number, ref = 'c1', name = 'lookup', isError = false, turnId = 't1', prefix = 'message:'): Entry =>
  [`${prefix}${index}`, { index, role: 'tool', turnId, requestId: 'r1', callRef: ref, name, isError, content: 'bounded text' }];
const user = (index: number, turnId: string, requestId: string, cid = ''): Entry =>
  [`message:${cid === '' ? '' : `${cid}:`}${index}`, { index, role: 'user', turnId, requestId, content: 'private material' }];
const root = (key = ROOT, conversationId = 'root', turnId = 't-root'): Entry =>
  [key, { key, conversationId, turnId, configuration: 'scan' }];
const checkpoint = (conversationKey = ROOT): Entry =>
  ['workflow', { state: {}, saved: {}, requests: {}, revision: 0,
    investigations: { scan: { conversationKey, status: 'active' } } }];
const child = (extra: object = {}): Entry => [CHILD, { key: CHILD, conversationId: 'kid', turnId: 't-child', requestId: 'r1',
  target: 'scan', generation: 1, status: 'working', delegationKey: 'kid', material: 'private child',
  parent: { conversationKey: ROOT, conversationId: 'root', turnId: 't-root' }, ...extra }];

const records = (...entries: Entry[]): Map<string, unknown> => new Map(entries);
const interactive = (...extra: Entry[]): Map<string, unknown> => records(session(), main, input('r1'), turn(), request(), ...extra);
const workflow = (...extra: Entry[]): Map<string, unknown> => records(session('workflow'), input('r1', 'accepted', undefined),
  root(), user(1, 't-root', 'r1', 'root'), checkpoint(), request('q-root', 'r1', 't-root', ROOT), ...extra);
const code = (expected: string, status: number) => (error: unknown): boolean =>
  error instanceof ServiceError && error.code === expected && error.status === status;
const drain = (cursor: Iterable<ToolEvent>): ToolEvent[] => [...cursor];

test('interactive main delivers exactly eleven fields with the original identity', () => {
  const data = interactive(call('c1', 'lookup', { status: 'succeeded', evidence: { value: { ok: true } },
    startedAt: NOW, finishedAt: LATER }), declared(2), receipt(3));
  const cursor = toolEventCursor(data, 9);
  assert.equal(cursor.remaining, 1);
  const event = cursor.next();
  assert.equal(event.done, false);
  assert.deepEqual(event.value, { type: 'tool', sessionId: 's1', commitSeq: 9, conversationId: 'main', turnId: 't1',
    callRef: 'c1', name: 'lookup', status: 'completed', startedAt: NOW, finishedAt: LATER, argsDigest: digest('{"q":"x"}') });
  assert.equal(Object.keys(event.value as object).length, 11);
  assert.equal(cursor.remaining, 0);
  assert.deepEqual(cursor.next(), { done: true, value: undefined });
});

test('workflow roots and frozen children keep their real conversations', () => {
  const data = workflow(
    child(),
    request('q-kid', 'r1', 't-child', CHILD),
    call('c-root', 'scan', { turnId: 't-root', requestId: 'r1', status: 'succeeded', evidence: { value: 1 } }),
    call('c-kid', 'lookup', { turnId: 't-child', requestId: 'r1', status: 'succeeded', evidence: { value: 2 } }),
    declared(2, 'c-root', 'scan', 't-root', 'message:root:'), receipt(3, 'c-root', 'scan', false, 't-root', 'message:root:'),
    declared(2, 'c-kid', 'lookup', 't-child', 'message:kid:'), receipt(3, 'c-kid', 'lookup', false, 't-child', 'message:kid:'));
  const events = drain(toolEventCursor(data, 4));
  assert.deepEqual(events.map(event => [event.callRef, event.conversationId, event.turnId, event.status]),
    [['c-root', 'root', 't-root', 'completed'], ['c-kid', 'kid', 't-child', 'completed']]);
  assert.equal(events[0].argsDigest, digest('{"q":"x"}'));
});

test('loop delivers only the active round of the activity stream', () => {
  const data = records(session('loop'),
    input('r1', 'completed', undefined, { round: 1 }), input('r2', 'included', 't2', { round: 2 }),
    root(OLD_ROOT, 'old', 't1'), user(1, 't1', 'r1', 'old'),
    root(NEW_ROOT, 'new', 't2'), user(1, 't2', 'r2', 'new'), turn('t2', 'r2'),
    checkpoint(NEW_ROOT), ['loop', { active: 'r2', rounds: 2 }],
    request('q-old', 'r1', 't1', OLD_ROOT), request('q-new', 'r2', 't2', NEW_ROOT),
    call('c-old', 'scan', { turnId: 't1', requestId: 'r1' }), call('c-new', 'scan', { turnId: 't2', requestId: 'r2' }));
  const events = drain(toolEventCursor(data, 5));
  assert.deepEqual(events.map(event => [event.callRef, event.conversationId]), [['c-new', 'new']]);
  assert.throws(() => toolEventCursor(data, 5, { conversationId: 'old' }), code('conversation-not-found', 404));
  const listed = toolEventCursor(data, 5, { callRefs: ['c-old', 'c-new'] });
  assert.equal(listed.remaining, 1);
  assert.equal(listed.next().value?.callRef, 'c-new');
});

test('a direct sample exposes no conversation and no events', () => {
  const data = records(session('generation'), input('r1', 'accepted', undefined),
    request('q1', 'r1', null, null, { origin: 'generation' }));
  const cursor = toolEventCursor(data, 2);
  assert.equal(cursor.remaining, 0);
  assert.deepEqual(cursor.next(), { done: true, value: undefined });
  assert.deepEqual([...cursor], []);
});

test('first insertion and supplied refs keep their own order, existing only', () => {
  const data = interactive(call('z'), call('a'), call('m'));
  assert.deepEqual(drain(toolEventCursor(data, 1)).map(event => event.callRef), ['z', 'a', 'm']);
  assert.deepEqual(drain(toolEventCursor(data, 1, { callRefs: ['a', 'm', 'a', 'gone', 'z'] })).map(event => event.callRef),
    ['a', 'm', 'z']);
});

test('conversation scope narrows real ids and an empty scope is invalid', () => {
  const data = workflow(child(), request('q-kid', 'r1', 't-child', CHILD),
    call('c-root', 'scan', { turnId: 't-root', requestId: 'r1' }), call('c-kid', 'lookup', { turnId: 't-child', requestId: 'r1' }));
  assert.deepEqual(drain(toolEventCursor(data, 1, { conversationId: 'kid' })).map(event => event.callRef), ['c-kid']);
  for (const value of ['', 3, null]) {
    assert.throws(() => toolEventCursor(data, 1, { conversationId: value as string }), code('invalid-activity-scope', 400));
  }
  for (const value of ['missing', ROOT, 'root:1']) {
    assert.throws(() => toolEventCursor(data, 1, { conversationId: value }), code('conversation-not-found', 404));
  }
});

test('option shapes are rejected before any call is interpreted', () => {
  const data = interactive(call('c1'));
  for (const callRefs of ['c1', [''], [3], [null]] as unknown[]) {
    assert.throws(() => toolEventCursor(data, 1, { callRefs: callRefs as string[] }), code('invalid-input', 400));
  }
  assert.throws(() => toolEventCursor(data, 1, null as never), code('invalid-activity-scope', 400));
  assert.throws(() => toolEventCursor(data, 1, { runtime: { activeToolCalls: 'c1' } as never }), code('invalid-input', 400));
});

test('status reuses dispatch activity and the saved terminal code', () => {
  const data = records(session(), main, input('r1'), turn(), request(),
    call('c-live'), call('c-idle'), call('c-wait', 'wait', { dispatchStarted: false }),
    call('c-stop', 'stop', { status: 'failed', error: { code: 'cancelled' } }),
    call('c-lost', 'lost', { status: 'failed', error: { code: 'result-unknown' } }),
    call('c-unknown', 'unknown', { status: 'failed', error: { code: 'stop-unknown' } }),
    call('c-failed', 'failed', { status: 'failed', error: { code: 'invalid-arguments' } }),
    call('c-never', 'never', { status: 'not-executed' }),
    call('c-bad', 'bad', { status: 'completed' }));
  const statuses: [string, string][] = [];
  const cursor = toolEventCursor(data, 1, { runtime: { activeToolCalls: ['c-live'] } });
  while (cursor.remaining > 1) {
    const event = cursor.next().value as ToolEvent;
    statuses.push([event.callRef, event.status]);
  }
  assert.deepEqual(statuses, [['c-live', 'running'], ['c-idle', 'unknown'], ['c-wait', 'not-executed'],
    ['c-stop', 'cancelled'], ['c-lost', 'unknown'], ['c-unknown', 'unknown'], ['c-failed', 'failed'],
    ['c-never', 'not-executed']]);
  assert.throws(() => cursor.next(), code('corrupt-session', 503));
  assert.throws(() => drain(toolEventCursor(data, 1)), code('corrupt-session', 503));
});

test('success needs its own declaration, a later successful receipt and legal evidence', () => {
  const base = (extra: object): Entry => call('c1', 'lookup', { status: 'succeeded', ...extra });
  for (const removed of [['declared', 'receipt'], ['receipt'], ['declared']]) {
    const data = interactive(...(removed.includes('declared') ? [] : [declared(2)]),
      ...(removed.includes('receipt') ? [] : [receipt(3)]), base({ evidence: { value: null } }));
    assert.equal(drain(toolEventCursor(data, 1))[0].status, 'unknown');
  }
  const errored = interactive(base({ evidence: { value: null } }), declared(2), receipt(3, 'c1', 'lookup', true));
  assert.equal(drain(toolEventCursor(errored, 1))[0].status, 'unknown');
  for (const extra of [{}, { evidence: null }]) {
    assert.equal(drain(toolEventCursor(interactive(base(extra), declared(2), receipt(3)), 1))[0].status, 'unknown');
  }
  for (const value of [null, false, 0, '', [], {}, 'text']) {
    const data = interactive(base({ evidence: { value } }), declared(2), receipt(3));
    assert.equal(drain(toolEventCursor(data, 1))[0].status, 'completed');
  }
  for (const evidence of [false, [], {}, { value: 1, extra: true }, { artifactRef: 'bad', bytes: 0 }]) {
    assert.throws(() => drain(toolEventCursor(interactive(base({ evidence }), declared(2), receipt(3)), 1)),
      code('corrupt-session', 503));
  }
  const renamed = interactive(base({ evidence: { value: null } }), declared(2, 'c1', 'other'), receipt(3));
  assert.throws(() => drain(toolEventCursor(renamed, 1)), code('corrupt-session', 503));
  // A receipt that is physically earlier than its declaration stays an isolated
  // receipt: the original pair is never assembled backwards into success.
  const early = interactive(base({ evidence: { value: null } }), declared(3), receipt(2));
  assert.equal(drain(toolEventCursor(early, 1))[0].status, 'unknown');
});

test('a later damaged event is reported when it is reached, not earlier', () => {
  const body = (): Record<string, unknown> => ({ get secret(): never { throw new Error('body read'); } });
  const data = interactive(
    call('first', 'read', { status: 'running', rawArguments: '{}' }),
    call('second', 'read', { status: 'succeeded', startedAt: 'the day before', finishedAt: null,
      evidence: { value: body() }, prepared: body() }));
  const cursor = toolEventCursor(data, 1);
  assert.equal(cursor.remaining, 2);
  const first = cursor.next();
  assert.equal(first.done, false);
  assert.equal(first.value?.callRef, 'first');
  assert.equal(first.value?.status, 'unknown');
  assert.equal(cursor.remaining, 1);
  assert.throws(() => cursor.next(), code('corrupt-session', 503));
  assert.equal(cursor.remaining, 1);
});

test('a saved digest or the saved raw text alone addresses the arguments', () => {
  const saved = 'b'.repeat(64);
  const data = interactive(
    call('c-saved', 'a', { argsDigest: saved, rawArguments: '{"q":"ignored"}' }),
    call('c-raw', 'b', { rawArguments: '{"q":"中文🙂"}' }),
    call('c-marker', 'c', { rawArguments: MARKER }),
    call('c-near', 'd', { rawArguments: MARKER.replace('"bytes":3', '"bytes":03') }),
    call('c-null', 'e', { rawArguments: null }),
    call('c-missing', 'f', { rawArguments: undefined }));
  const digests = drain(toolEventCursor(data, 1)).map(event => [event.callRef, event.argsDigest]);
  assert.deepEqual(digests, [['c-saved', saved], ['c-raw', digest('{"q":"中文🙂"}')],
    ['c-marker', null], ['c-near', digest(MARKER.replace('"bytes":3', '"bytes":03'))],
    ['c-null', null], ['c-missing', null]]);
  for (const argsDigest of ['B'.repeat(64), 'b'.repeat(63), '', null, 7]) {
    assert.throws(() => drain(toolEventCursor(interactive(call('c1', 'lookup', { argsDigest })), 1)),
      code('corrupt-session', 503));
  }
  const lone = interactive(call('c1', 'lookup', { rawArguments: '{"q":"\uD800"}' }));
  assert.throws(() => drain(toolEventCursor(lone, 1)), code('corrupt-session', 503));
});

test('saved instants are echoed strictly and never taken from a clock', () => {
  const data = interactive(
    call('c-zulu', 'a', { startedAt: LATER, finishedAt: '2026-03-01T00:00:02.500Z' }),
    call('c-null', 'b', { startedAt: null, finishedAt: null }),
    call('c-absent', 'c', { startedAt: undefined, finishedAt: undefined }));
  const times = drain(toolEventCursor(data, 1)).map(event => [event.callRef, event.startedAt, event.finishedAt]);
  assert.deepEqual(times, [['c-zulu', LATER, '2026-03-01T00:00:02.500Z'],
    ['c-null', null, null], ['c-absent', null, null]]);
  for (const startedAt of ['2026-03-01', 'tomorrow', 5, {}]) {
    assert.throws(() => drain(toolEventCursor(interactive(call('c1', 'lookup', { startedAt })), 1)),
      code('corrupt-session', 503));
  }
});

test('scope filters never hide a damaged identity', () => {
  const orphan = ['call:c-orphan', { callRef: 'c-orphan', name: 'x', rawArguments: '{}', status: 'running',
    turnId: 't-gone', requestId: 'r1' }];
  assert.throws(() => drain(toolEventCursor(interactive(...[orphan] as unknown as Entry[]), 1)),
    code('corrupt-session', 503));
  assert.throws(() => drain(toolEventCursor(interactive(...[orphan] as unknown as Entry[]), 1, { conversationId: 'main' })),
    code('corrupt-session', 503));
  const foreign = call('c1', 'lookup', { requestId: 'r2' });
  assert.throws(() => drain(toolEventCursor(interactive(foreign), 1)), code('corrupt-session', 503));
  const unbound = records(session(), main, input('r1'), turn(), request(), ['call:c1', { callRef: 'c1', name: 'x',
    rawArguments: '{}', status: 'running', turnId: 't1' }]);
  assert.throws(() => drain(toolEventCursor(unbound, 1)), code('corrupt-session', 503));
  const brokenInput = records(session(), main, input('r1', 'included', 't9'), turn());
  assert.throws(() => toolEventCursor(brokenInput, 1), code('corrupt-session', 503));
});

test('each delivery is independent and remaining is exact throughout', () => {
  const data = interactive(call('c1'), call('c2'));
  const before = structuredClone(data);
  const active = toolEventCursor(data, 3, { runtime: { activeToolCalls: ['c1', 'c2'] } });
  const idle = toolEventCursor(data, 3);
  const first = active.next().value as ToolEvent;
  first.name = 'changed';
  first.status = 'failed';
  assert.equal(active.remaining, 1);
  assert.deepEqual(active.next().value, { type: 'tool', sessionId: 's1', commitSeq: 3, conversationId: 'main',
    turnId: 't1', callRef: 'c2', name: 'lookup', status: 'running', startedAt: null, finishedAt: null,
    argsDigest: digest('{"q":"x"}') });
  assert.equal(idle.remaining, 2);
  assert.equal(idle.next().value?.status, 'unknown');
  assert.deepEqual(data, before);
  const scoped = toolEventCursor(data, 3, { conversationId: 'main', callRefs: [] });
  assert.equal(scoped.remaining, 0);
  assert.deepEqual(scoped.next(), { done: true, value: undefined });
});
