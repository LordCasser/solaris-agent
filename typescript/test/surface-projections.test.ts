/** F11-1 surface projections: activity, tool facts and usage over one snapshot.

    The layer under test is pure, so most cases build a committed records
    snapshot by hand and call the projection directly — no session, journal or
    authorization takes part. The last cases run a real session and project its
    live journal records, which is what proves the readers against record shapes
    the writers actually commit.

    The scenarios mirror `python/tests/test_surface_projections.py`; two record
    facts of this repository differ (a frozen request carries neither an
    execution owner nor a purpose, and an attempt is keyed by its request
    reference alone), so those cases assert what the local records support and
    the field-parity case pins the shared vocabulary. */
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { sessionActivity } from '../src/core/surface/activity.js';
import { DEFAULT_LIMIT, MAX_LIMIT, toolFacts } from '../src/core/surface/facts.js';
import { usageView } from '../src/core/surface/usage.js';
import { defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { FakeProtocol, makeServer, makeToolsServer, PRINCIPAL, ScriptedProtocol } from './fakes.js';

type Records = Map<string, unknown>;
type Entry = readonly [string, unknown];

const NOW = '2026-01-01T00:00:00+00:00';
const METRICS = ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'] as const;

// ----------------------------------------------------------------- (fixtures)

function snapshot(...entries: readonly Entry[]): Records {
  return new Map(entries);
}

const SESSION: Entry = ['session', { sessionId: 's1', channel: 'ch', kind: 'interactive', owner: { id: 'u1' }, createdAt: NOW }];
const MAIN: Entry = ['conversation', { conversationId: 'main', kind: 'interactive', createdAt: NOW }];

/** One committed input record; an interactive one carries its delivery instead of a stage.

    An `included` input is bound to a turn and carries its `turnId`; a queued or
    discarded one is not bound yet and carries none. */
function inputRecord(requestId: string, status: string, turnId?: string): Entry {
  const value: Record<string, unknown> = { requestId, content: 'task', status, acceptedAt: NOW };
  if (turnId !== undefined) value.turnId = turnId;
  return [`input:${requestId}`, value];
}

/** One committed turn record, keyed by its own turn id. */
function turnRecord(turnId: string, requestId: string, status: string): Entry {
  const settled = status === 'failed' || status === 'blocked' ? { code: 'authorization-unavailable' } : {};
  return [`turn:${turnId}`, { turnId, requestId, status, startedAt: NOW, ...settled }];
}

/** One frozen request; the attempt record beside it is keyed by its reference.

    Every request carries its execution attribution: the origin says which
    execution class sampled it, the purpose which role, the owner which
    business input. Grouping and scope resolution read these frozen facts. */
function requestRecord(requestRef: string, extra: Record<string, unknown> = {}): Entry {
  return [`request:${requestRef}`, {
    model: 'a/x', wireModel: 'x', maxOutputTokens: 256, origin: 'generation', purpose: 'answer',
    owner: { submissionId: requestRef }, messages: [], frozenAt: NOW, ...extra,
  }];
}

/** One committed attempt of one request. */
function attemptRecord(requestRef: string, extra: Record<string, unknown> = {}): Entry {
  return [`attempt:${requestRef}`, { number: 1, status: 'pending', startedAt: NOW, ...extra }];
}

/** One committed tool call. */
function callRecord(callRef: string, extra: Record<string, unknown> = {}): Entry {
  return [`call:${callRef}`, { callRef, name: 'look', rawArguments: '{}', prepared: {}, status: 'succeeded', turnId: 't1', requestId: 'r1', ...extra }];
}

/** One committed investigation or child conversation, addressed by its journal key. */
function conversationRecord(key: string, conversationId: string, turnId: string): Entry {
  return [key, { conversationId, key, turnId }];
}

const INVESTIGATION = 'conversation:investigation:scan';
const CHILD = 'conversation:child:t9:kid';

function invalid(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'invalid-input' && error.status === 400;
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

/** Assert one call is refused with the public invalid-input code and status. */
function assertInvalid(call: () => unknown): void {
  assert.throws(call, invalid);
}

/** Assert one call reports a damaged snapshot. */
function assertCorrupt(call: () => unknown): void {
  assert.throws(call, corrupt);
}

/** Run one projection and prove it left the snapshot (and the runtime) untouched. */
function unchanged<T>(records: Records, project: () => T, runtime?: unknown): T {
  const before = structuredClone(records);
  const runtimeBefore = structuredClone(runtime);
  const view = project();
  assert.deepEqual(records, before);
  if (runtime !== undefined) assert.deepEqual(runtime, runtimeBefore);
  return view;
}

// ----------------------------------------------------------------- (activity)

test('activity projects every committed input stage from the snapshot', () => {
  const records = snapshot(
    SESSION,
    inputRecord('r1', 'accepted'),
    inputRecord('r2', 'blocked'),
    inputRecord('r3', 'completed'),
    inputRecord('r4', 'failed'),
    inputRecord('r5', 'cancelled'),
    inputRecord('r6', 'queued'),
    inputRecord('r7', 'discarded'),
    inputRecord('r8', 'included', 't8'),
    turnRecord('t8', 'r8', 'running'),
    inputRecord('r9', 'included', 't9'),
    turnRecord('t9', 'r9', 'blocked'),
  );
  const view = sessionActivity(records, 7);
  assert.equal(view.sessionId, 's1');
  assert.equal(view.commitSeq, 7);
  assert.deepEqual(view.inputs, [
    { requestId: 'r1', status: 'accepted' },
    { requestId: 'r2', status: 'blocked' },
    { requestId: 'r3', status: 'completed' },
    { requestId: 'r4', status: 'failed' },
    { requestId: 'r5', status: 'cancelled' },
    { requestId: 'r6', status: 'queued' },
    { requestId: 'r7', status: 'discarded' },
    { requestId: 'r8', status: 'accepted', turnId: 't8' },
    { requestId: 'r9', status: 'blocked', turnId: 't9' },
  ]);
});

test('activity refuses an unknown stage, a mismatched id and a turn-less inclusion', () => {
  assertCorrupt(() => sessionActivity(snapshot(SESSION, inputRecord('r1', 'thinking')), 1));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, ['input:r1', { requestId: 'r2', status: 'accepted' }]), 1));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, inputRecord('r1', 'included', 't1')), 1));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, inputRecord('r1', 'included')), 1));
  assertCorrupt(() => sessionActivity(snapshot(), 1));
  assertCorrupt(() => sessionActivity(snapshot(['session', { channel: 'ch' }]), 1));
});

test('a frozen request reads as pending, running, unknown, completed or failed', () => {
  const records = snapshot(
    SESSION,
    requestRecord('q1'),
    requestRecord('q2'),
    requestRecord('q3'),
    requestRecord('q4'),
    attemptRecord('q1', { status: 'succeeded' }),
    attemptRecord('q2', { status: 'failed', error: { code: 'deadline' } }),
    attemptRecord('q3', { status: 'pending' }),
  );
  const live = sessionActivity(records, 3, { activeRequests: ['q3'] });
  assert.deepEqual(live.requests, [
    { requestRef: 'q1', status: 'completed' },
    { requestRef: 'q2', status: 'failed' },
    { requestRef: 'q3', status: 'running' },
    { requestRef: 'q4', status: 'pending' },
  ]);
  // The same snapshot after a restart: the orphaned dispatch is unknown, never running.
  assert.equal(sessionActivity(records, 3).requests[2].status, 'unknown');
  assert.deepEqual(sessionActivity(records, 3).partials, []);
});

test('a preview binds its request and attempt while settled or foreign ones drop', () => {
  const records = snapshot(
    SESSION,
    requestRecord('q1'),
    requestRecord('q2'),
    attemptRecord('q1', { status: 'pending' }),
    attemptRecord('q2', { status: 'succeeded' }),
  );
  const runtime = {
    partials: [
      { requestRef: 'q1', attempt: 1, blocks: [{ kind: 'text', text: 'partial' }] },
      { requestRef: 'q1', attempt: 1, conversationId: 'c9', turnId: 't9', blocks: [] },
      { requestRef: 'q2', attempt: 1, blocks: [] },
      { requestRef: 'gone', attempt: 1, blocks: [] },
      { requestRef: 'q1', attempt: 2, blocks: [] },
    ],
  };
  const view = unchanged(records, () => sessionActivity(records, 9, runtime), runtime);
  assert.deepEqual(view.partials, [
    { requestRef: 'q1', attempt: 1, conversationId: null, turnId: null, blocks: [{ kind: 'text', text: 'partial' }] },
    { requestRef: 'q1', attempt: 1, conversationId: 'c9', turnId: 't9', blocks: [] },
  ]);
});

test('a malformed preview or runtime section is refused before delivery', () => {
  const records = snapshot(SESSION, requestRecord('q1'), attemptRecord('q1'));
  for (const partials of [
    [[]],
    [{ requestRef: 'q1', attempt: 0, blocks: [] }],
    [{ requestRef: 'q1', attempt: 1, blocks: 'no' }],
    [{ requestRef: 1, attempt: 1, blocks: [] }],
    [{ requestRef: 'q1', attempt: 1, blocks: [], turnId: 7 }],
  ]) {
    assertInvalid(() => sessionActivity(records, 1, { partials }));
  }
  assertInvalid(() => sessionActivity(records, 1, { partials: 'q1' as unknown as readonly unknown[] }));
  assertInvalid(() => sessionActivity(records, 1, { activeRequests: 'q1' as unknown as readonly string[] }));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, attemptRecord('q9')), 1));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, requestRecord('q1'), attemptRecord('q1', { number: 0 })), 1));
  assertCorrupt(() => sessionActivity(snapshot(SESSION, ['request:q1', 'frozen']), 1));
});

// --------------------------------------------------------------------- (facts)

/** A snapshot whose call `c1` belongs to the interactive main conversation. */
function factsBase(...extra: readonly Entry[]): Records {
  return snapshot(SESSION, MAIN, turnRecord('t1', 'r1', 'running'), requestRecord('q1'), ...extra);
}

test('fact pages continue by offset over the fixed snapshot', () => {
  const records = factsBase(callRecord('c1'), callRecord('c2'), callRecord('c3'));
  const first = toolFacts(records, 5, { limit: 2 });
  assert.deepEqual(first.items.map(item => item.callRef), ['c1', 'c2']);
  assert.equal(first.nextCursor, 2);
  assert.equal(first.untilCommit, 5);
  const second = toolFacts(records, 5, { limit: 2, cursor: first.nextCursor });
  assert.deepEqual(second.items.map(item => item.callRef), ['c3']);
  assert.ok(!('nextCursor' in second));
  const empty = toolFacts(records, 5, { cursor: 9 });
  assert.deepEqual(empty.items, []);
  assert.equal(toolFacts(records, 5).items.length, 3);
  assert.equal(toolFacts(records, 5, { limit: MAX_LIMIT }).items.length, 3);
  assert.equal(DEFAULT_LIMIT, 50);
});

test('a fact carries the public status vocabulary and the closing code', () => {
  const records = factsBase(
    callRecord('c1', { status: 'succeeded' }),
    callRecord('c2', { status: 'failed', error: { code: 'cancelled', message: 'stopped' } }),
    callRecord('c3', { status: 'failed', error: { code: 'tool-error', message: 'boom' } }),
    callRecord('c4', { status: 'not-executed' }),
    callRecord('c5', { status: 'running' }),
    callRecord('c6', { status: 'running' }),
  );
  const items = new Map(toolFacts(records, 5, { runtime: { activeToolCalls: ['c5'] } }).items.map(item => [item.callRef, item]));
  assert.deepEqual(Object.fromEntries([...items].map(([ref, item]) => [ref, item.status])), {
    c1: 'completed',
    c2: 'cancelled',
    c3: 'failed',
    c4: 'not-executed',
    c5: 'running',
    c6: 'unknown',
  });
  assert.equal(items.get('c3')?.code, 'tool-error');
  assert.equal(items.get('c1')?.name, 'look');
  assert.equal(items.get('c1')?.conversationId, 'main');
  assert.equal(items.get('c1')?.turnId, 't1');
  assert.ok(!('code' in (items.get('c1') as object)));
  assertInvalid(() => toolFacts(factsBase(callRecord('c1', { status: 'running' })), 5, { runtime: { activeToolCalls: 'c1' as unknown as readonly string[] } }));
});

test('prepared arguments are published as stored or as one reference', () => {
  const inline = factsBase(callRecord('c1', { prepared: { path: 'a.txt' } }));
  assert.deepEqual(toolFacts(inline, 5).items[0].prepared, { value: { path: 'a.txt' } });
  const marked = factsBase(callRecord('c1', { prepared: { preparedRef: 'b'.repeat(64), bytes: 70_000 } }));
  assert.deepEqual(toolFacts(marked, 5).items[0].prepared, {
    ref: { callRef: 'c1', field: 'arguments', bytes: 70_000, sha256: 'b'.repeat(64) },
  });
  const absent = factsBase(callRecord('c1', { prepared: undefined }));
  assert.ok(!('prepared' in toolFacts(absent, 5).items[0]));
});

test('evidence is a reference and the stored value never rides along', () => {
  const value = { rows: [1, 2, 3] };
  const text = JSON.stringify(value);
  const records = factsBase(callRecord('c1', { evidence: { value } }));
  const item = toolFacts(records, 5).items[0];
  assert.deepEqual(item.evidence, {
    ref: {
      callRef: 'c1',
      field: 'evidence',
      bytes: Buffer.byteLength(text, 'utf8'),
      sha256: createHash('sha256').update(text, 'utf8').digest('hex'),
    },
  });
  assert.equal(JSON.stringify(item).includes('rows'), false);
  const artifact = factsBase(callRecord('c1', { evidence: { artifactRef: 'a'.repeat(64), bytes: 9000 } }));
  assert.deepEqual(toolFacts(artifact, 5).items[0].evidence?.ref.sha256, 'a'.repeat(64));
  assert.equal(toolFacts(artifact, 5).items[0].evidence?.ref.bytes, 9000);
});

test('scope narrows the page and unusable scope keys are refused', () => {
  const records = factsBase(
    callRecord('c1'),
    callRecord('c2', { turnId: 't2' }),
    callRecord('c3', { turnId: 't9', requestId: 'r2' }),
    turnRecord('t2', 'r2', 'running'),
    conversationRecord(INVESTIGATION, 'c9', 't9'),
  );
  assert.deepEqual(toolFacts(records, 5, { scope: { requestId: 'r2' } }).items.map(item => item.callRef), ['c3']);
  assert.deepEqual(toolFacts(records, 5, { scope: { conversationId: 'main' } }).items.map(item => item.callRef), ['c1', 'c2']);
  const scoped = toolFacts(records, 5, { scope: { requestId: 'r2', investigationRef: INVESTIGATION } });
  assert.deepEqual(scoped.items.map(item => item.callRef), ['c3']);
  assert.equal(scoped.items[0].investigationRef, INVESTIGATION);
  assert.equal(scoped.items[0].conversationId, 'c9');
  assert.ok(!('investigationRef' in toolFacts(records, 5, { scope: { requestId: 'r2' } }).items[0]));
  assert.deepEqual(toolFacts(records, 5, { scope: { conversationId: 'nobody' } }).items, []);
  for (const scope of [{ turn: 't2' }, { requestId: '' }, { conversationId: 3 }, { investigationRef: null }]) {
    assertInvalid(() => toolFacts(records, 5, { scope: scope as { requestId?: string } }));
  }
});

test('an investigation and a child conversation resolve their own identity', () => {
  const records = snapshot(
    SESSION,
    conversationRecord(INVESTIGATION, 'c9', 't9'),
    conversationRecord(CHILD, 'c8', 't8'),
    callRecord('c1', { turnId: 't9', requestId: 'r1' }),
    callRecord('c2', { turnId: 't8', requestId: 'r1' }),
  );
  const items = toolFacts(records, 5).items;
  assert.deepEqual(items.map(item => item.conversationId), ['c9', 'c8']);
  assert.deepEqual(toolFacts(records, 5, { scope: { investigationRef: CHILD } }).items.map(item => item.callRef), ['c2']);
  // One turn claimed by two conversations would silently pick an owner.
  assertCorrupt(() => toolFacts(snapshot(
    SESSION,
    conversationRecord(INVESTIGATION, 'c9', 't9'),
    conversationRecord(CHILD, 'c8', 't9'),
    callRecord('c1', { turnId: 't9' }),
  ), 5));
});

test('damaged call records and unusable pagination bounds are refused', () => {
  for (const broken of [
    callRecord('c1', { status: 'maybe' }),
    callRecord('c1', { status: 'failed' }),
    callRecord('c1', { status: 'failed', error: { code: '' } }),
    callRecord('c1', { evidence: { rows: 1 } }),
    callRecord('c1', { evidence: 'rows' }),
    callRecord('c1', { name: '' }),
    callRecord('c1', { turnId: '' }),
    ['call:c1', { callRef: 'c2', name: 'look', rawArguments: '{}', status: 'succeeded', turnId: 't1', requestId: 'r1' }],
  ]) {
    assertCorrupt(() => toolFacts(factsBase(broken as Entry), 5));
  }
  const records = factsBase(callRecord('c1'));
  for (const options of [{ limit: 0 }, { limit: MAX_LIMIT + 1 }, { cursor: -1 }, { cursor: 1.5 }, { cursor: undefined, limit: 1.5 }]) {
    assertInvalid(() => toolFacts(records, 5, options));
  }
});

// --------------------------------------------------------------------- (usage)

/** A snapshot whose request `q1` owns one attempt with the given fields. */
function usageBase(...attempts: readonly Entry[]): Records {
  return snapshot(SESSION, requestRecord('q1'), requestRecord('q2'), ...attempts);
}

test('an empty range reports known zeros, not unknown ones', () => {
  const view = usageView(snapshot(SESSION), 9);
  assert.deepEqual(view.scope, { channel: 'ch', sessionId: 's1' });
  assert.deepEqual(view.snapshot, { commitSeq: 9 });
  assert.deepEqual(view.byModel, []);
  assert.equal(view.totals.attempts, 0);
  assert.equal(view.totals.incompleteAttempts, 0);
  for (const field of METRICS) {
    assert.deepEqual(view.totals.tokens[field], { observed: 0, reportedAttempts: 0, finalAttempts: 0 });
  }
  assert.equal(view.totals.tokens.total, 0);
  assert.deepEqual(view.totals.cache, {
    eligibleAttempts: 0,
    eligibleInputTokens: 0,
    hitTokens: 0,
    hitRate: null,
    attemptCoverage: null,
    inputCoverage: null,
    nonReadInputTokens: 0,
  });
});

test('a range without reports keeps every metric unknown', () => {
  const totals = usageView(usageBase(attemptRecord('q1', { status: 'failed', error: { code: 'deadline' } })), 9).totals;
  assert.equal(totals.attempts, 1);
  assert.equal(totals.incompleteAttempts, 1);
  for (const field of METRICS) {
    assert.deepEqual(totals.tokens[field], { observed: null, reportedAttempts: 0, finalAttempts: 0 });
  }
  assert.equal(totals.tokens.total, null);
  assert.deepEqual(totals.cache, {
    eligibleAttempts: 0,
    eligibleInputTokens: 0,
    hitTokens: 0,
    hitRate: null,
    attemptCoverage: 0,
    inputCoverage: null,
    nonReadInputTokens: null,
  });
});

test('the total carries input and output only, and cache coverage stays honest', () => {
  const confirmed = attemptRecord('q1', {
    status: 'succeeded',
    usage: { input: 100, output: 20, cacheRead: 60, cacheWrite: 30, reasoning: 5 },
    finalFields: ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'],
  });
  const totals = usageView(usageBase(confirmed), 9).totals;
  assert.equal(totals.tokens.total, 120);
  assert.equal(totals.tokens.cacheWrite.observed, 30);
  assert.equal(totals.tokens.reasoning.observed, 5);
  assert.equal(totals.cache.hitRate, 0.6);
  assert.equal(totals.cache.nonReadInputTokens, 40);
  assert.equal(totals.incompleteAttempts, 0);

  // A reported component the provider never confirmed stays temporary: it is
  // summed into `observed` but never enters the final rate.
  const temporary = attemptRecord('q1', {
    status: 'succeeded',
    usage: { input: 100, output: 20, cacheRead: 200 },
    finalFields: ['input', 'output'],
  });
  const mixed = usageView(usageBase(temporary), 9).totals;
  assert.equal(mixed.tokens.cacheRead.observed, 200);
  assert.equal(mixed.tokens.cacheRead.finalAttempts, 0);
  assert.equal(mixed.cache.hitRate, null);
  assert.equal(mixed.cache.attemptCoverage, 0);
  assert.equal(mixed.cache.nonReadInputTokens, null);
});

test('an unknown cache never dilutes the hit rate and an explicit zero is observed', () => {
  const unknownCache = usageView(usageBase(
    attemptRecord('q1', { status: 'succeeded', usage: { input: 100, output: 1, cacheRead: 90 }, finalFields: ['input', 'cacheRead'] }),
    attemptRecord('q2', { status: 'succeeded', usage: { input: 900, output: 1 }, finalFields: ['input', 'output'] }),
  ), 9).totals;
  assert.deepEqual(unknownCache.tokens.input, { observed: 1000, reportedAttempts: 2, finalAttempts: 2 });
  assert.deepEqual(unknownCache.tokens.output, { observed: 2, reportedAttempts: 2, finalAttempts: 1 });
  assert.deepEqual(unknownCache.cache, {
    eligibleAttempts: 1,
    eligibleInputTokens: 100,
    hitTokens: 90,
    hitRate: 0.9,
    attemptCoverage: 0.5,
    inputCoverage: 0.1,
    nonReadInputTokens: null,
  });

  const zeroHit = usageView(usageBase(
    attemptRecord('q1', { status: 'succeeded', usage: { input: 100, output: 1, cacheRead: 0 }, finalFields: ['input', 'cacheRead'] }),
    attemptRecord('q2', { status: 'succeeded', usage: { input: 900, output: 1, cacheRead: 0 }, finalFields: ['input', 'cacheRead'] }),
  ), 9).totals;
  assert.equal(zeroHit.cache.hitRate, 0);
  assert.equal(zeroHit.cache.attemptCoverage, 1);
  assert.equal(zeroHit.cache.inputCoverage, 1);
  assert.equal(zeroHit.cache.nonReadInputTokens, 1000);

  // A known zero input has no rate: never a division result or a default share.
  const zeroInput = usageView(usageBase(
    attemptRecord('q1', { status: 'succeeded', usage: { input: 0, output: 0, cacheRead: 0 }, finalFields: ['input', 'output', 'cacheRead'] }),
  ), 9).totals;
  assert.equal(zeroInput.cache.eligibleAttempts, 1);
  assert.equal(zeroInput.cache.hitRate, null);
  assert.equal(zeroInput.cache.inputCoverage, null);
});

test('confirmation is never inferred from a stored result', () => {
  // The writer persists the result's usage but not its finalFields, so this
  // projection cannot know what was finally confirmed and must say unknown.
  const totals = usageView(usageBase(attemptRecord('q1', { status: 'succeeded', text: 'ok', stop: 'stop', finishedAt: NOW, usage: { input: 10, output: 2 } })), 9).totals;
  assert.deepEqual(totals.tokens.input, { observed: 10, reportedAttempts: 1, finalAttempts: 0 });
  assert.deepEqual(totals.tokens.output, { observed: 2, reportedAttempts: 1, finalAttempts: 0 });
  assert.equal(totals.incompleteAttempts, 1);
  assert.equal(totals.tokens.total, null);
  assert.equal(totals.cache.eligibleAttempts, 0);
});

test('a conflicting or unusable attempt rejects the whole read', () => {
  const conflict = (usage: Record<string, number>, finalFields: readonly string[]): (() => unknown) => {
    return () => usageView(usageBase(attemptRecord('q1', { status: 'succeeded', usage, finalFields })), 9);
  };
  // A final component may neither exceed its final total nor arrive without it.
  assertCorrupt(conflict({ input: 100, cacheRead: 200 }, ['input', 'cacheRead']));
  assertCorrupt(conflict({ input: 100, output: 4, reasoning: 5 }, ['input', 'output', 'reasoning']));
  assertCorrupt(conflict({ input: 100, cacheRead: 60 }, ['cacheRead']));
  // A confirmation cannot exist without the value it confirms.
  assertCorrupt(conflict({ input: 100 }, ['input', 'output']));
  // Unknown fields, negative or fractional counts are not metrics.
  assertCorrupt(conflict({ total: 5 }, ['input']));
  assertCorrupt(conflict({ input: -1 }, []));
  assertCorrupt(conflict({ input: 1.5 }, []));
  assertCorrupt(() => usageView(usageBase(attemptRecord('q1', { status: 'succeeded', finalFields: 'input' })), 9));
  assertCorrupt(() => usageView(usageBase(attemptRecord('q1', { status: 'succeeded', usage: [] })), 9));
  assertCorrupt(() => usageView(usageBase(attemptRecord('q1', { status: 'maybe' })), 9));
  assertCorrupt(() => usageView(usageBase(attemptRecord('q1', { number: 0 })), 9));
  assertCorrupt(() => usageView(usageBase(['attempt:q1', 'attempt']), 9));
});

test('overflow is a service failure, never a rounded total', () => {
  const huge = { status: 'succeeded', usage: { input: Number.MAX_SAFE_INTEGER }, finalFields: ['input'] };
  assert.throws(() => usageView(usageBase(attemptRecord('q1', huge), attemptRecord('q2', huge)), 9), (error: unknown) => {
    return error instanceof ServiceError && error.code === 'usage-overflow' && error.status === 503;
  });
});

test('byModel partitions the same attempts in byte order', () => {
  const records = snapshot(
    SESSION,
    requestRecord('q1', { model: 'b/y' }),
    requestRecord('q2', { model: 'a/x' }),
    requestRecord('q3', { model: 'a/x' }),
    attemptRecord('q1', { status: 'succeeded', usage: { input: 150, output: 6 }, finalFields: ['input', 'output'] }),
    attemptRecord('q2', { status: 'succeeded', usage: { input: 300, output: 4 }, finalFields: ['input', 'output'] }),
    attemptRecord('q3', { status: 'failed', usage: { input: 1, output: 1 }, finalFields: ['input', 'output'] }),
  );
  const view = usageView(records, 4);
  assert.deepEqual(view.byModel.map(group => group.model), ['a/x', 'b/y']);
  assert.deepEqual(view.byModel.map(group => group.usage.attempts), [2, 1]);
  assert.equal(view.totals.tokens.total, 462);
  assert.equal(view.byModel[0].usage.tokens.total, 306);
  assert.equal(view.byModel[1].usage.tokens.total, 156);
});

test('usage refuses a snapshot without identity and an attempt without its request', () => {
  assertCorrupt(() => usageView(snapshot(), 1));
  assertCorrupt(() => usageView(snapshot(['session', { sessionId: 's1' }]), 1));
  assertCorrupt(() => usageView(snapshot(SESSION, attemptRecord('q9')), 1));
  assertCorrupt(() => usageView(snapshot(SESSION, requestRecord('q1', { model: '' }), attemptRecord('q1')), 1));
});

// --------------------------------------------------- (field parity / purity)

test('the projections publish the Python surface field names', () => {
  const activity = sessionActivity(snapshot(SESSION, inputRecord('r1', 'included', 't1'), turnRecord('t1', 'r1', 'running'), requestRecord('q1'), attemptRecord('q1')), 1, {
    partials: [{ requestRef: 'q1', attempt: 1, blocks: [] }],
  });
  assert.deepEqual(Object.keys(activity), ['sessionId', 'commitSeq', 'inputs', 'requests', 'partials']);
  assert.deepEqual(Object.keys(activity.inputs[0]), ['requestId', 'status', 'turnId']);
  assert.deepEqual(Object.keys(activity.requests[0]), ['requestRef', 'status']);
  assert.deepEqual(Object.keys(activity.partials[0]), ['requestRef', 'attempt', 'conversationId', 'turnId', 'blocks']);

  const fact = toolFacts(snapshot(
    SESSION,
    conversationRecord(INVESTIGATION, 'c9', 't9'),
    callRecord('c1', { turnId: 't9', status: 'failed', error: { code: 'tool-error', message: 'boom' }, evidence: { value: 1 } }),
  ), 1, { scope: { investigationRef: INVESTIGATION } }).items[0];
  assert.deepEqual(Object.keys(fact).sort(), ['callRef', 'code', 'conversationId', 'evidence', 'investigationRef', 'name', 'prepared', 'status', 'turnId']);

  const usage = usageView(snapshot(SESSION), 1);
  // Every attribution grouping is published: the frozen request now carries
  // both axes, so an empty range reports two empty partitions instead of
  // omitting a field (an omitted field would read as "not supported").
  assert.deepEqual(Object.keys(usage), ['scope', 'snapshot', 'totals', 'byModel', 'byOrigin', 'byPurpose']);
  assert.deepEqual(Object.keys(usage.totals), ['attempts', 'incompleteAttempts', 'tokens', 'cache']);
  assert.deepEqual(Object.keys(usage.totals.tokens).sort(), [...METRICS, 'total'].sort());
  assert.deepEqual(Object.keys(usage.totals.cache).sort(), [
    'attemptCoverage',
    'eligibleAttempts',
    'eligibleInputTokens',
    'hitRate',
    'hitTokens',
    'inputCoverage',
    'nonReadInputTokens',
  ]);
});

test('every projection leaves the snapshot and the runtime summary untouched', () => {
  const records = snapshot(
    SESSION,
    MAIN,
    inputRecord('r1', 'included', 't1'),
    turnRecord('t1', 'r1', 'running'),
    requestRecord('q1'),
    attemptRecord('q1', { status: 'pending' }),
    callRecord('c1', { prepared: { path: 'a.txt' }, evidence: { value: { rows: [1] } } }),
  );
  const runtime = { activeRequests: ['q1'], activeToolCalls: ['c1'], partials: [{ requestRef: 'q1', attempt: 1, blocks: [{ text: 'p' }] }] };
  unchanged(records, () => sessionActivity(records, 1, runtime), runtime);
  unchanged(records, () => toolFacts(records, 1, { runtime }), runtime);
  unchanged(records, () => usageView(records, 1), runtime);
});

// -------------------------------------------------------- (real snapshots)

/** One protocol double that reports a usage snapshot with its result event. */
class UsageProtocol implements ProviderProtocol {
  async *stream(): AsyncGenerator<ModelEvent> {
    yield { type: 'result', text: 'ok', stop: 'stop', usage: { input: 10, output: 2, cacheRead: 6 }, finalFields: ['input', 'output'] };
  }
}

type Harness = { server: AgentServer; session: ReturnType<AgentServer['createSession']> };

/** Open one session over a private data directory and close it with the test. */
function start(t: TestContext, protocol: ProviderProtocol, tools: readonly ToolDefinition[] = []): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-surface-'));
  const server = tools.length === 0 ? makeServer(dataDir, protocol) : makeToolsServer(dataDir, protocol, { tools });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const channel = tools.length === 0 ? 'gen' : 'chat';
  return { server, session: server.createSession({ channel, sessionId: randomUUID(), principal: PRINCIPAL }) };
}

test('a completed generation turn projects its committed stage and attempt', async t => {
  const { session } = start(t, new FakeProtocol({ text: 'answer' }));
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'answer' });
  const records = session.journal.records;
  const activity = sessionActivity(records, session.journal.seq);
  assert.deepEqual(activity.inputs, [{ requestId: 'r1', status: 'completed' }]);
  assert.equal(activity.requests.length, 1);
  assert.equal(activity.requests[0].status, 'completed');
  assert.deepEqual(activity.partials, []);
  assert.deepEqual(toolFacts(records, session.journal.seq).items, []);
  const usage = usageView(records, session.journal.seq);
  assert.equal(usage.totals.attempts, 1);
  assert.equal(usage.totals.tokens.input.observed, null);
  assert.deepEqual(usage.byModel.map(group => group.model), ['prov/text']);
});

test('a real attempt persists its observed values together with its confirmations', async t => {
  const { session } = start(t, new UsageProtocol());
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'ok' });
  const totals = usageView(session.journal.records, session.journal.seq).totals;
  assert.equal(totals.tokens.input.observed, 10);
  assert.equal(totals.tokens.output.observed, 2);
  assert.equal(totals.tokens.cacheRead.observed, 6);
  // The result event confirmed input/output and the writer stored that
  // confirmation with the values, so both read as final and the total is known.
  // cacheRead was only observed: it stays out of the final sample (A13).
  assert.equal(totals.tokens.input.finalAttempts, 1);
  assert.deepEqual([totals.tokens.output.finalAttempts, totals.tokens.cacheRead.finalAttempts], [1, 0]);
  assert.equal(totals.incompleteAttempts, 0);
  assert.equal(totals.tokens.total, 12);
  assert.equal(totals.cache.eligibleAttempts, 0);
});

test('a committed tool call projects as a fact with main-conversation identity', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"query":"hi"}' }] },
    { text: 'final' },
  ]);
  const { session } = start(t, protocol, [defineTool({
    name: 'echo',
    description: 'Echo the query back.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    execute: args => ({ echoed: (args as { query: string }).query }),
  })]);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'final' });
  const records = session.journal.records;
  const page = toolFacts(records, session.journal.seq, { scope: { requestId: 'r1' } });
  assert.equal(page.items.length, 1);
  const fact = page.items[0];
  assert.equal(fact.name, 'echo');
  assert.equal(fact.status, 'completed');
  assert.equal(fact.conversationId, 'main');
  assert.deepEqual(fact.prepared, { value: { query: 'hi' } });
  const text = JSON.stringify({ echoed: 'hi' });
  assert.deepEqual(fact.evidence?.ref, {
    callRef: fact.callRef,
    field: 'evidence',
    bytes: Buffer.byteLength(text, 'utf8'),
    sha256: createHash('sha256').update(text, 'utf8').digest('hex'),
  });
  assert.equal(JSON.stringify(fact).includes('echoed'), false);
  const activity = sessionActivity(records, session.journal.seq);
  assert.deepEqual(activity.inputs.map(item => [item.requestId, item.status]), [['r1', 'completed']]);
  // The input names the turn that processed it, and the turn is keyed by that
  // same id; the activity stage echoes it back.
  const turnId = (records.get('input:r1') as { turnId: string }).turnId;
  assert.equal((records.get(`turn:${turnId}`) as { status: string }).status, 'completed');
  assert.deepEqual(activity.inputs[0].turnId, turnId);
});
