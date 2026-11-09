/** A13: the stored attempt keeps its observed usage and its final confirmations.

    `usage-statistics` requires every attempt to persist both the metrics it
    observed and the `finalFields` this event confirmed (逐字段最终确认). The
    writer is the only place an attempt record is built, so these cases drive a
    real attempt through `runAttempt` (which folds the protocol's usage events)
    and `succeededAttempt` (which builds the record), then read that record back
    through the usage projection and through a cold journal replay.

    Only a protocol event may confirm a metric: a successful result, its text,
    its stop reason and the HTTP outcome confirm nothing. A missing `finalFields`
    key means the event that produced the record added no confirmation, never
    that it cleared one. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { runAttempt, succeededAttempt } from '../src/core/model/attempt.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { usageView } from '../src/core/surface/usage.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelEvent, ModelResult, ProviderProtocol, Usage, UsageField } from '../src/llm/types.js';
import { Journal } from '../src/storage/journal.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { makeServer, PRINCIPAL, PROVIDER } from './fakes.js';

const NOW = '2026-01-01T00:00:00+00:00';
const ALL_FIVE: UsageField[] = ['input', 'output', 'cacheRead', 'cacheWrite', 'reasoning'];
const MEASURED: Usage = { input: 100, output: 20, cacheRead: 60, cacheWrite: 30, reasoning: 5 };
const REF = 'req-1';

const REQUEST: FrozenRequest = {
  model: 'prov/text',
  wireModel: 'same-wire',
  maxOutputTokens: 16,
  origin: 'generation',
  purpose: 'answer',
  owner: { submissionId: REF },
  messages: [{ role: 'user', content: 'hi' }],
  frozenAt: NOW,
};

/** Protocol double that yields one fixed event script per dispatch. */
class ScriptedEvents implements ProviderProtocol {
  dispatches = 0;
  private readonly events: readonly ModelEvent[];

  constructor(events: readonly ModelEvent[]) {
    this.events = events;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    this.dispatches += 1;
    for (const event of this.events) yield event;
  }
}

/** One usage report; the `finalFields` key is absent unless the event confirms. */
function usageEvent(values: Usage, fields?: UsageField[]): ModelEvent {
  return { type: 'usage', usage: values, ...(fields === undefined ? {} : { finalFields: fields }) };
}

/** One successful result event, shaped as a protocol reports it. */
function resultEvent(extra: Partial<ModelResult> = {}): ModelEvent {
  return { type: 'result', text: 'answer', stop: 'stop', ...extra };
}

/** Drive one attempt through the writer's real entries and return its record. */
async function written(...events: readonly ModelEvent[]): Promise<AttemptRecord> {
  const bounds = { signal: new AbortController().signal };
  return succeededAttempt(await runAttempt(new ScriptedEvents(events), PROVIDER, REQUEST, 'secret', bounds));
}

/** The usage the record stores, or undefined when it stores none. */
function storedUsage(record: AttemptRecord): Usage | undefined {
  return 'usage' in record ? record.usage : undefined;
}

/** The confirmed fields of one record as a sorted set; a repeat counts once. */
function confirmedFields(record: AttemptRecord): string[] {
  const fields = 'finalFields' in record ? record.finalFields : undefined;
  return [...(fields ?? [])].sort();
}

/** One records snapshot around a written attempt: identity, request, attempt.

    The attempt gains the frozen request the projection indexes it by; every
    metric and confirmation comes from the writer unchanged. */
function snapshotOf(record: AttemptRecord): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { sessionId: 's1', channel: 'ch', createdAt: NOW }],
    ['input:req-1', { requestId: 'req-1', status: 'accepted' }],
    [`request:${REF}`, { model: 'a/m', wireModel: 'm', maxOutputTokens: 16, origin: 'generation', purpose: 'answer', owner: { submissionId: 'req-1' }, messages: [], frozenAt: NOW }],
    [`attempt:${REF}`, record],
  ]);
}

function corrupt(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;
}

// --------------------------------------------------- (the writer's fold)

test('a confirming usage event stores its values and its fields together', async () => {
  const record = await written(usageEvent(MEASURED, ALL_FIVE), resultEvent());
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(storedUsage(record), MEASURED);
  assert.deepEqual(confirmedFields(record), [...ALL_FIVE].sort());
});

test('a later snapshot replaces the values it carries and keeps the ones it omits', async () => {
  const record = await written(
    usageEvent({ input: 100, cacheRead: 60 }),
    usageEvent({ input: 100, output: 20 }, ['input', 'output']),
    resultEvent(),
  );
  assert.deepEqual(storedUsage(record), { input: 100, cacheRead: 60, output: 20 });
  assert.deepEqual(confirmedFields(record), ['input', 'output']);
});

test('two confirming events union their fields and a repeat still counts once', async () => {
  const record = await written(
    usageEvent({ input: 100, cacheRead: 60 }, ['input', 'cacheRead']),
    usageEvent({ input: 100, output: 20 }, ['input', 'output', 'output']),
    resultEvent(),
  );
  assert.deepEqual(confirmedFields(record), ['cacheRead', 'input', 'output']);
  assert.equal('finalFields' in record && record.finalFields?.length, 3);

  const repeated = await written(
    usageEvent({ input: 100 }, ['input']),
    usageEvent({ input: 100 }, ['input']),
    resultEvent({ usage: { input: 100 }, finalFields: ['input'] }),
  );
  assert.deepEqual(confirmedFields(repeated), ['input']);
});

test('a later event without confirmations keeps the ones already made', async () => {
  const record = await written(
    usageEvent({ input: 100, output: 20 }, ['input', 'output']),
    usageEvent({ input: 120, output: 20, cacheRead: 40 }),
    resultEvent(),
  );
  assert.deepEqual(storedUsage(record), { input: 120, output: 20, cacheRead: 40 });
  assert.deepEqual(confirmedFields(record), ['input', 'output']);
});

test('an event that confirms nothing stores no confirmation key', async () => {
  const unconfirmed = await written(usageEvent({ input: 100, output: 20 }), resultEvent());
  assert.deepEqual(storedUsage(unconfirmed), { input: 100, output: 20 });
  assert.equal('finalFields' in unconfirmed, false);

  const empty = await written(usageEvent({ input: 100 }, []), resultEvent());
  assert.deepEqual(storedUsage(empty), { input: 100 });
  assert.equal('finalFields' in empty, false);
});

test('a success outcome never confirms a metric', async () => {
  // A plain successful result: the attempt succeeded but reported no metric.
  const plain = await written(resultEvent());
  assert.equal(plain.status, 'succeeded');
  assert.equal('usage' in plain, false);
  assert.equal('finalFields' in plain, false);

  // Full values with no protocol confirmation: neither their completeness,
  // the stop reason nor the successful send may be read as a confirmation.
  for (const extra of [{ usage: { ...MEASURED } }, { usage: { ...MEASURED }, finalFields: [] as UsageField[] }]) {
    const record = await written(resultEvent(extra));
    assert.equal(record.status, 'succeeded');
    assert.equal('usage' in record, true);
    assert.equal('finalFields' in record, false);
  }

  // A tool-call round is a successful attempt of another shape; it too confirms nothing.
  const toolRound = await written(resultEvent({
    stop: 'tools',
    usage: { input: 10, output: 1 },
    toolCalls: [{ id: 'c1', name: 'look', arguments: '{}' }],
  }));
  assert.equal(toolRound.status, 'succeeded');
  assert.equal('finalFields' in toolRound, false);
});

// ------------------------------------------- (the projection reads it back)

test('the usage projection counts the confirmations the writer stored', async () => {
  const record = await written(usageEvent(MEASURED, ALL_FIVE), resultEvent({ usage: MEASURED, finalFields: ALL_FIVE }));
  const totals = usageView(snapshotOf(record), 1).totals;
  assert.deepEqual([totals.attempts, totals.incompleteAttempts], [1, 0]);
  assert.equal(totals.tokens.total, 120);
  assert.deepEqual(totals.tokens.input, { observed: 100, reportedAttempts: 1, finalAttempts: 1 });
  assert.deepEqual(totals.tokens.reasoning, { observed: 5, reportedAttempts: 1, finalAttempts: 1 });
  assert.deepEqual(totals.cache, {
    eligibleAttempts: 1,
    eligibleInputTokens: 100,
    hitTokens: 60,
    hitRate: 0.6,
    attemptCoverage: 1,
    inputCoverage: 1,
    nonReadInputTokens: 40,
  });
});

test('a temporary metric is observed but stays out of the final sample', async () => {
  const record = await written(
    usageEvent({ input: 100, cacheRead: 60 }),
    usageEvent({ input: 100, output: 20 }, ['input', 'output']),
    resultEvent(),
  );
  const totals = usageView(snapshotOf(record), 1).totals;
  assert.equal(totals.incompleteAttempts, 0);
  assert.equal(totals.tokens.total, 120);
  assert.deepEqual(totals.tokens.cacheRead, { observed: 60, reportedAttempts: 1, finalAttempts: 0 });
  assert.deepEqual(totals.cache, {
    eligibleAttempts: 0,
    eligibleInputTokens: 0,
    hitTokens: 0,
    hitRate: null,
    attemptCoverage: 0,
    inputCoverage: 0,
    nonReadInputTokens: null,
  });
});

test('usage and its confirmations commit as one record in one batch', async () => {
  const record = await written(usageEvent(MEASURED, ALL_FIVE), resultEvent());
  const directory = mkdtempSync(join(tmpdir(), 'solaris-a13-batch-'));
  const path = join(directory, 'session.jsonl');
  try {
    const writer = new Journal(path);
    writer.append([{ id: `attempt:${REF}`, value: record }]);
    writer.close();
    // One submitted fact: a single line carries the values and the confirmations.
    assert.equal(readFileSync(path, 'utf8').trimEnd().split('\n').length, 1);

    const reopened = new Journal(path);
    const stored = reopened.records.get(`attempt:${REF}`) as Record<string, unknown>;
    reopened.close();
    assert.deepEqual(stored.usage, MEASURED);
    assert.deepEqual(stored.finalFields, ALL_FIVE);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

// ------------------------------------------------------ (replay of damage)

test('a stored confirmation outside the contract is damage, not a smaller total', async () => {
  const damaged: Record<string, unknown>[] = [
    { number: 1, status: 'succeeded', usage: { input: 100 }, finalFields: 'input' },
    { number: 1, status: 'succeeded', usage: { input: 100 }, finalFields: { input: true } },
    { number: 1, status: 'succeeded', usage: { input: 100 }, finalFields: ['input', 1] },
    { number: 1, status: 'succeeded', usage: { input: 100 }, finalFields: ['bogus'] },
    // A confirmation of a field this attempt never reported has no fact to confirm.
    { number: 1, status: 'succeeded', usage: { input: 100 }, finalFields: ['output'] },
  ];
  const directory = mkdtempSync(join(tmpdir(), 'solaris-a13-bad-'));
  const path = join(directory, 'session.jsonl');
  try {
    const writer = new Journal(path);
    for (const value of damaged) {
      writer.append([
        { id: 'session', value: { sessionId: 's1', channel: 'ch', createdAt: NOW } },
        { id: `request:${REF}`, value: { model: 'a/m', wireModel: 'm', maxOutputTokens: 16, origin: 'generation', purpose: 'answer', owner: { submissionId: 'req-1' }, messages: [], frozenAt: NOW } },
        { id: `attempt:${REF}`, value },
      ]);
    }
    writer.close();

    // Cold replay keeps each committed record verbatim; the read refuses it, so a
    // damaged confirmation never becomes a silently smaller total.
    const reopened = new Journal(path);
    assert.deepEqual(reopened.records.get(`attempt:${REF}`), damaged[damaged.length - 1]);
    assert.throws(() => usageView(reopened.records, reopened.seq), corrupt);
    reopened.close();
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

// ------------------------------------------------- (a real session writes it)

/** Protocol double reporting one confirmed usage event before its result. */
class ConfirmingProtocol implements ProviderProtocol {
  async *stream(): AsyncGenerator<ModelEvent> {
    yield usageEvent({ input: 12, output: 3 }, ['input', 'output']);
    yield resultEvent();
  }
}

test('a generation attempt persists its confirmations through the session', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-a13-gen-'));
  const server: AgentServer = makeServer(directory, new ConfirmingProtocol());
  try {
    const session = server.createSession({ channel: 'gen', sessionId: '8c0a4a52-6b4b-4b0e-9a63-1f5a1c0d2e3f', principal: PRINCIPAL });
    assert.deepEqual(await (await session.submit('r1', 'hi')).wait(), { status: 'completed', output: 'answer' });
    const attempts = [...session.journal.records.entries()]
      .filter(([key]) => key.startsWith('attempt:'))
      .map(([, value]) => value as Record<string, unknown>);
    assert.deepEqual(attempts.map(record => record.status), ['succeeded']);
    assert.deepEqual(attempts[0].usage, { input: 12, output: 3 });
    assert.deepEqual(attempts[0].finalFields, ['input', 'output']);

    // The same committed snapshot the projection reads: the confirmation is now a
    // stored fact, so the total is known and the attempt no longer reads incomplete.
    const totals = usageView(session.journal.records, session.journal.seq).totals;
    assert.equal(totals.incompleteAttempts, 0);
    assert.equal(totals.tokens.total, 15);
    assert.deepEqual(totals.tokens.input, { observed: 12, reportedAttempts: 1, finalAttempts: 1 });
  } finally {
    await server.close();
    rmSync(directory, { recursive: true, force: true });
  }
});
