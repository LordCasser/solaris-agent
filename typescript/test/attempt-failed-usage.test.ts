/** A15: a failed, cancelled or truncated attempt keeps the usage it observed.

    `usage-statistics` counts one fact per (requestRef, attempt) and states that
    a failed, cancelled or truncated attempt still keeps its committed metrics
    (原 attempt 是唯一统计事实). The confirmation rule stays the one A13 states
    for a success: only a protocol event confirms a field, and an absent
    `finalFields` key means "this event added none" — never that a failure
    cleared one. So a failure terminal writes the observed `usage`, and writes
    `finalFields` only when a protocol event confirmed a field before the cut.

    Each case drives a real attempt through `runAttempt` and the record builder
    its callers use (`failedAttempt` with the dispatch error, `succeededAttempt`,
    `stoppedUnknownAttempt`), then reads that record back through the usage
    projection — the path an operator's usage view takes. A failure that
    reported nothing stays a plain record with no metric key at all. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { AttemptAborted, failedAttempt, runAttempt, stoppedUnknownAttempt, succeededAttempt } from '../src/core/model/attempt.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { usageView } from '../src/core/surface/usage.js';
import { defineWorkflowChannel } from '../src/definitions/workflowChannel.js';
import { ModelError } from '../src/errors/modelError.js';
import { createAgentServer } from '../src/server/agentServer.js';
import type { ModelEvent, ModelResult, ProviderProtocol, Usage, UsageField } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { Journal } from '../src/storage/journal.js';
import { makeInteractiveServer, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const NOW = '2026-01-01T00:00:00+00:00';
const LATER = '2026-01-01T00:00:01+00:00';
const MEASURED: Usage = { input: 100, output: 20, cacheRead: 60, cacheWrite: 30, reasoning: 5 };
const REF = 'req-1';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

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

/** One usage report; the `finalFields` key is absent unless the event confirms. */
function usageEvent(values: Usage, fields?: UsageField[]): ModelEvent {
  return { type: 'usage', usage: values, ...(fields === undefined ? {} : { finalFields: fields }) };
}

/** One successful result event, shaped as a protocol reports it. */
function resultEvent(extra: Partial<ModelResult> = {}): ModelEvent {
  return { type: 'result', text: 'answer', stop: 'stop', ...extra };
}

/** A protocol that reports its events and then fails at that point in the stream. */
class StreamThenFail implements ProviderProtocol {
  private readonly events: readonly ModelEvent[];
  private readonly error: unknown;

  constructor(events: readonly ModelEvent[], error: unknown) {
    this.events = events;
    this.error = error;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    for (const event of this.events) yield event;
    throw this.error;
  }
}

/** A protocol that reports its events and then ends with its own result event. */
class StreamThenResult implements ProviderProtocol {
  private readonly events: readonly ModelEvent[];

  constructor(events: readonly ModelEvent[]) {
    this.events = events;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    for (const event of this.events) yield event;
  }
}

/** A protocol that reports its events and then ends the stream with no result. */
class StreamThenEnd implements ProviderProtocol {
  private readonly events: readonly ModelEvent[];

  constructor(events: readonly ModelEvent[]) {
    this.events = events;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    for (const event of this.events) yield event;
  }
}

/** A protocol that reports its events, then parks until released or aborted. */
class StreamThenHang implements ProviderProtocol {
  readonly reported = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();
  private readonly events: readonly ModelEvent[];

  constructor(events: readonly ModelEvent[]) {
    this.events = events;
  }

  /** Let the parked stream deliver a (now late) result. */
  release(): void {
    this.gate.resolve();
  }

  async *stream(_request: unknown, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    for (const event of this.events) yield event;
    this.reported.resolve();
    await Promise.race([this.gate.promise, new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }))]);
    // A provider that ignores cancellation still cannot turn this into a success.
    if (signal.aborted) return;
    yield resultEvent({ text: 'late' });
  }
}

/** Dispatch one attempt and return the terminal its caller would hold. */
async function terminal(protocol: ProviderProtocol, bounds: { signal: AbortSignal; deadlineAt?: string }): Promise<unknown> {
  try {
    return await runAttempt(protocol, PROVIDER, REQUEST, 'secret', bounds);
  } catch (error) {
    return error;
  }
}

/** One attempt that finished with a result; a failure here would fail the case. */
async function received(protocol: ProviderProtocol): Promise<ModelResult> {
  const outcome = await terminal(protocol, { signal: new AbortController().signal });
  assert.ok(isResult(outcome), `expected a result, got ${String(outcome)}`);
  return outcome;
}

/** Whether one dispatch terminal is a received result instead of a failure. */
function isResult(outcome: unknown): outcome is ModelResult {
  return typeof outcome === 'object' && outcome !== null && typeof (outcome as { text?: unknown }).text === 'string';
}

/** The record a caller builds for a failed dispatch: the terminal is the observation's key. */
function failedRecord(cause: unknown, code = 'transport'): AttemptRecord {
  return failedAttempt(code, NOW, cause);
}

/** The usage one record stores, or undefined when it stores none. */
function storedUsage(record: AttemptRecord): Usage | undefined {
  return 'usage' in record ? record.usage : undefined;
}

/** The confirmed fields one record stores, or undefined when it stores no key. */
function storedFields(record: AttemptRecord): readonly UsageField[] | undefined {
  return 'finalFields' in record ? record.finalFields : undefined;
}

/** One records snapshot around an attempt: session identity, its request, attempts. */
function snapshotOf(attempts: readonly (readonly [string, unknown])[]): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { sessionId: 's1', channel: 'ch', createdAt: NOW }],
    ['input:req-1', { requestId: 'req-1', status: 'accepted' }],
    [`request:${REF}`, { model: 'a/m', wireModel: 'm', maxOutputTokens: 16, origin: 'generation', purpose: 'answer', owner: { submissionId: 'req-1' }, messages: [], frozenAt: NOW }],
    ...attempts,
  ]);
}

// -------------------------------------------- (a failure keeps what it spent)

test('a provider failure keeps the usage its stream already reported', async () => {
  const protocol = new StreamThenFail([usageEvent({ input: 100, output: 12 })], new ModelError('transport', true));
  const record = failedRecord(await terminal(protocol, { signal: new AbortController().signal }));
  assert.equal(record.status, 'failed');
  assert.deepEqual(storedUsage(record), { input: 100, output: 12 });
  // No protocol event confirmed anything, so the failure adds no confirmation.
  assert.equal(storedFields(record), undefined);
});

test('a failure keeps the confirmations its protocol events already made', async () => {
  const protocol = new StreamThenFail(
    [usageEvent({ input: 100, cacheRead: 60 }, ['input', 'cacheRead']), usageEvent({ input: 100, output: 12 })],
    new ModelError('incomplete-stream', true),
  );
  const record = failedRecord(await terminal(protocol, { signal: new AbortController().signal }));
  // 输出断流但输入已确认: the confirmed input survives the lost output.
  assert.deepEqual(storedUsage(record), { input: 100, cacheRead: 60, output: 12 });
  assert.deepEqual([...(storedFields(record) ?? [])].sort(), ['cacheRead', 'input']);
});

test('a failure that reported nothing stores no metric key at all', async () => {
  const record = failedRecord(await terminal(new StreamThenFail([], new ModelError('transport')), { signal: new AbortController().signal }));
  assert.equal(record.status, 'failed');
  assert.equal('usage' in record, false);
  assert.equal('finalFields' in record, false);
});

test('an attempt that ends without a result keeps its reported usage', async () => {
  const record = failedRecord(await terminal(new StreamThenEnd([usageEvent({ input: 40 })]), { signal: new AbortController().signal }), 'invalid-stream');
  assert.deepEqual(storedUsage(record), { input: 40 });
  assert.equal('finalFields' in record, false);
});

test('a failure with no dispatch terminal to read stays a plain failure', () => {
  // The observation travels with the terminal the caller holds; with none there
  // is nothing to read, so the record keeps its shape instead of inventing a metric.
  const record = failedAttempt('deadline', NOW);
  assert.equal(record.status, 'failed');
  assert.equal('usage' in record, false);
  assert.equal('finalFields' in record, false);
  const unrelated = failedAttempt('model-auth', NOW, new Error('not an attempt terminal'));
  assert.equal('usage' in unrelated, false);
});

// ------------------------------------------------- (the three failure shapes)

test('a deadline failure keeps the usage observed before the bound', async () => {
  const protocol = new StreamThenHang([usageEvent({ input: 90, output: 30 }, ['input'])]);
  const deadlineAt = new Date(Date.now() + 60).toISOString();
  const outcome = await terminal(protocol, { signal: new AbortController().signal, deadlineAt });
  protocol.release();
  assert.ok(outcome instanceof AttemptAborted);
  assert.equal(outcome.reason, 'deadline');
  const record = failedRecord(outcome, 'deadline');
  assert.deepEqual(storedUsage(record), { input: 90, output: 30 });
  assert.deepEqual(storedFields(record), ['input']);
});

test('a cancellation keeps the usage observed before the stop decision', async () => {
  const protocol = new StreamThenHang([usageEvent({ input: 70, output: 8 })]);
  const controller = new AbortController();
  const pending = terminal(protocol, { signal: controller.signal });
  await protocol.reported.promise;
  controller.abort('cancelled');
  const outcome = await pending;
  protocol.release();
  assert.ok(outcome instanceof AttemptAborted);
  assert.equal(outcome.reason, 'cancelled');
  assert.deepEqual(storedUsage(failedRecord(outcome, 'cancelled')), { input: 70, output: 8 });
});

test('a cancelled attempt closed as stop-unknown keeps its usage', async () => {
  // The shape the workflow round and the delegation child record on a stop decision.
  const protocol = new StreamThenHang([usageEvent({ input: 15, output: 2 })]);
  const controller = new AbortController();
  const pending = terminal(protocol, { signal: controller.signal });
  await protocol.reported.promise;
  controller.abort('cancelled');
  const outcome = await pending;
  protocol.release();
  const record = stoppedUnknownAttempt(failedRecord(outcome, 'stop-unknown'));
  assert.equal(record.status, 'failed');
  assert.deepEqual((record as { error: { code: string } }).error, { code: 'stop-unknown' });
  assert.deepEqual(storedUsage(record), { input: 15, output: 2 });
});

test('a received result that fails a business check keeps its usage', async () => {
  // A truncated result is recorded as a failed attempt from the result the caller
  // still holds, so the spend of that send is kept under the failure terminal.
  const truncated = await received(new StreamThenResult([usageEvent({ input: 120, output: 16 }, ['input', 'output']), resultEvent({ stop: 'length' })]));
  assert.equal(truncated.stop, 'length');
  const record = failedAttempt('truncated-output', NOW, truncated);
  assert.equal(record.status, 'failed');
  assert.deepEqual(storedUsage(record), { input: 120, output: 16 });
  assert.deepEqual(storedFields(record), ['input', 'output']);
});

// ------------------------------------------- (the success path is unchanged, A13)

test('a success still writes its own observation and confirmations', async () => {
  const protocol = new StreamThenResult([usageEvent(MEASURED, ['input', 'output']), resultEvent()]);
  const record = succeededAttempt(await received(protocol), NOW);
  assert.equal(record.status, 'succeeded');
  assert.deepEqual(storedUsage(record), MEASURED);
  assert.deepEqual([...(storedFields(record) ?? [])].sort(), ['input', 'output']);
});

// ------------------------------------------ (the projection and replay read it)

test('the usage projection sums the metrics of a failed attempt', async () => {
  const protocol = new StreamThenFail([usageEvent({ input: 100, cacheRead: 60 })], new ModelError('transport'));
  const record = failedRecord(await terminal(protocol, { signal: new AbortController().signal }));
  const totals = usageView(snapshotOf([[`attempt:${REF}:1`, record]]), 1).totals;
  assert.equal(totals.attempts, 1);
  // A failure confirms no total, so the attempt stays incomplete by contract.
  assert.equal(totals.incompleteAttempts, 1);
  assert.equal(totals.tokens.total, null);
  assert.deepEqual(totals.tokens.input, { observed: 100, reportedAttempts: 1, finalAttempts: 0 });
  assert.deepEqual(totals.tokens.cacheRead, { observed: 60, reportedAttempts: 1, finalAttempts: 0 });
  // The cache sample needs both parts finally confirmed; an observed value is not a hit rate.
  assert.deepEqual(totals.cache, {
    eligibleAttempts: 0,
    eligibleInputTokens: 0,
    hitTokens: 0,
    hitRate: null,
    attemptCoverage: 0,
    // No attempt finally confirms its input, so no input coverage is defined.
    inputCoverage: null,
    nonReadInputTokens: null,
  });
});

test('a failed attempt with a confirmed input counts its final field but stays incomplete', async () => {
  const protocol = new StreamThenFail([usageEvent({ input: 100, cacheRead: 60 }, ['input', 'cacheRead'])], new ModelError('transport'));
  const record = failedRecord(await terminal(protocol, { signal: new AbortController().signal }));
  const totals = usageView(snapshotOf([[`attempt:${REF}:1`, record]]), 1).totals;
  assert.deepEqual(totals.tokens.input, { observed: 100, reportedAttempts: 1, finalAttempts: 1 });
  // output was never reported, so the complete total is still unknown.
  assert.equal(totals.incompleteAttempts, 1);
  assert.equal(totals.tokens.total, null);
  // The sample qualifies now: both parts are finally confirmed with a known input.
  assert.equal(totals.cache.eligibleAttempts, 1);
  assert.equal(totals.cache.hitRate, 0.6);
});

test('a failed attempt with usage replays from a cold journal', async () => {
  const protocol = new StreamThenFail([usageEvent({ input: 25, output: 5 }, ['input'])], new ModelError('transport'));
  const record = failedRecord(await terminal(protocol, { signal: new AbortController().signal }));
  const directory = mkdtempSync(join(tmpdir(), 'solaris-a15-replay-'));
  const path = join(directory, 'session.jsonl');
  try {
    const writer = new Journal(path);
    writer.append([{ id: `attempt:${REF}:1`, value: record }]);
    writer.close();
    // One submitted fact: the failure terminal carries its usage in the same line.
    assert.equal(readFileSync(path, 'utf8').trimEnd().split('\n').length, 1);

    const reopened = new Journal(path);
    const stored = reopened.records.get(`attempt:${REF}:1`) as Record<string, unknown>;
    assert.deepEqual(stored.usage, { input: 25, output: 5 });
    assert.deepEqual(stored.finalFields, ['input']);
    assert.equal(reopened.seq, 1);
    reopened.close();
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
});

test('a retry keeps both attempts and the failed one still counts', async () => {
  const failing = new StreamThenFail([usageEvent({ input: 40, output: 10 })], new ModelError('transport'));
  const failed = failedRecord(await terminal(failing, { signal: new AbortController().signal }));
  const succeeding = new StreamThenResult([usageEvent({ input: 40, output: 2 }, ['input', 'output']), resultEvent()]);
  const succeeded = succeededAttempt(await received(succeeding), LATER);
  const retried: AttemptRecord = { ...succeeded, number: 2 };
  const totals = usageView(snapshotOf([['attempt:req-1:1', failed], ['attempt:req-1:2', retried]]), 2).totals;
  assert.equal(totals.attempts, 2);
  assert.deepEqual(totals.tokens.input, { observed: 80, reportedAttempts: 2, finalAttempts: 1 });
  assert.deepEqual(totals.tokens.output, { observed: 12, reportedAttempts: 2, finalAttempts: 1 });
  // One of the two never confirmed input+output, so the complete total stays unknown.
  assert.equal(totals.incompleteAttempts, 1);
  assert.equal(totals.tokens.total, null);
});

// ---------------------------------------- (the real session entry commits it)

/** Every attempt record a session's journal holds, in commit order. */
function committedAttempts(session: Session): Record<string, unknown>[] {
  return [...session.journal.records.entries()]
    .filter(([id]) => id.startsWith('attempt:'))
    .map(([, value]) => value as Record<string, unknown>);
}

test('an interactive turn commits the usage of an attempt that failed', async t => {
  const protocol = new StreamThenFail([usageEvent({ input: 12, output: 3 }, ['input'])], new ModelError('transport'));
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a15-chat-'));
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'transport', retryable: true });

  const attempts = committedAttempts(session);
  assert.deepEqual(attempts.map(record => record.status), ['failed']);
  assert.deepEqual(attempts[0].usage, { input: 12, output: 3 });
  assert.deepEqual(attempts[0].finalFields, ['input']);

  // The same committed snapshot the operator's usage read covers.
  const totals = usageView(session.journal.records, session.journal.seq).totals;
  assert.equal(totals.attempts, 1);
  assert.deepEqual(totals.tokens.input, { observed: 12, reportedAttempts: 1, finalAttempts: 1 });
});

test('an interactive deadline commits the usage reported before the bound', async t => {
  // The real session entry of the deadline shape: the stream reports its usage,
  // then the input's own deadline expires while the provider is still sending.
  // The failed record has to keep what that call already spent.
  class StreamThenExpire implements ProviderProtocol {
    readonly reported = Promise.withResolvers<void>();

    async *stream(_request: unknown, signal: AbortSignal): AsyncGenerator<ModelEvent> {
      yield usageEvent({ input: 33, output: 7 }, ['input']);
      this.reported.resolve();
      await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    }
  }
  const protocol = new StreamThenExpire();
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a15-deadline-'));
  // A wide bound keeps the case deterministic: the observation arrives in the
  // first stream step, so only the timer decides when the attempt ends.
  const server = makeInteractiveServer(dataDir, protocol, { limits: { timeoutMs: 1_000 } });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await protocol.reported.promise;
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });

  const attempts = committedAttempts(session);
  assert.deepEqual(attempts.map(record => [(record.error as { code: string }).code]), [['deadline']]);
  assert.deepEqual(attempts[0].usage, { input: 33, output: 7 });
  assert.deepEqual(attempts[0].finalFields, ['input']);
});

test('a workflow investigation failure commits the usage it reported', async t => {
  // The workflow port path: the investigation round fails mid-stream and its
  // attempt keeps the metrics of the send that produced them.
  class StreamThenDie implements ProviderProtocol {
    async *stream(): AsyncGenerator<ModelEvent> {
      yield usageEvent({ input: 64, output: 11 }, ['input', 'output']);
      throw new Error('provider died mid-stream');
    }
  }
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', tools: [], end: END_SCHEMA } } },
    initial: content => JSON.parse(content) as unknown,
    advance: async (progress, ctx) => {
      ctx.finish({ text: await ctx.investigate('main', 'probe', JSON.stringify(progress.saved)) });
    },
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a15-flow-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new StreamThenDie(),
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', '{"q":1}')).wait()).status, 'failed');

  const attempts = committedAttempts(session);
  assert.deepEqual(attempts.map(record => record.status), ['failed']);
  assert.deepEqual(attempts[0].usage, { input: 64, output: 11 });
  assert.deepEqual(attempts[0].finalFields, ['input', 'output']);
});

test('an interactive turn truncated by the output ceiling does not lose its usage', async t => {
  // The interactive turn commits the attempt with its result and only then runs
  // the completion contract, so a truncated answer keeps its metrics under the
  // succeeded record A13 defines. This guards that cut from losing the spend.
  const protocol = new StreamThenResult([usageEvent({ input: 40, output: 256 }), resultEvent({ text: 'partial', stop: 'length' })]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a15-trunc-'));
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'truncated-output' });

  const attempts = committedAttempts(session);
  assert.equal(attempts.length, 1);
  assert.equal(attempts[0].status, 'succeeded');
  assert.deepEqual(attempts[0].usage, { input: 40, output: 256 });
  // No protocol event confirmed a field here, so the record writes no such key.
  assert.equal('finalFields' in attempts[0], false);
});