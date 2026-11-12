/** A15-TS2: which layer owns an attempt's terminal, and which owns the turn's.

    One attempt record is the fact of one model call, so its terminal follows
    what that call produced on the wire: a stream that ends without a result, or
    a result that breaks the protocol shape, is a failed attempt carrying what
    the send already observed. Every judgement the SDK's own turn layer makes
    about a received result — the completion contract of the channel, and
    whether the turn can dispatch the tool calls it received — is a turn
    outcome, not an attempt outcome: the call itself succeeded, so the record
    stays `succeeded` with the metrics it reported and only the turn fails.

    Both sides are asserted here through the public session entry. This is also
    python's rule (`succeeded_attempt` is committed before the handler queues
    the text through `stop_text`, while a result that never arrives fails inside
    `run_attempt`), so a refusal by the turn layer leaves the same `succeeded`
    record in both SDKs. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { AttemptRecord } from '../src/core/model/attempt.js';
import type { ModelEvent, ModelResult, ProviderProtocol, Usage, UsageField } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { FakeProtocol, makeInteractiveServer, PRINCIPAL } from './fakes.js';

type Succeeded = Extract<AttemptRecord, { status: 'succeeded' }>;
type Failed = Extract<AttemptRecord, { status: 'failed' }>;

/** One usage report; the `finalFields` key is absent unless the event confirms. */
function usageEvent(values: Usage, fields?: UsageField[]): ModelEvent {
  return { type: 'usage', usage: values, ...(fields === undefined ? {} : { finalFields: fields }) };
}

/** One result event, shaped as a protocol reports it. */
function resultEvent(extra: Partial<ModelResult> = {}): ModelEvent {
  return { type: 'result', text: 'answer', stop: 'stop', ...extra };
}

/** A protocol that reports its events and then ends the stream as they are. */
class Reported implements ProviderProtocol {
  private readonly events: readonly ModelEvent[];

  constructor(events: readonly ModelEvent[]) {
    this.events = events;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    for (const event of this.events) yield event;
  }
}

/** The committed terminal of every attempt, in journal order. */
function attempts(session: Session): AttemptRecord[] {
  return [...session.journal.records.entries()]
    .filter(([id]) => id.startsWith('attempt:'))
    .map(([, value]) => value as AttemptRecord);
}

/** The one committed attempt, asserted to have succeeded. */
function succeeded(committed: readonly AttemptRecord[]): Succeeded {
  assert.deepEqual(committed.map(record => record.status), ['succeeded']);
  const [record] = committed;
  assert.ok(record?.status === 'succeeded');
  return record;
}

/** The one committed attempt, asserted to have failed. */
function failed(committed: readonly AttemptRecord[]): Failed {
  assert.deepEqual(committed.map(record => record.status), ['failed']);
  const [record] = committed;
  assert.ok(record?.status === 'failed');
  return record;
}

/** Run one interactive session over its own data directory, then clean up. */
async function withSession(t: TestContext, protocol: ProviderProtocol, body: (session: Session) => Promise<void>): Promise<void> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-a15ts2-'));
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await body(session);
}

test('tool calls a turn cannot dispatch keep a succeeded attempt and its metrics', async t => {
  // The result is protocol-valid and carries the observation of the send; only
  // the turn refuses it, because this channel declared no tool face to run.
  const toolCalls = [{ id: 'c1', name: 'echo', arguments: '{"text":"x"}' }];
  const protocol = new Reported([usageEvent({ input: 12, output: 3 }, ['input']), resultEvent({ text: '', stop: 'tools', toolCalls })]);
  await withSession(t, protocol, async session => {
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'unexpected-tool-call' });

    const record = succeeded(attempts(session));
    assert.deepEqual(record.usage, { input: 12, output: 3 });
    assert.deepEqual(record.finalFields, ['input']);
  });
});

test('a tool stop without calls keeps a succeeded attempt and fails the turn', async t => {
  // The completion contract refuses a stop that has no answer text to publish;
  // the attempt still records the call that produced the result, as python does.
  const protocol = new Reported([usageEvent({ input: 5, output: 7 }), resultEvent({ stop: 'tools' })]);
  await withSession(t, protocol, async session => {
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'unexpected-tool-call' });

    const record = succeeded(attempts(session));
    assert.deepEqual(record.usage, { input: 5, output: 7 });
    assert.equal('finalFields' in record, false);
  });
});

test('a stream that ends without a result is a failed attempt', async t => {
  // Nothing arrived to accept or refuse, so the failure belongs to the call
  // itself: the attempt is failed and still keeps what the send observed.
  const protocol = new Reported([usageEvent({ input: 9 })]);
  await withSession(t, protocol, async session => {
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'failed', code: 'invalid-stream', retryable: false });

    const record = failed(attempts(session));
    assert.deepEqual(record.error, { code: 'invalid-stream' });
    assert.deepEqual(record.usage, { input: 9 });
  });
});

test('a valid result still completes with its succeeded attempt', async t => {
  // The success path keeps A13's fold: the record carries the text, its stop and
  // the fields a protocol event confirmed.
  const protocol = new Reported([usageEvent({ input: 4, output: 2 }, ['input', 'output']), resultEvent({ text: 'ok' })]);
  await withSession(t, protocol, async session => {
    assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'ok' });

    const record = succeeded(attempts(session));
    assert.equal(record.text, 'ok');
    assert.equal(record.stop, 'stop');
    assert.deepEqual(record.usage, { input: 4, output: 2 });
    assert.deepEqual([...(record.finalFields ?? [])].sort(), ['input', 'output']);
  });
});
