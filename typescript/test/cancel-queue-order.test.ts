/** A turn-addressed preserve cancel advances queued inputs in admission order. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { lastContent, makeInteractiveServer, PRINCIPAL } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Gate = { entered: Promise<void>; markEntered: () => void; released: Promise<void>; release: () => void };
type InputTimes = { acceptedAt: unknown; deadlineAt: unknown };

function gate(): Gate {
  const entered = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  return { entered: entered.promise, markEntered: entered.resolve, released: released.promise, release: released.resolve };
}

/** Hold each model dispatch independently; call 1 also exits promptly on cancel. */
class GatedProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  private readonly gates = new Map<number, Gate>();

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const callNumber = this.requests.push(request);
    const current = this.forCall(callNumber);
    current.markEntered();

    const aborted = Promise.withResolvers<void>();
    const onAbort = (): void => aborted.resolve();
    if (signal.aborted) onAbort();
    else signal.addEventListener('abort', onAbort, { once: true });
    try {
      const outcome = await Promise.race([
        current.released.then(() => 'released' as const),
        aborted.promise.then(() => 'aborted' as const),
      ]);
      if (outcome === 'aborted') throw new Error('provider aborted');
    } finally {
      signal.removeEventListener('abort', onAbort);
    }

    yield { type: 'result', text: `answer:${lastContent(request)}`, stop: 'stop' };
  }

  waitForCall(callNumber: number): Promise<void> {
    return this.forCall(callNumber).entered;
  }

  release(callNumber: number): void {
    this.forCall(callNumber).release();
  }

  private forCall(callNumber: number): Gate {
    const existing = this.gates.get(callNumber);
    if (existing !== undefined) return existing;
    const created = gate();
    this.gates.set(callNumber, created);
    return created;
  }
}

function bounded<T>(waiting: Promise<T>, label: string, timeoutMs = 2_000): Promise<T> {
  const timeout = Promise.withResolvers<T>();
  const handle = setTimeout(() => timeout.reject(new Error(`${label} did not settle in ${timeoutMs} ms`)), timeoutMs);
  void waiting.then(timeout.resolve, timeout.reject);
  return timeout.promise.finally(() => clearTimeout(handle));
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function latest(lines: JournalLine[], id: string): Record<string, unknown> {
  const value = values(lines, id).at(-1);
  assert.ok(value !== undefined, `journal must contain ${id}`);
  return value;
}

function admittedTimes(lines: JournalLine[], requestId: string): InputTimes {
  const input = latest(lines, `input:${requestId}`);
  assert.equal(typeof input.acceptedAt, 'string');
  assert.equal(typeof input.deadlineAt, 'string');
  return { acceptedAt: input.acceptedAt, deadlineAt: input.deadlineAt };
}

function assertTimesUnchanged(lines: JournalLine[], requestId: string, original: InputTimes): void {
  const records = values(lines, `input:${requestId}`);
  assert.ok(records.length > 0, `journal must retain input:${requestId}`);
  for (const record of records) {
    assert.equal(record.acceptedAt, original.acceptedAt, `${requestId} acceptedAt must stay at admission`);
    assert.equal(record.deadlineAt, original.deadlineAt, `${requestId} deadlineAt must stay at admission`);
  }
}

test('named preserve cancel promotes inverse-lexical request ids FIFO without refreshing input times', async t => {
  const protocol = new GatedProtocol();
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-cancel-queue-order-'));
  const server: AgentServer = makeInteractiveServer(dataDir, protocol, { limits: { timeoutMs: 60_000 } });
  t.after(async () => {
    try {
      await bounded(server.close(), 'server.close');
    } finally {
      rmSync(dataDir, { recursive: true, force: true });
    }
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });

  const first = await bounded(session.submit('r1', 'first'), 'submit r1');
  await bounded(protocol.waitForCall(1), 'r1 dispatch');
  const fifoFirst = await bounded(session.submit('z-first', 'fifo-first'), 'submit z-first');
  const fifoSecond = await bounded(session.submit('a-second', 'fifo-second'), 'submit a-second');
  assert.ok('z-first' > 'a-second', 'request ids deliberately sort opposite to admission order');

  const queuedLines = journalLines(dataDir, session);
  assert.equal(latest(queuedLines, 'input:z-first').status, 'queued');
  assert.equal(latest(queuedLines, 'input:a-second').status, 'queued');
  const originalTimes = new Map([
    ['z-first', admittedTimes(queuedLines, 'z-first')],
    ['a-second', admittedTimes(queuedLines, 'a-second')],
  ]);
  const active = latest(queuedLines, 'input:r1');
  assert.equal(typeof active.turnId, 'string');

  assert.deepEqual(
    await bounded(session.cancel(active.turnId as string, { queue: 'preserve' }), 'cancel r1 by turnId'),
    { status: 'cancelled' },
  );
  assert.deepEqual(await bounded(first.wait(), 'r1 result'), { status: 'cancelled' });

  await bounded(protocol.waitForCall(2), 'z-first dispatch');
  assert.deepEqual(protocol.requests.map(lastContent), ['first', 'fifo-first']);
  assert.equal(protocol.requests.length, 2, 'a-second cannot dispatch while z-first is held');
  const promotedLines = journalLines(dataDir, session);
  assert.equal(latest(promotedLines, 'input:z-first').status, 'included');
  assert.equal(latest(promotedLines, 'input:a-second').status, 'queued');

  protocol.release(2);
  assert.deepEqual(await bounded(fifoFirst.wait(), 'z-first result'), { status: 'completed', output: 'answer:fifo-first' });
  await bounded(protocol.waitForCall(3), 'a-second dispatch');
  assert.deepEqual(protocol.requests.map(lastContent), ['first', 'fifo-first', 'fifo-second']);
  assert.equal(latest(journalLines(dataDir, session), 'input:a-second').status, 'included');

  protocol.release(3);
  assert.deepEqual(await bounded(fifoSecond.wait(), 'a-second result'), { status: 'completed', output: 'answer:fifo-second' });

  const lines = journalLines(dataDir, session);
  const stopBatch = lines.find(line => line.changes.some(change => change.id === 'stop'))?.changes;
  assert.ok(stopBatch !== undefined, 'the named stop decision must be committed');
  const stop = stopBatch.find(change => change.id === 'stop')?.value;
  assert.equal(stop?.requestId, 'r1');
  assert.equal(stop?.queue, 'preserve');
  assert.deepEqual(
    stopBatch.filter(change => change.id.startsWith('input:') && change.value.status === 'discarded'),
    [],
    'the preserve stop batch contains no discarded input',
  );
  assert.deepEqual(values(lines, `turn:${active.turnId}`).map(turn => turn.status), ['running', 'cancelled']);
  assert.deepEqual(values(lines, 'turn:' + latest(lines, 'input:z-first').turnId).map(turn => turn.status), ['running', 'completed']);
  assert.deepEqual(values(lines, 'turn:' + latest(lines, 'input:a-second').turnId).map(turn => turn.status), ['running', 'completed']);
  assertTimesUnchanged(lines, 'z-first', originalTimes.get('z-first') as InputTimes);
  assertTimesUnchanged(lines, 'a-second', originalTimes.get('a-second') as InputTimes);
});
