/** Stop priority, deadline and blocked-authorization tests (aligned with python/tests/test_cancel.py). */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineGenerationChannel, ServiceError } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { Authorize } from '../src/session/session.js';
import { FakeProtocol, makeServer, PendingProtocol, PRINCIPAL } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Harness = { server: AgentServer; dataDir: string; session: Session };

/** Authorize everything except execute, which follows the given decision. */
function executeDecision(decision: boolean | null): Authorize {
  return access => (access.action === 'execute' ? decision : true);
}

/** Open a fresh server and the standard generation session. */
function start(t: TestContext, make: (dataDir: string) => AgentServer): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-cancel-'));
  const server = make(dataDir);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, dataDir, session };
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'gen', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function ids(lines: JournalLine[]): string[] {
  return lines.flatMap(line => line.changes).map(change => change.id);
}

test('cancel in flight keeps cancelled against a late result', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { readOutput: text => ({ text: text.toUpperCase() }) }));
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  assert.equal(session.view().status, 'cancelled');
  const lines = journalLines(dataDir, session);
  assert.deepEqual(values(lines, 'stop').map(value => value.status), ['cancelled']);
  assert.equal(values(lines, 'stop')[0].requestId, 'r1');
  assert.deepEqual(values(lines, 'input:r1').map(value => value.status), ['accepted', 'cancelled']);
  // The attempt was registered as pending before dispatch; the abandoned
  // stream never confirmed its stop, so it closes as stop-unknown and the
  // late result cannot turn it into a success.
  const attemptId = ids(lines).find(id => id.startsWith('attempt:'));
  assert.equal(new Set(ids(lines).filter(id => id.startsWith('attempt:'))).size, 1);
  assert.deepEqual(values(lines, attemptId ?? 'attempt:missing').map(value => value.status), ['pending', 'failed']);
  assert.deepEqual((values(lines, attemptId ?? 'attempt:missing').at(-1) as Record<string, unknown>).error, { code: 'stop-unknown' });
  protocol.release();
  await submission.join(1_000);
  assert.equal(protocol.cancelled, true);
  assert.equal(protocol.calls, 1);
});

test('cancel after completion returns completed', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { readOutput: text => ({ text: text.toUpperCase() }) }));
  const submission = await session.submit('r1', 'hello');
  assert.equal((await submission.wait()).status, 'completed');
  assert.deepEqual(await session.cancel(), { status: 'completed', output: { text: 'ANSWER' } });
  assert.equal(session.view().status, 'completed');
  assert.deepEqual(values(journalLines(dataDir, session), 'stop'), []);
  assert.equal(protocol.calls, 1);
});

test('deadline expiry during the wait fails with deadline', async t => {
  const protocol = new PendingProtocol();
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { limits: { timeoutMs: 300 } }));
  const submission = await session.submit('r1', 'hello');
  // Wait for the dispatch first, so this case is the in-flight expiry and not the pre-dispatch one.
  await protocol.started.promise;
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });
  assert.equal(protocol.cancelled, true);
  assert.equal(session.view().status, 'failed');
  const lines = journalLines(dataDir, session);
  const attempts = values(lines, ids(lines).find(id => id.startsWith('attempt:')) ?? 'attempt:missing');
  assert.deepEqual(attempts.map(attempt => attempt.status), ['pending', 'failed']);
  assert.equal(attempts[1].startedAt, attempts[0].startedAt);
  assert.deepEqual(attempts[1].error, { code: 'deadline' });
  const terminal = values(lines, 'input:r1').at(-1) as Record<string, unknown>;
  assert.equal(terminal.status, 'failed');
  assert.equal(terminal.code, 'deadline');
  assert.equal(typeof terminal.deadlineAt, 'string');
});

test('expired deadline before dispatch skips the model call', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const slow: Authorize = access => {
    if (access.action === 'execute') {
      const until = Date.now() + 20;
      while (Date.now() < until) {
        // A synchronous host callback that outlasts the declared deadline.
      }
    }
    return true;
  };
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { authorize: slow, limits: { timeoutMs: 10 } }));
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });
  assert.equal(protocol.calls, 0);
  const lines = journalLines(dataDir, session);
  assert.deepEqual(ids(lines).filter(id => id.startsWith('attempt:')), []);
  assert.equal((values(lines, 'input:r1').at(-1) as Record<string, unknown>).code, 'deadline');
});

test('unknown execute authorization blocks instead of failing', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { authorize: executeDecision(null) }));
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(session.view().status, 'blocked');
  assert.equal(protocol.calls, 0);
  const terminal = values(journalLines(dataDir, session), 'input:r1').at(-1) as Record<string, unknown>;
  assert.equal(terminal.status, 'blocked');
  assert.equal(terminal.code, 'authorization-unavailable');
});

test('denied execute authorization fails with forbidden', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { session } = start(t, dir => makeServer(dir, protocol, { authorize: executeDecision(false) }));
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(session.view().status, 'failed');
  assert.equal(protocol.calls, 0);
});

test('cancel after blocked saves the stop decision', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { session } = start(t, dir => makeServer(dir, protocol, { authorize: executeDecision(null) }));
  const submission = await session.submit('r1', 'hello');
  assert.equal((await submission.wait()).status, 'blocked');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  assert.equal(session.view().status, 'cancelled');
});

test('close stops waiting and keeps the recoverable checkpoint', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-cancel-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const server = makeServer(dataDir, protocol);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  await server.close();
  assert.equal(protocol.cancelled, true);
  const lines = journalLines(dataDir, session);
  // The checkpoint stays accepted: close is not a business cancel and writes
  // no stop decision or terminal input record.
  assert.equal((values(lines, 'input:r1').at(-1) as Record<string, unknown>).status, 'accepted');
  const attemptId = ids(lines).find(id => id.startsWith('attempt:'));
  assert.equal(new Set(ids(lines).filter(id => id.startsWith('attempt:'))).size, 1);
  assert.deepEqual(values(lines, attemptId ?? 'attempt:missing').map(value => value.status), ['pending', 'failed']);
  assert.deepEqual((values(lines, attemptId ?? 'attempt:missing').at(-1) as Record<string, unknown>).error, { code: 'stop-unknown' });
  assert.deepEqual(ids(lines).filter(id => id === 'stop'), []);
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'stop-unknown' });
  protocol.release();
  await submission.join(1_000);
});

test('cancel without an accepted input is rejected', async t => {
  const { session } = start(t, dir => makeServer(dir, new FakeProtocol()));
  await assert.rejects(session.cancel(), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'nothing-to-cancel');
    return true;
  });
});

test('a provider that ignores the abort cannot outlast cancel', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = start(t, dir => makeServer(dir, protocol, { limits: { timeoutMs: 60_000 } }));
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const cancelled = await session.cancel();
  assert.deepEqual(cancelled, { status: 'cancelled' });
  const lines = journalLines(dataDir, session);
  const attempts = ids(lines).filter(id => id.startsWith('attempt:'));
  assert.deepEqual(values(lines, attempts[0]).map(value => value.status), ['pending', 'failed']);
  assert.deepEqual((values(lines, attempts[0]).at(-1) as Record<string, unknown>).error, { code: 'stop-unknown' });
  protocol.release();
  await submission.join(1_000);
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  assert.equal(session.view().status, 'cancelled');
});

test('a saved stop decision outranks a later grant of authority', async t => {
  let decision: boolean | null = null;
  const protocol = new FakeProtocol({ text: 'answer' });
  const { session } = start(t, dir => makeServer(dir, protocol, { authorize: access => (access.action === 'execute' ? decision : true) }));
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  decision = true;
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  assert.equal(protocol.calls, 0);
});

test('channel limits reject a non-positive timeout', async t => {
  assert.throws(() => defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    limits: { timeoutMs: 0 },
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-limits');
    return true;
  });
});

test('a saved stop decision survives restart and is never re-executed', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-cancel-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const protocol = new PendingProtocol({ swallowCancel: true });
  const first = makeServer(dataDir, protocol);
  const sessionId = randomUUID();
  const session = first.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  const cancelling = session.cancel();
  protocol.release();
  assert.deepEqual(await cancelling, { status: 'cancelled' });
  await first.close();
  const secondProtocol = new FakeProtocol({ text: 'other' });
  const reopened = makeServer(dataDir, secondProtocol);
  const restored = reopened.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'cancelled');
  const again = await restored.submit('r1', 'hello');
  assert.deepEqual(await again.wait(), { status: 'cancelled' });
  assert.equal(secondProtocol.calls, 0);
  assert.deepEqual(await restored.cancel(), { status: 'cancelled' });
  await reopened.close();
});