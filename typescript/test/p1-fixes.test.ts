/** P1 fix regressions: recovery stop priority, replay shape, attempt order,
crash terminals, admission ordering, bounded close cleanup, limits. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineGenerationChannel, ServiceError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { Journal } from '../src/storage/journal.js';
import type { Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, ScriptProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-p1-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function line(seq: number, changes: { id: string; value: unknown }[]): string {
  return `${JSON.stringify({ version: 1, seq, changes })}\n`;
}

function sessionLine(sessionId: string): string {
  return line(1, [{ id: 'session', value: { sessionId, channel: 'gen', kind: 'generation', owner: PRINCIPAL, createdAt: '2026-01-01T00:00:00Z' } }]);
}

function writeJournal(dataDir: string, sessionId: string, text: string): void {
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  writeFileSync(join(dataDir, 'gen', `${sessionId}.jsonl`), text, 'utf8');
}

function readLines(path: string): JournalLine[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(row => JSON.parse(row) as JournalLine);
}

function journalLines(dataDir: string, session: Session, channel = 'gen'): JournalLine[] {
  return readLines(join(dataDir, channel, `${session.sessionId}.jsonl`));
}

function changes(lines: JournalLine[], prefix: string): { id: string; value: Record<string, unknown> }[] {
  return lines.flatMap(row => row.changes).filter(change => change.id.startsWith(prefix));
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(row => row.changes).filter(change => change.id === id).map(change => change.value);
}

test('P1-1: a saved stop finishes the interrupted input as cancelled, not a false success', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const accepted = { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' };
  writeJournal(dataDir, sessionId, sessionLine(sessionId)
    + line(2, [{ id: 'stop', value: { status: 'cancelled', requestedAt: '2026-01-01T00:00:02Z' } }])
    + line(3, [{ id: 'input:r1', value: accepted }]));
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(session.view().status, 'accepted');
  const submission = await session.submit('r1', 'hello');
  assert.equal(session.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  assert.equal(session.view().status, 'cancelled');
  const terminal = values(journalLines(dataDir, session), 'input:r1').at(-1);
  assert.equal(terminal?.status, 'cancelled');
  assert.equal(terminal?.cancelledAt, '2026-01-01T00:00:02Z');
  await server.close();
});

test('P1-1: a saved stop naming another input does not cancel this one', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const accepted = { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' };
  writeJournal(dataDir, sessionId, sessionLine(sessionId)
    + line(2, [{ id: 'stop', value: { status: 'cancelled', requestId: 'r0', requestedAt: '2026-01-01T00:00:02Z' } }])
    + line(3, [{ id: 'input:r1', value: accepted }]));
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.equal(session.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'result-unknown' });
  const terminal = values(journalLines(dataDir, session), 'input:r1').at(-1);
  assert.equal(terminal?.status, 'failed');
  await server.close();
});

test('P1-2: incomplete or mismatched replayed inputs are corrupt-session, never a bare TypeError', async t => {
  const cases: Record<string, unknown> = {
    'no-request-id': { content: 'hello', status: 'failed', code: 'x' },
    'no-status': { requestId: 'r1', content: 'hello' },
    'no-output': { requestId: 'r1', content: 'hello', status: 'completed' },
    'no-code': { requestId: 'r1', content: 'hello', status: 'failed' },
    'id-mismatch': { requestId: 'r2', content: 'hello', status: 'failed', code: 'x' },
  };
  for (const [name, record] of Object.entries(cases)) {
    await t.test(name, async sub => {
      const dataDir = tempDir(sub);
      const sessionId = randomUUID();
      writeJournal(dataDir, sessionId, sessionLine(sessionId) + line(2, [{ id: 'input:r1', value: record }]));
      const server = makeServer(dataDir, new FakeProtocol());
      assert.throws(() => server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), (error: unknown) => {
        assert.ok(error instanceof ServiceError);
        assert.equal(error.code, 'corrupt-session');
        assert.equal(error.status, 503);
        return true;
      });
      await server.close();
    });
  }
});

/** Protocol double that reads the journal at dispatch time. */
class WatchingProtocol implements ProviderProtocol {
  seen: { id: string; value: Record<string, unknown> }[] = [];

  constructor(private readonly path: string) {}

  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.seen = changes(readLines(this.path), 'attempt:');
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

test('P1-3: the attempt is registered as pending before the model call is sent', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  const journalPath = join(dataDir, 'gen', `${sessionId}.jsonl`);
  const watching: WatchingProtocol = new WatchingProtocol(journalPath);
  const server = makeServer(dataDir, watching);
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'answer' });
  const dispatched = watching.seen.filter(change => change.id.startsWith('attempt:'));
  assert.equal(dispatched.length, 1);
  assert.equal(dispatched[0].value.status, 'pending');
  const lines = journalLines(dataDir, session);
  const completed = values(lines, dispatched[0].id);
  assert.deepEqual(completed.map(value => value.status), ['pending', 'succeeded']);
  assert.equal(completed.at(-1)?.startedAt, dispatched[0].value.startedAt);
  await server.close();
});

/** Protocol double whose dispatch crashes with a value outside the error contracts. */
class CrashingProtocol implements ProviderProtocol {
  calls = 0;

  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    throw 'host callback crashed';
  }
}

test('P1-4: an unexpected crash still persists the internal-error terminal', async t => {
  const dataDir = tempDir(t);
  const protocol = new CrashingProtocol();
  const server = makeServer(dataDir, protocol);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'internal-error' });
  const terminal = values(journalLines(dataDir, session), 'input:r1').at(-1);
  assert.equal(terminal?.status, 'failed');
  assert.equal(terminal?.code, 'internal-error');
  assert.equal(session.view().status, 'failed');
  await server.close();
});

test('P0-2: an interactive turn whose terminal write fails still releases the waiter and closes resources', async t => {
  const dataDir = tempDir(t);
  const protocol = new ScriptProtocol({ holdFirst: true, answer: () => 'fine' });
  const server = makeInteractiveServer(dataDir, protocol);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  await protocol.started.promise;
  // Fault every later write; the turn terminal commit must fail and fall back
  // to the in-memory projection instead of rejecting unhandled.
  const seam = session.journal as unknown as { writeAll: (handle: number, buffer: Buffer) => void };
  seam.writeAll = () => {
    throw new Error('no space left on device');
  };
  protocol.release();
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'storage-failed' });
  await assert.rejects(server.close(), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.throws(() => session.journal.append([{ id: 'attempt:x', value: {} }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'session-closed');
    return true;
  });
  assert.equal(protocol.requests.length, 1);
  assert.throws(() => server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'server-closed');
    return true;
  });
  const reopened = makeInteractiveServer(dataDir, new ScriptProtocol());
  await reopened.close();
});

test('P1-5: a rejected admission leaves no registered submission handle', async t => {
  const dataDir = tempDir(t);
  const protocol = new ScriptProtocol({ holdFirst: true, answer: () => 'fine' });
  const server = makeInteractiveServer(dataDir, protocol);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await session.submit('r1', 'hello');
  await protocol.started.promise;
  const seam = session.journal as unknown as { writeAll: (handle: number, buffer: Buffer) => void };
  seam.writeAll = () => {
    throw new Error('no space left on device');
  };
  await assert.rejects(session.submit('r2', 'again'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.equal(session.submissions.has('r2'), false);
  await assert.rejects(server.close(), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'storage-failed');
    return true;
  });
  assert.equal(session.submissions.has('r2'), false);
  assert.throws(() => session.journal.append([{ id: 'attempt:x', value: {} }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'session-closed');
    return true;
  });
  assert.equal(protocol.requests.length, 1);
  assert.throws(() => server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'server-closed');
    return true;
  });
  const reopened = makeInteractiveServer(dataDir, new ScriptProtocol());
  await reopened.close();
});

test('P1-5: close still closes the journal when settling fails', async t => {
  const dataDir = tempDir(t);
  const server = makeServer(dataDir, new FakeProtocol());
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  await (await session.submit('r1', 'hello')).wait();
  const submission = session.submissions.get('r1') as Submission;
  (submission as { join: () => Promise<boolean> }).join = () => {
    throw new Error('broken join');
  };
  await assert.rejects(server.close(), /broken join/);
  assert.throws(() => session.journal.append([{ id: 'attempt:x', value: {} }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'session-closed');
    return true;
  });
});

test('P1-5: one session failing to close still closes the rest and releases the volume', async t => {
  const dataDir = tempDir(t);
  const server = makeServer(dataDir, new FakeProtocol());
  const first = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const second = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  await (await first.submit('r1', 'hello')).wait();
  await (await second.submit('r1', 'hello')).wait();
  (first as { close: () => Promise<void> }).close = () => {
    throw new Error('broken close');
  };
  await assert.rejects(server.close(), /broken close/);
  assert.throws(() => second.journal.append([{ id: 'attempt:x', value: {} }]), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'session-closed');
    return true;
  });
  first.journal.close();
  const reopened = makeServer(dataDir, new FakeProtocol());
  await reopened.close();
});

test('P1-6: the frozen output limit is the smaller of sampling and model cap', async t => {
  for (const sampling of [{ maxOutputTokens: 4096 }, { maxOutputTokens: 64 }]) {
    await t.test(`sampling ${sampling.maxOutputTokens}`, async sub => {
      const dataDir = tempDir(sub);
      const server = makeServer(dataDir, new FakeProtocol(), { sampling });
      const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
      await (await session.submit('r1', 'hello')).wait();
      const requests = changes(journalLines(dataDir, session), 'request:');
      assert.equal(requests[0].value.maxOutputTokens, Math.min(sampling.maxOutputTokens, 512));
      await server.close();
    });
  }
});

test('P1-7: generation channels reject tool-call limits at declaration time', () => {
  assert.throws(() => defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    limits: { timeoutMs: 0 },
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-limits');
    assert.equal(error.status, 400);
    return true;
  });
  assert.throws(() => defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    limits: { maxToolCalls: 1 },
  }), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-limits');
    return true;
  });
});

test('P1-8: a rejected session releases its journal handle without masking the reason', async t => {
  const dataDir = tempDir(t);
  const sessionId = randomUUID();
  writeJournal(dataDir, sessionId, sessionLine(sessionId) + line(2, [{ id: 'input:r1', value: { requestId: 'r9' } }]));
  const server = makeServer(dataDir, new FakeProtocol());
  const closed: string[] = [];
  const holder = Journal.prototype.close;
  Journal.prototype.close = function (this: Journal) {
    closed.push(this.path);
    return holder.call(this);
  };
  try {
    assert.throws(() => server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL }), (error: unknown) => {
      assert.ok(error instanceof ServiceError);
      assert.equal(error.code, 'corrupt-session');
      return true;
    });
    assert.equal(closed.length, 1);
  } finally {
    Journal.prototype.close = holder;
  }
  await server.close();
});

test('P1-3: an interactive session reopens after a cancelled turn and serves new input', async t => {
  const dataDir = tempDir(t);
  const protocol = new PendingProtocol({ swallowCancel: true });
  const first = makeInteractiveServer(dataDir, protocol);
  const sessionId = randomUUID();
  const session = first.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  await session.submit('r1', 'hello');
  await protocol.started.promise;
  await session.cancel();
  protocol.release();
  await first.close();
  const reopened = makeInteractiveServer(dataDir, new ScriptProtocol());
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'cancelled');
  const next = await restored.submit('r2', 'next');
  assert.deepEqual(await next.wait(), { status: 'completed', output: 'echo:next' });
  await reopened.close();
});
