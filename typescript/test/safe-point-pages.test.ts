/** S3 safe points: fixed snapshot pagination and busy rewind separation. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { defineInteractiveChannel, createAgentServer, ServiceError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { decodeHistoryCursor, encodeHistoryCursor } from '../src/session/history.js';
import type { Session } from '../src/session/session.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError, `${String(error)} is a service error`);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function workspace(t: TestContext, protocol: ProviderProtocol, authorize: (action: string) => boolean = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-safe-points-'));
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.', sampling: { maxOutputTokens: 256 },
  });
  let server: AgentServer | null = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: access => authorize(access.action),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => {
    if (server !== null) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  return {
    dataDir,
    sessionId,
    session,
    async replaceServer(nextProtocol: ProviderProtocol): Promise<Session> {
      if (server === null) throw new Error('workspace server was already replaced');
      const previous = server;
      server = null;
      await previous.close();
      server = createAgentServer({
        dataDir,
        channels: [channel],
        providers: [PROVIDER],
        authorize: access => authorize(access.action),
        resolveCredential: () => 'secret',
        protocol: nextProtocol,
      }) as AgentServer;
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

async function complete(session: Session, requestId: string, content: string): Promise<void> {
  assert.equal((await (await session.submit(requestId, content)).wait()).status, 'completed');
  await session.whenIdle();
}

class HoldSecondTurn implements ProviderProtocol {
  calls = 0;
  readonly secondStarted = Promise.withResolvers<void>();
  private readonly secondGate = Promise.withResolvers<void>();

  release(): void {
    this.secondGate.resolve();
  }

  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    if (this.calls === 2) {
      this.secondStarted.resolve();
      await this.secondGate.promise;
    }
    yield { type: 'result', text: 'done', stop: 'stop' };
  }
}

test('safe-point pages stay on their captured branch through append, rewind and cold reopen', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const space = workspace(t, protocol);
  const session = space.session;
  await complete(session, 'first', 'first');

  const first = session.safePoints({ limit: 1 });
  assert.equal(first.items.length, 1);
  assert.ok(first.cursor !== null, 'a page with further points returns a continuation token');
  const firstCursor: string = first.cursor;
  const second = session.safePoints({ cursor: firstCursor, limit: 1 });
  assert.deepEqual(second.items.map(point => point.kind), ['interactive-turn']);
  assert.equal(second.cursor, null);

  await complete(session, 'later', 'later');
  const appended = session.safePoints();
  assert.equal(appended.items.length, 3, 'append adds a point to current branch history');
  assert.ok(appended.branch !== null);
  assert.ok(second.branch !== null);
  session.rewind({ operationId: 'safe-point-snapshot', pointId: second.items[0].pointId, expectedHead: appended.branch });
  assert.ok(second.untilCommit < session.journal.seq, 'the old page retains its physical upper bound');
  assert.deepEqual(session.safePoints({ cursor: firstCursor, limit: 1 }), second, 'the old cursor is independent of current');

  const reopened = await space.replaceServer(new FakeProtocol());
  assert.deepEqual(reopened.safePoints({ cursor: firstCursor, limit: 1 }), second, 'cold reopen resolves the same old snapshot');
});

test('an in-flight turn leaves its previously committed point visible while rewind stays busy', async t => {
  const protocol = new HoldSecondTurn();
  t.after(() => protocol.release());
  const space = workspace(t, protocol);
  const session = space.session;
  await complete(session, 'first', 'first');
  const settled = session.safePoints();
  assert.deepEqual(settled.items.map(point => point.kind), ['interactive-start', 'interactive-turn']);

  const submission = await session.submit('second', 'second');
  await protocol.secondStarted.promise;
  const busy = session.safePoints();
  assert.deepEqual(busy.items, settled.items, 'running work does not erase the saved points or publish a new one');
  assert.ok(busy.branch !== null);
  const seq = session.journal.seq;
  assert.throws(
    () => session.rewind({ operationId: 'busy-safe-point', pointId: settled.items[1].pointId, expectedHead: busy.branch! }),
    (error: unknown) => isCode(error, 'rewind-busy', 409),
  );
  assert.equal(session.journal.seq, seq, 'busy rewind writes nothing');

  protocol.release();
  assert.equal((await submission.wait()).status, 'completed');
  await session.whenIdle();
});

test('safe-point cursor bindings, bounds, exhaustion and per-page read authorization', async t => {
  const reads: string[] = [];
  const space = workspace(t, new FakeProtocol(), action => {
    if (action === 'read') reads.push(action);
    return true;
  });
  const session = space.session;
  await complete(session, 'first', 'first');
  reads.length = 0;

  const first = session.safePoints({ limit: 1 });
  assert.ok(first.cursor !== null, 'a page with a further point returns a continuation token');
  const firstCursor: string = first.cursor;
  const cursor = decodeHistoryCursor(firstCursor);
  assert.deepEqual({
    channel: cursor.channel,
    sessionId: cursor.sessionId,
    kind: cursor.kind,
    conversationId: cursor.conversationId,
    branchId: cursor.branchId,
    head: cursor.head,
    untilCommit: cursor.untilCommit,
    nextPosition: cursor.nextPosition,
  }, {
    channel: 'chat', sessionId: space.sessionId, kind: 'safe-points', conversationId: null,
    branchId: first.branch?.branchId, head: first.branch?.head, untilCommit: first.untilCommit, nextPosition: 1,
  });
  const second = session.safePoints({ cursor: firstCursor, limit: 1 });
  assert.equal(second.items.length, 1);
  const exhausted = session.safePoints({ cursor: encodeHistoryCursor({ ...cursor, nextPosition: Number.MAX_SAFE_INTEGER }) });
  assert.deepEqual(exhausted.items, []);
  assert.equal(exhausted.cursor, null);
  assert.deepEqual(reads, ['read', 'read', 'read'], 'each valid page rechecks read authorization');

  for (const limit of [0, 201, 1.5, null, '1']) {
    assert.throws(() => session.safePoints({ limit } as never), (error: unknown) => isCode(error, 'invalid-input'));
  }
  for (const invalidCursor of [
    1,
    '',
    '%%%%',
    encodeHistoryCursor({ ...cursor, nextPosition: -1 }),
    encodeHistoryCursor({ ...cursor, nextPosition: 1.5 }),
    encodeHistoryCursor({ ...cursor, kind: 'messages' }),
    encodeHistoryCursor({ ...cursor, conversationId: 'child' }),
    encodeHistoryCursor({ ...cursor, sessionId: randomUUID() }),
    encodeHistoryCursor({ ...cursor, channel: 'other' }),
    encodeHistoryCursor({ ...cursor, untilCommit: session.journal.seq + 1 }),
  ]) {
    assert.throws(
      () => session.safePoints({ cursor: invalidCursor as string }),
      (error: unknown) => isCode(error, 'invalid-cursor'),
    );
  }
  assert.throws(
    () => session.safePoints({ cursor: firstCursor, branch: 'not-a-branch' }),
    (error: unknown) => isCode(error, 'invalid-cursor'),
    'a contradictory explicit branch is rejected before branch lookup',
  );
  assert.throws(
    () => session.safePoints({ branch: 'not-a-branch' }),
    (error: unknown) => isCode(error, 'invalid-branch-id'),
  );
});
