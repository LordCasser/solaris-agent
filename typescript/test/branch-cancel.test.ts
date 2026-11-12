/** S3 cancellation stays bound to its captured branch and original turn. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { CancelOptions, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

function isCode(error: unknown, code: string, status = 409): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function workspace(t: TestContext, build: (dataDir: string) => AgentServer, channel = 'chat') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-branch-cancel-'));
  const sessionId = randomUUID();
  let server = build(dataDir);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    session: server.createSession({ channel, sessionId, principal: PRINCIPAL }),
    async reopen(): Promise<Session> {
      await server.close();
      server = build(dataDir);
      return server.createSession({ channel, sessionId, principal: PRINCIPAL });
    },
  };
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('cancel test exceeded 3 seconds')), 3000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

function turnId(session: Session, requestId: string): string {
  const input = session.interactive?.inputs.get(requestId);
  assert.ok(input?.turnId !== undefined);
  return input.turnId;
}

test('live cancellation requires its branch and frozen exact turns replay only their own receipt after reopen', async t => {
  const pending = new PendingProtocol();
  const live = workspace(t, dataDir => makeInteractiveServer(dataDir, pending)).session;
  const active = await live.submit('live-A', 'live-A');
  await bounded(pending.started.promise);
  const branch = live.safePoints().branch;
  assert.ok(branch !== null);
  const bytes = readFileSync(live.journal.path);
  await assert.rejects(() => live.cancel(undefined, { branchId: randomUUID() }), error => isCode(error, 'stale-branch'));
  await assert.rejects(() => live.cancel(turnId(live, 'live-A'), { branchId: randomUUID() }), error => isCode(error, 'nothing-to-cancel'));
  for (const branchId of ['', null, 1]) {
    await assert.rejects(() => live.cancel(undefined, { branchId } as unknown as CancelOptions), error => isCode(error, 'invalid-branch-id', 400));
  }
  assert.deepEqual(readFileSync(live.journal.path), bytes);
  assert.equal(pending.cancelled, false);
  assert.deepEqual(await bounded(live.cancel(turnId(live, 'live-A'), { branchId: branch.branchId })), { status: 'cancelled' });
  assert.deepEqual(await bounded(active.wait()), { status: 'cancelled' });
  assert.equal(pending.cancelled, true);

  let cancelDecision: boolean | null = true;
  let cancelChecks = 0;
  const protocol = new ScriptProtocol();
  const space = workspace(t, dataDir => makeInteractiveServer(dataDir, protocol, {
    authorize: access => {
      if (access.action !== 'cancel') return true;
      cancelChecks += 1;
      return cancelDecision;
    },
  }));
  const session = space.session;
  const submitted = await session.submit('A', 'A');
  const original = await bounded(submitted.wait());
  await bounded(session.whenIdle());
  const turnA = turnId(session, 'A');
  const snapshot = session.safePoints();
  assert.ok(snapshot.branch !== null);
  const point = snapshot.items.at(-1);
  assert.ok(point !== undefined);
  const branchA = snapshot.branch.branchId;
  const branchB = session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: snapshot.branch }).branch.branchId;
  const cold = await space.reopen();
  const before = readFileSync(cold.journal.path);
  assert.deepEqual(await cold.cancel(turnA, { branchId: branchA }), original);
  assert.equal(cancelChecks, 1, 'a frozen terminal replay still requires current cancel authority');
  for (const decision of [false, null]) {
    cancelDecision = decision;
    await assert.rejects(() => cold.cancel(turnA, { branchId: branchA }), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
  }
  cancelDecision = true;
  await assert.rejects(() => cold.cancel(turnA, { branchId: branchB }), error => isCode(error, 'nothing-to-cancel'));
  await assert.rejects(() => cold.cancel(), error => isCode(error, 'nothing-to-cancel'));
  await assert.rejects(() => cold.cancel(undefined, { branchId: branchA }), error => isCode(error, 'stale-branch'));
  assert.deepEqual(readFileSync(cold.journal.path), before);
  assert.equal(protocol.requests.length, 1);

  const childStarted = Promise.withResolvers<void>();
  const mainStarted = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let mainCalls = 0;
  const delegatedProtocol: ProviderProtocol = {
    async *stream(request) {
      if (request.payload.messages[0]?.content.includes('Probe child.')) {
        childStarted.resolve();
        await release.promise;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'end-child', name: 'end', arguments: '{"answer":"found"}' }] };
      } else if (mainCalls++ === 0) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create-child', name: 'conversation_create', arguments: '{"key":"probe","target":"probe"}' }] };
      } else {
        mainStarted.resolve();
        await release.promise;
        yield { type: 'result', text: 'done', stop: 'stop' };
      }
    },
  };
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.',
    delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: {
      model: 'prov/text', instructions: 'Probe child.',
      end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] },
    } } },
  });
  const delegated = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol: delegatedProtocol,
    authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer).session;
  t.after(() => release.resolve());
  const parent = await delegated.submit('parent', 'go');
  await bounded(Promise.all([childStarted.promise, mainStarted.promise]));
  const child = [...delegated.journal.records].find(([id]) => id.startsWith('conversation:child:'))?.[1] as { turnId: string } | undefined;
  assert.ok(child !== undefined);
  const delegatedBranch = delegated.safePoints().branch;
  assert.ok(delegatedBranch !== null);
  const childBytes = readFileSync(delegated.journal.path);
  for (const id of [child.turnId, randomUUID()]) {
    await assert.rejects(() => delegated.cancel(id, { branchId: delegatedBranch.branchId }), error => isCode(error, 'nothing-to-cancel'));
  }
  assert.deepEqual(readFileSync(delegated.journal.path), childBytes);
  release.resolve();
  assert.equal((await bounded(parent.wait())).status, 'completed');
});

test('cancel captures before authorization and refuses a synchronous rewind plus new B admission', async t => {
  for (const explicit of [false, true]) {
    const pending = new PendingProtocol();
    let session: Session;
    let nested: Promise<Submission> | undefined;
    let branchB: string | undefined;
    let armed = false;
    const space = workspace(t, dataDir => makeInteractiveServer(dataDir, pending, {
      authorize: access => {
        if (access.action === 'cancel' && armed) {
          armed = false;
          const snapshot = session.safePoints();
          assert.ok(snapshot.branch !== null);
          const point = snapshot.items[0];
          assert.ok(point !== undefined);
          branchB = session.rewind({ operationId: 'authorization-fork', pointId: point.pointId, expectedHead: snapshot.branch }).branch.branchId;
          nested = session.submit('B', 'B');
        }
        return true;
      },
    }));
    session = space.session;
    const branchA = session.safePoints().branch;
    assert.ok(branchA !== null);
    armed = true;
    await assert.rejects(() => session.cancel(undefined, explicit ? { branchId: branchA.branchId } : {}), error => isCode(error, 'stale-branch'));
    assert.ok(nested !== undefined);
    const submission = await bounded(nested);
    await bounded(pending.started.promise);
    assert.equal(session.interactive?.inputs.get('B')?.branchId, branchB);
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(session.interactive?.turns.get(turnId(session, 'B'))?.status, 'running');
    assert.equal(submission.signal.aborted, false);
    assert.equal(pending.cancelled, false);
    pending.release();
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'late' });
    await bounded(session.whenIdle());
  }
});

test('workflow cancellation selects its own branch input while generation and loop keep their original targets', async t => {
  let hold = false;
  let initials = 0;
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const workflow = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => { initials += 1; return { content }; },
    advance: async (progress, ctx) => {
      if (hold) {
        entered.resolve();
        await release.promise;
      } else if (progress.revision === 0) ctx.save({ ready: true });
      else ctx.finish('A-result');
    },
  });
  const space = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [workflow], providers: [PROVIDER], protocol: new FakeProtocol(),
    authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer, 'flow');
  t.after(() => release.resolve());
  const session = space.session;
  const original = await session.submit('A', 'body');
  assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: 'A-result' });
  await bounded(session.whenIdle());
  assert.deepEqual(await session.cancel(), { status: 'completed', output: 'A-result' });
  const snapshot = session.safePoints();
  assert.ok(snapshot.branch !== null);
  const point = snapshot.items.find(item => item.kind === 'workflow-start');
  assert.ok(point !== undefined);
  const branchB = session.rewind({ operationId: 'flow-fork', pointId: point.pointId, expectedHead: snapshot.branch }).branch.branchId;
  const cold = await space.reopen();
  const emptyBytes = readFileSync(cold.journal.path);
  await assert.rejects(() => cold.cancel(), error => isCode(error, 'nothing-to-cancel'));
  await assert.rejects(() => cold.cancel(undefined, { branchId: snapshot.branch!.branchId }), error => isCode(error, 'stale-branch'));
  assert.deepEqual(readFileSync(cold.journal.path), emptyBytes, 'empty B never cancels or returns ancestor A');
  hold = true;
  const continued = await cold.continueWorkflow('B', { branchId: branchB });
  await bounded(entered.promise);
  assert.deepEqual(await bounded(cold.cancel(undefined, { branchId: branchB })), { status: 'cancelled' });
  assert.deepEqual(await bounded(continued.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: 'A-result' });
  const terminalBytes = readFileSync(cold.journal.path);
  assert.deepEqual(await cold.cancel(), { status: 'cancelled' }, 'terminal retry returns B input rather than A result');
  assert.deepEqual(readFileSync(cold.journal.path), terminalBytes);
  assert.equal(initials, 1);

  const generationProtocol = new PendingProtocol();
  const generation = workspace(t, dataDir => makeServer(dataDir, generationProtocol), 'gen').session;
  const input = await generation.submit('generation', 'body');
  await bounded(generationProtocol.started.promise);
  const loop = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('round-result'),
  });
  const ticking = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [loop], providers: [PROVIDER], protocol: new FakeProtocol(),
    authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer, 'tick').session;
  assert.deepEqual(await bounded((await ticking.submit('round', 'body')).wait()), { status: 'completed', output: 'round-result' });
  await bounded(ticking.whenIdle());
  for (const plain of [generation, ticking]) {
    const bytes = readFileSync(plain.journal.path);
    for (const branchId of ['branch', '', null, 1]) {
      await assert.rejects(() => plain.cancel(undefined, { branchId } as unknown as CancelOptions), error => isCode(error, 'unsupported-capability', 400));
    }
    assert.deepEqual(readFileSync(plain.journal.path), bytes);
  }
  assert.equal(generationProtocol.cancelled, false);
  assert.deepEqual(await bounded(generation.cancel()), { status: 'cancelled' });
  assert.deepEqual(await bounded(input.wait()), { status: 'cancelled' });
  await assert.rejects(() => ticking.cancel(undefined, { scope: 'current-turn' }), error => isCode(error, 'nothing-to-cancel'));
  assert.deepEqual(await bounded(ticking.cancel()), { status: 'completed', output: 'round-result' });
  const schedule = ticking.view().loop as { status: string };
  assert.equal(schedule.status, 'stopped');
});
