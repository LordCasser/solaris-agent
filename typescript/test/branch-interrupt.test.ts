/** S3 combined interruption: readable retries and branch-bound atomic admission. */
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
import type { Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, lastContent, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

type Options = Parameters<Session['interruptAndSend']>[2];
type Line = { changes: { id: string; value: Record<string, unknown> }[] };

function isCode(error: unknown, code: string, status = 409): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function turnId(session: Session, requestId: string): string {
  const value = session.interactive?.inputs.get(requestId)?.turnId;
  assert.ok(value !== undefined);
  return value;
}

function workspace(t: TestContext, build: (dataDir: string) => AgentServer, channel = 'chat') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-branch-interrupt-'));
  const sessionId = randomUUID();
  let server = build(dataDir);
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    session: server.createSession({ channel, sessionId, principal: PRINCIPAL }),
    async reopen(): Promise<Session> {
      await bounded(server.close());
      server = build(dataDir);
      return server.createSession({ channel, sessionId, principal: PRINCIPAL });
    },
  };
}

function lines(session: Session): Line[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Line);
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('interrupt test exceeded 5 seconds')), 5000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

test('live interruption binds the new input and queue choice to one stop, including synchronous same-id staging', async t => {
  for (const queue of ['discard', 'preserve'] as const) {
    const protocol = new ScriptProtocol({ holdFirst: true });
    const session = workspace(t, dataDir => makeInteractiveServer(dataDir, protocol)).session;
    t.after(() => protocol.release());
    const active = await session.submit('A', 'question-A');
    await bounded(protocol.started.promise);
    const queued = await session.submit('queued', 'question-queued');
    const branch = session.safePoints().branch;
    assert.ok(branch !== null);
    const sent = await bounded(session.interruptAndSend('next', 'question-next', { branchId: branch.branchId, queue }));
    assert.deepEqual(await bounded(active.wait()), { status: 'cancelled' });
    assert.deepEqual(await bounded(queued.wait()), queue === 'preserve'
      ? { status: 'completed', output: 'echo:question-queued' }
      : { status: 'discarded', code: 'cancelled' });
    assert.deepEqual(await bounded(sent.wait()), { status: 'completed', output: 'echo:question-next' });
    await bounded(session.whenIdle());
    assert.equal(session.interactive?.inputs.get('next')?.branchId, branch.branchId);
    assert.equal(session.interactive?.inputs.get('queued')?.branchId, branch.branchId);
    const stops = lines(session).filter(line => line.changes.some(change => change.id === 'stop'));
    assert.equal(stops.length, 1);
    assert.equal(stops[0].changes.find(change => change.id === 'stop')?.value.requestId, 'A');
    assert.equal(stops[0].changes.find(change => change.id === 'stop')?.value.queue, queue === 'preserve' ? queue : undefined);
    const accepted = stops[0].changes.find(change => change.id === 'input:next');
    assert.equal(accepted?.value.branchId, branch.branchId);
    assert.equal(accepted?.value.status, 'queued');
    assert.equal(stops[0].changes.some(change => change.id === 'input:next' && change.value.status === 'discarded'), false);
    assert.deepEqual(protocol.requests.map(lastContent), queue === 'preserve'
      ? ['question-A', 'question-queued', 'question-next']
      : ['question-A', 'question-next']);
  }

  const protocol = new ScriptProtocol({ holdFirst: true });
  const session = workspace(t, dataDir => makeInteractiveServer(dataDir, protocol)).session;
  t.after(() => protocol.release());
  const active = await session.submit('A', 'question-A');
  await bounded(protocol.started.promise);
  const branch = session.safePoints().branch;
  assert.ok(branch !== null);
  const previous = clock();
  let armed = true;
  let nested: Promise<Submission> | undefined;
  useClock({
    now: () => {
      if (armed) {
        armed = false;
        nested = session.interruptAndSend('same', 'nested', { branchId: branch.branchId });
      }
      return previous.now();
    },
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  });
  let outer: Submission;
  try {
    outer = await bounded(session.interruptAndSend('same', 'outer', { branchId: branch.branchId }));
  } finally {
    useClock(previous);
  }
  assert.ok(nested !== undefined);
  assert.equal(outer, await bounded(nested));
  assert.deepEqual(await bounded(active.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded(outer.wait()), { status: 'completed', output: 'echo:nested' });
  await bounded(session.whenIdle());
  assert.equal(lines(session).filter(line => line.changes.some(change => change.id === 'stop')).length, 1);
  assert.equal(session.interactive?.inputs.get('same')?.content, 'nested');
});

test('old ids require current cancel and read after cold branch switch, while exact targets stay in the main branch', async t => {
  let readDecision: boolean | null | undefined = true;
  let cancelDecision: boolean | null = true;
  let reads = 0;
  let cancels = 0;
  let reenter: (() => void) | undefined;
  const fast = new ScriptProtocol();
  const held = new ScriptProtocol({ holdFirst: true });
  t.after(() => held.release());
  const protocol: ProviderProtocol = {
    async *stream(request) { yield* (lastContent(request) === 'B' ? held : fast).stream(request); },
  };
  const space = workspace(t, dataDir => makeInteractiveServer(dataDir, protocol, {
    authorize: access => {
      if (access.action === 'read') { reads += 1; return readDecision; }
      if (access.action === 'cancel') {
        cancels += 1;
        const callback = reenter;
        reenter = undefined;
        callback?.();
        return cancelDecision;
      }
      return true;
    },
  }));
  const session = space.session;
  const original = await session.interruptAndSend('A', 'A');
  assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: 'echo:A' });
  await bounded(session.whenIdle());
  const turnA = turnId(session, 'A');
  const snapshot = session.safePoints();
  assert.ok(snapshot.branch !== null);
  const point = snapshot.items.at(-1);
  assert.ok(point !== undefined);
  const branchA = snapshot.branch.branchId;
  const branchB = session.rewind({ operationId: 'to-B', pointId: point.pointId, expectedHead: snapshot.branch }).branch.branchId;
  const cold = await space.reopen();
  const old = cold.submissions.get('A');
  assert.ok(old !== undefined);
  const b = await cold.submit('B', 'B');
  await bounded(held.started.promise);
  const before = readFileSync(cold.journal.path);
  for (const options of [null, { branchId: '', turnId: randomUUID(), queue: 'bad', scope: 'bad' }, { branchId: branchA, turnId: turnA }]) {
    reads = 0;
    cancels = 0;
    assert.equal(await cold.interruptAndSend('A', '', options as unknown as Options), old);
    assert.equal(reads, 1);
    assert.equal(cancels, 1);
  }
  for (const decision of [false, null, undefined]) {
    readDecision = decision;
    await assert.rejects(() => cold.interruptAndSend('A', '', null as unknown as Options), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
  }
  readDecision = true;
  for (const decision of [false, null]) {
    cancelDecision = decision;
    reads = 0;
    await assert.rejects(() => cold.interruptAndSend('A', '', null as unknown as Options), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.equal(reads, 0, 'cancel denial precedes old-id read');
  }
  cancelDecision = true;
  await assert.rejects(() => cold.interruptAndSend('wrong-turn-branch', 'new', { turnId: turnA, branchId: branchB }), error => isCode(error, 'nothing-to-cancel'));
  await assert.rejects(() => cold.interruptAndSend('frozen-terminal', 'new', { turnId: turnA, branchId: branchA }), error => isCode(error, 'stale-branch'));
  await assert.rejects(() => cold.interruptAndSend('unknown-turn', 'new', { turnId: randomUUID(), branchId: branchB }), error => isCode(error, 'nothing-to-cancel'));
  for (const branchId of ['', null, 1]) {
    await assert.rejects(() => cold.interruptAndSend('bad-branch', 'new', { branchId } as unknown as Options), error => isCode(error, 'invalid-branch-id', 400));
  }
  assert.deepEqual(readFileSync(cold.journal.path), before);
  assert.equal(b.signal.aborted, false);
  assert.equal(cold.interactive?.turns.get(turnId(cold, 'B'))?.status, 'running');
  held.release();
  assert.deepEqual(await bounded(b.wait()), { status: 'completed', output: 'echo:B' });
  await bounded(cold.whenIdle());

  let nested: Promise<Submission> | undefined;
  reenter = () => { nested = cold.submit('authorization-same', 'nested-authorized'); };
  const outer = await cold.interruptAndSend('authorization-same', '', { branchId: branchB, turnId: randomUUID(), queue: 'bad' } as unknown as Options);
  assert.ok(nested !== undefined);
  assert.equal(outer, await bounded(nested));
  assert.deepEqual(await bounded(outer.wait()), { status: 'completed', output: 'echo:nested-authorized' });
  await bounded(cold.whenIdle());
  assert.equal(lines(cold).some(line => line.changes.some(change => change.id === 'stop')), false, 'reentrant authorization replay and idle admission never stop');

  const terminal = await cold.interruptAndSend('after-terminal', 'plain', { branchId: branchB, turnId: turnId(cold, 'B') });
  assert.deepEqual(await bounded(terminal.wait()), { status: 'completed', output: 'echo:plain' });
  await bounded(cold.whenIdle());
  assert.equal(lines(cold).some(line => line.changes.some(change => change.id === 'stop')), false);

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
  const childBytes = readFileSync(delegated.journal.path);
  await assert.rejects(() => delegated.interruptAndSend('child-target', 'new', { turnId: child.turnId }), error => isCode(error, 'nothing-to-cancel'));
  assert.deepEqual(readFileSync(delegated.journal.path), childBytes);
  assert.equal(parent.signal.aborted, false);
  release.resolve();
  assert.equal((await bounded(parent.wait())).status, 'completed');
});

test('new input captures before cancel callbacks and keeps plain workflow, generation and loop admission rules', async t => {
  for (const explicit of [false, true]) {
    const pending = new PendingProtocol();
    let session: Session;
    let nested: Promise<Submission> | undefined;
    let branchB: string | undefined;
    let armed = false;
    let bytesAfterNested: Buffer | undefined;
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
          bytesAfterNested = readFileSync(session.journal.path);
        }
        return true;
      },
    }));
    session = space.session;
    const branchA = session.safePoints().branch;
    assert.ok(branchA !== null);
    armed = true;
    await assert.rejects(() => session.interruptAndSend('stale-outer', 'late', explicit ? { branchId: branchA.branchId } : {}), error => isCode(error, 'stale-branch'));
    assert.ok(nested !== undefined);
    const b = await bounded(nested);
    await bounded(pending.started.promise);
    assert.deepEqual(readFileSync(session.journal.path), bytesAfterNested, 'outer request adds zero bytes after nested B admission');
    assert.equal(session.submissions.has('stale-outer'), false);
    assert.equal(session.interactive?.inputs.get('B')?.branchId, branchB);
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(b.signal.aborted, false);
    assert.equal(pending.cancelled, false);
    pending.release();
    assert.deepEqual(await bounded(b.wait()), { status: 'completed', output: 'late' });
    await bounded(session.whenIdle());
  }

  let initials = 0;
  const workflow = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => { initials += 1; return { content }; },
    advance: (progress, ctx) => { if (progress.revision === 0) ctx.save({ ready: true }); else ctx.finish('flow-result'); },
  });
  const flow = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [workflow], providers: [PROVIDER], protocol: new FakeProtocol(),
    authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer, 'flow').session;
  assert.deepEqual(await bounded((await flow.interruptAndSend('flow-A', 'body')).wait()), { status: 'completed', output: 'flow-result' });
  await bounded(flow.whenIdle());
  const snapshot = flow.safePoints();
  assert.ok(snapshot.branch !== null);
  const point = snapshot.items.find(item => item.kind === 'workflow-start');
  assert.ok(point !== undefined);
  const branchB = flow.rewind({ operationId: 'flow-fork', pointId: point.pointId, expectedHead: snapshot.branch }).branch.branchId;
  const flowBytes = readFileSync(flow.journal.path);
  await assert.rejects(() => flow.interruptAndSend('fork-content', 'new-body', { branchId: branchB }), error => isCode(error, 'invalid-input', 400));
  assert.deepEqual(readFileSync(flow.journal.path), flowBytes);
  assert.equal(initials, 1);
  assert.equal(flow.journal.records.has('stop'), false);

  const generation = workspace(t, dataDir => makeServer(dataDir, new FakeProtocol()), 'gen').session;
  const loopChannel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('round-result'),
  });
  const loop = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [loopChannel], providers: [PROVIDER], protocol: new FakeProtocol(),
    authorize: () => true, resolveCredential: () => 'secret',
  }) as AgentServer, 'tick').session;
  for (const plain of [generation, loop]) {
    const before = readFileSync(plain.journal.path);
    for (const branchId of ['branch', '', null, 1]) {
      await assert.rejects(() => plain.interruptAndSend('explicit', 'body', { branchId } as unknown as Options), error => isCode(error, 'unsupported-capability', 400));
    }
    assert.deepEqual(readFileSync(plain.journal.path), before);
    const input = await plain.interruptAndSend('default', 'body');
    assert.equal((await bounded(input.wait())).status, 'completed');
    await bounded(plain.whenIdle());
    assert.equal(plain.inputs.get('default')?.branchId, undefined);
    assert.equal(plain.journal.records.has('stop'), false);
    assert.equal(await plain.interruptAndSend('default', '', null as unknown as Options), input);
    const completed = readFileSync(plain.journal.path);
    await assert.rejects(() => plain.interruptAndSend('second', 'body'), error => isCode(error, 'input-limit'));
    assert.deepEqual(readFileSync(plain.journal.path), completed);
  }
  assert.equal((loop.view().loop as { status: string }).status, 'waiting');
});
