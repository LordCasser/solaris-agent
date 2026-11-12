/** S3 ordinary inputs: branch binding, readable idempotency, and root-only workflow initial. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, lastContent, makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

type SubmitOptions = Parameters<Session['submit']>[2];
type Line = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function workspace(t: TestContext, build: (dataDir: string) => AgentServer, channel = 'chat') {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-branch-admission-'));
  const sessionId = randomUUID();
  let server = build(dataDir);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    session: server.createSession({ channel, sessionId, principal: PRINCIPAL }),
    async reopen(next = build): Promise<Session> {
      await server.close();
      server = next(dataDir);
      return server.createSession({ channel, sessionId, principal: PRINCIPAL });
    },
  };
}

function lines(session: Session): Line[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Line);
}

function input(session: Session, requestId: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('admission test exceeded 3 seconds')), 3000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

async function complete(session: Session, requestId: string, content = requestId, options?: SubmitOptions): Promise<Submission> {
  const submission = await session.submit(requestId, content, options);
  assert.equal((await bounded(submission.wait())).status, 'completed');
  await bounded(session.whenIdle());
  return submission;
}

test('interactive inputs bind current, retain queued branch metadata, and retry old ids with current read authority', async t => {
  let readDecision: boolean | null | undefined = true;
  let reads = 0;
  const fast = new ScriptProtocol();
  const held = new ScriptProtocol({ holdFirst: true });
  const protocol: ProviderProtocol = {
    async *stream(request) {
      yield* (lastContent(request) === 'B4' ? held : fast).stream(request);
    },
  };
  t.after(() => held.release());
  const space = workspace(t, dataDir => makeInteractiveServer(dataDir, protocol, {
    authorize: access => {
      if (access.action !== 'read') return true;
      reads += 1;
      return readDecision;
    },
  }));
  const session = space.session;
  await complete(session, 'A1');
  await complete(session, 'A2');
  await complete(session, 'A3');
  const atA3 = session.safePoints();
  assert.ok(atA3.branch !== null);
  const point = atA3.items.at(-1);
  assert.ok(point !== undefined);
  const oldA4 = await complete(session, 'A4');
  const atA4 = session.safePoints();
  assert.ok(atA4.branch !== null);
  const branchA = atA4.branch.branchId;
  const fork = session.rewind({ operationId: 'A3-to-B', pointId: point.pointId, expectedHead: atA4.branch });
  const branchB = fork.branch.branchId;
  assert.notEqual(branchB, branchA);
  const before = readFileSync(session.journal.path);
  const calls = fast.requests.length + held.requests.length;
  for (const branchId of [branchA, randomUUID()]) {
    await assert.rejects(() => session.submit('stale', 'late', { branchId }), error => isCode(error, 'stale-branch', 409));
  }
  for (const branchId of ['', null, 7, false]) {
    await assert.rejects(() => session.submit('bad-branch', 'late', { branchId } as unknown as SubmitOptions), error => isCode(error, 'invalid-branch-id'));
  }
  for (const options of [null, [], 'bad']) {
    await assert.rejects(() => session.submit('bad-options', 'late', options as SubmitOptions), error => isCode(error, 'invalid-input'));
  }
  reads = 0;
  assert.equal(await session.submit('A4', '', { branchId: '' }), oldA4);
  assert.equal(reads, 1, 'top-level old-id return asks read exactly once');
  assert.ok(session.interactive !== null);
  reads = 0;
  assert.equal(await session.interactive.submit('A4', '', ''), oldA4);
  assert.equal(reads, 1, 'a direct internal retry also asks read exactly once');
  for (const decision of [false, null, undefined]) {
    readDecision = decision;
    reads = 0;
    await assert.rejects(() => session.submit('A4', '', null as unknown as SubmitOptions), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.equal(reads, 1);
    await assert.rejects(() => session.interactive!.submit('A4', '', ''), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
  }
  readDecision = true;
  assert.deepEqual(readFileSync(session.journal.path), before, 'refusals and old-id retries write zero bytes');
  assert.equal(fast.requests.length + held.requests.length, calls);
  assert.equal(session.submissions.has('stale'), false);

  const b4 = await session.submit('B4', 'B4');
  await bounded(held.started.promise);
  const b5 = await session.submit('B5', 'B5', { branchId: branchB });
  const queued = { ...input(session, 'B5') };
  assert.equal(queued.status, 'queued');
  assert.equal(queued.branchId, branchB);
  assert.equal(input(session, 'B4').branchId, branchB);
  held.release();
  assert.equal((await bounded(b4.wait())).status, 'completed');
  assert.equal((await bounded(b5.wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.equal(input(session, 'B5').branchId, branchB);
  assert.equal(input(session, 'B5').acceptedAt, queued.acceptedAt);
  const promotion = lines(session).find(line => line.changes.some(change => change.id === 'input:B5' && change.value.status === 'included'));
  assert.ok(promotion !== undefined);
  assert.ok(promotion.changes.some(change => change.id.startsWith('turn:') && change.value.requestId === 'B4' && change.value.status === 'completed'), 'terminal and next queued input still share one batch');
  assert.ok(promotion.changes.some(change => change.id === 'input:B5' && change.value.branchId === branchB));
  assert.deepEqual(session.messages().messages.map(message => message.content), ['A1', 'echo:A1', 'A2', 'echo:A2', 'A3', 'echo:A3', 'B4', 'echo:B4', 'B5', 'echo:B5']);
  assert.equal(session.messages().messages.find(message => message.requestId === 'B4')?.index, 9, 'B appends after physical A4 instead of reusing its positions');

  // Timestamp callbacks are synchronous host callbacks too: both target forms
  // must fail after a reentrant rewind instead of silently following current.
  for (const explicit of [false, true]) {
    const snapshot = session.safePoints();
    assert.ok(snapshot.branch !== null);
    const expectedHead = snapshot.branch;
    const previousClock = clock();
    let armed = true;
    useClock({
      now: () => {
        if (armed) {
          armed = false;
          session.rewind({ operationId: `clock-${String(explicit)}`, pointId: point.pointId, expectedHead });
        }
        return previousClock.now();
      },
      callLater: (milliseconds, callback) => previousClock.callLater(milliseconds, callback),
    });
    try {
      await assert.rejects(() => session.submit(`racing-${String(explicit)}`, 'late', explicit ? { branchId: expectedHead.branchId } : {}), error => isCode(error, 'stale-branch', 409));
    } finally {
      useClock(previousClock);
    }
    assert.equal(session.journal.records.has(`input:racing-${String(explicit)}`), false);
  }
  const reopened = await space.reopen();
  assert.equal(input(reopened, 'B5').branchId, branchB, 'cold adoption keeps the original branch even after current changes');
  assert.equal(reopened.interactive?.inputs.get('B5')?.branchId, branchB);
  const replayed = await reopened.submit('A4', '', { branchId: '' });
  assert.equal((await bounded(replayed.wait())).status, 'completed');
  assert.equal(await reopened.submit('A4', '', null as unknown as SubmitOptions), replayed);
  assert.equal(fast.requests.length + held.requests.length, calls + 2, 'cold open and old-id retries dispatch nothing');

  const pending = new PendingProtocol();
  const busy = await space.reopen(dataDir => makeInteractiveServer(dataDir, pending));
  const current = busy.safePoints().branch;
  assert.ok(current !== null);
  await busy.submit('cold-running', 'running');
  await bounded(pending.started.promise);
  await busy.submit('cold-queued', 'queued');
  assert.equal(input(busy, 'cold-queued').branchId, current.branchId);
  const cold = await space.reopen();
  assert.equal(input(cold, 'cold-queued').status, 'queued');
  assert.equal(input(cold, 'cold-queued').branchId, current.branchId);
  assert.equal(cold.interactive?.inputs.get('cold-queued')?.branchId, current.branchId);
  assert.equal(fast.requests.length + held.requests.length, calls + 2, 'cold adoption does not dispatch the queued input');
});

test('workflow ordinary content is root-only, rejects forks, and rechecks the input slot after initial reentry', async t => {
  let initials = 0;
  let reads = 0;
  let readDecision: boolean | null | undefined = true;
  const protocol = new FakeProtocol();
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => { initials += 1; return { content }; },
    advance: (progress, ctx) => {
      if (progress.revision === 0) ctx.save({ ready: true });
      else ctx.finish('finished');
    },
  });
  const space = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol,
    authorize: access => {
      if (access.action !== 'read') return true;
      reads += 1;
      return readDecision;
    },
    resolveCredential: () => 'secret',
  }) as AgentServer, 'flow');
  const session = space.session;
  const root = session.safePoints().branch;
  assert.ok(root !== null);
  const first = await complete(session, 'root-input', 'body', { branchId: root.branchId });
  assert.equal(initials, 1);
  assert.equal(input(session, 'root-input').branchId, root.branchId);
  const rootBytes = readFileSync(session.journal.path);
  await assert.rejects(() => session.submit('root-second', 'body'), error => isCode(error, 'input-limit', 409));
  assert.equal(initials, 1);
  assert.deepEqual(readFileSync(session.journal.path), rootBytes);
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  const start = points.items.find(point => point.kind === 'workflow-start');
  assert.ok(start !== undefined);
  const branch = session.rewind({ operationId: 'workflow-fork', pointId: start.pointId, expectedHead: points.branch }).branch;
  const forkBytes = readFileSync(session.journal.path);
  for (const options of [{}, { branchId: branch.branchId }]) {
    await assert.rejects(() => session.submit('fork-body', 'body', options), error => isCode(error, 'invalid-input'));
  }
  reads = 0;
  assert.equal(await session.submit('root-input', '', { branchId: '' }), first);
  assert.equal(reads, 1);
  for (const decision of [false, null, undefined]) {
    readDecision = decision;
    await assert.rejects(() => session.submit('root-input', '', null as unknown as SubmitOptions), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
  }
  readDecision = true;
  assert.equal(initials, 1);
  assert.equal(protocol.calls, 0);
  assert.deepEqual(readFileSync(session.journal.path), forkBytes);
  const restored = await space.reopen();
  assert.equal(input(restored, 'root-input').branchId, root.branchId);
  await assert.rejects(() => restored.submit('cold-fork-body', 'body'), error => isCode(error, 'invalid-input'));
  assert.equal(initials, 1);

  for (const explicit of [false, true]) {
    let active: Session;
    let nested: Promise<Submission> | undefined;
    let nesting = false;
    const reentrant = defineWorkflowChannel({
      name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
      initial: content => {
        if (!nesting) {
          nesting = true;
          nested = active.submit('inner', 'inner');
        }
        return { content };
      },
      advance: (_progress, ctx) => ctx.finish('inner-result'),
    });
    const reentrySpace = workspace(t, dataDir => createAgentServer({
      dataDir, channels: [reentrant], providers: [PROVIDER], protocol,
      authorize: () => true, resolveCredential: () => 'secret',
    }) as AgentServer, 'flow');
    active = reentrySpace.session;
    const before = active.safePoints().branch;
    assert.ok(before !== null);
    await assert.rejects(() => active.submit('outer', 'outer', explicit ? { branchId: before.branchId } : {}), error => isCode(error, 'input-limit', 409));
    assert.ok(nested !== undefined);
    assert.equal((await bounded((await nested).wait())).status, 'completed');
    assert.equal([...active.journal.records.keys()].filter(key => key.startsWith('input:')).length, 1);
    assert.equal(active.safePoints().items.filter(value => value.kind === 'workflow-start').length, 1);
    assert.equal(active.journal.records.has('input:outer'), false);
    assert.equal(active.submissions.has('outer'), false);
    assert.equal(input(active, 'inner').branchId, before.branchId);
  }
});

test('generation and loop reject explicit branches while defaults, original limits, and readable old ids still work', async t => {
  let readDecision: boolean | null | undefined = true;
  let reads = 0;
  const authorize = (access: { action: string }) => {
    if (access.action !== 'read') return true;
    reads += 1;
    return readDecision;
  };
  const generationProtocol = new FakeProtocol({ text: 'generated' });
  const generationSpace = workspace(t, dataDir => makeServer(dataDir, generationProtocol, { authorize }), 'gen');
  let loopInitials = 0;
  const loopChannel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => { loopInitials += 1; return { content }; },
    advance: (_progress, ctx) => ctx.finish('round-result'),
  });
  const loopSpace = workspace(t, dataDir => createAgentServer({
    dataDir, channels: [loopChannel], providers: [PROVIDER], protocol: new FakeProtocol(),
    authorize, resolveCredential: () => 'secret',
  }) as AgentServer, 'tick');
  for (const session of [generationSpace.session, loopSpace.session]) {
    const before = readFileSync(session.journal.path);
    for (const branchId of ['branch', '', null, 1]) {
      await assert.rejects(() => session.submit('new', 'body', { branchId } as unknown as SubmitOptions), error => isCode(error, 'unsupported-capability'));
    }
    assert.deepEqual(readFileSync(session.journal.path), before);
    assert.equal(session.submissions.size, 0);
    const first = await complete(session, 'first', 'body');
    assert.equal(input(session, 'first').branchId, undefined);
    reads = 0;
    assert.equal(await session.submit('first', '', { branchId: '' }), first);
    assert.equal(reads, 1);
    const completedBytes = readFileSync(session.journal.path);
    for (const decision of [false, null, undefined]) {
      readDecision = decision;
      reads = 0;
      await assert.rejects(() => session.submit('first', '', null as unknown as SubmitOptions), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
      assert.equal(reads, 1);
    }
    readDecision = true;
    await assert.rejects(() => session.submit('second', 'body'), error => isCode(error, 'input-limit', 409));
    assert.deepEqual(readFileSync(session.journal.path), completedBytes);
  }
  assert.equal(generationProtocol.calls, 1);
  assert.equal(loopInitials, 1);
  const loopView = loopSpace.session.view().loop;
  assert.ok(typeof loopView === 'object' && loopView !== null && 'status' in loopView && 'rounds' in loopView);
  assert.equal(loopView.status, 'waiting');
  assert.equal(loopView.rounds, 1);
});

test('workflow same-id initial reentry returns the admitted submission under current read authority', async t => {
  for (const decision of [true, false, null, undefined] as const) {
    let active: Session;
    let nested: Promise<Submission> | undefined;
    let readDecision: boolean | null | undefined = true;
    let reads = 0;
    let checkReentrantRead = false;
    let advances = 0;
    const initialContents: string[] = [];
    const protocol = new FakeProtocol();
    const channel = defineWorkflowChannel({
      name: 'flow', version: '1', execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
      initial: content => {
        initialContents.push(content);
        if (content === 'outer') nested = active.submit('same', 'inner');
        return { content };
      },
      advance: (_progress, ctx) => { advances += 1; ctx.finish('inner-result'); },
    });
    const space = workspace(t, dataDir => createAgentServer({
      dataDir, channels: [channel], providers: [PROVIDER], protocol,
      authorize: access => {
        if (access.action !== 'read') return true;
        reads += 1;
        if (checkReentrantRead) {
          assert.equal(active.submissions.size, 1);
          assert.equal(input(active, 'same').content, 'inner');
        }
        return readDecision;
      },
      resolveCredential: () => 'secret',
    }) as AgentServer, 'flow');
    active = space.session;
    const root = active.safePoints().branch;
    assert.ok(root !== null);
    reads = 0;
    readDecision = decision;
    checkReentrantRead = true;
    const outer = active.submit('same', 'outer', decision === true || decision === null ? { branchId: root.branchId } : {});
    assert.ok(nested !== undefined);
    const nestedPromise = nested;
    const outerResult = outer.then(
      submission => ({ kind: 'resolved' as const, submission }),
      error => ({ kind: 'rejected' as const, error }),
    );
    const inner = await nestedPromise;
    const result = await outerResult;
    if (decision === true) {
      if (result.kind === 'rejected') {
        assert.fail(`outer should reuse the inner handle; got ${result.error instanceof ServiceError ? result.error.code : String(result.error)}`);
      }
      assert.strictEqual(result.submission, inner);
    } else {
      assert.equal(result.kind, 'rejected');
      if (result.kind === 'rejected') {
        const denied = decision === false;
        assert.ok(isCode(result.error, denied ? 'forbidden' : 'authorization-unavailable', denied ? 403 : 503));
      }
    }
    checkReentrantRead = false;
    assert.equal(reads, 1, 'the staged retry checks current read authority once');
    assert.equal((await bounded(inner.wait())).status, 'completed');
    readDecision = true;
    await bounded(active.whenIdle());

    assert.equal(active.submissions.size, 1);
    assert.strictEqual(active.submissions.get('same'), inner);
    assert.equal(active.inputs.size, 1);
    assert.equal(input(active, 'same').content, 'inner');
    const admissions = lines(active).filter(line => line.changes.some(change => change.id === 'input:same' && change.value.status === 'accepted'));
    assert.equal(admissions.length, 1, 'the inner call is the only new admission batch');
    const accepted = admissions[0]?.changes.find(change => change.id === 'input:same' && change.value.status === 'accepted')?.value;
    assert.ok(accepted !== undefined);
    assert.equal(accepted.content, 'inner');
    assert.equal(input(active, 'same').acceptedAt, accepted.acceptedAt);
    const workflowInitials = lines(active).flatMap(line => line.changes.filter(change => change.id === 'workflow' && change.value.revision === 0));
    assert.equal(workflowInitials.length, 1);
    assert.deepEqual(workflowInitials[0]?.value.state, { content: 'inner' });
    assert.deepEqual(initialContents, ['outer', 'inner']);
    assert.equal(advances, 1, 'only the admitted inner submission is driven');
    assert.equal(protocol.calls, 0);
    assert.equal(active.journal.records.has('stop'), false);
  }
});
