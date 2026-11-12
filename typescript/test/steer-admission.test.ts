/** S5 admission only: durable unbound steer through the real SDK and Journal. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { SubmitOptions } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol, lastContent } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Line = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' };

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error('steer admission exceeded 3 seconds')), 3_000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

function lines(session: Session): Line[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Line);
}

function input(session: Session, requestId: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

function workspace(t: TestContext, protocol: ProviderProtocol, channel: Channel = defineInteractiveChannel(declaration), authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-steer-admission-'));
  const sessionId = randomUUID();
  const build = (driver: ProviderProtocol) => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol: driver, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = build(protocol);
  const session = server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
  t.after(async () => {
    try { await bounded(server.close()); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session,
    async reopen(driver: ProviderProtocol): Promise<Session> {
      await bounded(server.close());
      server = build(driver);
      return server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
    },
  };
}

test('running steer durably queues next-step without turn binding, user message, abort or another driver; cold open only restores', async t => {
  const protocol = new PendingProtocol();
  const space = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000 } }));
  const { session } = space;
  const active = await session.submit('active', 'original');
  await bounded(protocol.started.promise);
  const before = lines(session);
  const frozen = structuredClone([...session.journal.records].filter(([id]) => id.startsWith('request:')));
  const steer = await session.submit('steer', 'new direction', { mode: 'steer' });
  const admitted = { ...input(session, 'steer') };
  assert.equal(admitted.status, 'queued');
  assert.equal(admitted.delivery, 'next-step');
  assert.equal(admitted.branchId, input(session, 'active').branchId);
  assert.equal(typeof admitted.acceptedAt, 'string');
  assert.equal(typeof admitted.deadlineAt, 'string');
  assert.equal('turnId' in admitted, false);
  assert.equal('targetTurnId' in admitted, false);
  const admission = lines(session).slice(before.length);
  assert.equal(admission.length, 1);
  assert.deepEqual(admission[0].changes.filter(change => !/^(node:|branch:|current$)/.test(change.id)), [{ id: 'input:steer', value: admitted }]);
  assert.deepEqual(session.messages().messages.map(message => message.content), ['original']);
  assert.deepEqual([...session.journal.records].filter(([id]) => id.startsWith('request:')), frozen);
  assert.equal(session.journal.records.has('stop'), false);
  assert.equal(active.signal.aborted, false);
  assert.equal(protocol.cancelled, false);
  assert.equal(protocol.calls, 1);
  assert.equal(steer.attached(), false);
  assert.equal(steer.published(), false);

  const coldProtocol = new PendingProtocol();
  const restored = await space.reopen(coldProtocol);
  const bytes = readFileSync(restored.journal.path);
  assert.deepEqual(input(restored, 'steer'), admitted);
  const replay = await restored.submit('steer', '', { mode: 'bad', branchId: '' } as unknown as SubmitOptions);
  assert.equal(replay.attached(), false);
  assert.equal(replay.published(), false);
  assert.equal(coldProtocol.calls, 0);
  assert.deepEqual(readFileSync(restored.journal.path), bytes);
});

test('blocked main turn accepts unbound steer without resuming execution', async t => {
  let executions = 0;
  const protocol = new FakeProtocol();
  const { session } = workspace(t, protocol, undefined, access => {
    if (access.action === 'execute') { executions += 1; return null; }
    return true;
  });
  const active = await session.submit('active', 'original');
  assert.deepEqual(await bounded(active.wait()), { status: 'blocked', code: 'authorization-unavailable' });
  await bounded(active.join());
  const turnId = input(session, 'active').turnId as string;
  const original = structuredClone(session.journal.records.get(`turn:${turnId}`));
  const calls = executions;
  const steer = await session.submit('steer', 'later', { mode: 'steer' });
  assert.equal(input(session, 'steer').delivery, 'next-step');
  assert.equal(input(session, 'steer').status, 'queued');
  assert.equal('turnId' in input(session, 'steer'), false);
  assert.equal('targetTurnId' in input(session, 'steer'), false);
  assert.deepEqual(session.journal.records.get(`turn:${turnId}`), original);
  assert.equal(executions, calls);
  assert.equal(protocol.calls, 0);
  assert.equal(active.signal.aborted, false);
  assert.equal(steer.attached(), false);
  assert.equal(session.journal.records.has('stop'), false);
  assert.deepEqual(session.messages().messages.map(message => message.content), ['original']);
});

test('idle steer follows ordinary next-turn admission and completion', async t => {
  const protocol = new ScriptProtocol();
  const { session } = workspace(t, protocol);
  for (const requestId of ['first', 'after-completion']) {
    const submission = await session.submit(requestId, requestId, { mode: 'steer' });
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: `echo:${requestId}` });
    await bounded(session.whenIdle());
    const admitted = input(session, requestId);
    assert.equal(admitted.status, 'included');
    assert.equal(typeof admitted.turnId, 'string');
    assert.equal('delivery' in admitted, false);
    assert.equal('targetTurnId' in admitted, false);
  }
  assert.notEqual(input(session, 'first').turnId, input(session, 'after-completion').turnId);
  assert.deepEqual(protocol.requests.map(lastContent), ['first', 'after-completion']);
  assert.equal(session.journal.records.has('stop'), false);
});

test('a full queue still resolves old ids under current read before invalid mode, branch, content or options', async t => {
  let read: boolean | null | undefined = true;
  let reads = 0;
  let cancels = 0;
  const protocol = new PendingProtocol();
  const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: 1 } }), access => {
    if (access.action === 'read') { reads += 1; return read; }
    if (access.action === 'cancel') cancels += 1;
    return true;
  });
  const active = await session.submit('active', 'original');
  await bounded(protocol.started.promise);
  const steer = await session.submit('steer', 'pending', { mode: 'steer' });
  const before = readFileSync(session.journal.path);
  const badOptions = [{ mode: 'bad', branchId: '' }, null, [], 'bad'];
  for (const decision of [true, false, null, undefined]) {
    read = decision;
    for (const [requestId, expected] of [['active', active], ['steer', steer]] as const) for (const options of badOptions) {
      reads = 0;
      const retry = session.submit(requestId, '', options as SubmitOptions);
      if (decision === true) assert.equal(await retry, expected);
      else await assert.rejects(retry, error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
      assert.equal(reads, 1);
    }
  }
  read = true;
  await assert.rejects(session.submit('overflow', 'body', { mode: 'steer' }), error => isCode(error, 'queue-full', 429));
  assert.deepEqual(readFileSync(session.journal.path), before);
  assert.equal(session.submissions.size, 2);
  assert.equal(cancels, 0);
  assert.equal(active.signal.aborted, false);
  assert.equal(protocol.cancelled, false);
});

test('unknown modes are invalid-input; noninteractive new steer is unsupported and old ids retain read priority', async t => {
  const configurations = { ask: { model: 'prov/text', instructions: 'Ask.' } };
  const channels = [
    defineGenerationChannel({ ...declaration, name: 'gen' }),
    defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations }, initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('done') }),
    defineLoopChannel({ name: 'tick', version: '1', intervalMs: 3_600_000, execute: { configurations }, initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('done') }),
    defineInteractiveChannel(declaration),
  ];
  for (const channel of channels) {
    let read: boolean | null = true;
    let reads = 0;
    const { session } = workspace(t, new FakeProtocol(), channel, access => {
      if (access.action === 'read') { reads += 1; return read; }
      return true;
    });
    const before = readFileSync(session.journal.path);
    for (const mode of ['bad', '', null, false, 1]) {
      await assert.rejects(session.submit('invalid', '', { mode, branchId: '' } as unknown as SubmitOptions), error => isCode(error, 'invalid-input'));
    }
    for (const options of [null, [], 'bad']) {
      await assert.rejects(session.submit('invalid-options', 'body', options as SubmitOptions), error => isCode(error, 'invalid-input'));
    }
    if (channel.kind !== 'interactive') {
      await assert.rejects(session.submit('new-steer', '', { mode: 'steer', branchId: '' }), error => isCode(error, 'unsupported-capability'));
    } else {
      await assert.rejects(session.submit('bad-branch', 'body', { mode: 'steer', branchId: '' }), error => isCode(error, 'invalid-branch-id'));
      await assert.rejects(session.submit('bad-content', '', { mode: 'steer' }), error => isCode(error, 'invalid-input'));
    }
    assert.deepEqual(readFileSync(session.journal.path), before);
    assert.equal(session.submissions.size, 0);
    const original = await session.submit('original', 'body', { mode: 'followUp' });
    assert.equal((await bounded(original.wait())).status, 'completed');
    await bounded(session.whenIdle());
    const settled = readFileSync(session.journal.path);
    for (const decision of [true, false, null]) {
      read = decision;
      reads = 0;
      const replay = session.submit('original', '', { mode: 'steer', branchId: '' });
      if (decision === true) assert.equal(await replay, original);
      else await assert.rejects(replay, error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
      assert.equal(reads, 1);
    }
    assert.deepEqual(readFileSync(session.journal.path), settled);
  }
});

test('mixed followUp and next-step queued inputs share the original capacity', async t => {
  for (const order of [['steer', 'followUp'], ['followUp', 'steer']] as const) {
    const protocol = new PendingProtocol();
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: 2 } }));
    const active = await session.submit('active', 'original');
    await bounded(protocol.started.promise);
    for (const [index, mode] of order.entries()) await session.submit(`queued-${index}`, mode, { mode });
    const before = readFileSync(session.journal.path);
    const seq = session.journal.seq;
    for (const mode of ['steer', 'followUp'] as const) {
      await assert.rejects(session.submit(`overflow-${mode}`, 'body', { mode }), error => isCode(error, 'queue-full', 429));
      assert.equal(session.submissions.has(`overflow-${mode}`), false);
    }
    assert.deepEqual(readFileSync(session.journal.path), before);
    assert.equal(session.journal.seq, seq);
    assert.equal(session.submissions.size, 3);
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(active.signal.aborted, false);
    assert.equal(protocol.calls, 1);
  }
});

test('final staging rechecks capacity and same-id winners under current read after clock reentry', async t => {
  for (const innerMode of ['steer', 'followUp'] as const) for (const decision of ['different-id', true, false, null, undefined] as const) {
    let reads = 0;
    let admissionWindow = false;
    const protocol = new PendingProtocol();
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: 1 } }), access => {
      if (access.action === 'read') { reads += 1; return !admissionWindow || decision === 'different-id' ? true : decision; }
      return true;
    });
    const active = await session.submit('active', 'original');
    await bounded(protocol.started.promise);
    reads = 0;
    admissionWindow = true;
    const previous = clock();
    let armed = true;
    let nested: Promise<Submission> | undefined;
    let afterNested: Buffer | undefined;
    useClock({
      now: () => {
        if (armed) {
          armed = false;
          nested = session.submit(decision === 'different-id' ? 'inner' : 'outer', 'inner-body', { mode: innerMode });
          afterNested = readFileSync(session.journal.path);
        }
        return previous.now();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      const outer = session.submit('outer', 'outer-body', { mode: 'steer' });
      assert.ok(nested !== undefined);
      if (decision === true) assert.equal(await bounded(outer), await bounded(nested));
      else await assert.rejects(outer, error => isCode(error,
        decision === 'different-id' ? 'queue-full' : decision === false ? 'forbidden' : 'authorization-unavailable',
        decision === 'different-id' ? 429 : decision === false ? 403 : 503));
    } finally { useClock(previous); }
    assert.equal(reads, decision === 'different-id' ? 0 : 1);
    assert.deepEqual(readFileSync(session.journal.path), afterNested);
    assert.equal(session.submissions.size, 2);
    const winner = input(session, decision === 'different-id' ? 'inner' : 'outer');
    assert.equal(winner.content, 'inner-body');
    assert.equal(winner.delivery, innerMode === 'steer' ? 'next-step' : undefined);
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(active.signal.aborted, false);
    assert.equal(protocol.calls, 1);
  }
});

test('captured branches reject staging rewind races, while old-id read reentry returns only its original handle', async t => {
  for (const trigger of ['clock', 'read'] as const) for (const explicit of [false, true]) {
    const held = new PendingProtocol();
    const fast = new ScriptProtocol();
    let onRead: (() => void) | undefined;
    const protocol: ProviderProtocol = {
      async *stream(request, signal) { yield* (lastContent(request) === 'B' ? held : fast).stream(request, signal); },
    };
    const { session } = workspace(t, protocol, undefined, access => {
      if (access.action === 'read') { const callback = onRead; onRead = undefined; callback?.(); }
      return true;
    });
    const original = await session.submit('original', 'A');
    await bounded(original.wait());
    await bounded(session.whenIdle());
    const snapshot = session.safePoints();
    assert.ok(snapshot.branch !== null);
    const point = snapshot.items[0];
    assert.ok(point !== undefined);
    let nested: Promise<Submission> | undefined;
    let afterNested: Buffer | undefined;
    const fork = () => {
      session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: snapshot.branch! });
      nested = session.submit('B', 'B', { mode: 'steer' });
      afterNested = readFileSync(session.journal.path);
    };
    const previous = clock();
    let armed = true;
    if (trigger === 'clock') useClock({
      now: () => { if (armed) { armed = false; fork(); } return previous.now(); },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    else onRead = fork;
    try {
      if (trigger === 'read') assert.equal(await session.submit('original', '', { mode: 'bad', branchId: '' } as unknown as SubmitOptions), original);
      else await assert.rejects(session.submit('outer', 'outer', { mode: 'steer', ...(explicit ? { branchId: snapshot.branch.branchId } : {}) }), error => isCode(error, 'stale-branch', 409));
    } finally { useClock(previous); }
    assert.ok(nested !== undefined);
    assert.deepEqual(readFileSync(session.journal.path), afterNested);
    assert.equal(session.submissions.has('outer'), false);
    assert.equal(session.journal.records.has('input:outer'), false);
    assert.equal(session.journal.records.has('stop'), false);
    await bounded(held.started.promise);
    assert.equal((await nested).signal.aborted, false);
    assert.equal(held.cancelled, false);
  }
});

test('real Journal line-limit refusal appends no fact or handle and leaves the provider running', async t => {
  const protocol = new PendingProtocol();
  const { session } = workspace(t, protocol);
  const active = await session.submit('active', 'original');
  await bounded(protocol.started.promise);
  const before = readFileSync(session.journal.path);
  const seq = session.journal.seq;
  const records = structuredClone([...session.journal.records]);
  for (let retry = 0; retry < 2; retry += 1) {
    await assert.rejects(session.submit('oversized', 'x'.repeat(MAX_RECORD_BYTES + 1), { mode: 'steer' }), error => isCode(error, 'record-too-large', 413));
    assert.deepEqual(readFileSync(session.journal.path), before);
    assert.deepEqual([...session.journal.records], records);
    assert.equal(session.journal.seq, seq);
    assert.equal(session.submissions.size, 1);
    assert.equal(session.submissions.has('oversized'), false);
    assert.equal(active.signal.aborted, false);
    assert.equal(protocol.cancelled, false);
    assert.equal(protocol.calls, 1);
  }
  const accepted = await session.submit('oversized', 'small retry', { mode: 'steer' });
  assert.equal(input(session, 'oversized').delivery, 'next-step');
  assert.equal(accepted.attached(), false);
  assert.equal(session.journal.records.has('stop'), false);
});

test('default submit and explicit followUp retain ordinary FIFO, deadlines and provider history', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true });
  t.after(() => protocol.release());
  const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000 } }));
  const active = await session.submit('active', 'original');
  await bounded(protocol.started.promise);
  const queued = [await session.submit('default', 'default'), await session.submit('explicit', 'explicit', { mode: 'followUp' })];
  const originals = ['default', 'explicit'].map(id => ({ ...input(session, id) }));
  for (const admitted of originals) {
    assert.equal(admitted.status, 'queued');
    assert.equal('delivery' in admitted, false);
    assert.equal('turnId' in admitted, false);
  }
  protocol.release();
  for (const submission of [active, ...queued]) assert.equal((await bounded(submission.wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.deepEqual(protocol.requests.map(lastContent), ['original', 'default', 'explicit']);
  for (const original of originals) {
    const included = input(session, original.requestId as string);
    assert.equal(included.acceptedAt, original.acceptedAt);
    assert.equal(included.deadlineAt, original.deadlineAt);
    assert.equal(included.status, 'included');
    assert.equal('delivery' in included, false);
  }
});
