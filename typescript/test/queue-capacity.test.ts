/** Bounded interactive admission through the SDK, committed batches and clock callbacks. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { clock, useClock } from '../src/util/time.js';
import { lastContent, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type QueueLimits = { maxQueuedInputs?: number; timeoutMs?: number };
type Line = { changes: { id: string; value: Record<string, unknown> }[] };
const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' };

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  const pending = Promise.withResolvers<T>();
  const timeout = setTimeout(() => pending.reject(new Error('queue test exceeded 3 seconds')), 3_000);
  void work.then(pending.resolve, pending.reject);
  return pending.promise.finally(() => clearTimeout(timeout));
}

function lines(session: Session): Line[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Line);
}

function input(session: Session, requestId: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(value !== undefined);
  return value as Record<string, unknown>;
}

function workspace(t: TestContext, protocol: ProviderProtocol, limits: QueueLimits = {}, authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-queue-capacity-'));
  const sessionId = randomUUID();
  const build = (driver: ProviderProtocol) => createAgentServer({
    dataDir, channels: [defineInteractiveChannel({ ...declaration, limits })], providers: [PROVIDER],
    protocol: driver, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = build(protocol);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  t.after(async () => {
    await bounded(server.close());
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    session,
    async reopen(driver: ProviderProtocol, prefix: Buffer): Promise<Session> {
      await bounded(server.close());
      // Replay an actual committed crash prefix, including its original timeline.
      writeFileSync(session.journal.path, prefix);
      server = build(driver);
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

test('interactive queue limits are positive safe integers copied by the factory and rejected by other limit readers', () => {
  for (const value of [0, -1, true, false, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, '1', null]) {
    const raw = { ...declaration, limits: { maxQueuedInputs: value } } as unknown as Parameters<typeof defineInteractiveChannel>[0];
    assert.throws(() => defineInteractiveChannel(raw), error => isCode(error, 'invalid-limits'));
  }
  assert.deepEqual(defineInteractiveChannel(declaration).limits, {});
  for (const maximum of [1, Number.MAX_SAFE_INTEGER]) {
    const limits = { timeoutMs: 60_000, maxQueuedInputs: maximum };
    const channel = defineInteractiveChannel({ ...declaration, limits });
    limits.maxQueuedInputs = 9;
    assert.deepEqual(channel.limits, { timeoutMs: 60_000, maxQueuedInputs: maximum });
  }
  const limits = { timeoutMs: 60_000, maxQueuedInputs: 1 };
  assert.throws(() => defineGenerationChannel({ ...declaration, limits }), error => isCode(error, 'invalid-limits'));
  assert.throws(() => defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 1_000, limits,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ content }), advance: (_progress, ctx) => ctx.finish('done'),
  }), error => isCode(error, 'invalid-limits'));
});

test('only queued inputs consume capacity, full rejection is read-only, and retries retain current authority and FIFO times', async t => {
  let read: boolean | null | undefined = true;
  let cancel: boolean | null = true;
  let reads = 0;
  const protocol = new ScriptProtocol({ holdFirst: true });
  t.after(() => protocol.release());
  const { session } = workspace(t, protocol, { maxQueuedInputs: 2, timeoutMs: 60_000 }, access => {
    if (access.action === 'read') { reads += 1; return read; }
    return access.action === 'cancel' ? cancel : true;
  });
  const active = await session.submit('active', 'active');
  await bounded(protocol.started.promise);
  const first = await session.submit('z-first', 'first');
  const second = await session.submit('a-second', 'second');
  const accepted = ['z-first', 'a-second'].map(id => ({ ...input(session, id) }));
  const before = readFileSync(session.journal.path);
  const handles = session.submissions.size;
  await assert.rejects(session.submit('overflow', 'overflow'), error => isCode(error, 'queue-full', 429));
  assert.deepEqual(readFileSync(session.journal.path), before);
  assert.equal(session.submissions.size, handles);
  assert.equal(session.submissions.has('overflow'), false);
  assert.equal(session.journal.records.has('input:overflow'), false);
  assert.equal(session.journal.records.has('stop'), false);
  assert.equal(active.signal.aborted, false);
  for (const decision of [true, false, null, undefined]) {
    read = decision;
    for (const replay of [() => session.submit('z-first', ''), () => session.interruptAndSend('z-first', '')]) {
      reads = 0;
      if (decision === true) assert.equal(await replay(), first);
      else await assert.rejects(replay(), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
      assert.equal(reads, 1);
    }
  }
  read = true;
  for (const decision of [false, null]) {
    cancel = decision;
    reads = 0;
    await assert.rejects(session.interruptAndSend('z-first', ''), error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.equal(reads, 0, 'cancel authority precedes old-id read');
  }
  cancel = true;
  assert.deepEqual(readFileSync(session.journal.path), before);
  protocol.release();
  for (const submission of [active, first, second]) assert.equal((await bounded(submission.wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.deepEqual(protocol.requests.map(lastContent), ['active', 'first', 'second']);
  for (const original of accepted) {
    const promoted = input(session, original.requestId as string);
    assert.equal(promoted.acceptedAt, original.acceptedAt);
    assert.equal(promoted.deadlineAt, original.deadlineAt);
    assert.equal(promoted.status, 'included');
  }
  assert.equal((await bounded((await session.submit('after', 'after')).wait())).status, 'completed');

  const unlimited = new ScriptProtocol({ holdFirst: true });
  t.after(() => unlimited.release());
  const other = workspace(t, unlimited).session;
  const head = await other.submit('head', 'head');
  await bounded(unlimited.started.promise);
  const tail = await Promise.all(['one', 'two', 'three'].map(id => other.submit(id, id)));
  unlimited.release();
  for (const submission of [head, ...tail]) assert.equal((await bounded(submission.wait())).status, 'completed');
});

test('preserve and a closed-target fallback refuse a full queue while discard admits and stops in one batch', async t => {
  const held = new PendingProtocol();
  const fast = new ScriptProtocol();
  const protocol: ProviderProtocol = {
    async *stream(request, signal) { yield* (lastContent(request) === 'active' ? held : fast).stream(request, signal); },
  };
  const { session } = workspace(t, protocol, { maxQueuedInputs: 1 });
  const warmup = await session.submit('warmup', 'warmup');
  await bounded(warmup.wait());
  const closedTurn = input(session, 'warmup').turnId as string;
  const active = await session.submit('active', 'active');
  await bounded(held.started.promise);
  const queued = await session.submit('queued', 'queued');
  const before = readFileSync(session.journal.path);
  for (const options of [{ queue: 'preserve' as const }, { turnId: closedTurn, queue: 'discard' as const }]) {
    await assert.rejects(session.interruptAndSend('refused', 'refused', options), error => isCode(error, 'queue-full', 429));
    assert.deepEqual(readFileSync(session.journal.path), before);
    assert.equal(session.submissions.has('refused'), false);
    assert.equal(active.signal.aborted, false);
  }
  const next = await bounded(session.interruptAndSend('next', 'next', { queue: 'discard' }));
  assert.deepEqual(await bounded(active.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded(queued.wait()), { status: 'discarded', code: 'cancelled' });
  assert.deepEqual(await bounded(next.wait()), { status: 'completed', output: 'echo:next' });
  const stops = lines(session).filter(line => line.changes.some(change => change.id === 'stop'));
  assert.equal(stops.length, 1);
  assert.equal(stops[0].changes.find(change => change.id === 'input:next')?.value.status, 'queued');
  assert.equal(stops[0].changes.find(change => change.id === 'input:queued')?.value.status, 'discarded');
  assert.equal(stops[0].changes.some(change => change.id === 'input:next' && change.value.status === 'discarded'), false);
  assert.equal((await bounded((await session.interruptAndSend('idle', 'idle', { queue: 'preserve' })).wait())).status, 'completed');
  assert.equal(lines(session).filter(line => line.changes.some(change => change.id === 'stop')).length, 1);
  const secondActive = await session.submit('second-active', 'active');
  const preserved = await bounded(session.interruptAndSend('preserved', 'preserved', { queue: 'preserve' }));
  assert.deepEqual(await bounded(secondActive.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded(preserved.wait()), { status: 'completed', output: 'echo:preserved' });
  assert.equal(lines(session).filter(line => line.changes.some(change => change.id === 'stop')).length, 2);
});

test('staging clock reentry takes the last slot before outer submit or preserve append, and same-id winners keep their handle', async t => {
  for (const combined of [false, true]) for (const sameId of [false, true]) {
    const protocol = new ScriptProtocol({ holdFirst: true });
    t.after(() => protocol.release());
    const { session } = workspace(t, protocol, { maxQueuedInputs: 1 });
    const active = await session.submit('active', 'active');
    await bounded(protocol.started.promise);
    const previous = clock();
    let calls = 0;
    let nested: Promise<Submission> | undefined;
    let afterNested: Buffer | undefined;
    useClock({
      now: () => {
        if (++calls === (combined ? 2 : 1)) {
          nested = session.submit(sameId ? 'outer' : 'nested', 'nested');
          afterNested = readFileSync(session.journal.path);
        }
        return previous.now();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      const outer = combined
        ? session.interruptAndSend('outer', 'outer', { queue: 'preserve' })
        : session.submit('outer', 'outer');
      if (sameId) {
        assert.ok(nested !== undefined);
        assert.equal(await bounded(outer), await bounded(nested));
      } else await assert.rejects(outer, error => isCode(error, 'queue-full', 429));
    } finally {
      useClock(previous);
    }
    assert.ok(nested !== undefined);
    assert.deepEqual(readFileSync(session.journal.path), afterNested);
    assert.equal(session.submissions.size, 2);
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(active.signal.aborted, false);
    protocol.release();
    assert.equal((await bounded(active.wait())).status, 'completed');
    assert.deepEqual(await bounded((await nested).wait()), { status: 'completed', output: 'echo:nested' });
    assert.deepEqual(protocol.requests.map(lastContent), ['active', 'nested']);
  }
});

test('cold replay counts the actual queued prefix and releases capacity at promotion or preserved recovery', async t => {
  for (const promoted of [false, true]) {
    const protocol = new PendingProtocol();
    const space = workspace(t, protocol, { maxQueuedInputs: 2, timeoutMs: 60_000 });
    const { session } = space;
    await session.submit('active', 'active');
    await bounded(protocol.started.promise);
    await session.submit('z-first', 'first');
    await session.submit('a-second', 'second');
    const stopping = session.cancel(undefined, { queue: 'preserve' });
    let prefix = readFileSync(session.journal.path);
    await bounded(stopping);
    if (promoted) {
      await session.submit('third', 'third');
      prefix = readFileSync(session.journal.path);
    }
    const original = { ...input(session, 'a-second') };
    const restoredProtocol = new ScriptProtocol({ holdFirst: true });
    t.after(() => restoredProtocol.release());
    const restored = await space.reopen(restoredProtocol, prefix);
    assert.equal(restoredProtocol.requests.length, 0, 'reopen never dispatches');
    const before = readFileSync(restored.journal.path);
    if (promoted) {
      await assert.rejects(restored.submit('overflow', 'overflow'), error => isCode(error, 'queue-full', 429));
      assert.deepEqual(readFileSync(restored.journal.path), before);
      assert.equal(restored.submissions.has('overflow'), false);
      assert.equal(restored.recover(), true);
    }
    const added = await restored.submit('added', 'added');
    await bounded(restoredProtocol.started.promise);
    // A queued head promoted by admission/recover no longer occupies capacity.
    await assert.rejects(restored.submit('full-again', 'full-again'), error => isCode(error, 'queue-full', 429));
    restoredProtocol.release();
    assert.equal((await bounded(added.wait())).status, 'completed');
    await bounded(restored.whenIdle());
    assert.deepEqual(restoredProtocol.requests.map(lastContent), promoted ? ['second', 'third', 'added'] : ['first', 'second', 'added']);
    assert.equal(input(restored, 'a-second').acceptedAt, original.acceptedAt);
    assert.equal(input(restored, 'a-second').deadlineAt, original.deadlineAt);
    assert.equal(restored.submissions.has('full-again'), false);
  }
});

test('expired queued heads free their slot at cold promotion without changing surviving deadlines', async t => {
  const previous = clock();
  let instant = Date.parse('2026-11-03T12:00:00Z');
  useClock({ now: () => new Date(instant).toISOString(), callLater: () => ({ cancel() {} }) });
  try {
    const protocol = new PendingProtocol();
    const space = workspace(t, protocol, { maxQueuedInputs: 2, timeoutMs: 100 });
    const { session } = space;
    await session.submit('active', 'active');
    await bounded(protocol.started.promise);
    instant += 1;
    await session.submit('expired', 'expired');
    instant += 79;
    await session.submit('surviving', 'surviving');
    const original = { ...input(session, 'surviving') };
    const stopping = session.cancel(undefined, { queue: 'preserve' });
    const prefix = readFileSync(session.journal.path);
    await bounded(stopping);
    const restoredProtocol = new ScriptProtocol({ holdFirst: true });
    t.after(() => restoredProtocol.release());
    const restored = await space.reopen(restoredProtocol, prefix);
    instant += 30;
    assert.equal(restored.recover(), true);
    await bounded(restoredProtocol.started.promise);
    assert.deepEqual(await bounded((await restored.submit('expired', '')).wait()), { status: 'discarded', code: 'deadline' });
    const expired = input(restored, 'expired');
    assert.equal(expired.turnId, undefined);
    assert.equal(lines(restored).some(line => line.changes.some(change => change.id.startsWith('message:') && change.value.requestId === 'expired')), false);
    assert.equal(input(restored, 'surviving').acceptedAt, original.acceptedAt);
    assert.equal(input(restored, 'surviving').deadlineAt, original.deadlineAt);
    const added = await restored.submit('added', 'added');
    restoredProtocol.release();
    assert.equal((await bounded(added.wait())).status, 'completed');
    assert.deepEqual(restoredProtocol.requests.map(lastContent), ['surviving', 'added']);
  } finally {
    useClock(previous);
  }
});
