/** S5 terminal fallback: unclaimed steer survives in the original FIFO. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ModelError, ServiceError } from '../src/index.js';
import type { InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, lastContent, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Row = { changes: { id: string; value: Record<string, unknown> }[] };
const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' };

function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error('steer terminal exceeded 3 seconds')), 3_000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

async function until(ready: () => boolean): Promise<void> {
  await bounded((async () => { while (!ready()) await new Promise<void>(resolve => setImmediate(resolve)); })());
}

function input(session: Session, id: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${id}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

function terminalRow(session: Session, requestId = 'original'): Row {
  const row = rows(session).find(row => row.changes.some(change => change.id.startsWith('turn:') && change.value.requestId === requestId && ['failed', 'cancelled'].includes(change.value.status as string)));
  assert.ok(row !== undefined);
  return row;
}

function fallback(row: Row, id: string, admitted: Record<string, unknown>): void {
  assert.deepEqual(row.changes.filter(change => change.id === `input:${id}`), [{ id: `input:${id}`, value: { ...admitted, delivery: 'next-turn' } }]);
  assert.equal(row.changes.some(change => change.id.startsWith('message:') && change.value.requestId === id), false);
  assert.equal(row.changes.some(change => change.id.startsWith('turn:') && change.value.requestId === id), false);
}

function workspace(t: TestContext, protocol: ProviderProtocol, channel: InteractiveChannel = defineInteractiveChannel(declaration), tools: readonly ToolDefinition[] = [], authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-steer-terminal-'));
  const sessionId = randomUUID();
  const build = (driver: ProviderProtocol) => createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol: driver, registeredTools: tools, authorize, resolveCredential: () => 'secret' }) as AgentServer;
  let server = build(protocol);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  t.after(async () => {
    try { await bounded(server.close()); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session,
    async reopen(driver: ProviderProtocol, prefix?: Buffer): Promise<Session> {
      await bounded(server.close());
      if (prefix !== undefined) writeFileSync(session.journal.path, prefix);
      server = build(driver);
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

test('cancel discard keeps unclaimed steer queued in the terminal batch and then starts its own turn', async t => {
  const held = new PendingProtocol();
  const fast = new ScriptProtocol();
  const protocol: ProviderProtocol = { async *stream(request, signal) { yield* (lastContent(request) === 'question' ? held : fast).stream(request, signal); } };
  const { session } = workspace(t, protocol);
  const original = await session.submit('original', 'question');
  await bounded(held.started.promise);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  const admitted = { ...input(session, 'steer') };
  await bounded(session.cancel(undefined, { queue: 'discard' }));
  fallback(terminalRow(session), 'steer', admitted);
  assert.deepEqual(await bounded(original.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'echo:direction' });
  assert.notEqual(input(session, 'steer').turnId, input(session, 'original').turnId);
  assert.deepEqual(fast.requests.map(lastContent), ['direction']);
});

test('discard and preserve apply only to followUp and keep mixed steer FIFO and original admission facts', async t => {
  for (const queue of ['discard', 'preserve'] as const) {
    const requests: ModelRequest[] = [];
    const lanes = new Map(['question', 'follow-first', 'steer-first', 'follow-last', 'steer-last'].map(content => [content, new PendingProtocol({ text: `echo:${content}` })]));
    const protocol: ProviderProtocol = { async *stream(request, signal) { requests.push(request); yield* lanes.get(lastContent(request))!.stream(request, signal); } };
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000, maxQueuedInputs: 4 } }));
    const original = await session.submit('original', 'question');
    await bounded(lanes.get('question')!.started.promise);
    const accepted = new Map<string, Record<string, unknown>>();
    const handles = new Map();
    for (const [id, content, mode] of [['z-follow', 'follow-first', 'followUp'], ['z-steer', 'steer-first', 'steer'], ['a-follow', 'follow-last', 'followUp'], ['a-steer', 'steer-last', 'steer']] as const) {
      handles.set(content, await session.submit(id, content, { mode }));
      accepted.set(id, { ...input(session, id) });
    }
    await bounded(session.cancel(undefined, { queue }));
    assert.deepEqual(await bounded(original.wait()), { status: 'cancelled' });
    const terminal = terminalRow(session);
    for (const id of ['z-steer', 'a-steer']) fallback(terminal, id, accepted.get(id)!);
    for (const id of ['z-follow', 'a-follow']) {
      if (queue === 'preserve') assert.equal(terminal.changes.some(change => change.id === `input:${id}`), false);
      else assert.equal(terminal.changes.find(change => change.id === `input:${id}`)?.value.status, 'discarded');
    }
    const order = queue === 'preserve' ? ['follow-first', 'steer-first', 'follow-last', 'steer-last'] : ['steer-first', 'steer-last'];
    for (const content of order) {
      await bounded(lanes.get(content)!.started.promise);
      assert.deepEqual(requests.map(lastContent), ['question', ...order.slice(0, order.indexOf(content) + 1)]);
      lanes.get(content)!.release();
      assert.deepEqual(await bounded(handles.get(content).wait()), { status: 'completed', output: `echo:${content}` });
    }
    await bounded(session.whenIdle());
    for (const [id, admitted] of accepted) {
      const current = input(session, id);
      for (const key of ['requestId', 'acceptedAt', 'deadlineAt', 'branchId']) assert.equal(current[key], admitted[key]);
    }
    assert.equal([...session.journal.records].filter(([id]) => id.startsWith('turn:')).length, order.length + 1);
    assert.deepEqual(session.messages().messages.filter(message => message.role === 'user').map(message => message.content), ['question', ...order]);
    assert.equal(session.view().active, false);
  }
});

test('fallback queued revisions do not leave duplicate FIFO entries consuming capacity after promotion', async t => {
  const originalLane = new PendingProtocol();
  const nextLane = new PendingProtocol();
  const fast = new ScriptProtocol();
  const protocol: ProviderProtocol = { async *stream(request, signal) { yield* (lastContent(request) === 'question' ? originalLane : lastContent(request) === 'direction' ? nextLane : fast).stream(request, signal); } };
  const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: 2 } }));
  await session.submit('original', 'question');
  await bounded(originalLane.started.promise);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  await bounded(session.cancel());
  await bounded(nextLane.started.promise);
  const later = [await session.submit('one', 'one'), await session.submit('two', 'two')];
  nextLane.release();
  for (const handle of [steer, ...later]) assert.equal((await bounded(handle.wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.deepEqual(fast.requests.map(lastContent), ['one', 'two']);
});

test('business failure falls back steer and an allowed recover continues the blocked turn', async t => {
  for (const blocked of [false, true]) {
    let execute: boolean | null = blocked ? null : true;
    const failing = new ScriptProtocol({ holdFirst: true, fail: new ModelError('transport', true) });
    t.after(() => failing.release());
    const fast = new ScriptProtocol();
    const protocol: ProviderProtocol = { async *stream(request) { yield* (lastContent(request) === 'question' ? failing : fast).stream(request); } };
    const { session } = workspace(t, protocol, undefined, [], access => access.action === 'execute' ? execute : true);
    const original = await session.submit('original', 'question');
    if (blocked) assert.deepEqual(await bounded(original.wait()), { status: 'blocked', code: 'authorization-unavailable' });
    else await bounded(failing.started.promise);
    const follow = await session.submit('follow', 'follow');
    const steer = await session.submit('steer', 'direction', { mode: 'steer' });
    const admitted = { ...input(session, 'steer') };
    if (blocked) {
      // The same turn continues. Steer is claimed into that step; follow is
      // not given a turn until the original turn ends.
      const turnId = input(session, 'original').turnId;
      execute = true;
      assert.equal(session.recover(), true);
      assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: 'echo:direction' });
      assert.equal(input(session, 'original').turnId, turnId);
      const claimed = input(session, 'steer');
      assert.equal(claimed.status, 'included');
      assert.equal(claimed.delivery, 'claimed');
      assert.equal(claimed.turnId, turnId);
      assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'echo:direction' });
      assert.deepEqual(await bounded(follow.wait()), { status: 'completed', output: 'echo:follow' });
      assert.deepEqual(fast.requests.map(lastContent), ['direction', 'follow']);
      continue;
    }
    failing.release();
    assert.deepEqual(await bounded(original.wait()), { status: 'failed', code: 'transport', retryable: true });
    assert.deepEqual(await bounded(follow.wait()), { status: 'discarded', code: 'transport' });
    assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'echo:direction' });
    fallback(terminalRow(session), 'steer', admitted);
    assert.deepEqual(fast.requests.map(lastContent), ['direction']);
  }
});

test('cold opens before and after fallback dispatch nothing and repeated recover promotes each steer exactly once', async t => {
  const held = new PendingProtocol();
  const space = workspace(t, held);
  const { session } = space;
  await session.submit('original', 'question');
  await bounded(held.started.promise);
  const accepted = new Map<string, Record<string, unknown>>();
  for (const [id, content] of [['z-first', 'first'], ['a-second', 'second']]) {
    await session.submit(id, content, { mode: 'steer' });
    accepted.set(id, { ...input(session, id) });
  }
  await session.submit('follow', 'follow');
  const restoredProtocol = new PendingProtocol();
  const cold = await space.reopen(restoredProtocol);
  const before = readFileSync(cold.journal.path);
  assert.equal(restoredProtocol.calls, 0);
  assert.equal(cold.view().active, true);
  assert.deepEqual(cold.messages().messages.map(message => message.content), ['question']);
  assert.deepEqual(readFileSync(cold.journal.path), before);
  assert.equal(cold.recover(), true);
  await bounded(restoredProtocol.started.promise);
  assert.equal(cold.recover(), false);
  for (const [id, admitted] of accepted) fallback(terminalRow(cold), id, admitted);
  assert.deepEqual(await bounded((await cold.submit('original', '')).wait()), { status: 'failed', code: 'result-unknown' });
  assert.deepEqual(await bounded((await cold.submit('follow', '')).wait()), { status: 'discarded', code: 'result-unknown' });
  const lines = readFileSync(cold.journal.path, 'utf8').trimEnd().split('\n');
  const terminalIndex = rows(cold).findIndex(row => row.changes.some(change => change.id.startsWith('turn:') && change.value.requestId === 'original' && change.value.status === 'failed'));
  const prefix = Buffer.from(lines.slice(0, terminalIndex + 1).join('\n') + '\n');
  const fast = new ScriptProtocol({ holdFirst: true });
  t.after(() => fast.release());
  const afterFallback = await space.reopen(fast, prefix);
  const fallbackBytes = readFileSync(afterFallback.journal.path);
  assert.equal(fast.requests.length, 0);
  for (const [id, admitted] of accepted) assert.deepEqual(input(afterFallback, id), { ...admitted, delivery: 'next-turn' });
  assert.deepEqual(afterFallback.messages().messages.map(message => message.content), ['question']);
  assert.deepEqual(readFileSync(afterFallback.journal.path), fallbackBytes);
  assert.equal(afterFallback.recover(), true);
  await bounded(fast.started.promise);
  assert.equal(afterFallback.recover(), false);
  fast.release();
  for (const [id, content] of [['z-first', 'first'], ['a-second', 'second']]) {
    const submission = await afterFallback.submit(id, '');
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: `echo:${content}` });
  }
  await bounded(afterFallback.whenIdle());
  assert.deepEqual(fast.requests.map(lastContent), ['first', 'second']);
  assert.equal(afterFallback.recover(), false);
  const finalProtocol = new FakeProtocol();
  const final = await space.reopen(finalProtocol);
  const finalBytes = readFileSync(final.journal.path);
  assert.equal(final.recover(), false);
  assert.equal(finalProtocol.calls, 0);
  assert.deepEqual(final.messages().messages.filter(message => message.role === 'user').map(message => message.content), ['question', 'first', 'second']);
  assert.deepEqual(readFileSync(final.journal.path), finalBytes);
});

test('expired fallback retains its original deadline and is discarded without a turn or message before the next valid input', async t => {
  const previous = clock();
  const base = Date.parse('2026-11-05T12:00:00Z');
  let instant = base;
  useClock({ now: () => new Date(instant).toISOString(), callLater: () => ({ cancel() {} }) });
  try {
    const held = new PendingProtocol();
    const space = workspace(t, held, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000 } }));
    await space.session.submit('original', 'question');
    await bounded(held.started.promise);
    instant = base - 50_000;
    await space.session.submit('expired', 'too old', { mode: 'steer' });
    const expired = { ...input(space.session, 'expired') };
    instant = base + 1_000;
    await space.session.submit('valid', 'valid direction', { mode: 'steer' });
    const valid = { ...input(space.session, 'valid') };
    const fast = new ScriptProtocol();
    const restored = await space.reopen(fast);
    instant = base + 20_000;
    assert.equal(restored.recover(), true);
    assert.deepEqual(await bounded((await restored.submit('expired', '')).wait()), { status: 'discarded', code: 'deadline' });
    assert.deepEqual(await bounded((await restored.submit('valid', '')).wait()), { status: 'completed', output: 'echo:valid direction' });
    for (const [id, admitted] of [['expired', expired], ['valid', valid]] as const) {
      fallback(terminalRow(restored), id, admitted);
      assert.equal(input(restored, id).deadlineAt, admitted.deadlineAt);
      assert.equal(input(restored, id).acceptedAt, admitted.acceptedAt);
    }
    assert.equal('turnId' in input(restored, 'expired'), false);
    assert.equal(restored.messages().messages.some(message => message.requestId === 'expired'), false);
    assert.deepEqual(fast.requests.map(lastContent), ['valid direction']);
  } finally { useClock(previous); }
});

test('real Journal rejects oversized terminal fallback with no partial stop, delivery revision or message', async t => {
  for (const recovering of [false, true]) {
    const held = new PendingProtocol();
    const space = workspace(t, held);
    let session = space.session;
    const original = await session.submit('original', 'question');
    await bounded(held.started.promise);
    for (const id of ['first', 'second']) await session.submit(id, id.repeat(110_000), { mode: 'steer' });
    const admitted = ['first', 'second'].map(id => ({ ...input(session, id) }));
    const coldProtocol = new FakeProtocol();
    if (recovering) session = await space.reopen(coldProtocol);
    const before = readFileSync(session.journal.path);
    const seq = session.journal.seq;
    const originalTurn = structuredClone(session.journal.records.get(`turn:${input(session, 'original').turnId as string}`));
    for (let retry = 0; retry < 2; retry += 1) {
      if (recovering) assert.throws(() => session.recover(), error => error instanceof ServiceError && error.code === 'record-too-large');
      else await assert.rejects(session.cancel(), error => error instanceof ServiceError && error.code === 'record-too-large');
      assert.deepEqual(readFileSync(session.journal.path), before);
      assert.equal(session.journal.seq, seq);
      assert.equal(session.journal.records.has('stop'), false);
      assert.deepEqual(session.journal.records.get(`turn:${input(session, 'original').turnId as string}`), originalTurn);
      assert.deepEqual(['first', 'second'].map(id => input(session, id)), admitted);
      assert.deepEqual(session.messages().messages.map(message => message.content), ['question']);
      for (const id of ['first', 'second']) assert.equal((await session.submit(id, '')).published(), false);
    }
    assert.equal(coldProtocol.calls, 0);
    if (!recovering) { assert.equal(original.signal.aborted, false); assert.equal(held.calls, 1); }
  }
});

test('fallback selects steer accepted by the last child-closure clock after original observe receipt staging', async t => {
  const childStarted = Promise.withResolvers<void>();
  const childGate = Promise.withResolvers<void>();
  t.after(() => childGate.resolve());
  const work = defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object', properties: {} }, execute: async () => { childStarted.resolve(); await childGate.promise; return 'done'; } });
  const fast = new ScriptProtocol();
  let mainCalls = 0;
  const protocol: ProviderProtocol = {
    async *stream(request, signal) {
      if (request.payload.messages[0].content.includes('CHILD-PROBE')) yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'child-work', name: 'work', arguments: '{}' }] };
      else if (lastContent(request) === 'late direction') yield* fast.stream(request);
      else {
        const name = mainCalls++ === 0 ? 'conversation_create' : 'conversation_observe';
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `provider-${mainCalls}`, name, arguments: JSON.stringify(name === 'conversation_create' ? { key: 'probe', target: 'probe', material: 'find it' } : { wait: true }) }] };
      }
    },
  };
  const channel = defineInteractiveChannel({ ...declaration, tools: ['work'], delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD-PROBE', tools: ['work'], end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } } } });
  const { session } = workspace(t, protocol, channel, [work]);
  const original = await session.submit('original', 'question');
  await bounded(childStarted.promise);
  await until(() => session.delegation?.waiters.length === 1 && mainCalls === 2);
  const previous = clock();
  let clocks = 0;
  let nested: ReturnType<Session['submit']> | undefined;
  let admitted: Record<string, unknown> | undefined;
  let armed = true;
  useClock({
    now: () => {
      if (armed && ++clocks === 3) {
        armed = false;
        nested = session.submit('late', 'late direction', { mode: 'steer' });
        admitted = { ...input(session, 'late') };
      }
      return previous.now();
    },
    callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
  });
  try { await bounded(session.cancel()); }
  finally { useClock(previous); }
  assert.ok(nested !== undefined && admitted !== undefined);
  const terminal = terminalRow(session);
  fallback(terminal, 'late', admitted);
  assert.equal(terminal.changes.some(change => change.id.startsWith('conversation:child:') && change.value.status === 'cancelled'), true);
  assert.equal(terminal.changes.some(change => change.id.startsWith('message:') && change.value.role === 'tool'), true);
  assert.deepEqual(await bounded(original.wait()), { status: 'cancelled' });
  assert.deepEqual(await bounded((await nested).wait()), { status: 'completed', output: 'echo:late direction' });
  const messages = session.messages().messages;
  assert.deepEqual(messages.map(message => message.index), messages.map((_message, index) => index + 1));
  assert.deepEqual(messages.filter(message => message.role === 'user').map(message => message.content), ['question', 'late direction']);
});

test('interrupt discard counts surviving steer with the new input and preserves FIFO when capacity allows', async t => {
  for (const full of [false, true]) {
    const originalLane = new ScriptProtocol({ holdFirst: true });
    t.after(() => originalLane.release());
    const steerLane = new PendingProtocol({ text: 'steer answer' });
    const fast = new ScriptProtocol();
    const protocol: ProviderProtocol = { async *stream(request, signal) { yield* (lastContent(request) === 'question' ? originalLane : lastContent(request) === 'direction' ? steerLane : fast).stream(request, signal); } };
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: full ? 1 : 2 } }));
    const original = await session.submit('original', 'question');
    await bounded(originalLane.started.promise);
    const steer = await session.submit('steer', 'direction', { mode: 'steer' });
    const admitted = { ...input(session, 'steer') };
    const follow = full ? undefined : await session.submit('follow', 'follow');
    if (full) {
      const before = readFileSync(session.journal.path);
      await assert.rejects(session.interruptAndSend('new', 'new', { queue: 'discard' }), error => error instanceof ServiceError && error.code === 'queue-full' && error.status === 429);
      assert.deepEqual(readFileSync(session.journal.path), before);
      assert.equal(session.submissions.has('new'), false);
      assert.equal(session.journal.records.has('stop'), false);
      assert.deepEqual(input(session, 'steer'), admitted);
      assert.equal(original.signal.aborted, false);
      originalLane.release();
      await bounded(steerLane.started.promise);
      steerLane.release();
      for (const handle of [original, steer]) assert.deepEqual(await bounded(handle.wait()), { status: 'completed', output: 'steer answer' });
    } else {
      const next = await bounded(session.interruptAndSend('new', 'new', { queue: 'discard' }));
      fallback(terminalRow(session), 'steer', admitted);
      assert.equal(terminalRow(session).changes.find(change => change.id === 'input:new')?.value.status, 'queued');
      assert.deepEqual(await bounded(original.wait()), { status: 'cancelled' });
      assert.deepEqual(await bounded(follow!.wait()), { status: 'discarded', code: 'cancelled' });
      await bounded(steerLane.started.promise);
      assert.equal(next.published(), false);
      steerLane.release();
      assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'steer answer' });
      assert.deepEqual(await bounded(next.wait()), { status: 'completed', output: 'echo:new' });
      assert.deepEqual(fast.requests.map(lastContent), ['new']);
    }
  }
});

test('interrupt final capacity sees clock-reentrant steer and same-id admission wins without a stop', async t => {
  for (const sameId of [false, true]) {
    const held = new ScriptProtocol({ holdFirst: true });
    t.after(() => held.release());
    const { session } = workspace(t, held, defineInteractiveChannel({ ...declaration, limits: { maxQueuedInputs: 1 } }));
    const original = await session.submit('original', 'question');
    await bounded(held.started.promise);
    const previous = clock();
    let clocks = 0;
    let nested: ReturnType<Session['submit']> | undefined;
    let afterNested: Buffer | undefined;
    useClock({
      now: () => {
        if (++clocks === 2) {
          nested = session.submit(sameId ? 'new' : 'inner', 'direction', { mode: 'steer' });
          afterNested = readFileSync(session.journal.path);
        }
        return previous.now();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      const outer = session.interruptAndSend('new', 'outer', { queue: 'discard' });
      if (sameId) assert.equal(await bounded(outer), await bounded(nested!));
      else await assert.rejects(outer, error => error instanceof ServiceError && error.code === 'queue-full');
    } finally { useClock(previous); }
    assert.ok(nested !== undefined && afterNested !== undefined);
    assert.deepEqual(readFileSync(session.journal.path), afterNested);
    assert.equal(input(session, sameId ? 'new' : 'inner').delivery, 'next-step');
    assert.equal(session.journal.records.has('stop'), false);
    assert.equal(original.signal.aborted, false);
    held.release();
    for (const handle of [original, await nested]) assert.deepEqual(await bounded(handle.wait()), { status: 'completed', output: 'echo:direction' });
  }
});
