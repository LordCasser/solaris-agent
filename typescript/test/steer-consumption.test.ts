/** S5 main step consumption: public inputs share the original turn and driver. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol, ScriptProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
const declaration = { name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' };
const parameters = { type: 'object', properties: { n: { type: 'number' } }, required: ['n'] };
const endSchema = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

function call(name: string, id: number, args: unknown): ModelToolCall {
  return { id: `provider-${id}`, name, arguments: JSON.stringify(args) };
}

async function until(ready: () => boolean): Promise<void> {
  await bounded((async () => {
    while (!ready()) await new Promise<void>(resolve => setImmediate(resolve));
  })());
}

function turn(session: Session): Record<string, unknown> {
  const value = session.journal.records.get(`turn:${input(session, 'original').turnId as string}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error('steer consumption exceeded 3 seconds')), 3_000);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

function workspace(t: TestContext, protocol: ProviderProtocol, channel: InteractiveChannel = defineInteractiveChannel(declaration), tools: readonly ToolDefinition[] = [], authorize: Authorize = () => true) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-steer-consumption-'));
  const sessionId = randomUUID();
  const build = (driver: ProviderProtocol) => createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], protocol: driver, registeredTools: tools, authorize, resolveCredential: () => 'secret',
  }) as AgentServer;
  let server = build(protocol);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  t.after(async () => {
    try { await bounded(server.close()); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session,
    async reopen(driver: ProviderProtocol): Promise<Session> {
      await bounded(server.close());
      server = build(driver);
      return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    },
  };
}

function input(session: Session, id: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${id}`);
  assert.ok(typeof value === 'object' && value !== null);
  return value as Record<string, unknown>;
}

function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

test('held plain candidate claims steer into the original turn and both handles receive the next answer', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true });
  t.after(() => protocol.release());
  const { session } = workspace(t, protocol);
  const original = await session.submit('original', 'question');
  await bounded(protocol.started.promise);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  const admitted = { ...input(session, 'steer') };
  const frozen = structuredClone(protocol.requests[0]);
  protocol.release();
  assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: 'echo:direction' });
  assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'echo:direction' });
  await bounded(session.whenIdle());
  const included = input(session, 'steer');
  assert.equal(included.delivery, 'claimed');
  assert.equal(included.status, 'included');
  assert.equal(included.turnId, input(session, 'original').turnId);
  assert.equal(included.acceptedAt, admitted.acceptedAt);
  assert.equal(included.deadlineAt, admitted.deadlineAt);
  assert.equal(steer.attached(), false);
  assert.equal(original.signal.aborted, false);
  assert.equal(protocol.requests.length, 2);
  assert.deepEqual(protocol.requests[0], frozen);
  assert.deepEqual(protocol.requests[1].payload.messages.map(message => message.content).slice(1), ['question', 'direction']);
  const turns = [...session.journal.records].filter(([id]) => id.startsWith('turn:'));
  assert.equal(turns.length, 1);
  assert.equal((turns[0][1] as Record<string, unknown>).requestId, 'original');
  assert.deepEqual(session.messages().messages.map(message => message.content), ['question', 'direction', 'echo:direction']);
  const claim = rows(session).find(row => row.changes.some(change => change.id === 'input:steer' && change.value.delivery === 'claimed'));
  assert.ok(claim !== undefined);
  assert.equal(claim.changes.some(change => change.id.startsWith('message:') && change.value.requestId === 'steer' && change.value.turnId === included.turnId), true);
});

test('standalone end pairs its original assistant and receipt before claiming steer and completing on the next end', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  const script = new ScriptedProtocol([
    { toolCalls: [call('end', 0, { answer: 'old' })] },
    { toolCalls: [call('end', 1, { answer: 'new' })] },
  ]);
  const protocol: ProviderProtocol = {
    async *stream(request) {
      if (script.calls === 0) { started.resolve(); await gate.promise; }
      yield* script.stream(request);
    },
  };
  const echo = defineTool({ name: 'work', description: 'Work.', parameters, execute: value => value });
  const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, tools: ['work'] }), [echo]);
  const original = await session.submit('original', 'question');
  await bounded(started.promise);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  gate.resolve();
  for (const submission of [original, steer]) assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'new' } });
  await bounded(session.whenIdle());
  const messages = session.messages().messages;
  assert.deepEqual(messages.map(message => message.role), ['user', 'assistant', 'tool', 'user', 'assistant', 'tool']);
  assert.deepEqual(messages.map(message => message.index), [1, 2, 3, 4, 5, 6]);
  assert.deepEqual(script.requests[1].payload.messages.map(message => message.role).slice(1), ['user', 'assistant', 'tool', 'user']);
  assert.equal(input(session, 'steer').turnId, input(session, 'original').turnId);
  assert.equal([...session.journal.records.keys()].filter(id => id.startsWith('turn:')).length, 1);
});

test('held S6 batch pairs every receipt before two FIFO steers join the original turn and keeps its tool quota', async t => {
  for (const overflow of [false, true]) {
    const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
    t.after(() => gates.forEach(gate => gate.resolve()));
    const started = Promise.withResolvers<void>();
    const secondFinished = Promise.withResolvers<void>();
    const executed: number[] = [];
    const work = defineTool({
      name: 'work', description: 'Work.', parameters, replay: 'safe',
      execute: async value => {
        const n = (value as { n: number }).n;
        executed.push(n);
        if (executed.length === 2) started.resolve();
        await gates[n]?.promise;
        if (n === 1) secondFinished.resolve();
        return { n };
      },
    });
    const protocol = new ScriptedProtocol([
      { toolCalls: [call('work', 0, { n: 0 }), call('work', 1, { n: 1 })] },
      overflow ? { toolCalls: [call('work', 2, { n: 2 })] } : { text: 'done' },
    ]);
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, tools: ['work'], limits: { maxConcurrentTools: 2, maxToolCalls: 2 } }), [work]);
    const original = await session.submit('original', 'question');
    await bounded(started.promise);
    const first = await session.submit('z-first', 'first', { mode: 'steer' });
    const second = await session.submit('a-second', 'second', { mode: 'steer' });
    gates[1].resolve();
    await bounded(secondFinished.promise);
    assert.equal(input(session, 'z-first').status, 'queued');
    assert.equal(input(session, 'a-second').status, 'queued');
    assert.equal(session.messages().messages.some(message => message.requestId === 'z-first'), false);
    gates[0].resolve();
    const expected = overflow ? { status: 'failed', code: 'tool-limit' } : { status: 'completed', output: 'done' };
    for (const submission of [original, first, second]) assert.deepEqual(await bounded(submission.wait()), expected);
    await bounded(session.whenIdle());
    assert.deepEqual(executed, [0, 1]);
    const messages = session.messages().messages;
    assert.deepEqual(messages.slice(0, 6).map(message => message.role), ['user', 'assistant', 'tool', 'tool', 'user', 'user']);
    assert.deepEqual(messages.filter(message => message.role === 'user').map(message => message.content), ['question', 'first', 'second']);
    const claimRow = rows(session).find(row => row.changes.some(change => change.id === 'input:z-first' && change.value.delivery === 'claimed'));
    assert.ok(claimRow !== undefined);
    assert.deepEqual(claimRow.changes.filter(change => change.id.startsWith('message:')).map(change => change.value.content), ['first', 'second']);
    assert.equal(input(session, 'z-first').turnId, input(session, 'original').turnId);
    assert.equal(input(session, 'a-second').turnId, input(session, 'original').turnId);
    assert.equal(first.attached(), false);
    assert.equal(second.attached(), false);
    assert.equal(protocol.requests.length, 2);
  }
});

test('completion catches steer admitted after its async gate and by the final timestamp callback', async t => {
  for (const entry of ['plain', 'end'] as const) for (const timing of ['after-gate', 'final-clock', 'final-recheck'] as const) {
    const work = defineTool({ name: 'work', description: 'Work.', parameters, execute: value => value });
    const script = new ScriptedProtocol(entry === 'plain' ? [{ text: 'old' }, { text: 'new' }] : [
      { toolCalls: [call('end', 0, { answer: 'old' })] }, { toolCalls: [call('end', 1, { answer: 'new' })] },
    ]);
    const { session } = workspace(t, script, defineInteractiveChannel({ ...declaration, ...(entry === 'end' ? { tools: ['work'] } : {}) }), entry === 'end' ? [work] : []);
    const previous = clock();
    let boundaryClocks = 0;
    let nested: ReturnType<Session['submit']> | undefined;
    let armed = true;
    useClock({
      now: () => {
        const succeeded = [...session.journal.records].some(([id, value]) => id.startsWith(entry === 'end' ? 'call:' : 'attempt:') && (value as { status?: string }).status === 'succeeded');
        const trigger = timing === 'after-gate' ? 1 : timing === 'final-clock' ? 2 : 3;
        if (armed && succeeded && ++boundaryClocks === trigger) {
          armed = false;
          const admit = () => { nested = session.submit('steer', 'late direction', { mode: 'steer' }); };
          if (timing === 'after-gate') queueMicrotask(admit);
          else admit();
        }
        return previous.now();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      const original = await session.submit('original', 'question');
      const expected = { status: 'completed', output: entry === 'plain' ? 'new' : { answer: 'new' } };
      assert.deepEqual(await bounded(original.wait()), expected);
      assert.ok(nested !== undefined);
      assert.deepEqual(await bounded((await nested).wait()), expected);
      assert.equal(script.requests.length, 2);
      assert.equal(input(session, 'steer').delivery, 'claimed');
      assert.equal(input(session, 'steer').turnId, input(session, 'original').turnId);
      assert.equal(session.messages().messages.some(message => message.role === 'assistant' && message.content === 'old'), false);
    } finally { useClock(previous); }
  }
});

test('final synchronous completion rechecks cancellation, close and the original deadline after clock reentry', async t => {
  for (const entry of ['plain', 'end'] as const) for (const action of ['cancel', 'close', 'deadline'] as const) {
    const previous = clock();
    const base = Date.parse('2026-11-05T12:00:00Z');
    let instant = base;
    const work = defineTool({ name: 'work', description: 'Work.', parameters, execute: value => value });
    const script = new ScriptedProtocol(entry === 'plain' ? [{ text: 'old' }] : [{ toolCalls: [call('end', 0, { answer: 'old' })] }]);
    const { session } = workspace(t, script, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000 }, ...(entry === 'end' ? { tools: ['work'] } : {}) }), entry === 'end' ? [work] : []);
    let boundaryClocks = 0;
    let armed = true;
    let control: Promise<unknown> | undefined;
    useClock({
      now: () => {
        const succeeded = [...session.journal.records].some(([id, value]) => id.startsWith(entry === 'end' ? 'call:' : 'attempt:') && (value as { status?: string }).status === 'succeeded');
        if (armed && succeeded && ++boundaryClocks === 3) {
          armed = false;
          if (action === 'cancel') control = session.cancel();
          else if (action === 'close') control = session.close();
          else instant = base + 60_000;
        }
        return new Date(instant).toISOString();
      },
      callLater: (milliseconds, callback) => previous.callLater(milliseconds, callback),
    });
    try {
      const original = await session.submit('original', 'question');
      const expected = action === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: action === 'close' ? 'stop-unknown' : 'deadline' };
      assert.deepEqual(await bounded(original.wait()), expected);
      if (control !== undefined) await bounded(control);
      assert.equal(armed, false);
      assert.equal(script.calls, 1);
      assert.equal(turn(session).status, action === 'close' ? 'running' : expected.status);
      assert.equal([...session.journal.records].some(([id, value]) => id.startsWith('turn:') && (value as { status?: string }).status === 'completed'), false);
    } finally { useClock(previous); }
  }
});

test('expired pending is discarded without another model; valid peers claim once with the earliest original deadline', async t => {
  for (const withValid of [false, true]) {
    const previous = clock();
    const base = Date.parse('2026-11-05T12:00:00Z');
    let instant = base;
    useClock({ now: () => new Date(instant).toISOString(), callLater: () => ({ cancel() {} }) });
    const protocol = new ScriptProtocol({ holdFirst: true });
    t.after(() => protocol.release());
    try {
      const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, limits: { timeoutMs: 60_000 } }));
      const original = await session.submit('original', 'question');
      await bounded(protocol.started.promise);
      const originalInput = { ...input(session, 'original') };
      instant = base - 50_000;
      const expired = await session.submit('expired', 'too old', { mode: 'steer' });
      let valid: Awaited<ReturnType<Session['submit']>> | undefined;
      instant = base - 30_000;
      if (withValid) valid = await session.submit('valid', 'valid direction', { mode: 'steer' });
      const acceptedValid = withValid ? { ...input(session, 'valid') } : undefined;
      instant = base + 20_000;
      protocol.release();
      assert.deepEqual(await bounded(original.wait()), { status: 'completed', output: withValid ? 'echo:valid direction' : 'echo:question' });
      assert.deepEqual(await bounded(expired.wait()), { status: 'discarded', code: 'deadline' });
      assert.equal('turnId' in input(session, 'expired'), false);
      assert.equal(session.messages().messages.some(message => message.requestId === 'expired'), false);
      assert.equal(protocol.requests.length, withValid ? 2 : 1);
      assert.equal(input(session, 'original').deadlineAt, originalInput.deadlineAt);
      if (valid !== undefined) {
        assert.deepEqual(await bounded(valid.wait()), await bounded(original.wait()));
        assert.equal(input(session, 'valid').acceptedAt, acceptedValid?.acceptedAt);
        assert.equal(input(session, 'valid').deadlineAt, acceptedValid?.deadlineAt);
        assert.equal(turn(session).deadlineAt, new Date(base + 30_000).toISOString());
        const claimRow = rows(session).find(row => row.changes.some(change => change.id === 'input:valid' && change.value.delivery === 'claimed'));
        assert.ok(claimRow?.changes.some(change => change.id === 'input:expired' && change.value.status === 'discarded'));
      }
    } finally { useClock(previous); }
  }
});

test('tool execution observes the tightened turn deadline while opening admission stays unchanged', async t => {
  const previous = clock();
  const base = Date.parse('2026-11-05T12:00:00Z');
  let instant = base;
  useClock({ now: () => new Date(instant).toISOString(), callLater: () => ({ cancel() {} }) });
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let calls = 0;
  let executed = 0;
  const work = defineTool({ name: 'work', description: 'Work.', parameters, execute: value => { executed += 1; return value; } });
  const protocol: ProviderProtocol = {
    async *stream() {
      if (++calls === 1) { started.resolve(); await gate.promise; yield { type: 'result', text: 'old', stop: 'stop' }; }
      else { instant = base + 31_000; yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('work', 0, { n: 0 })] }; }
    },
  };
  try {
    const { session } = workspace(t, protocol, defineInteractiveChannel({ ...declaration, tools: ['work'], limits: { timeoutMs: 60_000, maxConcurrentTools: 2 } }), [work]);
    const original = await session.submit('original', 'question');
    await bounded(started.promise);
    instant = base - 30_000;
    const steer = await session.submit('steer', 'direction', { mode: 'steer' });
    instant = base + 20_000;
    gate.resolve();
    for (const submission of [original, steer]) assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'deadline' });
    assert.equal(calls, 2);
    assert.equal(executed, 0);
    assert.equal(turn(session).deadlineAt, new Date(base + 30_000).toISOString());
    assert.equal(input(session, 'original').deadlineAt, new Date(base + 60_000).toISOString());
  } finally { useClock(previous); }
});

test('steer wakes the main completion join and continues its original turn without changing the child join constraint', async t => {
  const childGate = Promise.withResolvers<void>();
  const childStarted = Promise.withResolvers<void>();
  const thirdMain = Promise.withResolvers<void>();
  const finalGate = Promise.withResolvers<void>();
  t.after(() => { childGate.resolve(); finalGate.resolve(); });
  let mainCalls = 0;
  const protocol: ProviderProtocol = {
    async *stream(request) {
      if (request.payload.messages[0].content.includes('CHILD-PROBE')) {
        childStarted.resolve();
        await childGate.promise;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('end', 5, { answer: 'child done' })] };
      } else {
        mainCalls += 1;
        if (mainCalls === 1) yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('conversation_create', 0, { key: 'probe', target: 'probe', material: 'find it' })] };
        else if (mainCalls === 2) yield { type: 'result', text: 'old candidate', stop: 'stop' };
        else {
          assert.equal(mainCalls, 3);
          assert.equal(request.payload.messages.at(-1)?.content, 'direction');
          thirdMain.resolve();
          await finalGate.promise;
          yield { type: 'result', text: 'new answer', stop: 'stop' };
        }
      }
    },
  };
  const channel = defineInteractiveChannel({ ...declaration, delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD-PROBE', end: endSchema } } } });
  const { session } = workspace(t, protocol, channel);
  const original = await session.submit('original', 'question');
  await bounded(childStarted.promise);
  await until(() => session.delegation?.waiters.length === 1 && mainCalls === 2);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  await bounded(thirdMain.promise);
  assert.equal(original.published(), false);
  const child = [...session.journal.records].find(([id]) => id.startsWith('conversation:child:'))?.[1] as Record<string, unknown>;
  assert.equal(child.status, 'working');
  assert.equal((child.parent as Record<string, unknown>).turnId, input(session, 'original').turnId);
  finalGate.resolve();
  await until(() => session.delegation?.waiters.length === 1);
  assert.equal(original.published(), false, 'the replacement candidate must still join the original child');
  childGate.resolve();
  for (const submission of [original, steer]) assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'new answer' });
  assert.equal(mainCalls, 3);
  assert.equal(input(session, 'steer').turnId, input(session, 'original').turnId);
});

test('steer notification leaves an admitted observe wait running until its original child completes', async t => {
  const childGate = Promise.withResolvers<void>();
  const childStarted = Promise.withResolvers<void>();
  t.after(() => childGate.resolve());
  let mainCalls = 0;
  const protocol: ProviderProtocol = {
    async *stream(request) {
      if (request.payload.messages[0].content.includes('CHILD-PROBE')) {
        childStarted.resolve();
        await childGate.promise;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('end', 4, { answer: 'child done' })] };
      } else {
        mainCalls += 1;
        if (mainCalls === 1) yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('conversation_create', 0, { key: 'probe', target: 'probe', material: 'find it' })] };
        else if (mainCalls === 2) yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('conversation_observe', 1, { wait: true })] };
        else {
          assert.equal(mainCalls, 3);
          assert.deepEqual(request.payload.messages.slice(-2).map(message => message.role), ['tool', 'user']);
          assert.equal(request.payload.messages.at(-1)?.content, 'direction');
          yield { type: 'result', text: 'new answer', stop: 'stop' };
        }
      }
    },
  };
  const channel = defineInteractiveChannel({ ...declaration, delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'CHILD-PROBE', end: endSchema } } } });
  const { session } = workspace(t, protocol, channel);
  const original = await session.submit('original', 'question');
  await bounded(childStarted.promise);
  await until(() => session.delegation?.waiters.length === 1 && mainCalls === 2);
  const waitCall = [...session.journal.records].find(([id, value]) => id.startsWith('call:') && (value as { name?: string }).name === 'conversation_observe');
  assert.ok(waitCall !== undefined);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal((session.journal.records.get(waitCall[0]) as { status: string }).status, 'running');
  assert.equal(input(session, 'steer').delivery, 'next-step');
  assert.equal(session.messages().messages.some(message => message.requestId === 'steer'), false);
  assert.equal(mainCalls, 2);
  assert.equal(original.published(), false);
  childGate.resolve();
  for (const submission of [original, steer]) assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'new answer' });
  const messages = session.messages().messages;
  assert.deepEqual(messages.map(message => message.role), ['user', 'assistant', 'tool', 'assistant', 'tool', 'user', 'assistant']);
  assert.deepEqual(messages.map(message => message.index), [1, 2, 3, 4, 5, 6, 7]);
  assert.equal(JSON.parse(messages[4].content).reason, 'completed');
  assert.equal(input(session, 'steer').turnId, input(session, 'original').turnId);
});

test('claimed input cancellation resolves the canonical original turn and cold handles replay its shared result', async t => {
  const first = new ScriptProtocol({ holdFirst: true });
  const second = new PendingProtocol();
  t.after(() => first.release());
  let streams = 0;
  const protocol: ProviderProtocol = {
    async *stream(request, signal) { yield* (++streams === 1 ? first.stream(request) : second.stream(request, signal)); },
  };
  const space = workspace(t, protocol);
  const { session } = space;
  const original = await session.submit('original', 'question');
  await bounded(first.started.promise);
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  first.release();
  await bounded(second.started.promise);
  assert.equal(input(session, 'steer').delivery, 'claimed');
  const target = input(session, 'steer').turnId as string;
  assert.deepEqual(await bounded(session.cancel(target)), { status: 'cancelled' });
  for (const submission of [original, steer]) assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });
  assert.equal((session.journal.records.get('stop') as { requestId: string }).requestId, 'original');
  assert.equal(turn(session).requestId, 'original');
  assert.equal(original.signal.aborted, true);
  assert.equal(steer.attached(), false);
  assert.equal(streams, 2);
  const coldProtocol = new FakeProtocol();
  const restored = await space.reopen(coldProtocol);
  const before = readFileSync(restored.journal.path);
  for (const requestId of ['original', 'steer']) {
    const replay = await restored.submit(requestId, '', { mode: 'steer' });
    assert.deepEqual(await bounded(replay.wait()), { status: 'cancelled' });
    assert.equal(replay.attached(), false);
  }
  assert.deepEqual(await bounded(restored.cancel(target)), { status: 'cancelled' });
  assert.equal(coldProtocol.calls, 0);
  assert.deepEqual(restored.messages().messages.map(message => message.content), ['question', 'direction']);
  assert.deepEqual(readFileSync(restored.journal.path), before);
});

test('real Journal refuses an oversized claim batch without partial membership, messages or a second driver', async t => {
  const protocol = new ScriptProtocol({ holdFirst: true });
  t.after(() => protocol.release());
  const { session } = workspace(t, protocol);
  const original = await session.submit('original', 'question');
  await bounded(protocol.started.promise);
  const first = await session.submit('first', 'x'.repeat(600_000), { mode: 'steer' });
  const second = await session.submit('second', 'y'.repeat(600_000), { mode: 'steer' });
  const admitted = ['first', 'second'].map(id => ({ ...input(session, id) }));
  const before = rows(session).length;
  protocol.release();
  assert.deepEqual(await bounded(original.wait()), { status: 'failed', code: 'record-too-large' });
  await bounded(original.join());
  assert.equal(protocol.requests.length, 1);
  assert.equal(turn(session).status, 'running', 'the rejected failure batch also leaves its recoverable original turn');
  assert.deepEqual(['first', 'second'].map(id => input(session, id)), admitted);
  assert.deepEqual(session.messages().messages.map(message => message.content), ['question']);
  assert.equal(first.attached(), false);
  assert.equal(second.attached(), false);
  assert.equal(first.published(), false);
  assert.equal(second.published(), false);
  const appended = rows(session).slice(before);
  assert.equal(appended.length, 1, 'only the received model attempt may append before the refused claim');
  assert.equal(appended[0].changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded'), true);
  assert.equal(appended[0].changes.some(change => change.id.startsWith('input:') || change.id.startsWith('message:')), false);
});

test('cold opening an already claimed running steer restores membership and history with zero new dispatch or message', async t => {
  const first = new ScriptProtocol({ holdFirst: true });
  const second = new PendingProtocol();
  t.after(() => first.release());
  let streams = 0;
  const protocol: ProviderProtocol = {
    async *stream(request, signal) { yield* (++streams === 1 ? first.stream(request) : second.stream(request, signal)); },
  };
  const space = workspace(t, protocol);
  await space.session.submit('original', 'question');
  await bounded(first.started.promise);
  await space.session.submit('steer', 'direction', { mode: 'steer' });
  first.release();
  await bounded(second.started.promise);
  const claimed = { ...input(space.session, 'steer') };
  assert.equal(claimed.delivery, 'claimed');
  const coldProtocol = new FakeProtocol();
  const restored = await space.reopen(coldProtocol);
  const before = readFileSync(restored.journal.path);
  const replay = await restored.submit('steer', '', { mode: 'steer' });
  assert.deepEqual(input(restored, 'steer'), claimed);
  assert.equal(replay.attached(), false);
  assert.equal(replay.published(), false);
  assert.equal(coldProtocol.calls, 0);
  assert.deepEqual(restored.messages().messages.map(message => message.content), ['question', 'direction']);
  assert.deepEqual(readFileSync(restored.journal.path), before);
  assert.equal(rows(restored).filter(row => row.changes.some(change => change.id === 'input:steer' && change.value.delivery === 'claimed')).length, 1);
});
