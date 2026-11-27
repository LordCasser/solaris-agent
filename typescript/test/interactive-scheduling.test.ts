/** Scheduling opt-in through the public interactive Session and its ordinary answer owner. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setImmediate as nextTick } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool, ModelError } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { schedulingGuidance } from '../src/core/model/schedulingPrompt.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { SubmissionHandle } from '../src/session/public.js';
import type { Authorize } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

function open(t: TestContext, protocol: ProviderProtocol, tools: readonly ToolDefinition[], options: {
  enabled?: boolean;
  mode?: 'overlap' | 'control';
  authorize?: Authorize;
  resolveCredential?: () => string;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-interactive-scheduling-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer with the tool results.',
      tools: tools.map(tool => tool.name), limits: { maxConcurrentTools: 2, maxModelCalls: 5 },
      ...(options.enabled === false ? {} : { toolScheduling: options.mode === undefined ? {} : { mode: options.mode } }),
    })],
    providers: [PROVIDER], registeredTools: tools, protocol,
    authorize: options.authorize ?? (() => true), resolveCredential: options.resolveCredential ?? (() => 'secret'),
  });
  t.after(async () => {
    try { await server.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

function call(id: string, name: string, args: object = {}): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function receipt(request: ModelRequest, id: string): string {
  const paired = request.payload.messages.filter(message => message.role === 'tool' && message.callId === id);
  assert.equal(paired.length, 1, `one receipt for ${id}`);
  return paired[0].content;
}

function hasLateOutput(request: ModelRequest, body: string): boolean {
  return request.payload.messages.some(message => message.role === 'user'
    && message.content.includes('"type":"tool_scheduling_results"') && message.content.includes(body));
}

async function during<T>(submission: SubmissionHandle, step: Promise<T>): Promise<T> {
  return await Promise.race([step, submission.wait().then(outcome => {
    throw new Error(`Turn settled before the expected event: ${JSON.stringify(outcome)}`);
  })]);
}

async function stopped(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return;
  await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
}

const OBJECT = { type: 'object', additionalProperties: false };
const TIMEOUT = { timeout: 10_000 };

test('only an opt-in tool-free main Turn offers the scheduling control without a first-round task notice', TIMEOUT, async (t) => {
  for (const enabled of [false, true]) {
    const protocol = new FakeProtocol({ text: 'done' });
    const session = open(t, protocol, [], { enabled });
    const submission = await session.submit('input', 'respond');
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
    assert.equal(protocol.calls, 1);
    const [request] = protocol.requests;
    assert.equal(request.payload.tools?.some(tool => tool.name === 'background_task') ?? false, enabled);
    const systems = request.payload.messages.filter(message => message.role === 'system');
    assert.equal(systems.some(message => message.content.includes('<tasks ')), false);
    const prefix = schedulingGuidance(2, 'control');
    if (enabled) {
      assert.ok(systems[0]?.content.endsWith(prefix));
      assert.match(systems[0].content, /queue_id/);
    } else {
      assert.equal(systems.some(message => message.content.includes('<tasks ') || message.content.includes('queue_id')), false);
    }
    assert.equal(request.onTransportConfirmed !== undefined, enabled);
  }
});

test('an overlap session publishes no scheduling surface and overlaps one tool', TIMEOUT, async (t) => {
  let active = 0;
  let peak = 0;
  const entered = new Map<string, ReturnType<typeof Promise.withResolvers<void>>>();
  const release = new Map<string, ReturnType<typeof Promise.withResolvers<void>>>();
  for (const label of ['a', 'b']) {
    entered.set(label, Promise.withResolvers());
    release.set(label, Promise.withResolvers());
  }
  const second = Promise.withResolvers<ModelRequest>();
  const third = Promise.withResolvers<ModelRequest>();
  const requests: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request) {
      requests.push(request);
      if (requests.length === 1) {
        const names = request.payload.tools?.map(tool => tool.name) ?? [];
        assert.equal(names.includes('background_task'), false);
        assert.deepEqual(names, ['work', 'read_artifact']);
        for (const tool of request.payload.tools ?? []) {
          const properties = ((tool.parameters as { properties?: object }).properties ?? {}) as Record<string, unknown>;
          assert.equal('queue_id' in properties, false, tool.name);
          assert.equal('force_serial' in properties, false, tool.name);
        }
        const prefix = request.payload.messages.find(message => message.role === 'system')?.content ?? '';
        assert.equal(prefix.includes('queue_id'), false);
        assert.equal(prefix.includes('force_serial'), false);
        assert.equal(prefix.includes('background_task'), false);
        assert.ok(prefix.endsWith(schedulingGuidance(2, 'overlap')));
        yield { type: 'result', stop: 'tools', text: '', toolCalls: [call('a', 'work', { label: 'a' }), call('b', 'work', { label: 'b' })] };
        return;
      }
      if (requests.length === 2) {
        second.resolve(request);
        yield { type: 'result', stop: 'stop', text: 'early' };
        return;
      }
      third.resolve(request);
      yield { type: 'result', stop: 'stop', text: 'done' };
    },
  };
  const session = open(t, protocol, [defineTool({
    name: 'work', description: 'One overlapping job.', parameters: { ...OBJECT, properties: { label: { type: 'string' } } },
    execute: async (args, context) => {
      const label = (args as { label: string }).label;
      active += 1;
      peak = Math.max(peak, active);
      entered.get(label)?.resolve();
      try {
        const signal = context.signal;
        await new Promise<void>((resolve, reject) => {
          const finish = (): void => resolve();
          const stop = (): void => reject(new Error('the execution was stopped'));
          if (signal?.aborted) { stop(); return; }
          signal?.addEventListener('abort', stop, { once: true });
          void release.get(label)?.promise.then(() => {
            signal?.removeEventListener('abort', stop);
            finish();
          }, reject);
        });
        return label === 'a' ? 'result-a' : 'result-b';
      } finally {
        active -= 1;
      }
    },
  })], { mode: 'overlap' });
  try {
    const submission = await session.submit('input', 'start');
    await during(submission, Promise.all([entered.get('a')!.promise, entered.get('b')!.promise]));
    assert.equal(peak, 2);
    assert.equal(active, 2);
    release.get('a')!.resolve();
    const delivered = await during(submission, second.promise);
    assert.equal(JSON.stringify(delivered.payload.messages).includes('result-a'), true);
    assert.equal(JSON.stringify(delivered.payload.messages).includes('result-b'), false);
    release.get('b')!.resolve();
    const late = await during(submission, third.promise);
    assert.equal(JSON.stringify(late.payload.messages).includes('result-b'), true);
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
    assert.equal(peak, 2);
  } finally {
    for (const gate of release.values()) gate.resolve();
  }
});

test('an interrupted confirmation keeps the tail held until its current answer reaches the provider', TIMEOUT, async (t) => {
  const staleRequest = Promise.withResolvers<ModelRequest>();
  const liveRequest = Promise.withResolvers<ModelRequest>();
  const rejectedDelivery = Promise.withResolvers<ModelRequest>();
  const confirmLive = Promise.withResolvers<void>();
  const replyLive = Promise.withResolvers<void>();
  const enteredTail = Promise.withResolvers<void>();
  const finishTail = Promise.withResolvers<void>();
  const requests: ModelRequest[] = [];
  let tailStarts = 0;
  const protocol: ProviderProtocol = {
    async *stream(request, signal) {
      requests.push(request);
      if (requests.length === 1) {
        yield { type: 'result', stop: 'tools', text: '', toolCalls: [call('force', 'first', { force_serial: true }), call('tail', 'later')] };
      } else if (requests.length === 2) {
        staleRequest.resolve(request);
        await stopped(signal);
        request.onTransportConfirmed?.();
        yield { type: 'result', stop: 'stop', text: 'stale' };
      } else if (requests.length === 3) {
        liveRequest.resolve(request);
        await confirmLive.promise;
        request.onTransportConfirmed?.();
        await replyLive.promise;
        yield { type: 'result', stop: 'stop', text: 'premature candidate' };
      } else if (requests.length === 4) {
        request.onTransportConfirmed?.();
        rejectedDelivery.resolve(request);
        await stopped(signal);
        yield { type: 'result', stop: 'stop', text: 'interrupted delivery' };
      } else {
        yield { type: 'result', stop: 'stop', text: 'answer with late result' };
      }
    },
  };
  const session = open(t, protocol, [
    defineTool({ name: 'first', description: 'Make the barrier.', parameters: OBJECT, execute: args => {
      assert.deepEqual(args, {});
      return 'barrier-result';
    } }),
    defineTool({ name: 'later', description: 'Finish the held tail.', parameters: OBJECT, execute: async () => {
      tailStarts += 1;
      enteredTail.resolve();
      await finishTail.promise;
      return 'tail-result';
    } }),
  ]);
  try {
    const submission = await session.submit('input', 'start');
    const interrupted = await during(submission, staleRequest.promise);
    assert.match(receipt(interrupted, 'force'), /barrier-result/);
    assert.match(receipt(interrupted, 'tail'), /queued/);
    assert.equal(tailStarts, 0);
    const turnId = session.findInput('input')?.turnId;
    assert.ok(turnId);
    const correction = await session.submit('correction', 'use the corrected instruction', { mode: 'interrupt', turnId });
    const current = await during(submission, liveRequest.promise);
    assert.equal(tailStarts, 0);
    assert.match(receipt(current, 'force'), /barrier-result/);
    assert.ok(current.payload.messages.some(message => message.role === 'user' && message.content === 'use the corrected instruction'));
    confirmLive.resolve();
    await during(submission, enteredTail.promise);
    assert.equal(tailStarts, 1);
    assert.equal(hasLateOutput(current, 'tail-result'), false);
    replyLive.resolve();
    await nextTick();
    assert.equal(requests.length, 3);
    assert.equal(session.view().active, true);
    finishTail.resolve();
    const carryingResult = await during(submission, rejectedDelivery.promise);
    assert.equal(hasLateOutput(carryingResult, 'tail-result'), true);
    const secondCorrection = await session.submit('another-correction', 'keep the tool result', { mode: 'interrupt', turnId });
    assert.deepEqual(await submission.wait(), { status: 'completed', output: 'answer with late result' });
    assert.deepEqual(await correction.wait(), { status: 'completed', output: 'answer with late result' });
    assert.deepEqual(await secondCorrection.wait(), { status: 'completed', output: 'answer with late result' });
    assert.equal(requests.length, 5);
    assert.equal(hasLateOutput(requests[4], 'tail-result'), true);
    assert.equal(tailStarts, 1);
  } finally {
    confirmLive.resolve();
    replyLive.resolve();
    finishTail.resolve();
  }
});

test('an overflow summary cannot release the barrier carried by its replacement answer', TIMEOUT, async (t) => {
  const replacement = Promise.withResolvers<ModelRequest>();
  const confirm = Promise.withResolvers<void>();
  const tailEntered = Promise.withResolvers<void>();
  const requests: ModelRequest[] = [];
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const session = open(t, {
    async *stream(request) {
      requests.push(request);
      switch (requests.length) {
        case 1:
          yield { type: 'result', text: 'a'.repeat(6_000), stop: 'stop' };
          return;
        case 2:
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [call('force', 'first', { force_serial: true }), call('tail', 'later')] };
          return;
        case 3:
          throw new ModelError('context-overflow');
        case 4:
          assert.equal(request.onTransportConfirmed, undefined);
          assert.equal(request.payload.messages.some(message => message.content.startsWith('<tasks ')), false);
          yield { type: 'result', text: summary, stop: 'stop' };
          return;
        case 5:
          replacement.resolve(request);
          await confirm.promise;
          assert.ok(request.onTransportConfirmed);
          request.onTransportConfirmed();
          yield { type: 'result', text: 'candidate before late result', stop: 'stop' };
          return;
        default:
          yield { type: 'result', text: 'finished after overflow', stop: 'stop' };
      }
    },
  }, [
    defineTool({ name: 'first', description: 'Create a send barrier.', parameters: OBJECT, execute: () => 'force-result' }),
    defineTool({ name: 'later', description: 'Finish the held tail.', parameters: OBJECT, execute: () => {
      tailEntered.resolve();
      return 'tail-after-overflow';
    } }),
  ]);
  try {
    const prior = await session.submit('prior', 'establish history');
    assert.equal((await prior.wait()).status, 'completed');
    const active = await session.submit('current', 'u'.repeat(6_500));
    const current = await during(active, replacement.promise);
    assert.equal(receipt(current, 'force'), receipt(requests[2], 'force'));
    assert.deepEqual(current.payload.messages.at(-1), requests[2].payload.messages.at(-1));
    requests[2].onTransportConfirmed?.();
    let entered = false;
    void tailEntered.promise.then(() => { entered = true; });
    await nextTick();
    assert.equal(entered, false);
    confirm.resolve();
    await during(active, tailEntered.promise);
    assert.deepEqual(await active.wait(), { status: 'completed', output: 'finished after overflow' });
    assert.equal(requests.length, 6);
    assert.equal(hasLateOutput(requests[5], 'tail-after-overflow'), true);
  } finally {
    confirm.resolve();
  }
});

test('a finished scheduled tool is read with its original scalar prepared snapshot', TIMEOUT, async (t) => {
  for (const allowed of [true, false]) {
    const finish = Promise.withResolvers<void>();
    const handback = Promise.withResolvers<ModelRequest>();
    const lateReads: unknown[] = [];
    const requests: ModelRequest[] = [];
    const executed: unknown[] = [];
    let finished = false;
    let parsed = 0;
    const session = open(t, {
      async *stream(request) {
        requests.push(request);
        if (requests.length === 1) {
          yield { type: 'result', stop: 'tools', text: '', toolCalls: [call('slow', 'scalar'), call('fast', 'fast')] };
          return;
        }
        if (requests.length === 2) handback.resolve(request);
        yield { type: 'result', stop: 'stop', text: requests.length === 2 ? 'candidate' : 'answer with scalar result' };
      },
    }, [
      defineTool({
        name: 'scalar', description: 'Use a scalar prepared snapshot.', parameters: OBJECT, sources: ['source:scalar'],
        parse: () => ({ toJSON() { parsed += 1; return 'original'; } }),
        execute: async args => {
          executed.push(args);
          await finish.promise;
          finished = true;
          return 'scalar-result';
        },
      }),
      defineTool({ name: 'fast', description: 'Hand back while the slow tool runs.', parameters: OBJECT, execute: () => null }),
    ], {
      authorize: ({ action, tool, sources }) => {
        if (action !== 'read' || tool?.name !== 'scalar') return true;
        assert.deepEqual(sources, ['source:scalar']);
        assert.equal(tool.arguments, 'original');
        if (finished) lateReads.push(tool.arguments);
        return !finished || allowed;
      },
    });
    try {
      const submission = await session.submit('input', 'start the two tools');
      const firstFollowup = await during(submission, handback.promise);
      assert.match(receipt(firstFollowup, 'slow'), /running/);
      assert.deepEqual(executed, ['original']);
      finish.resolve();
      const outcome = await submission.wait();
      assert.equal(parsed, 1);
      assert.ok(lateReads.includes('original'));
      if (allowed) {
        assert.deepEqual(outcome, { status: 'completed', output: 'answer with scalar result' });
        assert.equal(requests.length, 3);
        assert.equal(hasLateOutput(requests[2], 'scalar-result'), true);
      } else {
        assert.deepEqual(outcome, { status: 'completed', output: 'candidate' });
        assert.equal(requests.length, 2);
        assert.equal(requests.some(request => hasLateOutput(request, 'scalar-result')), false);
      }
    } finally {
      finish.resolve();
    }
  }
});

test('send rechecks the original prepared argument artifact and sources before releasing a barrier', TIMEOUT, async (t) => {
  const original = 'prepared-'.padEnd(70_000, 'p');
  let sends = 0;
  let credentialCalls = 0;
  let allowed = true;
  let preparedReadAfterRevocation = false;
  let tails = 0;
  const session = open(t, {
    async *stream() {
      sends += 1;
      yield { type: 'result', stop: 'tools', text: '', toolCalls: [call('barrier', 'first', { force_serial: true }), call('tail', 'later')] };
    },
  }, [
    defineTool({
      name: 'first', description: 'Return the authorized result.',
      parameters: { ...OBJECT, properties: { data: { type: 'string' } } },
      sources: ['source:first'], parse: () => ({ data: original }), execute: () => 'private-result',
    }),
    defineTool({ name: 'later', description: 'Run after sending the result.', parameters: OBJECT, execute: () => { tails += 1; return null; } }),
  ], {
    resolveCredential: () => {
      credentialCalls += 1;
      if (credentialCalls === 2) allowed = false;
      return 'secret';
    },
    authorize: ({ action, tool, sources }) => {
      if (action !== 'read' || tool?.name !== 'first') return true;
      assert.deepEqual(sources, ['source:first']);
      assert.deepEqual(tool.arguments, { data: original });
      if (!allowed) preparedReadAfterRevocation = true;
      return allowed;
    },
  });
  const submission = await session.submit('input', 'call the tools');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(preparedReadAfterRevocation, true);
  assert.equal(sends, 1);
  assert.equal(tails, 0);
});

class ManualClock implements Clock {
  private time = Date.parse('2026-01-01T00:00:00.000Z');
  private readonly timers = new Map<() => void, number>();

  now(): string { return new Date(this.time).toISOString(); }

  callLater(milliseconds: number, callback: () => void): Timer {
    this.timers.set(callback, this.time + milliseconds);
    return { cancel: () => { this.timers.delete(callback); } };
  }

  advance(milliseconds: number): void {
    this.time += milliseconds;
    for (const [callback, at] of this.timers) {
      if (at > this.time) continue;
      this.timers.delete(callback);
      callback();
    }
  }
}

test('the all-slow batch stays parked without spurious handbacks and cancels with one original receipt', TIMEOUT, async (t) => {
  const clock = new ManualClock();
  const previous = useClock(clock);
  const entered = Promise.withResolvers<AbortSignal>();
  let requests = 0;
  const session = open(t, {
    async *stream() {
      requests += 1;
      if (requests === 1) yield { type: 'result', stop: 'tools', text: '', toolCalls: [call('slow', 'slow')] };
      else yield { type: 'result', stop: 'stop', text: 'unexpected handback' };
    },
  }, [defineTool({ name: 'slow', description: 'Wait for owner stop.', parameters: OBJECT, execute: async (_args, context) => {
    const signal = context.signal;
    assert.ok(signal);
    entered.resolve(signal);
    await stopped(signal);
    return 'late success';
  } })]);
  try {
    const submission = await session.submit('input', 'start slow work');
    const signal = await during(submission, entered.promise);
    clock.advance(15_000);
    await nextTick();
    assert.equal(requests, 1);
    clock.advance(15_000);
    await nextTick();
    assert.equal(requests, 1);
    assert.equal(session.view().active, true);
    assert.deepEqual(await session.cancel(), { status: 'cancelled' });
    assert.equal(signal.aborted, true);
    assert.deepEqual(await submission.wait(), { status: 'cancelled' });
    const receipts = session.messages().messages.filter(message => message.role === 'tool');
    assert.equal(receipts.length, 1);
    assert.match(receipts[0].content, /cancelled/);
    assert.equal(requests, 1);
  } finally {
    useClock(previous);
  }
});
