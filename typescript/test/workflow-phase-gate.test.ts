/** S7 phase/final success gates use invocation eligibility at the real append. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { clock, useClock } from '../src/util/time.js';
import type { Clock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { WorkflowInvocation } from '../src/core/execution/workflow/context.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;
type Kind = 'workflow' | 'loop';
type Operation = 'save' | 'finish';

class HeldProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly gates = new Map(['K2', 'K4', 'late', 'direct'].map(key => [key, Promise.withResolvers<void>()]));
  stream = async function* (this: HeldProtocol, request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(request);
    const key = request.payload.messages[1].content;
    await this.gates.get(key)?.promise;
    if (key === 'direct') yield { type: 'result', text: 'direct', stop: 'stop' };
    else yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `end_${key}`, name: 'end', arguments: JSON.stringify({ answer: key }) }] };
  };
  release(): void { for (const gate of this.gates.values()) gate.resolve(); }
}

function start(t: TestContext, protocol: ProviderProtocol, advance: Advance, kind: Kind = 'workflow', options: { authorize?: Authorize; readOutput?: (output: unknown) => unknown } = {}): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-phase-gate-'));
  const input = {
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', end: END },
      ask: { model: 'prov/text', instructions: 'Ask.' },
    } },
    ...(options.readOutput === undefined ? {} : { readOutput: options.readOutput }),
  };
  const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 3_600_000, limits: { timeoutMs: 60_000 } });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { protocol instanceof HeldProtocol && protocol.release(); await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}
async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('operation timed out')), 3000); })]);
  } finally { clearTimeout(timer); }
}
function bytes(session: Session): string { return readFileSync(session.journal.path, 'utf8'); }
function checkpoint(session: Session) { assert.ok(session.workflow !== null); return session.workflow.record(); }
function attempt(ctx: WorkflowContext, operation: Operation, value: unknown = { done: true }): void {
  if (operation === 'save') ctx.save(value);
  else ctx.finish(value);
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} save/finish reject two pending investigations and one remaining sibling, then commit when both return`, async t => {
    const protocol = new HeldProtocol();
    let executes = 0;
    let session: Session;
    session = start(t, protocol, async (_progress, ctx) => {
      const first = ctx.investigate('K2', 'probe', 'K2');
      const second = ctx.investigate('K4', 'probe', 'K4');
      void first.catch(() => undefined);
      void second.catch(() => undefined);
      try {
        let before = bytes(session);
        let beforeExecutes = executes;
        for (const operation of ['save', 'finish'] as const) assert.throws(() => attempt(ctx, operation), code('invalid-workflow-call'));
        assert.equal(executes, beforeExecutes, 'initial in-flight gate runs before authorization');
        assert.equal(bytes(session), before);
        assert.equal((ctx as WorkflowInvocation).changed, false);
        protocol.gates.get('K4')?.resolve();
        await second;
        before = bytes(session);
        beforeExecutes = executes;
        for (const operation of ['save', 'finish'] as const) assert.throws(() => attempt(ctx, operation), code('invalid-workflow-call'));
        assert.equal(executes, beforeExecutes);
        assert.equal(bytes(session), before);
        assert.equal((ctx as WorkflowInvocation).changed, false);
      } finally { protocol.release(); }
      await Promise.all([first, second]);
      ctx.save({ phase: 1 });
      assert.equal((ctx as WorkflowInvocation).changed, true);
      ctx.finish({ done: true });
    }, kind, { authorize: access => { if (access.action === 'execute') executes += 1; return true; } });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    assert.deepEqual(checkpoint(session).saved, { 1: { phase: 1 } });
    assert.deepEqual(Object.values(checkpoint(session).investigations).map(entry => entry.status), ['completed', 'completed']);
    const rows = bytes(session).trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value: Record<string, unknown> }[] });
    if (kind === 'workflow') {
      const saveBatch = rows.find(row => row.changes.some(change => change.id === 'workflow' && Object.keys(change.value.saved as object).length > 0));
      assert.ok(saveBatch?.changes.some(change => change.id.startsWith('point:') && change.value.kind === 'workflow-checkpoint'));
    } else {
      const terminal = rows.find(row => row.changes.some(change => change.id === 'input:r1' && change.value.status === 'completed'));
      assert.ok(terminal?.changes.some(change => change.id === 'loop' && change.value.active === null), 'round success and schedule release remain one batch');
    }
  });
}

/** Schedule one synchronous callback on the existing timestamp seam. */
function clockHook(t: TestContext): { arm(callback: () => void, skip?: number): void; at?: string } {
  const previous = clock();
  let callback: (() => void) | undefined;
  let skip = 0;
  const hook = {
    at: undefined as string | undefined,
    arm(next: () => void, count = 0) { callback = next; skip = count; },
  };
  const replacement: Clock = {
    now: () => {
      if (callback !== undefined && skip-- <= 0) {
        const next = callback;
        callback = undefined;
        next();
      }
      return hook.at ?? previous.now();
    },
    callLater: (milliseconds, next) => previous.callLater(milliseconds, next),
  };
  useClock(replacement);
  t.after(() => useClock(previous));
  return hook;
}

type Source = 'execute' | 'readOutput' | 'toJSON' | 'completedAt' | 'schedule' | 'final deadline';
for (const kind of ['workflow', 'loop'] as const) {
  for (const operation of ['save', 'finish'] as const) {
    const sources: Source[] = ['execute', 'toJSON'];
    if (operation === 'finish') sources.push('readOutput', 'completedAt');
    if (kind === 'loop') {
      sources.push('final deadline');
      if (operation === 'finish') sources.push('schedule');
    }
    for (const source of sources) {
      test(`${kind} ${operation} rejects investigation started by ${source} after staging, with no partial success`, async t => {
        const protocol = new HeldProtocol();
        const hook = clockHook(t);
        let session: Session;
        let context: WorkflowContext;
        let pending: Promise<unknown> | undefined;
        let afterNested = '';
        let armed = false;
        let triggered = false;
        let executes = 0;
        const launch = () => {
          if (triggered) return;
          triggered = true;
          pending = context.investigate('late', 'probe', 'late');
          void pending.catch(() => undefined);
          afterNested = bytes(session);
        };
        session = start(t, protocol, async (_progress, ctx) => {
          context = ctx;
          armed = true;
          const beforeExecutes = executes;
          const value = source === 'toJSON' ? { toJSON() { launch(); return { prepared: true }; } } : { prepared: true };
          assert.throws(() => attempt(ctx, operation, value), code('invalid-workflow-call'));
          armed = false;
          assert.equal(triggered, true);
          assert.equal(executes - beforeExecutes, 1, 'final gate does not repeat execute authorization');
          assert.equal((ctx as WorkflowInvocation).changed, false);
          assert.equal(bytes(session), afterNested, 'outer staging adds no checkpoint, success, schedule or timeline node');
          assert.deepEqual(checkpoint(session).saved, {});
          assert.equal(session.inputs.get('r1')?.status, 'accepted');
          if (kind === 'loop') assert.equal(session.loop?.view()?.active, 'r1');
          protocol.release();
          assert.ok(pending !== undefined);
          await pending;
          ctx.save({ adopted: true });
          ctx.finish({ done: true });
        }, kind, {
          authorize: access => {
            if (access.action !== 'execute') return true;
            executes += 1;
            if (!armed) return true;
            if (source === 'execute') launch();
            else if (source === 'completedAt') hook.arm(launch);
            else if (source === 'schedule') hook.arm(launch, 1);
            else if (source === 'final deadline') hook.arm(launch, operation === 'finish' ? 2 : 0);
            return true;
          },
          readOutput: output => { if (armed && source === 'readOutput') launch(); return output; },
        });
        assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
        assert.deepEqual(checkpoint(session).saved, { 1: { adopted: true } });
        assert.equal(checkpoint(session).investigations.late.status, 'completed');
      });
    }
  }
}

for (const kind of ['workflow', 'loop'] as const) {
  for (const operation of ['save', 'finish'] as const) {
    test(`${kind} real Journal ${operation} refusal leaves changed, checkpoint, terminal, schedule and head untouched`, async t => {
      const protocol = new HeldProtocol();
      const session = start(t, protocol, async (_progress, ctx) => {
        const before = bytes(session);
        const seq = session.journal.seq;
        const previous = checkpoint(session);
        const schedule = session.loop?.view();
        const input = session.inputs.get('r1');
        assert.throws(() => attempt(ctx, operation, { large: 'x'.repeat(1_048_576) }), code('record-too-large'));
        assert.equal((ctx as WorkflowInvocation).changed, false);
        assert.equal(bytes(session), before);
        assert.equal(session.journal.seq, seq);
        assert.equal(checkpoint(session), previous);
        assert.equal(session.inputs.get('r1'), input);
        assert.deepEqual(session.loop?.view(), schedule);
        ctx.save({ retained: true });
        ctx.finish({ done: true });
      }, kind);
      assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    });
  }
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} a pending direct request alone does not occupy the investigation gate`, async t => {
    const protocol = new HeldProtocol();
    const session = start(t, protocol, async (_progress, ctx) => {
      const pending = ctx.request('ask', 'ask', 'direct');
      ctx.save({ whileDirectWaits: true });
      protocol.release();
      assert.equal(await pending, 'direct');
      ctx.finish({ done: true });
    }, kind);
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    assert.deepEqual(checkpoint(session).saved, { 1: { whileDirectWaits: true } });
  });
}

for (const stop of ['cancel', 'close', 'deadline'] as const) {
  for (const operation of ['save', 'finish'] as const) {
    test(`loop ${operation} final clock gives ${stop} priority over a newly pending investigation`, async t => {
      const protocol = new HeldProtocol();
      const hook = clockHook(t);
      let session: Session;
      let armed = false;
      let stopped: Promise<unknown> | undefined;
      let pending: Promise<unknown> | undefined;
      let reached = false;
      session = start(t, protocol, async (_progress, ctx) => {
        armed = true;
        // The final clock follows completeInput and loop schedule staging for
        // finish; save has only its final deadline clock after authorization.
        const callback = () => {
          reached = true;
          pending = ctx.investigate('late', 'probe', 'late');
          void pending.catch(() => undefined);
          if (stop === 'cancel') stopped = session.cancel();
          else if (stop === 'close') stopped = session.close();
          else hook.at = session.inputs.get('r1')?.deadlineAt;
        };
        finalClock = callback;
        assert.throws(() => attempt(ctx, operation), code(stop === 'deadline' ? 'deadline' : 'invalid-workflow-call'));
        armed = false;
        assert.equal(reached, true);
        assert.equal((ctx as WorkflowInvocation).changed, false);
        assert.deepEqual(checkpoint(session).saved, {});
        assert.notEqual(session.inputs.get('r1')?.status, 'completed');
        protocol.release();
        if (stop === 'deadline') throw new ServiceError('deadline');
      }, 'loop', {
        authorize: access => {
          if (armed && access.action === 'execute') hook.arm(() => finalClock?.(), operation === 'finish' ? 2 : 0);
          return true;
        },
      });
      let finalClock: (() => void) | undefined;
      const submission = await session.submit('r1', 'question');
      assert.deepEqual(await bounded(submission.wait()), stop === 'cancel' ? { status: 'cancelled' } : { status: 'failed', code: stop === 'close' ? 'stop-unknown' : 'deadline' });
      if (stopped !== undefined) await bounded(stopped);
      if (pending !== undefined) await Promise.allSettled([pending]);
      assert.ok(!bytes(session).includes('"status":"completed","output"'));
    });
  }
}

for (const operation of ['save', 'finish'] as const) {
  test(`${operation} serializes the host value once before the final append`, async t => {
    const protocol = new HeldProtocol();
    let conversions = 0;
    const session = start(t, protocol, async (_progress, ctx) => {
      attempt(ctx, operation, { toJSON() { conversions += 1; return { pure: true }; } });
      assert.equal(conversions, 1);
      if (operation === 'save') ctx.finish({ done: true });
    });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: operation === 'save' ? { done: true } : { pure: true } });
    assert.equal(conversions, 1);
  });
}

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} completed candidate read stays in-flight through its original-source read callback`, async t => {
    const protocol = new HeldProtocol();
    protocol.release();
    let session: Session;
    let context: WorkflowContext;
    let readingCache = false;
    let checked = false;
    session = start(t, protocol, async (_progress, ctx) => {
      context = ctx;
      await ctx.investigate('K2', 'probe', 'K2');
      readingCache = true;
      assert.deepEqual(await ctx.investigate('K2', 'probe', 'K2'), { answer: 'K2' });
      readingCache = false;
      assert.equal(checked, true);
      ctx.save({ cacheReadReturned: true });
      ctx.finish({ done: true });
    }, kind, {
      authorize: access => {
        if (readingCache && access.action === 'read' && access.tool?.name === 'end') {
          checked = true;
          const before = bytes(session);
          assert.throws(() => context.save({ tooEarly: true }), code('invalid-workflow-call'));
          assert.throws(() => context.finish({ tooEarly: true }), code('invalid-workflow-call'));
          assert.equal(bytes(session), before);
        }
        return true;
      },
    });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    assert.equal(protocol.requests.length, 1);
    assert.deepEqual(checkpoint(session).saved, { 1: { cacheReadReturned: true } });
  });
}

test('loop save derives from the latest checkpoint after its final clock synchronously commits a sibling save', async t => {
  const protocol = new HeldProtocol();
  const hook = clockHook(t);
  const session = start(t, protocol, async (_progress, ctx) => {
    let converted = 0;
    const outer = { toJSON() {
      converted += 1;
      // The value is materialized first; this is the following final clock.
      hook.arm(() => ctx.save({ sibling: true }));
      return { outer: true };
    } };
    ctx.save(outer);
    assert.equal(converted, 1);
    assert.deepEqual(checkpoint(session).saved, { 1: { sibling: true }, 2: { outer: true } });
    assert.equal(checkpoint(session).revision, 2);
    ctx.finish({ done: true });
  }, 'loop');
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
});

test('loop finish retains a save committed synchronously by its final qualification clock', async t => {
  const protocol = new HeldProtocol();
  const hook = clockHook(t);
  const session = start(t, protocol, async (_progress, ctx) => {
    ctx.finish({ toJSON() {
      hook.arm(() => ctx.save({ sibling: true }), 2);
      return { done: true };
    } });
  }, 'loop');
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
  assert.deepEqual(checkpoint(session).saved, { 1: { sibling: true } });
});

for (const rejectFirst of [false, true]) {
  test(`loop finish closure keeps latest saved data after a caught investigation refusal${rejectFirst ? ' and a rejected success batch' : ''}`, async t => {
    const hook = clockHook(t);
    const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'large_end', name: 'end', arguments: JSON.stringify({ answer: 'x'.repeat(600_000) }) }] }]);
    const session = start(t, protocol, async (_progress, ctx) => {
      ctx.save('s'.repeat(600_000));
      await assert.rejects(ctx.investigate('late', 'probe', 'late'), code('record-too-large'));
      assert.equal(checkpoint(session).investigations.late.status, 'active');
      const output = { toJSON() {
        hook.arm(() => ctx.save({ sibling: true }), 2);
        return rejectFirst ? { payload: 'x'.repeat(600_000) } : { done: true };
      } };
      if (rejectFirst) {
        assert.throws(() => ctx.finish(output), code('record-too-large'));
        assert.equal(checkpoint(session).investigations.late.status, 'active', 'rejected closure checkpoint is not adopted');
        assert.deepEqual(checkpoint(session).saved['2'], { sibling: true }, 'only the nested successful save remains');
        assert.equal(session.inputs.get('r1')?.status, 'accepted');
        assert.equal(session.loop?.view()?.active, 'r1');
        ctx.finish({ done: true });
      } else ctx.finish(output);
    }, 'loop');
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    assert.equal((checkpoint(session).saved['1'] as string).length, 600_000);
    assert.deepEqual(checkpoint(session).saved['2'], { sibling: true });
    assert.equal(checkpoint(session).investigations.late.status, 'failed', 'the original terminal closure still runs');
  });
}
