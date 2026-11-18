/** Direct request keys are unique while in flight inside one advance invocation. */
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
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
type Advance = (_progress: unknown, ctx: WorkflowContext) => Promise<void>;
type Kind = 'workflow' | 'loop';
type Answer = () => ModelEvent;

/** Holds one model call behind a gate; `arrived` resolves once the provider entered it. */
class HeldProtocol implements ProviderProtocol {
  calls = 0;
  private readonly held = new Map<string, { gate: PromiseWithResolvers<void>; answer: Answer }>();
  private readonly arrivals = new Map<string, PromiseWithResolvers<void>>();
  stream = async function* (this: HeldProtocol, request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const material = request.payload.messages[1].content;
    this.arrivals.get(material)?.resolve();
    const held = this.held.get(material);
    if (held !== undefined) await held.gate.promise;
    yield held === undefined ? { type: 'result', text: `text:${material}`, stop: 'stop' } : held.answer();
  };
  /** Hold the call whose user content is `material`, answering with `answer` once released. */
  hold(material: string, answer: Answer): { arrived: Promise<void>; release: () => void } {
    this.held.set(material, { gate: Promise.withResolvers<void>(), answer });
    const arrived = Promise.withResolvers<void>();
    this.arrivals.set(material, arrived);
    return { arrived: arrived.promise, release: () => this.held.get(material)!.gate.resolve() };
  }
  release(): void { for (const { gate } of this.held.values()) gate.resolve(); }
}

/** A plain direct-sample answer; an investigation end candidate carrying its material. */
const text = (material: string): Answer => () => ({ type: 'result', text: `text:${material}`, stop: 'stop' });
const end = (material: string): Answer => () => ({ type: 'result', text: '', stop: 'tools', toolCalls: [{ id: `end_${material}`, name: 'end', arguments: JSON.stringify({ answer: material }) }] });

function start(t: TestContext, protocol: ProviderProtocol, advance: Advance, kind: Kind = 'workflow', authorize?: Authorize): Session {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-request-unique-'));
  const input = {
    name: 'flow', version: '1', initial: (content: string) => content, advance,
    execute: { configurations: {
      ask: { model: 'prov/text', instructions: 'Ask.' },
      probe: { model: 'prov/text', instructions: 'Probe.', end: END },
    } },
  };
  const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 3_600_000, limits: { timeoutMs: 60_000 } });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], authorize: authorize ?? (() => true), resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { if (protocol instanceof HeldProtocol) protocol.release(); await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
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
function ids(session: Session, prefix: string): string[] { return [...session.journal.records.keys()].filter(id => id.startsWith(prefix)); }

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} same-key second in-flight direct request is refused with zero external action, then the released key serves its cache`, async t => {
    const protocol = new HeldProtocol();
    const held = protocol.hold('first', text('first'));
    let executes = 0;
    let session: Session;
    session = start(t, protocol, async (_progress, ctx) => {
      const first = ctx.request('dup', 'ask', 'first');
      await held.arrived;
      const before = bytes(session);
      const beforeExecutes = executes;
      await assert.rejects(ctx.request('dup', 'ask', 'duplicate'), code('invalid-workflow-call'));
      assert.equal(protocol.calls, 1, 'the refused duplicate never reaches the provider');
      assert.equal(executes, beforeExecutes, 'the refused duplicate performs no authorization');
      assert.equal(bytes(session), before, 'the refused duplicate freezes no request and registers no attempt');
      assert.equal(ids(session, 'request:').length, 1);
      assert.equal(ids(session, 'attempt:').length, 1);
      held.release();
      assert.equal(await first, 'text:first');
      assert.equal(await ctx.request('dup', 'ask', 'third'), 'text:first', 'the sequential third call reads the committed cache');
      assert.equal(protocol.calls, 1, 'the cached read dispatches nothing');
      ctx.finish('done');
    }, kind, access => { if (access.action === 'execute') executes += 1; return true; });
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: 'done' });
    assert.equal(checkpoint(session).requests.dup?.text, 'text:first');
  });

  test(`${kind} a direct request in flight does not gate save`, async t => {
    const protocol = new HeldProtocol();
    const held = protocol.hold('held', text('held'));
    const session = start(t, protocol, async (_progress, ctx) => {
      const pending = ctx.request('q', 'ask', 'held');
      await held.arrived;
      ctx.save({ whileDirectWaits: true });
      held.release();
      assert.equal(await pending, 'text:held');
      ctx.finish({ done: true });
    }, kind);
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
    assert.deepEqual(checkpoint(session).saved, { 1: { whileDirectWaits: true } });
  });

  test(`${kind} overlapping direct requests under different keys dispatch and cache independently`, async t => {
    const protocol = new HeldProtocol();
    const a = protocol.hold('material-a', text('material-a'));
    const b = protocol.hold('material-b', text('material-b'));
    const session = start(t, protocol, async (_progress, ctx) => {
      const first = ctx.request('k1', 'ask', 'material-a');
      const second = ctx.request('k2', 'ask', 'material-b');
      await Promise.all([a.arrived, b.arrived]);
      assert.equal(protocol.calls, 2);
      b.release();
      assert.equal(await second, 'text:material-b');
      assert.equal(checkpoint(session).requests.k2?.text, 'text:material-b');
      assert.equal(checkpoint(session).requests.k1, undefined, 'the still-waiting key has no cache entry yet');
      a.release();
      assert.equal(await first, 'text:material-a');
      assert.equal(checkpoint(session).requests.k1?.text, 'text:material-a');
      ctx.finish({ done: true });
    }, kind);
    assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
  });
}

test('a direct request and an investigation sharing one key do not interfere', async t => {
  const protocol = new HeldProtocol();
  const probe = protocol.hold('shared-probe', end('shared-probe'));
  const direct = protocol.hold('shared-direct', text('shared-direct'));
  const session = start(t, protocol, async (_progress, ctx) => {
    const investigation = ctx.investigate('shared', 'probe', 'shared-probe');
    await probe.arrived;
    // The investigation's in-flight set does not cover direct requests: the
    // same key string still registers and dispatches as a direct sample.
    const sample = ctx.request('shared', 'ask', 'shared-direct');
    await direct.arrived;
    assert.equal(protocol.calls, 2);
    assert.throws(() => ctx.save({ blocked: true }), code('invalid-workflow-call'), 'the investigation alone gates save');
    direct.release();
    assert.equal(await sample, 'text:shared-direct');
    probe.release();
    assert.deepEqual(await investigation, { answer: 'shared-probe' });
    assert.equal(checkpoint(session).requests.shared?.text, 'text:shared-direct');
    assert.equal(checkpoint(session).investigations.shared.status, 'completed');
    ctx.finish({ done: true });
  });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { done: true } });
});
