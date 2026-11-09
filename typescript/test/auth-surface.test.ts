/** F12 authorization surface: the submit/whenIdle gates, the recovery split and the dispatch window.

Everything here drives the real public entries. A new-id submit or steer is decided by the `submit`
action at the admission boundary: deny and unknown cost exactly one authorize callback, zero appends
and zero host staging callbacks, while the same-id replay keeps its original `read`. `whenIdle`
decides by `read` at entry; `recover` decides by `execute` after the saved-decision settlement and
must leave the journal byte-identical when nothing settled. The dispatch window rechecks the frozen
History once after the last host callback and before the attempt exists. The action vocabulary every
entry may emit is {create, submit, read, execute, cancel, rewind}.

TS timing note: a session's driving work starts synchronously inside the admitting call, so an
allowed first submit already shows its round's read and execute actions when the call returns,
where Python defers the drive to a task and shows the admission segment alone. The assertions pin
the TS sequences exactly. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  ServiceError, createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel,
} from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { Access, Authorize, ResolveCredential, Session } from '../src/session/session.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { WORKFLOW_KEY } from '../src/records/checkpoint.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { FakeProtocol, PendingProtocol, PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

type Decision = boolean | null;
const ACTIONS = ['create', 'submit', 'read', 'execute', 'cancel', 'rewind'];

function isCode(error: unknown, code: string, status: number): boolean {
  return error instanceof ServiceError && error.code === code && error.status === status;
}

async function bounded<T>(promise: Promise<T>, ms = 4000): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), ms); })]);
  } finally { clearTimeout(timer); }
}

/** Poll a runtime condition the event loop reaches on its own. */
async function until(predicate: () => boolean, message = 'the polled condition never held', limit = 2000): Promise<void> {
  for (let at = 0; at < limit; at++) {
    if (predicate()) return;
    await new Promise(resolve => setImmediate(resolve));
  }
  assert.fail(message);
}

/** Every recorded access and the per-action decision overrides of one host. */
type Witness = {
  actions: Array<{ action: string; tool: string | null }>;
  decisions: Map<string, Decision>;
};

function witness(): Witness {
  return { actions: [], decisions: new Map() };
}

function authorizeOf(host: Witness): Authorize {
  return access => {
    host.actions.push({ action: access.action, tool: access.tool === undefined ? null : access.tool.name });
    const decision = host.decisions.get(access.action);
    return decision === undefined ? true : decision;
  };
}

function names(host: Witness): string[] {
  return host.actions.map(entry => entry.action);
}

/** Everything a zero-cost rejection must leave untouched. */
function frozen(session: Session): unknown {
  return [
    session.journal.seq,
    readFileSync(session.journal.path),
    JSON.stringify([...session.journal.records]),
    JSON.stringify([...session.inputs]),
    JSON.stringify([...session.submissions.keys()]),
  ];
}

/** One refused entry must cost exactly its action and zero state. */
async function refused(session: Session, host: Witness, action: string, decision: Decision, code: string, status: number, call: () => unknown): Promise<void> {
  const before = frozen(session);
  host.actions.length = 0;
  host.decisions.set(action, decision);
  try {
    await assert.rejects(async () => { await call(); }, (error: unknown) => isCode(error, code, status));
  } finally {
    host.decisions.delete(action);
  }
  assert.deepEqual(names(host), [action]);
  assert.deepEqual(frozen(session), before);
}

type Assembly = {
  channel: Parameters<typeof createAgentServer>[0]['channels'][number];
  protocol: ProviderProtocol;
  authorize: Authorize;
  resolveCredential?: ResolveCredential;
  provider?: Provider;
  tools?: readonly ToolDefinition[];
  channelTools?: readonly string[];
  sessionId?: string;
};

function open(t: TestContext, dataDir: string, assembly: Assembly): { server: ReturnType<typeof createAgentServer>; session: Session; path: string } {
  const server = createAgentServer({
    dataDir,
    channels: [assembly.channel],
    providers: [assembly.provider ?? PROVIDER],
    protocol: assembly.protocol,
    ...(assembly.tools === undefined ? {} : { registeredTools: assembly.tools }),
    authorize: assembly.authorize,
    resolveCredential: assembly.resolveCredential ?? (() => 'secret'),
  });
  const session = server.createSession({ channel: assembly.channel.name, sessionId: assembly.sessionId ?? randomUUID(), principal: PRINCIPAL });
  return { server, session, path: session.journal.path };
}

function generationChannel(): Parameters<typeof createAgentServer>[0]['channels'][number] {
  return defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.',
    readOutput: (text: string) => ({ text: text.toUpperCase() }),
  });
}

function chatChannel(tools: readonly string[] = []): Parameters<typeof createAgentServer>[0]['channels'][number] {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.',
    ...(tools.length === 0 ? {} : { tools: [...tools] }),
  });
}

function flowChannel(advance: (progress: WorkflowProgress, ctx: WorkflowContext) => void | Promise<void>, name = 'flow'): Parameters<typeof createAgentServer>[0]['channels'][number] {
  return defineWorkflowChannel({
    name, version: '1',
    initial: (content: string) => ({ job: content }),
    advance,
    execute: { configurations: { unused: { model: 'prov/text', instructions: 'Idle.' } } },
  });
}

const finishWithState = (progress: WorkflowProgress, ctx: WorkflowContext): void => ctx.finish({ done: (progress.state as { job: string }).job });

function inputOf(session: Session, requestId: string): Record<string, unknown> {
  const input = session.interactive?.inputs.get(requestId) ?? session.inputs.get(requestId);
  assert.ok(input !== undefined, `${requestId} was never admitted`);
  return input as unknown as Record<string, unknown>;
}

function attemptCount(session: Session): number {
  return [...session.journal.records.keys()].filter(id => id.startsWith('attempt:')).length;
}

/** Hand-write one crash-left generation input: accepted, unsettled. */
function writeInterrupted(dataDir: string, sessionId: string): void {
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  const sessionLine = { version: 1, seq: 1, changes: [{ id: 'session', value: { sessionId, channel: 'gen', kind: 'generation', createdAt: '2026-01-01T00:00:00Z' } }] };
  const inputLine = { version: 1, seq: 2, changes: [{ id: 'input:r1', value: { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' } }] };
  writeFileSync(join(dataDir, 'gen', `${sessionId}.jsonl`), `${JSON.stringify(sessionLine)}\n${JSON.stringify(inputLine)}\n`, 'utf8');
}

test('submit new id three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const protocol = new FakeProtocol({ text: 'answer' });
  const { server, session } = open(t, dataDir, { channel: generationChannel(), protocol, authorize: authorizeOf(host) });
  await refused(session, host, 'submit', false, 'forbidden', 403, () => session.submit('r1', 'hello'));
  await refused(session, host, 'submit', null, 'authorization-unavailable', 503, () => session.submit('r1', 'hello'));
  host.actions.length = 0;
  const submission = await session.submit('r1', 'hello');
  // TS drives synchronously: the generation round's execute check already ran.
  assert.deepEqual(names(host), ['submit', 'execute']);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  await server.close();
});

test('workflow submit new id three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const initialCalls: string[] = [];
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1',
    initial: (content: string) => { initialCalls.push(content); return { job: content }; },
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => ctx.finish({ done: (progress.state as { job: string }).job }),
    execute: { configurations: { unused: { model: 'prov/text', instructions: 'Idle.' } } },
  });
  const { server, session } = open(t, dataDir, { channel, protocol: new FakeProtocol(), authorize: authorizeOf(host) });
  await refused(session, host, 'submit', false, 'forbidden', 403, () => session.submit('w1', 'job'));
  assert.deepEqual(initialCalls, [], 'a denied submit reaches no staging callback');
  await refused(session, host, 'submit', null, 'authorization-unavailable', 503, () => session.submit('w1', 'job'));
  assert.deepEqual(initialCalls, []);
  host.actions.length = 0;
  const submission = await session.submit('w1', 'job');
  assert.deepEqual(names(host), ['submit', 'execute']);
  assert.deepEqual(initialCalls, ['job']);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { done: 'job' } });
  await server.close();
});

test('loop first round three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const initialCalls: string[] = [];
  const channel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000,
    initial: (content: string) => { initialCalls.push(content); return { job: content }; },
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => ctx.finish({ done: (progress.state as { job: string }).job }),
    execute: { configurations: { unused: { model: 'prov/text', instructions: 'Idle.' } } },
  });
  const { server, session } = open(t, dataDir, { channel, protocol: new FakeProtocol(), authorize: authorizeOf(host) });
  await refused(session, host, 'submit', false, 'forbidden', 403, () => session.submit('r1', 'job'));
  assert.deepEqual(initialCalls, [], 'a denied submit reaches no staging callback');
  await refused(session, host, 'submit', null, 'authorization-unavailable', 503, () => session.submit('r1', 'job'));
  assert.deepEqual(initialCalls, []);
  host.actions.length = 0;
  const submission = await session.submit('r1', 'job');
  assert.deepEqual(names(host), ['submit', 'execute']);
  assert.deepEqual(initialCalls, ['job']);
  assert.equal((await submission.wait()).status, 'completed');
  await server.close();
});

test('continuation new id three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const { server, session } = open(t, dataDir, { channel: flowChannel(finishWithState), protocol: new FakeProtocol(), authorize: authorizeOf(host) });
  const first = await session.submit('A', 'job');
  assert.deepEqual(await first.wait(), { status: 'completed', output: { done: 'job' } });
  await session.whenIdle();
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const start = page.items.find(item => item.kind === 'workflow-start')!;
  session.rewind({ operationId: 'restart', pointId: start.pointId, expectedHead: page.branch });
  const branch = (session.journal.records.get('current') as { branchId: string }).branchId;
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    const before = frozen(session);
    host.actions.length = 0;
    host.decisions.set('submit', decision);
    try {
      await assert.rejects(() => session.continueWorkflow('C1', { branchId: branch }), (error: unknown) => isCode(error, code, status));
    } finally {
      host.decisions.delete('submit');
    }
    // The gate precedes every staging callback: no History read, no delivery, no append.
    assert.deepEqual(names(host), ['submit']);
    assert.deepEqual(frozen(session), before);
  }
  host.actions.length = 0;
  const continuation = await session.continueWorkflow('C1', { branchId: branch });
  // the submit gate, the staging segment's adopted-facts read, then the
  // re-driven finish's execute (the advance completes without a model round,
  // so no dispatch window recheck follows)
  assert.deepEqual(names(host), ['submit', 'read', 'execute']);
  assert.deepEqual(await continuation.wait(), { status: 'completed', output: { done: 'job' } });
  // The replay under a denied submit keeps its plain read.
  const before = frozen(session);
  host.actions.length = 0;
  host.decisions.set('submit', false);
  const replay = await session.continueWorkflow('C1', { branchId: branch });
  host.decisions.delete('submit');
  assert.equal(replay, continuation);
  assert.deepEqual(names(host), ['read']);
  assert.deepEqual(frozen(session), before);
  await server.close();
});

test('interrupt and send new input three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const protocol = new PendingProtocol();
  const { server, session, path } = open(t, dataDir, { channel: chatChannel(), protocol, authorize: authorizeOf(host) });
  const owner = await session.submit('owner', 'question');
  await bounded(protocol.started.promise);
  const turnId = inputOf(session, 'owner').turnId as string;
  for (const decision of [false, null] as const) {
    await refused(session, host, 'submit', decision, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503, () => session.interruptAndSend('next', 'hint'));
    // The submit gate precedes the interrupt it carries: the host sees no
    // cancel action, and neither admission nor stop happens.
    assert.equal((session.interactive?.turns.get(turnId))?.status, 'running');
    assert.equal(protocol.cancelled, false);
    await assert.rejects(() => bounded(owner.wait(), 20));
  }
  // Allow: the existing interrupt+admit behavior, one combined batch.
  const seq = session.journal.seq;
  host.actions.length = 0;
  const interrupt = await session.interruptAndSend('next', 'hint');
  // the entry gate, its cancel check, then the promoted next turn's round
  // (round read, execute check, window recheck)
  assert.deepEqual(names(host), ['submit', 'cancel', 'read', 'execute', 'read']);
  const combined = JSON.parse(readFileSync(path, 'utf8').split('\n')[seq]!) as { changes: Array<{ id: string; value: unknown }> };
  const ids = new Set(combined.changes.map(change => change.id));
  assert.ok(ids.has('stop'), 'the interrupt batch carries the stop decision');
  const admitted = combined.changes.find(change => change.id === 'input:next')!.value as { status: string };
  assert.equal(admitted.status, 'queued');
  assert.deepEqual(await owner.wait(), { status: 'cancelled' });
  // the bounded settle promoted the admitted input before returning
  assert.equal(inputOf(session, 'next').status, 'included');
  protocol.release();
  assert.deepEqual(await bounded(interrupt.wait()), { status: 'completed', output: 'late' });
  await server.close();
});

test('steer new id three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const protocol = new PendingProtocol();
  const { server, session } = open(t, dataDir, { channel: chatChannel(), protocol, authorize: authorizeOf(host) });
  await session.submit('owner', 'question');
  await bounded(protocol.started.promise);
  assert.equal(inputOf(session, 'owner').status, 'included');
  await refused(session, host, 'submit', false, 'forbidden', 403, () => session.submit('steer', 'hint', { mode: 'steer' }));
  await refused(session, host, 'submit', null, 'authorization-unavailable', 503, () => session.submit('steer', 'hint', { mode: 'steer' }));
  host.actions.length = 0;
  const steer = await session.submit('steer', 'hint', { mode: 'steer' });
  // a next-step steer parks without a driver: admission alone is visible
  assert.deepEqual(names(host), ['submit']);
  assert.deepEqual([inputOf(session, 'steer').status, inputOf(session, 'steer').delivery], ['queued', 'next-step']);
  assert.equal(steer.attached(), false);
  await server.close();
});

test('replay stays read under denied submit', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const protocol = new FakeProtocol({ text: 'answer' });
  const { server, session } = open(t, dataDir, { channel: generationChannel(), protocol, authorize: authorizeOf(host) });
  const first = await session.submit('r1', 'hello');
  assert.deepEqual(await first.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  const dispatches = protocol.calls;
  const before = frozen(session);
  host.actions.length = 0;
  host.decisions.set('submit', false);
  const again = await session.submit('r1', 'hello');
  host.decisions.delete('submit');
  assert.deepEqual(names(host), ['read']);
  assert.deepEqual(await again.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  assert.equal(protocol.calls, dispatches);
  assert.deepEqual(frozen(session), before);
  await server.close();
});

test('whenIdle three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const { server, session } = open(t, dataDir, { channel: generationChannel(), protocol: new FakeProtocol({ text: 'answer' }), authorize: authorizeOf(host) });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  host.actions.length = 0;
  await session.whenIdle();
  assert.deepEqual(names(host), ['read']);
  await refused(session, host, 'read', false, 'forbidden', 403, () => session.whenIdle());
  await refused(session, host, 'read', null, 'authorization-unavailable', 503, () => session.whenIdle());
  await server.close();
});

test('recover three states', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  // (a) generation: the interrupted settlement lands under deny/unknown —
  // the result-unknown finalize extends the already-saved interruption —
  // with no re-drive and no dispatch.
  for (const decision of [false, null] as const) {
    const sessionId = randomUUID();
    writeInterrupted(dataDir, sessionId);
    const host = witness();
    const protocol = new FakeProtocol({ text: 'must-not-run' });
    const { server, session } = open(t, dataDir, { channel: generationChannel(), protocol, authorize: authorizeOf(host), sessionId });
    const handle = await session.submit('r1', 'hello');
    host.actions.length = 0;
    host.decisions.set('execute', decision);
    try {
      await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    assert.equal(session.journal.seq, 3);
    assert.deepEqual(await handle.wait(), { status: 'failed', code: 'result-unknown' });
    assert.equal(protocol.calls, 0);
    assert.equal(session.view().status, 'failed');
    await server.close();
  }
  // (b) allow: the same fixture recovers fully and without error.
  {
    const sessionId = randomUUID();
    writeInterrupted(dataDir, sessionId);
    const host = witness();
    const { server, session } = open(t, dataDir, { channel: generationChannel(), protocol: new FakeProtocol({ text: 'unused' }), authorize: authorizeOf(host), sessionId });
    const handle = await session.submit('r1', 'hello');
    host.actions.length = 0;
    assert.equal(session.recover(), true);
    assert.deepEqual(names(host), ['execute']);
    assert.deepEqual(await handle.wait(), { status: 'failed', code: 'result-unknown' });
    assert.equal(session.journal.seq, 3);
    host.actions.length = 0;
    assert.equal(session.recover(), false);
    assert.deepEqual(names(host), ['execute']);
    await server.close();
  }
  // (c) workflow: a refusal refuses only the resume — an interruption with
  // nothing to settle costs zero writes and stays pending, and the next
  // allowed recover resumes the very same input to completion.
  {
    const gate = Promise.withResolvers<void>();
    const host = witness();
    const channel = flowChannel(async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      if (Object.keys(progress.saved).length === 0) {
        ctx.save({ started: true });
        await gate.promise;
      }
      ctx.finish({ done: true });
    });
    const { server, session } = open(t, dataDir, { channel, protocol: new FakeProtocol(), authorize: authorizeOf(host) });
    await session.submit('w1', 'job');
    await until(() => ((session.journal.records.get(WORKFLOW_KEY) ?? {}) as { saved?: unknown }).saved !== undefined, 'the first checkpoint save never committed');
    const sessionId = session.sessionId;
    await server.close();
    const reopened = open(t, dataDir, { channel, protocol: new FakeProtocol(), authorize: authorizeOf(host), sessionId });
    const handle = reopened.session.submissions.get('w1');
    assert.ok(handle !== undefined, 'the interrupted input keeps its handle');
    const before = frozen(reopened.session);
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => reopened.session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    assert.deepEqual(frozen(reopened.session), before);
    assert.equal(reopened.session.inputSettled('w1'), false);
    host.actions.length = 0;
    assert.equal(reopened.session.recover(), true);
    assert.deepEqual(await handle.wait(), { status: 'completed', output: { done: true } });
    // the resume gate and the re-driven finish each authorize execute
    assert.deepEqual(names(host), ['execute', 'execute']);
    await reopened.server.close();
  }
});

test('action vocabulary', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  // One gate per turn: each `gate()` call arms the next parking slot.
  class Gated implements ProviderProtocol {
    calls = 0;
    readonly started = Promise.withResolvers<void>();
    private readonly slots: Array<PromiseWithResolvers<void>> = [];
    park(): PromiseWithResolvers<void> {
      const slot = Promise.withResolvers<void>();
      this.slots.push(slot);
      return slot;
    }
    async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
      this.calls += 1;
      if (this.calls === 1) this.started.resolve();
      const slot = this.slots.at(-1);
      const abort = Promise.withResolvers<void>();
      signal.addEventListener('abort', () => abort.resolve(), { once: true });
      if (slot !== undefined) await Promise.race([slot.promise, abort.promise]);
      if (signal.aborted) throw new Error('aborted');
      yield { type: 'result', text: `answer-${this.calls}`, stop: 'stop' };
    }
  }
  const protocol = new Gated();
  const { server, session } = open(t, dataDir, { channel: chatChannel(), protocol, authorize: authorizeOf(host) });
  assert.deepEqual(names(host), ['create']);
  // submit at admission; the synchronous drive prefix runs the round's read,
  // execute check and window recheck before the dispatch parks.
  host.actions.length = 0;
  const firstSlot = protocol.park();
  const first = await session.submit('r1', 'hello');
  assert.deepEqual(names(host), ['submit', 'read', 'execute', 'read']);
  await bounded(protocol.started.promise);
  firstSlot.resolve();
  assert.equal((await first.wait()).status, 'completed');
  assert.ok(names(host).every(action => ACTIONS.includes(action)));
  assert.ok(names(host).includes('execute'));
  // replay and the read entries: read only.
  host.actions.length = 0;
  const again = await session.submit('r1', 'hello');
  assert.deepEqual(names(host), ['read']);
  assert.equal((await again.wait()).status, 'completed');
  host.actions.length = 0;
  await session.whenIdle();
  assert.deepEqual(names(host), ['read']);
  host.actions.length = 0;
  session.view();
  assert.deepEqual(names(host), ['read']);
  host.actions.length = 0;
  const points = session.safePoints();
  assert.equal(points.items.at(-1)?.kind, 'interactive-turn');
  assert.deepEqual(names(host), ['read']);
  // recover with nothing interrupted: the entry gate still runs.
  host.actions.length = 0;
  assert.equal(session.recover(), false);
  assert.deepEqual(names(host), ['execute']);
  // rewind: its own action, one check per command.
  const point = points.items.at(-1)!;
  const receipt = session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: session.journal.records.get('current') as { branchId: string; head: string } });
  assert.equal(receipt.created, true);
  // cancel: the cancel action over a live pending turn.
  host.actions.length = 0;
  protocol.park();
  const second = await session.submit('r2', 'again');
  await until(() => protocol.calls >= 2);
  host.actions.length = 0;
  await session.cancel();
  assert.deepEqual(names(host), ['cancel']);
  assert.deepEqual(await second.wait(), { status: 'cancelled' });
  assert.ok(names(host).every(action => ACTIONS.includes(action)));
  // F12 B2: interrupt_and_send's denied submit precedes the cancel it
  // carries — one submit action, no cancel, zero writes.
  const thirdSlot = protocol.park();
  const third = await session.submit('r3', 'third');
  await until(() => protocol.calls >= 3);
  const before = frozen(session);
  host.actions.length = 0;
  host.decisions.set('submit', false);
  try {
    await assert.rejects(() => session.interruptAndSend('r4', 'hint'), (error: unknown) => isCode(error, 'forbidden', 403));
  } finally {
    host.decisions.delete('submit');
  }
  assert.deepEqual(names(host), ['submit']);
  assert.deepEqual(frozen(session), before);
  thirdSlot.resolve();
  assert.equal((await third.wait()).status, 'completed');
  assert.ok(names(host).every(action => ACTIONS.includes(action)));
  await server.close();
});

// --- D4: the dispatch-window material recheck ---

const WINDOW_PROVIDER: Provider = { ...PROVIDER, models: [{ ...PROVIDER.models[0]!, contextTokens: 6000, maxOutputTokens: 200 }] };
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const ECHO_SCHEMA = { type: 'object', properties: { word: { type: 'string' } }, required: ['word'] };

/** Stateful host decisions that arm during round two.

    `flip` names the host callback whose round-two entry revokes the echo
    tool's source read right (the dispatch-level execute check, or the
    credential resolution). `verdict=false` denies explicitly; null reports the
    current decision unavailable. `plainRead` also denies action-level reads,
    which is the only shape compaction's adoption recheck asks on a tool-free
    history. */
function gate(options: { flip: 'execute' | 'credential'; armAt?: number; verdict?: Decision; plainRead?: boolean }) {
  const state = { rounds: 0, revoked: false, denied: 0, secrets: [] as string[] };
  const accesses: Array<{ action: string; tool: string | null }> = [];
  const revoke = (): void => {
    state.rounds += 1;
    if (state.rounds >= (options.armAt ?? 2)) state.revoked = true;
  };
  const authorize: Authorize = access => {
    const tool = access.tool === undefined ? null : access.tool.name;
    accesses.push({ action: access.action, tool });
    if (options.flip === 'execute' && access.action === 'execute' && access.tool === undefined) revoke();
    if (access.action === 'read' && state.revoked && (tool === 'echo' || (options.plainRead === true && access.tool === undefined))) {
      state.denied += 1;
      // null stays null: an unconfirmed read must not collapse into a denial.
      return options.verdict !== undefined ? options.verdict : false;
    }
    return true;
  };
  const resolveCredential: ResolveCredential = (_principal, reference) => {
    if (options.flip === 'credential') revoke();
    state.secrets.push(reference);
    return 'secret';
  };
  return { state, accesses, authorize, resolveCredential };
}

function echoTool(executed: string[]): ToolDefinition {
  return defineTool({
    name: 'echo', description: 'Echo one word.', parameters: ECHO_SCHEMA,
    sources: ['notes'], replay: 'safe',
    execute: args => {
      const word = (args as { word: string }).word;
      executed.push(word);
      return { echo: word };
    },
  });
}

function toolReadIndexes(accesses: ReturnType<typeof gate>['accesses'], tool: string): number[] {
  return accesses.flatMap((entry, index) => entry.action === 'read' && entry.tool === tool ? [index] : []);
}

function openWindow(t: TestContext, dataDir: string, protocol: ProviderProtocol, options: { authorize: Authorize; resolveCredential?: ResolveCredential; tools?: boolean; provider?: Provider }): { server: ReturnType<typeof createAgentServer>; session: Session; protocol: ProviderProtocol } {
  const executed: string[] = [];
  const tools = options.tools === true ? [echoTool(executed)] : undefined;
  const opened = open(t, dataDir, {
    channel: chatChannel(options.tools === true ? ['echo'] : []),
    protocol, authorize: options.authorize, resolveCredential: options.resolveCredential, provider: options.provider, tools,
  });
  return { server: opened.server, session: opened.session, protocol };
}

test('execute callback revocation fails before dispatch', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-window-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const gate1 = gate({ flip: 'execute' });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": "hi"}' }] }, { text: 'never' }]);
  const executed: string[] = [];
  const tools = [echoTool(executed)];
  const { server, session } = open(t, dataDir, { channel: chatChannel(['echo']), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, tools });
  // 撤权失败路径:failed + 原 code 语义,provider 第二轮零调用
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(executed.length, 1);
  assert.equal(protocol.calls, 1);
  // 既有失败记账:仅第一轮注册过 attempt,被拒轮没有派发记账
  assert.equal(attemptCount(session), 1);
  // 窗口时序:第二轮轮首授权放行,其 execute 回调撤销,窗口复核拒绝
  assert.equal(gate1.state.rounds, 2);
  assert.equal(gate1.state.denied, 1);
  const echoReads = toolReadIndexes(gate1.accesses, 'echo');
  assert.equal(echoReads.length, 2);
  assert.deepEqual(gate1.accesses[echoReads[0]!], { action: 'read', tool: 'echo' });
  assert.deepEqual(gate1.accesses[echoReads[1]! - 1], { action: 'read', tool: null });
  assert.deepEqual(gate1.accesses.at(-1), { action: 'read', tool: 'echo' });
  await server.close();
});

test('credential callback revocation fails before dispatch', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-window-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const gate1 = gate({ flip: 'credential' });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": "hi"}' }] }, { text: 'never' }]);
  const executed: string[] = [];
  const tools = [echoTool(executed)];
  const { server, session } = open(t, dataDir, { channel: chatChannel(['echo']), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, tools });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(executed.length, 1);
  assert.equal(protocol.calls, 1);
  assert.equal(attemptCount(session), 1);
  // 第二次凭证回调属于第二轮;窗口复核是第一个看到撤销的读取检查
  assert.equal(gate1.state.secrets.length, 2);
  assert.equal(gate1.state.denied, 1);
  const echoReads = toolReadIndexes(gate1.accesses, 'echo');
  assert.equal(echoReads.length, 2);
  assert.deepEqual(gate1.accesses.at(-1), { action: 'read', tool: 'echo' });
  await server.close();
});

test('unconfirmed window recheck blocks the checkpoint', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-window-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const gate1 = gate({ flip: 'execute', verdict: null });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": "hi"}' }] }, { text: 'never' }]);
  const executed: string[] = [];
  const tools = [echoTool(executed)];
  const { server, session } = open(t, dataDir, { channel: chatChannel(['echo']), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, tools });
  // 不可确认走 fail_or_block 的 blocked 映射,provider 零调用
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(protocol.calls, 1);
  assert.equal(attemptCount(session), 1);
  assert.equal(gate1.state.denied, 1);
  assert.deepEqual(gate1.accesses.at(-1), { action: 'read', tool: 'echo' });
  await server.close();
});

test('allowed window keeps the previous behavior', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-window-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  // 普通两轮:窗口放行,既有派发/计量/attempt 不变
  const gate1 = gate({ flip: 'execute', armAt: 3 });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"word": "hi"}' }] }, { text: 'done' }]);
  const executed: string[] = [];
  const tools = [echoTool(executed)];
  const { server, session } = open(t, dataDir, { channel: chatChannel(['echo']), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, tools });
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'done' });
  assert.equal(executed.length, 1);
  assert.equal(protocol.calls, 2);
  assert.equal(gate1.state.denied, 0);
  // 轮首授权与窗口复核各问一次材料读取权,两次均放行
  assert.equal(toolReadIndexes(gate1.accesses, 'echo').length, 2);
  await server.close();

  // 压缩一轮:摘要采样、采用复查与窗口复核后,替换请求恰派发一次
  const compactProtocol = new ScriptedProtocol([{ text: REPLY }, { text: SUMMARY }, { text: 'done' }]);
  const { server: compactServer, session: compactSession } = open(t, dataDir, {
    channel: chatChannel(), protocol: compactProtocol, authorize: () => true, provider: WINDOW_PROVIDER,
  });
  assert.equal((await (await compactSession.submit('first', 'hi')).wait()).status, 'completed');
  assert.deepEqual(await (await compactSession.submit('second', QUESTION)).wait(), { status: 'completed', output: 'done' });
  assert.equal(compactProtocol.requests.length, 3);
  const [span] = [...compactSession.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as { replacement?: string });
  // 恰一次派发:采用复查通过,替换请求经窗口复核派发一次
  assert.ok(span?.replacement !== undefined);
  assert.ok(compactSession.journal.records.has(`attempt:${span.replacement}:1`));
  assert.equal(compactSession.view().status, 'completed');
  await compactServer.close();
});

test('compaction round rejects at exactly one window', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-window-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  // 压缩轮撤销:采用前复查先拒绝;窗口复核不会对同一撤销第二次拒绝
  const gate1 = gate({ flip: 'execute', plainRead: true });
  const protocol = new ScriptedProtocol([{ text: REPLY }, { text: SUMMARY }]);
  const { server, session } = open(t, dataDir, { channel: chatChannel(), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, provider: WINDOW_PROVIDER });
  assert.equal((await (await session.submit('first', 'hi')).wait()).status, 'completed');
  assert.deepEqual(await (await session.submit('second', QUESTION)).wait(), { status: 'failed', code: 'forbidden' });
  // 恰一次窗口语义:摘要采样后由采用前复查拒绝,主请求零派发
  assert.equal(gate1.state.denied, 1);
  assert.equal(protocol.requests.length, 2);
  const [span] = [...session.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as { replacement?: string });
  assert.ok(span !== undefined);
  assert.equal(span.replacement, undefined);
  await server.close();
});
