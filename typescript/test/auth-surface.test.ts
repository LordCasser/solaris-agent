/** F12 authorization surface: the submit/whenIdle gates, the recovery split and the dispatch window.

Everything here drives the real public entries. A new-id submit or steer is decided by the `submit`
action at the admission boundary: deny and unknown cost exactly one authorize callback, zero appends
and zero host staging callbacks, while the same-id replay keeps its original `read`. `whenIdle`
decides by `read` at entry; `recover` decides by `execute` after the saved-decision settlement and
must leave the journal byte-identical when nothing settled. The dispatch window rechecks the frozen
History once after the last host callback and before the attempt exists, and every compaction
summary attempt applies the same window before its own send. The action vocabulary every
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
import type { Submission } from '../src/session/submission.js';
import { clock, useClock } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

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
  }) as AgentServer;
  const session = server.createSession({ channel: assembly.channel.name, sessionId: assembly.sessionId ?? randomUUID(), principal: PRINCIPAL }) as Session;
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
  // Two execute checks: before dispatch, then after the attempt is registered and before send.
  assert.deepEqual(names(host), ['submit', 'execute', 'execute']);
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

// --- B3+裁定③: the recovery settle split ---

/** Encode crash-only business batches with the SDK's timeline shape.

    Every batch owns one node at its physical seq, including the initial
    conversation and message:0; with no rewind batches the parent chain
    includes every batch. Same shape the S2 recovery fixtures commit. */
function crashTimeline(batches: Array<Array<{ id: string; value: unknown }>>, branchId: string): string {
  const root = randomUUID();
  let parent: string | null = null;
  return batches.map((changes, index) => {
    const seq = index + 1;
    const nodeId = index === 0 ? root : randomUUID();
    const decorated: Array<{ id: string; value: unknown }> = [
      ...changes,
      { id: `node:${nodeId}`, value: { nodeId, parent, seq, depth: seq } },
      { id: `branch:${branchId}`, value: { branchId, head: nodeId, baseHead: root, createdSeq: 1 } },
      { id: 'current', value: { branchId, head: nodeId } },
    ];
    if (index === 0) {
      const pointId = randomUUID();
      decorated.push({ id: `point:${pointId}`, value: { pointId, nodeId, kind: 'interactive-start' } });
    }
    parent = nodeId;
    return `${JSON.stringify({ version: 1, seq, changes: decorated })}\n`;
  }).join('');
}

/** The crash prefix with a preserved queue behind an interrupted running turn.

    The stop decision named the interrupted input and asked to keep the queue.
    Two heads wait: the first already past its deadline, the second still
    valid — exactly the shape whose expiry disposal settle must own. */
function preservePrefix(sessionId: string, branchId: string, at: string, expiredDeadline: string, validDeadline: string): string {
  return crashTimeline([
    [
      { id: 'session', value: { sessionId, channel: 'chat', kind: 'interactive', owner: PRINCIPAL, createdAt: at } },
      { id: 'conversation', value: { conversationId: 'main', kind: 'interactive', createdAt: at } },
      { id: 'message:0', value: { index: 0, role: 'system', content: 'Answer each question.', createdAt: at } },
    ],
    [
      { id: 'input:r1', value: { requestId: 'r1', content: 'q1', branchId, status: 'included', acceptedAt: at, turnId: 't1', includedAt: at } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'running', startedAt: at } },
      { id: 'message:1', value: { index: 1, role: 'user', content: 'q1', createdAt: at, requestId: 'r1', turnId: 't1' } },
    ],
    [
      { id: 'input:r2', value: { requestId: 'r2', content: 'q2', branchId, status: 'queued', acceptedAt: at, deadlineAt: expiredDeadline } },
      { id: 'input:r3', value: { requestId: 'r3', content: 'q3', branchId, status: 'queued', acceptedAt: at, deadlineAt: validDeadline } },
    ],
    [{ id: 'stop', value: { status: 'cancelled', requestId: 'r1', requestedAt: at, queue: 'preserve' } }],
  ], branchId);
}

/** Open one interactive session over a journal prefix the test wrote itself. */
function openPrefix(t: TestContext, sessionId: string, prefix: string, protocol: ProviderProtocol, host: Witness): { server: ReturnType<typeof createAgentServer>; session: Session } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  mkdirSync(join(dataDir, 'chat'), { recursive: true });
  writeFileSync(join(dataDir, 'chat', `${sessionId}.jsonl`), prefix, 'utf8');
  const server = createAgentServer({ dataDir, channels: [chatChannel()], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
  return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) as Session };
}

function noTurn(session: Session, requestId: string): boolean {
  return ![...session.journal.records].some(([id, value]) => id.startsWith('turn:') && (value as { requestId?: string }).requestId === requestId);
}

test('denied recover keeps a cold steer queued; the allowed recover completes it', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const host = witness();
  const sessionId = randomUUID();
  const build = (protocol: ProviderProtocol): ReturnType<typeof createAgentServer> => createAgentServer({ dataDir, channels: [chatChannel()], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
  const parked = new PendingProtocol();
  const first = build(parked);
  const live = first.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) as Session;
  await live.submit('owner', 'question');
  await bounded(parked.started.promise);
  await live.submit('steer', 'direction', { mode: 'steer' });
  await bounded(first.close());
  // Cold open under a denied execute: nothing drives on its own.
  const cold = new PendingProtocol();
  const server = build(cold);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) as Session;
  assert.equal(cold.calls, 0);
  host.actions.length = 0;
  host.decisions.set('execute', false);
  try {
    await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
  } finally {
    host.decisions.delete('execute');
  }
  // The refusal costs exactly the entry gate: settlement runs without asking.
  assert.deepEqual(names(host), ['execute']);
  const steer = session.submissions.get('steer') as Submission;
  const admitted = inputOf(session, 'steer');
  assert.equal(admitted.status, 'queued');
  assert.equal(admitted.turnId, undefined);
  assert.equal(noTurn(session, 'steer'), true, 'deny 零晋升');
  assert.equal(cold.calls, 0, 'deny 零派发');
  assert.deepEqual(await bounded((session.submissions.get('owner') as Submission).wait()), { status: 'failed', code: 'result-unknown' });
  // The allowed re-call promotes the very same head exactly once.
  host.actions.length = 0;
  assert.equal(session.recover(), true);
  await bounded(cold.started.promise);
  assert.equal(names(host)[0], 'execute');
  cold.release();
  assert.deepEqual(await bounded(steer.wait()), { status: 'completed', output: 'late' });
  await bounded(server.close());
});

test('an expired interrupted turn settles its deadline under a denied recover', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const previous = clock();
  const base = Date.parse('2026-11-05T12:00:00Z');
  let instant = base;
  useClock({ now: () => new Date(instant).toISOString(), callLater: (ms, callback) => { const handle = setTimeout(callback, Math.max(0, ms)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const host = witness();
    const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', limits: { timeoutMs: 60_000 } });
    const build = (protocol: ProviderProtocol): ReturnType<typeof createAgentServer> => createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
    const parked = new PendingProtocol();
    const first = build(parked);
    const sessionId = randomUUID();
    const live = first.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) as Session;
    await live.submit('owner', 'question');
    await bounded(parked.started.promise);
    instant = base + 61_000;
    await bounded(first.close());
    const cold = new PendingProtocol();
    const server = build(cold);
    const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }) as Session;
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    // 过期 active 先判期限:到期收尾为 deadline 终态,provider 零调用。
    assert.deepEqual(await bounded((session.submissions.get('owner') as Submission).wait()), { status: 'failed', code: 'deadline' });
    assert.equal(cold.calls, 0);
    await bounded(server.close());
  } finally { useClock(previous); }
});

test('an expired interrupted round settles its deadline under a denied recover; a live one resumes', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const previous = clock();
  const base = Date.parse('2026-11-05T12:00:00Z');
  let instant = base;
  useClock({ now: () => new Date(instant).toISOString(), callLater: (ms, callback) => { const handle = setTimeout(callback, Math.max(0, ms)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const host = witness();
    const end = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
    // The loop round is the workflow-family input that persists a deadline:
    // its recovery settlement runs through the same settleWorkflow path.
    const channel = defineLoopChannel({
      name: 'tick', version: '1', intervalMs: 3_600_000, limits: { timeoutMs: 60_000 },
      initial: (content: string) => ({ job: content }),
      advance: async (_progress: WorkflowProgress, ctx: WorkflowContext) => { ctx.finish(await ctx.investigate('k', 'probe', 'material')); },
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Investigate.', end } } },
    });
    const build = (protocol: ProviderProtocol): ReturnType<typeof createAgentServer> => createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
    const reopen = (sessionId: string, protocol: ProviderProtocol): { server: ReturnType<typeof createAgentServer>; session: Session } => {
      const server = build(protocol);
      return { server, session: server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) as Session };
    };
    const crashMidRound = async (sessionId: string, protocol: PendingProtocol): Promise<void> => {
      const live = build(protocol);
      const session = live.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) as Session;
      await session.submit('r1', 'daily');
      await bounded(protocol.started.promise);
      await bounded(live.close());
    };
    // (a) 到期的中断轮:deny 的 recover 也先按原期限收尾,调查同批闭合,零派发。
    const expiredId = randomUUID();
    await crashMidRound(expiredId, new PendingProtocol());
    instant = base + 61_000;
    const cold = new PendingProtocol();
    const expired = reopen(expiredId, cold);
    const batchAt = expired.session.journal.seq;
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => expired.session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    assert.deepEqual(await bounded((expired.session.submissions.get('r1') as Submission).wait()), { status: 'failed', code: 'deadline' });
    assert.equal(cold.calls, 0, 'deny 后零派发');
    // 终态、中断调查的收尾与调度修订是同一批次,沿原期限收尾。
    const batch = JSON.parse(readFileSync(expired.session.journal.path, 'utf8').trimEnd().split('\n')[batchAt]!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
    const byId = new Map(batch.changes.map(change => [change.id, change.value]));
    const terminal = byId.get('input:r1') as Record<string, unknown>;
    assert.equal(terminal.status, 'failed');
    assert.equal(terminal.code, 'deadline');
    assert.equal(terminal.deadlineAt, new Date(base + 60_000).toISOString(), '收尾沿用接纳时的原期限');
    assert.equal(terminal.failedAt, new Date(base + 61_000).toISOString());
    const flow = byId.get('workflow') as { investigations: Record<string, Record<string, unknown>> };
    assert.equal(flow.investigations.k.status, 'failed');
    assert.equal(flow.investigations.k.code, 'deadline');
    const schedule = byId.get('loop') as Record<string, unknown>;
    assert.equal(schedule.active, null);
    assert.equal(schedule.nextAt, '2026-11-05T13:00:00.000Z');
    await bounded(expired.server.close());
    // (b) 对照:未到期的中断轮在 deny 下保留现状,allow 后从检查点续行完成。
    instant = base;
    const liveId = randomUUID();
    await crashMidRound(liveId, new PendingProtocol());
    const resume = new ScriptedProtocol([{ toolCalls: [{ id: 'end-1', name: 'end', arguments: '{"answer":"done"}' }] }]);
    const held = reopen(liveId, resume);
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => held.session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    assert.equal(held.session.inputSettled('r1'), false, '未到期保留中断现状');
    assert.equal((held.session.inputs.get('r1') as { status: string }).status, 'accepted');
    assert.equal(resume.calls, 0, 'deny 后零派发');
    host.actions.length = 0;
    assert.equal(held.session.recover(), true);
    try {
      assert.deepEqual(await bounded((held.session.submissions.get('r1') as Submission).wait()), { status: 'completed', output: { answer: 'done' } });
      // the resume gate, the rebuilt investigation's History read, its
      // dispatch's execute check with the frozen window's read recheck, and
      // the re-driven finish's two execute checks
      assert.deepEqual(names(host), ['execute', 'read', 'execute', 'read', 'execute', 'execute']);
    } finally {
      await bounded(held.server.close());
    }
  } finally { useClock(previous); }
});

/** One settable fake clock whose armed wake-ups stay inspectable.

    The recovery tests must observe that no timer exists at all, so the
    harness keeps every armed wake-up with its point instead of hiding it
    behind the real event loop. `install` returns the clock it replaced. */
function timerClock(): {
  install(): ReturnType<typeof useClock>;
  at(instant: string): void;
  /** Fire every armed timer whose point arrived; each fires once. */
  fireDue(): number;
  /** The points of the timers still armed. */
  alive(): string[];
} {
  const armed: Array<{ at: number; callback: () => void; cancelled: boolean }> = [];
  let instant = 0;
  return {
    install: () => useClock({
      now: () => new Date(instant).toISOString(),
      callLater: (ms, callback) => {
        const timer = { at: instant + ms, callback, cancelled: false };
        armed.push(timer);
        return { cancel: () => { timer.cancelled = true; } };
      },
    }),
    at: value => { instant = Date.parse(value); },
    fireDue: () => {
      const due = armed.filter(timer => !timer.cancelled && timer.at <= instant);
      for (const timer of due) timer.cancelled = true;
      for (const timer of due) timer.callback();
      return due.length;
    },
    alive: () => armed.filter(timer => !timer.cancelled).map(timer => new Date(timer.at).toISOString()),
  };
}

/** The parked loop round whose recovery settlement persists a schedule revision. */
function recoverLoopChannel(): Parameters<typeof createAgentServer>[0]['channels'][number] {
  const end = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
  return defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3_600_000, limits: { timeoutMs: 60_000 },
    initial: (content: string) => ({ job: content }),
    advance: async (_progress: WorkflowProgress, ctx: WorkflowContext) => { ctx.finish(await ctx.investigate('k', 'probe', 'material')); },
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Investigate.', end } } },
  });
}

test('a denied recover settles the interrupted round without arming its timer; the allowed one rearms it', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const previous = clock();
  const tick = timerClock();
  tick.install();
  tick.at('2026-11-05T12:00:00.000Z');
  try {
    const host = witness();
    const channel = recoverLoopChannel();
    const build = (protocol: ProviderProtocol): ReturnType<typeof createAgentServer> => createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
    const parked = new PendingProtocol();
    const first = build(parked);
    const sessionId = randomUUID();
    const live = first.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) as Session;
    await live.submit('r1', 'daily');
    await bounded(parked.started.promise);
    await bounded(first.close());
    // Crash with the round's own deadline already expired.
    tick.at('2026-11-05T12:01:01.000Z');
    const scripted = new ScriptedProtocol([{ toolCalls: [{ id: 'end-1', name: 'end', arguments: '{"answer":"done"}' }] }]);
    const server = build(scripted);
    const session = server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) as Session;
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    const terminal = inputOf(session, 'r1');
    assert.equal(terminal.status, 'failed');
    assert.equal(terminal.code, 'deadline');
    assert.equal(scripted.calls, 0, 'deny 零派发');
    try {
      // 收尾段已落盘终态与调度修订(active 清空、nextAt 推进),但不装定时器:
      // 假时钟走过下一时点零唤醒、零派发。
      const last = JSON.parse(readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').at(-1)!) as { changes: Array<{ id: string; value: Record<string, unknown> }> };
      const schedule = last.changes.find(change => change.id === 'loop')?.value as Record<string, unknown>;
      assert.equal(schedule.active, null);
      assert.equal(schedule.nextAt, '2026-11-05T13:00:00.000Z');
      assert.deepEqual(tick.alive(), [], '收尾不装定时器');
      tick.at('2026-11-05T13:10:00.000Z');
      const known = new Set(session.submissions.keys());
      assert.equal(tick.fireDue(), 0);
      assert.deepEqual([...session.submissions.keys()].filter(key => !known.has(key)), []);
      assert.equal(scripted.calls, 0);
      // allow 的 recover 拥有定时器:离线跨过的时点在门后重算重装,下一时点恰派发一次。
      assert.equal(session.recover(), true);
      assert.deepEqual(tick.alive(), ['2026-11-05T14:00:00.000Z']);
      tick.at('2026-11-05T14:00:00.000Z');
      assert.equal(tick.fireDue(), 1);
      const admitted = [...session.submissions.keys()].filter(key => !known.has(key)).map(key => session.submissions.get(key) as Submission);
      assert.equal(admitted.length, 1);
      assert.deepEqual(await bounded(admitted[0]!.wait()), { status: 'completed', output: { answer: 'done' } });
      assert.equal(scripted.calls, 1);
      const waiting = session.view().loop as Record<string, unknown>;
      assert.equal(waiting.rounds, 2);
      assert.equal(waiting.nextAt, '2026-11-05T15:00:00.000Z');
      // 轮次终态发布与 phase 收尾(撤销本轮期限定时器)隔一个微任务,轮询到稳态。
      await until(() => JSON.stringify(tick.alive()) === JSON.stringify(['2026-11-05T15:00:00.000Z']), '普通收尾路径照常重装');
    } finally {
      await bounded(server.close());
    }
  } finally { useClock(previous); }
});

test('a plain cancel keeps the next point armed without any recover', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const previous = clock();
  const tick = timerClock();
  tick.install();
  tick.at('2026-11-05T12:00:00.000Z');
  try {
    const host = witness();
    const channel = recoverLoopChannel();
    const protocol = new PendingProtocol();
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize: authorizeOf(host), resolveCredential: () => 'secret' }) as AgentServer;
    const session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
    const round = await session.submit('r1', 'daily');
    await bounded(protocol.started.promise);
    // 对照:普通 current-turn 取消走同一条终态链,收尾后照常自动装表。
    assert.deepEqual(await session.cancel(undefined, { scope: 'current-turn' }), { status: 'cancelled' });
    assert.deepEqual(await bounded(round.wait()), { status: 'cancelled' });
    assert.deepEqual(tick.alive(), ['2026-11-05T13:00:00.000Z']);
    tick.at('2026-11-05T13:00:00.000Z');
    const known = new Set(session.submissions.keys());
    assert.equal(tick.fireDue(), 1);
    const admitted = [...session.submissions.keys()].filter(key => !known.has(key)).map(key => session.submissions.get(key) as Submission);
    assert.equal(admitted.length, 1);
    try {
      await until(() => protocol.calls === 2, '下一固定点照常派发');
    } finally {
      await bounded(server.close());
    }
  } finally { useClock(previous); }
});

test('settle discards an expired preserved head and leaves the valid head behind the gate', async t => {
  const host = witness();
  const sessionId = randomUUID();
  const base = Date.parse('2026-11-05T12:00:00Z');
  const at = new Date(base).toISOString();
  const branchId = randomUUID();
  const prefix = preservePrefix(sessionId, branchId, at, new Date(base - 3_600_000).toISOString(), new Date(base + 3_600_000).toISOString());
  const protocol = new FakeProtocol({ text: 'resumed' });
  const previous = clock();
  useClock({ now: () => at, callLater: (ms, callback) => { const handle = setTimeout(callback, Math.max(0, ms)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const { server, session } = openPrefix(t, sessionId, prefix, protocol, host);
    assert.equal(protocol.calls, 0);
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    // 过期队首在任何裁决下按自己的期限收尾;存活队首不晋升。
    const expiredHandle = session.submissions.get('r2') as Submission;
    assert.deepEqual(await bounded(expiredHandle.wait()), { status: 'discarded', code: 'deadline' });
    const kept = inputOf(session, 'r3');
    assert.equal(kept.status, 'queued');
    assert.equal(kept.turnId, undefined);
    assert.equal(noTurn(session, 'r3'), true, 'deny 零晋升');
    assert.equal(protocol.calls, 0, 'deny 零派发');
    // The allowed re-call starts the surviving head exactly once.
    host.actions.length = 0;
    assert.equal(session.recover(), true);
    assert.equal(protocol.calls, 1);
    assert.deepEqual(await bounded((session.submissions.get('r3') as Submission).wait()), { status: 'completed', output: 'resumed' });
    await bounded(server.close());
  } finally { useClock(previous); }
});

// --- 第三轮残余(B3 挂起等待期限 + ③ 无中断工作的早退清理) ---

type LaneStep = { gate?: Promise<void>; result: ModelEvent };

/** One conversation's scripted lane: one step per dispatch; parks are abort-aware. */
class Lane implements ProviderProtocol {
  calls = 0;
  private readonly steps: LaneStep[];

  constructor(steps: readonly (ModelEvent | LaneStep)[]) {
    this.steps = steps.map(step => 'result' in step ? step as LaneStep : { result: step as ModelEvent });
  }

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const step = this.steps.shift() ?? { result: plain('unexpected lane step') };
    if (step.gate !== undefined) {
      const abort = Promise.withResolvers<void>();
      signal.addEventListener('abort', () => abort.resolve(), { once: true });
      if (await Promise.race([step.gate.then(() => false), abort.promise.then(() => true)])) throw new Error('aborted');
    }
    yield step.result;
  }
}

/** Route each dispatch to its conversation's lane by the system-prefix marker. */
class Routed implements ProviderProtocol {
  calls = 0;
  readonly lanes: ReadonlyArray<readonly [string, ProviderProtocol]>;

  constructor(lanes: ReadonlyArray<readonly [string, ProviderProtocol]>) {
    // the child prefix embeds its own marker first: match it before the parent's
    this.lanes = lanes;
  }

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.calls += 1;
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

const PARENT_TONE = 'Answer briefly.';
const CHILD_TONE = 'Probe deeply.';

function plain(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolTurn(...calls: Array<[string, string]>): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: calls.map(([name, args]) => ({ id: `call_${name}`, name, arguments: args })) };
}

function observeChannel(): Parameters<typeof createAgentServer>[0]['channels'][number] {
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_TONE,
    sampling: { maxOutputTokens: 256 }, limits: { timeoutMs: 60_000 },
    delegation: {
      maxGeneration: 2, maxChildren: 4,
      targets: { probe: { model: 'prov/text', instructions: CHILD_TONE, end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } },
    },
  });
}

function callRecords(session: Session): Array<Record<string, unknown>> {
  return [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as Record<string, unknown>);
}

function childRecords(session: Session): Array<Record<string, unknown>> {
  return [...session.journal.records].filter(([id]) => id.startsWith('conversation:child:')).map(([, value]) => value as Record<string, unknown>);
}

/** Suspend one delegation turn in its admitted observe(wait) and close mid-wait. */
async function suspendMidWait(t: TestContext, dataDir: string, sessionId: string): Promise<void> {
  const childGate = Promise.withResolvers<void>();
  t.after(() => childGate.resolve());
  const parent = new Lane([toolTurn(['conversation_create', JSON.stringify({ key: 'c', target: 'probe', material: 'find it' })]), toolTurn(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([{ gate: childGate.promise, result: toolTurn(['end', '{"answer":"pending"}']) }]);
  const first = open(t, dataDir, { channel: observeChannel(), protocol: new Routed([[CHILD_TONE, child], [PARENT_TONE, parent]]), authorize: () => true, sessionId });
  await first.session.submit('r1', 'go');
  await until(() => callRecords(first.session).some(record => record.name === 'conversation_observe' && record.status === 'running' && (record.prepared as { wait?: boolean } | undefined)?.wait === true), 'the observe wait never suspended');
  await bounded(first.server.close());
}

test('an expired pending observe wait settles its deadline under a denied recover; a live one keeps and revives', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-auth-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const previous = clock();
  const base = Date.parse('2026-11-05T12:00:00Z');
  let instant = base;
  useClock({ now: () => new Date(instant).toISOString(), callLater: (ms, callback) => { const handle = setTimeout(callback, Math.max(0, ms)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    // (a) 过期的挂起等待:deny 的 recover 不可复活它——沿既有 deadline 收尾,
    // observe 调用按既有中断语义闭合,零派发。
    const expiredId = randomUUID();
    await suspendMidWait(t, dataDir, expiredId);
    instant = base + 61_000;
    const host = witness();
    const cold = new Routed([[CHILD_TONE, new Lane([toolTurn(['end', '{"answer":"never"}'])])], [PARENT_TONE, new Lane([plain('never')])]]);
    const reopened = open(t, dataDir, { channel: observeChannel(), protocol: cold, authorize: authorizeOf(host), sessionId: expiredId });
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => reopened.session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    assert.deepEqual(await bounded((reopened.session.submissions.get('r1') as Submission).wait()), { status: 'failed', code: 'deadline' });
    assert.equal(cold.calls, 0, 'deny 后零派发');
    const turnId = inputOf(reopened.session, 'r1').turnId as string;
    const settled = reopened.session.interactive?.turns.get(turnId);
    assert.deepEqual([settled?.status, settled?.code], ['failed', 'deadline']);
    const wait = callRecords(reopened.session).find(record => record.name === 'conversation_observe');
    assert.equal(wait?.status, 'failed', '挂起等待按中断语义闭合');
    assert.equal((wait?.error as { code?: string } | undefined)?.code, 'deadline');
    const child = childRecords(reopened.session)[0];
    assert.deepEqual([child?.status, child?.code], ['cancelled', 'deadline']);
    await bounded(reopened.server.close());
    // (b) 对照:未到期的挂起等待在 deny 下原样保持,allow 后复活完成。
    instant = base;
    const liveId = randomUUID();
    await suspendMidWait(t, dataDir, liveId);
    const liveHost = witness();
    const resume = new Routed([[CHILD_TONE, new Lane([toolTurn(['end', '{"answer":"late"}'])])], [PARENT_TONE, new Lane([plain('resumed')])]]);
    const revived = open(t, dataDir, { channel: observeChannel(), protocol: resume, authorize: authorizeOf(liveHost), sessionId: liveId });
    liveHost.actions.length = 0;
    liveHost.decisions.set('execute', false);
    try {
      await assert.rejects(async () => revived.session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      liveHost.decisions.delete('execute');
    }
    assert.deepEqual(names(liveHost), ['execute']);
    assert.equal(resume.calls, 0, 'deny 后零派发');
    assert.equal(revived.session.inputSettled('r1'), false, '未到期保留中断现状');
    const liveTurn = inputOf(revived.session, 'r1').turnId as string;
    assert.equal((revived.session.interactive?.turns.get(liveTurn))?.status, 'running');
    const pending = callRecords(revived.session).find(record => record.name === 'conversation_observe');
    assert.equal(pending?.status, 'running');
    liveHost.actions.length = 0;
    assert.equal(revived.session.recover(), true);
    assert.equal(names(liveHost)[0], 'execute');
    assert.deepEqual(await bounded((revived.session.submissions.get('r1') as Submission).wait()), { status: 'completed', output: 'resumed' });
    await bounded(revived.server.close());
  } finally { useClock(previous); }
});

test('a denied recover with nothing interrupted still discards the expired head', async t => {
  const host = witness();
  const sessionId = randomUUID();
  const base = Date.parse('2026-11-05T12:00:00Z');
  const at = new Date(base).toISOString();
  const branchId = randomUUID();
  // 停止终态已存、晋升前崩溃:中断 turn 已 cancelled,队列带着过期队首。
  const prefix = crashTimeline([
    [
      { id: 'session', value: { sessionId, channel: 'chat', kind: 'interactive', owner: PRINCIPAL, createdAt: at } },
      { id: 'conversation', value: { conversationId: 'main', kind: 'interactive', createdAt: at } },
      { id: 'message:0', value: { index: 0, role: 'system', content: 'Answer each question.', createdAt: at } },
    ],
    [
      { id: 'input:r1', value: { requestId: 'r1', content: 'q1', branchId, status: 'included', acceptedAt: at, turnId: 't1', includedAt: at } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'running', startedAt: at } },
      { id: 'message:1', value: { index: 1, role: 'user', content: 'q1', createdAt: at, requestId: 'r1', turnId: 't1' } },
    ],
    [
      { id: 'input:r2', value: { requestId: 'r2', content: 'q2', branchId, status: 'queued', acceptedAt: at, deadlineAt: new Date(base - 3_600_000).toISOString() } },
      { id: 'input:r3', value: { requestId: 'r3', content: 'q3', branchId, status: 'queued', acceptedAt: at, deadlineAt: new Date(base + 3_600_000).toISOString() } },
    ],
    [
      { id: 'stop', value: { status: 'cancelled', requestId: 'r1', requestedAt: at, queue: 'preserve' } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'cancelled', startedAt: at, finishedAt: at } },
    ],
  ], branchId);
  const protocol = new FakeProtocol({ text: 'resumed' });
  const previous = clock();
  useClock({ now: () => new Date(base).toISOString(), callLater: (ms, callback) => { const handle = setTimeout(callback, Math.max(0, ms)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const { server, session } = openPrefix(t, sessionId, prefix, protocol, host);
    assert.equal(protocol.calls, 0);
    host.actions.length = 0;
    host.decisions.set('execute', false);
    try {
      await assert.rejects(async () => session.recover(), (error: unknown) => isCode(error, 'forbidden', 403));
    } finally {
      host.decisions.delete('execute');
    }
    assert.deepEqual(names(host), ['execute']);
    // 无中断工作的结算只剩纯丢弃:过期队首在任何裁决下收尾,存活队首不晋升。
    assert.deepEqual(await bounded((session.submissions.get('r2') as Submission).wait()), { status: 'discarded', code: 'deadline' });
    const kept = inputOf(session, 'r3');
    assert.equal(kept.status, 'queued');
    assert.equal(kept.turnId, undefined);
    assert.equal(noTurn(session, 'r3'), true, 'deny 零晋升');
    assert.equal(protocol.calls, 0, 'deny 零派发');
    // The allowed re-call starts the surviving head exactly once.
    host.actions.length = 0;
    assert.equal(session.recover(), true);
    assert.equal(protocol.calls, 1);
    assert.deepEqual(await bounded((session.submissions.get('r3') as Submission).wait()), { status: 'completed', output: 'resumed' });
    await bounded(server.close());
  } finally { useClock(previous); }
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
  // D: the whole vocabulary case accumulates the exact action set every entry
  // may emit; the closing assertion pins the full-set equality.
  const seen = new Set<string>();
  const note = (): void => { for (const action of names(host)) seen.add(action); };
  assert.deepEqual(names(host), ['create']);
  note();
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
  note();
  // replay and the read entries: read only.
  host.actions.length = 0;
  const again = await session.submit('r1', 'hello');
  assert.deepEqual(names(host), ['read']);
  assert.equal((await again.wait()).status, 'completed');
  note();
  host.actions.length = 0;
  await session.whenIdle();
  assert.deepEqual(names(host), ['read']);
  note();
  host.actions.length = 0;
  session.view();
  assert.deepEqual(names(host), ['read']);
  note();
  host.actions.length = 0;
  const points = session.safePoints();
  assert.equal(points.items.at(-1)?.kind, 'interactive-turn');
  assert.deepEqual(names(host), ['read']);
  note();
  // recover with nothing interrupted: the entry gate still runs.
  host.actions.length = 0;
  assert.equal(session.recover(), false);
  assert.deepEqual(names(host), ['execute']);
  note();
  // rewind: its own action, one check per command.
  const point = points.items.at(-1)!;
  const receipt = session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: session.journal.records.get('current') as { branchId: string; head: string } });
  assert.equal(receipt.created, true);
  note();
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
  note();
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
  note();
  thirdSlot.resolve();
  assert.equal((await third.wait()).status, 'completed');
  assert.ok(names(host).every(action => ACTIONS.includes(action)));
  note();
  // D 全集等式:观察到的动作集合恰等于六词表,不多不少。
  assert.deepEqual([...seen].sort(), [...ACTIONS].sort());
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
  // 压缩轮撤销:摘要 attempt 发送前窗口先拒绝(每次 attempt 发送前复核);provider 摘要零调用,主请求零派发
  const gate1 = gate({ flip: 'execute', plainRead: true });
  const protocol = new ScriptedProtocol([{ text: REPLY }, { text: SUMMARY }]);
  const { server, session } = open(t, dataDir, { channel: chatChannel(), protocol, authorize: gate1.authorize, resolveCredential: gate1.resolveCredential, provider: WINDOW_PROVIDER });
  assert.equal((await (await session.submit('first', 'hi')).wait()).status, 'completed');
  assert.deepEqual(await (await session.submit('second', QUESTION)).wait(), { status: 'failed', code: 'forbidden' });
  // 恰一次窗口语义:摘要采样在登记/发送前被窗口复核拒绝,摘要 provider 零调用
  assert.equal(gate1.state.denied, 1);
  assert.equal(protocol.requests.length, 1);
  // 撤权轮只有第一轮注册过 attempt:摘要 attempt 从未存在
  assert.equal(attemptCount(session), 1);
  const [span] = [...session.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as { replacement?: string });
  assert.ok(span !== undefined);
  assert.equal(span.replacement, undefined);
  await server.close();
});
