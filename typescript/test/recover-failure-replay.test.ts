/** Cold recovery replays the model failure its own dispatch already judged.

    A send registers its attempt before dispatching and replaces it under the
    same journal id with `failed` plus the code (and the one diagnostic) the
    cause was allowed to keep. A process that dies between that write and the
    terminal of its own position therefore leaves a verdict on record, not a
    lost outcome: `recover()` reports that verdict instead of re-sending the
    request or rewriting the position as `result-unknown`, and it reaches no
    provider a second time.

    Two positions are exercised here, both without an in-process crash hook: a
    workflow/loop direct request (the host `advance` dies after its failed
    sample and before the terminal, so the server is closed at the position a
    killed process leaves) and a delegated child whose own round was judged but
    whose conversation terminal the crash outran (the real committed prefix is
    frozen, so no record is invented). `stop-unknown` is not a verdict, and a
    saved stop decision keeps its own cancelled terminal without a diagnostic.

    Everything is driven through `open`/`recover`/`wait`; assertions read
    committed journal facts and the dispatch counts of the injected protocols.
    */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { LoopChannel } from '../src/definitions/loopChannel.js';
import type { InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { WorkflowChannel, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const UPSTREAM = { upstream: { type: 'api_error' } };
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const CHANNEL = 'chat';
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };
type Channel = WorkflowChannel | LoopChannel | InteractiveChannel;
/** One release signal; its holder decides when the parked work may continue. */
type Gate = { readonly promise: Promise<void>; resolve(): void };

/** One model failure carrying the diagnostic this layer has to persist. */
function modelError(code: string, details?: unknown): ModelError {
  return new ModelError(code, false, 0, details as ModelError['details']);
}

/** Fail the first dispatch, answer any later one differently, and count them.

    The second answer is deliberately a different terminal: a resend then
    replaces the first judgment, which is the loss these cases have to rule out. */
class Judged implements ProviderProtocol {
  calls = 0;
  private readonly failure: ModelError;

  constructor(failure: ModelError) {
    this.failure = failure;
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    if (this.calls === 1) throw this.failure;
    yield { type: 'result', text: 'second', stop: 'stop' };
  }
}

/** A cold process' protocol: any dispatch answers differently and is counted.

    The second body is deliberately not the judged one, so a resend that should
    not have happened replaces the verdict instead of hiding inside it. */
class Resend implements ProviderProtocol {
  calls = 0;

  async *stream(): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    yield { type: 'result', text: 'second', stop: 'stop' };
  }
}

/** A send that stays in flight until its own bound ends it. */
class Parked implements ProviderProtocol {
  calls = 0;
  readonly started = Promise.withResolvers<void>();

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.started.resolve();
    await new Promise<void>(resolve => {
      if (signal.aborted) resolve();
      else signal.addEventListener('abort', () => resolve(), { once: true });
    });
    yield { type: 'result', text: 'late', stop: 'stop' };
  }
}

/** One data volume: the directory one process owns and every server over it. */
type Volume = { dataDir: string; servers: AgentServer[] };

/** A fresh data volume; every server opened over it closes with the test. */
function volume(t: TestContext): Volume {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-replay-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers };
}

/** A volume replayed from a frozen copy; its servers still close with the test. */
function replayVolume(t: TestContext, dataDir: string): Volume {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
  });
  return { dataDir, servers };
}

/** Assemble one server over a channel and open its session, new or replayed. */
function open(space: Volume, channel: Channel, protocol: ProviderProtocol, sessionId = randomUUID()): Session {
  const server = createAgentServer({
    dataDir: space.dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  space.servers.push(server);
  return server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
}

/** Close the one server a case opened for the process that dies. */
async function die(space: Volume): Promise<void> {
  await space.servers[0].close();
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

/** Every committed id of one session carrying a prefix. */
function keys(session: Session, prefix: string): string[] {
  return [...session.journal.records.keys()].filter(key => key.startsWith(prefix));
}

/** The one attempt this log settled as failed. */
function failedAttempt(session: Session): Recorded {
  const found = keys(session, 'attempt:')
    .map(key => session.journal.records.get(key) as Recorded)
    .filter(attempt => attempt.status === 'failed');
  assert.equal(found.length, 1, 'exactly one failed attempt');
  return found[0];
}

/** The committed checkpoint of one workflow or loop session. */
function checkpoint(session: Session): Recorded {
  return session.journal.records.get('workflow') as Recorded;
}

/** The terminal record an input committed; a still-running input keeps its acceptance. */
function terminal(session: Session, requestId: string): Recorded {
  return session.journal.records.get(`input:${requestId}`) as Recorded;
}

/** Direct-sample channels: one `ask` configuration, no tools. */
function directChannel(kind: 'workflow' | 'loop', advance: (progress: WorkflowProgress, context: WorkflowContext) => Promise<void>): WorkflowChannel | LoopChannel {
  const execute = { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } };
  if (kind === 'workflow') {
    return defineWorkflowChannel({ name: 'flow', version: '1', execute, initial: content => JSON.parse(content) as unknown, advance });
  }
  return defineLoopChannel({ name: 'tick', version: '1', intervalMs: 3_600_000, execute, initial: content => ({ question: content }), advance });
}

/** The phase that dies where a killed process stops.

    The first invocation fails its own sample and is then parked forever: the
    failed attempt is durable, the stable-key cache never was, and closing the
    server writes no terminal. The invocation after recovery is the ordinary
    phase, which is where the replay (or a second send) decides the terminal. */
function dyingPhase(died: Gate): (progress: WorkflowProgress, context: WorkflowContext) => Promise<void> {
  const runs = { count: 0 };
  return async (_progress: WorkflowProgress, context: WorkflowContext): Promise<void> => {
    runs.count += 1;
    if (runs.count > 1) {
      context.finish({ text: await context.request('q1', 'ask', 'material') });
      return;
    }
    try {
      await context.request('q1', 'ask', 'material');
    } catch {
      died.resolve();
      await new Promise<never>(() => {});
      return;
    }
    assert.fail('the first sample must fail');
  };
}

/** The crash position a direct-sample case leaves before the cold open. */
function assertDirectCrashPosition(session: Session, hot: { calls: number }): void {
  assert.equal(hot.calls, 1);
  assert.equal(terminal(session, 'r1').status, 'accepted');
  assert.deepEqual(failedAttempt(session).error, { code: 'model-error', details: UPSTREAM });
  assert.equal(keys(session, 'request:').length, 1);
  assert.deepEqual(checkpoint(session).requests, {});
}

/** What the replayed phase committed: the same one request, the same judgment, no cache. */
function assertReplayedTerminal(session: Session, cold: { calls: number }): void {
  const record = terminal(session, 'r1');
  assert.equal(record.status, 'failed');
  assert.equal(record.code, 'model-error');
  assert.deepEqual(record.details, UPSTREAM);
  assert.equal(typeof record.failedAt, 'string');
  assert.equal(cold.calls, 0);
  assert.equal(keys(session, 'attempt:').length, 1);
  assert.equal(keys(session, 'request:').length, 1);
  assert.deepEqual(failedAttempt(session).error, { code: 'model-error', details: UPSTREAM });
  assert.deepEqual(checkpoint(session).requests, {});
}

// ---- ① workflow direct request ------------------------------------------

test('a workflow direct request replays the judged failure despite its legacy estimate and route metadata', async t => {
  const space = volume(t);
  const died = Promise.withResolvers<void>();
  const channel = directChannel('workflow', dyingPhase(died));
  const hot = new Judged(modelError('model-error', UPSTREAM));
  const sessionId = randomUUID();
  const session = open(space, channel, hot, sessionId);
  await session.submit('r1', '{"q":"x"}');
  await died.promise;
  assertDirectCrashPosition(session, hot);
  const [id] = keys(session, 'request:');
  const { modelBindingHash: _route, contextBudget, ...request } = session.journal.records.get(id) as FrozenRequest;
  assert.ok(contextBudget && contextBudget.estimatedInputTokens > 1);
  session.commitChanges([{ id, value: { ...request, contextBudget: { ...contextBudget, estimatedInputTokens: 1 } } }]);
  await die(space);

  const cold = new Resend();
  const restored = open(space, channel, cold, sessionId);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', 'ignored on replay')).wait(),
    { status: 'failed', code: 'model-error', details: UPSTREAM, retryable: false });
  assertReplayedTerminal(restored, cold);
});

// ---- ② loop round -------------------------------------------------------

test('a loop round replays the failure its attempt judged', async t => {
  const space = volume(t);
  const died = Promise.withResolvers<void>();
  const channel = directChannel('loop', dyingPhase(died));
  const hot = new Judged(modelError('model-error', UPSTREAM));
  const sessionId = randomUUID();
  const session = open(space, channel, hot, sessionId);
  await session.submit('r1', 'daily');
  await died.promise;
  assertDirectCrashPosition(session, hot);
  await die(space);

  const cold = new Resend();
  const restored = open(space, channel, cold, sessionId);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', 'ignored on replay')).wait(),
    { status: 'failed', code: 'model-error', details: UPSTREAM, retryable: false });
  assertReplayedTerminal(restored, cold);
  assert.equal(checkpoint(restored).round, 1);
});

// ---- ③ delegated child --------------------------------------------------

/** One lane step: an optional gate before the yielded result. */
type Step = { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) };

/** One conversation's scripted stream lane; every step is consumed in order. */
class Lane implements ProviderProtocol {
  streams = 0;
  private readonly steps: Step[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]) {
    this.steps = steps.map(step => ('result' in step ? (step as Step) : { result: step as ModelEvent }));
  }

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

/** Yield one lane step after its gate, resolving a thunk result against the request. */
async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

/** Route each stream to a lane by the system-prefix marker of its conversation. */
class Router implements ProviderProtocol {
  calls = 0;
  private readonly lanes: ReadonlyMap<string, ProviderProtocol>;

  constructor(lanes: ReadonlyMap<string, ProviderProtocol>) {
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

/** One plain completion result event. */
function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

/** One tool-call result event; each call is a (name, raw-arguments) pair. */
function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result',
    text: '',
    stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

/** One conversation_create call with its stable key, target and material. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** A scripted observe(wait) call on the caller's own direct children. */
function observeWait(): ModelEvent {
  return toolResult(['conversation_observe', '{"wait":true}']);
}

/** The delegation channel of the parent/child case. */
function delegationChannel(): InteractiveChannel {
  return defineInteractiveChannel({
    name: CHANNEL,
    version: '1',
    model: 'prov/text',
    instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 },
    delegation: DELEGATION,
  });
}

/** Whether the parent committed an observe call and is still waiting on it. */
function waitingOnChild(session: Session): boolean {
  return keys(session, 'call:').some(key => {
    const call = session.journal.records.get(key) as Recorded;
    return call.name === 'conversation_observe' && call.status === 'running';
  });
}

/** The child records of one session. */
function children(session: Session): Recorded[] {
  return keys(session, 'conversation:child:').map(key => session.journal.records.get(key) as Recorded);
}

/** Freeze a session's log up to one committed batch into a volume of its own.

    A killed process leaves an append-only prefix, so the crash position is the
    real log up to the batch that settled the child's failed attempt: nothing is
    invented, and no later fact (the child terminal, the parent's answer) is
    visible to the cold open. */
function freezeAt(t: TestContext, space: Volume, channel: string, sessionId: string, endsAt: (line: JournalLine) => boolean): string {
  const lines = readFileSync(join(space.dataDir, channel, `${sessionId}.jsonl`), 'utf8').trimEnd().split('\n');
  const at = lines.findLastIndex(line => endsAt(JSON.parse(line) as JournalLine));
  assert.ok(at >= 0, 'the crash position must be committed');
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-replay-cold-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  mkdirSync(join(dataDir, channel), { recursive: true });
  const artifacts = join(space.dataDir, channel, sessionId);
  if (existsSync(artifacts)) cpSync(artifacts, join(dataDir, channel, sessionId), { recursive: true });
  writeFileSync(join(dataDir, channel, `${sessionId}.jsonl`), `${lines.slice(0, at + 1).join('\n')}\n`);
  return dataDir;
}

test('a child terminal keeps the code its own round judged', async t => {
  const space = volume(t);
  const gate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), observeWait(), textResult('done')]);
  // The child's round fails only after the parent committed its admitted wait,
  // which is the position the crash has to leave behind.
  const child = new Lane([{ gate: gate.promise, result: (): ModelEvent => { throw modelError('model-error', UPSTREAM); } }]);
  const sessionId = randomUUID();
  const session = open(space, delegationChannel(), new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), sessionId);
  const submission = await session.submit('r1', 'go');
  await until(() => waitingOnChild(session));
  gate.resolve();
  await until(() => keys(session, 'attempt:').some(key => (session.journal.records.get(key) as Recorded).status === 'failed'));
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(failedAttempt(session).error, { code: 'model-error', details: UPSTREAM });

  const dataDir = freezeAt(t, space, CHANNEL, sessionId, line => line.changes.some(change =>
    change.id.startsWith('attempt:') && change.value.status === 'failed'));
  await die(space);

  const coldParent = new Lane([textResult('resumed')]);
  const coldChild = new Lane([]);
  const restored = open(replayVolume(t, dataDir), delegationChannel(), new Router(new Map([[PARENT_MARKER, coldParent], [CHILD_MARKER, coldChild]])), sessionId);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', 'ignored on replay')).wait(), { status: 'completed', output: 'resumed' });
  const [record] = children(restored);
  assert.equal(record.status, 'failed');
  assert.equal(record.code, 'model-error');
  // 子项终态只有 code:诊断留在 attempt 记录上。
  assert.equal('details' in record, false);
  assert.deepEqual(failedAttempt(restored).error, { code: 'model-error', details: UPSTREAM });
  assert.equal(coldChild.streams, 0);
  assert.equal(coldParent.streams, 1);
});

// ---- ④ stop-unknown is not a verdict ------------------------------------

test('a stop-unknown attempt is still sent again', async t => {
  const space = volume(t);
  const parked = new Parked();
  const channel = directChannel('workflow', async (_progress, context) => {
    context.finish({ text: await context.request('q1', 'ask', 'material') });
  });
  const sessionId = randomUUID();
  const session = open(space, channel, parked, sessionId);
  await session.submit('r1', '{"q":"x"}');
  await parked.started.promise;
  await die(space);
  // 崩溃只留下"结局丢失",不是判定。
  assert.equal(terminal(session, 'r1').status, 'accepted');
  assert.deepEqual(failedAttempt(session).error, { code: 'stop-unknown' });
  assert.deepEqual(checkpoint(session).requests, {});

  const cold = new Resend();
  const restored = open(space, channel, cold, sessionId);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', 'ignored on replay')).wait(), { status: 'completed', output: { text: 'second' } });
  assert.equal(cold.calls, 1);
  assert.equal(keys(restored, 'request:').length, 2);
  assert.deepEqual((checkpoint(restored).requests as Recorded).q1, {
    status: 'completed',
    text: 'second',
    responseRef: keys(restored, 'request:')[1].slice('request:'.length),
  });
});

// ---- ⑤ a saved stop decision keeps precedence ---------------------------

test('a saved stop decision still wins over the judged failure', async t => {
  const space = volume(t);
  const died = Promise.withResolvers<void>();
  const channel = directChannel('workflow', dyingPhase(died));
  const hot = new Judged(modelError('model-error', UPSTREAM));
  const sessionId = randomUUID();
  const session = open(space, channel, hot, sessionId);
  await session.submit('r1', '{"q":"x"}');
  await died.promise;
  assertDirectCrashPosition(session, hot);
  const dataDir = freezeAt(t, space, 'flow', sessionId, line => line.changes.some(change =>
    change.id.startsWith('attempt:') && change.value.status === 'failed'));
  // 决定先落盘、进程在终态前死掉:只补这一条决定行。
  const path = join(dataDir, 'flow', `${sessionId}.jsonl`);
  const lines = readFileSync(path, 'utf8').trimEnd().split('\n');
  const last = JSON.parse(lines[lines.length - 1]) as JournalLine;
  const decision = { status: 'cancelled', requestId: 'r1', requestedAt: '2026-01-01T00:00:03.000Z' };
  writeFileSync(path, `${lines.join('\n')}\n${JSON.stringify({ version: 1, seq: last.seq + 1, changes: [{ id: 'stop', value: decision }] })}\n`);
  await die(space);

  const cold = new Resend();
  const restored = open(replayVolume(t, dataDir), channel, cold, sessionId);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', 'ignored on replay')).wait(), { status: 'cancelled' });
  const stopped = terminal(restored, 'r1');
  assert.equal(stopped.status, 'cancelled');
  assert.equal('code' in stopped, false);
  assert.equal('details' in stopped, false);
  assert.equal(cold.calls, 0);
});
