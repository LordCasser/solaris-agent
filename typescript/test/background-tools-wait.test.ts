/** Background tools through the public interactive SDK: one handoff, independent work,
    an explicit `background_task(wait)` that suspends the driver without a model request,
    and the single receipt through which that wait collects the result. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelMessage, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { ToolStep } from './fakes.js';

/** Provider call ids. A scenario declares one call under each id it uses. */
const SLOW = 'provider-slow';
const LOOKUP = 'provider-lookup';
const WAIT = 'provider-wait';
const TIMEOUT_WAIT = 'provider-wait-timeout';
const COLLECT_WAIT = 'provider-wait-collect';
const RELEASED_WAIT = 'provider-wait-released';

/** The slow tool's declaration: the shortest legal foreground window, and a lifetime that
    leaves each wait's own deadline as the only expiry a test can reach. */
const SLOW_BACKGROUND = { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000 };
const SLOW_VALUE = { label: 'report', summary: 'ready' };
const LABEL = { type: 'object', properties: { label: { type: 'string' } }, required: ['label'] };
const KEY = { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] };

/** A wait no observation window or release in this suite can outlive. */
const LONG_WAIT_MS = 10_000;
/** A wait that must expire while the test still holds the task. */
const SHORT_WAIT_MS = 300;
/** How long a suspended wait is watched for a model request that must not be issued.
    A driver that fails to suspend sends its next request within a few milliseconds. */
const SUSPENSION_WINDOW_MS = 500;
/** The upper bound of every state a test waits for. */
const LIMIT_MS = 10_000;
/** Last resort of a test whose own bounds were bypassed. */
const TEST_TIMEOUT_MS = 30_000;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function call(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

/** One explicit single-target wait. `mode` and `until` keep their documented defaults. */
function waitCall(id: string, taskId: string, timeoutMs = LONG_WAIT_MS): ModelToolCall {
  return call(id, 'background_task', { action: 'wait', taskIds: [taskId], timeoutMs });
}

/** The slow tool's host work: finish when the test opens the gate, or stop as soon as the
    runtime aborts the admitted execution. A stopped task never reports a late value. */
async function held(gate: Promise<void>, signal: AbortSignal | undefined): Promise<void> {
  if (signal === undefined) return gate;
  const stopped = new Promise<never>((_resolve, reject) => {
    const stop = (): void => reject(new Error('the background execution was stopped'));
    signal.addEventListener('abort', stop, { once: true });
    if (signal.aborted) stop();
  });
  await Promise.race([gate, stopped]);
}

async function bounded<T>(work: Promise<T>, label: string): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error(`${label} exceeded ${LIMIT_MS} ms`)), LIMIT_MS);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

/** Poll one committed state; a model cue that failed meanwhile ends the wait at once. */
async function until(run: { readonly protocol: Playbook }, label: string, ready: () => boolean): Promise<void> {
  const deadline = Date.now() + LIMIT_MS;
  while (!ready()) {
    const [failure] = run.protocol.failures;
    if (failure !== undefined) throw new Error(`a model cue failed while ${label} was pending`, { cause: failure });
    if (Date.now() >= deadline) throw new Error(`${label} was not reached within ${LIMIT_MS} ms`);
    await delay(2);
  }
}

/** One scripted model answer, or a function of the request that derives it. */
type Cue = ToolStep | ((request: ModelRequest) => ToolStep);

/** Protocol double for a model whose later calls name a task id it read from an earlier receipt.

    `fakes.ts` scripts fixed steps; a wait cannot be scripted that way because its target is
    the call ref the runtime assigns to the handoff. */
class Playbook implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  /** Every error a request-derived cue threw. The turn then fails on that provider error. */
  readonly failures: unknown[] = [];
  private readonly cues: readonly Cue[];

  constructor(cues: readonly Cue[]) {
    this.cues = [...cues];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    // A request without a cue answers plainly: a driver that samples once too often completes instead of hanging.
    const cue = this.cues[this.calls - 1] ?? { text: 'done' };
    let step: ToolStep;
    try {
      step = typeof cue === 'function' ? cue(request) : cue;
    } catch (error) {
      this.failures.push(error);
      throw error;
    }
    const { toolCalls } = step;
    yield {
      type: 'result',
      text: step.text ?? '',
      stop: toolCalls === undefined ? 'stop' : 'tools',
      ...(toolCalls === undefined ? {} : { toolCalls }),
    };
  }
}

/** The conversation the model reads: without the private prefix and any task note appended last. */
function spoken(request: ModelRequest): ModelMessage[] {
  return request.payload.messages.filter((message, index) => index > 0 && message.role !== 'system');
}

/** The one JSON receipt paired with a provider call id, as the model read it. */
function receiptOf(request: ModelRequest, callId: string): Record<string, unknown> {
  const paired = spoken(request).flatMap(message => message.role === 'tool' && message.callId === callId ? [message.content] : []);
  assert.equal(paired.length, 1, `exactly one receipt is paired with ${callId}`);
  const value: unknown = JSON.parse(paired[0] ?? '');
  assert.ok(isRecord(value), `the receipt of ${callId} is one JSON object`);
  return value;
}

/** Each wait target as `{taskId, status}`. Other target fields belong to the implementation. */
function targetsOf(receipt: Record<string, unknown>): { taskId: unknown; status: unknown }[] {
  const items: unknown = receipt.items;
  assert.ok(Array.isArray(items), 'a wait receipt lists its targets');
  return items.map(item => {
    assert.ok(isRecord(item), 'one wait target is an object');
    return { taskId: item.taskId, status: item.status };
  });
}

/** The task id the handoff receipt published for the slow call. */
function handedOffTask(request: ModelRequest): string {
  const { status, taskId } = receiptOf(request, SLOW);
  assert.equal(status, 'backgrounded', 'the slow call is handed off, not finished');
  assert.ok(typeof taskId === 'string', 'the handoff names its task id');
  return taskId;
}

/** The assistant declaration that uses one provider call id, from the public history. */
function declaredCall(session: Session, callId: string): { callRef: string; name: string } {
  const declared = session.messages().messages.flatMap(message => message.toolCalls ?? []).filter(entry => entry.id === callId);
  assert.equal(declared.length, 1, `exactly one assistant declaration uses ${callId}`);
  const [only] = declared;
  assert.ok(only !== undefined);
  return only;
}

/** On the wire, every assistant call is followed by exactly one tool message. */
function assertWirePairedOnce(request: ModelRequest): void {
  const declared = request.payload.messages.flatMap(message => message.role === 'assistant' ? message.toolCalls ?? [] : []);
  assert.deepEqual(
    request.payload.messages.filter(message => message.role === 'tool').map(message => message.callId),
    declared.map(entry => entry.id),
  );
}

/** On the public history, every declared call has exactly one receipt and no receipt is extra.
    A handoff and a wait receipt are normal receipts: neither is an error. */
function assertPairedOnce(session: Session, names: readonly string[]): void {
  const history = session.messages().messages;
  const declared = history.flatMap(message => message.toolCalls ?? []);
  const receipts = history.filter(message => message.role === 'tool');
  assert.deepEqual(declared.map(entry => entry.name), names);
  assert.equal(new Set(declared.map(entry => entry.callRef)).size, names.length, 'every declared call has its own identity');
  assert.deepEqual(receipts.map(receipt => receipt.callRef), declared.map(entry => entry.callRef), 'exactly one receipt per declared call');
  assert.deepEqual(receipts.map(receipt => receipt.callId), declared.map(entry => entry.id));
  assert.deepEqual(receipts.map(receipt => receipt.isError), names.map(() => false));
}

/** The committed `call:` facts, read as plain data so the test states what it expects. */
function callFacts(session: Session): Record<string, unknown>[] {
  return [...session.journal.records.entries()].flatMap(([id, value]) => id.startsWith('call:') && isRecord(value) ? [value] : []);
}

/** The main conversation's committed tool receipts. */
function toolReceipts(session: Session): Record<string, unknown>[] {
  return [...session.journal.records.entries()].flatMap(([id, value]) => /^message:\d+$/.test(id) && isRecord(value) && value.role === 'tool' ? [value] : []);
}

function inputFact(session: Session, requestId: string): Record<string, unknown> {
  const value: unknown = session.journal.records.get(`input:${requestId}`);
  assert.ok(isRecord(value), `no input record for ${requestId}`);
  return value;
}

type SlowRun = { entered: number; finished: boolean; signal: AbortSignal | undefined };

type Stage = {
  readonly session: Session;
  readonly protocol: Playbook;
  /** What the one slow execution has exposed so far. */
  readonly slow: SlowRun;
  /** Committed facts of every `background_task` call, in declaration order. */
  controls(): Record<string, unknown>[];
  /** Open the gate: the slow work finishes, and a wait can collect its result. */
  release(): void;
};

/** One server over a background-enabled interactive channel with the slow and the lookup tool. */
function stage(t: TestContext, cues: readonly Cue[], onLookup: (session: Session, slow: SlowRun) => void = () => undefined): Stage {
  const gate = Promise.withResolvers<void>();
  const slow: SlowRun = { entered: 0, finished: false, signal: undefined };
  const slowTool = defineTool({
    name: 'slow', description: 'Long work that outlives its foreground window.', parameters: LABEL,
    background: SLOW_BACKGROUND,
    execute: async (args: { label: string }, context) => {
      slow.entered += 1;
      slow.signal = context.signal;
      await held(gate.promise, context.signal);
      slow.finished = true;
      return { label: args.label, summary: SLOW_VALUE.summary };
    },
  });
  let session: Session;
  const lookupTool = defineTool({
    name: 'lookup', description: 'A quick lookup that does not depend on the slow work.', parameters: KEY,
    execute: (args: { key: string }) => {
      onLookup(session, slow);
      return { key: args.key, found: true };
    },
  });
  const protocol = new Playbook(cues);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-background-wait-'));
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
    tools: ['slow', 'lookup'], limits: { timeoutMs: 60_000 }, background: {},
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [slowTool, lookupTool],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  t.after(async () => {
    // Settle the host work first, so a failed assertion leaves nothing for the stop grace to chase.
    gate.resolve();
    try { await bounded(server.close(), 'server close'); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  return {
    session, protocol, slow,
    controls: () => callFacts(session).filter(fact => fact.name === 'background_task'),
    release: () => gate.resolve(),
  };
}

/** The committed fact of one `background_task` call, counting from zero. */
function control(run: Stage, ordinal: number): Record<string, unknown> {
  const fact = run.controls()[ordinal];
  assert.ok(fact !== undefined, `background_task call ${ordinal + 1} is not committed yet`);
  return fact;
}

/** One captured model request, counting from zero. */
function requestOf(run: Stage, ordinal: number): ModelRequest {
  const request = run.protocol.requests[ordinal];
  assert.ok(request !== undefined, `model request ${ordinal + 1} was not sent`);
  return request;
}

/** Watch one admitted wait: the driver neither samples nor pairs it while nothing is released. */
async function expectSuspended(run: Stage, ordinal: number): Promise<void> {
  const before = run.protocol.calls;
  await delay(SUSPENSION_WINDOW_MS);
  assert.equal(run.protocol.calls, before, 'a suspended wait issues no model request');
  assert.equal(control(run, ordinal).status, 'running', 'the wait is still admitted and unpaired');
}

/** The collected result: one terminal single-target wait carries the task's value. */
function assertCollected(receipt: Record<string, unknown>, taskId: string): void {
  assert.equal(receipt.reason, 'terminal');
  assert.deepEqual(targetsOf(receipt), [{ taskId, status: 'completed' }]);
  assert.deepEqual(receipt.result, { state: 'available', value: SLOW_VALUE });
}

test('one handoff lets the model work independently; the explicit wait suspends with zero model requests and collects the result once', { timeout: TEST_TIMEOUT_MS }, async t => {
  const independent: { slowFinished: boolean; handoffPaired: boolean }[] = [];
  const run = stage(t, [
    { toolCalls: [call(SLOW, 'slow', { label: 'report' })] },
    { toolCalls: [call(LOOKUP, 'lookup', { key: 'report' })] },
    request => ({ toolCalls: [waitCall(WAIT, handedOffTask(request))] }),
    { text: 'collected' },
  ], (session, slow) => independent.push({
    slowFinished: slow.finished,
    handoffPaired: toolReceipts(session).some(receipt => receipt.name === 'slow'),
  }));
  const submission = await run.session.submit('question', 'run the slow job');

  await until(run, 'the explicit wait', () => run.controls().length >= 1);
  const taskId = declaredCall(run.session, SLOW).callRef;
  const wait = control(run, 0);
  assert.equal(wait.status, 'running', 'the wait is admitted and still unpaired');
  assert.ok(isRecord(wait.prepared));
  assert.deepEqual(wait.prepared.taskIds, [taskId], 'the admitted wait names exactly the handed-off task');
  assert.equal(wait.prepared.timeoutMs, LONG_WAIT_MS);
  assert.deepEqual(independent, [{ slowFinished: false, handoffPaired: true }], 'independent work runs after the handoff receipt is paired, while the task still runs');
  assert.equal(run.slow.entered, 1, 'the tool is dispatched once and handed off, never restarted');
  assert.equal(run.slow.finished, false, 'the handed-off work is still running');
  assert.equal(run.slow.signal?.aborted, false, 'the handed-off work runs under a stop signal nobody has raised');
  assert.equal(run.protocol.calls, 3, 'the question, the independent work and the wait are the only requests so far');
  await expectSuspended(run, 0);

  run.release();
  const result = await bounded(submission.wait(), 'turn completion');
  assert.deepEqual(run.protocol.failures, [], 'every model cue read the receipt it needed');
  assert.deepEqual(result, { status: 'completed', output: 'collected' });
  await bounded(run.session.whenIdle(), 'idle');

  assert.equal(run.protocol.requests.length, 4, 'the wait release costs exactly one further request');
  for (const request of run.protocol.requests) {
    assert.ok(request.payload.tools?.some(tool => tool.name === 'background_task') === true, 'the enabled channel keeps background_task on the model face');
  }
  const final = requestOf(run, 3);
  const handoff = receiptOf(final, SLOW);
  assert.equal(handoff.status, 'backgrounded');
  assert.equal(handoff.taskId, taskId, 'the task id is the original call ref');
  assert.deepEqual(receiptOf(final, LOOKUP), { key: 'report', found: true }, 'the independent work keeps its own result');
  assertCollected(receiptOf(final, WAIT), taskId);
  assert.equal(run.slow.entered, 1);
  assert.equal(run.slow.finished, true);
  assertWirePairedOnce(final);
  assertPairedOnce(run.session, ['slow', 'lookup', 'background_task']);
  const original = callFacts(run.session).find(fact => fact.name === 'slow');
  assert.equal(original?.status, 'backgrounded', 'the handoff is the original call\'s one terminal fact');
  assert.equal(original?.evidence, undefined, 'the result belongs to the collecting call, never to the handed-off call');
});

test('a wait timeout is a normal receipt that leaves the task running, and a later wait collects the same task', { timeout: TEST_TIMEOUT_MS }, async t => {
  const run = stage(t, [
    { toolCalls: [call(SLOW, 'slow', { label: 'report' })] },
    request => ({ toolCalls: [waitCall(TIMEOUT_WAIT, handedOffTask(request), SHORT_WAIT_MS)] }),
    request => ({ toolCalls: [waitCall(COLLECT_WAIT, handedOffTask(request))] }),
    { text: 'collected' },
  ]);
  const submission = await run.session.submit('question', 'run the slow job');

  // The gate is still closed: nothing but the wait's own deadline can release this wait.
  // That window is too short to observe the admission without racing the deadline,
  // so the receipt the next request reads is the fact under test.
  await until(run, 'the timed-out wait to pair', () => run.protocol.calls >= 3);
  assert.equal(run.protocol.calls, 3, 'the timed-out wait costs exactly one further request');
  const taskId = declaredCall(run.session, SLOW).callRef;
  const timedOut = receiptOf(requestOf(run, 2), TIMEOUT_WAIT);
  assert.equal(timedOut.reason, 'timeout');
  assert.deepEqual(targetsOf(timedOut), [{ taskId, status: 'running' }]);
  assert.equal(run.slow.signal?.aborted, false, 'the wait timeout does not stop the task');
  assert.equal(run.slow.finished, false, 'the task outlives the wait that timed out');
  assert.equal(run.slow.entered, 1);

  await until(run, 'the collecting wait', () => run.controls().length >= 2);
  assert.equal(control(run, 1).status, 'running', 'the second wait is admitted and still unpaired');
  assert.equal(run.protocol.calls, 3);
  await expectSuspended(run, 1);

  run.release();
  const result = await bounded(submission.wait(), 'turn completion');
  assert.deepEqual(run.protocol.failures, [], 'every model cue read the receipt it needed');
  assert.deepEqual(result, { status: 'completed', output: 'collected' });
  await bounded(run.session.whenIdle(), 'idle');

  assert.equal(run.protocol.requests.length, 4);
  const final = requestOf(run, 3);
  assert.equal(receiptOf(final, SLOW).taskId, taskId);
  assert.equal(receiptOf(final, TIMEOUT_WAIT).reason, 'timeout', 'the timed-out wait keeps its one receipt');
  assertCollected(receiptOf(final, COLLECT_WAIT), taskId);
  assert.equal(run.slow.entered, 1, 'the collected value comes from the one original execution');
  assert.equal(run.slow.finished, true);
  assertWirePairedOnce(final);
  assertPairedOnce(run.session, ['slow', 'background_task', 'background_task']);
});

test('an admitted steer releases the suspended wait with an explicit reason and its message, and the task can still be collected', { timeout: TEST_TIMEOUT_MS }, async t => {
  const run = stage(t, [
    { toolCalls: [call(SLOW, 'slow', { label: 'report' })] },
    request => ({ toolCalls: [waitCall(RELEASED_WAIT, handedOffTask(request))] }),
    request => ({ toolCalls: [waitCall(COLLECT_WAIT, handedOffTask(request))] }),
    { text: 'collected' },
  ]);
  const submission = await run.session.submit('question', 'run the slow job');

  await until(run, 'the wait', () => run.controls().length >= 1);
  assert.equal(control(run, 0).status, 'running', 'the wait is admitted and still unpaired');
  assert.equal(run.protocol.calls, 2);
  await expectSuspended(run, 0);

  const steer = await run.session.submit('steer', 'report the summary first', { mode: 'steer' });
  await until(run, 'the released wait to pair', () => run.protocol.calls >= 3);
  assert.equal(run.protocol.calls, 3, 'the released wait costs exactly one further request');
  const taskId = declaredCall(run.session, SLOW).callRef;
  const woken = requestOf(run, 2);
  const released = receiptOf(woken, RELEASED_WAIT);
  assert.equal(released.reason, 'message', 'the receipt says a message, not a terminal state or the deadline, released the wait');
  assert.deepEqual(targetsOf(released), [{ taskId, status: 'running' }]);
  assert.equal(run.slow.signal?.aborted, false, 'a released wait leaves the task alone');
  assert.equal(run.slow.finished, false);
  const tail = spoken(woken).slice(-2);
  assert.deepEqual(tail.map(message => message.role), ['tool', 'user'], 'the wait receipt is paired before the claimed message');
  assert.equal(tail[1]?.content, 'report the summary first', 'the next request carries the steer message');
  assert.deepEqual(spoken(woken).flatMap(message => message.role === 'user' ? [message.content] : []), ['run the slow job', 'report the summary first']);

  await until(run, 'the collecting wait', () => run.controls().length >= 2);
  assert.equal(control(run, 1).status, 'running', 'the second wait is admitted and still unpaired');
  await expectSuspended(run, 1);

  run.release();
  const result = await bounded(submission.wait(), 'turn completion');
  assert.deepEqual(run.protocol.failures, [], 'every model cue read the receipt it needed');
  assert.deepEqual(result, { status: 'completed', output: 'collected' });
  assert.deepEqual(await bounded(steer.wait(), 'steer completion'), { status: 'completed', output: 'collected' });
  await bounded(run.session.whenIdle(), 'idle');

  assert.equal(run.protocol.requests.length, 4);
  const final = requestOf(run, 3);
  assert.equal(receiptOf(final, SLOW).taskId, taskId);
  assert.equal(receiptOf(final, RELEASED_WAIT).reason, 'message');
  assertCollected(receiptOf(final, COLLECT_WAIT), taskId);
  assert.equal(run.slow.entered, 1);
  assert.equal(run.slow.finished, true);
  assertWirePairedOnce(final);
  assertPairedOnce(run.session, ['slow', 'background_task', 'background_task']);
  const steered = inputFact(run.session, 'steer');
  assert.equal(steered.delivery, 'claimed');
  assert.equal(steered.status, 'included');
  assert.equal(steered.turnId, inputFact(run.session, 'question').turnId, 'the steer joins the original turn');
  assert.equal([...run.session.journal.records.keys()].filter(id => id.startsWith('turn:')).length, 1);
});
