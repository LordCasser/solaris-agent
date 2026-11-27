/** Delegation children under the background-task experiment.

    A child of a background-enabled interactive channel offers `background_task`
    and shares the Session task table, but every task it hands over is closed out
    by its own turn: the `end` gate waits for the turn's tasks without a model
    request, a terminal the model has not seen causes one more round that claims
    it, the child cannot detach, and the child's persisted terminal — its own
    completion or the parent's cancel — is what asks still-running work to stop.
    Each scenario drives the public surface (`submit`/`wait`) through a routed
    protocol double with one real host tool, then reads the committed journal and
    the live task table. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolContext, ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};
/** How long one state is polled for before the scenario is a failure, never a hang. */
const LIMIT_MS = 10_000;
/** How long a held candidate is watched for a model request that must not be issued. */
const QUIET_WINDOW_MS = 300;

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

/** Provider call ids are unique across a test file: every lane step names a fresh one,
    so a receipt is addressed by the declaration that asked for it. */
let callSeq = 0;

/** One tool-call result event; each call is a (name, raw-arguments) pair. */
function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result',
    text: '',
    stop: 'tools',
    toolCalls: calls.map(([name, args]) => ({ id: `call_${++callSeq}`, name, arguments: args })),
  };
}

function endResult(answer: string): ModelEvent {
  return toolResult(['end', JSON.stringify({ answer })]);
}

function createCall(key: string): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target: 'probe', material: 'find it' })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return isRecord(value) ? value : undefined;
  } catch {
    return undefined;
  }
}

/** The newest child id from the caller's own committed create receipts. */
function createdId(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') found = parsed.conversationId;
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

function observeChild(): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [createdId(request)], wait: true })]);
}

function cancelChild(): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_cancel', JSON.stringify({ conversationId: createdId(request) })]);
}

function sendToChild(content: string): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_message', JSON.stringify({ mode: 'send', conversationId: createdId(request), content })]);
}

/** The task id of the newest handoff receipt one child round read. */
function handedOff(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed?.status === 'backgrounded' && typeof parsed.taskId === 'string') found = parsed.taskId;
  }
  assert.ok(found !== undefined, 'the child read no handoff receipt');
  return found;
}

function controlCall(action: 'wait' | 'detach', taskId: string): ModelEvent {
  return toolResult(['background_task', JSON.stringify(action === 'wait' ? { action, taskIds: [taskId] } : { action, taskId })]);
}

/** The outbound system note one frozen request appended last, when it has one. */
function taskNote(request: ModelRequest): string | undefined {
  const last = request.payload.messages.at(-1);
  return last?.role === 'system' ? last.content : undefined;
}

/** The receipt text paired with the newest declared call of one tool name in a request. */
function receiptText(request: ModelRequest, name: string): string {
  const declared = request.payload.messages.flatMap(message => message.role === 'assistant' ? message.toolCalls ?? [] : []).filter(call => call.name === name);
  const callId = declared.at(-1)?.id;
  assert.ok(callId !== undefined, `no ${name} call was declared`);
  const paired = request.payload.messages.flatMap(message => message.role === 'tool' && message.callId === callId ? [message.content] : []);
  assert.equal(paired.length, 1, `exactly one receipt is paired with the ${name} call ${callId}`);
  return paired[0] ?? '';
}

/** The JSON receipt paired with the newest declared call of one tool name in a request. */
function receiptOf(request: ModelRequest, name: string): Recorded {
  const parsed = safeParse(receiptText(request, name));
  assert.ok(parsed !== undefined, `the ${name} receipt is one JSON object`);
  return parsed;
}

/** One lane step: an optional gate before the yielded result. */
type Step = { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) };

/** One conversation's scripted stream lane; every step is consumed in order. */
class Lane {
  streams = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: Step[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]) {
    this.steps = steps.map(step => ('result' in step ? (step as Step) : { result: step as ModelEvent | ((request: ModelRequest) => ModelEvent) }));
  }

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    this.requests.push(request);
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Router implements ProviderProtocol {
  constructor(private readonly lanes: ReadonlyMap<string, ProviderProtocol>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** The slow host tool: its work ends when the test opens the gate, or stops as soon
    as the runtime aborts the admitted execution. */
class SlowWork {
  readonly gate = Promise.withResolvers<void>();
  /** Set the moment the admitted execution's own signal aborted. */
  aborted = false;

  tool(): ToolDefinition {
    const work = this;
    return defineTool({
      name: 'slow',
      description: 'A slow lookup that may be handed to the background.',
      parameters: { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] },
      replay: 'safe',
      background: { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000 },
      async execute(_args: unknown, context: ToolContext): Promise<{ summary: string }> {
        const stopped = new Promise<never>((_resolve, reject) => {
          context.signal?.addEventListener('abort', () => {
            work.aborted = true;
            reject(new Error('the background execution was stopped'));
          }, { once: true });
        });
        await Promise.race([work.gate.promise, stopped]);
        return { summary: 'ready' };
      },
    });
  }
}

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  private readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-background-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegation channel and open its session. */
  open(protocol: ProviderProtocol, slow: ToolDefinition, background?: { maxTasks: number }): Session {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 },
      tools: [slow.name],
      delegation: DELEGATION,
      ...(background === undefined ? {} : { background }),
    });
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: [slow],
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL });
  }

  /** The latest record values under one journal id prefix. */
  records(session: Session, prefix: string): Map<string, Recorded> {
    const latest = new Map<string, Recorded>();
    const text = readFileSync(join(this.dataDir, CHANNEL, `${session.sessionId}.jsonl`), 'utf8');
    for (const row of text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine)) {
      for (const change of row.changes) {
        if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
      }
    }
    return latest;
  }
}

async function until(label: string, ready: () => boolean): Promise<void> {
  const deadline = Date.now() + LIMIT_MS;
  while (!ready()) {
    if (Date.now() >= deadline) throw new Error(`${label} was not reached within ${LIMIT_MS} ms`);
    await delay(5);
  }
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error(`the input did not settle within ${LIMIT_MS} ms`)), LIMIT_MS);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

/** The single child record of one session. */
function onlyChild(space: Workspace, session: Session): Recorded {
  const records = [...space.records(session, 'conversation:child:').values()];
  assert.equal(records.length, 1, 'exactly one child was created');
  return records[0] as Recorded;
}

/** The live task table's published entries that belong to a child, in start order. */
function childTasks(session: Session): Recorded[] {
  const table = session.background;
  assert.ok(table !== null, 'the session runs the background experiment');
  return table.list().filter(view => view.origin.conversationKey !== 'conversation') as unknown as Recorded[];
}

/** Whether the child's `end` call is paired as a succeeded receipt. */
function endPaired(space: Workspace, session: Session): boolean {
  return [...space.records(session, 'call:').values()].some(call => call.name === 'end' && call.status === 'succeeded');
}

/** The child's committed `end` receipts, newest last. */
function endReceipts(space: Workspace, session: Session): Recorded[] {
  return [...space.records(session, 'message:').values()].filter(message => message.role === 'tool' && message.name === 'end');
}

/** Wait until the child handed its slow call off and its `end` candidate is held by the gate. */
async function heldCandidate(space: Workspace, session: Session, childLane: Lane): Promise<string> {
  await until('the held candidate', () => childLane.streams === 2 && endPaired(space, session)
    && childTasks(session).length === 1 && childTasks(session)[0]?.status === 'running');
  return handedOff(childLane.requests[1] as ModelRequest);
}

test('a background-enabled child offers background_task; a channel without the declaration does not', async t => {
  const enabledSpace = new Workspace(t);
  const enabledChild = new Lane([endResult('ok')]);
  const enabled = enabledSpace.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall('a'), observeChild(), textResult('done')])], [CHILD_MARKER, enabledChild]])), new SlowWork().tool(), { maxTasks: 4 });
  assert.deepEqual(await bounded((await enabled.submit('r1', 'go')).wait()), { status: 'completed', output: 'done' });
  const child = [...enabled.delegation!.children.values()][0];
  assert.ok(child !== undefined && enabledChild.requests[0] !== undefined);
  assert.equal(child.definitions.get('background_task')?.system, 'background-task', 'the child face carries the control tool');
  assert.ok((enabledChild.requests[0].payload.tools ?? []).some(tool => tool.name === 'background_task'), 'the child model sees the control tool');
  assert.equal(onlyChild(enabledSpace, enabled).status, 'completed');

  const plainSpace = new Workspace(t);
  const plainChild = new Lane([endResult('ok')]);
  const plain = plainSpace.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall('a'), observeChild(), textResult('done')])], [CHILD_MARKER, plainChild]])), new SlowWork().tool());
  assert.deepEqual(await bounded((await plain.submit('r1', 'go')).wait()), { status: 'completed', output: 'done' });
  const plainRecord = [...plain.delegation!.children.values()][0];
  assert.ok(plainRecord !== undefined && plainChild.requests[0] !== undefined);
  assert.equal(plainRecord.definitions.has('background_task'), false, 'no declaration, no control tool');
  assert.equal((plainChild.requests[0].payload.tools ?? []).some(tool => tool.name === 'background_task'), false);
  assert.equal(plain.background, null);
  assert.equal(taskNote(plainChild.requests[0]), undefined, 'a closed experiment freezes no task note');
});

test('the child end gate holds the candidate without sampling until its own task ends, then one more round claims the result', async t => {
  const space = new Workspace(t);
  const work = new SlowWork();
  const childLane = new Lane([
    toolResult(['slow', '{"key":"k"}']),
    endResult('early'),
    request => controlCall('wait', handedOff(request)),
    endResult('final'),
  ]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall('a'), observeChild(), textResult('done')])], [CHILD_MARKER, childLane]])), work.tool(), { maxTasks: 4 });
  const submission = await session.submit('r1', 'go');
  const taskId = await heldCandidate(space, session, childLane);
  // The round that proposed the candidate froze the running task as one outbound note.
  const held = taskNote(childLane.requests[1] as ModelRequest) ?? '';
  assert.ok(held.includes(taskId) && held.includes('running'), `the held round lists the running task: ${held}`);
  await delay(QUIET_WINDOW_MS);
  assert.equal(childLane.streams, 2, 'no model request while the gate waits for the turn task');
  assert.equal(childTasks(session)[0]?.status, 'running');
  work.gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  // One more round: its frozen note points at the terminal the model has not seen.
  assert.equal(childLane.streams, 4, 'exactly the claiming round and the final end follow the held candidate');
  const note = taskNote(childLane.requests[2] as ModelRequest) ?? '';
  assert.ok(note.includes(taskId) && note.includes('completed'), `the claiming round lists the completed task: ${note}`);
  const wait = receiptOf(childLane.requests[3] as ModelRequest, 'background_task');
  assert.equal(wait.reason, 'terminal');
  const items = wait.items as Recorded[];
  assert.deepEqual(items.map(item => [item.taskId, item.status]), [[taskId, 'completed']]);
  assert.equal(isRecord(wait.result) && wait.result.state, 'available', 'the single-target wait carries the result');
  const child = onlyChild(space, session);
  assert.deepEqual([child.status, child.candidate], ['completed', { answer: 'final' }]);
  // The held candidate stays paired as the receipt it was; the final end is the one that closed.
  const ends = endReceipts(space, session);
  assert.deepEqual(ends.map(receipt => [receipt.content, receipt.isError]), [['{"answer":"early"}', false], ['{"answer":"final"}', false]]);
  await until('the turn task is recycled', () => childTasks(session).length === 0);
});

test('a parent cancel of a child holding a candidate stops the admitted work through its own signal', async t => {
  const space = new Workspace(t);
  const work = new SlowWork();
  const childLane = new Lane([toolResult(['slow', '{"key":"k"}']), endResult('early')]);
  const handedOff = Promise.withResolvers<void>();
  const parentLane = new Lane([createCall('a'), { gate: handedOff.promise, result: cancelChild() }, textResult('done')]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, parentLane], [CHILD_MARKER, childLane]])), work.tool(), { maxTasks: 4 });
  const submission = await session.submit('r1', 'go');
  await heldCandidate(space, session, childLane);
  handedOff.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  await until('the work stopped', () => work.aborted);
  const child = onlyChild(space, session);
  assert.deepEqual([child.status, child.code, child.candidate], ['cancelled', 'cancelled', undefined]);
  await until('the cancelled turn task is dropped', () => childTasks(session).length === 0);
  assert.equal(childLane.streams, 2, 'a cancelled child never samples again');
  assert.deepEqual(endReceipts(space, session).map(receipt => [receipt.content, receipt.isError]), [['{"answer":"early"}', false]]);
  assert.equal(parentLane.streams, 3);
});

test('a child cannot detach its task: the control call is refused and the task stays with its turn', async t => {
  const space = new Workspace(t);
  const work = new SlowWork();
  const childLane = new Lane([
    toolResult(['slow', '{"key":"k"}']),
    request => controlCall('detach', handedOff(request)),
    endResult('early'),
    request => controlCall('wait', handedOff(request)),
    endResult('final'),
  ]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, new Lane([createCall('a'), observeChild(), textResult('done')])], [CHILD_MARKER, childLane]])), work.tool(), { maxTasks: 4 });
  const submission = await session.submit('r1', 'go');
  await until('the held candidate', () => childLane.streams === 3 && endPaired(space, session));
  assert.match(receiptText(childLane.requests[2] as ModelRequest, 'background_task'), /^background-detach-not-allowed/);
  assert.deepEqual([childTasks(session)[0]?.status, childTasks(session)[0]?.retention], ['running', 'turn']);
  work.gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(childLane.streams, 5);
  assert.equal(receiptOf(childLane.requests[4] as ModelRequest, 'background_task').reason, 'terminal');
  assert.deepEqual([onlyChild(space, session).status, (onlyChild(space, session).candidate as Recorded).answer], ['completed', 'final']);
});

test('mail the child can claim releases its suspended background wait as a message', async t => {
  const space = new Workspace(t);
  const work = new SlowWork();
  const childLane = new Lane([
    toolResult(['slow', '{"key":"k"}']),
    request => controlCall('wait', handedOff(request)),
    request => controlCall('wait', handedOff(request)),
    endResult('final'),
  ]);
  const suspended = Promise.withResolvers<void>();
  const parentLane = new Lane([createCall('a'), { gate: suspended.promise, result: sendToChild('ping the child') }, observeChild(), textResult('done')]);
  const session = space.open(new Router(new Map([[PARENT_MARKER, parentLane], [CHILD_MARKER, childLane]])), work.tool(), { maxTasks: 4 });
  const submission = await session.submit('r1', 'go');
  // The child's wait is admitted and parked while its task is still running.
  await until('the suspended wait', () => childLane.streams === 2
    && [...space.records(session, 'call:').values()].some(call => call.name === 'background_task' && call.status === 'running'));
  await delay(QUIET_WINDOW_MS);
  assert.equal(childLane.streams, 2, 'a suspended wait issues no model request');
  suspended.resolve();
  // The released wait and the message it was released for reach the next round together.
  await until('the released round', () => childLane.streams === 3);
  const released = receiptOf(childLane.requests[2] as ModelRequest, 'background_task');
  assert.equal(released.reason, 'message');
  assert.equal((released.items as Recorded[])[0]?.status, 'running', 'the release delivered a message, not a terminal');
  assert.ok(childLane.requests[2]!.payload.messages.some(message => message.role === 'user' && message.content.includes('ping the child')), 'the claimed message entered the child context');
  work.gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(childLane.streams, 4);
  assert.equal(receiptOf(childLane.requests[3] as ModelRequest, 'background_task').reason, 'terminal');
  assert.deepEqual([onlyChild(space, session).status, (onlyChild(space, session).candidate as Recorded).answer], ['completed', 'final']);
});
