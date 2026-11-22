/** A locally closed carrier and the messages its completion gate already accepted.

    Three positions of one contract, driven through the public session surface
    and read back from the committed journal:

    - A child ``conversation_cancel`` closed (its admitting input still running)
      can still receive the round it had already sampled. That result belongs to
      a conversation that is no longer working: nothing dispatches, no host
      ``execute`` is asked, no candidate is published and the terminal is not
      rewritten. Its declared calls still enter the history so they pair — each
      closes as ``not-executed`` with the child's own cause and exactly one
      receipt. A plain late answer has no such declaration: it is dropped, and
      only calls an earlier batch left open would close.

    - A child or investigation end that is deferred for a deliverable internal
      message keeps that message. The staged end receipt must land at the
      conversation's current count: the investigation claims the message first
      and appends the retained receipt after it; the child's end receipt is
      already committed before its gate claims the message. Either way every
      index is used once and the count only moves forward.

    - The completion gate's source check reenters the host. A stop or deadline
      saved inside that callback, or a message accepted by it, wins over the old
      candidate: the carrier reads its own terminal, the admitting input, the
      closing state and the deadline again after the callback and never commits
      ``completed`` from facts that moved.

    Baseline: python/tests/test_local_cancel_late_tool.py,
    python/tests/test_child_deferred_message.py,
    python/tests/test_investigation_deferred_message.py and the callback
    recheck cases of python/tests/test_completion_material_auth.py. Protocol
    doubles and lanes follow the delegation fixtures; every scenario drives the
    public entry and reads the journal. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { WorkflowContext } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { closeSubtree } from '../src/core/conversation/delegation/child.js';
import { useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CHAT = 'chat';
const FLOW = 'flow';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DEEP_MARKER = 'Dig one level deeper.';
const AUDIT_MARKER = 'Audit the second path.';
const INVESTIGATION_MARKER = 'Investigate one path.';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;
const INTERNAL = 'Internal message from conversation';
const ERROR_FEEDBACK = 'call the end tool';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const WRITE_SCHEMA = { type: 'object', properties: { mark: { type: 'string' } } };

/** Two child targets plus an audit sibling; generation 2 allows a grandchild. */
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: {
    probe: { model: 'prov/text', instructions: CHILD_MARKER, tools: ['write', 'query'], end: END_SCHEMA },
    deep: { model: 'prov/text', instructions: DEEP_MARKER, tools: ['query'], end: END_SCHEMA },
    audit: { model: 'prov/text', instructions: AUDIT_MARKER, tools: [], end: END_SCHEMA },
  },
};

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };
type Gate = { readonly promise: Promise<void>; resolve(): void };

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

/** One scripted end candidate. */
function endResult(answer = 'ok'): ModelEvent {
  return toolResult(['end', JSON.stringify({ answer })]);
}

/** One conversation_create call with its stable key, target and material. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** One batch creating a and b in the same parent turn. */
function createPair(): ModelEvent {
  return toolResult(
    ['conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'probe' })],
    ['conversation_create', JSON.stringify({ key: 'b', target: 'audit', material: 'audit' })],
  );
}

/** One scripted create of a grandchild under the deep target. */
function createDeep(key: string): ModelEvent {
  return createCall(key, 'deep', 'dig');
}

/** One scripted call of the ordinary source-carrying tool. */
function queryCall(): ModelEvent {
  return toolResult(['query', '{}']);
}

/** A scripted send from a child conversation to its own parent. */
function sendToParent(content: string): (request: ModelRequest) => ModelEvent {
  return request => {
    const match = PARENT_ID.exec(request.payload.messages[0]?.content ?? '');
    assert.ok(match !== null, 'the child prefix must name its parent');
    return toolResult(['conversation_message', JSON.stringify({ mode: 'send', conversationId: match[1], content })]);
  };
}

/** Every conversation id the caller's own committed create receipts carry. */
function createdIds(request: ModelRequest): string[] {
  const found: string[] = [];
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') found.push(parsed.conversationId);
  }
  assert.ok(found.length > 0, 'no create receipt in the caller history');
  return found;
}

/** A scripted cancel of the caller's n-th created child. */
function cancelCreated(index: number): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_cancel', JSON.stringify({ conversationId: createdIds(request)[index] })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? (value as Recorded) : undefined;
  } catch {
    return undefined;
  }
}

/** One lane step: an optional gate before the yielded result. */
type Step = { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) };

/** One conversation's scripted stream lane; every step is consumed in order. */
class Lane {
  streams = 0;
  private readonly steps: Step[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]) {
    this.steps = steps.map(step => ('result' in step ? (step as Step) : { result: step as ModelEvent }));
  }

  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request, signal);
  }
}

async function *play(step: Step, request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await gateOpen(step.gate, signal);
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

/** Await one lane's hold, ending with the dispatch when its owner is stopped. */
async function gateOpen(gate: Promise<void>, signal: AbortSignal): Promise<void> {
  if (signal.aborted) throw new Error('aborted');
  const stopped = Promise.withResolvers<void>();
  signal.addEventListener('abort', () => stopped.resolve(), { once: true });
  await Promise.race([gate, stopped.promise]);
  if (signal.aborted) throw new Error('aborted');
}

/** Protocol double routing each dispatch by its system prompt. */
class Routed implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const prompt = request.payload.messages[0]?.content ?? '';
    for (const [marker, lane] of this.lanes) {
      if (prompt.includes(marker)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation prompt: ${prompt.slice(0, 40)}`);
  }
}

/** The host's current authority, with one armed read hook. */
class Authority {
  readonly seen: Access[] = [];
  private readonly denied = new Set<string>();
  private hook: (() => boolean | null) | undefined;

  call: Authorize = access => {
    this.seen.push(access);
    if (access.action !== 'read' || access.tool !== undefined) return true;
    const sources = access.sources ?? [];
    if (sources.length === 0) return true;
    if (this.hook !== undefined && sources.includes('doc:a')) {
      const hook = this.hook;
      this.hook = undefined;
      return hook();
    }
    if (sources.some(source => this.denied.has(source))) return false;
    return true;
  };

  /** Run one callback inside the next material read of doc:a. */
  arm(hook: () => boolean | null): void {
    this.hook = hook;
  }

  deny(...sources: string[]): void {
    for (const source of sources) this.denied.add(source);
  }

  /** Every tool name the host was asked to authorize for execution. */
  executeNames(): string[] {
    return this.seen.filter(access => access.action === 'execute' && access.tool !== undefined).map(access => access.tool?.name ?? '');
  }
}

/** One plain read tool whose material comes from a single source. */
function queryTool(): ToolDefinition {
  return defineTool({
    name: 'query',
    description: 'Look one record up',
    parameters: { type: 'object' },
    execute: () => ({ found: 'the record' }),
    sources: ['doc:a'],
  });
}

/** One writable tool that records every dispatch the model's batch reaches. */
function writeTool(executed: { count: number }): ToolDefinition {
  return defineTool({
    name: 'write',
    description: 'Write one value.',
    parameters: WRITE_SCHEMA,
    execute: () => { executed.count += 1; return { written: true }; },
  });
}

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];
  private readonly restoreClock: (() => void)[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-cancel-deferred-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      for (const restore of this.restoreClock.reverse()) restore();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Open one interactive session over the delegating channel. */
  chat(protocol: ProviderProtocol, authority: Authorize, executed: { count: number }, limits?: { timeoutMs?: number; maxModelCalls?: number }): Session {
    const channel = defineInteractiveChannel({
      name: CHAT,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 },
      tools: ['write', 'query'],
      delegation: DELEGATION,
      ...(limits === undefined ? {} : { limits }),
      ...(limits?.maxModelCalls === undefined ? {} : { configuration: { limits: { maxModelCalls: { min: 1, max: limits.maxModelCalls } } } }),
    });
    return this.session(protocol, authority, [channel], [writeTool(executed), queryTool()]);
  }

  /** Open one workflow session whose advance runs one investigation. */
  flow(protocol: ProviderProtocol, authority: Authorize, advance: (progress: unknown, ctx: WorkflowContext) => Promise<void>): Session {
    const channel = defineWorkflowChannel({
      name: FLOW,
      version: '1',
      initial: (content: string) => JSON.parse(content) as unknown,
      advance,
      execute: {
        configurations: {
          probe: { model: 'prov/text', instructions: INVESTIGATION_MARKER, tools: ['query'], end: END_SCHEMA },
        },
      },
      delegation: DELEGATION,
    });
    return this.session(protocol, authority, [channel], [writeTool({ count: 0 }), queryTool()], 'flow');
  }

  /** Install one settable clock for the deadline cases. */
  clock(start = '2026-01-01T10:00:00.000Z'): { advance(milliseconds: number): void } {
    let at = Date.parse(start);
    const previous = useClock({ now: () => new Date(at).toISOString(), callLater: () => ({ cancel: () => undefined }) });
    this.restoreClock.push(() => useClock(previous));
    return { advance: milliseconds => { at += milliseconds; } };
  }

  private session(protocol: ProviderProtocol, authority: Authorize, channels: readonly Channel[], tools: readonly ToolDefinition[], channel = CHAT): Session {
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels,
      providers: [PROVIDER],
      authorize: authority,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: tools,
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel, sessionId: randomUUID(), principal: PRINCIPAL });
  }

  /** The committed journal rows of one session. */
  journal(session: Session): JournalLine[] {
    const text = readFileSync(session.journal.path, 'utf8');
    return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  }

  /** The latest record values under one journal id prefix. */
  records(session: Session, prefix: string): Map<string, Recorded> {
    const latest = new Map<string, Recorded>();
    for (const row of this.journal(session)) {
      for (const change of row.changes) {
        if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
      }
    }
    return latest;
  }

  /** The seq of the one row committing a matching change. */
  seqOf(session: Session, match: (change: { id: string; value: Recorded }) => boolean): number {
    const rows = this.journal(session).filter(row => row.changes.some(change => match(change)));
    assert.equal(rows.length, 1, 'exactly one committed batch must hold this change');
    return rows[0]!.seq;
  }
}

/** One committed conversation message, narrowed to the fields these tests read. */
type CommittedMessage = { index: number; role: string; content: string; name?: string; callRef?: string; sources?: readonly string[] };

/** One conversation's committed messages, in physical order. */
function conversationMessages(records: ReadonlyMap<string, unknown>, conversationId: unknown): CommittedMessage[] {
  const prefix = `message:${String(conversationId)}:`;
  return [...records]
    .filter(([id]) => id.startsWith(prefix))
    .map(([, value]) => value as CommittedMessage)
    .sort((left, right) => left.index - right.index);
}

/** The internal messages one conversation consumed, in physical order. */
function internalMessages(records: ReadonlyMap<string, unknown>, conversationId: unknown): CommittedMessage[] {
  return conversationMessages(records, conversationId).filter(message => message.role === 'user' && message.content.includes(INTERNAL));
}

/** The main conversation's committed messages, in physical order. */
function mainMessages(records: ReadonlyMap<string, unknown>): CommittedMessage[] {
  return [...records]
    .filter(([id]) => /^message:\d+$/.test(id))
    .map(([, value]) => value as CommittedMessage)
    .sort((left, right) => left.index - right.index);
}

/** The internal messages the main conversation consumed. */
function mainInternal(records: ReadonlyMap<string, unknown>): CommittedMessage[] {
  return mainMessages(records).filter(message => message.role === 'user' && message.content.includes(INTERNAL));
}

/** The delivered tool receipts of one conversation naming one tool. */
function receipts(records: ReadonlyMap<string, unknown>, conversationId: unknown, name: string): CommittedMessage[] {
  return conversationMessages(records, conversationId).filter(message => message.role === 'tool' && message.name === name);
}

/** The inbox delivery states, in message-id order. */
function deliveries(records: ReadonlyMap<string, unknown>): string[] {
  return [...records.values()]
    .filter((value): value is Recorded => isFact(value) && typeof value.delivery === 'string')
    .sort((left, right) => String(left.messageId).localeCompare(String(right.messageId)))
    .map(value => String(value.delivery));
}

/** The committed record shape these readers narrow. */
function isFact(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** One child record by its delegation key, from the committed records. */
function childRecord(records: ReadonlyMap<string, unknown>, key: string): Recorded {
  for (const [id, value] of records) {
    if (id.startsWith('conversation:child:') && isFact(value) && value.delegationKey === key) return value;
  }
  throw new Error(`child not created: ${key}`);
}

/** One child carrier by its delegation key. */
function childCarrier(session: Session, key: string) {
  const delegation = session.delegation;
  assert.ok(delegation !== null, 'the session must declare delegation');
  for (const child of delegation.children.values()) {
    if (child.record.delegationKey === key) return child;
  }
  throw new Error(`child not created: ${key}`);
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

/** Bound one await so a missing wakeup fails the test instead of hanging it. */
async function bounded<T>(promise: Promise<T>, timeoutMs = 5000): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), timeoutMs); })]);
  } finally {
    clearTimeout(timer);
  }
}

/** Assert every physical index of one conversation is present exactly once. */
function assertContiguous(history: readonly CommittedMessage[]): void {
  assert.deepEqual(history.map(message => message.index), history.map((_message, at) => at));
}

test('a child and a claimed parent continuation spend the same final logical model slot', async t => {
  const childRelease = Promise.withResolvers<void>();
  const parentRelease = Promise.withResolvers<void>();
  t.after(() => { childRelease.resolve(); parentRelease.resolve(); });
  const parent = new Lane([createCall('probe'), { gate: parentRelease.promise, result: textResult('stale') }, textResult('wait for child')]);
  const child = new Lane([{ gate: childRelease.promise, result: queryCall() }]);
  const protocol = new Routed(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const space = new Workspace(t);
  const session = space.chat(protocol, () => true, { count: 0 }, { maxModelCalls: 4 });
  const original = await session.submit('root', 'investigate');
  await until(() => parent.streams === 2 && child.streams === 1);
  const fix = await session.submit('fix', 'correct', { mode: 'interrupt', turnId: session.findInput('root')!.turnId });
  await until(() => parent.streams === 3);
  assert.equal(session.findInput('fix')!.delivery, 'included');
  assert.equal(childRecord(session.journal.records, 'probe').status, 'working');
  childRelease.resolve();
  const outcome = await bounded(original.wait());
  assert.equal(outcome.status, 'failed');
  assert.equal(outcome.code, 'model-call-limit');
  assert.deepEqual(await fix.wait(), outcome);
  assert.equal(child.streams, 1);
  assert.equal(space.records(session, 'request:').size, 4);
  assert.equal(session.findInput('fix')!.delivery, 'included');
});

test('a tighter root selection exhausts the shared quota before interrupt claim', async t => {
  const release = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  const parent = new Lane([{ gate: release.promise, result: textResult('stale') }]);
  const space = new Workspace(t);
  const session = space.chat(new Routed(new Map([[PARENT_MARKER, parent]])), () => true, { count: 0 }, { maxModelCalls: 2 });
  session.configure({ limits: { maxModelCalls: 1 } }, { branchId: session.safePoints().branch!.branchId });
  const original = await session.submit('root', 'question');
  await until(() => parent.streams === 1);
  const fix = await session.submit('fix', 'correct', { mode: 'interrupt', turnId: session.findInput('root')!.turnId });
  assert.deepEqual(await bounded(fix.wait()), { status: 'discarded', code: 'model-call-limit' });
  assert.equal((await original.wait()).status, 'failed');
  const terminal = space.journal(session).find(row => row.changes.some(c => c.id === 'input:fix' && c.value.status === 'discarded'))!;
  assert.ok(terminal.changes.some(c => c.id.startsWith('turn:') && c.value.code === 'model-call-limit'));
  assert.equal(space.records(session, 'request:').size, 1);
});

// ---------------------------------------------------------------------------
// A locally cancelled child and the round it had already sampled
// ---------------------------------------------------------------------------

/** One cancelled child A beside a live sibling B; A's late result is gated. */
async function cancelledWithSibling(space: Workspace, late: ModelEvent): Promise<{
  session: Session;
  submission: Awaited<ReturnType<Session['submit']>>;
  authority: Authority;
  executed: { count: number };
  writesAuthorized: number;
  lateGate: Gate;
  auditGate: Gate;
  cancelGate: Gate;
}> {
  const lateGate = Promise.withResolvers<void>();
  const auditGate = Promise.withResolvers<void>();
  const cancelGate = Promise.withResolvers<void>();
  const authority = new Authority();
  const executed = { count: 0 };
  const parent = new Lane([
    createPair(),
    { gate: cancelGate.promise, result: cancelCreated(0) },
    textResult('done'),
  ]);
  // 子项的首轮结果被门控在途中:取消落在它已经采样的这一轮之前。
  const probe = new Lane([{ gate: lateGate.promise, result: late }]);
  const audit = new Lane([{ gate: auditGate.promise, result: endResult('b') }]);
  const protocol = new Routed(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, probe], [AUDIT_MARKER, audit]]));
  const session = space.chat(protocol, authority.call, executed);
  const submission = await session.submit('r1', 'go');
  await until(() => probe.streams >= 1 && audit.streams >= 1 && createdChildCount(session) === 2);
  cancelGate.resolve();
  await until(() => childCarrier(session, 'a').record.status === 'cancelled');
  // The birth face asks execute once per declared target tool; the late batch must add none.
  const writesAuthorized = authority.executeNames().filter(name => name === 'write').length;
  return { session, submission, authority, executed, writesAuthorized, lateGate, auditGate, cancelGate };
}

/** How many live carriers the tree holds. */
function createdChildCount(session: Session): number {
  return session.delegation?.children.size ?? 0;
}

test('a late tool call on a locally cancelled child never executes', async t => {
  const space = new Workspace(t);
  const { session, submission, authority, executed, writesAuthorized, lateGate, auditGate } = await cancelledWithSibling(
    space, toolResult(['write', JSON.stringify({ mark: 'late' })]));
  const child = childCarrier(session, 'a');
  const cancelled = { ...child.record };
  lateGate.resolve();
  await bounded(child.drive ?? Promise.resolve());
  auditGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 零外部动作:迟到的 write 没有到达宿主,也没有再向宿主申请 execute
  assert.equal(executed.count, 0);
  assert.equal(authority.executeNames().filter(name => name === 'write').length, writesAuthorized);
  // 声明先入史,调用按 child 自己的原因闭合为 not-executed,恰一条回执
  const calls = [...space.records(session, 'call:').values()]
    .filter(call => call.turnId === cancelled.turnId && call.name === 'write');
  assert.equal(calls.length, 1, 'the late call gets exactly one record');
  assert.deepEqual([calls[0]!.status, (calls[0]!.error as Recorded).code], ['not-executed', 'cancelled']);
  assert.equal(receipts(space.records(session, 'message:'), cancelled.conversationId, 'write').length, 1, 'exactly one receipt');
  // 终态不变:A 仍是取消批写下的那一份,没有第二版、没有候选
  const record = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual([record.status, record.code, record.candidate], [cancelled.status, cancelled.code, cancelled.candidate]);
  assert.equal(record.candidate, undefined);
  // 兄弟与父级照常推进
  const sibling = childRecord(space.records(session, 'conversation:child:'), 'b');
  assert.deepEqual([sibling.status, sibling.candidate], ['completed', { answer: 'b' }]);
});

test('a late end on a locally cancelled child publishes no candidate', async t => {
  const space = new Workspace(t);
  const { session, submission, authority, lateGate, auditGate } = await cancelledWithSibling(
    space, endResult('late'));
  const child = childCarrier(session, 'a');
  const cancelled = { ...child.record };
  lateGate.resolve();
  await bounded(child.drive ?? Promise.resolve());
  // 兄弟的 end 还没采样:此刻唯一的 end 授权来自迟到批次,必须为零
  assert.deepEqual(authority.executeNames().filter(name => name === 'end'), []);
  auditGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 迟到的 end 不发布候选、不改写终态,只留下自己的闭合回执
  const record = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual([record.status, record.code, record.candidate], [cancelled.status, cancelled.code, cancelled.candidate]);
  assert.equal(record.candidate, undefined);
  const calls = [...space.records(session, 'call:').values()]
    .filter(call => call.turnId === cancelled.turnId && call.name === 'end');
  assert.equal(calls.length, 1, 'the late end gets exactly one record');
  assert.deepEqual([calls[0]!.status, (calls[0]!.error as Recorded).code], ['not-executed', 'cancelled']);
  assert.equal(receipts(space.records(session, 'message:'), cancelled.conversationId, 'end').length, 1);
});

test('a late plain answer on a locally cancelled child is dropped', async t => {
  const space = new Workspace(t);
  const { session, submission, lateGate, auditGate } = await cancelledWithSibling(space, textResult('late answer'));
  const child = childCarrier(session, 'a');
  const cancelled = { ...child.record };
  const before = conversationMessages(space.records(session, 'message:'), cancelled.conversationId).length;
  lateGate.resolve();
  await bounded(child.drive ?? Promise.resolve());
  auditGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 纯文本没有完成动作可保留:它不进入已关闭 child 的历史,也不追加纠正消息
  const history = conversationMessages(space.records(session, 'message:'), cancelled.conversationId);
  assert.equal(history.length, before, 'the late answer commits no message');
  assert.equal(history.some(message => message.content === 'late answer'), false);
  assert.equal(history.some(message => message.role === 'user' && message.content.includes(ERROR_FEEDBACK)), false);
  const record = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual([record.status, record.code, record.candidate], [cancelled.status, cancelled.code, cancelled.candidate]);
});

// ---------------------------------------------------------------------------
// A deferred end keeps the message its completion gate claimed
// ---------------------------------------------------------------------------

test('a deferred child end keeps the message it claimed', async t => {
  const space = new Workspace(t);
  const endGate = Promise.withResolvers<void>();
  const authority = new Authority();
  const parent = new Lane([createCall('a'), textResult('done')]);
  const child = new Lane([createDeep('g'), { gate: endGate.promise, result: endResult('ok') }, endResult('ok')]);
  const grandchild = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, grandchild]]));
  const session = space.chat(protocol, authority.call, { count: 0 });
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  const record = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['pending']);
  assert.deepEqual(internalMessages(space.records(session, 'message:'), record.conversationId), []);
  endGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 消费的消息与推迟的 end 回执都在 child 历史里,index 连续且不冲突
  const history = conversationMessages(space.records(session, 'message:'), record.conversationId);
  assertContiguous(history);
  const internal = internalMessages(space.records(session, 'message:'), record.conversationId);
  assert.equal(internal.length, 1, 'the claimed message is not lost');
  assert.deepEqual(internal[0]!.sources, ['doc:a']);
  // 两个 end 声明各配恰一条回执
  const endReceipts = receipts(space.records(session, 'message:'), record.conversationId, 'end');
  assert.equal(endReceipts.length, 2);
  const declared = history.filter(message => message.role === 'assistant').flatMap(message => (message as unknown as { toolCalls?: { callRef: string; name: string }[] }).toolCalls ?? [])
    .filter(call => call.name === 'end').map(call => call.callRef).sort();
  assert.deepEqual(declared, endReceipts.map(receipt => receipt.callRef).sort());
  // 每格 message id 只写一次:推迟的回执没有覆盖 consume 已提交的那一格
  const prefix = `message:${record.conversationId}:`;
  const ids = space.journal(session).flatMap(row => row.changes).filter(change => change.id.startsWith(prefix)).map(change => change.id);
  assert.equal(new Set(ids).size, ids.length, 'no message index is rewritten');
  assert.equal(ids.length, history.length);
  // 下一轮带着已消费消息与推迟回执正常完成
  const finished = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual([finished.status, finished.candidate], ['completed', { answer: 'ok' }]);
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['consumed']);
  assert.equal(child.streams, 3);
});

test('a deferred investigation end keeps the message it claimed', async t => {
  const space = new Workspace(t);
  const endGate = Promise.withResolvers<void>();
  const authority = new Authority();
  const investigation = new Lane([createDeep('g'), { gate: endGate.promise, result: endResult('ok') }, endResult('ok')]);
  const child = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[INVESTIGATION_MARKER, investigation], [DEEP_MARKER, child]]));
  const session = space.flow(protocol, authority.call, async (_progress, ctx) => {
    ctx.finish(await ctx.investigate('K1', 'probe', 'material'));
  });
  const submission = await session.submit('r1', '{}');
  await until(() => space.records(session, 'inbox:').size === 1);
  const record = [...space.records(session, 'conversation:investigation:').values()][0];
  assert.ok(record !== undefined, 'the investigation record must be committed');
  endGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'ok' } });

  // 消费的消息与推迟的 end 回执都在调查历史里,index 连续且不冲突
  const history = conversationMessages(space.records(session, 'message:'), record.conversationId);
  assertContiguous(history);
  const internal = internalMessages(space.records(session, 'message:'), record.conversationId);
  assert.equal(internal.length, 1, 'the claimed message is not lost');
  assert.deepEqual(internal[0]!.sources, ['doc:a']);
  const endReceipts = receipts(space.records(session, 'message:'), record.conversationId, 'end');
  assert.equal(endReceipts.length, 2);
  // 推迟的回执在 claim 之后按当前 count 重排,不覆盖已消费的内部消息
  const firstEnd = endReceipts[0]!;
  const claimSeq = space.seqOf(session, change => change.id.startsWith('inbox:') && change.value.delivery === 'consumed');
  const retainedSeq = space.seqOf(session, change => change.id === `call:${firstEnd.callRef}` && change.value.status === 'succeeded');
  assert.ok(retainedSeq > claimSeq, 'the retained receipt commits after the claim');
  assert.ok(firstEnd.index > internal[0]!.index, 'the retained receipt lands after the claimed message');
  const declaration = history.find(message => message.role === 'assistant'
    && ((message as unknown as { toolCalls?: { callRef: string }[] }).toolCalls ?? []).some(call => call.callRef === firstEnd.callRef));
  assert.ok(declaration !== undefined);
  assert.equal(firstEnd.index, declaration.index + 1);
  const prefix = `message:${record.conversationId}:`;
  const ids = space.journal(session).flatMap(row => row.changes).filter(change => change.id.startsWith(prefix)).map(change => change.id);
  assert.equal(new Set(ids).size, ids.length, 'no message index is rewritten');
  // 随后下一轮正常完成
    assert.equal(investigation.streams, 3);
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['consumed']);
});

// ---------------------------------------------------------------------------
// The completion gate's source callback and the facts saved inside it
// ---------------------------------------------------------------------------

/** The main turn's plain reply arrives while its child still holds the inbox message. */
async function mainGateWithMessage(space: Workspace, authority: Authority, limits?: { timeoutMs?: number }): Promise<{
  session: Session;
  submission: Awaited<ReturnType<Session['submit']>>;
  gate: Gate;
}> {
  const gate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), { gate: gate.promise, result: textResult('ok') }, textResult('spare')]);
  const child = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const session = space.chat(protocol, authority.call, { count: 0 }, limits);
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  return { session, submission, gate };
}

test('a stop saved in the main completion gate wins', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const { session, submission, gate } = await mainGateWithMessage(space, authority);
  // 消息从未被更早的边界消费:门会真的问宿主,获准的停止就在这个回调里保存
  authority.arm(() => {
    void session.cancel().catch(() => undefined);
    return true;
  });
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });

  // 停止批先赢:回调之后不再提交 completed,消息同批明确未处理
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['discarded']);
  assert.deepEqual(mainInternal(space.records(session, 'message:')), []);
  assert.equal(space.records(session, 'turn:').size, 1);
  assert.equal([...space.records(session, 'turn:').values()][0]?.status, 'cancelled');
});

test('a deadline reached in the main completion gate fails the turn', async t => {
  const space = new Workspace(t);
  const clock = space.clock();
  const authority = new Authority();
  const { session, submission, gate } = await mainGateWithMessage(space, authority, { timeoutMs: 1000 });
  authority.arm(() => {
    clock.advance(2000);
    return true;
  });
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'deadline' });

  // 期限先赢:成功候选不提交,已接纳消息同批明确未处理
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['discarded']);
  assert.deepEqual(mainInternal(space.records(session, 'message:')), []);
  assert.equal([...space.records(session, 'turn:').values()][0]?.status, 'failed');
});

test('a stop saved in the child completion gate wins', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const endGate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), textResult('done')]);
  const child = new Lane([createDeep('g'), { gate: endGate.promise, result: endResult('ok') }, endResult('spare')]);
  const grandchild = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, grandchild]]));
  const session = space.chat(protocol, authority.call, { count: 0 });
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  const receiver = childCarrier(session, 'a');
  authority.arm(() => {
    closeSubtree(session.delegation!, receiver, 'cancelled', 'cancelled');
    return true;
  });
  endGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });

  // 取消先赢:迟到的 completed 候选不重写 child 终态,也不发布候选
  const record = childRecord(space.records(session, 'conversation:child:'), 'a');
  assert.deepEqual([record.status, record.candidate], ['cancelled', undefined]);
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['discarded']);
  assert.deepEqual(internalMessages(space.records(session, 'message:'), record.conversationId), []);
});

test('a stop saved in the investigation completion gate wins', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const endGate = Promise.withResolvers<void>();
  const investigation = new Lane([createDeep('g'), { gate: endGate.promise, result: endResult('ok') }, endResult('spare')]);
  const child = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[INVESTIGATION_MARKER, investigation], [DEEP_MARKER, child]]));
  const session = space.flow(protocol, authority.call, async (_progress, ctx) => {
    ctx.finish(await ctx.investigate('K1', 'probe', 'material'));
  });
  const submission = await session.submit('r1', '{}');
  await until(() => space.records(session, 'inbox:').size === 1);
  authority.arm(() => {
    void session.cancel().catch(() => undefined);
    return true;
  });
  endGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });

  // 停止批已闭合调查条目(既有形状:failed + code cancelled),迟到的 end 不改写它
  const entry = (Object.values([...space.records(session, 'workflow').values()][0]!.investigations as Recorded)[0]) as Recorded;
  assert.deepEqual([entry.status, entry.code], ['failed', 'cancelled']);
  const record = [...space.records(session, 'conversation:investigation:').values()][0];
  assert.ok(record !== undefined);
  assert.deepEqual(internalMessages(space.records(session, 'message:'), record.conversationId), []);
});

test('a refused investigation gate fails the input and discards the message', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const endGate = Promise.withResolvers<void>();
  const investigation = new Lane([createDeep('g'), { gate: endGate.promise, result: endResult('ok') }, endResult('spare')]);
  const child = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const protocol = new Routed(new Map([[INVESTIGATION_MARKER, investigation], [DEEP_MARKER, child]]));
  const session = space.flow(protocol, authority.call, async (_progress, ctx) => {
    ctx.finish(await ctx.investigate('K1', 'probe', 'material'));
  });
  const submission = await session.submit('r1', '{}');
  await until(() => space.records(session, 'inbox:').size === 1);
  authority.deny('doc:a');
  endGate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'conversation-forbidden' });

  // 明确拒绝:成功候选失败,已接纳消息同批 explicitly unprocessed,调查条目 failed
  assert.deepEqual(deliveries(space.records(session, 'inbox:')), ['discarded']);
  const record = [...space.records(session, 'conversation:investigation:').values()][0];
  assert.ok(record !== undefined);
  assert.deepEqual(internalMessages(space.records(session, 'message:'), record.conversationId), []);
  const entry = (Object.values([...space.records(session, 'workflow').values()][0]!.investigations as Recorded)[0]) as Recorded;
  assert.deepEqual([entry.status, entry.code], ['failed', 'conversation-forbidden']);
});

