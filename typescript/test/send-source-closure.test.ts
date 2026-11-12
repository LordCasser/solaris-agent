/** Send source closure: call-record sources, ask material and artifact producers.

    A send freezes the material its sender already touched. The sender's own
    committed receipts are the authority for that set: every dispatched call
    saves the sources in effect when it ran, so a system receipt whose result
    carries another conversation's material (`conversation_message` ask) and a
    `read_artifact` receipt whose material belongs to its producer keep the
    original sources. A later tool-face refresh therefore cannot erase the
    sources of a receipt already in history, and a receiver without current
    `read` of that material refuses the delivery at admission.

    Baseline: python/tests/test_send_source_closure.py and the completion-gate
    cases of python/tests/test_send_material_sources.py. Each scenario drives
    the real `conversation_message` entry, a real child tree and the committed
    journal facts. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { callSources } from '../src/records/readSources.js';
import { receiptSources } from '../src/core/conversation/delegation/message.js';
import { refFor } from '../src/core/tool/evidence.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DEEP_MARKER = 'Take the deep path.';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 3,
  maxChildren: 8,
  targets: {
    probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA },
    deep: { model: 'prov/text', instructions: DEEP_MARKER, end: END_SCHEMA },
  },
};

type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };
type Recorded = Record<string, unknown>;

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

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? (value as Recorded) : undefined;
  } catch {
    return undefined;
  }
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

/** A scripted create of one target child of the current conversation. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** A scripted observe(wait) call on one created child, newest by default. */
function observeChild(which: 'first' | 'last' = 'last'): (request: ModelRequest) => ModelEvent {
  return request => {
    const ids = createdIds(request);
    const id = which === 'first' ? ids[0] : ids[ids.length - 1];
    return toolResult(['conversation_observe', JSON.stringify({ conversationIds: [id], wait: true })]);
  };
}

/** A scripted ask/send call on one created child, newest by default. */
function messageCall(mode: 'ask' | 'send', content: string, which: 'first' | 'last' = 'last'): (request: ModelRequest) => ModelEvent {
  return request => {
    const ids = createdIds(request);
    const id = which === 'first' ? ids[0] : ids[ids.length - 1];
    return toolResult(['conversation_message', JSON.stringify({ mode, conversationId: id, content })]);
  };
}

/** A scripted send from a child conversation to its own parent. */
function sendToParent(content: string): (request: ModelRequest) => ModelEvent {
  return request => {
    const match = PARENT_ID.exec(request.payload.messages[0].content);
    assert.ok(match !== null, 'the child prefix must name its parent');
    return toolResult(['conversation_message', JSON.stringify({ mode: 'send', conversationId: match[1], content })]);
  };
}

/** One scripted call of the ordinary source-carrying tool. */
function queryCall(): ModelEvent {
  return toolResult(['query', '{}']);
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

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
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
  calls = 0;
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, ProviderProtocol>) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** The host's current authority: record every access, decide chosen reads.

    Only plain material reads — one explicit source set with no tool — are
    decided here; every other access is allowed. `deny` makes a refusal for
    those sources permanent, `lose` makes the decision unavailable. */
class Authority {
  readonly seen: Access[] = [];
  private readonly denied = new Set<string>();
  private readonly unavailable = new Set<string>();

  call: Authorize = access => {
    this.seen.push(access);
    if (access.action !== 'read' || access.tool !== undefined) return true;
    const sources = access.sources ?? [];
    if (sources.length === 0) return true;
    if (sources.some(source => this.unavailable.has(source))) return null;
    if (sources.some(source => this.denied.has(source))) return false;
    return true;
  };

  /** Revoke current read of these sources from now on. */
  deny(...sources: string[]): void {
    for (const source of sources) this.denied.add(source);
  }

  /** Make the decision unavailable for these sources from now on. */
  lose(...sources: string[]): void {
    for (const source of sources) this.unavailable.add(source);
  }

  /** The plain material reads: one source set, no tool. */
  sourceReads(): (readonly string[])[] {
    return this.seen
      .filter(access => access.action === 'read' && (access.sources?.length ?? 0) > 0 && access.tool === undefined)
      .map(access => [...(access.sources ?? [])]);
  }
}

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-send-closure-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegation channel and open its session. */
  open(protocol: ProviderProtocol, tools: readonly ToolDefinition[], authority: Authorize): { server: AgentServer; session: Session } {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 },
      tools: ['query'],
      delegation: DELEGATION,
    });
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: authority,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: tools,
    }) as AgentServer;
    this.servers.push(server);
    const session = server.createSession({ channel: CHANNEL, sessionId: crypto.randomUUID(), principal: PRINCIPAL });
    return { server, session };
  }

  /** The committed journal rows of one session. */
  journal(session: Session): JournalLine[] {
    const text = readFileSync(join(this.dataDir, CHANNEL, `${session.sessionId}.jsonl`), 'utf8');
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
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

/** The first committed call record carrying one name and status. */
function callRecord(space: Workspace, session: Session, name: string, status: string): Recorded {
  const found = [...space.records(session, 'call:').values()].find(record => record.name === name && record.status === status);
  assert.ok(found !== undefined, `no ${status} ${name} call record`);
  return found;
}

/** One conversation's committed messages, in physical order. */
function conversationMessages(records: ReadonlyMap<string, unknown>, conversationId: string): ConversationMessage[] {
  const prefix = `message:${conversationId}:`;
  return [...records]
    .filter(([id]) => id.startsWith(prefix))
    .map(([, value]) => value as ConversationMessage)
    .sort((left, right) => left.index - right.index);
}

/** The main conversation's committed messages, in physical order. */
function mainMessages(records: ReadonlyMap<string, unknown>): ConversationMessage[] {
  return [...records]
    .filter(([id]) => /^message:\d+$/.test(id))
    .map(([, value]) => value as ConversationMessage)
    .sort((left, right) => left.index - right.index);
}

/** A records map with one call's optional `sources` field removed. */
function withoutCallSources(records: ReadonlyMap<string, unknown>, ref: string): Map<string, unknown> {
  const stripped = new Map(records);
  const value = stripped.get(`call:${ref}`);
  assert.ok(typeof value === 'object' && value !== null, 'the call record must exist');
  stripped.set(`call:${ref}`, Object.fromEntries(Object.entries(value as Recorded).filter(([key]) => key !== 'sources')));
  return stripped;
}

/** One read tool whose material comes from a single source. */
function queryTool(sources: readonly string[], value: unknown = { found: 'the record' }): ToolDefinition {
  return defineTool({
    name: 'query',
    description: 'Look one record up',
    parameters: { type: 'object' },
    execute: () => value,
    sources,
  });
}

test('an ask receiver without read loses the send and leaves no inbox fact', async t => {
  const readerGate = Promise.withResolvers<void>();
  t.after(() => readerGate.resolve());
  const parent = new Lane([
    createCall('reader', 'deep'),
    createCall('a'),
    observeChild('last'),
    messageCall('ask', 'what did you find?'),
    messageCall('send', 'relay it on', 'first'),
    textResult('done'),
  ]);
  const child = new Lane([queryCall(), toolResult(['end', '{"answer": "ok"}']), textResult('the child found the record')]);
  const readerLane = new Lane([{ gate: readerGate.promise, result: toolResult(['end', '{"answer": "ok"}']) }]);
  const authority = new Authority();
  authority.deny('doc:private');
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, readerLane]]));
  const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => [...space.records(session, 'call:').values()].some(record => record.name === 'conversation_message' && record.error !== undefined));
  const sent = [...space.records(session, 'call:').values()].find(record => record.name === 'conversation_message' && record.error !== undefined) as Recorded;
  const error = sent.error as Recorded;
  // 发送方已把 child 的 doc:private 材料读进自己的回答:send 按同一来源检查接收方,
  // 无读权即拒绝且零收件
  assert.equal(error.code, 'conversation-forbidden');
  assert.equal((error.details as Recorded).constraint, 'material-read');
  assert.deepEqual([...space.records(session, 'inbox:')], []);
  // ask 的 call 记录在派发时保存了这次读取的材料来源
  assert.deepEqual(callRecord(space, session, 'conversation_message', 'succeeded').sources, ['doc:private']);
  assert.deepEqual(callRecord(space, session, 'query', 'succeeded').sources, ['doc:private']);
  // 诊断只点名被拒的接收方对话,不泄露正文;被拒的接收方仍在原 turn
  const readerRecord = [...space.records(session, 'conversation:child:').values()].find(record => record.target === 'deep');
  assert.ok(readerRecord !== undefined);
  assert.equal((error.details as Recorded).conversationId, readerRecord.conversationId);
  assert.equal(readerRecord.status, 'working');
  readerGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('an allowed receiver freezes the sources on the entry and on its next request', async t => {
  const readerGate = Promise.withResolvers<void>();
  t.after(() => readerGate.resolve());
  const parent = new Lane([
    createCall('reader', 'deep'),
    createCall('a'),
    observeChild('last'),
    messageCall('ask', 'what did you find?'),
    messageCall('send', 'relay it on', 'first'),
    textResult('done'),
  ]);
  const child = new Lane([queryCall(), toolResult(['end', '{"answer": "ok"}']), textResult('the child found the record')]);
  const reader = new Lane([
    { gate: readerGate.promise, result: toolResult(['end', '{"answer": "ok"}']) },
    toolResult(['end', '{"answer": "read"}']),
  ]);
  const authority = new Authority();
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, reader]]));
  const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  const [[, pending]] = [...space.records(session, 'inbox:')];
  const readerRecord = [...space.records(session, 'conversation:child:').values()].find(record => record.target === 'deep');
  assert.ok(readerRecord !== undefined);
  const readerId = String(readerRecord.conversationId);
  // entry 冻结来源与发送方身份
  assert.deepEqual(pending.sources, ['doc:private']);
  assert.equal(pending.senderConversationId, 'main');
  assert.equal(pending.targetKey, readerRecord.key);
  assert.equal(pending.delivery, 'pending');
  readerGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  // 接收方在自己的边界消费:entry 保留原来源,内部消息带入历史
  const [[, consumed]] = [...space.records(session, 'inbox:')];
  assert.equal(consumed.delivery, 'consumed');
  assert.deepEqual(consumed.sources, ['doc:private']);
  const internal = mainMessages(session.journal.records).filter(message => message.content.includes('Internal message from conversation'));
  assert.equal(internal.length, 0);
  const readerMessages = conversationMessages(session.journal.records, readerId);
  assert.equal(readerMessages.filter(message => message.content.includes('Internal message from conversation')).length, 1);
  // 接纳、消费与接收方下一轮派发各按同一来源询问一次当前 read;派发窗口新增的
  // 这次询问在登记 attempt 之前,所以来源工具不必属于接收方可执行面
  assert.deepEqual(authority.sourceReads(), [['doc:private'], ['doc:private'], ['doc:private']]);
  // 接收方后续请求继续携带转述来源
  const readerRequests = [...space.records(session, 'request:').values()]
    .filter(record => ((record.messages ?? []) as { content: string }[])[0]?.content.includes(DEEP_MARKER));
  assert.ok(readerRequests.some(record => record.sources !== undefined
    && JSON.stringify(record.sources) === JSON.stringify(['doc:private'])));
});

test('a read_artifact send keeps the producer sources', async t => {
  const blob = 'x'.repeat(9000);
  const reference = refFor({ blob });
  const grandchildGate = Promise.withResolvers<void>();
  t.after(() => grandchildGate.resolve());
  const parent = new Lane([createCall('a'), observeChild('last'), textResult('done')]);
  const child = new Lane([
    queryCall(),
    toolResult(['read_artifact', JSON.stringify({ artifactRef: reference, offset: 0, limit: 4 })]),
    createCall('g', 'deep'),
    messageCall('send', 'relay the artifact', 'last'),
    toolResult(['end', '{"answer": "ok"}']),
  ]);
  const grandchild = new Lane([{ gate: grandchildGate.promise, result: toolResult(['end', '{"answer": "ok"}']) }]);
  const authority = new Authority();
  authority.deny('doc:a');
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child], [DEEP_MARKER, grandchild]]));
  const { session } = space.open(protocol, [queryTool(['doc:a'], { blob })], authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => [...space.records(session, 'call:').values()].some(record => record.name === 'conversation_message' && record.error !== undefined));
  const refused = [...space.records(session, 'call:').values()].find(record => record.name === 'conversation_message' && record.error !== undefined) as Recorded;
  const error = refused.error as Recorded;
  // read_artifact 读到的是 producer 的材料:转述给孙级仍按 doc:a 检查
  assert.equal(error.code, 'conversation-forbidden');
  assert.equal((error.details as Recorded).constraint, 'material-read');
  assert.deepEqual([...space.records(session, 'inbox:')], []);
  assert.deepEqual(callRecord(space, session, 'read_artifact', 'succeeded').sources, ['doc:a']);
  // 旧记录没有 sources 时仍沿 artifactRef 反查 producer 的冻结来源
  const childRecord = [...space.records(session, 'conversation:child:').values()].find(record => record.target === 'probe');
  assert.ok(childRecord !== undefined);
  const childId = String(childRecord.conversationId);
  const messages = conversationMessages(session.journal.records, childId);
  const receipt = messages.find(message => message.role === 'tool' && message.name === 'read_artifact');
  assert.ok(receipt !== undefined);
  const legacy = withoutCallSources(session.journal.records, String(receipt.callRef));
  assert.deepEqual(receiptSources({ records: legacy }, messages, receipt), ['doc:a']);
  grandchildGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('a refreshed tool face keeps the recorded sources and falls back to the saved declaration', async t => {
  const sendGate = Promise.withResolvers<void>();
  const childGate = Promise.withResolvers<void>();
  t.after(() => {
    sendGate.resolve();
    childGate.resolve();
  });
  const parent = new Lane([
    createCall('a'),
    queryCall(),
    { gate: sendGate.promise, result: messageCall('send', 'focus') },
    textResult('done'),
  ]);
  const child = new Lane([{ gate: childGate.promise, result: toolResult(['end', '{"answer": "ok"}']) }]);
  const authority = new Authority();
  authority.deny('doc:private');
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => parent.streams >= 3);
  sendGate.resolve();
  await until(() => [...space.records(session, 'call:').values()].some(record => record.name === 'conversation_message' && record.error !== undefined));
  const refused = [...space.records(session, 'call:').values()].find(record => record.name === 'conversation_message' && record.error !== undefined) as Recorded;
  assert.equal((refused.error as Recorded).code, 'conversation-forbidden');
  assert.equal(((refused.error as Recorded).details as Recorded).constraint, 'material-read');
  assert.deepEqual([...space.records(session, 'inbox:')], []);
  assert.deepEqual(callRecord(space, session, 'query', 'succeeded').sources, ['doc:private']);
  // 旧记录缺字段仍合法:回退 session 记录里冻结的 toolSources;解析不查当前注册表,
  // 已移除或改写的定义不会把原来源缩成空集
  const messages = mainMessages(session.journal.records);
  const receipt = messages.find(message => message.role === 'tool' && message.name === 'query');
  assert.ok(receipt !== undefined);
  const legacy = withoutCallSources(session.journal.records, String(receipt.callRef));
  assert.deepEqual(receiptSources({ records: legacy }, messages, receipt), ['doc:private']);
  assert.equal(callSources({ callRef: 'legacy' }), undefined);
  childGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('a legacy ask without saved sources still carries the target closure', async t => {
  const parent = new Lane([
    createCall('a'),
    observeChild('last'),
    messageCall('ask', 'what did you find?'),
    textResult('done'),
  ]);
  const child = new Lane([queryCall(), toolResult(['end', '{"answer": "ok"}']), textResult('the child found the record')]);
  const authority = new Authority();
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const ask = callRecord(space, session, 'conversation_message', 'succeeded');
  assert.deepEqual(ask.sources, ['doc:private']);
  const messages = mainMessages(session.journal.records);
  const receipt = messages.find(message => message.role === 'tool' && message.name === 'conversation_message');
  assert.ok(receipt !== undefined);
  const legacy = withoutCallSources(session.journal.records, String(receipt.callRef));
  // 旧 ask 缺 call.sources:用 historySource + historyUntilCommit 从固定 records 还原目标闭包
  assert.deepEqual(receiptSources({ records: legacy, recordsAt: () => session.journal.records }, messages, receipt), ['doc:private']);
  // 冻结身份是承重字段:上界与 historyUntilCommit 不一致即损坏,不静默读成空集
  const request = [...session.journal.records].find(([, value]) => (value as Recorded).purpose === 'ask' && (value as Recorded).historySource !== undefined);
  assert.ok(request !== undefined);
  const corrupted = new Map(legacy);
  corrupted.set(request[0], { ...(request[1] as Recorded), historyUntilCommit: 1 });
  assert.throws(() => receiptSources({ records: corrupted, recordsAt: () => corrupted }, messages, receipt), (error: unknown) =>
    error instanceof ServiceError && error.code === 'corrupt-session');
});

test('an empty source set never asks the host', async t => {
  const childGate = Promise.withResolvers<void>();
  const sendGate = Promise.withResolvers<void>();
  t.after(() => {
    childGate.resolve();
    sendGate.resolve();
  });
  const parent = new Lane([
    createCall('a'),
    { gate: sendGate.promise, result: messageCall('send', 'focus') },
    textResult('done'),
  ]);
  const child = new Lane([{ gate: childGate.promise, result: toolResult(['end', '{"answer": "ok"}']) }]);
  const authority = new Authority();
  const space = new Workspace(t);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => parent.streams >= 2);
  sendGate.resolve();
  await until(() => space.records(session, 'inbox:').size === 1);
  const [[, pending]] = [...space.records(session, 'inbox:')];
  assert.deepEqual(pending.sources, []);
  // 没有已接触工具来源:接纳与消费都不回调,空集合不被当成需要确认
  assert.deepEqual(authority.sourceReads(), []);
  childGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal([...space.records(session, 'inbox:').values()][0]?.delivery, 'consumed');
});

test('the completion gate defers, fails or blocks by the receiver current read', async t => {
  for (const outcome of ['allowed', 'refused', 'unavailable'] as const) {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    const parent = new Lane([
      createCall('a'),
      { gate: gate.promise, result: toolResult(['end', '{"answer": "ok"}']) },
      toolResult(['end', '{"answer": "ok"}']),
    ]);
    const child = new Lane([queryCall(), sendToParent('relay me'), toolResult(['end', '{"answer": "ok"}'])]);
    const authority = new Authority();
    const space = new Workspace(t);
    const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
    const { session } = space.open(protocol, [queryTool(['doc:private'])], authority.call);
    const submission = await session.submit('r1', 'go');
    await until(() => space.records(session, 'inbox:').size === 1);
    assert.equal([...space.records(session, 'inbox:').values()][0]?.delivery, 'pending');
    if (outcome === 'refused') authority.deny('doc:private');
    if (outcome === 'unavailable') authority.lose('doc:private');
    gate.resolve();
    const result = await submission.wait();
    const [[, entry]] = [...space.records(session, 'inbox:')];
    const internal = mainMessages(session.journal.records).filter(message => message.content.includes('Internal message from conversation'));
    if (outcome === 'allowed') {
      // 可消费消息仍推迟完成:它进入历史后候选才收尾
      assert.deepEqual(result, { status: 'completed', output: { answer: 'ok' } });
      assert.equal(entry.delivery, 'consumed');
      assert.equal(internal.length, 1);
      assert.deepEqual(internal[0]?.sources, ['doc:private']);
    } else if (outcome === 'refused') {
      // 明确拒绝:成功候选失败,已接纳消息同批标为未处理
      assert.deepEqual(result, { status: 'failed', code: 'conversation-forbidden' });
      assert.equal(entry.delivery, 'discarded');
      assert.equal(internal.length, 0);
    } else {
      // 授权不明:不消费、不谎报成功,消息留待获准恢复
      assert.deepEqual(result, { status: 'blocked', code: 'authorization-unavailable' });
      assert.equal(entry.delivery, 'pending');
      assert.equal(internal.length, 0);
    }
  }
});

test('optional call sources are validated and an undeclared tool never proves an empty set', () => {
  assert.equal(callSources({ callRef: 'ref' }), undefined);
  assert.deepEqual(callSources({ sources: [] }), []);
  assert.deepEqual(callSources({ sources: ['doc:a', 'doc:b'] }), ['doc:a', 'doc:b']);
  const corrupt = (value: unknown): boolean => value instanceof ServiceError && value.code === 'corrupt-session';
  for (const value of [{ sources: null }, { sources: 'doc:a' }, { sources: ['doc:a', 'doc:a'] }, { sources: [''] }, { sources: [1] }]) {
    assert.throws(() => callSources(value), corrupt);
  }
  assert.throws(() => callSources(null), corrupt);
  // 未声明的工具名不能证明原授权,也不缩成空集
  const scope = { records: new Map<string, unknown>([['session', { toolSources: { known: ['doc:a'] } }]]) };
  const ghost: ConversationMessage = { index: 3, role: 'tool', content: '{}', createdAt: 'now', name: 'ghost', callRef: 'missing' };
  assert.throws(() => receiptSources(scope, [ghost], ghost), (error: unknown) =>
    error instanceof ServiceError && error.code === 'authorization-unavailable');
  const declared: ConversationMessage = { ...ghost, name: 'known' };
  assert.deepEqual(receiptSources(scope, [declared], declared), ['doc:a']);
});
