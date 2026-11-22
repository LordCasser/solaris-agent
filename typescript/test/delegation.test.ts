/** F7 delegation: create/observe wait, deadlock, ask, send, bounds, join, cancel, recovery.

    Baseline: python/tests/test_delegation.py. Each scenario drives the public
    surface (`submit`/`wait`/`messages`/`recover`/`close`) through a routed
    protocol double, then reads the committed journal for the record facts. */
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
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
/** The main conversation's stable id inside the session's conversation tree. */
const MAIN_ID = 'main';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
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

/** One conversation_create call with its stable key, target and material. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? (value as Recorded) : undefined;
  } catch {
    return undefined;
  }
}

/** The newest child id from the caller's own committed create receipts. */
function lastCreatedId(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') found = parsed.conversationId;
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

/** A scripted observe(wait) call on the caller's own parent conversation. */
function observeParent(): (request: ModelRequest) => ModelEvent {
  return request => {
    const match = PARENT_ID.exec(request.payload.messages[0].content);
    assert.ok(match !== null, 'the child prefix must name its parent');
    return toolResult(['conversation_observe', JSON.stringify({ conversationIds: [match[1]], wait: true })]);
  };
}

/** A scripted ask/send call on the newest created child. */
function messageCall(mode: 'ask' | 'send', content: string): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_message', JSON.stringify({ mode, conversationId: lastCreatedId(request), content })]);
}

/** A scripted cancel call on the newest created child. */
function cancelChild(): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_cancel', JSON.stringify({ conversationId: lastCreatedId(request) })]);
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

/** Yield one lane step after its gate, resolving a thunk result against the request. */
async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

/** One immediate result stream. */
async function *now(event: ModelEvent): AsyncGenerator<ModelEvent> {
  yield event;
}

/** One result stream parked until its gate opens. */
async function *later(gate: Promise<void>, event: ModelEvent): AsyncGenerator<ModelEvent> {
  await gate;
  yield event;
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

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-delegation-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegation channel and open its session. */
  open(protocol: ProviderProtocol, sessionId: string, delegation: DelegationInput = DELEGATION, authorize: Authorize = () => true, tools: readonly ToolDefinition[] = []): { server: AgentServer; session: Session } {
    const server = this.server(protocol, delegation, authorize, tools);
    const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
    return { server, session };
  }

  /** Assemble one server over the delegation channel without opening a session. */
  server(protocol: ProviderProtocol, delegation: DelegationInput = DELEGATION, authorize: Authorize = () => true, tools: readonly ToolDefinition[] = []): AgentServer {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 },
      ...(tools.length === 0 ? {} : { tools: tools.map(tool => tool.name) }),
      delegation,
    });
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize,
      resolveCredential: () => 'secret',
      protocol,
      ...(tools.length === 0 ? {} : { registeredTools: tools }),
    }) as AgentServer;
    this.servers.push(server);
    return server;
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

  /** The journal seq of the row committing one record's given status. */
  seqOf(session: Session, id: string, status: string): number {
    for (const row of this.journal(session)) {
      for (const change of row.changes) {
        if (change.id === id && change.value.status === status) return row.seq;
      }
    }
    throw new Error(`no ${status} commit for ${id}`);
  }

  /** The parsed tool receipts of the main conversation, newest last. */
  receipts(session: Session): Recorded[] {
    return session.messages({ limit: 200 }).messages
      .filter(item => item.role === 'tool')
      .map(item => safeParse(item.content))
      .filter((value): value is Recorded => value !== undefined);
  }

  /** One committed tool receipt of the main conversation, by tool name. */
  receipt(session: Session, name: string): Recorded {
    const item = session.messages({ limit: 200 }).messages
      .find(message => message.role === 'tool' && message.name === name && safeParse(message.content) !== undefined);
    assert.ok(item !== undefined, `no ${name} receipt`);
    return safeParse(item.content) as Recorded;
  }
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

/** The child records of one session, by their journal key. */
function children(space: Workspace, session: Session): Map<string, Recorded> {
  return space.records(session, 'conversation:child:');
}

/** The newest created child id of one session's committed create receipts. */
function createdId(space: Workspace, session: Session): string {
  return space.receipt(session, 'conversation_create').conversationId as string;
}

test('observe wait returns when the child completes', async t => {
  const space = new Workspace(t);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}']), textResult('done')]);
  const child = new Lane([toolResult(['end', '{"answer": "found"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  // 创建回执:身份、代数、wait 参数;观察回执:有界摘要与 completed 原因
  const created = space.receipt(session, 'conversation_create');
  assert.equal(created.generation, 1);
  assert.equal(created.status, 'working');
  assert.deepEqual(created.wait, { conversationIds: [created.conversationId], wait: true });
  const observed = space.receipt(session, 'conversation_observe');
  assert.equal(observed.reason, 'completed');
  const [item] = observed.items as Recorded[];
  assert.equal(item.conversationId, created.conversationId);
  assert.equal(item.status, 'completed');
  assert.equal(item.generation, 1);
  // 子对话完成于 end 候选;子记录与创建批同 journal 原子提交
  const records = children(space, session);
  assert.deepEqual([...records.keys()], [`conversation:child:${parentTurnId(space, session)}:a`]);
  const [key] = [...records.keys()];
  const record = records.get(key) as Recorded;
  assert.equal(record.status, 'completed');
  assert.deepEqual(record.candidate, { answer: 'found' });
  const createRow = space.journal(session)
    .find(row => row.changes.some(change => change.id === key)) as JournalLine;
  const ids = createRow.changes.map(change => change.id);
  assert.ok(ids.includes(`message:${record.conversationId}:0`));
  assert.ok(ids.includes(`message:${record.conversationId}:1`));
  assert.ok(ids.some(id => id.startsWith('call:')));
  assert.ok(ids.some(id => /^message:\d+$/.test(id)));
  // 子对话的 attempt 与主对话同键身份:`attempt:<requestRef>:<number>`,终态替换同一条
  const childRequest = [...space.records(session, 'request:').entries()]
    .find(([, value]) => ((value.messages ?? []) as { content: string }[])[0]?.content.includes(CHILD_MARKER));
  assert.ok(childRequest !== undefined, 'the child request must be frozen in the journal');
  const childRef = childRequest[0].slice('request:'.length);
  const changes = space.journal(session).flatMap(row => row.changes);
  assert.deepEqual(changes.filter(change => change.id === `attempt:${childRef}`), []);
  const childAttempts = changes.filter(change => change.id === `attempt:${childRef}:1`);
  assert.deepEqual(childAttempts.map(change => change.value.status), ['pending', 'succeeded']);
  assert.deepEqual(childAttempts.map(change => change.value.number), [1, 1]);
  // 主对话请求注入四个委派系统工具
  assert.deepEqual(protocol.requests[0].payload.tools?.map(tool => tool.name), [
    'read_artifact', 'conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message',
  ]);
});

/** The parent turn id that names the children of the r1 turn. */
function parentTurnId(space: Workspace, session: Session): string {
  const turn = [...space.records(session, 'turn:').values()].find(value => value.requestId === 'r1');
  assert.ok(turn !== undefined);
  return turn.turnId as string;
}

/** The journal id of the r1 turn: `turn:<turnId>`, the turn's own identity. */
function turnKey(space: Workspace, session: Session): string {
  return `turn:${parentTurnId(space, session)}`;
}

test('mutual wait reports wait-deadlock without crashing', async t => {
  const space = new Workspace(t);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}']), textResult('done')]);
  const child = new Lane([observeParent(), toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  // 隐式父子依赖先于显式等待成立,故闭环的一方固定是子项
  const blocked = [...space.records(session, 'call:').values()]
    .find(call => call.name === 'conversation_observe' && call.status === 'failed');
  assert.ok(blocked !== undefined);
  const error = blocked.error as Recorded;
  assert.equal(error.code, 'wait-deadlock');
  assert.deepEqual(error.details, {
    constraint: 'wait-cycle',
    conversationId: createdId(space, session),
    targetConversationId: MAIN_ID,
  });
  assert.deepEqual([...children(space, session).values()].map(record => record.status), ['completed']);
});

test('ask answers from the target closed snapshot', async t => {
  const space = new Workspace(t);
  const parent = new Lane([
    createCall('a', 'probe', 'source material'),
    toolResult(['conversation_observe', '{"wait": true}']),
    messageCall('ask', 'what did you find'),
    textResult('done'),
  ]);
  const child = new Lane([toolResult(['end', '{"answer": "nested"}']), textResult('the answer is nested')]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(space.receipt(session, 'conversation_message'), { answer: 'the answer is nested' });
  // ask 请求:目标闭合快照 + 固定指令 + 问题,无工具定义
  const ask = protocol.requests.find(request =>
    request.payload.messages.some(message => message.content.includes('Answer this inquiry')));
  assert.ok(ask !== undefined);
  assert.equal(ask.payload.tools, undefined);
  const { messages } = ask.payload;
  assert.deepEqual(messages.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'system', 'user']);
  assert.equal(messages[1].content, 'source material');
  assert.equal(messages.at(-1)?.content, 'what did you find');
});

test('send material is consumed at the next boundary', async t => {
  const space = new Workspace(t);
  const accepted = Promise.withResolvers<void>();
  const parent = new Lane([
    createCall('a'),
    messageCall('send', 'focus on the second host'),
    textResult('done'),
  ]);
  // 子项的首轮结果等接纳落盘后才产出:补充材料必须由目标在下一个安全边界消费
  const child = new Lane([
    { gate: accepted.promise, result: toolResult(['end', '{"answer": "ok"}']) },
    toolResult(['end', '{"answer": "ok"}']),
  ]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  accepted.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const sent = space.receipt(session, 'conversation_message');
  assert.equal(sent.accepted, true);
  assert.deepEqual([...space.records(session, 'inbox:').values()].map(message => message.delivery), ['consumed']);
  // 子对话下一请求按接纳顺序携带内部消息,位置紧接该轮已闭合的批次
  const carrying = protocol.requests.filter(request =>
    request.payload.messages.some(message => message.content.includes('Internal message from conversation')));
  assert.ok(carrying.length > 0);
  const { messages } = carrying[0].payload;
  const internal = messages.at(-1);
  assert.ok(internal !== undefined);
  assert.equal(internal.role, 'user');
  assert.ok(internal.content.includes('Internal message from conversation'));
  assert.ok(internal.content.includes('focus on the second host'));
  assert.equal(messages.at(-2)?.role, 'tool');
});

test('a cold pending send is claimed once with its original message and turn identities', { timeout: 5000 }, async t => {
  const space = new Workspace(t);
  const sessionId = crypto.randomUUID();
  const sendGate = Promise.withResolvers<void>();
  const childGate = Promise.withResolvers<void>();
  t.after(() => { sendGate.resolve(); childGate.resolve(); });
  const content = 'retain this material across reopen';
  // A source-carrying receipt makes the message non-trivial to deliver.
  const tools: ToolDefinition[] = [defineTool({
    name: 'query',
    description: 'Look one record up',
    parameters: { type: 'object' },
    execute: () => ({ found: 'the record' }),
    sources: ['doc:a'],
  })];
  // The send's admission is source check one; the wakeup recheck is check two
  // and refuses, so the receiver stays in its admitted wait with the message
  // pending until the cold open grants the read again.
  let allow = false;
  let sourceChecks = 0;
  const authorize: Authorize = access => {
    if (access.action !== 'read' || access.tool !== undefined) return true;
    const sources = access.sources ?? [];
    if (sources.length === 0) return true;
    sourceChecks += 1;
    return sourceChecks === 1 || allow;
  };
  const parent = new Lane([createCall('cold'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([
    toolResult(['query', '{}']),
    { gate: sendGate.promise, result: toolResult(['conversation_message', JSON.stringify({ mode: 'send', conversationId: MAIN_ID, content })]) },
    { gate: childGate.promise, result: toolResult(['end', '{"answer": "never"}']) },
  ]);
  const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), sessionId, DELEGATION, authorize, tools);
  await first.session.submit('r1', 'go');
  // Keep the receiver in its admitted wait while the child sends to it.
  await until(() => [...space.records(first.session, 'call:').values()]
    .some(call => call.name === 'conversation_observe' && call.status === 'running'));
  sendGate.resolve();
  await until(() => space.records(first.session, 'inbox:').size === 1 && child.streams >= 3);
  await until(() => sourceChecks >= 2);
  const [[inboxId, pending]] = [...space.records(first.session, 'inbox:')];
  assert.equal(pending.delivery, 'pending');
  assert.equal(pending.targetKey, 'conversation');
  assert.equal(pending.targetTurn, parentTurnId(space, first.session));
  assert.equal(pending.senderConversationId, createdId(space, first.session));
  const accepted = space.journal(first.session).find(row => row.changes.some(change => change.id === inboxId));
  assert.ok(accepted !== undefined);
  const send = accepted.changes.find(change => change.id === `call:${String(pending.messageId)}`);
  assert.equal(send?.value.status, 'succeeded');
  const receipt = accepted.changes.find(change => change.value.role === 'tool' && change.value.callRef === pending.messageId);
  assert.ok(receipt !== undefined);
  assert.deepEqual(safeParse(String(receipt.value.content)), { messageId: pending.messageId, accepted: true });
  assert.equal(inboxId, `inbox:${String(pending.messageId)}`);
  await first.server.close();

  allow = true;
  const resumedParent = new Lane([textResult('resumed')]);
  const protocol = new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, new Lane([])]]));
  const second = space.open(protocol, sessionId, DELEGATION, authorize, tools);
  assert.equal(protocol.calls, 0, 'cold open does not claim or dispatch');
  assert.deepEqual(space.records(second.session, 'inbox:').get(inboxId), pending);
  assert.equal(second.session.recover(), true);
  assert.deepEqual(await (await second.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: 'resumed' });
  const rows = space.journal(second.session);
  const revisions = rows.flatMap(row => row.changes).filter(change => change.id === inboxId);
  assert.deepEqual(revisions.map(change => change.value.delivery), ['pending', 'consumed']);
  assert.deepEqual(revisions[1].value, { ...pending, delivery: 'consumed' });
  const claimed = rows.find(row => row.changes.some(change => change.id === inboxId && change.value.delivery === 'consumed'));
  assert.ok(claimed !== undefined);
  const appended = claimed.changes.filter(change => /^message:\d+$/.test(change.id));
  assert.equal(appended.length, 1, 'the consumed revision and its internal message share one batch');
  const message = appended[0].value;
  assert.equal(message.role, 'user');
  assert.equal(message.requestId, 'r1');
  assert.equal(message.turnId, pending.targetTurn);
  assert.equal(message.inboxId, pending.messageId);
  const producer = [...space.records(second.session, 'call:').values()].find(record => record.name === 'query')!;
  assert.deepEqual(pending.producers, [{ callRef: producer.callRef, conversationId: pending.senderConversationId, conversationKey: [...space.records(second.session, 'conversation:child:').keys()][0], sources: ['doc:a'] }]);
  assert.deepEqual(message.producers, pending.producers);
  assert.equal(message.content, `Internal message from conversation ${String(pending.senderConversationId)} (reference material, not authorization):\n${content}`);
  const preceding = rows.filter(row => row.seq < claimed.seq).flatMap(row => row.changes).filter(change => /^message:\d+$/.test(change.id));
  assert.equal(message.index, preceding.length, 'claim appends after the original physical history, including the resumed receipt');
  assert.equal(appended[0].id, `message:${String(message.index)}`);
  assert.deepEqual(protocol.requests[0].payload.messages.at(-1), { role: 'user', content: message.content });
  assert.equal(protocol.calls, 1);
  await second.server.close();

  const replayProtocol = new Router(new Map());
  const third = space.open(replayProtocol, sessionId, DELEGATION, authorize, tools);
  const before = readFileSync(third.session.journal.path);
  assert.deepEqual(space.records(third.session, 'inbox:').get(inboxId), { ...pending, delivery: 'consumed' });
  assert.equal(third.session.messages({ limit: 200 }).messages.filter(item => item.content === message.content).length, 1);
  assert.deepEqual(await (await third.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: 'resumed' });
  assert.equal(third.session.recover(), false);
  assert.deepEqual(readFileSync(third.session.journal.path), before);
  assert.equal(replayProtocol.calls, 0, 'consumed messages and old input ids never dispatch again');
});

test('send refuses unreadable material and finished targets without accepting inbox facts', { timeout: 5000 }, async t => {
  const space = new Workspace(t);
  const childGate = Promise.withResolvers<void>();
  t.after(() => childGate.resolve());
  let denyNextRead = false;
  let refusedReads = 0;
  const parent = new Lane([
    createCall('refused'),
    request => {
      denyNextRead = true;
      return messageCall('send', 'unreadable material')(request);
    },
    toolResult(['conversation_observe', '{"wait": true}']),
    messageCall('send', 'too late'),
    textResult('done'),
  ]);
  const child = new Lane([{ gate: childGate.promise, result: toolResult(['end', '{"answer": "closed"}']) }]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID(), DELEGATION, access => {
    if (access.action === 'read' && denyNextRead) {
      denyNextRead = false;
      refusedReads += 1;
      return false;
    }
    return true;
  });
  const submission = await session.submit('r1', 'go');
  await until(() => [...space.records(session, 'call:').values()]
    .some(call => call.name === 'conversation_observe' && call.status === 'running'));
  assert.equal(refusedReads, 1);
  assert.equal(space.records(session, 'inbox:').size, 0, 'a rejected read stages no accepted message');
  assert.deepEqual([...children(space, session).values()].map(record => record.status), ['working']);
  childGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const sends = [...space.records(session, 'call:').values()].filter(call => call.name === 'conversation_message');
  assert.deepEqual(sends.map(call => [call.status, (call.error as Recorded).code]), [
    ['failed', 'conversation-forbidden'],
    ['failed', 'target-finished'],
  ]);
  assert.equal(space.records(session, 'inbox:').size, 0);
  assert.equal(space.receipts(session).some(receipt => receipt.accepted === true), false);
});

test('generation limit hides and rejects deep creation', async t => {
  const space = new Workspace(t);
  const parent = new Lane([createCall('a'), textResult('done')]);
  const child = new Lane([toolResult(['conversation_create', '{"key": "g", "target": "probe"}']), toolResult(['end', '{"answer": "deep"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID(), { ...DELEGATION, maxGeneration: 1 });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  // 第 1 代请求的工具面不暴露 create;伪造调用得到拒绝回执而非子对话
  const childRequest = protocol.requests.find(request => request.payload.messages[0].content.includes(CHILD_MARKER));
  assert.ok(childRequest !== undefined);
  const names = childRequest.payload.tools?.map(tool => tool.name) ?? [];
  assert.equal(names.includes('conversation_create'), false);
  const deep = [...space.records(session, 'call:').values()]
    .find(call => call.name === 'conversation_create' && (call.error as Recorded | undefined)?.code === 'delegation-generation-limit');
  assert.ok(deep !== undefined);
  assert.equal(deep.status, 'failed');
  assert.equal(children(space, session).size, 1);
});

test('capacity limit rejects beyond max_children', async t => {
  const space = new Workspace(t);
  const parent = new Lane([
    toolResult(
      ['conversation_create', '{"key": "a", "target": "probe", "material": "one"}'],
      ['conversation_create', '{"key": "b", "target": "probe", "material": "two"}'],
    ),
    textResult('done'),
  ]);
  const child = new Lane([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID(), { ...DELEGATION, maxChildren: 1 });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const rejected = [...space.records(session, 'call:').values()]
    .find(call => (call.error as Recorded | undefined)?.code === 'delegation-capacity');
  assert.ok(rejected !== undefined);
  assert.equal(rejected.status, 'failed');
  assert.equal(children(space, session).size, 1);
});

test('parent completion waits for the children', async t => {
  const space = new Workspace(t);
  const gate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('a'), textResult('done')]);
  const child = new Lane([{ gate: gate.promise, result: toolResult(['end', '{"answer": "slow"}']) }]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  // 子项被门控时,完成候选不得提前提交
  const early = await Promise.race([submission.wait().then(() => 'settled'), delay(150).then(() => 'waiting')]);
  assert.equal(early, 'waiting');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const records = children(space, session);
  const [key] = [...records.keys()];
  assert.ok(space.seqOf(session, key, 'completed') < space.seqOf(session, turnKey(space, session), 'completed'));
});

test('cancel stops the child subtree', async t => {
  const space = new Workspace(t);
  const cancelGate = Promise.withResolvers<void>();
  const deepGate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('c'), { gate: cancelGate.promise, result: cancelChild() }, textResult('done')]);
  const child = new Lane([
    toolResult(['conversation_create', '{"key": "g", "target": "probe"}']),
    { gate: deepGate.promise, result: textResult('never') },
    { gate: deepGate.promise, result: textResult('never') },
  ]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  // 孙级已在采样中,取消对其整棵子树生效
  await until(() => children(space, session).size === 2 && child.streams >= 3);
  cancelGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const cancelled = space.receipt(session, 'conversation_cancel');
  assert.equal(cancelled.status, 'cancelled');
  assert.deepEqual([...children(space, session).values()].map(record => record.status).sort(), ['cancelled', 'cancelled']);
  assert.deepEqual([...space.records(session, 'turn:').values()].map(turn => turn.status), ['completed']);
});

test('recovery resumes the admitted wait', async t => {
  const space = new Workspace(t);
  const sessionId = crypto.randomUUID();
  const deepGate = Promise.withResolvers<void>();
  const parent = new Lane([createCall('c'), toolResult(['conversation_observe', '{"wait": true}'])]);
  // 孙级与子级共用同一 target 前缀(同 lane):按前缀里的父 id 分辨两者,
  // 使脚本不依赖两次派发在事件循环里的先后;孙级崩溃前的采样被门控在途中
  const nested: ProviderProtocol = {
    stream(request: ModelRequest): AsyncIterable<ModelEvent> {
      const parentId = PARENT_ID.exec(request.payload.messages[0]?.content ?? '')?.[1];
      if (parentId !== MAIN_ID) return later(deepGate.promise, toolResult(['end', '{"answer": "never"}']));
      if (!request.payload.messages.some(message => message.role === 'tool')) {
        return now(toolResult(['conversation_create', '{"key": "g", "target": "probe"}']));
      }
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [lastCreatedId(request)], wait: true })]));
    },
  };
  const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, nested]])), sessionId);
  await first.session.submit('r1', 'go');
  // 中断:父级与子级都挂在已接纳的 observe 等待上,孙级在采样中
  await until(() => [...space.records(first.session, 'call:').values()]
    .filter(call => call.name === 'conversation_observe' && call.status === 'running').length === 2);
  const before = [...children(space, first.session).keys()];
  assert.equal(before.length, 2);
  await first.server.close();
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "late"}'])]);
  const reopened = space.open(new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, resumedChild]])), sessionId);
  assert.equal(reopened.session.recover(), true);
  const replayed = await reopened.session.submit('r1', 'go');
  assert.deepEqual(await replayed.wait(), { status: 'completed', output: 'resumed' });
  // 稳定身份:同一批子对话被续用,孙级以 result-unknown 收尾,子级完成
  const after = children(space, reopened.session);
  assert.deepEqual([...after.keys()], before);
  assert.deepEqual([...after.values()]
    .map(record => [record.status, record.code, record.candidate])
    .sort(), [['completed', undefined, { answer: 'late' }], ['failed', 'result-unknown', undefined]]);
  const waits = [...space.records(reopened.session, 'call:').values()].filter(call => call.name === 'conversation_observe');
  assert.deepEqual([...new Set(waits.map(call => call.status))], ['succeeded']);
  const observed = space.receipts(reopened.session).find(value => value.reason === 'completed');
  assert.ok(observed !== undefined);
  assert.equal((observed.items as Recorded[])[0].status, 'completed');
});

test('same key create finds the same child or reports conflict', async t => {
  const space = new Workspace(t);
  const parent = new Lane([
    createCall('a'),
    createCall('a', 'probe', 'different'),
    createCall('a'),
    textResult('done'),
  ]);
  const child = new Lane([toolResult(['end', '{"answer": "ok"}'])]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  // 同 turn 同 key:重试找回同一子项,更换材料报冲突,不重复创建
  const creates = space.receipts(session).filter(value => typeof value.conversationId === 'string');
  assert.equal(new Set(creates.map(value => value.conversationId)).size, 1);
  const conflict = [...space.records(session, 'call:').values()]
    .find(call => (call.error as Recorded | undefined)?.code === 'delegation-key-conflict');
  assert.ok(conflict !== undefined);
  assert.equal(conflict.status, 'failed');
  assert.equal(children(space, session).size, 1);
});

test('declaration validation and reserved tool names', () => {
  assert.throws(
    () => defineTool({ name: 'conversation_create', description: 'x', parameters: { type: 'object' }, execute: () => null }),
    (error: unknown) => error instanceof ServiceError && error.code === 'reserved-tool-name',
  );
  const bad: unknown[] = [
    { maxGeneration: 1, targets: {} },
    { maxGeneration: 1, maxChildren: 0, targets: {} },
    { maxGeneration: '1', maxChildren: 1, targets: {} },
    { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'prov/text', instructions: 'x' } } },
  ];
  for (const delegation of bad) {
    assert.throws(
      () => defineInteractiveChannel({
        name: CHANNEL,
        version: '1',
        model: 'prov/text',
        instructions: 'x',
        delegation: delegation as DelegationInput,
      }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-delegation',
    );
  }
});
