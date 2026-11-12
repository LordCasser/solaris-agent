/** Send wakes an `observe(wait)` caller: the message is the wait's third fact.

    A send never advances its receiver: it only registers a pending inbox fact
    at a next-step boundary. A caller suspended in `conversation_observe(wait)`
    must still wake for that fact, because the message is material the caller
    needs at its next boundary — while the receipt stays a bounded activity
    snapshot and the message itself is consumed exactly once by the next model
    round. Only a message the receiver can currently deliver may do this: a
    source set its current read refuses is not a wakeup, and the wait keeps its
    original target condition.

    Both facts belong to the waiting conversation's own turn: a child wait
    reads the messages bound to its own turn, never those of the parent turn
    that opened the input.

    Baseline: python/tests/test_observe_message_wake.py. Each scenario drives
    the real coordination tools, the registered waiters, the batch boundary and
    the committed journal. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import type { Caller, DelegationState, InboxRecord } from '../src/core/conversation/delegation/state.js';
import { consumablePending } from '../src/core/conversation/delegation/message.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const AUDIT_MARKER = 'Audit the second path.';
const DEEP_MARKER = 'Take the deep path.';
const INTERNAL = 'Internal message from conversation';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 3,
  maxChildren: 8,
  targets: {
    probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA },
    audit: { model: 'prov/text', instructions: AUDIT_MARKER, end: END_SCHEMA },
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

/** One scripted end candidate. */
function endResult(answer = 'ok'): ModelEvent {
  return toolResult(['end', JSON.stringify({ answer })]);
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

/** One scripted create of a target child of the current conversation. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** One parallel batch creating A (probe) and B (audit). */
function createPair(): ModelEvent {
  return toolResult(
    ['conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'probe' })],
    ['conversation_create', JSON.stringify({ key: 'b', target: 'audit', material: 'audit' })],
  );
}

/** A scripted observe(wait) call on one created child, newest by default. */
function observeChild(which: 'first' | 'last' = 'last'): (request: ModelRequest) => ModelEvent {
  return request => {
    const ids = createdIds(request);
    const id = which === 'first' ? ids[0] : ids[ids.length - 1];
    return toolResult(['conversation_observe', JSON.stringify({ conversationIds: [id], wait: true })]);
  };
}

/** A scripted observe on every direct child of the caller's own turn. */
function observeChildren(wait: boolean): ModelEvent {
  return toolResult(['conversation_observe', JSON.stringify({ wait })]);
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
    decided here; every other access is allowed. `denyFrom` refuses the chosen
    sources from one source check on, which places the revocation exactly
    between a send's admission and the wakeup it causes; `allow` makes every
    later decision a grant (the cold-reopen half of the same position). */
class Authority {
  readonly seen: Access[] = [];
  checks = 0;
  private allowAll = false;
  private denyAt: number | undefined;
  private readonly denied = new Set<string>();

  call: Authorize = access => {
    this.seen.push(access);
    if (access.action !== 'read' || access.tool !== undefined) return true;
    const sources = access.sources ?? [];
    if (sources.length === 0) return true;
    this.checks += 1;
    if (this.allowAll) return true;
    if (this.denyAt !== undefined && this.checks >= this.denyAt && sources.some(source => this.denied.has(source))) return false;
    return true;
  };

  /** Revoke current read of these sources from one source check on. */
  denyFrom(check: number, ...sources: string[]): void {
    this.denyAt = check;
    for (const source of sources) this.denied.add(source);
  }

  /** Grant current read from now on. */
  allow(): void {
    this.allowAll = true;
  }
}

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-observe-wake-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegation channel and open its session. */
  open(protocol: ProviderProtocol, sessionId: string, authority: Authorize = () => true): { server: AgentServer; session: Session } {
    const server = this.server(protocol, authority);
    const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
    return { server, session };
  }

  /** Assemble one server over the delegation channel without opening a session. */
  server(protocol: ProviderProtocol, authority: Authorize = () => true): AgentServer {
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
      registeredTools: [queryTool(['doc:a'])],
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

  /** The parsed tool receipts of the main conversation, newest last. */
  receipts(session: Session): Recorded[] {
    return session.messages({ limit: 200 }).messages
      .filter(item => item.role === 'tool')
      .map(item => safeParse(item.content))
      .filter((value): value is Recorded => value !== undefined);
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

/** One read tool whose material comes from a single source. */
function queryTool(sources: readonly string[]): ToolDefinition {
  return defineTool({
    name: 'query',
    description: 'Look one record up',
    parameters: { type: 'object' },
    execute: () => ({ found: 'the record' }),
    sources,
  });
}

/** The journal seq of the first row carrying a matching change. */
function commitSeq(space: Workspace, session: Session, matches: (change: { id: string; value: Recorded }) => boolean): number {
  for (const row of space.journal(session)) {
    if (row.changes.some(matches)) return row.seq;
  }
  throw new Error('commit not found');
}

/** The child record created for one target name. */
function childRecord(space: Workspace, session: Session, target: string): Recorded {
  const found = [...space.records(session, 'conversation:child:').values()].find(record => record.target === target);
  assert.ok(found !== undefined, `no child for target ${target}`);
  return found;
}

/** The newest committed observe receipt of the main conversation. */
function mainObserve(space: Workspace, session: Session): Recorded | undefined {
  const receipts = space.receipts(session).filter(value => 'reason' in value);
  return receipts.at(-1);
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

/** The newest committed observe receipt of one conversation id. */
function conversationObserve(records: ReadonlyMap<string, unknown>, conversationId: string): Recorded | undefined {
  const messages = conversationMessages(records, conversationId);
  for (const message of [...messages].reverse()) {
    if (message.role !== 'tool' || message.name !== 'conversation_observe') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && 'reason' in parsed) return parsed;
  }
  return undefined;
}

/** The consumed internal messages of one history. */
function internal(messages: readonly ConversationMessage[]): ConversationMessage[] {
  return messages.filter(message => message.content.includes(INTERNAL));
}

/** Whether one committed wait call is still admitted. */
function observeRunning(space: Workspace, session: Session, turnId: string): boolean {
  return [...space.records(session, 'call:').values()]
    .some(call => call.name === 'conversation_observe' && call.status === 'running' && call.turnId === turnId);
}

test('an accepted send wakes the observe before the target settles', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const sendGate = Promise.withResolvers<void>();
  const parkGate = Promise.withResolvers<void>();
  const targetGate = Promise.withResolvers<void>();
  t.after(() => {
    sendGate.resolve();
    parkGate.resolve();
    targetGate.resolve();
  });
  const parent = new Lane([createPair(), observeChild('last'), textResult('done')]);
  // A sends and then parks in its own sampling: the observer has no second
  // notification source, so the message wakeup is the only one it can get.
  const sender = new Lane([
    { gate: sendGate.promise, result: sendToParent('keep going') },
    { gate: parkGate.promise, result: endResult() },
  ]);
  const target = new Lane([{ gate: targetGate.promise, result: endResult() }]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  // The observer is registered; the sender only now has the message accepted.
  await until(() => (session.delegation?.waiters.length ?? 0) === 1);
  assert.equal(mainObserve(space, session), undefined);
  sendGate.resolve();
  await until(() => space.records(session, 'inbox:').size === 1);
  await until(() => mainObserve(space, session) !== undefined);
  const observed = mainObserve(space, session) as Recorded;
  const targetRecord = childRecord(space, session, 'audit');
  // The wait returns the message, not the target terminal: B is still working.
  assert.equal(observed.reason, 'message');
  const [item] = observed.items as Recorded[];
  assert.equal(item?.conversationId, targetRecord.conversationId);
  assert.equal(item?.status, 'working');
  assert.equal([...space.records(session, 'conversation:child:').values()]
    .find(record => record.conversationId === targetRecord.conversationId)?.status, 'working');
  // The wakeup only runs after the accepted receipt's batch is durable: the
  // inbox fact, the succeeded send call and its accepted receipt commit first.
  const [inboxId] = [...space.records(session, 'inbox:').keys()];
  const sendId = String(inboxId).slice('inbox:'.length);
  const accepted = space.journal(session).find(row => row.changes.some(change => change.id === inboxId));
  assert.ok(accepted !== undefined);
  assert.equal(accepted.changes.find(change => change.id === `call:${sendId}`)?.value.status, 'succeeded');
  assert.ok(accepted.changes.some(change => change.value.role === 'tool' && change.value.callRef === sendId));
  const observedSeq = commitSeq(space, session, change => /^message:\d+$/.test(change.id)
    && change.value.role === 'tool' && change.value.name === 'conversation_observe');
  assert.ok(observedSeq > accepted.seq);
  // The next boundary claims it once; the request carries the text once.
  await until(() => parent.streams >= 3);
  const carrying = protocol.requests.filter(request =>
    request.payload.messages[0]?.content.includes(PARENT_MARKER)
    && JSON.stringify(request.payload).includes('keep going'));
  assert.equal(carrying.length, 1);
  assert.deepEqual([...space.records(session, 'inbox:').values()].map(value => value.delivery), ['consumed']);
  parkGate.resolve();
  targetGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal(internal(mainMessages(session.journal.records)).length, 1);
});

test('a read revoked before the wake keeps the wait on the target', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const sendGate = Promise.withResolvers<void>();
  const targetGate = Promise.withResolvers<void>();
  t.after(() => {
    sendGate.resolve();
    targetGate.resolve();
  });
  const parent = new Lane([createPair(), observeChild('last'), textResult('done')]);
  const sender = new Lane([queryCall(), { gate: sendGate.promise, result: sendToParent('relay me') }, endResult()]);
  const target = new Lane([{ gate: targetGate.promise, result: endResult() }]);
  const authority = new Authority();
  // The admission is check one; the wakeup's recheck is check two and refuses.
  authority.denyFrom(2, 'doc:a');
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]]));
  const { session } = space.open(protocol, crypto.randomUUID(), authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => (session.delegation?.waiters.length ?? 0) === 1);
  sendGate.resolve();
  await until(() => space.records(session, 'inbox:').size === 1);
  await until(() => authority.checks >= 2);
  // The waiter rechecked, refused the message and registered again.
  await delay(30);
  assert.equal(mainObserve(space, session), undefined);
  const parentTurn = childRecord(space, session, 'audit').parent as Recorded;
  assert.equal(observeRunning(space, session, String(parentTurn.turnId)), true);
  assert.deepEqual([...space.records(session, 'inbox:').values()].map(value => value.delivery), ['pending']);
  // Not deliverable is not a terminal: the original wait still ends on B.
  targetGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'conversation-forbidden' });
  const observed = mainObserve(space, session) as Recorded;
  assert.equal(observed.reason, 'completed');
  assert.equal((observed.items as Recorded[])[0]?.status, 'completed');
  // The refused entry leaves through the failed terminal's existing path.
  assert.deepEqual([...space.records(session, 'inbox:').values()].map(value => value.delivery), ['discarded']);
  assert.equal(internal(mainMessages(session.journal.records)).length, 0);
});

test('a cold reopen delivers the pending message before the wait re-suspends', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const sessionId = crypto.randomUUID();
  const sendGate = Promise.withResolvers<void>();
  const parkGate = Promise.withResolvers<void>();
  const targetGate = Promise.withResolvers<void>();
  t.after(() => {
    sendGate.resolve();
    parkGate.resolve();
    targetGate.resolve();
  });
  const parent = new Lane([createPair(), observeChild('last')]);
  const sender = new Lane([
    queryCall(),
    { gate: sendGate.promise, result: sendToParent('hold this') },
    { gate: parkGate.promise, result: endResult() },
  ]);
  const target = new Lane([{ gate: targetGate.promise, result: endResult() }]);
  const authority = new Authority();
  authority.denyFrom(2, 'doc:a');
  const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]])), sessionId, authority.call);
  await first.session.submit('r1', 'go');
  await until(() => (first.session.delegation?.waiters.length ?? 0) === 1);
  sendGate.resolve();
  await until(() => space.records(first.session, 'inbox:').size === 1);
  await until(() => authority.checks >= 2);
  // Crash point: the message is accepted, the wait never left suspension.
  await delay(30);
  assert.equal(mainObserve(space, first.session), undefined);
  await first.server.close();
  // Cold open: the same frozen entry is now deliverable.
  authority.allow();
  const resumedParent = new Lane([textResult('resumed')]);
  const second = space.open(
    new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, new Lane([endResult()])], [AUDIT_MARKER, new Lane([endResult()])]])),
    sessionId,
    authority.call,
  );
  assert.equal(second.session.recover(), true);
  assert.deepEqual(await (await second.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: 'resumed' });
  const observed = mainObserve(space, second.session) as Recorded;
  // The pending message ends the resumed wait first, even though the target
  // was closed at restart; it is never re-suspended and waits for no terminal.
  assert.equal(observed.reason, 'message');
  assert.equal((observed.items as Recorded[])[0]?.status, 'failed');
  assert.deepEqual([...space.records(second.session, 'inbox:').values()].map(value => value.delivery), ['consumed']);
  assert.equal(internal(mainMessages(second.session.journal.records)).length, 1);
});

test('a parent turn message does not end a child wait', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  // The mail lookup is scoped to the wait's own conversation turn, not merely
  // to the conversation: another turn's pending entry is not deliverable here.
  const synthetic = {
    inbox: new Map<string, InboxRecord>([['entry', {
      messageId: 'entry',
      senderConversationId: 'main',
      targetKey: 'conversation',
      targetTurn: 'turn-earlier',
      content: 'old',
      delivery: 'pending',
      sources: [],
    }]]),
    port: { sourceDecision: () => true },
  } as unknown as DelegationState;
  const waiting = { journalKey: 'conversation', turnId: 'turn-later' } as Caller;
  assert.deepEqual(consumablePending(synthetic, waiting), []);
  const parentObserve = Promise.withResolvers<void>();
  const sendGate = Promise.withResolvers<void>();
  const deepGate = Promise.withResolvers<void>();
  t.after(() => {
    parentObserve.resolve();
    sendGate.resolve();
    deepGate.resolve();
  });
  const parent = new Lane([createPair(), { gate: parentObserve.promise, result: observeChild('last') }, textResult('done')]);
  const sender = new Lane([{ gate: sendGate.promise, result: sendToParent('from a') }, endResult()]);
  // B waits on its own grandchild before the parent starts waiting on B, so
  // B's wakeup is served first when A's message notifies every waiter.
  const child = new Lane([createCall('g', 'deep'), observeChild('last')]);
  const grandchild = new Lane([{ gate: deepGate.promise, result: endResult() }]);
  const protocol = new Router(new Map([
    [PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, child], [DEEP_MARKER, grandchild],
  ]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'conversation:child:').size >= 2);
  const childConversation = childRecord(space, session, 'audit');
  const childTurn = String(childConversation.turnId);
  await until(() => observeRunning(space, session, childTurn));
  await until(() => (session.delegation?.waiters.length ?? 0) === 1);
  parentObserve.resolve();
  await until(() => (session.delegation?.waiters.length ?? 0) === 2);
  sendGate.resolve();
  await until(() => mainObserve(space, session)?.reason === 'message');
  // The pending entry belongs to the parent turn: B's own wait re-registered
  // and has no receipt yet.
  assert.equal(conversationObserve(session.journal.records, String(childConversation.conversationId)), undefined);
  assert.equal(observeRunning(space, session, childTurn), true);
  deepGate.resolve();
  await until(() => conversationObserve(session.journal.records, String(childConversation.conversationId)) !== undefined);
  const observed = conversationObserve(session.journal.records, String(childConversation.conversationId)) as Recorded;
  // The child wait ends on its own target, never on the parent's mail.
  assert.equal(observed.reason, 'completed');
  assert.equal((observed.items as Recorded[])[0]?.status, 'completed');
  assert.equal(internal(conversationMessages(session.journal.records, String(childConversation.conversationId))).length, 0);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal(internal(mainMessages(session.journal.records)).length, 1);
  assert.deepEqual([...space.records(session, 'inbox:').values()].map(value => value.delivery), ['consumed']);
});

test('without a message the target terminal still completes the wait', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const targetGate = Promise.withResolvers<void>();
  t.after(() => targetGate.resolve());
  const parent = new Lane([createPair(), observeChild('last'), textResult('done')]);
  const sender = new Lane([endResult()]);
  const target = new Lane([{ gate: targetGate.promise, result: endResult() }]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => (session.delegation?.waiters.length ?? 0) === 1);
  assert.equal(mainObserve(space, session), undefined);
  targetGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const observed = mainObserve(space, session) as Recorded;
  assert.equal(observed.reason, 'completed');
  assert.equal((observed.items as Recorded[])[0]?.status, 'completed');
  assert.equal(space.records(session, 'inbox:').size, 0);
  assert.equal(internal(mainMessages(session.journal.records)).length, 0);
});

test('a rejected send wakes nobody and writes no entry', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const targetGate = Promise.withResolvers<void>();
  t.after(() => targetGate.resolve());
  const parent = new Lane([createPair(), observeChild('last'), textResult('done')]);
  const sender = new Lane([queryCall(), sendToParent('relay me'), endResult()]);
  const target = new Lane([{ gate: targetGate.promise, result: endResult() }]);
  const authority = new Authority();
  authority.denyFrom(1, 'doc:a');
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]]));
  const { session } = space.open(protocol, crypto.randomUUID(), authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => (session.delegation?.waiters.length ?? 0) === 1);
  await until(() => [...space.records(session, 'call:').values()]
    .some(call => call.name === 'conversation_message' && call.error !== undefined));
  const refused = [...space.records(session, 'call:').values()]
    .find(call => call.name === 'conversation_message' && call.error !== undefined) as Recorded;
  const error = refused.error as Recorded;
  // The receiver's current read refuses the frozen sources: one failed
  // coordination receipt, zero inbox facts, and the observer never woke.
  assert.equal(error.code, 'conversation-forbidden');
  assert.equal((error.details as Recorded).constraint, 'material-read');
  assert.equal(space.records(session, 'inbox:').size, 0);
  assert.equal(mainObserve(space, session), undefined);
  targetGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal((mainObserve(space, session) as Recorded).reason, 'completed');
  assert.equal(internal(mainMessages(session.journal.records)).length, 0);
});

test('wait false still returns the working snapshot', { timeout: 10000 }, async t => {
  const space = new Workspace(t);
  const firstGate = Promise.withResolvers<void>();
  const secondGate = Promise.withResolvers<void>();
  t.after(() => {
    firstGate.resolve();
    secondGate.resolve();
  });
  const parent = new Lane([createPair(), observeChildren(false), textResult('done')]);
  const sender = new Lane([{ gate: firstGate.promise, result: endResult() }]);
  const target = new Lane([{ gate: secondGate.promise, result: endResult() }]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, sender], [AUDIT_MARKER, target]]));
  const { session } = space.open(protocol, crypto.randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => mainObserve(space, session) !== undefined);
  const observed = mainObserve(space, session) as Recorded;
  // Both targets are still working: wait:false is still an immediate snapshot.
  assert.equal(observed.reason, 'snapshot');
  assert.deepEqual((observed.items as Recorded[]).map(item => item.status), ['working', 'working']);
  firstGate.resolve();
  secondGate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});
