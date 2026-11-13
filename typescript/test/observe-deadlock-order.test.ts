/** Admission order of conversation_observe(wait): cycle check before the running record.

    A blocking wait is validated and admitted in one synchronous decision.
    A cycle throws wait-deadlock and leaves no running coordination record.
    A crash prefix cut from a real journal — admitted, not yet completed —
    is rechecked on recover: a cycle is rejected, a clear wait is resumed. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { closeChild } from '../src/core/conversation/delegation/child.js';
import type { Child } from '../src/core/conversation/delegation/child.js';
import { runObserve } from '../src/core/conversation/delegation/observe.js';
import type { DelegationState } from '../src/core/conversation/delegation/state.js';
import type { ConversationEntry } from '../src/core/conversation/delegation/state.js';
import { deadlockTarget, notify, replaceCycleDecision } from '../src/core/conversation/delegation/waitGraph.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { Change } from '../src/storage/journal.js';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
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

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

function createCall(key: string, material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target: 'probe', material })]);
}

function safeParse(text: string): Recorded | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? value as Recorded : undefined;
  } catch {
    return undefined;
  }
}

function observeParent(): (request: ModelRequest) => ModelEvent {
  return request => {
    const match = PARENT_ID.exec(request.payload.messages[0].content);
    assert.ok(match !== null, 'the child prefix must name its parent');
    return toolResult(['conversation_observe', JSON.stringify({ conversationIds: [match[1]], wait: true })]);
  };
}

type Step = { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) };

class Lane {
  readonly steps: Step[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]) {
    this.steps = steps.map(step => ('result' in step ? step as Step : { result: step }));
  }

  stream(request: ModelRequest, _signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

async function *play(step: Step, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

async function *now(event: ModelEvent): AsyncGenerator<ModelEvent> {
  yield event;
}

async function *later(gate: Promise<void>, event: ModelEvent): AsyncGenerator<ModelEvent> {
  await gate;
  yield event;
}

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

class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-observe-order-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, sessionId: string, authorize: Authorize = () => true): { server: AgentServer; session: Session } {
    const channel = defineInteractiveChannel({
      name: CHANNEL, version: '1', model: 'prov/text', instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 }, delegation: DELEGATION,
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER],
      authorize, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL }) };
  }

  journal(session: Session): JournalLine[] {
    return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  }
}

async function until(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

function records(lines: readonly JournalLine[], prefix: string): Map<string, Recorded> {
  const latest = new Map<string, Recorded>();
  for (const row of lines) {
    for (const change of row.changes) {
      if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
    }
  }
  return latest;
}

/** Status revisions of one call, in commit order. */
function statuses(lines: readonly JournalLine[], callId: string): string[] {
  const found: string[] = [];
  for (const row of lines) {
    for (const change of row.changes) {
      if (change.id === callId && typeof change.value.status === 'string') found.push(change.value.status);
    }
  }
  return found;
}

/** Whether one committed call value is an admitted wait: running, with a prepared snapshot. */
function admittedRunning(value: Recorded): boolean {
  return value.status === 'running' && value.prepared !== null && value.prepared !== undefined;
}

/** Keep the real journal bytes through one committed seq; drop everything after. */
function cutAt(path: string, seq: number): void {
  const kept: string[] = [];
  for (const line of readFileSync(path, 'utf8').split('\n')) {
    if (line === '') continue;
    kept.push(line);
    if ((JSON.parse(line) as { seq: number }).seq === seq) {
      writeFileSync(path, `${kept.join('\n')}\n`);
      return;
    }
  }
  throw new Error(`journal has no seq ${seq}`);
}

function observeFacts(session: Session, conversationId: string): { name: string; status: string; code?: string; details?: Record<string, unknown> }[] {
  return session.toolFacts({ requestId: 'r1', conversationId }).items.filter(item => item.name === 'conversation_observe');
}

test('a wait that is not a cycle is admitted, then waited, with the same public facts', async t => {
  const space = new Workspace(t);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}']), textResult('done')]);
  const child = new Lane([toolResult(['end', '{"answer": "found"}'])]);
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const lines = space.journal(session);
  const calls = [...records(lines, 'call:').entries()].filter(([, call]) => call.name === 'conversation_observe');
  assert.equal(calls.length, 1);
  const [callId, call] = calls[0];
  assert.equal(call.status, 'succeeded');
  assert.deepEqual(statuses(lines, callId), ['running', 'succeeded']);
  const observed = session.messages({ limit: 200 }).messages
    .filter(message => message.role === 'tool' && message.name === 'conversation_observe')
    .map(message => safeParse(message.content))
    .find(value => value?.reason === 'completed');
  assert.ok(observed !== undefined);
  assert.equal((observed.items as Recorded[])[0]?.status, 'completed');
  const [fact] = observeFacts(session, MAIN_ID);
  assert.equal(fact.status, 'completed');
  assert.equal(fact.code, undefined);
});

test('a cycle throws wait-deadlock and never persists a running coordination call', async t => {
  const space = new Workspace(t);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}']), textResult('done')]);
  const child = new Lane([observeParent(), toolResult(['end', '{"answer": "ok"}'])]);
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), randomUUID());
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const lines = space.journal(session);
  const blocked = [...records(lines, 'call:').entries()]
    .find(([, call]) => call.name === 'conversation_observe' && (call.error as Recorded | undefined)?.code === 'wait-deadlock');
  assert.ok(blocked !== undefined);
  const [callId, call] = blocked;
  const childId = [...records(lines, 'conversation:child:').values()][0]?.conversationId;
  assert.equal(typeof childId, 'string');
  assert.equal(call.status, 'failed');
  assert.deepEqual((call.error as Recorded).details, {
    constraint: 'wait-cycle', conversationId: childId, targetConversationId: MAIN_ID,
  });
  const admitted = lines.flatMap(row => row.changes).filter(change => change.id === callId && admittedRunning(change.value));
  assert.equal(admitted.length, 0, 'a cycle must not persist a running coordination call');
  assert.equal(observeFacts(session, childId as string).some(fact => fact.status === 'running'), false);
  const [fact] = observeFacts(session, childId as string);
  assert.equal(fact.status, 'failed');
  assert.equal(fact.code, 'wait-deadlock');
  assert.deepEqual(fact.details, {
    constraint: 'wait-cycle', conversationId: childId, targetConversationId: MAIN_ID,
  });
});

test('a crash prefix of an admitted wait resumes when it is not a cycle', async t => {
  const space = new Workspace(t);
  const sessionId = randomUUID();
  const deepGate = Promise.withResolvers<void>();
  t.after(() => { deepGate.resolve(); });
  const parent = new Lane([createCall('c'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const nested: ProviderProtocol = {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      const parentId = PARENT_ID.exec(request.payload.messages[0]?.content ?? '')?.[1];
      if (parentId !== MAIN_ID) return later(deepGate.promise, toolResult(['end', '{"answer": "never"}']));
      if (!request.payload.messages.some(message => message.role === 'tool')) {
        return now(toolResult(['conversation_create', '{"key": "g", "target": "probe"}']));
      }
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [lastCreated(request)], wait: true })]));
    },
  };
  const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, nested]])), sessionId);
  await first.session.submit('r1', 'go');
  await until(() => [...records(space.journal(first.session), 'call:').values()]
    .filter(call => call.name === 'conversation_observe' && call.status === 'running').length === 2);
  const lines = space.journal(first.session);
  const admissions = admissionSeqs(lines);
  assert.equal(admissions.length, 2);
  const path = first.session.journal.path;
  await first.server.close();
  cutAt(path, Math.max(...admissions));
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "late"}'])]);
  const reopened = space.open(new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, resumedChild]])), sessionId);
  assert.equal(reopened.session.recover(), true);
  assert.deepEqual(await (await reopened.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: 'resumed' });
  const waits = [...records(space.journal(reopened.session), 'call:').values()].filter(call => call.name === 'conversation_observe');
  assert.deepEqual([...new Set(waits.map(call => call.status))], ['succeeded']);
  assert.equal(waits.some(call => (call.error as Recorded | undefined)?.code === 'wait-deadlock'), false);
});

test('a crash prefix of an admitted cycle is rejected as wait-deadlock, not resumed', async t => {
  const space = new Workspace(t);
  const sessionId = randomUUID();
  // The live path now refuses a cycle before admission, so it cannot leave
  // this crash window. The decision is replaced only long enough for the real
  // admit path to persist both waits; recovery runs with the graph walk restored.
  const previous = replaceCycleDecision(() => null);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([observeParent()]);
  let path = '';
  let callId = '';
  let childId = '';
  try {
    const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), sessionId);
    await first.session.submit('r1', 'go');
    await until(() => [...records(space.journal(first.session), 'call:').values()]
      .filter(call => call.name === 'conversation_observe' && admittedRunning(call)).length === 2);
    const lines = space.journal(first.session);
    const blocked = [...records(lines, 'call:').entries()].find(([, call]) => admittedRunning(call) && waitsOnMain(call));
    assert.ok(blocked !== undefined, 'the child wait must be admitted while the check is replaced');
    callId = blocked[0];
    const found = [...records(lines, 'conversation:child:').values()][0]?.conversationId;
    assert.equal(typeof found, 'string');
    childId = found as string;
    const admitted = admissionSeqs(lines);
    assert.equal(admitted.length, 2);
    path = first.session.journal.path;
    await first.server.close();
    cutAt(path, Math.max(...admitted));
  } finally {
    replaceCycleDecision(previous);
  }
  assert.equal(records(readJournal(path), 'call:').get(callId)?.status, 'running');
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "after"}'])]);
  const reopened = space.open(new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, resumedChild]])), sessionId);
  assert.equal(reopened.session.recover(), true);
  const submission = await reopened.session.submit('r1', 'ignored');
  await until(() => records(space.journal(reopened.session), 'call:').get(callId)?.status === 'failed');
  const rejected = records(space.journal(reopened.session), 'call:').get(callId) as Recorded;
  assert.equal((rejected.error as Recorded).code, 'wait-deadlock');
  assert.deepEqual((rejected.error as Recorded).details, {
    constraint: 'wait-cycle', conversationId: childId, targetConversationId: MAIN_ID,
  });
  assert.notEqual(rejected.status, 'running');
  const [fact] = observeFacts(reopened.session, childId).filter(item => item.code === 'wait-deadlock');
  assert.ok(fact !== undefined);
  assert.equal(fact.status, 'failed');
  assert.deepEqual(fact.details, {
    constraint: 'wait-cycle', conversationId: childId, targetConversationId: MAIN_ID,
  });
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'resumed' });
  assert.equal(records(space.journal(reopened.session), 'call:').get(callId)?.status, 'failed');
});

/** Seqs that first persisted an observe call as an admitted wait. */
function admissionSeqs(lines: readonly JournalLine[]): number[] {
  const seqs: number[] = [];
  const seen = new Set<string>();
  for (const row of lines) {
    for (const change of row.changes) {
      if (!change.id.startsWith('call:') || seen.has(change.id) || !admittedRunning(change.value)) continue;
      if (change.value.name !== 'conversation_observe') continue;
      seen.add(change.id);
      seqs.push(row.seq);
    }
  }
  return seqs;
}

function waitsOnMain(call: Recorded): boolean {
  const parsed = safeParse(String(call.rawArguments));
  return Array.isArray(parsed?.conversationIds) && (parsed.conversationIds as unknown[]).includes(MAIN_ID);
}

function lastCreated(request: ModelRequest): string {
  let found: string | undefined;
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') found = parsed.conversationId;
  }
  assert.ok(found !== undefined, 'no create receipt in the caller history');
  return found;
}

function readJournal(path: string): JournalLine[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

/** Seqs of one committed change id, in journal order. */
function seqsOf(lines: readonly JournalLine[], id: string): number[] {
  return lines.filter(row => row.changes.some(change => change.id === id)).map(row => row.seq);
}

/** The first commit seq that stored one status for a call. */
function statusSeq(lines: readonly JournalLine[], id: string, status: string): number {
  for (const row of lines) {
    for (const change of row.changes) {
      if (change.id === id && change.value.status === status) return row.seq;
    }
  }
  throw new Error(`missing ${status} for ${id}`);
}

function childByKey(state: DelegationState, key: string): Child {
  const child = [...state.children.values()].find(item => item.record.delegationKey === key);
  assert.ok(child !== undefined, `missing child ${key}`);
  return child;
}

/** Model-visible observe receipts, parsed from committed tool messages. */
function observeReceipts(lines: readonly JournalLine[]): Recorded[] {
  return lines.flatMap(row => row.changes)
    .filter(change => change.value.role === 'tool' && change.value.name === 'conversation_observe')
    .map(change => safeParse(String(change.value.content)))
    .filter((value): value is Recorded => value !== undefined);
}

test('recovery of an admitted cycle with readable mail completes as message, not wait-deadlock', async t => {
  const space = new Workspace(t);
  const sessionId = randomUUID();
  const previous = replaceCycleDecision(() => null);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([observeParent()]);
  let path = '';
  let callId = '';
  let childId = '';
  try {
    const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), sessionId);
    await first.session.submit('r1', 'go');
    await until(() => [...records(space.journal(first.session), 'call:').values()]
      .filter(call => call.name === 'conversation_observe' && admittedRunning(call)).length === 2);
    const lines = space.journal(first.session);
    const blocked = [...records(lines, 'call:').entries()].find(([, call]) => admittedRunning(call) && waitsOnMain(call));
    assert.ok(blocked !== undefined, 'the child wait must be admitted while the check is replaced');
    callId = blocked[0];
    const state = first.session.delegation;
    assert.ok(state !== null);
    const waiting = [...state.children.values()][0];
    assert.ok(waiting !== undefined);
    childId = waiting.record.conversationId;
    const messageId = randomUUID();
    // The inbox commits while the admitted wait is still running. No wakeup is
    // signaled, so the receipt stays unwritten and recovery sees the mail.
    state.commit([{
      id: `inbox:${messageId}`,
      value: {
        messageId,
        senderConversationId: MAIN_ID,
        targetKey: waiting.record.key,
        targetTurn: waiting.record.turnId,
        content: 'already readable',
        delivery: 'pending',
        sources: [],
      },
    }]);
    const inboxSeq = seqsOf(space.journal(first.session), `inbox:${messageId}`);
    assert.equal(inboxSeq.length, 1);
    assert.equal(records(space.journal(first.session), 'call:').get(callId)?.status, 'running');
    path = first.session.journal.path;
    await first.server.close();
    cutAt(path, inboxSeq[0]);
  } finally {
    replaceCycleDecision(previous);
  }
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "after"}'])]);
  const reopened = space.open(new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, resumedChild]])), sessionId);
  assert.equal(reopened.session.recover(), true);
  assert.deepEqual(await (await reopened.session.submit('r1', 'ignored')).wait(), { status: 'completed', output: 'resumed' });
  const lines = space.journal(reopened.session);
  const restored = records(lines, 'call:').get(callId);
  assert.ok(restored !== undefined);
  assert.equal(restored.status, 'succeeded');
  assert.equal((restored.evidence as { value?: { reason?: string } } | undefined)?.value?.reason, 'message');
  assert.equal(observeReceipts(lines).some(receipt => receipt.reason === 'message'), true);
  assert.equal([...records(lines, 'call:').values()].some(call => (call.error as Recorded | undefined)?.code === 'wait-deadlock'), false);
  assert.equal(observeFacts(reopened.session, childId).some(fact => fact.code === 'wait-deadlock'), false);
});

test('a committed wait receipt does not regain edges when a target is working again', async t => {
  const space = new Workspace(t);
  const holdB = Promise.withResolvers<void>();
  const holdC = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { holdB.resolve(); holdC.resolve(); holdMain.resolve(); });
  const parent = new Lane([
    createCall('b', 'role=b'),
    createCall('c', 'role=c'),
    request => {
      const [firstId, secondId] = createdIds(request);
      return toolResult(['conversation_create', JSON.stringify({
        key: 'a', target: 'probe', material: `role=a ${firstId} ${secondId}`,
      })]);
    },
    { gate: holdMain.promise, result: textResult('done') },
  ]);
  const children: ProviderProtocol = {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      const blob = request.payload.messages.map(message => message.content).join('\n');
      if (blob.includes('role=b')) return later(holdB.promise, toolResult(['end', '{"answer": "b"}']));
      if (blob.includes('role=c')) return later(holdC.promise, toolResult(['end', '{"answer": "c"}']));
      const ids = /role=a (\S+) (\S+)/.exec(blob);
      assert.ok(ids !== null, 'A must be told the sibling ids');
      if (request.payload.messages.some(message => message.role === 'tool')) {
        return now(toolResult(['end', '{"answer": "a"}']));
      }
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [ids[1], ids[2]], wait: true })]));
    },
  };
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, children]])), randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => [...records(space.journal(session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && admittedRunning(call)));
  const state = session.delegation;
  assert.ok(state !== null);
  const waiter = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const finished = childByKey(state, 'c');
  const admitted = [...records(space.journal(session), 'call:').entries()]
    .find(([, call]) => call.name === 'conversation_observe' && admittedRunning(call));
  assert.ok(admitted !== undefined);
  const [callId, admittedCall] = admitted;
  assert.ok(String(admittedCall.rawArguments).includes(sibling.record.conversationId));
  assert.ok(String(admittedCall.rawArguments).includes(finished.record.conversationId));
  // C has finished, but A's receipt is not committed yet. The A→B edge is
  // still there: target status is not an end fact of A's wait.
  closeChild(state, finished, 'completed');
  assert.equal(finished.record.status, 'completed');
  assert.equal(records(space.journal(session), 'call:').get(callId)?.status, 'running');
  const caller = state.find(sibling.record.conversationId);
  const target = state.find(waiter.record.conversationId);
  assert.ok(caller !== undefined && target !== undefined);
  assert.notEqual(deadlockTarget(state, caller, [target]), null);
  await until(() => records(space.journal(session), 'call:').get(callId)?.status === 'succeeded');
  assert.equal(deadlockTarget(state, caller, [target]), null);
  const completed = { ...finished.record };
  state.commit([{ id: completed.key, value: { ...completed, status: 'working' } }]);
  assert.equal(finished.record.status, 'working');
  assert.equal(records(space.journal(session), 'call:').get(callId)?.status, 'succeeded');
  assert.equal(deadlockTarget(state, caller, [target]), null, 'a committed callRef must not grow edges again');
  state.commit([{ id: completed.key, value: completed }]);
  assert.equal(finished.record.status, 'completed');
  holdB.resolve();
  holdC.resolve();
  holdMain.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal([...records(space.journal(session), 'call:').values()]
    .some(call => (call.error as Recorded | undefined)?.code === 'wait-deadlock'), false);
});

test('a cycle whose release is not committed is still wait-deadlock', async t => {
  const space = new Workspace(t);
  const sessionId = randomUUID();
  const real = replaceCycleDecision(() => null);
  const parent = new Lane([createCall('a'), toolResult(['conversation_observe', '{"wait": true}'])]);
  const child = new Lane([observeParent()]);
  let path = '';
  let callId = '';
  let childId = '';
  try {
    const first = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])), sessionId);
    await first.session.submit('r1', 'go');
    await until(() => [...records(space.journal(first.session), 'call:').values()]
      .filter(call => call.name === 'conversation_observe' && admittedRunning(call)).length === 2);
    const state = first.session.delegation;
    assert.ok(state !== null);
    assert.equal(state.inbox.size, 0);
    const waiting = [...state.children.values()][0];
    assert.ok(waiting !== undefined);
    assert.equal(waiting.record.status, 'working');
    const caller = state.find(waiting.record.conversationId);
    const target = state.find(MAIN_ID);
    assert.ok(caller !== undefined && target !== undefined && target.status === 'working');
    assert.notEqual(real(state, caller, [target]), null);
    const lines = space.journal(first.session);
    const blocked = [...records(lines, 'call:').entries()].find(([, call]) => admittedRunning(call) && waitsOnMain(call));
    assert.ok(blocked !== undefined);
    callId = blocked[0];
    childId = waiting.record.conversationId;
    const admitted = admissionSeqs(lines);
    assert.equal(admitted.length, 2);
    path = first.session.journal.path;
    await first.server.close();
    cutAt(path, Math.max(...admitted));
  } finally {
    replaceCycleDecision(real);
  }
  const resumedParent = new Lane([textResult('resumed')]);
  const resumedChild = new Lane([toolResult(['end', '{"answer": "after"}'])]);
  const reopened = space.open(new Router(new Map([[PARENT_MARKER, resumedParent], [CHILD_MARKER, resumedChild]])), sessionId);
  assert.equal(reopened.session.recover(), true);
  const submission = await reopened.session.submit('r1', 'ignored');
  await until(() => records(space.journal(reopened.session), 'call:').get(callId)?.status === 'failed');
  const rejected = records(space.journal(reopened.session), 'call:').get(callId) as Recorded;
  assert.equal((rejected.error as Recorded).code, 'wait-deadlock');
  assert.deepEqual((rejected.error as Recorded).details, {
    constraint: 'wait-cycle', conversationId: childId, targetConversationId: MAIN_ID,
  });
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'resumed' });
});

const HIDDEN_SOURCE = 'source:hidden';

/** One sibling pair: A has admitted a wait on B, and B has not answered yet. */
async function admittedSiblingWait(t: TestContext, holdB: PromiseWithResolvers<void>, holdAfter: PromiseWithResolvers<void>, holdMain: PromiseWithResolvers<void>, authorize: Authorize = () => true): Promise<{
  space: Workspace;
  session: Session;
  submission: Awaited<ReturnType<Session['submit']>>;
  aId: { current: string };
}> {
  const space = new Workspace(t);
  const aId = { current: '' };
  const parent = new Lane([
    createCall('b', 'role=b'),
    request => toolResult(['conversation_create', JSON.stringify({
      key: 'a', target: 'probe', material: `role=a ${firstCreated(request)}`,
    })]),
    { gate: holdMain.promise, result: textResult('done') },
  ]);
  const children: ProviderProtocol = {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      const blob = request.payload.messages.map(message => message.content).join('\n');
      const answered = request.payload.messages.some(message => message.role === 'tool');
      if (blob.includes('role=b')) {
        if (!answered) {
          return (async function *(): AsyncGenerator<ModelEvent> {
            await holdB.promise;
            yield toolResult(['conversation_observe', JSON.stringify({ conversationIds: [aId.current], wait: true })]);
          })();
        }
        return later(holdAfter.promise, toolResult(['end', '{"answer": "b"}']));
      }
      const ids = /role=a (\S+)/.exec(blob);
      assert.ok(ids !== null, 'A must be told B');
      if (answered) return later(holdAfter.promise, toolResult(['end', '{"answer": "a"}']));
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [ids[1]], wait: true })]));
    },
  };
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, children]])), randomUUID(), authorize);
  const submission = await session.submit('r1', 'go');
  await until(() => [...records(space.journal(session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && admittedRunning(call)));
  const state = session.delegation;
  assert.ok(state !== null);
  aId.current = childByKey(state, 'a').record.conversationId;
  return { space, session, submission, aId };
}

function releaseHolds(...holds: PromiseWithResolvers<void>[]): void {
  for (const hold of holds) hold.resolve();
}

/** The observe call whose arguments name one target, if it has been committed. */
function observeOn(lines: readonly JournalLine[], targetId: string): Recorded | undefined {
  return [...records(lines, 'call:').values()].find(call =>
    call.name === 'conversation_observe' && String(call.rawArguments).includes(targetId));
}

test('a revocable message read does not drop the edge that hides a real cycle', async t => {
  const holdB = Promise.withResolvers<void>();
  const holdAfter = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { releaseHolds(holdB, holdAfter, holdMain); });
  // The graph walk is the only window in which this source reads as allowed.
  // A's own checks, before and after that walk, are a decided denial.
  let graphAllowsRead = false;
  const { space, session, submission } = await admittedSiblingWait(t, holdB, holdAfter, holdMain, access => {
    if (access.action === 'read' && access.sources?.includes(HIDDEN_SOURCE)) return graphAllowsRead;
    return true;
  });
  const state = session.delegation;
  assert.ok(state !== null);
  const waiting = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const messageId = randomUUID();
  state.commit([{
    id: `inbox:${messageId}`,
    value: {
      messageId,
      senderConversationId: MAIN_ID,
      targetKey: waiting.record.key,
      targetTurn: waiting.record.turnId,
      content: 'not readable yet',
      delivery: 'pending',
      sources: [HIDDEN_SOURCE],
    },
  }]);
  notify(state);
  await until(() => state.waiters.length === 1
    && [...records(space.journal(session), 'call:').values()].some(call => call.name === 'conversation_observe' && admittedRunning(call))
    && sibling.record.status === 'working');
  let decide = (_state: DelegationState, _caller: ConversationEntry, _targets: readonly ConversationEntry[]): ConversationEntry | null => null;
  const previous = replaceCycleDecision((current, caller, targets) => {
    graphAllowsRead = true;
    try {
      return decide(current, caller, targets);
    } finally {
      graphAllowsRead = false;
    }
  });
  decide = previous;
  try {
    holdB.resolve();
    await until(() => {
      const call = observeOn(space.journal(session), waiting.record.conversationId);
      return call?.status === 'running' || call?.status === 'failed';
    });
  } finally {
    replaceCycleDecision(previous);
  }
  notify(state);
  // The wake removes each waiter and re-registers only after the recheck.
  // Yield once so the probe sees that settled set, not the pre-wake list.
  await delay(0);
  const caller = state.find(sibling.record.conversationId);
  const target = state.find(waiting.record.conversationId);
  assert.ok(caller !== undefined && target !== undefined);
  const blocked = observeOn(space.journal(session), waiting.record.conversationId);
  const kept = observeOn(space.journal(session), sibling.record.conversationId);
  assert.ok(blocked !== undefined && kept !== undefined);
  const probe = {
    bothObserveStillRunning: kept.status === 'running' && blocked.status === 'running',
    waiters: state.waiters.length,
    cycleNowDetectable: deadlockTarget(state, caller, [target]) !== null,
    deadline: state.port.deadlineFor(waiting.record.requestId) ?? null,
  };
  assert.equal(probe.bothObserveStillRunning, false, JSON.stringify(probe));
  assert.equal(probe.deadline, null);
  assert.notEqual(probe.waiters, 2, JSON.stringify(probe));
  assert.equal(blocked.status, 'failed');
  assert.equal((blocked.error as Recorded).code, 'wait-deadlock');
  assert.deepEqual((blocked.error as Recorded).details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiting.record.conversationId,
  });
  assert.equal(kept.status, 'running');
  const [fact] = observeFacts(session, sibling.record.conversationId).filter(item => item.code === 'wait-deadlock');
  assert.ok(fact !== undefined);
  assert.equal(fact.status, 'failed');
  assert.deepEqual(fact.details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiting.record.conversationId,
  });
  releaseHolds(holdAfter, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('admission commits a satisfied wait before accepting the next waiter', async t => {
  const space = new Workspace(t);
  const holdB = Promise.withResolvers<void>();
  const holdC = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { releaseHolds(holdB, holdC, holdMain); });
  const parent = new Lane([
    createCall('b', 'role=b'),
    createCall('c', 'role=c'),
    request => {
      const [firstId, secondId] = createdIds(request);
      return toolResult(['conversation_create', JSON.stringify({
        key: 'a', target: 'probe', material: `role=a ${firstId} ${secondId}`,
      })]);
    },
    { gate: holdMain.promise, result: textResult('done') },
  ]);
  const children: ProviderProtocol = {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      const blob = request.payload.messages.map(message => message.content).join('\n');
      if (blob.includes('role=b')) return later(holdB.promise, toolResult(['end', '{"answer": "b"}']));
      if (blob.includes('role=c')) return later(holdC.promise, toolResult(['end', '{"answer": "c"}']));
      const ids = /role=a (\S+) (\S+)/.exec(blob);
      assert.ok(ids !== null, 'A must be told the sibling ids');
      if (request.payload.messages.some(message => message.role === 'tool')) {
        return now(toolResult(['end', '{"answer": "a"}']));
      }
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [ids[1], ids[2]], wait: true })]));
    },
  };
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, children]])), randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => [...records(space.journal(session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && admittedRunning(call)));
  const state = session.delegation;
  assert.ok(state !== null);
  const waiter = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const finished = childByKey(state, 'c');
  const admitted = [...records(space.journal(session), 'call:').entries()]
    .find(([, call]) => call.name === 'conversation_observe' && admittedRunning(call));
  assert.ok(admitted !== undefined);
  const [callId] = admitted;
  // Keep A's own waiter parked so the receipt below is written by B's
  // admission, not by A waking from C's terminal.
  const parked = state.waiters.splice(0, state.waiters.length);
  closeChild(state, finished, 'completed');
  assert.equal(finished.record.status, 'completed');
  assert.equal(records(space.journal(session), 'call:').get(callId)?.status, 'running');
  const caller = state.find(sibling.record.conversationId);
  const target = state.find(waiter.record.conversationId);
  assert.ok(caller !== undefined && target !== undefined);
  assert.notEqual(deadlockTarget(state, caller, [target]), null, 'the edge stays until A\'s own receipt commits');
  const probeRef = `obs_${randomUUID()}`;
  const pending = runObserve(
    state,
    sibling.caller(),
    { callRef: probeRef, id: probeRef, name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: [waiter.record.conversationId], wait: true }) },
    { conversationIds: [waiter.record.conversationId], wait: true },
  );
  const lines = space.journal(session);
  const settledAt = statusSeq(lines, callId, 'succeeded');
  const admittedAt = statusSeq(lines, `call:${probeRef}`, 'running');
  assert.ok(settledAt < admittedAt, 'A\'s completion receipt must commit before B is admitted');
  assert.equal((records(lines, 'call:').get(callId)?.evidence as { value?: { reason?: string } } | undefined)?.value?.reason, 'completed');
  assert.equal([...records(lines, 'call:').values()].some(call => (call.error as Recorded | undefined)?.code === 'wait-deadlock'), false);
  state.waiters.push(...parked);
  notify(state);
  releaseHolds(holdB, holdC, holdMain);
  const observed = await pending;
  assert.equal(observed.reason, 'completed');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  assert.equal([...records(space.journal(session), 'call:').values()]
    .some(call => (call.error as Recorded | undefined)?.code === 'wait-deadlock'), false);
});

test('a satisfied wait whose receipt cannot commit still blocks the sibling', async t => {
  const space = new Workspace(t);
  const holdB = Promise.withResolvers<void>();
  const holdC = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { releaseHolds(holdB, holdC, holdMain); });
  const parent = new Lane([
    createCall('b', 'role=b'),
    createCall('c', 'role=c'),
    request => {
      const [firstId, secondId] = createdIds(request);
      return toolResult(['conversation_create', JSON.stringify({
        key: 'a', target: 'probe', material: `role=a ${firstId} ${secondId}`,
      })]);
    },
    { gate: holdMain.promise, result: textResult('done') },
  ]);
  const children: ProviderProtocol = {
    stream(request: ModelRequest, _signal: AbortSignal): AsyncIterable<ModelEvent> {
      const blob = request.payload.messages.map(message => message.content).join('\n');
      if (blob.includes('role=b')) return later(holdB.promise, toolResult(['end', '{"answer": "b"}']));
      if (blob.includes('role=c')) return later(holdC.promise, toolResult(['end', '{"answer": "c"}']));
      const ids = /role=a (\S+) (\S+)/.exec(blob);
      assert.ok(ids !== null, 'A must be told the sibling ids');
      if (request.payload.messages.some(message => message.role === 'tool')) {
        return now(toolResult(['end', '{"answer": "a"}']));
      }
      return now(toolResult(['conversation_observe', JSON.stringify({ conversationIds: [ids[1], ids[2]], wait: true })]));
    },
  };
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, children]])), randomUUID());
  const submission = await session.submit('r1', 'go');
  await until(() => [...records(space.journal(session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && admittedRunning(call)));
  const state = session.delegation;
  assert.ok(state !== null);
  const waiter = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const finished = childByKey(state, 'c');
  const admitted = [...records(space.journal(session), 'call:').entries()]
    .find(([, call]) => call.name === 'conversation_observe' && admittedRunning(call));
  assert.ok(admitted !== undefined);
  const [callId] = admitted;
  const parked = state.waiters.splice(0, state.waiters.length);
  const commit = state.commit.bind(state);
  state.commit = (changes: readonly Change[]) => {
    if (changes.some(change => change.id === callId && change.value !== null && typeof change.value === 'object' && (change.value as Recorded).status === 'succeeded')) {
      throw new ServiceError('storage-failed');
    }
    commit(changes);
  };
  let error: unknown;
  const probeRef = `obs_${randomUUID()}`;
  try {
    closeChild(state, finished, 'completed');
    assert.equal(records(space.journal(session), 'call:').get(callId)?.status, 'running');
    await runObserve(
      state,
      sibling.caller(),
      { callRef: probeRef, id: probeRef, name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: [waiter.record.conversationId], wait: true }) },
      { conversationIds: [waiter.record.conversationId], wait: true },
    );
  } catch (caught) {
    error = caught;
  } finally {
    state.commit = commit;
    state.waiters.push(...parked);
  }
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, 'wait-deadlock');
  assert.equal(error.status, 409);
  assert.deepEqual(error.details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiter.record.conversationId,
  });
  assert.equal(records(space.journal(session), 'call:').get(callId)?.status, 'running');
  assert.equal(records(space.journal(session), 'call:').has(`call:${probeRef}`), false);
  notify(state);
  releaseHolds(holdB, holdC, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('a sibling cycle with neither release is still wait-deadlock', async t => {
  const holdB = Promise.withResolvers<void>();
  const holdAfter = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { releaseHolds(holdB, holdAfter, holdMain); });
  const { space, session, submission } = await admittedSiblingWait(t, holdB, holdAfter, holdMain);
  const state = session.delegation;
  assert.ok(state !== null);
  assert.equal(state.inbox.size, 0);
  const waiting = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  assert.equal(waiting.record.status, 'working');
  assert.equal(sibling.record.status, 'working');
  holdB.resolve();
  await until(() => observeOn(space.journal(session), waiting.record.conversationId)?.status === 'failed');
  const blocked = observeOn(space.journal(session), waiting.record.conversationId) as Recorded;
  assert.equal((blocked.error as Recorded).code, 'wait-deadlock');
  assert.deepEqual((blocked.error as Recorded).details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiting.record.conversationId,
  });
  assert.equal([...records(space.journal(session), 'call:').values()]
    .filter(call => call.name === 'conversation_observe' && admittedRunning(call)).length, 1);
  const [fact] = observeFacts(session, sibling.record.conversationId).filter(item => item.code === 'wait-deadlock');
  assert.ok(fact !== undefined);
  assert.equal(fact.status, 'failed');
  assert.deepEqual(fact.details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiting.record.conversationId,
  });
  releaseHolds(holdAfter, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

function firstCreated(request: ModelRequest): string {
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') return parsed.conversationId;
  }
  throw new Error('no create receipt in the caller history');
}

function createdIds(request: ModelRequest): string[] {
  const ids: string[] = [];
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const parsed = safeParse(message.content);
    if (parsed !== undefined && typeof parsed.conversationId === 'string') ids.push(parsed.conversationId);
  }
  assert.equal(ids.length >= 2, true, 'both sibling creates must be receipted');
  return ids;
}
