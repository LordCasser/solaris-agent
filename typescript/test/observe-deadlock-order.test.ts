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

import { replaceCycleDecision } from '../src/core/conversation/delegation/waitGraph.js';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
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

function createCall(key: string): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target: 'probe', material: 'find it' })]);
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

  open(protocol: ProviderProtocol, sessionId: string): { server: AgentServer; session: Session } {
    const channel = defineInteractiveChannel({
      name: CHANNEL, version: '1', model: 'prov/text', instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 }, delegation: DELEGATION,
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER],
      authorize: () => true, resolveCredential: () => 'secret', protocol,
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
