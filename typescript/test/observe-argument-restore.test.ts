/** Admitted observe arguments: a referenced raw string still names its wait.

    The live admission stores the model's original text. These tests replace
    that text with an `argumentsRef` marker — the shape a later write path
    would persist — and require the wait graph, the execute recheck and a
    resume to read the original back. A missing artifact is a corrupt
    session, not a silent wait for every child. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { resumeWait } from '../src/core/conversation/delegation/observe.js';
import type { Child } from '../src/core/conversation/delegation/child.js';
import type { DelegationState } from '../src/core/conversation/delegation/state.js';
import { suspendedCall } from '../src/core/conversation/delegation/state.js';
import { blockingTargets } from '../src/core/conversation/delegation/waitGraph.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { referenceArguments } from '../src/core/tool/arguments.js';
import { artifactsDirOf } from '../src/core/tool/evidence.js';
import type { CallRecord } from '../src/core/tool/records.js';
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
const OVERSIZE = 70 * 1024;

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

class Lane {
  readonly steps: { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) }[];

  constructor(steps: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) })[]) {
    this.steps = steps.map(step => ('result' in step ? step : { result: step }));
  }

  stream(request: ModelRequest, _signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    return play(step, request);
  }
}

async function *play(step: { gate?: Promise<void>; result: ModelEvent | ((request: ModelRequest) => ModelEvent) }, request: ModelRequest): AsyncGenerator<ModelEvent> {
  if (step.gate !== undefined) await step.gate;
  yield typeof step.result === 'function' ? step.result(request) : step.result;
}

/** Yield one event after `gate`. `build` runs only once the gate opens. */
async function *after(gate: Promise<void>, build: () => ModelEvent): AsyncGenerator<ModelEvent> {
  await gate;
  yield build();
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
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-observe-args-'));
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

async function until(check: () => boolean, label = 'condition not reached in time'): Promise<void> {
  const deadline = Date.now() + 2000;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(label);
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

function admittedRunning(value: Recorded): boolean {
  return value.status === 'running' && value.prepared !== null && value.prepared !== undefined;
}

function childByKey(state: DelegationState, key: string): Child {
  const child = [...state.children.values()].find(item => item.record.delegationKey === key);
  assert.ok(child !== undefined, `missing child ${key}`);
  return child;
}

function releaseHolds(...holds: PromiseWithResolvers<void>[]): void {
  for (const hold of holds) hold.resolve();
}

function firstCreated(request: ModelRequest): string {
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    const value: unknown = JSON.parse(message.content);
    if (typeof value === 'object' && value !== null && typeof (value as { conversationId?: unknown }).conversationId === 'string') {
      return (value as { conversationId: string }).conversationId;
    }
  }
  throw new Error('no create receipt in the caller history');
}

function labelOf(state: DelegationState, key: string): string {
  if (key === 'conversation') return 'main';
  return state.children.get(key)?.record.delegationKey ?? key;
}

/** Parent joins plus the explicit targets of each admitted wait. */
function graphOf(state: DelegationState): { joins: Record<string, string[]>; waits: Record<string, string[]> } {
  const joins: Record<string, string[]> = {};
  const waits: Record<string, string[]> = {};
  for (const child of state.children.values()) {
    if (child.record.status !== 'working') continue;
    const parent = labelOf(state, child.record.parent.conversationKey);
    const edge = joins[parent] ?? [];
    edge.push(child.record.delegationKey);
    joins[parent] = edge;
    const call = suspendedCall(state, child.caller());
    if (call === undefined) continue;
    waits[child.record.delegationKey] = blockingTargets(state, child.caller(), call.rawArguments)
      .map(entry => labelOf(state, entry.key));
  }
  for (const group of [joins, waits]) {
    for (const key of Object.keys(group)) group[key].sort();
  }
  return { joins, waits };
}

function kind(item: unknown, original: string, marker: string): string {
  if (item === original) return `original:${original.length}`;
  if (item === marker) return `marker:${marker.length}`;
  if (typeof item === 'string' && item.includes('argumentsRef')) return `marker-like:${item.length}`;
  if (typeof item === 'string') return `other:${item.length}`;
  return `other:${typeof item}`;
}

function observeNaming(lines: readonly JournalLine[], targetId: string): Recorded | undefined {
  return [...records(lines, 'call:').values()].find(call =>
    call.name === 'conversation_observe' && String(call.rawArguments).includes(targetId));
}

/** Pad a legal observe string until persisting it yields an argumentsRef marker. */
function referenced(raw: string, artifactsDir: string): { original: string; marker: string } {
  const original = `${' '.repeat(OVERSIZE)}${raw.trim()}`;
  const marker = referenceArguments(original, artifactsDir);
  assert.notEqual(marker, original);
  assert.match(marker, /^\{"argumentsRef":"[0-9a-f]{64}","bytes":\d+\}$/);
  return { original, marker };
}

function replaceArguments(state: DelegationState, id: string, call: Recorded, rawArguments: string): Recorded {
  state.commit([{ id, value: { ...call, rawArguments } }]);
  return { ...call, rawArguments };
}

type Admitted = {
  space: Workspace;
  session: Session;
  submission: Awaited<ReturnType<Session['submit']>>;
  state: DelegationState;
  holdB: PromiseWithResolvers<void>;
  holdAfter: PromiseWithResolvers<void>;
  holdMain: PromiseWithResolvers<void>;
  /** The argument text A actually submitted, before any test replacement. */
  submitted: string;
};

/** A has admitted a wait on B. B's answer is built only after `holdB` opens. */
async function admitSiblingWait(t: TestContext, authorize: Authorize, answerB: (siblingId: string) => ModelEvent, observeArguments?: (siblingId: string) => string): Promise<Admitted> {
  const space = new Workspace(t);
  const holdB = Promise.withResolvers<void>();
  const holdAfter = Promise.withResolvers<void>();
  const holdMain = Promise.withResolvers<void>();
  t.after(() => { releaseHolds(holdB, holdAfter, holdMain); });
  const sibling = { current: '' };
  let submitted = '';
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
        if (!answered) return after(holdB.promise, () => answerB(sibling.current));
        return after(holdAfter.promise, () => toolResult(['end', '{"answer": "b"}']));
      }
      const ids = /role=a (\S+)/.exec(blob);
      assert.ok(ids !== null, 'A must be told B');
      if (answered) return after(holdAfter.promise, () => toolResult(['end', '{"answer": "a"}']));
      const raw = observeArguments?.(ids[1]) ?? JSON.stringify({ conversationIds: [ids[1]], wait: true });
      submitted = raw;
      return (async function *(): AsyncGenerator<ModelEvent> {
        yield toolResult(['conversation_observe', raw]);
      })();
    },
  };
  const { session } = space.open(new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, children]])), randomUUID(), authorize);
  const submission = await session.submit('r1', 'go');
  await until(() => [...records(space.journal(session), 'call:').values()]
    .some(call => call.name === 'conversation_observe' && admittedRunning(call)));
  const state = session.delegation;
  assert.ok(state !== null);
  sibling.current = childByKey(state, 'a').record.conversationId;
  assert.notEqual(submitted, '');
  return { space, session, submission, state, holdB, holdAfter, holdMain, submitted };
}

function admittedCall(session: Session): { id: string; call: Recorded } {
  const found = [...records(readJournal(session), 'call:').entries()]
    .find(([, call]) => call.name === 'conversation_observe' && admittedRunning(call));
  assert.ok(found !== undefined, 'missing admitted observe');
  return { id: found[0], call: found[1] };
}

function readJournal(session: Session): JournalLine[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

test('a referenced mutual wait is still a deadlock and reauthorizes the original text', async t => {
  const seen: unknown[] = [];
  let phase = false;
  let original = '';
  let marker = '';
  const admitted = await admitSiblingWait(t, access => {
    if (!phase || access.action !== 'execute' || access.tool?.name !== 'conversation_observe') return true;
    seen.push(access.tool.arguments);
    return access.tool.arguments !== original;
  }, siblingId => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [siblingId], wait: true })]));
  const { session, state, holdB, holdAfter, holdMain, submission } = admitted;
  const waiting = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const { id, call } = admittedCall(session);
  const stored = referenced(String(call.rawArguments), artifactsDirOf(session.journal.path));
  original = stored.original;
  marker = stored.marker;
  replaceArguments(state, id, call, marker);
  const graph = graphOf(state);
  const messageId = randomUUID();
  state.commit([{
    id: `inbox:${messageId}`,
    value: {
      messageId,
      senderConversationId: MAIN_ID,
      targetKey: waiting.record.key,
      targetTurn: waiting.record.turnId,
      content: 'readable',
      delivery: 'pending',
      sources: [],
    },
  }]);
  phase = true;
  holdB.resolve();
  await until(() => {
    const blocked = observeNaming(readJournal(session), waiting.record.conversationId);
    return blocked?.status === 'failed' || blocked?.status === 'running';
  }, `graph ${JSON.stringify(graph)} auth ${seen.map(item => kind(item, original, marker)).join('|')}`);
  const blocked = observeNaming(readJournal(session), waiting.record.conversationId);
  assert.ok(blocked !== undefined);
  const kinds = seen.map(item => kind(item, original, marker)).join('|');
  assert.equal(blocked.status, 'failed', `graph ${JSON.stringify(graph)} auth ${kinds}`);
  assert.equal((blocked.error as Recorded).code, 'wait-deadlock');
  assert.deepEqual((blocked.error as Recorded).details, {
    constraint: 'wait-cycle',
    conversationId: sibling.record.conversationId,
    targetConversationId: waiting.record.conversationId,
  });
  assert.deepEqual(graph.waits, { a: ['b'] }, JSON.stringify(graph));
  assert.equal(seen.includes(original), true, kinds);
  assert.equal(seen.includes(marker), false, kinds);
  assert.equal(records(readJournal(session), 'call:').get(id)?.status, 'running');
  releaseHolds(holdAfter, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('a missing arguments artifact is corrupt instead of waiting for every child', async t => {
  const admitted = await admitSiblingWait(
    t,
    () => true,
    () => toolResult(['end', '{"answer": "b"}']),
  );
  const { session, state, holdB, holdAfter, holdMain, submission } = admitted;
  const waiting = childByKey(state, 'a');
  const sibling = childByKey(state, 'b');
  const { id, call } = admittedCall(session);
  const extra = JSON.stringify({
    argumentsRef: 'a'.repeat(64),
    bytes: 3,
    extra: true,
    conversationIds: [sibling.record.conversationId],
    wait: true,
  });
  replaceArguments(state, id, call, extra);
  assert.deepEqual(
    blockingTargets(state, waiting.caller(), extra).map(entry => entry.conversationId),
    [sibling.record.conversationId],
  );
  const { original, marker } = referenced(admitted.submitted, artifactsDirOf(session.journal.path));
  const marked = replaceArguments(state, id, { ...call, rawArguments: extra }, marker);
  const parsed = JSON.parse(marker) as { argumentsRef: string };
  rmSync(join(artifactsDirOf(session.journal.path), `${parsed.argumentsRef}.json`));
  let read: unknown;
  try {
    read = blockingTargets(state, waiting.caller(), marker).map(entry => entry.conversationId);
  } catch (error) {
    read = error;
  }
  assert.ok(read instanceof ServiceError, `graph continued with ${JSON.stringify(read)}`);
  assert.equal(read.code, 'corrupt-session');
  assert.equal(read.status, 503);
  let resumed: unknown;
  try {
    await resumeWait(state, waiting.caller(), marked as CallRecord);
  } catch (error) {
    resumed = error;
  }
  assert.ok(resumed instanceof ServiceError, `resume continued with ${String(resumed)}`);
  assert.equal(resumed.code, 'corrupt-session');
  assert.equal(resumed.status, 503);
  const damaged = JSON.stringify({ argumentsRef: 'b'.repeat(64), bytes: '3' });
  replaceArguments(state, id, marked, damaged);
  let damagedRead: unknown;
  try {
    damagedRead = blockingTargets(state, waiting.caller(), damaged).map(entry => entry.conversationId);
  } catch (error) {
    damagedRead = error;
  }
  assert.ok(damagedRead instanceof ServiceError, `damaged marker continued with ${JSON.stringify(damagedRead)}`);
  assert.equal(damagedRead.code, 'corrupt-session');
  void original;
  releaseHolds(holdB, holdAfter, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});

test('an admitted running observe keeps oversized arguments inline', async t => {
  let submitted = '';
  const admitted = await admitSiblingWait(
    t,
    () => true,
    () => toolResult(['end', '{"answer": "b"}']),
    siblingId => {
      submitted = `${' '.repeat(OVERSIZE)}${JSON.stringify({ conversationIds: [siblingId], wait: true })}`;
      return submitted;
    },
  );
  const { session, holdB, holdAfter, holdMain, submission } = admitted;
  const { call } = admittedCall(session);
  const raw = String(call.rawArguments);
  const marker = referenceArguments(raw, artifactsDirOf(session.journal.path));
  assert.ok(Buffer.byteLength(raw, 'utf8') > 64 * 1024);
  assert.notEqual(marker, raw, 'the same text would be an argumentsRef marker if admission referenced it');
  assert.equal(raw, submitted);
  const parsed = JSON.parse(raw) as { argumentsRef?: unknown; conversationIds?: unknown; wait?: unknown };
  assert.equal(parsed.argumentsRef, undefined);
  assert.equal(parsed.wait, true);
  assert.deepEqual(parsed.conversationIds, [childByKey(admitted.state, 'b').record.conversationId]);
  releaseHolds(holdB, holdAfter, holdMain);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});
