/** Child recovery edges: an unavailable gate and an unfinished subtree.

    Two positions a delegated child can leave behind:

    - The child's own completion gate finds the receiver's current read of an
      accepted message unavailable. That is not the child's terminal: the end
      receipt stays paired, the message stays pending, the child keeps working,
      and the input that admitted the child takes the existing blocked
      checkpoint. An allowed `recover()` drives the same child conversation and
      turn again, which consumes the message exactly once at its boundary and
      finishes normally. A decided refusal still fails the child locally and
      marks the message unprocessed.

    - A child whose summary was in flight when the process stopped can still own
      a working descendant. Continuing that child re-runs the existing restart
      settlement on its subtree first, so every working descendant is either
      re-driven from its admitted wait or closed as `result-unknown`: the join
      the child performs at its end can then finish instead of waiting for a
      descendant nobody drives. The child keeps its conversation, turn and
      adopted replacement, samples no saved summary candidate again, spends no
      new logical answer call, and the parent's observe wakes on its committed
      terminal.

    Baseline: python/tests/test_child_recovery_edges.py. Scripted lanes,
    protocol doubles and tool shapes follow the delegation and summary-resume
    fixtures; every scenario drives the public surface and reads the committed
    journal. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { HEADINGS, summaryInstructions } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { resumeAfterRestart } from '../src/core/conversation/delegation/child.js';
import { logicalModelCalls } from '../src/core/execution/treeQuota.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const PROBE_MARKER = 'Probe deeply.';
const DEEP_MARKER = 'Take the deep path.';
const DEEPER_MARKER = 'Take the deepest path.';
const AUDIT_MARKER = 'Audit the second path.';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;
const INTERNAL = 'Internal message from conversation';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
/** The input budget of the compaction fixture: the child's later rounds overflow. */
const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const TOOL_TEXT = 'x'.repeat(6000);
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const DELEGATION: DelegationInput = {
  maxGeneration: 3,
  maxChildren: 4,
  targets: {
    probe: { model: 'prov/text', instructions: PROBE_MARKER, tools: ['fetch'], end: END_SCHEMA },
    deep: { model: 'prov/text', instructions: DEEP_MARKER, tools: ['query'], end: END_SCHEMA },
    deeper: { model: 'prov/text', instructions: DEEPER_MARKER, tools: ['query'], end: END_SCHEMA },
    audit: { model: 'prov/text', instructions: AUDIT_MARKER, end: END_SCHEMA },
  },
};

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };
type Fact = Record<string, unknown>;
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

/** One batch creating a (probe) and b (audit) in the same parent turn. */
function createPair(): ModelEvent {
  return toolResult(
    ['conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'probe' })],
    ['conversation_create', JSON.stringify({ key: 'b', target: 'audit', material: 'audit' })],
  );
}

/** One scripted create of a grandchild under the receiving child. */
function createDeep(key: string): ModelEvent {
  return createCall(key, 'deep', 'dig');
}

/** One scripted create of a great-grandchild under the deep child. */
function createDeeper(key: string): ModelEvent {
  return createCall(key, 'deeper', 'dig deeper');
}

/** One context-growing tool round, repeated to reach the child's input budget. */
function fetchRound(): ModelEvent {
  return toolResult(['fetch', JSON.stringify({ q: '0' })]);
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

/** A scripted observe(wait) call on one created child, newest by default. */
function observeChild(which: 'first' | 'last' = 'last'): (request: ModelRequest) => ModelEvent {
  return request => {
    const ids = createdIds(request);
    const id = which === 'first' ? ids[0] : ids[ids.length - 1];
    return toolResult(['conversation_observe', JSON.stringify({ conversationIds: [id], wait: true })]);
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

/** Protocol double routing each dispatch by its system prompt.

    The main turn, the delegated children and the compaction summary each carry
    a fixed first message, so one double serves a whole tree while keeping every
    conversation's script separate. */
class PromptProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, Lane>, private readonly summary?: Lane) {}

  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const prompt = request.payload.messages[0]?.content ?? '';
    if (prompt === summaryInstructions()) {
      if (this.summary === undefined) throw new Error('unexpected summary dispatch');
      return this.summary.stream(request, signal);
    }
    for (const [marker, lane] of this.lanes) {
      if (prompt.includes(marker)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation prompt: ${prompt.slice(0, 40)}`);
  }
}

/** The host's current authority: deny, leave unavailable, or grant one source. */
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

  /** Refuse current read of these sources from now on. */
  deny(...sources: string[]): void {
    for (const source of sources) this.denied.add(source);
  }

  /** Leave the decision unavailable for these sources from now on. */
  lose(...sources: string[]): void {
    for (const source of sources) this.unavailable.add(source);
  }

  /** Grant current read again. */
  restore(): void {
    this.unavailable.clear();
    this.denied.clear();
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

/** One plain context-growing tool with no material sources. */
function fetchTool(): ToolDefinition {
  return defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: () => TOOL_TEXT,
  });
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 3000): Promise<void> {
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
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), timeoutMs); })]);
  } finally { clearTimeout(timer); }
}

/** The artifacts directory that sits beside one journal file. */
function artifactDir(journalPath: string): string {
  return journalPath.replace(/\.jsonl$/, '.artifacts');
}

/** One test's data directory plus every server it opened and volume it froze. */
class Workspace {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];
  readonly volumes: string[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-edges-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
      for (const volume of this.volumes) rmSync(volume, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the delegating channel and its user tools. */
  server(protocol: ProviderProtocol, authority: Authorize, dataDir = this.dataDir): AgentServer {
    const channel = defineInteractiveChannel({
      name: CHANNEL,
      version: '1',
      model: 'prov/text',
      instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 200 },
      tools: ['query', 'fetch'],
      delegation: DELEGATION,
    });
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: authority,
      resolveCredential: () => 'secret',
      protocol,
      registeredTools: [queryTool(), fetchTool()],
    }) as AgentServer;
    this.servers.push(server);
    return server;
  }

  /** Open one session over this workspace's volume. */
  open(protocol: ProviderProtocol, authority: Authorize, sessionId = randomUUID()): { server: AgentServer; session: Session } {
    const server = this.server(protocol, authority);
    return { server, session: server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL }) };
  }

  /** Freeze one session's on-disk journal (and artifacts) into a volume of its own. */
  freeze(session: Session): string {
    const dir = mkdtempSync(join(tmpdir(), 'solaris-child-edges-cold-'));
    this.volumes.push(dir);
    const target = join(dir, basename(dirname(session.journal.path)), basename(session.journal.path));
    mkdirSync(dirname(target), { recursive: true });
    copyFileSync(session.journal.path, target);
    const artifacts = artifactDir(session.journal.path);
    if (existsSync(artifacts)) cpSync(artifacts, artifactDir(target), { recursive: true });
    return dir;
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
}

function isFact(value: unknown): value is Fact {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/** One child conversation's journal key and latest record, by delegation key. */
function committedChild(records: ReadonlyMap<string, unknown>, name: string): [string, Recorded] {
  for (const [key, value] of records) {
    if (key.startsWith('conversation:child:') && isFact(value) && value.delegationKey === name) return [key, value];
  }
  throw new Error(`child not created: ${name}`);
}

/** One child carrier, by its delegation key. */
function childOf(session: Session, name: string): { readonly drive: Promise<void> | null; readonly isDriving: boolean; readonly record: Recorded } {
  const delegation = session.delegation;
  assert.ok(delegation !== null, 'the session must declare delegation');
  for (const child of delegation.children.values()) {
    if (child.record.delegationKey === name) return child;
  }
  throw new Error(`child not created: ${name}`);
}

type CommittedMessage = { index: number; role: string; content: string; name?: string; sources?: readonly string[] };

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
  return conversationMessages(records, conversationId).filter(message => message.content.startsWith(INTERNAL));
}

/** Every inbox entry's delivery state, ordered by message id. */
function deliveries(session: Session): string[] {
  const delegation = session.delegation;
  assert.ok(delegation !== null, 'the session must declare delegation');
  return [...delegation.inbox.values()]
    .sort((left, right) => left.messageId.localeCompare(right.messageId))
    .map(message => message.delivery);
}

/** The committed observe receipt of one conversation, read from the parent history. */
function observeReason(session: Session, conversationId: unknown): string | undefined {
  for (const message of [...session.messages({ limit: 200 }).messages].reverse()) {
    if (message.role !== 'tool' || message.name !== 'conversation_observe') continue;
    if (!message.content.includes(String(conversationId))) continue;
    return safeParse(message.content)?.reason as string | undefined;
  }
  return undefined;
}

/** The frozen answer requests owned by one child conversation; a replacement is not one. */
function childAnswers(records: ReadonlyMap<string, unknown>, childKey: string): string[] {
  const found: string[] = [];
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isFact(value)) continue;
    const owner = isFact(value.owner) ? value.owner : undefined;
    if (value.purpose !== 'answer' || owner?.conversationKey !== childKey || value.replaces !== undefined) continue;
    found.push(id);
  }
  return found.sort();
}

/** The single committed compaction of one session. */
function spanOf(records: ReadonlyMap<string, unknown>): CompactionRecord {
  const spans = [...records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
  assert.equal(spans.length, 1, 'exactly one compaction must be committed');
  return spans[0]!;
}

/** The committed child records by delegation key, from one records map. */
function childrenByKey(records: ReadonlyMap<string, unknown>): Record<string, Recorded> {
  const found: Record<string, Recorded> = {};
  for (const [key, value] of records) {
    if (!key.startsWith('conversation:child:') || !isFact(value)) continue;
    found[value.delegationKey as string] = value;
  }
  return found;
}

/** No descendant is left working without a driver after recovery. */
function assertNoWorkingChild(session: Session): void {
  const delegation = session.delegation;
  assert.ok(delegation !== null);
  assert.deepEqual(
    [...delegation.children.values()].filter(child => child.record.status === 'working').map(child => child.record.delegationKey),
    [],
  );
}

/** A child that receives one send from its own child, then ends. */
async function receiverWithMessage(space: Workspace, tail: readonly ModelEvent[]): Promise<{ session: Session; submission: Awaited<ReturnType<Session['submit']>>; gate: Gate; authority: Authority }> {
  const authority = new Authority();
  const gate = Promise.withResolvers<void>();
  const protocol = new PromptProtocol(new Map([
    [PARENT_MARKER, new Lane([createCall('a'), observeChild('last'), textResult('done')])],
    [PROBE_MARKER, new Lane([createDeep('g'), { gate: gate.promise, result: endResult('ok') }, ...tail])],
    [DEEP_MARKER, new Lane([queryCall(), sendToParent('relay me'), endResult()])],
    [AUDIT_MARKER, new Lane([])],
  ]));
  const { session } = space.open(protocol, authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  return { session, submission, gate, authority };
}

test('an unconfirmed child gate blocks the owning input and stays recoverable', async t => {
  const space = new Workspace(t);
  const { session, submission, gate, authority } = await receiverWithMessage(space, [endResult('resumed')]);
  authority.lose('doc:a');
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'blocked', code: 'authorization-unavailable' });
  // 不终结也不丢弃:child 仍 working、end 回执已配对、消息仍 pending、零内部历史
  let records = space.records(session, 'conversation:child:');
  const [, child] = committedChild(records, 'a');
  assert.equal(child.status, 'working');
  assert.deepEqual(deliveries(session), ['pending']);
  assert.deepEqual(internalMessages(session.journal.records, child.conversationId), []);
  const deferred = conversationMessages(session.journal.records, child.conversationId).filter(message => message.role === 'tool' && message.name === 'end');
  assert.equal(deferred.length, 1);
  // 获准恢复:同一 child conversation/turn 重新驱动,边界消费恰一次后完成
  authority.restore();
  assert.equal(session.recover(), true);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  records = space.records(session, 'conversation:child:');
  const [, resumed] = committedChild(records, 'a');
  assert.deepEqual([resumed.conversationId, resumed.turnId, resumed.status], [child.conversationId, child.turnId, 'completed']);
  assert.deepEqual(resumed.candidate, { answer: 'resumed' });
  assert.deepEqual(deliveries(session), ['consumed']);
  const internal = internalMessages(session.journal.records, child.conversationId);
  assert.equal(internal.length, 1);
  assert.deepEqual(internal[0]!.sources, ['doc:a']);
});

test('a refused child gate still fails the child and discards the message', async t => {
  const space = new Workspace(t);
  const { session, submission, gate, authority } = await receiverWithMessage(space, [endResult('spare')]);
  authority.deny('doc:a');
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  const records = space.records(session, 'conversation:child:');
  const [, child] = committedChild(records, 'a');
  assert.deepEqual([child.status, child.code], ['failed', 'conversation-forbidden']);
  assert.deepEqual(deliveries(session), ['discarded']);
  assert.deepEqual(internalMessages(session.journal.records, child.conversationId), []);
});

test('a restart settlement leaves a live sibling child alone', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const gate = Promise.withResolvers<void>();
  const hold = Promise.withResolvers<void>();
  t.after(() => { gate.resolve(); hold.resolve(); });
  const protocol = new PromptProtocol(new Map([
    [PARENT_MARKER, new Lane([createPair(), observeChild('first'), textResult('done')])],
    [PROBE_MARKER, new Lane([createDeep('g'), { gate: gate.promise, result: endResult('ok') }, endResult('spare')])],
    [AUDIT_MARKER, new Lane([{ gate: hold.promise, result: endResult('late') }])],
    [DEEP_MARKER, new Lane([queryCall(), sendToParent('relay me'), endResult()])],
  ]));
  const { session } = space.open(protocol, authority.call);
  const submission = await session.submit('r1', 'go');
  await until(() => space.records(session, 'inbox:').size === 1);
  authority.lose('doc:a');
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'blocked', code: 'authorization-unavailable' });
  const peer = childOf(session, 'b');
  const driving = peer.drive;
  assert.equal(peer.record.status, 'working');
  assert.equal(peer.isDriving, true);
  const delegation = session.delegation;
  assert.ok(delegation !== null);
  const turnId = (session.journal.records.get('input:r1') as Recorded).turnId as string;
  resumeAfterRestart(delegation, turnId);
  // 仍在采样的兄弟保住自己的驱动与记录:重启收束既不关闭它,也不另起一条驱动
  const after = childOf(session, 'b');
  assert.equal(after.drive, driving);
  assert.equal(after.record.status, 'working');
  assert.equal(after.isDriving, true);
});

/** Drive one tree to the crash position and freeze its journal. */
async function crash(space: Workspace, protocol: PromptProtocol, predicate: (records: ReadonlyMap<string, unknown>) => boolean): Promise<{ sessionId: string; frozen: ReadonlyMap<string, unknown>; volume: string }> {
  const server = space.server(protocol, () => true);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  await session.submit('r1', 'go');
  await until(() => predicate(session.journal.records));
  const frozen = new Map<string, unknown>([...session.journal.records].map(([key, value]) => [key, structuredClone(value)]));
  const volume = space.freeze(session);
  space.servers.splice(space.servers.indexOf(server), 1);
  await server.close();
  return { sessionId, frozen, volume };
}

/** Reopen one frozen volume and drive its recovery. */
async function restored(space: Workspace, volume: string, sessionId: string, protocol: PromptProtocol): Promise<{ session: Session; submission: Awaited<ReturnType<Session['submit']>> }> {
  const server = space.server(protocol, () => true, volume);
  const session = server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL });
  assert.equal(session.recover(), true);
  const submission = await session.submit('r1', 'ignored on replay');
  return { session, submission };
}

/** The crash position: the child is compacting and the audit child already ended. */
function compacting(records: ReadonlyMap<string, unknown>): boolean {
  if (![...records.keys()].some(key => key.startsWith('compaction:'))) return false;
  return childrenByKey(records).b?.status === 'completed';
}

/** The same position with one grandchild suspended in a real admitted wait. */
function parked(records: ReadonlyMap<string, unknown>): boolean {
  if (!compacting(records)) return false;
  return [...records].some(([id, value]) => id.startsWith('call:') && isFact(value)
    && value.name === 'conversation_observe' && value.status === 'running'
    && isFact(value.prepared) && value.prepared.wait === true);
}

/** The crashing tree: the probe child grows until it must compact its own round. */
function crashingProtocol(summaryGate: Gate, hold: Gate, deep: readonly (ModelEvent | ((request: ModelRequest) => ModelEvent) | Step)[]): PromptProtocol {
  return new PromptProtocol(new Map([
    [PARENT_MARKER, new Lane([createPair(), observeChild('first')])],
    [PROBE_MARKER, new Lane([createDeep('g'), ...Array.from({ length: 8 }, () => fetchRound())])],
    [DEEP_MARKER, new Lane(deep)],
    [DEEPER_MARKER, new Lane([{ gate: hold.promise, result: endResult('held') }])],
    [AUDIT_MARKER, new Lane([endResult()])],
  ]), new Lane([{ gate: summaryGate.promise, result: textResult(SHORT_SUMMARY) }]));
}

/** The cold reopen of the same tree: only the position being continued speaks. */
function reopenProtocol(lanes: { parent: Lane; probe: Lane; deep?: Lane }, summary: Lane): PromptProtocol {
  return new PromptProtocol(new Map([
    [PARENT_MARKER, lanes.parent],
    [PROBE_MARKER, lanes.probe],
    [DEEP_MARKER, lanes.deep ?? new Lane([])],
    [DEEPER_MARKER, new Lane([])],
    [AUDIT_MARKER, new Lane([])],
  ]), summary);
}

test('a working grandchild is settled as result-unknown before the child continues', async t => {
  const space = new Workspace(t);
  const hold = Promise.withResolvers<void>();
  const crashSummary = Promise.withResolvers<void>();
  t.after(() => { hold.resolve(); crashSummary.resolve(); });
  const crashing = crashingProtocol(crashSummary, hold, [{ gate: hold.promise, result: endResult('held') }]);
  const { sessionId, frozen, volume } = await crash(space, crashing, compacting);
  const span = spanOf(frozen);
  const children = childrenByKey(frozen);
  const child = children.a as Recorded;
  const grandchild = children.g as Recorded;
  const childKey = committedChild(frozen, 'a')[0];
  const beforeCalls = logicalModelCalls(frozen, 'r1');
  const beforeAnswers = childAnswers(frozen, childKey);

  const probe = new Lane([endResult('resumed')]);
  const summary = new Lane([textResult(SHORT_SUMMARY)]);
  const reopen = reopenProtocol({ parent: new Lane([textResult('parent done')]), probe }, summary);
  const { session, submission } = await restored(space, volume, sessionId, reopen);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'parent done' });

  const records = session.journal.records;
  const childRecords = space.records(session, 'conversation:child:');
  const [, resumed] = committedChild(childRecords, 'a');
  const [, settled] = committedChild(childRecords, 'g');
  assert.deepEqual([resumed.conversationId, resumed.turnId, resumed.status], [child.conversationId, child.turnId, 'completed']);
  assert.deepEqual(resumed.candidate, { answer: 'resumed' });
  // 孙级没有已接纳等待:按既有规则以 result-unknown 明确收束
  assert.deepEqual([settled.conversationId, settled.status, settled.code], [grandchild.conversationId, 'failed', 'result-unknown']);
  assertNoWorkingChild(session);
  assert.equal(observeReason(session, child.conversationId), 'completed');
  // 摘要只沿原请求续做一次:第 1 次 stop-unknown、第 2 次 succeeded,候选零重采样
  assert.equal((records.get(`attempt:${span.summary}:1`) as Recorded).status, 'failed');
  assert.deepEqual((records.get(`attempt:${span.summary}:1`) as Recorded).error, { code: 'stop-unknown' });
  assert.equal((records.get(`attempt:${span.summary}:2`) as Recorded).status, 'succeeded');
  const replacement = (records.get(`compaction:${span.source}`) as CompactionRecord).replacement as string;
  assert.equal((records.get(`request:${replacement}`) as FrozenRequest).replaces, span.source);
  assert.equal(summary.streams, 1);
  assert.equal(probe.streams, 1);
  assert.deepEqual(childAnswers(records, childKey), beforeAnswers);
  assert.equal(logicalModelCalls(records, 'r1'), beforeCalls + 1);
  // 重复 recover 不再开第二次摘要,也不再派发第二次替代
  session.recover();
  await delay(20);
  assert.equal(summary.streams, 1);
  assert.equal(probe.streams, 1);
  assert.equal([...session.journal.records.keys()].filter(id => id.startsWith('compaction:')).length, 1);
});

test('a suspended grandchild is rebuilt before the child continues', async t => {
  const space = new Workspace(t);
  const hold = Promise.withResolvers<void>();
  const crashSummary = Promise.withResolvers<void>();
  t.after(() => { hold.resolve(); crashSummary.resolve(); });
  const crashing = crashingProtocol(crashSummary, hold, [createDeeper('h'), observeChild('last')]);
  const { sessionId, frozen, volume } = await crash(space, crashing, parked);
  const children = childrenByKey(frozen);
  const child = children.a as Recorded;
  const grandchild = children.g as Recorded;
  const great = children.h as Recorded;
  const childKey = committedChild(frozen, 'a')[0];
  const beforeAnswers = childAnswers(frozen, childKey);

  const deep = new Lane([endResult('ok')]);
  const summary = new Lane([textResult(SHORT_SUMMARY)]);
  const reopen = reopenProtocol({ parent: new Lane([textResult('parent done')]), probe: new Lane([endResult('resumed')]), deep }, summary);
  const { session, submission } = await restored(space, volume, sessionId, reopen);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'parent done' });

  const records = session.journal.records;
  const childRecords = space.records(session, 'conversation:child:');
  const [, resumed] = committedChild(childRecords, 'a');
  const [, rebuilt] = committedChild(childRecords, 'g');
  const [, settled] = committedChild(childRecords, 'h');
  assert.equal(resumed.status, 'completed');
  assert.deepEqual(resumed.candidate, { answer: 'resumed' });
  // 孙级有已接纳等待:重建驱动,原等待在下一边界配对后正常完成
  assert.deepEqual([rebuilt.conversationId, rebuilt.status, rebuilt.candidate], [grandchild.conversationId, 'completed', { answer: 'ok' }]);
  // 曾孙没有等待:result-unknown 收束释放孙级的等待
  assert.deepEqual([settled.conversationId, settled.status, settled.code], [great.conversationId, 'failed', 'result-unknown']);
  assertNoWorkingChild(session);
  assert.equal(observeReason(session, child.conversationId), 'completed');
  assert.equal(deep.streams, 1);
  assert.deepEqual(childAnswers(records, childKey), beforeAnswers);
});
