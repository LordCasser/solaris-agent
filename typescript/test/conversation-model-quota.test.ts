/** One conversation's channel `maxModelCalls` covers its own answers, asks and summaries.

    A delegated child is a conversation of its own: every answer it runs, the ask
    it issues and the summary sampled for one of its answers spend the same
    channel ceiling an investigation or a loop round spends. The check runs
    before a round is frozen and before a summary attempt is dispatched, so an
    exhausted conversation costs zero provider calls. Its owner keeps an
    observable terminal: the child closes as `failed/model-limit` while the input
    that admitted it decides what comes next, and an investigation — whose
    conversation has no external terminal of its own — fails its whole input. A
    quota fixed on the input selection stays a separate, tree-wide
    `model-call-limit`.
    Baseline: python/tests/test_conversation_model_quota.py. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineTool, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { WorkflowContext } from '../src/core/execution/workflow/context.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import { takeModelCall } from '../src/core/execution/treeQuota.js';
import type { ConversationSpend } from '../src/core/execution/treeQuota.js';
import { parseAttemptKey } from '../src/records/attempt.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider } from '../src/definitions/provider.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const HOST = 8;
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const PARENT_ID = /your parent conversation ID is ([^.;\s]+)/;
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const BULK = 'x'.repeat(6000);
const STEP = 'x'.repeat(12000);
/** A window wide enough that the local estimate still fits after three large
    steps, so only the endpoint's own `context-overflow` opens the compaction. */
const WINDOW: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 16000, maxOutputTokens: 200 }],
};
/** A window whose local estimate overflows first, so a summary opens before dispatch. */
const TIGHT: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};

type Recorded = Record<string, unknown>;
type Yield = ModelEvent | ((request: ModelRequest) => ModelEvent);

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function textResult(text: string): ModelEvent {
  return { type: 'result', text, stop: 'stop' };
}

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

function endCall(answer = 'found'): ModelEvent {
  return toolResult(['end', JSON.stringify({ answer })]);
}

function fetchCall(q = 'a'): ModelEvent {
  return toolResult(['fetch', JSON.stringify({ q })]);
}

function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

/** A scripted ask of the caller's own parent conversation. */
function askParent(content = 'status?'): (request: ModelRequest) => ModelEvent {
  return request => {
    const parent = PARENT_ID.exec(request.payload.messages[0]?.content ?? '');
    assert.ok(parent !== null, 'no parent conversation id in the child prefix');
    return toolResult(['conversation_message', JSON.stringify({ mode: 'ask', conversationId: parent[1], content })]);
  };
}

/** The question one payload asks, or undefined when it is not an ask sample. */
function questionOf(request: ModelRequest): string | undefined {
  const messages = request.payload.messages;
  const instruction = messages.at(-2);
  if (instruction === undefined || instruction.content !== ASK_INSTRUCTION) return undefined;
  return messages.at(-1)?.content;
}

/** One scripted conversation lane; each stream takes the next step. */
class Lane implements ProviderProtocol {
  calls = 0;
  private readonly steps: Yield[];

  constructor(steps: readonly Yield[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    yield typeof step === 'function' ? step(request) : step;
  }
}

/** Routes each request to the lane named by its system marker. */
class Router implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}

  stream(request: ModelRequest): AsyncIterable<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 80)}`);
  }
}

/** One investigation-only script that may also fail like a provider. */
class Script implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly steps: (ModelEvent | ModelError)[];

  constructor(steps: readonly (ModelEvent | ModelError)[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected extra dispatch');
    if (step instanceof ModelError) throw step;
    yield step;
  }
}

function delegation(): DelegationInput {
  return {
    maxGeneration: 2,
    maxChildren: 4,
    targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, tools: ['fetch'], end: END_SCHEMA } },
  };
}

type OpenOptions = {
  protocol: ProviderProtocol;
  provider?: Provider;
  limits?: { maxModelCalls?: number; maxToolCalls?: number };
  configuration?: { maxModelCalls: number };
  delegation?: DelegationInput;
  instructions?: string;
  tools?: boolean;
  fetchBody?: unknown;
};

/** One workflow channel whose investigation and target both delegate. */
function open(t: TestContext, options: OpenOptions): Session {
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: {
      configurations: {
        probe: {
          model: 'prov/text',
          instructions: options.instructions ?? PARENT_MARKER,
          end: END_SCHEMA,
          ...(options.tools === false ? {} : { tools: ['fetch'] }),
        },
      },
    },
    initial: (content: string) => ({ question: content }),
    advance: async (_progress: unknown, ctx: WorkflowContext) => { ctx.finish(await ctx.investigate('lookup', 'probe', 'material')); },
    ...(options.limits === undefined ? {} : { limits: options.limits }),
    ...(options.delegation === undefined ? {} : { delegation: options.delegation }),
    ...(options.configuration === undefined
      ? {}
      : { configuration: { limits: { maxModelCalls: { min: 1, max: options.configuration.maxModelCalls } } } }),
  });
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch.', parameters: FETCH_SCHEMA,
    execute: () => options.fetchBody ?? { data: 'D' },
    toModel: value => JSON.stringify(value),
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-model-quota-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [options.provider ?? PROVIDER],
    ...(options.tools === false ? {} : { registeredTools: [fetch] }),
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: options.protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
}

function configure(session: Session, limits: Record<string, number>): void {
  const branchId = session.configuration().branchId;
  assert.equal(typeof branchId, 'string');
  session.configure({ limits }, { branchId });
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error('operation timed out')), 5000);
    })]);
  } finally {
    clearTimeout(timer);
  }
}

/** Committed request records with their journal references. */
function requestEntries(session: Session): [string, FrozenRequest][] {
  const found: [string, FrozenRequest][] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('request:') || !isRecord(value)) continue;
    found.push([id.slice('request:'.length), value as unknown as FrozenRequest]);
  }
  return found;
}

function requestsOf(session: Session, purpose?: FrozenRequest['purpose'], conversationKey?: string): FrozenRequest[] {
  return requestEntries(session)
    .map(([, value]) => value)
    .filter(value => (purpose === undefined || value.purpose === purpose)
      && (conversationKey === undefined || (isRecord(value.owner) && value.owner.conversationKey === conversationKey)));
}

/** Attempts spent by one conversation's own answer, summary and ask work. */
function chargedAttempts(session: Session, conversationKey: string): number {
  const owned = new Set(requestEntries(session)
    .filter(([, value]) => isRecord(value.owner) && value.owner.conversationKey === conversationKey)
    .map(([ref]) => ref));
  let used = 0;
  for (const [id] of session.journal.records) {
    const attempt = parseAttemptKey(id);
    if (attempt !== null && owned.has(attempt.requestRef)) used += 1;
  }
  return used;
}

/** The attempt ordinals of one frozen request, whatever key form they use. */
function attemptNumbers(session: Session, requestRef: string): number[] {
  const numbers: number[] = [];
  for (const [id, value] of session.journal.records) {
    const attempt = parseAttemptKey(id);
    if (attempt === null || attempt.requestRef !== requestRef || !isRecord(value)) continue;
    const number = attempt.number ?? value.number;
    if (typeof number === 'number') numbers.push(number);
  }
  return numbers.sort((left, right) => left - right);
}

function childRecords(session: Session): Recorded[] {
  return [...session.journal.records].flatMap(([id, value]) =>
    id.startsWith('conversation:child:') && isRecord(value) ? [value] : []);
}

function callNamed(session: Session, name: string): Recorded | undefined {
  return [...session.journal.records].flatMap(([id, value]) =>
    id.startsWith('call:') && isRecord(value) && value.name === name ? [value] : [])[0];
}

/** The scoped conversation key of this input's investigation. */
function investigationConversation(session: Session): string {
  const answer = requestsOf(session, 'answer')[0];
  assert.ok(answer !== undefined, 'no investigation answer request');
  const owner: unknown = answer.owner;
  assert.ok(isRecord(owner) && typeof owner.conversationKey === 'string');
  return owner.conversationKey;
}

const PROBE = 'conversation:child:t:probe';

/** One conversation's committed requests, one succeeded attempt each. */
function spendRecords(conversationKey: string, origin: string, ...purposes: FrozenRequest['purpose'][]): Map<string, unknown> {
  const records = new Map<string, unknown>();
  purposes.forEach((purpose, index) => {
    const reference = `${origin}-${index}`;
    records.set(`request:${reference}`, { purpose, origin, owner: { submissionId: 'r1', conversationKey, turnId: 'ct' } });
    records.set(`attempt:${reference}:1`, { number: 1, status: 'succeeded' });
  });
  return records;
}

function probeSpend(records: ReadonlyMap<string, unknown>, ceiling: number | undefined, conversationKey = PROBE): ConversationSpend {
  return { records, ceiling, requestId: 'r1', conversationKey };
}

function modelLimit(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'model-limit';
}

test('a child conversation charges its answers, summary and ask as one budget', () => {
  const records = spendRecords(PROBE, 'child-workflow', 'answer', 'summary', 'ask');
  assert.throws(() => takeModelCall(probeSpend(records, 3)), modelLimit);
  assert.doesNotThrow(() => takeModelCall(probeSpend(records, 4)));
});

test('another conversation, input or execution class spends nothing here', () => {
  const other = spendRecords('conversation:child:t:other', 'child-loop', 'answer', 'answer', 'ask');
  assert.doesNotThrow(() => takeModelCall(probeSpend(other, 1)));
  const interactive = spendRecords(PROBE, 'interactive-turn', 'answer', 'answer');
  assert.doesNotThrow(() => takeModelCall(probeSpend(interactive, 1)));
  const foreign = spendRecords(PROBE, 'child-workflow', 'answer');
  foreign.set('request:foreign', { purpose: 'answer', origin: 'child-workflow', owner: { submissionId: 'r2', conversationKey: PROBE, turnId: 'ct' } });
  foreign.set('attempt:foreign:1', { number: 1, status: 'succeeded' });
  assert.doesNotThrow(() => takeModelCall(probeSpend(foreign, 2)));
});

test('a frozen summary charges nothing until it dispatches', () => {
  const records = spendRecords(PROBE, 'child-workflow', 'answer');
  records.set('request:frozen-summary', { purpose: 'summary', origin: 'child-workflow', owner: { submissionId: 'r1', conversationKey: PROBE, turnId: 'ct' } });
  // 已冻结未派发:没有 attempt,不占额度。
  assert.doesNotThrow(() => takeModelCall(probeSpend(records, 2)));
  records.set('attempt:frozen-summary:1', { number: 1, status: 'failed', error: { code: 'stop-unknown' } });
  // 恢复接手后同一条 attempt 只计一次,不会因为再读一次而重复扣。
  assert.throws(() => takeModelCall(probeSpend(records, 2)), modelLimit);
  assert.doesNotThrow(() => takeModelCall(probeSpend(records, 3)));
  // 未声明上限时不介入。
  assert.doesNotThrow(() => takeModelCall(probeSpend(records, undefined)));
});

test('a child conversation stops at its own model ceiling', async t => {
  const protocol = new Router(new Map<string, Lane>([
    [PARENT_MARKER, new Lane([createCall('child'), endCall('parent')])],
    [CHILD_MARKER, new Lane([fetchCall('a'), fetchCall('b'), endCall('child')])],
  ]));
  const session = open(t, { protocol, limits: { maxModelCalls: 2 }, delegation: delegation() });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'completed', output: { answer: 'parent' } });

  const [child] = childRecords(session);
  assert.ok(child !== undefined);
  assert.deepEqual([child.status, child.code], ['failed', 'model-limit']);
  // 被拒的第 3 轮没有冻结请求:child 只有两轮 answer;provider 收到父级两轮、
  // child 两轮,共四次。
  assert.equal(requestsOf(session, 'answer', child.key as string).length, 2);
  assert.equal(protocol.calls, 4);
  assert.equal(chargedAttempts(session, child.key as string), 2);
});

test('a child ask spends the same conversation ceiling', async t => {
  const protocol = new Router(new Map<string, Lane>([
    [PARENT_MARKER, new Lane([createCall('child'), endCall('parent')])],
    [CHILD_MARKER, new Lane([fetchCall('a'), askParent()])],
  ]));
  const session = open(t, { protocol, limits: { maxModelCalls: 2 }, delegation: delegation() });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'completed', output: { answer: 'parent' } });

  const [child] = childRecords(session);
  assert.ok(child !== undefined);
  assert.deepEqual([child.status, child.code], ['failed', 'model-limit']);
  // ask 与两轮 answer 同一本账:第 2 轮 answer 已用满,ask 不冻结、不外呼。
  assert.deepEqual(requestsOf(session, 'ask'), []);
  assert.deepEqual(protocol.requests.filter(request => questionOf(request) !== undefined), []);
  const ask = callNamed(session, 'conversation_message');
  assert.ok(ask !== undefined && isRecord(ask.error));
  // TS 的协调批次会在首个调用前声明整批 running(等待可能挂起),所以未回执的
  // ask 按保守形状以同一原因收束为 failed;闭合原因与 Python 的 not-executed
  // 同码,ask 本身仍未冻结、未派发。
  assert.deepEqual([ask.status, ask.error.code], ['failed', 'model-limit']);
  assert.equal(chargedAttempts(session, child.key as string), 2);
});

test('an investigation summary attempt is refused at the ceiling', async t => {
  const protocol = new Script([
    fetchCall('0'), fetchCall('1'), fetchCall('2'), new ModelError('context-overflow'), textResult(SHORT_SUMMARY), endCall('late'),
  ]);
  const session = open(t, { protocol, provider: WINDOW, fetchBody: STEP, limits: { maxModelCalls: 4 } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'model-limit' });
  // 摘要 attempt 在冻结/采样之前被拒:没有第 5 次 provider 调用。
  assert.equal(protocol.requests.length, 4);
  assert.deepEqual(requestsOf(session, 'summary'), []);
  const key = investigationConversation(session);
  assert.equal(chargedAttempts(session, key), 4);
  const checkpoint = session.journal.records.get('workflow');
  assert.ok(isRecord(checkpoint) && isRecord(checkpoint.investigations));
  const entry = checkpoint.investigations.lookup;
  assert.ok(isRecord(entry));
  assert.deepEqual([entry.status, entry.code], ['failed', 'model-limit']);
});

test('a summary retry spends one call per attempt and no more', async t => {
  const protocol = new Script([
    fetchCall('0'), fetchCall('1'), fetchCall('2'), new ModelError('transport'), textResult(SHORT_SUMMARY), endCall('found'),
  ]);
  const session = open(t, { protocol, provider: TIGHT, fetchBody: BULK, limits: { maxModelCalls: 6 } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'found' } });

  const key = investigationConversation(session);
  const [summary] = requestEntries(session).filter(([, value]) => value.purpose === 'summary');
  assert.ok(summary !== undefined);
  assert.deepEqual(attemptNumbers(session, summary[0]), [1, 2]);
  // 三次 answer、两次摘要 attempt、一次 replacement:每条 attempt 只计一次。
  assert.equal(protocol.requests.length, 6);
  assert.equal(chargedAttempts(session, key), 6);
});

test('a replacement that would exceed the ceiling never dispatches', async t => {
  const protocol = new Script([
    fetchCall('0'), fetchCall('1'), fetchCall('2'), textResult(SHORT_SUMMARY), endCall('late'),
  ]);
  const session = open(t, { protocol, provider: TIGHT, fetchBody: BULK, limits: { maxModelCalls: 4 } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'model-limit' });
  // 三次 answer 加这次摘要 attempt 正好用满:替换请求不派发。
  assert.equal(protocol.requests.length, 4);
  assert.equal(requestsOf(session, 'summary').length, 1);
  const key = investigationConversation(session);
  assert.equal(chargedAttempts(session, key), 4);
  // 替换请求已采用但从未派发:没有 attempt,也没有第 5 次外呼。
  const [replacement] = requestEntries(session).filter(([, value]) => value.replaces !== undefined);
  assert.ok(replacement !== undefined);
  assert.deepEqual(attemptNumbers(session, replacement[0]), []);
});

test('a selection quota stays a tree-wide model-call-limit', async t => {
  const protocol = new Router(new Map<string, Lane>([
    [PARENT_MARKER, new Lane([createCall('child'), endCall('parent')])],
    [CHILD_MARKER, new Lane([fetchCall('a'), fetchCall('b'), endCall('child')])],
  ]));
  const session = open(t, {
    protocol, limits: { maxModelCalls: HOST }, delegation: delegation(), configuration: { maxModelCalls: HOST },
  });
  configure(session, { maxModelCalls: 2 });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'failed', code: 'model-call-limit' });
  const [child] = childRecords(session);
  assert.ok(child !== undefined);
  // 整棵树超额:child 随输入收尾为 cancelled,码仍是树级 model-call-limit。
  assert.deepEqual([child.status, child.code], ['cancelled', 'model-call-limit']);
  // 共享额度按整棵树计:父级一处 create、child 一处 answer 之后即耗尽。
  assert.equal(protocol.calls, 2);
});

test('an undeclared ceiling leaves every conversation unchanged', async t => {
  const protocol = new Router(new Map<string, Lane>([
    [PARENT_MARKER, new Lane([createCall('child'), endCall('parent')])],
    [CHILD_MARKER, new Lane([fetchCall('a'), fetchCall('b'), endCall('child')])],
  ]));
  const session = open(t, { protocol, delegation: delegation() });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'completed', output: { answer: 'parent' } });
  const [child] = childRecords(session);
  assert.ok(child !== undefined);
  assert.deepEqual([child.status, child.candidate], ['completed', { answer: 'child' }]);
  assert.equal(protocol.calls, 5);
});
