/** F11 real preview: delta observation, partials, retention windows, authorization.

    Every case drives the real public entries (`Session.watch`, the business
    append boundary and the attempt handle's wakeup) over real servers and
    Journals, mirroring the Python acceptance points one for one: direct
    requests carry explicit null identities, merging never crosses attempts,
    settled drafts stay readable in their retention windows, and every
    delivered draft is authorized per item against its own fixed snapshot.
*/
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, ModelError, ServiceError,
} from '../src/index.js';
import type { WatchEvent, WatchInputEvent, WatchStream, WorkflowContext, WatchInputStream } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import { AttemptObservation } from '../src/core/model/observation.js';
import type { DeltaBody } from '../src/core/model/observation.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { isJsonObject } from '../src/util/json.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Server = ReturnType<typeof createAgentServer>;
type AnyWatchEvent = WatchEvent | WatchInputEvent;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

const gen = (): Channel => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.' });
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END } },
};
/** A delegation channel must carry the parent marker: the Router routes on it. */
const chat = (delegation?: DelegationInput): Channel => defineInteractiveChannel({
  name: 'chat', version: '1', model: 'prov/text',
  instructions: delegation === undefined ? 'Main.' : PARENT_MARKER,
  ...(delegation === undefined ? {} : { delegation }),
});

/** One protocol chunk event; blockIndex stays missing when not given. */
function delta(kind: string, text: string, index?: number | boolean): ModelEvent {
  return { type: 'delta', kind, text, ...(index === undefined ? {} : { blockIndex: index }) } as ModelEvent;
}

type Outcome = ModelEvent | string | Error | ((request: ModelRequest) => ModelEvent | string | Error);
type Script = { chunks: readonly ModelEvent[]; outcome: Outcome; gate?: Promise<void> };

/** One (chunks, outcome, gate) script for the protocol double below. */
function script(chunks: readonly ModelEvent[], outcome: Outcome = 'done', gate?: PromiseWithResolvers<void>): Script {
  return { chunks, outcome, ...(gate === undefined ? {} : { gate: gate.promise }) };
}

/** Protocol double playing one script per dispatch, in call order.

    Every chunk yields after an event-loop turn, so parallel consumers
    interleave; `gate` holds the stream before its outcome. */
class StreamProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly scripts: Script[];

  constructor(scripts: readonly Script[], private readonly fallback: Outcome = 'done') {
    this.scripts = [...scripts];
  }

  stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const play = this.scripts.length > 0 ? this.scripts.shift() as Script : { chunks: [], outcome: this.fallback };
    return this.run(play, request);
  }

  async *run(play: Script, request: ModelRequest): AsyncGenerator<ModelEvent> {
    for (const chunk of play.chunks) {
      await new Promise(resolve => setImmediate(resolve));
      yield chunk;
    }
    if (play.gate !== undefined) await play.gate;
    let outcome = play.outcome;
    if (typeof outcome === 'function') outcome = outcome(request);
    if (outcome instanceof Error) throw outcome;
    if (typeof outcome === 'string') yield { type: 'result', text: outcome, stop: 'stop' };
    else yield outcome;
  }
}

/** Protocol double routing each stream to its lane by the system-prefix marker. */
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

function toolResult(...calls: [string, string][]): ModelEvent {
  return {
    type: 'result', text: '', stop: 'tools',
    toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })),
  };
}

/** One conversation_create call with its stable key, target and material. */
function createCall(key: string, target = 'probe', material = 'find it'): ModelEvent {
  return toolResult(['conversation_create', JSON.stringify({ key, target, material })]);
}

function safeParse(text: string): Record<string, unknown> | undefined {
  try {
    const value: unknown = JSON.parse(text);
    return typeof value === 'object' && value !== null ? value as Record<string, unknown> : undefined;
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

/** A scripted observe(wait) call on the newest created child. */
function observeChild(wait: boolean): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [lastCreatedId(request)], wait })]);
}

/** A scripted ask/send call on the newest created child. */
function messageCall(mode: 'ask' | 'send', content: string): (request: ModelRequest) => ModelEvent {
  return request => toolResult(['conversation_message', JSON.stringify({ mode, conversationId: lastCreatedId(request), content })]);
}

/** One real server, one real session, a mutable principal and every host decision. */
function space(t: TestContext, channel: Channel, protocol: ProviderProtocol, options: {
  provider?: Provider;
  authorize?: Authorize;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-watch-preview-'));
  const servers: Server[] = [];
  const sessionId = randomUUID();
  const principal: { namespace: string; id: string } = { ...PRINCIPAL };
  const open = (next: ProviderProtocol = protocol) => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [options.provider ?? PROVIDER],
      authorize: options.authorize ?? (() => true),
      resolveCredential: () => 'secret',
      protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal }) };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { ...open(), principal };
}

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('watch preview test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

/** Deliver one item of an observation. */
async function eventOf<E extends AnyWatchEvent>(watch: AsyncIterableIterator<E>): Promise<E> {
  return (await bounded(watch.next())).value as E;
}

/** Deliver items until the predicate matches; a bounded collection. */
async function collect<E extends AnyWatchEvent>(watch: AsyncIterableIterator<E>, predicate: (item: E) => boolean, limit = 300): Promise<E[]> {
  const items: E[] = [];
  while (items.length < limit) {
    items.push(await eventOf(watch));
    if (predicate(items[items.length - 1])) return items;
  }
  throw new Error('collection predicate never matched');
}

async function exhausted(watch: AsyncIterableIterator<AnyWatchEvent>): Promise<void> {
  assert.deepEqual(await bounded(watch.next()), { done: true, value: undefined });
}

function code(expected: string, status = 400) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof ServiceError);
    assert.deepEqual([error.code, error.status], [expected, status]);
    return true;
  };
}

/** ModelError carries a code without an HTTP status. */
function modelCode(expected: string) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof ModelError);
    assert.equal(error.code, expected);
    return true;
  };
}

/** Poll a committed-state condition; a timeout is a failure, never a hang. */
async function until(predicate: () => boolean): Promise<void> {
  for (let at = 0; at < 2000; at += 1) {
    if (predicate()) return;
    await delay(2);
  }
  throw new Error('condition was not reached');
}

/** One committed input record by its request id, shape-checked. */
function inputValue(session: Session, requestId: string): Record<string, unknown> {
  const value = session.journal.records.get(`input:${requestId}`);
  assert.ok(isJsonObject(value), `input:${requestId} missing`);
  return value;
}

/** The first frozen request reference, in journal insertion order. */
function firstRequestRef(session: Session): string {
  for (const [id] of session.journal.records) {
    if (id.startsWith('request:')) return id.slice('request:'.length);
  }
  throw new Error('no request committed');
}

const isActivity = (item: AnyWatchEvent): item is WatchEvent & { type: 'snapshot' | 'activity' } =>
  item.type === 'snapshot' || item.type === 'activity';

test('generation delta identity, reasoning order and clearing', async t => {
  const chunks = [delta('reasoning', 'plan ', 0), delta('reasoning', 'hard', 0), delta('text', 'Hel', 1), delta('text', 'lo', 1)];
  const protocol = new StreamProtocol([script(chunks, 'Hello')]);
  const area = space(t, gen(), protocol);
  const session = area.session;
  const observer = session.watch();
  const initial = await eventOf(observer);
  assert.equal(initial.type, 'snapshot');
  assert.deepEqual((initial as WatchEvent & { type: 'snapshot' }).partials, []);
  const submission = await session.submit('r1', 'go');
  const events = await collect(observer, item => isActivity(item)
    && (item as { requests?: { status: string }[] }).requests?.[0]?.status === 'completed');
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'Hello' });
  const ref = firstRequestRef(session);
  const deltas = events.filter((item): item is WatchEvent & { type: 'delta' } => item.type === 'delta');
  assert.deepEqual(deltas.map(item => item.delta.sequence), [1, 2, 3, 4]);
  assert.deepEqual(deltas.map(item => [item.delta.kind, item.delta.blockIndex]),
    [['reasoning', 0], ['reasoning', 0], ['text', 1], ['text', 1]]);
  assert.deepEqual(deltas.map(item => item.delta.text), ['plan ', 'hard', 'Hel', 'lo']);
  for (const item of deltas) {
    // 无 conversation 的直接请求显式 null,不创建占位会话。
    assert.deepEqual(Object.keys(item).sort(), ['commitSeq', 'conversationId', 'delta', 'sessionId', 'turnId', 'type']);
    assert.deepEqual(Object.keys(item.delta).sort(), ['attempt', 'blockIndex', 'kind', 'requestRef', 'sequence', 'text']);
    assert.equal(item.conversationId, null);
    assert.equal(item.turnId, null);
    assert.equal(item.sessionId, session.sessionId);
    assert.deepEqual([item.delta.requestRef, item.delta.attempt], [ref, 1]);
    assert.ok(item.commitSeq > 0);
  }
  // 每个成功批显式携 partials;终态批的草稿已在通知前丢弃。
  const activities = events.filter(isActivity);
  assert.ok(activities.every(item => 'partials' in item));
  assert.deepEqual(activities.at(-1)?.partials, []);
  // 完成后读取与冷开 partials 为空。
  assert.ok(!('partials' in session.activity()));
  const cold = session.watch();
  assert.deepEqual((await eventOf(cold) as WatchEvent & { type: 'snapshot' }).partials, []);
  await cold.return();
  await observer.return();
});

test('input delta partial clears after its message', async t => {
  const protocol = new StreamProtocol([script([delta('text', 'do'), delta('text', 'ne')], 'done')]);
  const area = space(t, chat(), protocol);
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('r1', 'go');
  const inputs = session.watch({ requestId: 'r1' });
  // 同步接纳批先于注册提交:首个事件是注册边界的 snapshot,不补发历史。
  const initial = await eventOf(inputs);
  assert.equal(initial.type, 'snapshot');
  assert.equal((initial as { partial?: unknown }).partial, null);
  const turnId = (initial as { input: { turnId?: string } }).input.turnId;
  const inputItems = await collect(inputs, item => item.type === 'result');

  const sessionItems = await collect(watched, item => isActivity(item)
    && (item as { conversations?: { status: string }[] }).conversations?.[0]?.status === 'completed');
  await bounded(submission.wait());
  const deltas = inputItems.filter((item): item is WatchInputEvent & { type: 'delta' } => item.type === 'delta');
  assert.equal(deltas.length, 2);
  const ref = (deltas.at(0) as { delta: DeltaBody }).delta.requestRef;
  for (const [index, item] of deltas.entries()) {
    assert.deepEqual(Object.keys(item).sort(), ['delta', 'input', 'type']);
    assert.equal(item.input.requestId, 'r1');
    assert.equal(item.input.turnId, turnId);
    assert.deepEqual(item.delta, {
      requestRef: ref, attempt: 1, kind: 'text', blockIndex: 0,
      text: 'done'.slice(index * 2, index * 2 + 2), sequence: index + 1,
    });
  }
  // 采纳已写但消息未提交的保留窗口对重连的 input watch 可见(保留窗口测试覆盖);
  // 已连接观察者的交付时序在此断言:消息先于清除草稿的 snapshot。
  const message = inputItems.filter(item => item.type === 'message').at(-1);
  assert.ok(message !== undefined);
  const messageView = (message as { message: { role: string; blocks: unknown; index: number } }).message;
  assert.equal(messageView.role, 'assistant');
  assert.deepEqual(messageView.blocks, [{ type: 'text', text: 'done' }]);
  // 公开历史投影按提交携带该引用;绑定仍在提交记录上核对。
  const committed = session.journal.records.get(`message:${messageView.index}`);
  assert.ok(isJsonObject(committed) && committed.responseRef === ref);
  const cleared = inputItems.filter(item => item.type === 'snapshot').at(-1);
  assert.ok(cleared !== undefined);
  assert.equal((cleared as { partial?: unknown }).partial, null);
  assert.ok(inputItems.indexOf(message) < inputItems.indexOf(cleared));
  const sessionDeltas = sessionItems.filter((item): item is WatchEvent & { type: 'delta' } => item.type === 'delta');
  assert.deepEqual(sessionDeltas.map(item => item.delta.sequence), [1, 2]);
  const cid = (sessionItems.at(-1) as { conversations: { conversationId: string }[] }).conversations[0].conversationId;
  for (const item of sessionDeltas) {
    assert.equal(item.conversationId, cid);
    assert.equal(item.turnId, turnId);
  }
  const final = sessionItems.filter(isActivity).at(-1) as { partials: unknown[] };
  assert.deepEqual(final.partials, []);
  await watched.return();
});

test('merge rules, invalid fields and late stream', async t => {
  const handle = new AttemptObservation();
  const wakeups: number[] = [];
  handle.bindPreview('req', 1, () => wakeups.push(1));
  // 缺 blockIndex:只合并连续同 kind 块,切换 kind 开新块。
  handle.observeDelta(delta('text', 'a') as never);
  handle.observeDelta(delta('text', 'b') as never);
  handle.observeDelta(delta('reasoning', 'r') as never);
  handle.observeDelta(delta('text', 'c') as never);
  assert.deepEqual(handle.preview, [{ type: 'text', text: 'ab' }, { type: 'reasoning', text: 'r' }, { type: 'text', text: 'c' }]);
  assert.deepEqual(wakeups, [1, 1, 1, 1]);
  assert.deepEqual(handle.lastDelta, {
    requestRef: 'req', attempt: 1, kind: 'text', blockIndex: 2, text: 'c', sequence: 4,
  });
  // 显式 blockIndex:续写最后一块;更早块、kind 不符与空洞均失败。
  handle.observeDelta(delta('text', 'd', 2) as never);
  assert.equal((handle.preview as { text: string }[])[2].text, 'cd');
  for (const bad of [
    delta('text', 'x', 0), delta('reasoning', 'x', 2), delta('text', 'x', 9),
    delta('side', 'x'), delta('text', ''), delta('text', 3 as unknown as string),
    delta('text', 'x', true as unknown as number),
  ]) {
    assert.throws(() => handle.observeDelta(bad as never), modelCode('invalid-stream'));
  }
  assert.equal(handle.lastDelta?.sequence, 5);
  // opaque 字段不展示。
  handle.observeDelta({ type: 'delta', kind: 'text', blockIndex: 2, text: 'e', opaque: { x: 1 } } as never);
  assert.deepEqual(Object.keys(handle.lastDelta as object).sort(),
    ['attempt', 'blockIndex', 'kind', 'requestRef', 'sequence', 'text']);
  // 迟到流不能复活已冻结或已丢弃的 handle。
  const frozen = structuredClone(handle.preview);
  handle.seal();
  handle.observeDelta(delta('text', 'late') as never);
  assert.deepEqual(handle.preview, frozen);
  handle.observeDelta(delta('bogus', 'late') as never);
  const discarded = new AttemptObservation();
  discarded.bindPreview('req', 2, () => undefined);
  discarded.observeDelta(delta('text', 'x') as never);
  discarded.discard();
  assert.equal(discarded.preview, null);
  discarded.observeDelta(delta('text', 'y') as never);
  assert.equal(discarded.preview, null);

  // 非法已知字段沿原 invalid-stream 失败语义结束 attempt。
  const protocol = new StreamProtocol([script([delta('text', 'a'), delta('bogus', 'x')], 'never')]);  const area = space(t, gen(), protocol);
  const session = area.session;
  const observer = session.watch();
  await eventOf(observer);
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'invalid-stream', retryable: false });
  const events = await collect(observer, item => isActivity(item)
    && (item as { requests?: { status: string }[] }).requests?.[0]?.status === 'failed');
  assert.equal((events.find(item => item.type === 'delta') as { delta: DeltaBody }).delta.text, 'a');
  assert.deepEqual((events.at(-1) as { partials: unknown[] }).partials, []);
  assert.ok(!('partials' in session.activity()));
  await observer.return();
});

test('partials flow through activity and steer invalidation', async t => {
  const gate = Promise.withResolvers<void>();
  const protocol = new StreamProtocol([
    script([delta('text', 'first')], 'first', gate),
    script([delta('text', 'second')], 'second'),
  ]);
  const area = space(t, chat(), protocol);
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('r1', 'go');
  const turnId = inputValue(session, 'r1').turnId;
  const watchedItems = await collect(watched, item => item.type === 'delta');
  assert.equal((watchedItems.at(-1) as { delta: DeltaBody }).delta.text, 'first');
  // 提交一个无关批:活动事件携带当前进程真实持有的草稿。
  session.appendBusiness([{ id: 'watch-marker', value: 1 }]);
  const marker = await collect(watched, isActivity);
  const partial = (marker.at(-1) as { partials: { blocks: unknown; attempt: number; turnId: string | null }[] }).partials[0];
  assert.deepEqual(partial.blocks, [{ type: 'text', text: 'first' }]);
  assert.deepEqual([partial.attempt, partial.turnId], [1, turnId]);
  // 有效 steer 使原完成候选失效:claim 同批丢弃其草稿,第二轮新块新序号。
  const steered = await session.submit('s1', 'new', { mode: 'steer' });
  const queued = session.watch({ requestId: 's1' });
  const queuedInitial = await eventOf(queued);
  assert.equal((queuedInitial as { input: { progress: { phase: string } } }).input.progress.phase, 'queued');
  assert.equal((queuedInitial as { partial?: unknown }).partial, null);
  gate.resolve();
  const queuedItems = await collect(queued, item => item.type === 'result');
  // 排队未纳入的输入不获运行中主 turn 预览;claim 后才纳入并收到 delta。
  const included = queuedItems.filter(item => item.type === 'delta');
  assert.deepEqual(included.map(item => [(item as { delta: DeltaBody }).delta.sequence, (item as { delta: DeltaBody }).delta.text]),
    [[1, 'second']]);
  assert.notEqual((included[0] as { delta: DeltaBody }).delta.requestRef,
    (watchedItems.at(-1) as { delta: DeltaBody }).delta.requestRef);
  const claim = queuedItems.find(item => item.type === 'snapshot'
    && (item as { input: { progress: { phase: string } } }).input.progress.phase === 'conversation');
  assert.ok(claim !== undefined);
  assert.equal((claim as { partial?: unknown }).partial, null);
  // claim 批的活动事件 partials 为空(候选已失效);新轮请求的尝试从 1 重新计序。
  const second = await collect(watched, item => item.type === 'delta' && (item as { delta: DeltaBody }).delta.text === 'second');
  assert.equal((second.at(-1) as { delta: DeltaBody }).delta.sequence, 1);
  const final = await collect(watched, item => isActivity(item)
    && (item as { conversations?: { status: string }[] }).conversations?.[0]?.status === 'completed');
  assert.deepEqual((final.at(-1) as { partials: unknown[] }).partials, []);
  assert.equal(session.previewObservations().length, 0);
  await bounded(steered.wait());
  await queued.return();
  await watched.return();
});

test('parallel child interleaving keeps block identity', async t => {
  const one = [delta('reasoning', 'r1', 0), delta('text', 'a1', 1), delta('text', 'a2', 1)];
  const two = [delta('reasoning', 'r2', 0), delta('text', 'b1', 1), delta('text', 'b2', 1)];
  const program = defineWorkflowChannel({
    name: 'flow', version: '1', initial: (content: string) => content,
    advance: async (_progress: unknown, ctx: WorkflowContext) => {
      ctx.finish(await Promise.all([ctx.investigate('one', 'probe', 'one'), ctx.investigate('two', 'probe', 'two')]));
    },
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END } } },
  });
  const area = space(t, program, new StreamProtocol([
    script(one, toolResult(['end', '{"answer":"one"}'])),
    script(two, toolResult(['end', '{"answer":"two"}'])),
  ]));
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('roots', 'go');
  const inputs = session.watch({ requestId: 'roots' });
  const inputItems = await collect(inputs, item => item.type === 'result');
  const events = await collect(watched, item => {
    if (!isActivity(item)) return false;
    const requests = (item as { requests?: { status: string }[] }).requests ?? [];
    // 空 requests 的早期活动事件不算:全部完成必须是已见请求之后的终态。
    return requests.length > 0 && requests.every(row => row.status === 'completed');
  });
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: [{ answer: 'one' }, { answer: 'two' }] });
  const deltas = events.filter((item): item is WatchEvent & { type: 'delta' } => item.type === 'delta');
  assert.equal(deltas.length, 6);
  const refs = deltas.map(item => item.delta.requestRef);
  assert.equal(new Set(refs).size, 2);
  assert.deepEqual(deltas.filter(item => item.delta.requestRef === refs[0]).map(item => item.delta.sequence), [1, 2, 3]);
  assert.deepEqual(deltas.filter(item => item.delta.requestRef === refs[1]).map(item => item.delta.sequence), [1, 2, 3]);
  assert.deepEqual(deltas.filter(item => item.delta.requestRef === refs[0])
    .map(item => [item.delta.kind, item.delta.text]), [['reasoning', 'r1'], ['text', 'a1'], ['text', 'a2']]);
  assert.deepEqual(deltas.filter(item => item.delta.requestRef === refs[1])
    .map(item => [item.delta.kind, item.delta.text]), [['reasoning', 'r2'], ['text', 'b1'], ['text', 'b2']]);
  // 交错到达:两个请求的内容不拼接成一条流。
  const switches = refs.slice(1).filter((ref, at) => ref !== refs[at]).length;
  assert.ok(switches >= 2, 'the two child streams must interleave');
  // 每个 child delta 携自己的真实 conversationId/turnId。
  const last = events.at(-1) as { conversations: { conversationId: string; turnId: string | null }[] };
  const rows = new Map(last.conversations.map(row => [row.conversationId, row.turnId]));
  const identities = new Map(deltas.map(item => [item.delta.requestRef, [item.conversationId, item.turnId] as const]));
  assert.equal(identities.size, 2);
  for (const [cid, turn] of identities.values()) {
    assert.ok(cid !== null && rows.has(cid));
    assert.equal(turn, rows.get(cid));
  }
  // child 正文不进入 input watch。
  assert.equal(inputItems.filter(item => item.type === 'delta').length, 0);
  assert.equal(session.previewObservations().length, 0);
  await inputs.return();
  await watched.return();
});

test('summary retry clears failed attempt and restarts sequence', async t => {
  // 与 compaction-trigger 相同的预算夹具:contextTokens 6000,REPLY/QUESTION 触发摘要。
  const provider: Provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };
  const REPLY = 'a'.repeat(12000);
  const QUESTION = 'u'.repeat(6000);
  const SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const protocol = new StreamProtocol([
    script([], REPLY),
    script([delta('text', 'draft')], new ModelError('transport')),
    script([delta('text', 'fine ')], SUMMARY),
    script([], 'done'),
  ]);
  const area = space(t, chat(), protocol, { provider });
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  // 首轮短输入使摘要范围只携带 REPLY;QUESTION 留作保留尾部并触发预算。
  await bounded((await session.submit('r1', 'q1')).wait());
  await bounded(session.whenIdle());
  const submission = await session.submit('r2', QUESTION);
  const inputs = session.watch({ requestId: 'r2' });
  const inputItems = await collect(inputs, item => item.type === 'result');
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  const deltas: DeltaBody[] = [];
  let item: AnyWatchEvent = await eventOf(watched);
  // 先收齐 summary 的两个 chunk,再排干到 r2 完成(首轮完成不算)。
  while (deltas.length < 2) {
    if (item.type === 'delta') deltas.push(item.delta);
    item = await eventOf(watched);
  }
  const drain = async (): Promise<void> => {
    while (!(isActivity(item) && (item as { requests?: { status: string }[] }).requests?.some(row => row.status === 'completed') === true)) {
      item = await eventOf(watched);
    }
  };
  await drain();
  // summary 尝试失败即丢草稿;重试的第二次尝试从 1 重新计序。
  assert.deepEqual(deltas.map(one => [one.attempt, one.sequence]), [[1, 1], [2, 1]]);
  assert.deepEqual(deltas.map(one => one.text), ['draft', 'fine ']);
  // summary 无对应 assistant 消息:采用后即清除,input watch 无 delta。
  assert.equal(inputItems.filter(entry => entry.type === 'delta').length, 0);
  assert.ok(!('partials' in session.activity()));
  assert.equal(session.previewObservations().length, 0);
  await inputs.return();
  await watched.return();
});

test('cancel clears draft and retained window before settlement', async t => {
  const gate = Promise.withResolvers<void>();
  const protocol = new StreamProtocol([script([delta('text', 'kept')], 'late', gate)]);
  const area = space(t, chat(), protocol);
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('r1', 'go');
  const inputs = session.watch({ requestId: 'r1' });
  await eventOf(inputs);
  const kept = await collect(inputs, item => item.type === 'delta');
  assert.equal((kept.at(-1) as { delta: DeltaBody }).delta.text, 'kept');
  const stopping = session.cancel();
  const turnId = inputValue(session, 'r1').turnId as string;
  await until(() => {
    const turn = session.journal.records.get(`turn:${turnId}`);
    return isJsonObject(turn) && turn.status === 'cancelled';
  });
  gate.resolve();
  // 消费退出但尚未结算:重连仍读到合法草稿(保留窗口一)。
  await until(() => submission.published());
  const reconnect = session.watch();
  const snapshot = await eventOf(reconnect) as WatchEvent & { type: 'snapshot' };
  assert.equal(snapshot.partials.length, 1);
  assert.deepEqual(snapshot.partials[0].blocks, [{ type: 'text', text: 'kept' }]);
  await bounded(stopping);
  // 停止结算 pending attempt 后草稿移除;迟到流不能复活已失效 handle。
  const cleared = await collect(reconnect, item => isActivity(item) && item.partials.length === 0);
  assert.ok(cleared.length >= 1);
  assert.equal(session.previewObservations().length, 0);
  const inputItems = await collect(inputs, item => item.type === 'result');
  assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });
  const clearedInput = inputItems.filter(item => item.type === 'snapshot').at(-1) as { partial?: unknown };
  assert.equal(clearedInput.partial, null);
  await inputs.return();
  await reconnect.return();
  await watched.return();
});

test('retained window reconnect before message commit', async t => {
  const childGate = Promise.withResolvers<void>();
  const parentGate = Promise.withResolvers<void>();
  const parent = new StreamProtocol([
    script([], createCall('a')),
    script([delta('text', 'done-draft')], 'done', parentGate),
  ]);
  const child = new StreamProtocol([
    script([delta('text', 'child-draft')], toolResult(['end', '{"answer":"found"}']), childGate),
  ]);
  const area = space(t, chat(DELEGATION), new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]])));
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('r1', 'go');
  let parentRef: string | undefined;
  while (parentRef === undefined) {
    const item = await eventOf(watched);
    if (item.type === 'delta' && item.delta.text === 'done-draft') parentRef = item.delta.requestRef;
  }
  // 两个会话的草稿都由本进程实际持有(child 的 chunk 可能稍后一拍折入)。
  await until(() => session.activity().partials?.length === 2);
  // 释放 parent:plain 回答已采用但 child 未收束,消息未写(保留窗口二)。
  parentGate.resolve();
  await until(() => session.previewObservations().some(entry => entry.observation.retained));
  const retained = session.previewObservations().find(entry => entry.observation.retained);
  assert.ok(retained !== undefined);
  assert.deepEqual(retained.observation.preview, [{ type: 'text', text: 'done-draft' }]);
  const reconnected = session.watch();
  const snapshot = await eventOf(reconnected) as WatchEvent & { type: 'snapshot' };
  const kept = snapshot.partials.filter(item => item.requestRef === parentRef);
  assert.equal(kept.length, 1);
  assert.deepEqual(kept[0].blocks, [{ type: 'text', text: 'done-draft' }]);
  const inputs = session.watch({ requestId: 'r1' });
  const inputSnapshot = await eventOf(inputs);
  // 主 conversation 正文不混入 child 草稿。
  assert.deepEqual((inputSnapshot as { partial?: unknown }).partial, [{ type: 'text', text: 'done-draft' }]);
  // child 收束后消息提交:先 message,再清除 partial 的 snapshot,后 result。
  childGate.resolve();
  const inputItems = await collect(inputs, item => item.type === 'result');
  const cleared = inputItems.filter(item => item.type === 'snapshot').at(-1);
  assert.ok(cleared !== undefined);
  assert.equal((cleared as { partial?: unknown }).partial, null);
  const message = inputItems.find(item => item.type === 'message');
  assert.ok(message !== undefined);
  // response 绑定在提交记录上核对(公开历史投影按提交携带同一引用)。
  const view = (message as { message: { index: number } }).message;
  const committed = session.journal.records.get(`message:${view.index}`);
  assert.ok(isJsonObject(committed) && committed.responseRef === parentRef);
  assert.ok(inputItems.indexOf(message) < inputItems.indexOf(cleared));
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(session.previewObservations().length, 0);
  assert.ok(!('partials' in session.activity()));
  await inputs.return();
  await reconnected.return();
  await watched.return();
});

test('pending ask authorizes its original material', async t => {
  const accesses: Access[] = [];
  const build = (): ProviderProtocol => {
    const child = new StreamProtocol([
      script([], toolResult(['end', '{"answer":"found"}'])),
      script([delta('text', 'ask-draft')], 'from evidence'),
    ]);
    const parent = new StreamProtocol([
      script([], createCall('a')),
      script([], observeChild(true)),
      script([], messageCall('ask', 'what?')),
      script([], 'done'),
    ]);
    return new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  };
  const area = space(t, chat(DELEGATION), build(), {
    authorize: access => {
      accesses.push(access);
      return true;
    },
  });
  const session = area.session;
  const watched = session.watch();
  await eventOf(watched);
  const submission = await session.submit('r1', 'go');
  let askRef: string | undefined;
  while (askRef === undefined) {
    const item = await eventOf(watched);
    if (item.type === 'delta' && item.delta.text === 'ask-draft') askRef = item.delta.requestRef;
  }
  // pending ask 的草稿按其原模型与原材料闭包授权,不等未来回执。
  assert.ok(accesses.some(access => access.model !== undefined));
  assert.ok(accesses.some(access => access.tool !== undefined));
  const inputs = session.watch({ requestId: 'r1' });
  const inputItems = await collect(inputs, item => item.type === 'result');
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  // ask 无对应 assistant 消息:采用后清除,input watch 不获 ask 预览。
  assert.equal(inputItems.filter(item => item.type === 'delta').length, 0);
  assert.ok(!('partials' in session.activity()));
  assert.equal(session.previewObservations().length, 0);
  await inputs.return();
  await watched.return();

  // 业务完成后撤销 end 调用的材料读取权:排队中的 ask 预览在交付时按
  // 原 producer 闭包拒绝,已提交业务不变。
  let deny = false;
  const second = space(t, chat(DELEGATION), build(), {
    authorize: access => !deny || !(access.action === 'read' && access.tool?.name === 'end'),
  });
  const watchedAgain = second.session.watch();
  await eventOf(watchedAgain);
  const submissionAgain = await second.session.submit('r1', 'go');
  assert.deepEqual(await bounded(submissionAgain.wait()), { status: 'completed', output: 'done' });
  deny = true;
  for (;;) {
    try {
      const item = await eventOf(watchedAgain);
      assert.notEqual(item.type, 'delta');
    } catch (error) {
      assert.ok(code('forbidden', 403)(error));
      break;
    }
  }
  await exhausted(watchedAgain);
});

test('delta delivery revocation, unknown answer and principal change', async t => {
  for (const decision of [false, null] as const) {
    const gate = Promise.withResolvers<void>();
    const protocol = new StreamProtocol([script([delta('text', 'secret')], 'done', gate)]);
    let readRevoked = false;
    const denyMaterial: Authorize = access => {
      const materialRead = access.action === 'read' && (access.model !== undefined || (access.sources?.length ?? 0) > 0);
      return readRevoked && materialRead ? decision : true;
    };
    const area = space(t, gen(), protocol, { authorize: denyMaterial });
    const session = area.session;
    const observer = session.watch();
    await eventOf(observer);
    const submission = await session.submit('r1', 'go');
    try {
      // 撤权发生在流中:等 delta 排队后再撤销材料读取权。
      await until(() => session.previewObservations().some(({ observation }) => observation.lastDelta?.text === 'secret'));
      readRevoked = true;
      for (;;) {
        try {
          const item = await eventOf(observer);
          assert.notEqual(item.type, 'delta');
        } catch (error) {
          assert.ok(code(decision === false ? 'forbidden' : 'authorization-unavailable',
            decision === false ? 403 : 503)(error));
          break;
        }
      }
    } finally {
      gate.resolve();
    }
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
    await exhausted(observer);
    assert.equal(session.watchers.size, 0);
  }
  const gate = Promise.withResolvers<void>();
  const protocol = new StreamProtocol([script([delta('text', 'secret')], 'done', gate)]);
  const area = space(t, gen(), protocol);
  const session = area.session;
  const observer = session.watch();
  await eventOf(observer);
  const submission = await session.submit('r1', 'go');
  area.principal.id = 'different';
  await assert.rejects(bounded(observer.next()), code('forbidden', 403));
  gate.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  assert.equal(session.watchers.size, 0);
});

test('thirty two notice budget counts deltas without blocking', async t => {
  const chunks = Array.from({ length: 40 }, (_, index) => delta('text', `c${String(index).padStart(2, '0')}`));
  const protocol = new StreamProtocol([script(chunks, 'done')]);
  const area = space(t, gen(), protocol);
  const session = area.session;
  const observer = session.watch();
  await eventOf(observer);
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: 'done' });
  await assert.rejects(bounded(observer.next()), code('slow-observer', 503));
  await exhausted(observer);
  assert.equal(session.watchers.size, 0);
  // 正文预算同样一次结束:1MiB 草稿后再来一小块即溢出,业务不阻塞。
  const big = new StreamProtocol([script([delta('text', 'x'.repeat(1024 * 1024)), delta('text', 'y')], new ModelError('transport'))]);
  const second = space(t, gen(), big);
  const observerAgain = second.session.watch();
  await eventOf(observerAgain);
  const submissionAgain = await second.session.submit('r1', 'go');
  assert.deepEqual(await bounded(submissionAgain.wait()), { status: 'failed', code: 'transport', retryable: true });
  await assert.rejects(bounded(observerAgain.next()), code('slow-observer', 503));
  await exhausted(observerAgain);
  assert.equal(second.session.watchers.size, 0);
});
