/** Each send authorizes its own frozen sources before it registers an attempt.

    Baseline: `python/tests/test_source_window_final.py` and
    `python/tests/test_dispatch_source_accounting.py`. Every real send point — an
    answer round, a compaction summary, a delegated ask, a workflow/loop direct
    request and a generation sample — checks the frozen request's whole
    `sources` set (a selected `skill:<id>`, the material a consumed internal
    message relayed) after its last host callback and before its `pending`
    attempt. A generation sample checks the same set again under the registered
    attempt, and a direct request settles the attempt it already registered
    before a deadline propagates.

    A refused dispatch is therefore `failed`/`forbidden`, an unconfirmable one
    `blocked`/`authorization-unavailable`, with zero provider calls and no
    `pending` attempt left behind: the metrics of a send that never happened
    cannot count as spend. An allowed dispatch keeps the previous behaviour —
    one numbered attempt per send, its observed `usage` intact. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { HEADINGS } from '../src/core/context/compaction.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol, Usage } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SKILL_BODY = 'SKILLBODY_SOURCE_WINDOW_0f4c';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DEEP_MARKER = 'Take the deep path.';
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const USAGE: Usage = { input: 13, output: 5 };
const DELEGATION: DelegationInput = {
  maxGeneration: 3,
  maxChildren: 8,
  targets: {
    probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA },
    deep: { model: 'prov/text', instructions: DEEP_MARKER, end: END_SCHEMA },
  },
};
const SMALL_PROVIDER: Provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };

/** One plain completion result event. */
function textResult(text: string): ModelResult {
  return { text, stop: 'stop' };
}

/** One tool-call result event; each call is a (name, raw-arguments) pair. */
function toolResult(...calls: [string, string][]): ModelResult {
  return { text: '', stop: 'tools', toolCalls: calls.map(([name, args], index) => ({ id: `call_${index}`, name, arguments: args })) };
}

/** The host's current authority: record every access and decide armed reads.

    `arm(verdict)` decides the next plain material read — one explicit source
    set and no tool. `hold(verdict)` decides the next read of any shape, for a
    send point whose window re-reads a whole History rather than one set.
    `armWhen(predicate, verdict)` waits for a committed fact and then decides
    the next one. Every other access is allowed. */
class Authority {
  readonly seen: Access[] = [];
  private readonly rules: { when: () => boolean; verdict: boolean | null; anyRead: boolean }[] = [];

  call: Authorize = access => {
    this.seen.push(access);
    if (access.action !== 'read') return true;
    const plain = access.tool === undefined && (access.sources?.length ?? 0) > 0;
    const at = this.rules.findIndex(rule => (rule.anyRead || plain) && rule.when());
    if (at < 0) return true;
    const [rule] = this.rules.splice(at, 1);
    return rule!.verdict;
  };

  /** Decide exactly the next plain material read. */
  arm(verdict: boolean | null): void {
    this.rules.push({ when: () => true, verdict, anyRead: false });
  }

  /** Decide exactly the next read, whatever shape it takes. */
  hold(verdict: boolean | null): void {
    this.rules.push({ when: () => true, verdict, anyRead: true });
  }

  /** Decide the first plain material read after the predicate holds. */
  armWhen(when: () => boolean, verdict: boolean | null): void {
    this.rules.push({ when, verdict, anyRead: false });
  }

  /** The plain material reads: one source set, no tool. */
  sourceReads(): (readonly string[])[] {
    return this.seen
      .filter(access => access.action === 'read' && (access.sources?.length ?? 0) > 0 && access.tool === undefined)
      .map(access => [...(access.sources ?? [])]);
  }
}

/** One scripted conversation lane; every model request consumes its next step. */
class Lane {
  streams = 0;
  private readonly steps: (ModelResult | ((request: ModelRequest) => ModelResult))[];

  constructor(steps: readonly (ModelResult | ((request: ModelRequest) => ModelResult))[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected model request on a spent lane');
    yield { type: 'result', ...(typeof step === 'function' ? step(request) : step) };
  }
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Router implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];

  constructor(readonly lanes: ReadonlyMap<string, ProviderProtocol>, private readonly usage?: Usage) {}

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) {
      if (!marker.includes(key)) continue;
      if (this.usage !== undefined) yield { type: 'usage', usage: { ...this.usage } };
      yield* lane.stream(request, new AbortController().signal);
      return;
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** Protocol double reporting one usage snapshot before each scripted result. */
class UsageProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  private readonly outcomes: ModelResult[];

  constructor(outcomes: readonly ModelResult[], private readonly usage: Usage = USAGE) {
    this.outcomes = [...outcomes];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const next = this.outcomes.shift();
    assert.ok(next !== undefined, 'unexpected extra dispatch');
    yield { type: 'usage', usage: { ...this.usage } };
    yield { type: 'result', ...next };
  }
}

/** One skill directory holding the single body the inputs select. */
function skillRoot(t: TestContext): string {
  const root = mkdtempSync(join(tmpdir(), 'solaris-source-window-skills-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, 'doc'), { recursive: true });
  writeFileSync(join(root, 'doc', 'SKILL.md'), SKILL_BODY, 'utf8');
  return root;
}

/** Every conversation id the caller's own committed create receipts carry. */
function createdIds(request: ModelRequest): string[] {
  const found: string[] = [];
  for (const message of request.payload.messages) {
    if (message.role !== 'tool') continue;
    let parsed: unknown;
    try { parsed = JSON.parse(message.content); } catch { continue; }
    if (typeof parsed === 'object' && parsed !== null && typeof (parsed as { conversationId?: unknown }).conversationId === 'string') {
      found.push((parsed as { conversationId: string }).conversationId);
    }
  }
  assert.ok(found.length > 0, 'no create receipt in the caller history');
  return found;
}

type OpenOptions = {
  readonly channel: Parameters<typeof createAgentServer>[0]['channels'][number];
  readonly protocol: ProviderProtocol;
  readonly authorize: Authorize;
  readonly tools?: readonly ToolDefinition[];
  readonly provider?: Provider;
};

/** One test's data directory plus every server it opened. */
class Workspace {
  readonly dataDir: string;
  private readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-source-window-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Assemble one server over the channel and open its session. */
  open(options: OpenOptions): Session {
    const server = createAgentServer({
      dataDir: this.dataDir,
      channels: [options.channel],
      providers: [options.provider ?? PROVIDER],
      authorize: options.authorize,
      resolveCredential: () => 'secret',
      protocol: options.protocol,
      ...(options.tools === undefined ? {} : { registeredTools: options.tools }),
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: options.channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  }
}

/** Every committed record under one journal prefix, in first-insertion order. */
function records(session: Session, prefix: string): [string, Record<string, unknown>][] {
  return [...session.journal.records]
    .filter(([id, value]) => id.startsWith(prefix) && typeof value === 'object' && value !== null)
    .map(([id, value]) => [id, value as Record<string, unknown>]);
}

/** Every attempt record's latest state. */
function attemptStates(session: Session): Record<string, unknown>[] {
  return records(session, 'attempt:').map(([, value]) => value);
}

/** The committed versions of one request's first attempt. */
function attemptVersions(session: Session, requestRef: string): Record<string, unknown>[] {
  return session.journal.versions(`attempt:${requestRef}:1`).map(version => version.value as Record<string, unknown>);
}

/** Whether any attempt is still `pending`. */
function pendingAttempt(session: Session | undefined): boolean {
  return session !== undefined && attemptStates(session).some(value => value.status === 'pending');
}

/** One skill-selecting interactive channel over the given tool face. */
function interactiveChannel(skills: string, tools: readonly string[] = []): ReturnType<typeof defineInteractiveChannel> {
  const knowledge: ConfigurationDeclaration['knowledge'] = { directory: skills, ids: ['doc'] };
  return defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 }, tools: [...tools], configuration: { knowledge },
  });
}

/** Select the skill in the session's live branch; admission stamps it per input. */
function selectSkill(session: Session): void {
  session.configure({ knowledge: ['doc'] }, { branchId: session.configuration().branchId! });
}

for (const [label, verdict, expected] of [
  ['a decided refusal', false, { status: 'failed', code: 'forbidden' }],
  ['an unavailable decision', null, { status: 'blocked', code: 'authorization-unavailable' }],
] as const) {
  test(`an answer round whose selected source was revoked after the first round never sends again: ${label}`, async t => {
    const authority = new Authority();
    const space = new Workspace(t);
    const echo = defineTool({ name: 'echo', description: 'Echo one word', parameters: { type: 'object' }, execute: () => ({ word: 'hi' }) });
    const lane = new Lane([
      // The first round already sent; revoking here is what the second round's
      // own dispatch window must observe before it registers an attempt.
      () => {
        authority.arm(verdict);
        return toolResult(['echo', '{}']);
      },
      textResult('never'),
    ]);
    const session = space.open({
      channel: interactiveChannel(skillRoot(t), ['echo']),
      protocol: new Router(new Map([[PARENT_MARKER, lane]])),
      authorize: authority.call,
      tools: [echo],
    });
    selectSkill(session);
    assert.deepEqual(await (await session.submit('r1', 'go')).wait(), expected);
    // 拒绝沿既有失败路径落地:第二轮 provider 零调用
    assert.equal(lane.streams, 1);
    // 冻结的第二轮请求保留来源,拒绝不改写它
    const answers = records(session, 'request:').map(([, value]) => value).filter(value => value.purpose === 'answer');
    assert.deepEqual(answers.map(value => value.sources), [['skill:doc'], ['skill:doc']]);
    // 接纳、第一轮派发、第二轮派发(拒绝)各按同一来源询问一次
    assert.deepEqual(authority.sourceReads(), [['skill:doc'], ['skill:doc'], ['skill:doc']]);
    // 被拒派发没有 pending attempt:只有第一轮那一次
    assert.deepEqual(attemptStates(session).map(value => [value.number, value.status]), [[1, 'succeeded']]);
    assert.equal(pendingAttempt(session), false);
  });
}

test('a summary whose selected source was revoked after its admission never sends and registers no attempt', async t => {
  const authority = new Authority();
  const space = new Workspace(t);
  const protocol = new UsageProtocol([textResult(REPLY), textResult(SUMMARY)]);
  const session = space.open({ channel: interactiveChannel(skillRoot(t)), protocol, authorize: authority.call, provider: SMALL_PROVIDER });
  assert.deepEqual(await (await session.submit('first', 'hello')).wait(), { status: 'completed', output: REPLY });
  // 第二个输入才选定 skill:它的接纳是第一次来源询问,摘要发送是第二次
  selectSkill(session);
  // The compaction marker is committed before the summary is sampled, so this
  // refuses exactly the summary's own source check.
  authority.armWhen(() => records(session, 'compaction:').length > 0, false);
  assert.deepEqual(await (await session.submit('second', QUESTION)).wait(), { status: 'failed', code: 'forbidden' });
  // 摘要从未发送:只有首轮 REPLY
  assert.equal(protocol.calls, 1);
  assert.deepEqual(authority.sourceReads(), [['skill:doc'], ['skill:doc']]);
  const [span] = records(session, 'compaction:').map(([, value]) => value);
  assert.ok(span !== undefined);
  assert.equal(span.replacement, undefined);
  const summary = session.journal.records.get(`request:${String(span.summary)}`) as Record<string, unknown>;
  // 摘要请求已冻结并保留来源;被拒派发没有登记它的 attempt
  assert.deepEqual(summary.sources, ['skill:doc']);
  assert.deepEqual(attemptVersions(session, String(span.summary)), []);
  assert.deepEqual(attemptStates(session).map(value => value.status), ['succeeded']);
  assert.equal(pendingAttempt(session), false);
});

for (const [label, verdict, expected] of [
  ['a decided refusal', false, { status: 'completed', output: 'done' }],
  ['an unavailable decision', null, { status: 'blocked', code: 'authorization-unavailable' }],
] as const) {
  test(`an ask whose frozen target History was revoked before its send never dispatches: ${label}`, async t => {
    const authority = new Authority();
    const space = new Workspace(t);
    const box: { session?: Session } = {};
    const query = defineTool({ name: 'query', description: 'Look one record up', parameters: { type: 'object' }, execute: () => ({ found: 'the record' }), sources: ['doc:private'] });
    let armed = false;
    const askRequest = (session: Session | undefined): boolean =>
      session !== undefined && records(session, 'request:').some(([, value]) => value.purpose === 'ask');
    // The ask commits its request before its execute check, so arming there
    // leaves the whole target-History window — the last host callback and the
    // pending attempt — inside the refusal.
    const authorize: Authorize = access => {
      if (!armed && access.action === 'execute' && askRequest(box.session)) {
        armed = true;
        authority.hold(verdict);
      }
      return authority.call(access);
    };
    const parent = new Lane([
      toolResult(['conversation_create', JSON.stringify({ key: 'reader', target: 'probe', material: 'dig' })]),
      request => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [createdIds(request).at(-1)], wait: true })]),
      request => toolResult(['conversation_message', JSON.stringify({ mode: 'ask', conversationId: createdIds(request).at(-1), content: 'status?' })]),
      textResult('done'),
    ]);
    const child = new Lane([
      toolResult(['query', '{}']),
      toolResult(['end', '{"answer": "ok"}']),
      textResult('the child found the record'),
    ]);
    const channel = defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER,
      sampling: { maxOutputTokens: 256 }, tools: ['query'], delegation: DELEGATION,
    });
    const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
    const session = space.open({ channel, protocol, authorize, tools: [query] });
    box.session = session;
    assert.deepEqual(await (await session.submit('r1', 'go')).wait(), expected);
    const [[ref]] = records(session, 'request:').filter(([, value]) => value.purpose === 'ask');
    // provider 从未看到 ask 指令:转述材料在派发前就被拒
    assert.equal(
      protocol.requests.some(request => request.payload.messages.some(item => item.content === ASK_INSTRUCTION)),
      false,
    );
    // 被拒 ask 没有登记它的 attempt,也没有留下 pending
    assert.deepEqual(attemptVersions(session, String(ref).slice('request:'.length)), []);
    assert.equal(pendingAttempt(session), false);
    // 拒绝落在 conversation_message 调用自己的错误回执上
    const refused = records(session, 'call:').map(([, value]) => value).find(value => value.name === 'conversation_message');
    assert.notEqual(refused?.status, 'succeeded');
    if (verdict === false) assert.equal((refused?.error as { code?: string } | undefined)?.code, 'forbidden');
  });
}

for (const [label, verdict, expected] of [
  ['a decided refusal', false, { status: 'failed', code: 'forbidden' }],
  ['an unavailable decision', null, { status: 'blocked', code: 'authorization-unavailable' }],
] as const) {
  test(`a generation sample whose source was revoked after its execute callback never sends: ${label}`, async t => {
    const authority = new Authority();
    const space = new Workspace(t);
    const box: { session?: Session } = {};
    let armed = false;
    // The execute check that sees a registered attempt is the last host
    // callback before the send, so the frozen source set is checked once more
    // under that attempt.
    const authorize: Authorize = access => {
      if (access.action === 'execute' && pendingAttempt(box.session)) armed = true;
      if (armed && access.action === 'read' && access.tool === undefined && (access.sources?.length ?? 0) > 0) return verdict;
      return authority.call(access);
    };
    const protocol = new UsageProtocol([textResult('never')]);
    const knowledge: ConfigurationDeclaration['knowledge'] = { directory: skillRoot(t), ids: ['doc'] };
    const channel = defineGenerationChannel({
      name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.',
      sampling: { maxOutputTokens: 256 }, configuration: { knowledge },
    });
    const session = space.open({ channel, protocol, authorize });
    box.session = session;
    selectSkill(session);
    assert.deepEqual(await (await session.submit('r1', 'q')).wait(), expected);
    // provider 零调用:skill 正文没有越过最后一道来源复核
    assert.equal(protocol.calls, 0);
    const [frozen] = records(session, 'request:');
    assert.ok(frozen !== undefined);
    const versions = attemptVersions(session, frozen[0].slice('request:'.length));
    // 已登记 attempt 按原身份结算:同号、同开始时间、无 usage
    assert.deepEqual(versions.map(value => value.status), ['pending', 'failed']);
    assert.deepEqual(versions.at(-1)?.error, { code: expected.code });
    assert.equal('usage' in (versions.at(-1) ?? {}), false);
    assert.equal(versions.at(-1)?.number, versions[0]?.number);
    assert.equal(versions.at(-1)?.startedAt, versions[0]?.startedAt);
    assert.equal(pendingAttempt(session), false);
  });
}

test('a loop direct request that reaches its deadline after registration settles that attempt first', async t => {
  const space = new Workspace(t);
  const box: { session?: Session } = {};
  const real = clock();
  // The deadline wins only after the attempt was registered, exactly like the
  // Python reference advancing the clock past the bound inside that window.
  const previous = useClock({
    now: () => (pendingAttempt(box.session) ? '2100-01-01T00:00:00.000Z' : real.now()),
    callLater: (milliseconds, callback) => real.callLater(milliseconds, callback),
  });
  t.after(() => useClock(previous));
  const protocol = new UsageProtocol([]);
  const channel = defineLoopChannel({
    name: 'tick', version: '1', intervalMs: 3600000,
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.' } } },
    initial: content => ({ input: content }),
    advance: async (_progress, ctx: WorkflowContext) => {
      ctx.finish(await ctx.request('phase', 'probe', 'material'));
    },
    limits: { timeoutMs: 60000 },
  });
  const session = space.open({ channel, protocol, authorize: () => true });
  box.session = session;
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'failed', code: 'deadline' });
  // 期限在登记后、发送前到期:attempt 先按原身份收尾,provider 零调用
  assert.equal(protocol.calls, 0);
  const [frozen] = records(session, 'request:');
  assert.ok(frozen !== undefined);
  const versions = attemptVersions(session, frozen[0].slice('request:'.length));
  assert.deepEqual(versions.map(value => value.status), ['pending', 'failed']);
  assert.deepEqual(versions.at(-1)?.error, { code: 'deadline' });
  assert.equal(versions.at(-1)?.number, versions[0]?.number);
  assert.equal(versions.at(-1)?.startedAt, versions[0]?.startedAt);
  assert.equal(pendingAttempt(session), false);
});

test('an allowed generation keeps one numbered attempt and its observed usage', async t => {
  const space = new Workspace(t);
  const authority = new Authority();
  const protocol = new UsageProtocol([textResult('answer')]);
  const knowledge: ConfigurationDeclaration['knowledge'] = { directory: skillRoot(t), ids: ['doc'] };
  const channel = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.',
    sampling: { maxOutputTokens: 256 }, configuration: { knowledge },
  });
  const session = space.open({ channel, protocol, authorize: authority.call });
  selectSkill(session);
  assert.deepEqual(await (await session.submit('r1', 'q')).wait(), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 1);
  // 接纳、登记前派发窗口与登记后的最后窗口各按同一来源询问一次
  assert.deepEqual(authority.sourceReads(), [['skill:doc'], ['skill:doc'], ['skill:doc']]);
  assert.deepEqual(attemptStates(session).map(value => [value.number, value.status, value.usage]), [[1, 'succeeded', USAGE]]);
  assert.equal(pendingAttempt(session), false);
});

test('an allowed ask keeps its registered attempt and the usage it observed', async t => {
  const space = new Workspace(t);
  const query = defineTool({ name: 'query', description: 'Look one record up', parameters: { type: 'object' }, execute: () => ({ found: 'the record' }), sources: ['doc:private'] });
  const parent = new Lane([
    toolResult(['conversation_create', JSON.stringify({ key: 'reader', target: 'probe', material: 'dig' })]),
    request => toolResult(['conversation_observe', JSON.stringify({ conversationIds: [createdIds(request).at(-1)], wait: true })]),
    request => toolResult(['conversation_message', JSON.stringify({ mode: 'ask', conversationId: createdIds(request).at(-1), content: 'status?' })]),
    textResult('done'),
  ]);
  const child = new Lane([
    toolResult(['query', '{}']),
    toolResult(['end', '{"answer": "ok"}']),
    textResult('the child found the record'),
  ]);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 }, tools: ['query'], delegation: DELEGATION,
  });
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]), USAGE);
  const session = space.open({ channel, protocol, authorize: () => true, tools: [query] });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: 'done' });
  const [[ref]] = records(session, 'request:').filter(([, value]) => value.purpose === 'ask');
  const [attempt] = attemptVersions(session, String(ref).slice('request:'.length)).slice(-1);
  // 未撤权的 ask 正常登记并保留观察到的 usage
  assert.deepEqual([attempt?.number, attempt?.status, attempt?.usage], [1, 'succeeded', USAGE]);
  assert.equal(pendingAttempt(session), false);
});
