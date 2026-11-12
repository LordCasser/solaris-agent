/** D9: an adopted compaction replacement continues the turn or investigation it belongs to.

    Every case freezes the on-disk journal while a dispatch is still open and
    then opens a second server over a byte copy of it, which is what a killed
    process leaves behind. An interruption inside a blocking compaction is not a
    lost answer: the summary is finished on its own request, and the replacement
    it adopts is then dispatched on the original conversation and turn — the
    main turn for an interactive input, the investigation for a workflow or loop
    round. Only after that position concludes does the input settle normally. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { HEADINGS, NOTE } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { logicalModelCalls } from '../src/core/execution/treeQuota.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL } from './fakes.js';

const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const MATERIAL = 'Keep this original investigation constraint verbatim.';
const TOOL_TEXT = 'x'.repeat(6000);
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const RESUMED = 'resumed answer';

type Outcome = ModelResult | ModelError;
type Fact = Record<string, unknown>;
type Recorded = Record<string, unknown>;
type Cold = { server: AgentServer; session: Session; protocol: ProviderProtocol };

function text(value: string): ModelResult { return { text: value, stop: 'stop' }; }
function tool(name: string, args: string): ModelResult {
  return { text: '', stop: 'tools', toolCalls: [{ id: 'provider-reused', name, arguments: args }] };
}

/** One scripted protocol that can hold a chosen dispatch open, as a crash would. */
class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly started = Promise.withResolvers<void>();
  readonly released = Promise.withResolvers<void>();
  /** Dispatch ordinal (0-based) whose stream waits until it is released. */
  hold: number | null = null;
  onResult?: (result: ModelResult) => void;

  constructor(private readonly outcomes: Outcome[]) {}

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    const at = this.requests.length - 1;
    const outcome = this.outcomes.shift();
    assert.ok(outcome !== undefined, 'unexpected extra dispatch');
    if (outcome instanceof ModelError) throw outcome;
    if (this.hold === at) {
      // The crash image is taken while this send is still in flight.
      this.started.resolve();
      await this.released.promise;
    }
    this.onResult?.(outcome);
    yield { type: 'result', ...outcome };
  }
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), 5000); })]);
  } finally { clearTimeout(timer); }
}

function compactions(records: ReadonlyMap<string, unknown>): CompactionRecord[] {
  return [...records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
}

function spanOf(records: ReadonlyMap<string, unknown>): CompactionRecord {
  const [span] = compactions(records);
  assert.ok(span !== undefined, 'no compaction was committed');
  return span;
}

function summaries(records: ReadonlyMap<string, unknown>): string[] {
  return [...records].filter(([id, value]) => id.startsWith('request:') && (value as Fact).purpose === 'summary').map(([id]) => id);
}

function attempts(records: ReadonlyMap<string, unknown>, reference: string): (Fact | undefined)[] {
  return [1, 2, 3].map(number => records.get(`attempt:${reference}:${number}`) as Fact | undefined);
}

function artifactDir(journalPath: string): string {
  return journalPath.replace(/\.jsonl$/, '.artifacts');
}

/** Freeze one open session's committed journal into a volume of its own. */
function frozenVolume(source: Session): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-continuation-'));
  const target = join(dir, basename(dirname(source.journal.path)), basename(source.journal.path));
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(source.journal.path, target);
  const artifacts = artifactDir(source.journal.path);
  if (existsSync(artifacts)) cpSync(artifacts, artifactDir(target), { recursive: true });
  return dir;
}

/** The adopted replacement of the one compaction this image carries. */
function replacementOf(records: ReadonlyMap<string, unknown>): string {
  const replacement = spanOf(records).replacement;
  assert.ok(replacement !== undefined, 'no replacement was adopted');
  return replacement;
}

type Harness = {
  readonly server: AgentServer;
  readonly session: Session;
  readonly protocol: Script;
  setAuthorize(next: Authorize): void;
  cold(protocol: ProviderProtocol, authorize?: Authorize): Cold;
};

/** One interactive session whose second input must compact its history. */
function harness(t: TestContext, protocol: Script, limits?: { timeoutMs?: number }): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-continuation-main-'));
  const servers: AgentServer[] = [];
  const volumes: string[] = [];
  const sessionId = randomUUID();
  let authorize: Authorize = () => true;
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', ...(limits === undefined ? {} : { limits }) });
  const open = (dir: string, next: ProviderProtocol, decision: Authorize): Cold => {
    const server = createAgentServer({
      dataDir: dir, channels: [channel], providers: [PROVIDER],
      authorize: access => decision(access), resolveCredential: () => 'secret', protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL }), protocol: next };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
    for (const dir of volumes) rmSync(dir, { recursive: true, force: true });
  });
  const opened = open(dataDir, protocol, access => authorize(access));
  return {
    ...opened, protocol,
    setAuthorize: next => { authorize = next; },
    cold: (next, decision) => {
      const dir = frozenVolume(opened.session);
      volumes.push(dir);
      return open(dir, next, decision ?? (access => authorize(access)));
    },
  };
}

type RoundHarness = {
  readonly server: AgentServer;
  readonly session: Session;
  readonly protocol: Script;
  readonly executed: string[];
  cold(protocol: ProviderProtocol): Cold;
};

/** One workflow or loop round whose single investigation is meant to compact. */
function roundHarness(t: TestContext, protocol: Script, kind: 'workflow' | 'loop'): RoundHarness {
  const dataDir = mkdtempSync(join(tmpdir(), `solaris-continuation-${kind}-`));
  const servers: AgentServer[] = [];
  const volumes: string[] = [];
  const sessionId = randomUUID();
  const executed: string[] = [];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    execute: (_args, context) => { executed.push(context.callRef); return TOOL_TEXT; }, toModel: value => value,
  });
  const configurations = { configurations: { probe: { model: 'prov/text', instructions: 'Probe briefly.', tools: ['fetch'], end: END } } };
  const advance = async (_progress: unknown, ctx: WorkflowContext): Promise<void> => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); };
  const channel = kind === 'workflow'
    ? defineWorkflowChannel({
      name: 'flow', version: '1', execute: configurations,
      initial: (content: string): { question: string } => ({ question: content }), advance,
    })
    : defineLoopChannel({
      name: 'tick', version: '1', intervalMs: 3600000, execute: configurations,
      initial: (content: string): { question: string } => ({ question: content }), advance,
    });
  const open = (dir: string, next: ProviderProtocol): Cold => {
    const server = createAgentServer({
      dataDir: dir, channels: [channel], providers: [PROVIDER], registeredTools: [fetch],
      authorize: () => true, resolveCredential: () => 'secret', protocol: next,
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }), protocol: next };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
    for (const dir of volumes) rmSync(dir, { recursive: true, force: true });
  });
  const opened = open(dataDir, protocol);
  return {
    ...opened, protocol, executed,
    cold: next => {
      const dir = frozenVolume(opened.session);
      volumes.push(dir);
      return open(dir, next);
    },
  };
}

/** Close one turn and leave the next input over budget, with its summary held open. */
async function heldSummary(h: Harness): Promise<CompactionRecord> {
  assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
  await h.session.submit('r2', QUESTION);
  await bounded(h.protocol.started.promise);
  return spanOf(h.session.journal.records);
}

/** Run the one round whose investigation summary is held open. */
async function heldInvestigation(h: RoundHarness): Promise<CompactionRecord> {
  await h.session.submit('r1', 'question');
  await bounded(h.protocol.started.promise);
  return spanOf(h.session.journal.records);
}

/** The conversation facts one investigation conversation keeps across a crash. */
function investigationFacts(records: ReadonlyMap<string, unknown>): { key: string; conversationId: string; turnId: string; messages: number } | null {
  for (const [key, value] of records) {
    if (!key.startsWith('conversation:investigation:') || !value || typeof value !== 'object') continue;
    const conversation = value as Recorded;
    const conversationId = conversation.conversationId as string;
    const messages = [...records.keys()].filter(id => id.startsWith(`message:${conversationId}:`)).length;
    return { key, conversationId, turnId: conversation.turnId as string, messages };
  }
  return null;
}

// ---- 主 turn ------------------------------------------------------------

test('an interrupted main-turn summary continues the same turn on its replacement', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
  protocol.hold = 1;
  const h = harness(t, protocol);
  const span = await heldSummary(h);
  const turnId = (h.session.journal.records.get('input:r2') as Recorded).turnId as string;
  const before = logicalModelCalls(h.session.journal.records, 'r2');

  const coldProtocol = new Script([text(SHORT_SUMMARY), text(RESUMED)]);
  const cold = h.cold(coldProtocol);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: RESUMED });

  // 摘要在原请求上下一次序号重发,随后才是采用后的替代派发。
  assert.equal(coldProtocol.requests.length, 2);
  const records = cold.session.journal.records;
  const [first, second] = attempts(records, span.summary);
  assert.deepEqual([first!.status, (first!.error as Fact).code], ['failed', 'stop-unknown']);
  assert.equal(second!.status, 'succeeded');
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  assert.equal(compactions(records).length, 1);
  const replacement = replacementOf(records);
  assert.equal((records.get(`request:${replacement}`) as FrozenRequest).replaces, span.source);
  assert.ok(coldProtocol.requests[1]!.payload.messages.some(message => message.content.startsWith(NOTE)), 'the replacement carries the adopted block');

  // 结果来自替代:同一个 turn 完成,正文与 responseRef 都是替代的。
  const turn = records.get(`turn:${turnId}`) as Fact;
  assert.deepEqual([turn.status, turn.responseRef], ['completed', replacement]);
  const messages = [...records].filter(([id]) => /^message:\d+$/.test(id)).map(([, value]) => value as Recorded);
  const answer = messages.at(-1)!;
  assert.deepEqual([answer.role, answer.content, answer.responseRef], ['assistant', RESUMED, replacement]);
  const turns = [...records].filter(([id, value]) => id.startsWith('turn:') && (value as Fact).requestId === 'r2');
  assert.equal(turns.length, 1, 'no second turn was opened');
  // 替代不计新的逻辑模型调用,摘要也只沿原请求续做一次。
  assert.equal(logicalModelCalls(records, 'r2'), before);
  assert.equal((records.get(`attempt:${replacement}:1`) as Fact).status, 'succeeded');
});

test('a saved candidate adopts and continues the turn without sampling the summary again', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
  const h = harness(t, protocol);
  let summaryReturned = false;
  protocol.onResult = result => { if (result.text === SHORT_SUMMARY) summaryReturned = true; };
  // The first host callback after the candidate is saved is the adoption
  // recheck: that is the crash window this case freezes.
  let cold: Cold | undefined;
  const coldProtocol = new Script([text(RESUMED)]);
  h.setAuthorize(() => {
    if (summaryReturned && cold === undefined) cold = h.cold(coldProtocol, () => true);
    return true;
  });
  assert.deepEqual(await bounded((await h.session.submit('r1', 'q1')).wait()), { status: 'completed', output: REPLY });
  await bounded((await h.session.submit('r2', QUESTION)).wait());
  const span = spanOf(h.session.journal.records);
  assert.ok(cold !== undefined, 'the crash window was captured');
  const replacementBefore = compactions(cold!.session.journal.records)[0]!.replacement;
  assert.equal(replacementBefore, undefined);

  const submission = await cold!.session.submit('r2', 'ignored on replay');
  assert.equal(cold!.session.recover(), true);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: RESUMED });

  // 已保存正文直接采用:零摘要重采样,随后只派发替代本身。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold!.session.journal.records;
  const [first, second] = attempts(records, span.summary);
  assert.equal(first!.text, SHORT_SUMMARY);
  assert.equal(second, undefined);
  const replacement = replacementOf(records);
  const turn = [...records].filter(([id, value]) => id.startsWith('turn:') && (value as Fact).requestId === 'r2').at(-1)![1] as Fact;
  assert.deepEqual([turn.status, turn.responseRef], ['completed', replacement]);
});

test('an already adopted main-turn replacement is dispatched on its original turn', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
  protocol.hold = 2;
  const h = harness(t, protocol);
  const span = await heldSummary(h);
  const turnId = (h.session.journal.records.get('input:r2') as Recorded).turnId as string;
  const adopted = replacementOf(h.session.journal.records);
  const before = logicalModelCalls(h.session.journal.records, 'r2');

  const coldProtocol = new Script([text(RESUMED)]);
  const cold = h.cold(coldProtocol);
  // 崩溃时替代的派发仍 pending,正是续行要按原身份收尾的那一次。
  assert.equal((h.session.journal.records.get(`attempt:${adopted}:1`) as Fact).status, 'pending');
  const submission = await cold.session.submit('r2', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: RESUMED });

  // 已采用:不再压缩、不再采样摘要,只把替代在原 turn 上派发一次。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold.session.journal.records;
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  assert.equal(compactions(records).length, 1);
  assert.equal(compactions(records)[0]!.replacement, adopted);
  const [first, second, third] = attempts(records, adopted);
  const turn = records.get(`turn:${turnId}`) as Fact;
  assert.deepEqual([turn.status, turn.responseRef], ['completed', adopted]);
  // 崩溃遗留的 pending attempt 以原身份收尾,重发用下一序号。
  assert.deepEqual([first!.status, (first!.error as Fact).code], ['failed', 'stop-unknown']);
  assert.equal(second!.status, 'succeeded');
  assert.equal(third, undefined);
  assert.equal(logicalModelCalls(records, 'r2'), before);
  // 重复 recover 既不重采样摘要,也不再派发第二次替代。
  cold.session.recover();
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(coldProtocol.requests.length, 1);
  assert.equal(attempts(records, adopted)[2], undefined);
});

// ---- workflow / loop 调查 ----------------------------------------------

for (const kind of ['workflow', 'loop'] as const) {
  test(`an interrupted ${kind} investigation summary continues its own conversation`, async t => {
    const protocol = new Script([tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), tool('fetch', '{"q":"2"}'), text(SHORT_SUMMARY), tool('end', '{"answer":"resumed"}')]);
    protocol.hold = 3;
    const h = roundHarness(t, protocol, kind);
    const span = await heldInvestigation(h);
    const conversation = investigationFacts(h.session.journal.records);
    assert.ok(conversation !== null);
    assert.equal(h.executed.length, 3);

    const coldProtocol = new Script([text(SHORT_SUMMARY), tool('end', '{"answer":"resumed"}')]);
    const cold = h.cold(coldProtocol);
    protocol.released.resolve();
    const submission = await cold.session.submit('r1', 'ignored on replay');
    assert.equal(cold.session.recover(), true);
    assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'resumed' } });

    const records = cold.session.journal.records;
    // 摘要在原请求上下一次序号重发,采用后同一次 drive 派发替代。
    const [first, second] = attempts(records, span.summary);
    assert.deepEqual([first!.status, (first!.error as Fact).code], ['failed', 'stop-unknown']);
    assert.equal(second!.status, 'succeeded');
    assert.deepEqual(summaries(records), [`request:${span.summary}`]);
    const replacement = replacementOf(records);
    assert.equal((records.get(`request:${replacement}`) as FrozenRequest).replaces, span.source);
    assert.equal(coldProtocol.requests.length, 2);
    assert.ok(coldProtocol.requests[1]!.payload.messages.some(message => message.content.startsWith(NOTE)), 'the replacement carries the adopted block');

    // 检查点不重建:同一个调查对话与 turn,原有回执保留,工具不再重放。
    const after = investigationFacts(records);
    assert.ok(after !== null);
    assert.deepEqual([after.key, after.conversationId, after.turnId], [conversation.key, conversation.conversationId, conversation.turnId]);
    // 续行只追加它自己那一轮的消息(声明 + 回执),没有重建对话。
    assert.ok(after.messages > conversation.messages, 'the continued round appended to the same conversation');
    assert.equal(h.executed.length, 3);
    assert.deepEqual([...records.keys()].filter(id => id.startsWith('conversation:investigation:')).length, 1);
    const entry = Object.values((records.get('workflow') as Recorded).investigations as Record<string, Fact>)[0]!;
    assert.deepEqual(entry, { conversationKey: conversation.key, status: 'completed', candidate: { answer: 'resumed' } });
    assert.equal(logicalModelCalls(records, 'r1'), logicalModelCalls(h.session.journal.records, 'r1'));
    // 检查点完成后的 advance 不再派发任何模型调用。
    assert.equal(coldProtocol.requests.length, 2);
    // loop 轮以普通终态收尾:调度推进随该轮终态批次落地,不等下一次恢复。
    if (kind === 'loop') {
      const loop = cold.session.view().loop as Recorded;
      assert.deepEqual([loop.status, loop.rounds], ['waiting', 1]);
      assert.equal(typeof loop.nextAt, 'string');
    }
  });
}

test('an already adopted investigation replacement drives its own turn without resampling', async t => {
  const protocol = new Script([tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), tool('fetch', '{"q":"2"}'), text(SHORT_SUMMARY), tool('end', '{"answer":"resumed"}')]);
  protocol.hold = 4;
  const h = roundHarness(t, protocol, 'workflow');
  const span = await heldInvestigation(h);
  const conversation = investigationFacts(h.session.journal.records);
  assert.ok(conversation !== null);
  const adopted = replacementOf(h.session.journal.records);
  const before = logicalModelCalls(h.session.journal.records, 'r1');

  const coldProtocol = new Script([tool('end', '{"answer":"resumed"}')]);
  const cold = h.cold(coldProtocol);
  protocol.released.resolve();
  const submission = await cold.session.submit('r1', 'ignored on replay');
  assert.equal(cold.session.recover(), true);
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: { answer: 'resumed' } });

  const records = cold.session.journal.records;
  assert.equal(coldProtocol.requests.length, 1);
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  assert.equal(compactions(records).length, 1);
  assert.equal(compactions(records)[0]!.replacement, adopted);
  const [first, second, third] = attempts(records, adopted);
  assert.deepEqual([first!.status, (first!.error as Fact).code], ['failed', 'stop-unknown']);
  assert.equal(second!.status, 'succeeded');
  assert.equal(third, undefined);
  const after = investigationFacts(records);
  assert.ok(after !== null);
  assert.deepEqual([after.key, after.conversationId, after.turnId], [conversation.key, conversation.conversationId, conversation.turnId]);
  assert.equal(h.executed.length, 3);
  assert.equal(logicalModelCalls(records, 'r1'), before);
});

// ---- 优先序 -------------------------------------------------------------

test('a reached deadline keeps its settlement and never dispatches the replacement', async t => {
  const previous = clock();
  let at = '2026-01-01T00:00:00.000Z';
  useClock({ now: () => at, callLater: (milliseconds, callback) => { const handle = setTimeout(callback, Math.max(0, milliseconds)); return { cancel: () => clearTimeout(handle) }; } });
  try {
    const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
    protocol.hold = 2;
    const h = harness(t, protocol, { timeoutMs: 60000 });
    await heldSummary(h);
    const adopted = replacementOf(h.session.journal.records);
    const record = h.session.journal.records.get('input:r2') as Recorded;

    const coldProtocol = new Script([]);
    const cold = h.cold(coldProtocol);
    at = record.deadlineAt as string;
    const submission = await cold.session.submit('r2', 'ignored on replay');
    assert.equal(cold.session.recover(), true);
    protocol.released.resolve();
    assert.deepEqual(await bounded(submission.wait()), { status: 'failed', code: 'deadline' });

    // 已到期限先于续行:替代不派发,已提交事实不被改写。
    assert.equal(coldProtocol.requests.length, 0);
    const records = cold.session.journal.records;
    assert.equal((records.get(`attempt:${adopted}:1`) as Fact).status, 'pending');
    assert.equal((records.get(`turn:${record.turnId as string}`) as Fact).status, 'failed');
  } finally {
    useClock(previous);
  }
});

test('a saved stop decision cancels the input instead of continuing its replacement', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
  protocol.hold = 2;
  const h = harness(t, protocol);
  await heldSummary(h);
  const adopted = replacementOf(h.session.journal.records);

  const coldProtocol = new Script([]);
  const cold = h.cold(coldProtocol);
  const submission = await cold.session.submit('r2', 'ignored on replay');
  // The stop decision is saved before recovery reads the position.
  assert.deepEqual(await cold.session.cancel(), { status: 'cancelled' });
  assert.equal(cold.session.recover(), false);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'cancelled' });

  assert.equal(coldProtocol.requests.length, 0);
  const records = cold.session.journal.records;
  // 停止决定先收尾已登记的派发:它按原身份成为 stop-unknown,不再续行。
  const [abandoned, resent] = attempts(records, adopted);
  assert.deepEqual([abandoned!.status, (abandoned!.error as Fact).code], ['failed', 'stop-unknown']);
  assert.equal(resent, undefined);
  assert.equal([...records.keys()].filter(id => id.startsWith('turn:')).length, 2);
});

test('a refused or unavailable recovery dispatches no replacement until a later allowed call', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), text(RESUMED)]);
  protocol.hold = 2;
  const h = harness(t, protocol);
  const span = await heldSummary(h);
  const adopted = replacementOf(h.session.journal.records);

  let allowed: boolean | null = false;
  const coldProtocol = new Script([text(RESUMED)]);
  const cold = h.cold(coldProtocol, access => (access.action === 'execute' ? allowed : true));
  const submission = await cold.session.submit('r2', 'ignored on replay');
  const before = cold.session.journal.seq;
  assert.throws(() => cold.session.recover(), (error: unknown) => (error as { code?: string }).code === 'forbidden');
  // 拒绝:零派发、零写入,位置保持待下一次获准恢复。
  assert.equal(cold.session.journal.seq, before);
  allowed = null;
  assert.throws(() => cold.session.recover(), (error: unknown) => (error as { code?: string }).code === 'authorization-unavailable');
  assert.equal(cold.session.journal.seq, before);

  allowed = true;
  assert.equal(cold.session.recover(), true);
  protocol.released.resolve();
  assert.deepEqual(await bounded(submission.wait()), { status: 'completed', output: RESUMED });
  // 获准后只续行一次:摘要不重采样,替代按下一序号派发一次。
  assert.equal(coldProtocol.requests.length, 1);
  const records = cold.session.journal.records;
  assert.deepEqual(summaries(records), [`request:${span.summary}`]);
  assert.equal((records.get(`attempt:${adopted}:2`) as Fact).status, 'succeeded');
});
