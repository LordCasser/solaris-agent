/** F8 loop channel: schedule arithmetic, round isolation, stop and recovery.

    The scenarios mirror `python/tests/test_loop.py`: a fake clock is installed
    through `useClock`, so every point, deadline and armed wake-up is decided
    by the test instead of wall time. */
import assert from 'node:assert/strict';
import { readFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { randomUUID } from 'node:crypto';

import { createAgentServer, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { LoopChannel, LoopChannelInput } from '../src/definitions/loopChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Submission } from '../src/session/submission.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Recorded = Record<string, unknown>;

const START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3600000;
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };

/** One armed wake-up; the test fires it once its point arrived. */
class FakeTimer implements Timer {
  cancelled = false;

  constructor(readonly at: string, readonly callback: () => void) {}

  cancel(): void {
    this.cancelled = true;
  }
}

/** Injectable clock: a settable instant plus the timers armed on it. */
class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);

  now(): string {
    return new Date(this.current).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + milliseconds).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }

  at(instant: string): void {
    this.current = Date.parse(instant);
  }

  /** The points of the timers still armed; a cancelled one never fires. */
  alive(): string[] {
    return this.armed.filter(timer => !timer.cancelled).map(timer => timer.at);
  }

  /** Fire every armed timer whose point arrived; returns how many fired. */
  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

type Harness = {
  server: AgentServer;
  session: Session;
  dataDir: string;
  clock: FakeClock;
  /** Restart: close the volume, then reopen one recorded session id. */
  reopen(protocol: ProviderProtocol): Promise<{ server: AgentServer; session: Session }>;
};

/** Install the fake clock for one test and release it afterwards. */
function fakeClock(t: TestContext): FakeClock {
  const fake = new FakeClock();
  const previous = useClock(fake);
  t.after(() => useClock(previous));
  return fake;
}

/** Assemble one loop server over a fresh data directory and open its session. */
function start(t: TestContext, assembly: { channel?: LoopChannel; protocol?: ProviderProtocol; tools?: readonly ToolDefinition[]; authorize?: Authorize } = {}): Harness {
  const fake = fakeClock(t);
  const channel = assembly.channel ?? loopChannel();
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-loop-'));
  const servers: AgentServer[] = [];
  const opened: Session[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const build = (protocol: ProviderProtocol): AgentServer => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [PROVIDER],
      registeredTools: assembly.tools ?? [fetchTool()],
      authorize: assembly.authorize ?? (() => true),
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  const sessionId = randomUUID();
  const server = build(assembly.protocol ?? new ScriptedProtocol([]));
  const session = server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL });
  opened.push(session);
  return {
    server,
    session,
    dataDir,
    clock: fake,
    reopen: async protocol => {
      // One volume owner at a time: the previous server is closed first.
      await servers.at(-1)?.close();
      const next = build(protocol);
      const restored = next.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL });
      opened.push(restored);
      return { server: next, session: restored };
    },
  };
}

function loopChannel(assembly: Partial<LoopChannelInput> = {}): LoopChannel {
  return defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: {
      configurations: {
        probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END_SCHEMA },
        ask: { model: 'prov/text', instructions: 'Ask.' },
      },
    },
    initial: content => ({ question: content }),
    advance: () => undefined,
    ...assembly,
  });
}

function fetchTool(execute?: (args: unknown) => unknown): ToolDefinition {
  return defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    execute: args => (execute === undefined ? { data: 'D' } : execute(args)),
  });
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'tick', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Recorded[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

function entriesOf(lines: JournalLine[], prefix: string): { id: string; value: Recorded }[] {
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith(prefix));
}

/** The latest value per record id, in first-commit order.

    An unsafe tool commits a running dispatch row ahead of its dispatch and
    the terminal replaces it later, so reading rows directly doubles the
    calls; the facts a row count used to pin are the per-id latest. */
function latestOf(lines: JournalLine[], prefix: string): Map<string, Recorded> {
  const latest = new Map<string, Recorded>();
  for (const change of lines.flatMap(line => line.changes)) {
    if (change.id.startsWith(prefix)) latest.set(change.id, change.value);
  }
  return latest;
}

function loopSection(session: Session): Recorded {
  return session.view().loop as Recorded;
}

/** The submissions admitted since `known`, in admission order. */
function admittedSince(session: Session, known: ReadonlySet<string>): Submission[] {
  return [...session.submissions].filter(([key]) => !known.has(key)).map(([, submission]) => submission);
}

/** Fire the due timers and report what they admitted. */
async function fireDue(session: Session, fake: FakeClock): Promise<{ fired: number; admitted: Submission[] }> {
  const known = new Set(session.submissions.keys());
  const fired = fake.fireDue();
  await new Promise(resolve => setImmediate(resolve));
  return { fired, admitted: admittedSince(session, known) };
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

// ---- 装配与首轮 ---------------------------------------------------------

test('a loop declaration accepts the workflow execute block and round limits', () => {
  const channel = loopChannel({ limits: { timeoutMs: 1000, maxModelCalls: 2, maxToolCalls: 3 } });
  assert.equal(channel.kind, 'loop');
  assert.equal(channel.intervalMs, HOUR_MS);
  assert.deepEqual(Object.keys(channel.execute.configurations).sort(), ['ask', 'probe']);
  assert.deepEqual(channel.limits, { timeoutMs: 1000, maxModelCalls: 2, maxToolCalls: 3 });
});

test('an illegal interval, execute block, limit or validator is refused at declaration', () => {
  for (const intervalMs of [0, -1, 1.5, '60000', Number.MAX_SAFE_INTEGER + 1]) {
    assert.throws(() => loopChannel({ intervalMs: intervalMs as number }), (error: unknown) => isCode(error, 'invalid-channel'));
  }
  assert.throws(() => loopChannel({ execute: { configurations: {} } }), (error: unknown) => isCode(error, 'invalid-channel'));
  assert.throws(() => loopChannel({ limits: { timeoutMs: 0 } }), (error: unknown) => isCode(error, 'invalid-limits'));
  assert.throws(
    () => loopChannel({ limits: { maxQueuedInputs: 1 } as unknown as LoopChannelInput['limits'] }),
    (error: unknown) => isCode(error, 'invalid-limits'),
  );
  assert.throws(
    () => loopChannel({ readOutput: 'not callable' as unknown as LoopChannelInput['readOutput'] }),
    (error: unknown) => isCode(error, 'invalid-read-output'),
  );
});

test('creating a loop session saves its locked config and no schedule', async t => {
  const { session } = start(t);
  assert.equal(session.view().kind, 'loop');
  assert.equal(session.view().status, 'open');
  assert.equal(session.view().loop, undefined);
  assert.deepEqual(values(journalLines(dataDirOf(session), session), 'loop'), []);
});

/** The data directory of one session's journal, for the tests that read it. */
function dataDirOf(session: Session): string {
  return join(session.journal.path, '..', '..');
}

test('the first external submit runs round one at once and arms the next point', async t => {
  const entries: number[] = [];
  const channel = loopChannel({
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      entries.push(progress.round as number);
      ctx.finish({ round: progress.round, scheduledAt: progress.schedule?.scheduledAt });
    },
  });
  const harness = start(t, { channel });
  const submission = await harness.session.submit('r1', 'daily');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { round: 1, scheduledAt: START } });
  // 首轮不经定时器:锚点与首轮 scheduledAt 都是首次接纳时刻
  assert.deepEqual(entries, [1]);
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.rounds, loop.anchorAt, loop.nextAt, loop.active], ['waiting', 1, START, '2026-01-01T11:00:00.000Z', null]);
  const first = values(journalLines(harness.dataDir, harness.session), 'input:r1')[0];
  assert.deepEqual([first.source, first.round, first.scheduledAt], ['external', 1, START]);
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T11:00:00.000Z']);
});

// ---- 轮间隔离 -----------------------------------------------------------

test('a scheduled round starts from an empty checkpoint and its own conversations', async t => {
  const seen: Recorded[] = [];
  const channel = loopChannel({
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      seen.push({ round: progress.round, saved: { ...progress.saved }, requests: { ...progress.requests }, investigations: { ...progress.investigations } });
      ctx.finish(await ctx.investigate('k', 'probe', `material ${String(progress.round)}`));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'end', arguments: '{"answer": "first round"}' }] },
    { toolCalls: [{ id: 'c2', name: 'end', arguments: '{"answer": "second round"}' }] },
  ]);
  const harness = start(t, { channel, protocol });
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'completed', output: { answer: 'first round' } });
  harness.clock.at('2026-01-01T11:00:00.000Z');
  const { fired, admitted } = await fireDue(harness.session, harness.clock);
  assert.equal(fired, 1);
  assert.equal(admitted.length, 1);
  assert.deepEqual(await admitted[0].wait(), { status: 'completed', output: { answer: 'second round' } });
  // 第二轮从空检查点开始:没有上一轮的 saved/requests/investigations
  assert.deepEqual(seen[1], { round: 2, saved: {}, requests: {}, investigations: {} });
  // 每轮自己的 conversation:同 key 不跨轮覆盖
  const conversationIds = entriesOf(journalLines(harness.dataDir, harness.session), 'conversation:investigation:').map(change => change.id);
  assert.deepEqual([...new Set(conversationIds)].sort(), ['conversation:investigation:r1:k', 'conversation:investigation:r2:k']);
  const second = protocol.requests[1].payload;
  assert.deepEqual(second.messages.map(message => message.role), ['system', 'user']);
  assert.equal(second.messages[1].content, 'material 2');
  assert.equal(JSON.stringify(second).includes('first round'), false);
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.rounds, loop.nextAt], [2, '2026-01-01T12:00:00.000Z']);
});

// ---- 严格晚于收尾的下一时点与迟到唤醒 ------------------------------------

test('the next point is the first one strictly after the round ended', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const channel = loopChannel({
    advance: async (_progress, ctx) => {
      started.resolve();
      await gate.promise;
      ctx.finish({ done: true });
    },
  });
  const harness = start(t, { channel });
  const submission = await harness.session.submit('r1', 'daily');
  await started.promise;
  // 本轮在 11:20 收尾:11:00 不补跑,下一轮是 12:00 而不是 11:20 加一小时
  harness.clock.at('2026-01-01T11:20:00.000Z');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { done: true } });
  assert.equal(loopSection(harness.session).nextAt, '2026-01-01T12:00:00.000Z');
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T12:00:00.000Z']);
  harness.clock.at('2026-01-01T11:30:00.000Z');
  assert.deepEqual(await fireDue(harness.session, harness.clock), { fired: 0, admitted: [] });
});

test('a late wake takes only the most recent point and never an early one', async t => {
  const scheduled: unknown[] = [];
  const channel = loopChannel({
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      scheduled.push(progress.schedule?.scheduledAt);
      ctx.finish({ round: progress.round });
    },
  });
  const harness = start(t, { channel });
  await (await harness.session.submit('r1', 'daily')).wait();
  // 时钟向后:唤醒不得提前接纳,只重装原 nextAt
  harness.clock.at('2026-01-01T09:00:00.000Z');
  assert.deepEqual(await fireDue(harness.session, harness.clock), { fired: 0, admitted: [] });
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T11:00:00.000Z']);
  // 时钟向前跨过 11:00 与 12:00:只取最近已到点,不补跑被跳过的点
  harness.clock.at('2026-01-01T12:30:00.000Z');
  const { fired, admitted } = await fireDue(harness.session, harness.clock);
  assert.equal(fired, 1);
  assert.equal(admitted.length, 1);
  assert.deepEqual(await admitted[0].wait(), { status: 'completed', output: { round: 2 } });
  assert.deepEqual(scheduled, [START, '2026-01-01T12:00:00.000Z']);
  assert.equal(admitted[0].requestId, `loop-${Date.parse('2026-01-01T12:00:00.000Z')}`);
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.rounds, loop.nextAt], [2, '2026-01-01T13:00:00.000Z']);
});

// ---- 取消 ---------------------------------------------------------------

test('cancel stops future rounds and closes the running one in the same batch', async t => {
  const gate = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  const channel = loopChannel({
    advance: async (_progress, ctx) => {
      await ctx.investigate('k', 'probe', 'material');
      ctx.finish({ answer: 'late' });
    },
  });
  const tool = fetchTool(async () => {
    entered.resolve();
    await gate.promise;
    return { data: 'D' };
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'fetch', arguments: '{"q": "x"}' }] }]);
  const harness = start(t, { channel, protocol, tools: [tool] });
  const submission = await harness.session.submit('r1', 'daily');
  await entered.promise;
  assert.equal(loopSection(harness.session).status, 'running');
  assert.equal(loopSection(harness.session).active, 'r1');
  assert.deepEqual(await harness.session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await submission.wait(), { status: 'cancelled' });
  // 调查与在途调用随本轮同批收束
  const lines = journalLines(harness.dataDir, harness.session);
  const final = values(lines, 'workflow').at(-1) as Recorded;
  const investigation = (final.investigations as Record<string, Recorded>).k;
  assert.deepEqual([investigation.status, investigation.code], ['failed', 'cancelled']);
  // P0-1:被打断的 fetch 已派发(execute 已进入),其外部结果不可确认,故先落
  // failed/result-unknown 记录与配对回执再收尾,不表现为"从未发生"。D1 分档:
  // unsafe 派发的 running 标记行先落,断言读 record id 的最新值(终态)。
  const fetches = [...latestOf(lines, 'call:').values()].filter(call => call.name === 'fetch');
  assert.deepEqual(fetches.map(call => call.status), ['failed']);
  assert.deepEqual((fetches[0].error as Recorded).code, 'result-unknown');
  // 调度停未来触发:不再有定时器,跨过下一时间点也不产生新一轮
  const loop = loopSection(harness.session);
  assert.equal(loop.status, 'stopped');
  assert.equal(loop.active, null);
  assert.ok(loop.stoppedAt);
  assert.deepEqual(harness.clock.alive(), []);
  harness.clock.at('2026-01-01T12:00:00.000Z');
  assert.deepEqual(await fireDue(harness.session, harness.clock), { fired: 0, admitted: [] });
  assert.equal(harness.session.inputs.size, 1);
});

test('cancel while waiting only saves the stop', async t => {
  const channel = loopChannel({ advance: (_progress, ctx) => ctx.finish({ done: true }) });
  const harness = start(t, { channel });
  await (await harness.session.submit('r1', 'daily')).wait();
  assert.deepEqual(await harness.session.cancel(), { status: 'completed', output: { done: true } });
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.rounds], ['stopped', 1]);
  assert.deepEqual(harness.clock.alive(), []);
});

// ---- 恢复 ---------------------------------------------------------------

test('a restart recomputes the next point from the schedule and skips passed ones', async t => {
  const rounds: unknown[] = [];
  const channel = loopChannel({
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      rounds.push(progress.round);
      ctx.finish({ round: progress.round });
    },
  });
  const harness = start(t, { channel });
  await (await harness.session.submit('r1', 'daily')).wait();
  harness.clock.at('2026-01-01T10:10:00.000Z');
  await harness.server.close();
  // 恢复时点仍早于下一时间点:保留 11:00 并重新装上定时器
  const early = await harness.reopen(new ScriptedProtocol([]));
  early.session.recover();
  assert.equal(loopSection(early.session).nextAt, '2026-01-01T11:00:00.000Z');
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T11:00:00.000Z']);
  // 离线跨过 11:00 与 12:00:不补跑任何已到点,只留 13:00
  await early.server.close();
  harness.clock.at('2026-01-01T12:10:00.000Z');
  const late = await harness.reopen(new ScriptedProtocol([]));
  assert.equal(late.session.recover(), true);
  assert.equal(late.session.inputs.size, 1);
  assert.equal(loopSection(late.session).nextAt, '2026-01-01T13:00:00.000Z');
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T13:00:00.000Z']);
  // 重复 resume 不改变正常等待
  late.session.recover();
  assert.equal(loopSection(late.session).nextAt, '2026-01-01T13:00:00.000Z');
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T13:00:00.000Z']);
  assert.deepEqual(rounds, [1]);
});

test('a restart resumes the interrupted round instead of admitting the point again', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const rounds: unknown[] = [];
  const channel = loopChannel({
    advance: async (progress: WorkflowProgress, ctx) => {
      rounds.push(progress.round);
      if (progress.saved['1'] !== undefined || progress.round !== 1) {
        ctx.finish({ round: progress.round });
        return;
      }
      ctx.save({ phase: 1 });
      started.resolve();
      await gate.promise;
      ctx.finish({ round: 1 });
    },
  });
  const harness = start(t, { channel });
  const submission = await harness.session.submit('r1', 'daily');
  await started.promise;
  await harness.server.close();
  const restored = await harness.reopen(new ScriptedProtocol([]));
  assert.equal(restored.session.recover(), true);
  const resumed = await restored.session.submit('r1', 'daily');
  assert.deepEqual(await resumed.wait(), { status: 'completed', output: { round: 1 } });
  // 恢复的是原轮:不重新接纳同一时间点
  assert.deepEqual(rounds, [1, 1]);
  assert.equal(restored.session.inputs.size, 1);
  assert.equal(loopSection(restored.session).rounds, 1);
  assert.equal(loopSection(restored.session).nextAt, '2026-01-01T11:00:00.000Z');
  void submission;
});

// ---- 单轮失败 -----------------------------------------------------------

test('a failed round waits for the next point without retrying in place', async t => {
  const rounds: unknown[] = [];
  const channel = loopChannel({
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      rounds.push(progress.round);
      if (progress.round === 1) throw new Error('host bug');
      ctx.finish({ round: progress.round });
    },
  });
  const harness = start(t, { channel });
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'failed', code: 'internal-error' });
  assert.deepEqual([loopSection(harness.session).status, loopSection(harness.session).nextAt], ['waiting', '2026-01-01T11:00:00.000Z']);
  harness.clock.at('2026-01-01T11:00:00.000Z');
  const { fired, admitted } = await fireDue(harness.session, harness.clock);
  assert.equal(fired, 1);
  assert.deepEqual(await admitted[0].wait(), { status: 'completed', output: { round: 2 } });
  assert.deepEqual(rounds, [1, 2]);
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.rounds], ['waiting', 2]);
  assert.equal(harness.session.view().status, 'completed');
});

test('a round that outlives its deadline waits for the next point', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const channel = loopChannel({
    limits: { timeoutMs: 120000 },
    advance: async (_progress, ctx) => {
      started.resolve();
      await gate.promise;
      ctx.finish({ done: true });
    },
  });
  const harness = start(t, { channel });
  const submission = await harness.session.submit('r1', 'daily');
  await started.promise;
  harness.clock.at('2026-01-01T10:05:00.000Z');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });
  // 到期收尾后不立即重试整个流程,只等下一个固定时间点
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.nextAt], ['waiting', '2026-01-01T11:00:00.000Z']);
});

// ---- 接纳边界 -----------------------------------------------------------

test('a created but never submitted loop session reopens without a schedule', async t => {
  const channel = loopChannel({ advance: (_progress, ctx) => ctx.finish({ done: true }) });
  const harness = start(t, { channel });
  assert.deepEqual(values(journalLines(harness.dataDir, harness.session), 'loop'), []);
  await harness.server.close();
  const restored = await harness.reopen(new ScriptedProtocol([]));
  assert.equal(restored.session.view().status, 'open');
  assert.equal(restored.session.view().loop, undefined);
  const submission = await restored.session.submit('r1', 'daily');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { done: true } });
  assert.equal(loopSection(restored.session).anchorAt, START);
});

test('the reserved prefix and a second external input are refused', async t => {
  const channel = loopChannel({ advance: (_progress, ctx) => ctx.finish({ done: true }) });
  const harness = start(t, { channel });
  await assert.rejects(harness.session.submit('loop-1767261600000', 'daily'), (error: unknown) => isCode(error, 'invalid-request-id'));
  assert.deepEqual(values(journalLines(harness.dataDir, harness.session), 'loop'), []);
  await (await harness.session.submit('r1', 'daily')).wait();
  await assert.rejects(harness.session.submit('r2', 'other'), (error: unknown) => isCode(error, 'input-limit'));
  const again = await harness.session.submit('r1', 'changed');
  assert.deepEqual(await again.wait(), { status: 'completed', output: { done: true } });
  // 幂等路径只返回原记录:固定正文不被改写(同一 id 只有接纳与终态两条)
  const inputs = values(journalLines(harness.dataDir, harness.session), 'input:r1');
  assert.deepEqual(inputs.map(record => record.content), ['daily', 'daily']);
});

test('a round that cannot be initialized blocks the schedule instead of retrying', async t => {
  let parses = 0;
  const channel = loopChannel({
    advance: (_progress, ctx) => ctx.finish({ done: true }),
    initial: content => {
      parses += 1;
      if (parses > 1) throw new Error('cannot parse');
      return { question: content };
    },
  });
  const harness = start(t, { channel });
  await (await harness.session.submit('r1', 'daily')).wait();
  // 第二轮 initial 失败:不产生半初始化轮次,只保存调度阻塞原因
  harness.clock.at('2026-01-01T11:00:00.000Z');
  assert.deepEqual(await fireDue(harness.session, harness.clock), { fired: 1, admitted: [] });
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.blocked], ['blocked', 'invalid-input']);
  assert.equal(harness.session.inputs.size, 1);
  assert.deepEqual(harness.clock.alive(), []);
});

test('an undecidable execute authorization blocks the schedule', async t => {
  let undecidable = false;
  const channel = loopChannel({ advance: (_progress, ctx) => ctx.finish({ done: true }) });
  // The read decision stays decidable: a blocked schedule must still be queryable.
  const harness = start(t, { channel, authorize: access => (undecidable && access.action === 'execute' ? null : true) });
  await (await harness.session.submit('r1', 'daily')).wait();
  undecidable = true;
  harness.clock.at('2026-01-01T11:00:00.000Z');
  const { fired, admitted } = await fireDue(harness.session, harness.clock);
  assert.deepEqual([fired, admitted.length], [1, 0]);
  const loop = loopSection(harness.session);
  assert.deepEqual([loop.status, loop.blocked], ['blocked', 'authorization-unavailable']);
  assert.deepEqual(harness.clock.alive(), []);
  // 阻塞不撤销已提交轮次:授权恢复后查询与重复提交都不重启调度
  undecidable = false;
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'completed', output: { done: true } });
  assert.equal(loopSection(harness.session).status, 'blocked');
  assert.deepEqual(harness.clock.alive(), []);
});

// ---- 轮次额度 -----------------------------------------------------------

test('a round investigation obeys the declared model and tool budgets', async t => {
  const channel = loopChannel({
    limits: { maxModelCalls: 1, maxToolCalls: 1 },
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  // 第一轮:一次工具调用后仍要再请求模型,被 maxModelCalls 拦下
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'fetch', arguments: '{"q": "x"}' }] }]);
  const harness = start(t, { channel, protocol });
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'failed', code: 'model-limit' });
  assert.equal(loopSection(harness.session).status, 'waiting');
  assert.equal(loopSection(harness.session).nextAt, '2026-01-01T11:00:00.000Z');
});

test('a round investigation hitting the tool budget fails that round only', async t => {
  const channel = loopChannel({
    limits: { maxToolCalls: 1 },
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'fetch', arguments: '{"q": "one"}' }, { id: 'c2', name: 'fetch', arguments: '{"q": "two"}' }] },
  ]);
  const harness = start(t, { channel, protocol });
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'failed', code: 'tool-limit' });
  // 单轮失败只等下一时点,不推翻调度
  assert.equal(loopSection(harness.session).status, 'waiting');
});

// ---- 严格晚于的边界 -----------------------------------------------------

test('a round ending exactly on a point leaves the point after it', async t => {
  const gate = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const channel = loopChannel({
    advance: async (_progress, ctx) => {
      started.resolve();
      await gate.promise;
      ctx.finish({ done: true });
    },
  });
  const harness = start(t, { channel });
  const submission = await harness.session.submit('r1', 'daily');
  await started.promise;
  // 恰好 11:00:00 收尾也算「已到点」,下一轮是 12:00,不是本时点补跑
  harness.clock.at('2026-01-01T11:00:00.000Z');
  gate.resolve();
  await submission.wait();
  assert.equal(loopSection(harness.session).nextAt, '2026-01-01T12:00:00.000Z');
  assert.deepEqual(harness.clock.alive(), ['2026-01-01T12:00:00.000Z']);
});

test('a blocked schedule cannot be revived by a later round terminal', async t => {
  let parses = 0;
  const channel = loopChannel({
    advance: (_progress, ctx) => ctx.finish({ done: true }),
    initial: content => {
      parses += 1;
      if (parses > 1) throw new Error('cannot parse');
      return { question: content };
    },
  });
  const harness = start(t, { channel });
  await (await harness.session.submit('r1', 'daily')).wait();
  harness.clock.at('2026-01-01T11:00:00.000Z');
  await fireDue(harness.session, harness.clock);
  assert.equal(loopSection(harness.session).status, 'blocked');
  // 阻塞后取消该 session:没有仍在跑的轮,只写停止并保留阻塞原因
  assert.deepEqual(await harness.session.cancel(), { status: 'completed', output: { done: true } });
  const loop = loopSection(harness.session);
  // 停止按收尾瞬时推进 nextAt 并冻结(与 Python `stopped` 一致),此后不再装表
  assert.deepEqual([loop.status, loop.nextAt], ['stopped', '2026-01-01T12:00:00.000Z']);
  assert.deepEqual(harness.clock.alive(), []);
});

// ---- 委派接线 -----------------------------------------------------------

test('a loop round investigation can supervise a delegated child', async t => {
  const channel = loopChannel({
    delegation: {
      maxGeneration: 1,
      maxChildren: 2,
      targets: { scout: { model: 'prov/text', instructions: 'Scout.', end: END_SCHEMA } },
    },
    advance: async (progress: WorkflowProgress, ctx: WorkflowContext) => {
      const candidate = await ctx.investigate('k', 'probe', `round ${String(progress.round)}`);
      ctx.finish(candidate);
    },
  });
  // 调查先创建并等待 child,child 收尾后才提交自己的 end 候选。
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'conversation_create', arguments: '{"key":"kid","target":"scout"}' }] },
    { toolCalls: [{ id: 'c2', name: 'end', arguments: '{"answer": "child done"}' }] },
    { toolCalls: [{ id: 'c3', name: 'end', arguments: '{"answer": "parent done"}' }] },
  ]);
  const harness = start(t, { channel, protocol });
  assert.deepEqual(await (await harness.session.submit('r1', 'daily')).wait(), { status: 'completed', output: { answer: 'parent done' } });
  const childRecords = entriesOf(journalLines(harness.dataDir, harness.session), 'conversation:child:').map(change => change.value);
  assert.deepEqual([childRecords.at(-1)?.status], ['completed']);
  assert.equal(loopSection(harness.session).status, 'waiting');
});

test('a round deadline closes the round before any further model call', async t => {
  const calls: number[] = [];
  const channel = loopChannel({
    limits: { timeoutMs: 60000 },
    advance: async (_progress, ctx) => {
      calls.push(1);
      ctx.finish(await ctx.investigate('k', 'probe', 'material'));
    },
  });
  const protocol = new ScriptedProtocol([{ text: '' }]);
  const harness = start(t, { channel, protocol });
  const submission = await harness.session.submit('r1', 'daily');
  // 调查在第一轮纯文本后继续请求模型前,期限已过:本轮按 deadline 收尾
  harness.clock.at('2026-01-01T10:01:00.000Z');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'deadline' });
  assert.equal(protocol.requests.length, 1);
  assert.equal(calls.length, 1);
  assert.equal(loopSection(harness.session).status, 'waiting');
});