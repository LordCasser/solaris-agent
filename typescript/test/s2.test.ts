/** S2-a: the two orthogonal cancel parameters and the preserved queue.

    The stop batch is parameterized, not replaced: `scope` decides whether a
    schedule's future triggers end with the round, `queue` what happens to the
    queued next-turn inputs. The tests assert the committed facts — the stop
    record carrying the choice, the queue that survives it, the head that
    starts by itself, and the recovery that reads the same choice after a
    crash — because that is what a restart and a late result actually see.

    S2-b adds the combined entry: one `interruptAndSend` call admits the next
    instruction and saves the stop decision in a single batch, so the tests
    assert the written batch itself — an implementation that stopped first and
    admitted afterwards would look the same at `wait()` and differ only here.
    Scenarios align with `python/tests/test_s2.py`. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, ModelError, ServiceError } from '../src/index.js';
import type { LoopChannel } from '../src/definitions/loopChannel.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { makeInteractiveServer, makeServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

const CHANNEL = 'chat';
const GENERATION = 'gen';
const AT = '2026-01-01T00:00:00Z';
const LOOP_START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3_600_000;

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Recorded = Record<string, unknown>;
type Change = { id: string; value: Recorded };

/** Protocol double that holds its first call and answers every later one.

    `swallowCancel` models a provider that ignores cooperative cancellation and
    still yields a result: the saved stop decision must keep winning, and the
    promoted head still reaches its own answer. */
class LaneProtocol implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  readonly started = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();
  private readonly firstText: string;
  private readonly laterText: string;
  private readonly swallowCancel: boolean;

  constructor(options: { first?: string; later?: string; swallowCancel?: boolean } = {}) {
    this.firstText = options.first ?? 'late';
    this.laterText = options.later ?? 'answer';
    this.swallowCancel = options.swallowCancel ?? false;
  }

  /** Let the parked first call yield its (late) result. */
  release(): void {
    this.gate.resolve();
  }

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    if (this.calls > 1) {
      yield { type: 'result', text: this.laterText, stop: 'stop' };
      return;
    }
    this.started.resolve();
    await this.parked(signal);
    yield { type: 'result', text: this.firstText, stop: 'stop' };
  }

  /** Wait for the release gate, recording whether the call was aborted. */
  private async parked(signal: AbortSignal): Promise<void> {
    const abort = Promise.withResolvers<void>();
    signal.addEventListener('abort', () => abort.resolve(), { once: true });
    const first = await Promise.race([this.gate.promise.then(() => 'released'), abort.promise.then(() => 'aborted')]);
    if (first === 'aborted' && !this.swallowCancel) throw new Error('aborted');
  }
}

/** Protocol double that parks chosen 1-based calls and answers the rest at once.

    `held` names the calls that wait for the test's release; the others answer
    immediately, so one test can keep a turn open across a sequence of other
    calls. A parked call honours the abort signal, so a stop settles instead of
    waiting out the fixed grace. */
class StepProtocol implements ProviderProtocol {
  calls = 0;
  private readonly held: ReadonlySet<number>;
  private readonly gate = Promise.withResolvers<void>();
  private readonly reached = new Map<number, Promise<void>>();
  private readonly entered = new Map<number, () => void>();
  private readonly text: string;

  constructor(held: readonly number[], text = 'answer') {
    this.held = new Set(held);
    this.text = text;
    for (const number of held) {
      const parked = Promise.withResolvers<void>();
      this.reached.set(number, parked.promise);
      this.entered.set(number, parked.resolve);
    }
  }

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const number = this.calls;
    if (this.held.has(number)) {
      this.entered.get(number)?.();
      await this.parked(signal);
    }
    yield { type: 'result', text: this.text, stop: 'stop' };
  }

  /** Wait until the given call is parked. */
  async waitCall(number: number): Promise<void> {
    const reached = this.reached.get(number);
    assert.ok(reached !== undefined, `call ${number} must be one of the held calls`);
    await bounded(reached, `call ${number}`);
  }

  /** Let every parked call yield its result. */
  release(): void {
    this.gate.resolve();
  }

  /** Wait for the release gate, recording whether the call was aborted. */
  private async parked(signal: AbortSignal): Promise<void> {
    const abort = Promise.withResolvers<void>();
    signal.addEventListener('abort', () => abort.resolve(), { once: true });
    const first = await Promise.race([this.gate.promise.then(() => 'released'), abort.promise.then(() => 'aborted')]);
    if (first === 'aborted') throw new Error('aborted');
  }
}

/** Protocol double that settles a stopped turn's call and fails the next one.

    The parked first call ends through the abort signal, so the stop returns
    without its fixed grace. The head the stop promoted then fails on its own:
    a judged failure, not an outcome a crash lost. */
class JudgedFailureProtocol implements ProviderProtocol {
  calls = 0;
  readonly stopped = Promise.withResolvers<void>();
  readonly promoted = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();

  /** Let the promoted call reach its provider error. */
  release(): void {
    this.gate.resolve();
  }

  async *stream(_request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    if (this.calls === 1) {
      this.stopped.resolve();
      await this.parked(signal);
      return;
    }
    this.promoted.resolve();
    await this.parked(signal);
    throw new ModelError('model-auth');
  }

  /** Wait for the release gate, recording whether the call was aborted. */
  private async parked(signal: AbortSignal): Promise<void> {
    const abort = Promise.withResolvers<void>();
    signal.addEventListener('abort', () => abort.resolve(), { once: true });
    const first = await Promise.race([this.gate.promise.then(() => 'released'), abort.promise.then(() => 'aborted')]);
    if (first === 'aborted') throw new Error('aborted');
  }
}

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
  private current = Date.parse(LOOP_START);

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

// ---- 读取已提交事实 ------------------------------------------------------

function journalLines(dataDir: string, session: Session, channel = CHANNEL): JournalLine[] {
  const text = readFileSync(join(dataDir, channel, `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function changesOf(lines: JournalLine[]): Change[] {
  return lines.flatMap(line => line.changes);
}

function values(lines: JournalLine[], id: string): Recorded[] {
  return changesOf(lines).filter(change => change.id === id).map(change => change.value);
}

/** The values one already-selected batch writes for one journal id. */
function batchValues(batch: Change[], id: string): Recorded[] {
  return batch.filter(change => change.id === id).map(change => change.value);
}

/** The one batch that carries the stop decision, as committed. */
function stopBatchOf(lines: JournalLine[]): Change[] {
  const batch = lines.find(line => line.changes.some(change => change.id === 'stop'));
  assert.ok(batch !== undefined, 'the stop decision must be committed');
  return batch.changes;
}

/** The latest committed status of the turn one input opened. */
function turnStatus(lines: JournalLine[], requestId: string): unknown {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.equal(typeof input?.turnId, 'string', `input ${requestId} must be bound to a turn`);
  const turn = values(lines, `turn:${input?.turnId as string}`).at(-1);
  assert.ok(turn !== undefined, `the turn of ${requestId} must be committed`);
  return turn.status;
}

/** Every status written per attempt key, in commit order. */
function attemptHistory(lines: JournalLine[]): string[][] {
  const history = new Map<string, string[]>();
  for (const change of changesOf(lines)) {
    if (!change.id.startsWith('attempt:')) continue;
    const error = change.value.error as Recorded | undefined;
    const statuses = history.get(change.id) ?? [];
    statuses.push(typeof error?.code === 'string' ? error.code : String(change.value.status));
    history.set(change.id, statuses);
  }
  return [...history.values()];
}

/** Await one wait within a fixed bound; a hang fails the test instead of the run. */
function bounded<T>(waiting: Promise<T>, label: string, timeoutMs = 2000): Promise<T> {
  const timer = Promise.withResolvers<T>();
  const handle = setTimeout(() => timer.reject(new Error(`${label} did not settle in ${timeoutMs} ms`)), timeoutMs);
  void waiting.then(timer.resolve, timer.reject);
  return timer.promise.finally(() => clearTimeout(handle));
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

// ---- 装配 ---------------------------------------------------------------

type Interactive = { server: AgentServer; session: Session; dataDir: string };

/** One interactive volume: open its session over a fresh one. */
function openInteractive(t: TestContext, protocol: ProviderProtocol, authorize?: Authorize): Interactive {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s2-'));
  const server = makeInteractiveServer(dataDir, protocol, authorize === undefined ? {} : { authorize });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, session, dataDir };
}

/** One generation volume: open its single-input session over a fresh one. */
function openGeneration(t: TestContext, protocol: ProviderProtocol): { server: AgentServer; session: Session; dataDir: string } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s2-generation-'));
  const server = makeServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: GENERATION, sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, session, dataDir };
}

/** Open one interactive session over a journal prefix the test wrote itself. */
function openPrefix(t: TestContext, sessionId: string, prefix: string, protocol: ProviderProtocol): { session: Session; dataDir: string } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s2-recovery-'));
  mkdirSync(join(dataDir, CHANNEL), { recursive: true });
  writeFileSync(join(dataDir, CHANNEL, `${sessionId}.jsonl`), prefix, 'utf8');
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { session: server.createSession({ channel: CHANNEL, sessionId, principal: PRINCIPAL }), dataDir };
}

/** Encode these crash-only business batches with the SDK's timeline shape.

    Every batch owns one node at its physical seq, including the initial
    conversation and message:0. With no rewind/control batches in these
    prefixes, the parent chain includes every batch and depth equals seq. */
function crashTimeline(batches: Change[][], branchId: string): string {
  const root = randomUUID();
  let parent: string | null = null;
  return batches.map((changes, index) => {
    const seq = index + 1;
    const nodeId = index === 0 ? root : randomUUID();
    const decorated: Change[] = [
      ...changes,
      { id: `node:${nodeId}`, value: { nodeId, parent, seq, depth: seq } },
      { id: `branch:${branchId}`, value: { branchId, head: nodeId, baseHead: root, createdSeq: 1 } },
      { id: 'current', value: { branchId, head: nodeId } },
    ];
    if (index === 0) {
      const pointId = randomUUID();
      decorated.push({ id: `point:${pointId}`, value: { pointId, nodeId, kind: 'interactive-start' } });
    }
    parent = nodeId;
    return `${JSON.stringify({ version: 1, seq, changes: decorated })}\n`;
  }).join('');
}

/** The journal prefix a crash right after the stop batch leaves behind.

    The stop decision asks to preserve the queue, the queued input has no turn
    and the first input keeps its delivery state, exactly as the real stop
    batch writes them. `turn` selects the two durable shapes: the decision was
    committed while its turn was still running, or together with the cancelled
    turn but before the head was promoted. `target` names the input the
    decision points at, so a decision for another input can be told apart from
    the one this finalize closes; `expiredAt` gives the queued input a deadline
    that already passed. */
function crashPrefix(sessionId: string, crash: { turn?: 'running' | 'cancelled'; target?: string; expiredAt?: string } = {}): string {
  const branchId = randomUUID();
  const queued: Recorded = { requestId: 'r2', content: 'q2', branchId, status: 'queued', acceptedAt: AT };
  if (crash.expiredAt !== undefined) queued.deadlineAt = crash.expiredAt;
  const batches: Change[][] = [
    [
      { id: 'session', value: { sessionId, channel: CHANNEL, kind: 'interactive', owner: PRINCIPAL, createdAt: AT } },
      { id: 'conversation', value: { conversationId: 'main', kind: 'interactive', createdAt: AT } },
      { id: 'message:0', value: { index: 0, role: 'system', content: 'Answer each question.', createdAt: AT } },
    ],
    [
      { id: 'input:r1', value: { requestId: 'r1', content: 'q1', branchId, status: 'included', acceptedAt: AT, turnId: 't1', includedAt: AT } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'running', startedAt: AT } },
      { id: 'message:1', value: { index: 1, role: 'user', content: 'q1', createdAt: AT, requestId: 'r1', turnId: 't1' } },
    ],
    [{ id: 'input:r2', value: queued }],
    [
      { id: 'stop', value: { status: 'cancelled', requestId: crash.target ?? 'r1', requestedAt: AT, queue: 'preserve' } },
      ...(crash.turn === 'cancelled' ? [{ id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'cancelled', startedAt: AT, finishedAt: AT } }] : []),
    ],
  ];
  return crashTimeline(batches, branchId);
}

/** The journal prefix a crash right after the stop promoted the queue head leaves.

    The stop decision names `r1` and asks to preserve the queue. The batch
    after it promotes `r2` — its own running turn, its bound input revision and
    its user message — so `r2` already left the queue while `r3` still waits
    behind it. The crash lands before that turn was dispatched, so no attempt
    record exists for it and only `recover()` can close it. */
function crashAfterPromotionPrefix(sessionId: string): string {
  const branchId = randomUUID();
  const batches: Change[][] = [
    [
      { id: 'session', value: { sessionId, channel: CHANNEL, kind: 'interactive', owner: PRINCIPAL, createdAt: AT } },
      { id: 'conversation', value: { conversationId: 'main', kind: 'interactive', createdAt: AT } },
      { id: 'message:0', value: { index: 0, role: 'system', content: 'Answer each question.', createdAt: AT } },
    ],
    [
      { id: 'input:r1', value: { requestId: 'r1', content: 'q1', branchId, status: 'included', acceptedAt: AT, turnId: 't1', includedAt: AT } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'running', startedAt: AT } },
      { id: 'message:1', value: { index: 1, role: 'user', content: 'q1', createdAt: AT, requestId: 'r1', turnId: 't1' } },
    ],
    [
      { id: 'input:r2', value: { requestId: 'r2', content: 'q2', branchId, status: 'queued', acceptedAt: AT } },
      { id: 'input:r3', value: { requestId: 'r3', content: 'q3', branchId, status: 'queued', acceptedAt: AT } },
    ],
    [
      { id: 'stop', value: { status: 'cancelled', requestId: 'r1', requestedAt: AT, queue: 'preserve' } },
      { id: 'turn:t1', value: { turnId: 't1', requestId: 'r1', status: 'cancelled', startedAt: AT, finishedAt: AT } },
    ],
    [
      { id: 'input:r2', value: { requestId: 'r2', content: 'q2', branchId, status: 'included', acceptedAt: AT, turnId: 't2', includedAt: AT } },
      { id: 'turn:t2', value: { turnId: 't2', requestId: 'r2', status: 'running', startedAt: AT } },
      { id: 'message:2', value: { index: 2, role: 'user', content: 'q2', createdAt: AT, requestId: 'r2', turnId: 't2' } },
    ],
  ];
  return crashTimeline(batches, branchId);
}

type Loop = { server: AgentServer; session: Session; dataDir: string; clock: FakeClock };

/** One loop declaration whose round parks in the host advance until the test opens it. */
function loopChannel(step: { entering: () => void; gate: Promise<void> }): LoopChannel {
  return defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: content => ({ question: content }),
    advance: async (_progress, ctx) => {
      step.entering();
      await step.gate;
      ctx.finish({ answer: 'late' });
    },
  });
}

/** Assemble one loop server over a fresh volume with an injected clock. */
function startLoop(t: TestContext, channel: LoopChannel): Loop {
  const clock = new FakeClock();
  const previous = useClock(clock);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s2-loop-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptProtocol(),
  }) as AgentServer;
  t.after(async () => {
    useClock(previous);
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  return { server, session, dataDir, clock };
}

/** The schedule section of one loop session view. */
function loopSection(session: Session): Recorded {
  return session.view().loop as Recorded;
}

/** Fire the due timers and report the submissions they admitted. */
async function fireDue(session: Session, clock: FakeClock): Promise<Submission[]> {
  const known = new Set(session.submissions.keys());
  assert.equal(clock.fireDue(), 1);
  await new Promise(resolve => setImmediate(resolve));
  return [...session.submissions].filter(([key]) => !known.has(key)).map(([, submission]) => submission);
}

// ---- 保留队列 -----------------------------------------------------------

test('preserve keeps the queued input and a late result cannot rewrite the stop', async t => {
  const protocol = new LaneProtocol({ swallowCancel: true });
  const { dataDir, session } = openInteractive(t, protocol);
  const first = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const second = await session.submit('r2', 'question-2');
  assert.deepEqual(await session.cancel(undefined, { queue: 'preserve' }), { status: 'cancelled' });
  const batch = stopBatchOf(journalLines(dataDir, session));
  const stop = batch.find(change => change.id === 'stop')?.value;
  assert.equal(stop?.queue, 'preserve', '选择写进停止决定');
  assert.equal(stop?.requestId, 'r1');
  assert.equal(batch.some(change => change.id === 'input:r2'), false, '保留的排队输入不进停止批');
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  // The provider ignores cancellation, so its result lands after the stop was
  // saved: the turn keeps its cancelled terminal and the queued input is never
  // dropped — neither by the stop batch nor by the late finalize.
  protocol.release();
  assert.equal(await bounded(first.join(1_000), 'first.join'), true);
  assert.deepEqual(await bounded(second.wait(), 'second.wait'), { status: 'completed', output: 'answer' });
  const lines = journalLines(dataDir, session);
  assert.equal(turnStatus(lines, 'r1'), 'cancelled', '迟到结果不得改写停止决定');
  assert.deepEqual(values(lines, 'input:r2').filter(value => value.status === 'discarded'), [], '任何收尾路径都不得丢弃已要求保留的输入');
  const history = attemptHistory(lines);
  assert.deepEqual(history[0], ['pending', 'stop-unknown'], '被停 attempt 的迟到结果不得补成成功');
  assert.equal(history.filter(statuses => statuses.includes('succeeded')).length, 1, '只有保留的输入那次调用成功');
});

test('the preserved head starts by itself after the stop returns', async t => {
  const protocol = new LaneProtocol();
  const { dataDir, session } = openInteractive(t, protocol);
  const first = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const second = await session.submit('r2', 'question-2');
  assert.deepEqual(await session.cancel(undefined, { queue: 'preserve' }), { status: 'cancelled' });
  // Nothing submitted the head: the stop itself promotes it once the abandoned
  // driver settled, which is also when that attempt was written off.
  assert.deepEqual(await bounded(second.wait(), 'second.wait'), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 2, '保留的输入经第二次模型调用跑完');
  const lines = journalLines(dataDir, session);
  const history = attemptHistory(lines);
  assert.deepEqual(history[0], ['pending', 'stop-unknown'], '写为 stop-unknown 的是它自己的 pending 前身');
  assert.deepEqual(history[1], ['pending', 'succeeded'], '晋升的 head 只登记自己那次成功');
  assert.equal(turnStatus(lines, 'r2'), 'completed');
  assert.equal(await bounded(first.join(1_000), 'first.join'), true);
});

test('recovery disposes of the queue by the persisted choice', async t => {
  // Shape one: the decision was committed while its turn was still running, so
  // the reopened session closes that turn itself and must honor the choice.
  const firstId = randomUUID();
  const interrupted = openPrefix(t, firstId, crashPrefix(firstId), new ScriptProtocol({ answer: () => 'fresh' }));
  assert.equal(interrupted.session.recover(), true);
  const second = await interrupted.session.submit('r2', 'q2');
  assert.deepEqual(await bounded(second.wait(), 'second.wait'), { status: 'completed', output: 'fresh' });
  const lines = journalLines(interrupted.dataDir, interrupted.session);
  assert.equal(turnStatus(lines, 'r1'), 'failed');
  assert.deepEqual(values(lines, 'input:r2').filter(value => value.status === 'discarded'), [], '收尾不得按缺省丢弃已要求保留的输入');

  // Shape two: the crashed stop batch already carried the cancelled turn, so
  // only the queue is left to promote.
  const secondId = randomUUID();
  const promoted = openPrefix(t, secondId, crashPrefix(secondId, { turn: 'cancelled' }), new ScriptProtocol({ answer: () => 'resumed' }));
  assert.equal(promoted.session.recover(), true, '崩溃在推进之前:恢复启动队首');
  const again = await promoted.session.submit('r2', 'q2');
  assert.deepEqual(await bounded(again.wait(), 'again.wait'), { status: 'completed', output: 'resumed' });
  const resumed = journalLines(promoted.dataDir, promoted.session);
  assert.deepEqual(values(resumed, 'input:r2').filter(value => value.status === 'discarded'), []);
  assert.equal(turnStatus(resumed, 'r2'), 'completed');

  // Shape three: the decision names another input. A crash finalize judged
  // nothing, so the choice it left in force still governs the queue: the head
  // the reopened session kept is promoted instead of dropped by the default.
  const thirdId = randomUUID();
  const unrelated = openPrefix(t, thirdId, crashPrefix(thirdId, { target: 'r0' }), new ScriptProtocol({ answer: () => 'kept' }));
  assert.equal(unrelated.session.recover(), true);
  const kept = await unrelated.session.submit('r2', 'q2');
  assert.deepEqual(await bounded(kept.wait(), 'kept.wait'), { status: 'completed', output: 'kept' });
  const keptLines = journalLines(unrelated.dataDir, unrelated.session);
  assert.deepEqual(values(keptLines, 'input:r2').filter(value => value.status === 'discarded'), [], '崩溃收尾不得按缺省丢弃已要求保留的输入');
  assert.equal(turnStatus(keptLines, 'r2'), 'completed');

  // Shape four: promotion is also where an expired head is discarded. That
  // batch carries nothing but the discard, so its waiter must still be
  // published instead of hanging on a turn nobody will start.
  const fourthId = randomUUID();
  const stale = openPrefix(t, fourthId, crashPrefix(fourthId, { turn: 'cancelled', expiredAt: AT }), new ScriptProtocol({ answer: () => 'never' }));
  assert.equal(stale.session.recover(), false, '没有可启动的输入');
  const expired = await stale.session.submit('r2', 'q2');
  assert.deepEqual(await bounded(expired.wait(), 'expired.wait'), { status: 'discarded', code: 'deadline' });
});

test('a crash before dispatch keeps the queue behind the interrupted promotion', async t => {
  // E1(c): the stop names r1 and asked to keep the queue, and the crash lands
  // after r2 was promoted but before it was dispatched. Recovery closes r2's
  // own turn, and that finalize judged nothing — nobody may re-apply the
  // default to a queue the same decision asked to keep, so r3 starts.
  const sessionId = randomUUID();
  const protocol = new ScriptProtocol({ answer: () => 'resumed' });
  const { session, dataDir } = openPrefix(t, sessionId, crashAfterPromotionPrefix(sessionId), protocol);
  assert.equal(session.recover(), true);
  const interrupted = await session.submit('r2', 'q2');
  assert.deepEqual(await bounded(interrupted.wait(), 'r2.wait'), { status: 'failed', code: 'result-unknown' }, '从未派发的晋升 turn 仍按既有分类收尾');
  const kept = await session.submit('r3', 'q3');
  assert.deepEqual(await bounded(kept.wait(), 'r3.wait'), { status: 'completed', output: 'resumed' });
  const lines = journalLines(dataDir, session);
  assert.deepEqual(values(lines, 'input:r3').filter(value => value.status === 'discarded'), [], '崩溃收尾不得按缺省丢弃已要求保留的输入');
  assert.equal(turnStatus(lines, 'r3'), 'completed');
});

test('a judged failure ignores a live preserve decision', async t => {
  // The decision that stopped r1 asked to keep the queue, and that choice
  // covers r1's own finalize. r2 is a later turn failing on its own: a verdict
  // of its own, so the queue behind it is dropped — a preserve decision is not
  // a standing exemption for every failure that follows it.
  const protocol = new JudgedFailureProtocol();
  const { dataDir, session } = openInteractive(t, protocol);
  const first = await session.submit('r1', 'q1');
  await protocol.stopped.promise;
  const second = await session.submit('r2', 'q2');
  assert.deepEqual(await session.cancel(undefined, { queue: 'preserve' }), { status: 'cancelled' });
  await bounded(protocol.promoted.promise, 'the promoted call must be dispatched');
  const third = await session.submit('r3', 'q3');
  protocol.release();
  assert.deepEqual(await bounded(second.wait(), 'r2.wait'), { status: 'failed', code: 'model-auth', retryable: false });
  assert.deepEqual(await bounded(third.wait(), 'r3.wait'), { status: 'discarded', code: 'model-auth' });
  const lines = journalLines(dataDir, session);
  assert.equal(stopBatchOf(lines).find(change => change.id === 'stop')?.value.queue, 'preserve', '保留决定仍在有效期内');
  assert.deepEqual(await bounded(first.wait(), 'r1.wait'), { status: 'cancelled' });
});

// ---- scope -------------------------------------------------------------

test('current-turn stops the round and keeps the schedule', async t => {
  const entered = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const { session, clock } = startLoop(t, loopChannel({ entering: () => entered.resolve(), gate: gate.promise }));
  const submission = await session.submit('r1', 'daily');
  await bounded(entered.promise, 'the round must enter advance');
  assert.deepEqual(await session.cancel(undefined, { scope: 'current-turn' }), { status: 'cancelled' });
  assert.deepEqual(await bounded(submission.wait(), 'r1.wait'), { status: 'cancelled' });
  const waiting = loopSection(session);
  assert.equal(waiting.status, 'waiting', '调度保留');
  assert.equal(waiting.stoppedAt, undefined);
  assert.equal(clock.alive().length, 1, '仍有未来触发');
  clock.at('2026-01-01T11:00:00.000Z');
  const admitted = await fireDue(session, clock);
  assert.equal(admitted.length, 1, '下一固定点照常接纳');
  gate.resolve();
  const round = admitted[0] as Submission;
  assert.equal((await bounded(round.wait(), 'round.wait')).status, 'completed');
  // A waiting loop has no current round at all: the same scope now refuses
  // instead of quietly ending the schedule the caller did not ask to end.
  await assert.rejects(session.cancel(undefined, { scope: 'current-turn' }), (error: unknown) => isCode(error, 'nothing-to-cancel'));
});

test('session scope ends the future triggers', async t => {
  const entered = Promise.withResolvers<void>();
  const gate = Promise.withResolvers<void>();
  const { session, clock } = startLoop(t, loopChannel({ entering: () => entered.resolve(), gate: gate.promise }));
  const submission = await session.submit('r1', 'daily');
  await bounded(entered.promise, 'the round must enter advance');
  assert.deepEqual(await session.cancel(undefined, { scope: 'session' }), { status: 'cancelled' });
  assert.deepEqual(await bounded(submission.wait(), 'r1.wait'), { status: 'cancelled' });
  const stopped = loopSection(session);
  assert.equal(stopped.status, 'stopped');
  assert.equal(typeof stopped.stoppedAt, 'string');
  assert.deepEqual(clock.alive(), [], '未来触发全停');
  clock.at('2026-01-01T12:00:00.000Z');
  assert.equal(clock.fireDue(), 0);
  assert.equal(session.inputs.size, 1);
});

// ---- 显式 discard -------------------------------------------------------

test('an explicit discard reads like the default', async t => {
  const protocol = new LaneProtocol();
  const { dataDir, session } = openInteractive(t, protocol);
  const first = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const second = await session.submit('r2', 'question-2');
  assert.deepEqual(await session.cancel(undefined, { queue: 'discard' }), { status: 'cancelled' });
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await bounded(second.wait(), 'second.wait'), { status: 'discarded', code: 'cancelled' });
  const stop = stopBatchOf(journalLines(dataDir, session)).find(change => change.id === 'stop')?.value;
  // The record's shape is the durable contract: writing "discard" would make
  // two records mean the same thing, so the value older records already carry
  // by omission stays the only encoding.
  assert.equal(stop !== undefined && 'queue' in stop, false, '缺省值不写字段');
  assert.equal(protocol.calls, 1, '丢弃后不推进队列');
  // Both parameters are public enums, so an unknown value is the existing
  // `invalid-input` refusal, checked before anything is written.
  const committed = journalLines(dataDir, session).length;
  for (const options of [{ scope: 'everything' }, { queue: 'keep' }]) {
    await assert.rejects(session.cancel(undefined, options as never), (error: unknown) => isCode(error, 'invalid-input'));
  }
  assert.equal(journalLines(dataDir, session).length, committed, '拒绝不写记录');
});

// ---- 事务化打断并发送 ---------------------------------------------------

test('the new input and the stop decision share one batch', async t => {
  const protocol = new LaneProtocol();
  const { dataDir, session } = openInteractive(t, protocol);
  const old = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const queued = await session.submit('r2', 'question-2');
  const sending = await session.interruptAndSend('x', 'do this', { queue: 'discard' });
  // The assertion is on the written batch, not only on the outcomes: a stop
  // followed by a fresh admission would read the same at `wait()` and differ
  // only in the log, which is exactly what "one commit" means.
  const batches = journalLines(dataDir, session).filter(line => line.changes.some(change => change.id === 'stop'));
  assert.equal(batches.length, 1, '一次 append:只有一个停止批');
  const batch = batches[0]?.changes ?? [];
  assert.deepEqual(batchValues(batch, 'input:x').map(value => [value.status, value.content]), [['queued', 'do this']], '新输入的接纳与停止决定同批');
  assert.deepEqual(batchValues(batch, 'input:r2').map(value => value.status), ['discarded'], '先于决定排队的输入仍被本批丢弃');
  const oldTurn = values(journalLines(dataDir, session), 'input:r1').at(-1)?.turnId as string;
  assert.deepEqual(batchValues(batch, `turn:${oldTurn}`).map(value => value.status), ['cancelled'], '旧 turn 的终态也在这批');
  assert.deepEqual(batchValues(batch, 'stop').map(value => value.requestId), ['r1']);
  assert.deepEqual(await old.wait(), { status: 'cancelled' });
  assert.deepEqual(await bounded(queued.wait(), 'queued.wait'), { status: 'discarded', code: 'cancelled' });
  assert.deepEqual(await bounded(sending.wait(), 'sending.wait'), { status: 'completed', output: 'answer' });
  const lines = journalLines(dataDir, session);
  assert.deepEqual(values(lines, 'input:x').filter(value => value.status === 'discarded'), [], '丢弃级联必须排除本次新接纳的输入');
  assert.equal(turnStatus(lines, 'x'), 'completed', '新输入在旧 turn 收尾后成为下一轮');
});

test('a rejected call saves nothing at all', async t => {
  const protocol = new LaneProtocol();
  const { dataDir, session } = openInteractive(t, protocol);
  const old = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const before = journalLines(dataDir, session).length;
  // Both refusals run before the commit: the empty content fails the input
  // validation, and the unknown `queue` value fails the decision's own enum.
  await assert.rejects(session.interruptAndSend('temp', ''), (error: unknown) => isCode(error, 'invalid-input'));
  await assert.rejects(session.interruptAndSend('temp', 'do this', { queue: 'keep' as never }), (error: unknown) => isCode(error, 'invalid-input'));
  const lines = journalLines(dataDir, session);
  assert.equal(lines.length, before, '零新增批次');
  assert.equal(turnStatus(lines, 'r1'), 'running', '旧 turn 保持原执行状态');
  assert.deepEqual(values(lines, 'stop'), [], '未写入停止决定');
  assert.deepEqual(values(lines, 'input:temp'), [], '未被拒绝的输入留下接纳记录');
  protocol.release();
  assert.deepEqual(await bounded(old.wait(), 'old.wait'), { status: 'completed', output: 'late' });

  // The entry authorizes as a control operation before anything else, so a
  // denied stop is refused instead of being silently downgraded into a plain
  // admission: nothing is written and the open turn keeps running.
  const denied = new LaneProtocol();
  const refusing = openInteractive(t, denied, access => access.action !== 'cancel');
  const running = await refusing.session.submit('r1', 'question-1');
  await denied.started.promise;
  const committed = journalLines(refusing.dataDir, refusing.session).length;
  await assert.rejects(refusing.session.interruptAndSend('x', 'do this'), (error: unknown) => {
    assert.equal((error as ServiceError).status, 403);
    return isCode(error, 'forbidden');
  });
  const untouched = journalLines(refusing.dataDir, refusing.session);
  assert.equal(untouched.length, committed, '被拒绝的停止不写任何记录');
  assert.deepEqual(values(untouched, 'stop'), []);
  assert.equal(turnStatus(untouched, 'r1'), 'running');
  denied.release();
  assert.deepEqual(await bounded(running.wait(), 'running.wait'), { status: 'completed', output: 'late' });
});

test('replaying the idempotency key stops nothing else', async t => {
  const protocol = new StepProtocol([1, 3]);
  let allowCancel = true;
  const { dataDir, session } = openInteractive(t, protocol, access => allowCancel || access.action !== 'cancel');
  await session.submit('r1', 'question-1');
  await protocol.waitCall(1);
  const first = await session.interruptAndSend('x', 'do this');
  assert.deepEqual(await bounded(first.wait(), 'first.wait'), { status: 'completed', output: 'answer' });
  const later = await session.submit('r2', 'question-2');
  await protocol.waitCall(3);
  // The replay happens while another turn is open, the only state in which
  // "stop nothing else" is observable: a second decision would have a target.
  const before = journalLines(dataDir, session).length;
  const again = await session.interruptAndSend('x', 'do this');
  assert.equal(again, first, '同幂等键返回原 Submission');
  const lines = journalLines(dataDir, session);
  assert.equal(lines.length, before, '重放不产生批次');
  assert.equal(values(lines, 'stop').length, 1, '不得产生第二个停止决定');
  const keptTurn = values(lines, 'input:r2').at(-1)?.turnId as string;
  assert.equal(values(lines, `turn:${keptTurn}`).at(-1)?.status, 'running', '重放不得停掉后来那个 turn');
  // The replay is still a control operation, so the entry authorizes it before
  // the short-circuit: once the host withdraws `cancel`, the same key is
  // refused instead of being served as an admission.
  allowCancel = false;
  await assert.rejects(session.interruptAndSend('x', 'do this'), (error: unknown) => isCode(error, 'forbidden'));
  assert.equal(journalLines(dataDir, session).length, before, '被拒绝的重放同样零写入');
  allowCancel = true;
  protocol.release();
  assert.deepEqual(await bounded(later.wait(), 'later.wait'), { status: 'completed', output: 'answer' });
  assert.equal(await bounded(first.join(1_000), 'first.join'), true);
});

test('an idle conversation degrades to a plain admission', async t => {
  const protocol = new ScriptProtocol({ answer: () => 'answer' });
  const { dataDir, session } = openInteractive(t, protocol);
  const before = journalLines(dataDir, session).length;
  const sending = await session.interruptAndSend('x', 'do this');
  // A decision with no target would claim a stop that never happened and make
  // the late-result guards reject the new input's own result, so the idle
  // shape must be the admission alone — one batch that opens the turn.
  const lines = journalLines(dataDir, session);
  assert.deepEqual(values(lines, 'stop'), [], '无目标即不写停止决定');
  const admission = lines[before]?.changes ?? [];
  const turnId = values(lines, 'input:x').at(-1)?.turnId as string;
  assert.deepEqual(batchValues(admission, 'input:x').map(value => value.status), ['included'], '直接开 turn,不经过队列');
  assert.equal(batchValues(admission, `turn:${turnId}`).length, 1, '首开批次同批写 turn');
  const messages = admission.filter(change => change.id.startsWith('message:')).map(change => [change.value.role, change.value.turnId]);
  assert.deepEqual(messages, [['user', turnId]], '同批写用户消息');
  assert.deepEqual(await bounded(sending.wait(), 'sending.wait'), { status: 'completed', output: 'answer' });
  assert.equal(turnStatus(journalLines(dataDir, session), 'x'), 'completed');
});

// ---- 单输入取消 ---------------------------------------------------------

test('a single-input stop closes the abandoned attempt instead of leaving it pending', async t => {
  // A generation stop goes through `cancelSingle`, and what closes the
  // abandoned attempt is the dispatch's own cancel hook reached by the abort
  // race — not a wait-bound fallback: `runAttempt` ends the attempt wait as
  // soon as the signal fires, whatever the provider does afterwards. The
  // assertion pins that existing guarantee, so the attempt is never left
  // pending for `whenIdle` or the surface to count as orphaned work.
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = openGeneration(t, protocol);
  const submission = await session.submit('r1', 'hello');
  await bounded(protocol.started.promise, 'the dispatch must start');
  assert.deepEqual(await bounded(session.cancel(), 'cancel'), { status: 'cancelled' });
  const lines = journalLines(dataDir, session, GENERATION);
  assert.deepEqual(attemptHistory(lines), [['pending', 'stop-unknown']], '被停 attempt 不得留在 pending');
  assert.equal(changesOf(lines).filter(change => change.id.startsWith('attempt:')).at(-1)?.value.status, 'failed');
  assert.deepEqual(await bounded(submission.wait(), 'submission.wait'), { status: 'cancelled' });
  protocol.release();
  assert.equal(await bounded(submission.join(1_000), 'submission.join'), true);
  assert.deepEqual(attemptHistory(journalLines(dataDir, session, GENERATION)), [['pending', 'stop-unknown']], '迟到结果不得改写停止决定');
});
