/** S1: the turn-level cancel target and the idle wait (aligned with python/tests/test_s1.py).

    Both entries are wiring, not new stop semantics: naming a turn only changes
    how `cancel` resolves its target, and `whenIdle` reads the busy criterion
    `safePoints`/`rewind` already use. The tests therefore assert the committed
    facts — the stop batch itself, a terminal replay, a log that does not move,
    and a wait that returns instead of spinning — rather than replaying the stop
    rules the session-wide cancel already covers. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { hasOpenWork } from '../src/records/timeline.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize } from '../src/session/session.js';
import type { Session } from '../src/session/session.js';
import { openWork } from '../src/session/timeline.js';
import { FakeProtocol, makeInteractiveServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptProtocol } from './fakes.js';

const CHANNEL = 'chat';
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const DELEGATION: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } },
};

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Harness = { dataDir: string; server: AgentServer; session: Session };

/** Authorize everything except execute, which follows the given decision. */
function executeDecision(decision: boolean | null): Authorize {
  return access => (access.action === 'execute' ? decision : true);
}

/** Register the shared cleanup: close every server opened by a test, then drop its volume. */
function open(t: TestContext, protocol: ProviderProtocol): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s1-'));
  const server = makeInteractiveServer(dataDir, protocol);
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL });
  return { dataDir, server, session };
}

/** Open the same session shape while leaving its server to the caller's cleanup. */
function openOn(dataDir: string, server: AgentServer): Session {
  return server.createSession({ channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL });
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, CHANNEL, `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function values(lines: JournalLine[], id: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id === id).map(change => change.value);
}

/** The turn id one committed input record is bound to. */
function turnIdOf(lines: JournalLine[], requestId: string): string {
  const input = values(lines, `input:${requestId}`).at(-1);
  assert.ok(input !== undefined, `input ${requestId} must be committed`);
  assert.equal(typeof input.turnId, 'string', `input ${requestId} must be bound to a turn`);
  return input.turnId as string;
}

/** Bound one wait so a stuck entry fails the test instead of hanging it. */
function bounded<T>(waiting: Promise<T>, label: string, timeoutMs = 2000): Promise<T> {
  const timer = Promise.withResolvers<T>();
  const handle = setTimeout(() => timer.reject(new Error(`${label} did not settle in ${timeoutMs} ms`)), timeoutMs);
  void waiting.then(timer.resolve, timer.reject);
  return timer.promise.finally(() => clearTimeout(handle));
}

/** How one still-unsettled wait looks after a short grace: `waiting`, or `done`. */
async function stillRunning(waiting: Promise<void>, graceMs = 20): Promise<string> {
  return await Promise.race([waiting.then(() => 'done'), delay(graceMs).then(() => 'waiting')]);
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached in time');
    await delay(5);
  }
}

/** One result event carrying a single tool call. */
function toolResult(name: string, args: string): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'call_0', name, arguments: args }] };
}

/** One conversation's lane: every stream plays the next scripted result event.

    A stream carries exactly one result event, so a lane's steps are its
    rounds — the same shape the model dispatch consumes. */
function lane(steps: readonly (ModelEvent | (() => Promise<ModelEvent>))[]): () => AsyncIterable<ModelEvent> {
  const queue = [...steps];
  return () => (async function *(): AsyncGenerator<ModelEvent> {
    const step = queue.shift();
    if (step === undefined) throw new Error('unexpected model request on a spent lane');
    yield typeof step === 'function' ? await step() : step;
  })();
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class RoutedProtocol implements ProviderProtocol {
  constructor(private readonly lanes: ReadonlyMap<string, () => AsyncIterable<ModelEvent>>) {}

  stream(request: ModelRequest): AsyncIterable<ModelEvent> {
    const marker = request.payload.messages[0]?.content ?? '';
    for (const [key, lane] of this.lanes) if (marker.includes(key)) return lane();
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

/** Assemble one delegating interactive server over its own volume. */
function openDelegating(t: TestContext, protocol: ProviderProtocol): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s1-delegation-'));
  const channel = defineInteractiveChannel({
    name: CHANNEL,
    version: '1',
    model: 'prov/text',
    instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 },
    delegation: DELEGATION,
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, server, session: openOn(dataDir, server) };
}

/** The first committed child-conversation record of one session. */
function childRecord(dataDir: string, session: Session): Record<string, unknown> | undefined {
  return journalLines(dataDir, session).flatMap(line => line.changes).find(entry => entry.id.startsWith('conversation:child:'))?.value;
}

test('a named turn cancel commits the shared stop batch', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = open(t, protocol);
  const first = await session.submit('r1', 'question-1');
  await protocol.started.promise;
  const second = await session.submit('r2', 'question-2');
  const turnId = turnIdOf(journalLines(dataDir, session), 'r1');
  assert.deepEqual(await session.cancel(turnId), { status: 'cancelled' });
  assert.deepEqual(await bounded(first.wait(), 'first.wait'), { status: 'cancelled' });
  assert.deepEqual(await bounded(second.wait(), 'second.wait'), { status: 'discarded', code: 'cancelled' });
  assert.equal(protocol.calls, 1, '停止后不再派发模型');
  const lines = journalLines(dataDir, session);
  // The named turn is the target; the batch behind it is the session-wide one:
  // the turn's cancelled terminal and the queued input's discard commit together.
  const terminalRow = lines.find(line => line.changes.some(change => change.id === `turn:${turnId}` && change.value.status === 'cancelled'));
  assert.ok(terminalRow !== undefined, 'cancelled 终态与停止批同批提交');
  const ids = terminalRow.changes.map(change => change.id);
  assert.ok(ids.includes(`turn:${turnId}`), 'cancelled 终态写在 turn 上');
  assert.ok(ids.includes('input:r2'), '排队输入丢弃与 turn 终态同批');
  assert.equal(terminalRow.changes.find(change => change.id === `turn:${turnId}`)?.value.requestId, 'r1', '停止批点名被停 turn 的输入');
  assert.deepEqual(values(lines, `turn:${turnId}`).map(value => value.status), ['running', 'cancelled']);
  assert.equal((values(lines, 'input:r2').at(-1) as Record<string, unknown>).status, 'discarded');
  assert.equal(session.view().status, 'cancelled');
});

test('a named terminal turn retry returns the original outcome', async t => {
  const protocol = new ScriptProtocol({ answer: content => `answer:${content}` });
  const { dataDir, session } = open(t, protocol);
  await bounded((await session.submit('r1', 'question-1')).wait(), 'r1.wait');
  const firstTurn = turnIdOf(journalLines(dataDir, session), 'r1');
  await bounded((await session.submit('r2', 'question-2')).wait(), 'r2.wait');
  const committed = journalLines(dataDir, session).length;
  // The retry names the first turn after a second one already ran, so a
  // resolution that fell through to "the latest turn" would stop the new turn
  // instead — the unmoved log and the second turn's terminal both rule that out.
  assert.deepEqual(await session.cancel(firstTurn), { status: 'completed', output: 'answer:question-1' });
  const lines = journalLines(dataDir, session);
  assert.equal(lines.length, committed, '重试不写记录');
  assert.equal((values(lines, `turn:${turnIdOf(lines, 'r2')}`).at(-1) as Record<string, unknown>).status, 'completed', '不波及之后的 turn');
  assert.equal(protocol.requests.length, 2);
});

test('a turn the main conversation does not own is not a target', async t => {
  const plain = new PendingProtocol();
  const first = open(t, plain);
  await first.session.submit('r1', 'question-1');
  await bounded(plain.started.promise, 'dispatch');
  const committed = journalLines(first.dataDir, first.session).length;
  await assert.rejects(first.session.cancel(randomUUID()), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'nothing-to-cancel');
    assert.equal(error.status, 409);
    return true;
  });
  const lines = journalLines(first.dataDir, first.session);
  assert.equal(lines.length, committed, '失败不写任何记录');
  assert.equal((values(lines, `turn:${turnIdOf(lines, 'r1')}`).at(-1) as Record<string, unknown>).status, 'running', '目标仍开放');
  assert.deepEqual(await first.session.cancel(), { status: 'cancelled' }, '未知 id 之后 session 取消仍成立');
  // A delegated child turn is addressed by its own conversation record: no
  // input of this conversation is bound to it, so it must stay out of reach
  // instead of resolving to the parent turn that created it.
  const gate = Promise.withResolvers<void>();
  const protocol = new RoutedProtocol(new Map([
    [PARENT_MARKER, lane([
      toolResult('conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'find it' })),
      async () => {
        await gate.promise;
        return { type: 'result', text: 'done', stop: 'stop' };
      },
    ])],
    [CHILD_MARKER, lane([
      async () => {
        await gate.promise;
        return toolResult('end', '{"answer": "found"}');
      },
    ])],
  ]));
  const delegated = openDelegating(t, protocol);
  const submission = await delegated.session.submit('r1', 'go');
  let child: Record<string, unknown> | undefined;
  await until(() => {
    child = childRecord(delegated.dataDir, delegated.session);
    return child !== undefined;
  });
  const childTurn = child?.turnId;
  assert.equal(typeof childTurn, 'string', '子项记录带自己的 turnId');
  const mainTurn = turnIdOf(journalLines(delegated.dataDir, delegated.session), 'r1');
  await assert.rejects(delegated.session.cancel(childTurn as string), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'nothing-to-cancel');
    return true;
  });
  const delegatedLines = journalLines(delegated.dataDir, delegated.session);
  assert.equal((values(delegatedLines, `turn:${mainTurn}`).at(-1) as Record<string, unknown>).status, 'running', '主 turn 不受影响');
  assert.deepEqual(values(delegatedLines, `turn:${childTurn as string}`), [], '子项没有独立的 turn 记录，故也无 cancelled 终态');
  gate.resolve();
  assert.equal((await bounded(submission.wait(), 'submission.wait')).status, 'completed', '被拒的取消不阻断原 turn');
});

test('an idle session returns at once and writes nothing', async t => {
  const { dataDir, session } = open(t, new FakeProtocol({ text: 'answer' }));
  await bounded(session.whenIdle(), 'whenIdle');
  assert.equal(journalLines(dataDir, session).length, 1, '空闲立即返回,日志零新增');
  await bounded((await session.submit('r1', 'question-1')).wait(), 'r1.wait');
  const committed = journalLines(dataDir, session).length;
  await bounded(session.whenIdle(), 'whenIdle');
  assert.equal(journalLines(dataDir, session).length, committed, '已收尾的会话也不写记录');
});

test('the wait follows an in-flight cancel to its settle', async t => {
  const protocol = new PendingProtocol({ swallowCancel: true });
  const { dataDir, session } = open(t, protocol);
  const submission = await session.submit('r1', 'question-1');
  await bounded(protocol.started.promise, 'dispatch');
  const idle = session.whenIdle();
  assert.equal(await stillRunning(idle), 'waiting', '在途工作未结算前不返回');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  await bounded(idle, 'whenIdle');
  assert.equal(protocol.cancelled, true);
  assert.deepEqual(await bounded(submission.wait(), 'submission.wait'), { status: 'cancelled' });
  const lines = journalLines(dataDir, session);
  assert.equal((values(lines, `turn:${turnIdOf(lines, 'r1')}`).at(-1) as Record<string, unknown>).status, 'cancelled', '迟到结果没有改写停止决定');
});

test('the wait returns when remaining facts have no task', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-s1-blocked-'));
  const server = makeInteractiveServer(dataDir, new FakeProtocol(), { authorize: executeDecision(null) });
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = openOn(dataDir, server);
  const submission = await session.submit('r1', 'question-1');
  assert.deepEqual(await bounded(submission.wait(), 'submission.wait'), { status: 'blocked', code: 'authorization-unavailable' });
  // A blocked checkpoint is open work without a task behind it: its driving
  // task already returned, and waking the checkpoint is recover()'s job. An
  // idle wait that kept re-counting would spin forever, which is exactly what
  // the bound here rules out.
  assert.equal(hasOpenWork(openWork(session)), true, 'blocked 仍是未收尾事实');
  await bounded(session.whenIdle(), 'whenIdle', 1000);
});
