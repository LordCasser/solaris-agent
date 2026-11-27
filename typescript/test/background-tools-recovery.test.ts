/** Background tools across a process boundary, through the public interactive SDK.

    A real `submit` hands the slow tool off, and the next sample declares
    `background_task(wait)` beside a lookup the serial barrier holds back. Once
    that wait is admitted and the turn is still open, the journal holds what a
    killed process leaves behind: its lines are copied into a volume of their
    own, cold-opened through `openSession` and closed by an explicit
    `recover()`. Recovery pairs the admitted wait with one `result-unknown`
    receipt and the unentered lookup as not-executed, keeps the original
    handoff's one receipt, dispatches nothing and samples nothing; a repeated
    `recover()` or a further reopen appends nothing. The original process keeps
    its own volume and its suspended wait the whole time. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelMessage, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const CHANNEL = 'chat';
/** Provider call ids; the scenario declares one call under each id it uses. */
const SLOW = 'provider-slow';
const WAIT = 'provider-wait';
const LOOKUP = 'provider-lookup';
const CONTROL = 'background_task';
/** The slow tool's declaration: the shortest legal foreground window, and a lifetime that
    leaves the wait's own deadline as the only expiry a test can reach. */
const SLOW_BACKGROUND = { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000 };
const SLOW_VALUE = { label: 'report', summary: 'ready' };
const LABEL = { type: 'object', properties: { label: { type: 'string' } }, required: ['label'] };
const KEY = { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] };
/** A wait no observation window in this test can outlive. */
const LONG_WAIT_MS = 10_000;
/** How long the admitted wait is watched for a settlement or a model request that must not happen. */
const SUSPENSION_WINDOW_MS = 300;
/** The upper bound of every state this test waits for. */
const LIMIT_MS = 10_000;
/** Last resort of a test whose own bounds were bypassed. */
const TEST_TIMEOUT_MS = 30_000;
/** The code recovery writes for an interrupted dispatched call and the turn it belonged to. */
const UNKNOWN = 'result-unknown';

type Recorded = Record<string, unknown>;
type JournalLine = { version: number; seq: number; changes: { id: string; value: Recorded }[] };

function isRecord(value: unknown): value is Recorded {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function call(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

/** One explicit single-target wait. `mode` and `until` keep their documented defaults. */
function waitCall(id: string, taskId: string): ModelToolCall {
  return call(id, CONTROL, { action: 'wait', taskIds: [taskId], timeoutMs: LONG_WAIT_MS });
}

/** The slow tool's host work: finish when the test opens the gate, or stop as soon as the
    runtime aborts the admitted execution. A stopped task never reports a late value. */
async function held(gate: Promise<void>, signal: AbortSignal | undefined): Promise<void> {
  if (signal === undefined) return gate;
  const stopped = new Promise<never>((_resolve, reject) => {
    const stop = (): void => reject(new Error('the background execution was stopped'));
    signal.addEventListener('abort', stop, { once: true });
    if (signal.aborted) stop();
  });
  await Promise.race([gate, stopped]);
}

async function bounded<T>(work: Promise<T>, label: string): Promise<T> {
  const result = Promise.withResolvers<T>();
  const timer = setTimeout(() => result.reject(new Error(`${label} exceeded ${LIMIT_MS} ms`)), LIMIT_MS);
  void work.then(result.resolve, result.reject);
  return result.promise.finally(() => clearTimeout(timer));
}

/** Poll one committed state; a model cue that failed meanwhile ends the wait at once. */
async function until(script: Script, label: string, ready: () => boolean): Promise<void> {
  const deadline = Date.now() + LIMIT_MS;
  while (!ready()) {
    const [failure] = script.failures;
    if (failure !== undefined) throw new Error(`a model cue failed while ${label} was pending`, { cause: failure });
    if (Date.now() >= deadline) throw new Error(`${label} was not reached within ${LIMIT_MS} ms`);
    await delay(2);
  }
}

/** One scripted model answer derived from the request it answers. */
type Cue = (request: ModelRequest) => ModelEvent;

/** Protocol double for a model whose later calls name the task id an earlier receipt published.

    `fakes.ts` scripts fixed steps; the wait cannot be scripted that way because its target is
    the call ref the runtime assigns to the handoff. A request without a cue answers plainly. */
class Script implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  /** Every error a request-derived cue threw. The turn then fails on that provider error. */
  readonly failures: unknown[] = [];
  private readonly cues: readonly Cue[];

  constructor(cues: readonly Cue[]) {
    this.cues = [...cues];
  }

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    const cue = this.cues[this.calls - 1];
    if (cue === undefined) {
      yield { type: 'result', text: 'done', stop: 'stop' };
      return;
    }
    try {
      yield cue(request);
    } catch (error) {
      this.failures.push(error);
      throw error;
    }
  }
}

/** The conversation the model reads: without the private prefix and any task note appended last. */
function spoken(request: ModelRequest): ModelMessage[] {
  return request.payload.messages.filter((message, index) => index > 0 && message.role !== 'system');
}

/** The one JSON receipt paired with a provider call id, as the model read it. */
function receiptOf(request: ModelRequest, callId: string): Recorded {
  const paired = spoken(request).flatMap(message => message.role === 'tool' && message.callId === callId ? [message.content] : []);
  assert.equal(paired.length, 1, `exactly one receipt is paired with ${callId}`);
  return JSON.parse(paired[0] ?? '') as Recorded;
}

/** The task id the handoff receipt published for the slow call. */
function handedOffTask(request: ModelRequest): string {
  const { status, taskId } = receiptOf(request, SLOW);
  assert.equal(status, 'backgrounded', 'the slow call is handed off, not finished');
  assert.ok(typeof taskId === 'string', 'the handoff names its task id');
  return taskId;
}

/** The assistant declaration that uses one provider call id, from the public history. */
function declaredCall(session: Session, callId: string): { callRef: string; name: string } {
  const declared = session.messages().messages.flatMap(message => message.toolCalls ?? []).filter(entry => entry.id === callId);
  assert.equal(declared.length, 1, `exactly one assistant declaration uses ${callId}`);
  const [only] = declared;
  assert.ok(only !== undefined);
  return only;
}

/** One committed `call:` fact, as plain data so the test states what it expects. */
function callRecord(session: Session, callRef: string): Recorded {
  const value: unknown = session.journal.records.get(`call:${callRef}`);
  assert.ok(isRecord(value), `no call record for ${callRef}`);
  return value;
}

/** The one turn record of this session's main conversation. */
function turnRecord(session: Session): Recorded {
  const turns = [...session.journal.records.entries()].filter(([id]) => id.startsWith('turn:')).map(([, value]) => value);
  assert.equal(turns.length, 1, 'the scenario runs one turn');
  const [turn] = turns;
  assert.ok(isRecord(turn));
  return turn;
}

function inputRecord(session: Session, requestId: string): Recorded {
  const value: unknown = session.journal.records.get(`input:${requestId}`);
  assert.ok(isRecord(value), `no input record for ${requestId}`);
  return value;
}

/** The main conversation's tool receipts in commit order. */
function receipts(session: Session): ReturnType<Session['messages']>['messages'] {
  return session.messages().messages.filter(message => message.role === 'tool');
}

/** Every complete journal line one volume holds for a session. */
function journalLines(dataDir: string, sessionId: string): JournalLine[] {
  const text = readFileSync(join(dataDir, CHANNEL, `${sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

test('a cold open recovers an admitted background wait as result-unknown, its unentered sibling as not-executed, and never redoes the handed-off work', { timeout: TEST_TIMEOUT_MS }, async t => {
  const gate = Promise.withResolvers<void>();
  const slow: { entered: number; finished: boolean; signal: AbortSignal | undefined } = { entered: 0, finished: false, signal: undefined };
  let lookups = 0;
  const slowTool = defineTool({
    name: 'slow', description: 'Long work that outlives its foreground window.', parameters: LABEL,
    background: SLOW_BACKGROUND,
    execute: async (args: { label: string }, context) => {
      slow.entered += 1;
      slow.signal = context.signal;
      await held(gate.promise, context.signal);
      slow.finished = true;
      return { label: args.label, summary: SLOW_VALUE.summary };
    },
  });
  const lookupTool = defineTool({
    name: 'lookup', description: 'A quick lookup the admitted wait holds back.', parameters: KEY,
    execute: (args: { key: string }) => {
      lookups += 1;
      return { key: args.key, found: true };
    },
  });
  const channel = defineInteractiveChannel({
    name: CHANNEL, version: '1', model: 'prov/text', instructions: 'Use the tools.',
    tools: ['slow', 'lookup'], limits: { timeoutMs: 60_000 }, background: {},
  });
  const servers: AgentServer[] = [];
  const dirs: string[] = [];
  /** One server over one data volume; every server and volume closes with the test. */
  const open = (dir: string, protocol: ProviderProtocol): AgentServer => {
    const server = createAgentServer({
      dataDir: dir, channels: [channel], providers: [PROVIDER], registeredTools: [slowTool, lookupTool],
      authorize: () => true, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  t.after(async () => {
    // Settle the host work first, so a failed assertion leaves nothing for the stop grace to chase.
    gate.resolve();
    let failure: unknown = null;
    for (const server of servers) {
      try { await bounded(server.close(), 'server close'); } catch (error) { failure ??= error; }
    }
    for (const dir of dirs) rmSync(dir, { recursive: true, force: true });
    if (failure !== null) throw failure;
  });

  // ---- the process that is about to die -----------------------------------
  const liveDir = mkdtempSync(join(tmpdir(), 'solaris-background-recovery-live-'));
  dirs.push(liveDir);
  const live = new Script([
    request => ({ type: 'result', text: '', stop: 'tools', toolCalls: [call(SLOW, 'slow', { label: 'report' })] }),
    request => ({ type: 'result', text: '', stop: 'tools', toolCalls: [waitCall(WAIT, handedOffTask(request)), call(LOOKUP, 'lookup', { key: 'report' })] }),
  ]);
  const identity = { channel: CHANNEL, sessionId: randomUUID(), principal: PRINCIPAL };
  const session = open(liveDir, live).createSession(identity);
  const submission = await session.submit('question', 'run the slow job');

  await until(live, 'the admitted wait', () => [...session.journal.records.values()]
    .some(value => isRecord(value) && value.name === CONTROL && value.status === 'running'));
  const taskId = declaredCall(session, SLOW).callRef;
  const { callRef: waitRef } = declaredCall(session, WAIT);
  const { callRef: lookupRef } = declaredCall(session, LOOKUP);
  const admitted = callRecord(session, waitRef);
  const heldBack = callRecord(session, lookupRef);
  assert.equal(admitted.status, 'running', 'the wait is admitted and unpaired');
  assert.deepEqual(admitted.prepared, { action: 'wait', taskIds: [taskId], mode: 'all', until: 'terminal', timeoutMs: LONG_WAIT_MS });
  assert.equal(heldBack.status, 'running');
  assert.equal(heldBack.dispatchStarted, false, 'the lookup is declared behind the serial barrier and never entered');
  const handoff = callRecord(session, taskId);
  assert.equal(handoff.status, 'backgrounded', 'the slow call is handed off');
  assert.equal(slow.entered, 1, 'the tool is dispatched once');
  assert.equal(slow.finished, false, 'the handed-off work is still running');
  assert.equal(lookups, 0);
  assert.equal(live.calls, 2, 'the question and the batch that admits the wait are the only requests');
  const settled = await Promise.race([submission.wait().then(() => true, () => true), delay(SUSPENSION_WINDOW_MS, false)]);
  assert.equal(settled, false, 'the turn is still open while its wait is admitted');
  assert.equal(live.calls, 2, 'the admitted wait issues no model request');
  assert.equal(inputRecord(session, 'question').status, 'included');
  assert.equal(turnRecord(session).status, 'running');
  assert.equal(session.view().status, 'running');

  // ---- the journal a killed process leaves at this point -------------------
  const committed = session.journal.seq;
  const lines = journalLines(liveDir, identity.sessionId);
  assert.equal(lines.at(-1)?.seq, committed, 'the admission batch is the live journal head');
  assert.ok(lines.at(-1)?.changes.some(change => change.id === `call:${waitRef}` && change.value.status === 'running'),
    'the wait is admitted in the last committed batch');
  const handoffReceipt = receipts(session).find(message => message.callRef === taskId);
  assert.ok(handoffReceipt, 'the handoff is paired');
  const deadDir = mkdtempSync(join(tmpdir(), 'solaris-background-recovery-dead-'));
  dirs.push(deadDir);
  mkdirSync(join(deadDir, CHANNEL), { recursive: true });
  const artifacts = join(liveDir, CHANNEL, identity.sessionId);
  if (existsSync(artifacts)) cpSync(artifacts, join(deadDir, CHANNEL, identity.sessionId), { recursive: true });
  writeFileSync(join(deadDir, CHANNEL, `${identity.sessionId}.jsonl`), `${lines.map(line => JSON.stringify(line)).join('\n')}\n`);

  // ---- the cold process: open, then recover explicitly ---------------------
  const cold = new Script([]);
  const coldServer = open(deadDir, cold);
  const restored = coldServer.openSession(identity);
  assert.equal(cold.calls, 0, 'a cold open replays committed facts only');
  assert.equal(restored.view().status, 'running', 'the restored turn is open until the host recovers it');
  assert.equal(restored.journal.seq, committed, 'the open itself appends nothing');
  assert.deepEqual(callRecord(restored, waitRef), admitted, 'the admitted wait is replayed as it was committed');
  assert.deepEqual(callRecord(restored, lookupRef), heldBack);
  assert.deepEqual(callRecord(restored, taskId), handoff);
  assert.equal(slow.entered, 1, 'opening the volume does not dispatch the handed-off work');
  assert.equal(lookups, 0);
  // The same request id returns the handle the cold open rebuilt for the interrupted input.
  const handle = await restored.submit('question', 'ignored on recovery');

  assert.equal(restored.recover(), true);
  assert.equal(cold.calls, 0, 'recovery issues no model request');
  assert.equal(restored.journal.seq, committed + 1, 'one batch closes the interrupted turn');
  assert.deepEqual(await bounded(handle.wait(), 'recovered handle'), { status: 'failed', code: UNKNOWN },
    'the interrupted input is answered by the recovery, not by a new sample');
  assert.equal(restored.view().status, 'failed');
  assert.equal(restored.view().active, false);
  assert.equal(turnRecord(restored).status, 'failed');
  assert.equal(turnRecord(restored).code, UNKNOWN);
  assert.equal(inputRecord(restored, 'question').turnId, turnRecord(restored).turnId, 'the input keeps the turn recovery closed');

  assert.deepEqual(callRecord(restored, taskId), handoff, 'the handoff keeps its committed terminal fact');
  assert.deepEqual(callRecord(restored, waitRef), { ...admitted, status: 'failed', error: { code: UNKNOWN } },
    'the admitted wait closes from its own committed facts with result-unknown');
  assert.deepEqual(callRecord(restored, lookupRef), { ...heldBack, status: 'not-executed', error: { code: UNKNOWN } },
    'the lookup that never entered closes as not-executed');
  const history = restored.messages().messages;
  assert.deepEqual(history.flatMap(message => message.toolCalls ?? []).map(entry => entry.name), ['slow', CONTROL, 'lookup']);
  const closed = receipts(restored);
  assert.deepEqual(closed.map(message => [message.callRef, message.isError]), [[taskId, false], [waitRef, true], [lookupRef, true]],
    'each declared call keeps exactly one receipt, in declaration order');
  assert.deepEqual(closed[0], handoffReceipt, 'the original background receipt is the same one receipt');
  assert.equal(history.filter(message => message.role === 'tool' && message.name === 'slow').length, 1);
  assert.equal(closed[1]?.content, `${UNKNOWN}: the interrupted turn never confirmed this call`);
  assert.equal(closed[2]?.content, `${UNKNOWN}: the interrupted turn never confirmed this call`);
  assert.equal(slow.entered, 1, 'the handed-off work is not dispatched again');
  assert.equal(slow.finished, false);
  assert.equal(lookups, 0, 'the held-back lookup is not run by recovery');
  assert.deepEqual(restored.listBackgroundTasks(), [], 'the cold process holds no task for the handed-off work');
  await bounded(restored.whenIdle(), 'idle');

  const recovered = [...restored.journal.records];
  restored.recover();
  assert.equal(cold.calls, 0, 'a repeated recover() issues no model request');
  assert.equal(restored.journal.seq, committed + 1, 'a repeated recover() appends nothing');
  assert.deepEqual([...restored.journal.records], recovered);
  assert.equal(restored.view().status, 'failed');

  // ---- a further reopen over the same recovered volume ---------------------
  await bounded(coldServer.close(), 'cold server close');
  servers.splice(servers.indexOf(coldServer), 1);
  const again = new Script([]);
  const reopened = open(deadDir, again).openSession(identity);
  assert.equal(again.calls, 0);
  assert.equal(reopened.journal.seq, committed + 1);
  reopened.recover();
  assert.equal(again.calls, 0, 'a reopened and recovered session issues no model request');
  assert.equal(reopened.journal.seq, committed + 1, 'a further reopen and recover() append nothing');
  assert.deepEqual([...reopened.journal.records], recovered);
  assert.equal(reopened.view().status, 'failed');
  assert.equal(slow.entered, 1);
  assert.equal(lookups, 0);
  assert.equal(live.calls, 2, 'the original process is untouched: its wait is still admitted');
});
