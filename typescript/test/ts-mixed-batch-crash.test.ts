/** E2: a mixed tool batch survives a hard crash without corrupting the session.

    A batch that contains a coordination call commits its assistant declaration
    ahead of dispatch, because a coordination call may suspend on a wait. A
    SIGKILL between that declaration and the batch's own flush used to leave a
    declaration whose calls had no record at all: replay read the unpairable
    history as corrupt-session 503 and the session never opened again. The
    design's observable triple (05-conversations §5.5) has no such state — a
    declared call whose dispatch is unconfirmed closes as external result
    unknown — so the shape must replay and recover instead of bricking. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL } from './fakes.js';
import { CHANNEL, chatServer } from './fixtures/mixed-batch-child.js';
import type { Mode } from './fixtures/mixed-batch-child.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Recorded = Record<string, unknown>;

/** Protocol double of the reading process: it answers and counts dispatches. */
class ReaderProtocol implements ProviderProtocol {
  calls = 0;

  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    yield { type: 'result', text: 'resumed', stop: 'stop' };
  }
}

/** Protocol double for one ordinary tool batch: two calls, then a plain answer. */
class BatchProtocol implements ProviderProtocol {
  calls = 0;
  private rounds = 0;

  async *stream(_request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    const round = this.rounds;
    this.rounds += 1;
    if (round > 0) {
      yield { type: 'result', text: 'done', stop: 'stop' };
      return;
    }
    yield {
      type: 'result',
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'call_0', name: 'crash', arguments: JSON.stringify({ note: 'one' }) },
        { id: 'call_1', name: 'crash', arguments: JSON.stringify({ note: 'two' }) },
      ],
    };
  }
}

/** One test's volume plus every server opened on it. */
class Workspace {
  readonly dataDir: string;
  readonly sessionId = randomUUID();
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-mixed-batch-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Open one server over the crash channel without crashing it. */
  reader(protocol: ProviderProtocol): AgentServer {
    const server = chatServer(this.dataDir, protocol);
    this.servers.push(server);
    return server;
  }

  /** Release one volume so the next process-boundary reopen can take it. */
  async release(server: AgentServer): Promise<void> {
    await server.close();
    this.servers.splice(this.servers.indexOf(server), 1);
  }

  /** Reopen the crashed session: replay is what the assertion under test is. */
  reopen(protocol: ProviderProtocol = new ReaderProtocol()): { server: AgentServer; session: Session } {
    const server = this.reader(protocol);
    return { server, session: server.createSession({ channel: CHANNEL, sessionId: this.sessionId, principal: PRINCIPAL }) };
  }

  /** The committed journal rows of the crashed session. */
  journal(): JournalLine[] {
    const text = readFileSync(join(this.dataDir, CHANNEL, `${this.sessionId}.jsonl`), 'utf8');
    return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  }

  /** The latest committed value of one record id. */
  record(id: string): Recorded | undefined {
    let latest: Recorded | undefined;
    for (const row of this.journal()) {
      for (const change of row.changes) if (change.id === id) latest = change.value;
    }
    return latest;
  }

  /** Every latest call record of the crashed session, by tool name. */
  calls(): Map<string, Recorded> {
    const latest = new Map<string, Recorded>();
    for (const row of this.journal()) {
      for (const change of row.changes) {
        if (change.id.startsWith('call:')) latest.set(change.id, change.value);
      }
    }
    return latest;
  }

  /** The declared tool calls of every committed assistant batch, oldest first. */
  declarations(): { callRef: string; name: string }[][] {
    const batches: { callRef: string; name: string }[][] = [];
    for (const row of this.journal()) {
      for (const change of row.changes) {
        if (!change.id.startsWith('message:')) continue;
        const calls = change.value.toolCalls;
        if (Array.isArray(calls)) batches.push(calls as { callRef: string; name: string }[]);
      }
    }
    return batches;
  }

  /** The declared tool calls of the newest committed assistant batch. */
  declared(): { callRef: string; name: string }[] {
    const batches = this.declarations();
    const newest = batches.at(-1);
    if (newest === undefined) throw new Error('no declared tool batch in the journal');
    return newest;
  }

  /** The latest committed child record of the crashed session. */
  child(): Recorded | undefined {
    let latest: Recorded | undefined;
    for (const row of this.journal()) {
      for (const change of row.changes) if (change.id.startsWith('conversation:child:')) latest = change.value;
    }
    return latest;
  }

  /** Every committed receipt's callRef, i.e. the calls an answer already paired. */
  receiptRefs(): string[] {
    const refs: string[] = [];
    for (const row of this.journal()) {
      for (const change of row.changes) {
        if (!change.id.startsWith('message:')) continue;
        if (change.value.role === 'tool' && typeof change.value.callRef === 'string') refs.push(change.value.callRef);
      }
    }
    return refs;
  }
}

/** Run one fixture child until it kills itself; a broken run fails the test. */
async function crash(t: TestContext, workspace: Workspace, mode: Mode): Promise<void> {
  const child = spawn(process.execPath, [join('dist/test/fixtures/mixed-batch-child.js'), workspace.dataDir, workspace.sessionId, mode], {
    env: { ...process.env, SOLARIS_MIXED_BATCH_CHILD: '1' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => child.kill('SIGKILL'));
  let output = '';
  const crashed = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`fixture never crashed: ${output}`)), 25_000);
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      output += chunk;
    });
    child.on('error', error => {
      clearTimeout(timer);
      reject(error);
    });
    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      if (signal !== 'SIGKILL') reject(new Error(`fixture exited without SIGKILL: code=${String(code)} signal=${String(signal)}`));
      else resolve();
    });
  });
  await crashed;
}

/** Poll one committed-state condition; a timeout is a failure, never a hang. */
async function until(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error('condition not reached');
    await delay(10);
  }
}

test('a mixed batch killed inside its ordinary call reopens as a recoverable closure', async t => {
  const workspace = new Workspace(t);
  await crash(t, workspace, 'declare');
  // The crash shape under test: the declaration is durable, its calls are not.
  const declared = workspace.declared();
  assert.deepEqual(declared.map(call => call.name).sort(), ['conversation_observe', 'crash']);
  assert.deepEqual(workspace.receiptRefs(), [], 'no receipt may survive the crash');
  const protocol = new ReaderProtocol();
  const first = workspace.reopen(protocol);
  const { session } = first;
  // Before the fix the reopen itself threw corrupt-session 503 and the session
  // was unopenable forever; the shape now closes as "dispatch unconfirmed".
  assert.equal(session.view().status, 'running');
  assert.equal(session.recover(), true);
  const byName = new Map(declared.map(call => [call.name, workspace.calls().get(`call:${call.callRef}`)]));
  const entered = byName.get('crash');
  const unreached = byName.get('conversation_observe');
  assert.equal(entered?.status, 'failed', 'the call that entered execute closes as failed');
  assert.deepEqual((entered?.error as Recorded).code, 'result-unknown', 'an unconfirmed dispatch is result-unknown, never a silent absence');
  assert.equal(unreached?.status, 'not-executed', 'a sibling that never reached its own dispatch is not-executed');
  assert.equal(unreached?.prepared, null);
  const receipts = session.messages({ limit: 20 }).messages.filter(item => item.role === 'tool');
  assert.equal(receipts.length, 2, 'every declared call carries exactly one receipt');
  assert.equal(protocol.calls, 0, 'recovery re-dispatches nothing');
  assert.equal(session.view().status, 'failed');
  // The closed history replays: a later reopen is not corrupt either.
  await workspace.release(first.server);
  const again = workspace.reopen();
  assert.equal(again.session.view().status, 'failed');
});

test('a declared batch killed during its admitted wait resumes the wait and closes its sibling', async t => {
  const workspace = new Workspace(t);
  await crash(t, workspace, 'wait');
  // The admitted wait survives; the tool behind it never got its turn.
  const declared = workspace.declared();
  assert.deepEqual(declared.map(call => call.name).sort(), ['conversation_observe', 'crash']);
  const [observe, sibling] = declared.map(call => workspace.calls().get(`call:${call.callRef}`));
  assert.equal(observe?.status, 'running', 'a suspended wait keeps its admitted record');
  assert.equal(sibling?.status, 'running', 'the sibling is marked, not yet dispatched');
  assert.equal(sibling?.prepared, null, 'the marker carries no parsed snapshot');
  for (const call of declared) assert.equal(workspace.receiptRefs().includes(call.callRef), false, 'the crash left the batch unreceipted');
  const first = workspace.reopen();
  assert.equal(first.session.recover(), true);
  const observeRef = declared.find(call => call.name === 'conversation_observe')?.callRef ?? '';
  const siblingRef = declared.find(call => call.name === 'crash')?.callRef ?? '';
  // Recovery re-enters the admitted wait instead of dropping it. The tool
  // declared beside it never reached its own dispatch, so it closes not-executed.
  await until(() => workspace.receiptRefs().includes(observeRef) && workspace.receiptRefs().includes(siblingRef));
  assert.equal(workspace.calls().get(`call:${observeRef}`)?.status, 'succeeded', 'the resumed wait returns its own result');
  const closed = workspace.calls().get(`call:${siblingRef}`);
  assert.equal(closed?.status, 'not-executed', 'the sibling never reached its own dispatch');
  assert.equal(closed?.prepared, null);
  assert.deepEqual((workspace.child()?.code), 'result-unknown', 'the watched child closes with the existing subtree semantics');
  assert.equal(first.session.view().status, 'completed', 'the recovered turn carries on to its answer');
  // Nothing is left dangling: every declared call of every batch has a receipt.
  const paired = new Set(workspace.receiptRefs());
  for (const batch of workspace.declarations()) {
    for (const call of batch) assert.equal(paired.has(call.callRef), true, `call ${call.name} stays pairable`);
  }
  await workspace.release(first.server);
  assert.equal(workspace.reopen().session.view().status, 'completed', 'the recovered history replays');
});

test('a safe ordinary batch records each dispatch as it is entered', async t => {
  const workspace = new Workspace(t);
  const server = workspace.reader(new BatchProtocol());
  const session = server.createSession({ channel: CHANNEL, sessionId: workspace.sessionId, principal: PRINCIPAL });
  const submission = await session.submit('r1', 'go');
  assert.equal((await submission.wait()).status, 'completed');
  const declared = workspace.declared();
  assert.equal(declared.length, 2, 'both calls belong to one declared batch');
  // Entering execute commits that call as running, with prepared and sources.
  // The sibling not yet entered is dispatchStarted:false until its own entry
  // replaces the placeholder. Terminal rows then cover both.
  const marked = workspace.journal()
    .flatMap(row => row.changes)
    .filter(change => change.id.startsWith('call:') && change.value.status === 'running');
  assert.equal(marked.length, 3, 'first entry, the unentered sibling, then the sibling entry');
  assert.deepEqual(marked[0].value.prepared, { note: 'one' });
  assert.deepEqual(marked[0].value.sources, []);
  assert.equal(marked[1].value.dispatchStarted, false);
  assert.equal(marked[1].value.prepared, null);
  assert.equal('sources' in marked[1].value, false);
  assert.deepEqual(marked[2].value.prepared, { note: 'two' });
  for (const call of declared) {
    assert.equal(workspace.calls().get(`call:${call.callRef}`)?.status, 'succeeded', `${call.name} closes with its own result`);
  }
});
