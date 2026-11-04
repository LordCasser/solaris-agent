/** D1: the replay tier of an ordinary tool decides what a hard crash leaves.

    05-conversations §5.5 names the observable states between declared and
    recovered; for an ordinary tool the declared replay tier decides which of
    them a crash can reach. A tool whose declaration says `replay: "unsafe"`
    (the default: the fixtures here name no replay field, so a marker after a
    crash is also the missing-declaration evidence) persists a running
    dispatch marker ahead of the dispatch, so a SIGKILL mid-dispatch reopens
    as a recoverable closure and ends as failed with `result-unknown` — never
    as a call that never ran, and never as a corrupt session. A tool that
    says `replay: "safe"` keeps the batch's single end-of-batch commit: the
    crash commits nothing, and the whole batch may run again. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, ScriptedProtocol, makeToolsServer } from './fakes.js';
import { CHANNEL, plainServer } from './fixtures/plain-batch-child.js';
import type { Tier } from './fixtures/plain-batch-child.js';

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

/** One crash test's volume plus every server opened on it. */
class CrashWorkspace {
  readonly dataDir: string;
  readonly sessionId = randomUUID();
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext, readonly tier: Tier) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-plain-batch-'));
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  /** Open one reading server over the crashed volume. */
  reader(protocol: ProviderProtocol): AgentServer {
    const server = plainServer(this.dataDir, this.tier, protocol);
    this.servers.push(server);
    return server;
  }

  reopen(protocol: ProviderProtocol = new ReaderProtocol()): { server: AgentServer; session: Session } {
    const server = this.reader(protocol);
    return { server, session: server.createSession({ channel: CHANNEL, sessionId: this.sessionId, principal: PRINCIPAL }) };
  }

  /** Release one volume so the next process-boundary reopen can take it. */
  async release(server: AgentServer): Promise<void> {
    await server.close();
    this.servers.splice(this.servers.indexOf(server), 1);
  }

  /** The committed journal rows of the crashed session. */
  journal(): JournalLine[] {
    const text = readFileSync(join(this.dataDir, CHANNEL, `${this.sessionId}.jsonl`), 'utf8');
    return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  }

  /** Every latest call record of the crashed session, by record id. */
  calls(): Map<string, Recorded> {
    const latest = new Map<string, Recorded>();
    for (const row of this.journal()) {
      for (const change of row.changes) if (change.id.startsWith('call:')) latest.set(change.id, change.value);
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

  /** Every committed receipt's callRef, i.e. the calls a history already paired. */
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

/** Run one fixture child until the hanging dispatch starts, then SIGKILL it. */
async function crashOnDispatch(t: TestContext, workspace: CrashWorkspace): Promise<void> {
  const child = spawn(process.execPath, [join('dist/test/fixtures/plain-batch-child.js'), workspace.dataDir, workspace.sessionId, workspace.tier], {
    env: { ...process.env, SOLARIS_PLAIN_BATCH_CHILD: '1' },
    stdio: ['ignore', 'pipe', 'inherit'],
  });
  t.after(() => child.kill('SIGKILL'));
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`fixture never dispatched: ${output}`)), 25_000);
    let output = '';
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (chunk: string) => {
      output += chunk;
      // The host callback only runs after the dispatch mark committed, so
      // this line is the earliest moment both crash shapes exist at once.
      if (output.includes('executing')) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.on('error', error => {
      clearTimeout(timer);
      reject(error);
    });
  });
  const exited = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('fixture never exited')), 10_000);
    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      if (signal === 'SIGKILL') resolve();
      else reject(new Error(`fixture exited without SIGKILL: code=${String(code)} signal=${String(signal)}`));
    });
  });
  child.kill('SIGKILL');
  await exited;
}

test('an unsafe tool killed mid-dispatch reopens as failed with result-unknown', async t => {
  const workspace = new CrashWorkspace(t, 'unsafe');
  await crashOnDispatch(t, workspace);
  // The crash shape of the default tier: one committed batch holding the
  // declaration and the running dispatch mark of the call it was about to
  // run, no receipt at all.
  const declared = workspace.declarations();
  assert.equal(declared.length, 1, 'the tool batch is one declared batch');
  assert.equal(declared[0].length, 1);
  assert.equal(declared[0][0].name, 'hang');
  const rows = workspace.journal().flatMap(row => row.changes);
  assert.equal(rows.some(change => change.id.startsWith('call:') && change.value.status === 'running'), true, 'the default tier persists its dispatch mark before the dispatch');
  assert.deepEqual(workspace.receiptRefs(), [], 'no receipt may survive the crash');
  const protocol = new ReaderProtocol();
  const first = workspace.reopen(protocol);
  // Before the tier existed an ordinary running record was an unpairable
  // history shape; the marker now replays into the recovery closure.
  assert.equal(first.session.view().status, 'running');
  assert.equal(first.session.recover(), true, 'the crashed batch reopens, never as corrupt-session');
  const ref = declared[0][0].callRef;
  const record = workspace.calls().get(`call:${ref}`);
  assert.equal(record?.status, 'failed', 'an unconfirmed dispatch closes as failed');
  assert.deepEqual((record?.error as Recorded).code, 'result-unknown', 'never not-executed: the external action started');
  assert.equal(protocol.calls, 0, 'recovery re-dispatches nothing');
  assert.equal(workspace.receiptRefs().length, 1, 'the closure pairs the call with its own receipt');
  assert.equal(first.session.view().status, 'failed');
  await workspace.release(first.server);
  assert.equal(workspace.reopen().session.view().status, 'failed', 'the closed history replays');
});

test('a safe tool batch killed mid-dispatch commits nothing', async t => {
  const workspace = new CrashWorkspace(t, 'safe');
  await crashOnDispatch(t, workspace);
  // The dispatch was live (the fixture only kills after the host callback
  // started), yet the batch's single end-of-batch commit never happened.
  assert.deepEqual(workspace.declarations(), [], 'no assistant batch committed');
  assert.equal(workspace.calls().size, 0, 'no call record committed');
  assert.deepEqual(workspace.receiptRefs(), []);
  const protocol = new ReaderProtocol();
  const first = workspace.reopen(protocol);
  assert.equal(first.session.recover(), true, 'the empty shape reopens clean');
  assert.equal(first.session.view().status, 'failed');
  assert.equal(protocol.calls, 0, 'recovery closes the turn; the safe batch stays re-runnable');
  assert.equal(workspace.calls().size, 0, 'recovery leaves no half of the atomic batch behind');
  await workspace.release(first.server);
  assert.equal(workspace.reopen().session.view().status, 'failed', 'the crashed shape replays clean');
});

test('a call without a replay declaration is marked running ahead of its dispatch', async t => {
  const volume = tierVolume(t);
  const entered = Promise.withResolvers<unknown>();
  const gate = Promise.withResolvers<void>();
  const tool = defineTool({
    name: 'wait',
    description: 'Hold one dispatch open until the test releases it.',
    parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
    // No replay field: the declaration default is the unsafe tier.
    execute: async args => {
      entered.resolve(args);
      await gate.promise;
      return { ok: true };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'wait', arguments: '{"q":"x"}' }] },
    { text: 'done' },
  ]);
  const { session } = opened(volume, protocol, { tools: [tool], channelTools: ['wait'] });
  const submission = await session.submit('r1', 'go');
  const args = await entered.promise; // the host callback runs only after the mark committed
  const lines = journalLines(volume.dataDir, session);
  const calls = lines.flatMap(line => line.changes).filter(change => change.id.startsWith('call:')).map(change => change.value);
  assert.equal(calls.length, 1, 'one call record, one running mark');
  assert.equal(calls[0].status, 'running');
  assert.deepEqual(calls[0].prepared, args, 'the mark carries the snapshot the dispatch uses');
  gate.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  const ref = calls[0].callRef as string;
  // Re-read the journal: the terminal commit landed after the first snapshot.
  const states = journalLines(volume.dataDir, session).flatMap(line => line.changes).filter(change => change.id === `call:${ref}`).map(change => (change.value as Recorded).status);
  assert.deepEqual(states, ['running', 'succeeded'], 'completion replaces the mark; the journal keeps both commits');
});

test('a tiered batch receipts calls in the declaration order of the model', async t => {
  const volume = tierVolume(t);
  const schema = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
  const named = (name: string): ToolDefinition => defineTool({
    name,
    description: `Echo as ${name}.`,
    parameters: schema,
    ...(name === 'beta' ? { execute: () => { throw new Error('opaque failure'); } } : { execute: value => value }),
  });
  // The model declares its own order: the failing beta first, alpha and gamma
  // behind it — every call is an unmarked default-tier dispatch.
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'beta', arguments: '{"q":"x"}' }, { id: 'c2', name: 'alpha', arguments: '{"q":"y"}' }, { id: 'c3', name: 'gamma', arguments: '{"q":"z"}' }] },
    { text: 'final' },
  ]);
  const { session } = opened(volume, protocol, { tools: [named('alpha'), named('beta'), named('gamma')], channelTools: ['alpha', 'beta', 'gamma'] });
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'final' });
  const lines = journalLines(volume.dataDir, session);
  const declared = lastDeclaration(lines);
  const receipts = lines.flatMap(line => line.changes).filter(change => change.id.startsWith('message:') && change.value.role === 'tool').map(change => change.value);
  assert.equal(receipts.length, 3, 'three calls, three receipts');
  assert.deepEqual(receipts.map(receipt => receipt.callRef), declared.map(call => call.callRef), 'receipt sequence is the declaration sequence');
  assert.deepEqual(receipts.map(receipt => receipt.isError), [true, false, false], 'the first failure receipts where it ran');
  const latest = latestCalls(lines);
  assert.equal(latest.get('beta')?.status, 'failed');
  assert.deepEqual((latest.get('beta')?.error as Recorded).code, 'tool-error');
  assert.equal(latest.get('alpha')?.status, 'succeeded', 'a call after a failure still runs and pairs');
  assert.equal(latest.get('gamma')?.status, 'succeeded');
});

/** One in-process test's volume, closing everything on the test end. */
function tierVolume(t: TestContext): { dataDir: string; servers: AgentServer[] } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-replay-tier-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers };
}

/** Open one session over a tool-enabled channel and keep its server for cleanup. */
function opened(volume: { dataDir: string; servers: AgentServer[] }, protocol: ScriptedProtocol, assembly: Parameters<typeof makeToolsServer>[2]): { server: AgentServer; session: Session } {
  const server = makeToolsServer(volume.dataDir, protocol, assembly);
  volume.servers.push(server);
  return { server, session: server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) };
}

/** The committed journal rows of one test's volume. */
function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

/** The newest committed assistant declaration of one journal. */
function lastDeclaration(lines: JournalLine[]): { callRef: string; name: string }[] {
  for (const row of [...lines].reverse()) {
    for (const change of row.changes) {
      if (!change.id.startsWith('message:') || !Array.isArray(change.value.toolCalls)) continue;
      return change.value.toolCalls as { callRef: string; name: string }[];
    }
  }
  throw new Error('no declared batch in the journal');
}

/** The latest call record per tool name. */
function latestCalls(lines: JournalLine[]): Map<string, Recorded> {
  const latest = new Map<string, Recorded>();
  for (const row of lines) {
    for (const change of row.changes) {
      if (change.id.startsWith('call:')) latest.set((change.value as Recorded).name as string, change.value);
    }
  }
  return latest;
}
