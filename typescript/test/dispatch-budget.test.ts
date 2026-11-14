/** A running dispatch is committed only when recovery can still pair it. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const ARGUMENTS = JSON.stringify({ query: 'q'.repeat(338) });

type CallView = { status?: string; error?: { code?: string }; sources?: unknown; dispatchStarted?: boolean };

function arm(tool: ToolDefinition, server: AgentServer, source: string): void {
  for (const holder of [tool, server.registry.get('echo')]) {
    if (holder === undefined) continue;
    const live = holder.sources as string[];
    live.splice(0, live.length, source);
  }
}

function callsOf(session: Session): CallView[] {
  const found: CallView[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('call:') || typeof value !== 'object' || value === null) continue;
    found.push(value as CallView);
  }
  return found;
}

type Trial = {
  executed: number;
  calls: CallView[];
  recovered: CallView[];
  runningSources: number;
  outcome?: { status?: string; code?: string };
  maxLine: number;
  runningLine: number;
  lines: number;
  recoverError?: string;
};

function journalStats(session: Session): { maxLine: number; runningLine: number; lines: number; runningSources: number } {
  const text = readFileSync(session.journal.path, 'utf8').trimEnd();
  if (text === '') return { maxLine: 0, runningLine: 0, lines: 0, runningSources: 0 };
  let maxLine = 0;
  let runningLine = 0;
  let runningSources = 0;
  const parts = text.split('\n');
  for (const line of parts) {
    const bytes = Buffer.byteLength(line, 'utf8') + 1;
    if (bytes > maxLine) maxLine = bytes;
    const row = JSON.parse(line) as { changes: { id: string; value: { status?: string; sources?: unknown } }[] };
    for (const change of row.changes) {
      if (!change.id.startsWith('call:') || change.value.status !== 'running' || !Array.isArray(change.value.sources)) continue;
      if (Buffer.byteLength(JSON.stringify(change.value.sources), 'utf8') <= 1000) continue;
      runningSources += 1;
      runningLine = bytes;
    }
  }
  return { maxLine, runningLine, lines: parts.length, runningSources };
}

async function trial(t: TestContext, sourceBytes: number, concurrent: number, mode: 'finish' | 'crash'): Promise<Trial> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-dispatch-budget-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let executed = 0;
  const tool = defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    sources: ['seed'],
    execute: async () => {
      executed += 1;
      started.resolve();
      if (mode === 'crash') await release.promise;
      return { ok: true };
    },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: ['echo'],
    limits: { maxConcurrentTools: concurrent },
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
    authorize: () => true, resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([{ toolCalls: [{ id: 'c1', name: 'echo', arguments: ARGUMENTS }] }, { text: 'done' }]),
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  arm(tool, server, 's'.repeat(sourceBytes));
  const submission = await session.submit('r1', 'hello');
  if (mode === 'finish') {
    const outcome = await submission.wait() as { status?: string; code?: string };
    let recoverError: string | undefined;
    try {
      session.recover();
    } catch (error) {
      recoverError = error instanceof ServiceError ? error.code : String(error);
    }
    release.resolve();
    const stats = journalStats(session);
    return { executed, calls: callsOf(session), recovered: callsOf(session), outcome, recoverError, ...stats };
  }
  await Promise.race([started.promise, delay(3000).then(() => { throw new Error('tool did not start'); })]);
  const sessionId = session.sessionId;
  await server.close();
  const reopened = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
    authorize: () => true, resolveCredential: () => 'secret', protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  servers.push(reopened);
  const again = reopened.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  let recoverError: string | undefined;
  try {
    again.recover();
  } catch (error) {
    recoverError = error instanceof ServiceError ? error.code : String(error);
  }
  const stats = journalStats(again);
  release.resolve();
  return { executed, calls: callsOf(session), recovered: callsOf(again), recoverError, ...stats };
}

async function threshold(t: TestContext, concurrent: number): Promise<number> {
  let low = 1_040_000;
  let high = 1_048_000;
  while (low < high) {
    const mid = Math.floor((low + high) / 2);
    const seen = await trial(t, mid, concurrent, 'finish');
    if (seen.executed === 0) high = mid;
    else low = mid + 1;
  }
  return low;
}

function assertRefused(seen: Trial): void {
  assert.equal(seen.executed, 0);
  assert.equal(seen.runningSources, 0);
  assert.equal(seen.calls.length, 1);
  assert.equal(seen.calls[0]?.status, 'not-executed');
  assert.equal(seen.calls[0]?.error?.code, 'record-too-large');
  assert.equal(seen.recovered.some(call => call.status === 'running'), false);
  assert.equal(seen.recoverError, undefined);
  assert.ok(seen.maxLine <= MAX_RECORD_BYTES);
}

function assertPaired(seen: Trial, status: string): void {
  assert.equal(seen.executed, status === 'succeeded' ? 1 : seen.executed);
  assert.equal(seen.calls.length, 1);
  assert.equal(seen.calls[0]?.status, status);
  assert.equal(seen.recovered[0]?.status, status);
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.recovered.some(call => call.status === 'running'), false);
  assert.ok(seen.maxLine <= MAX_RECORD_BYTES);
}

test('parallel critical sources are refused before a running mark recover cannot close', async t => {
  const seen = await trial(t, 1_046_700, 2, 'finish');
  assertRefused(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(Buffer.byteLength(ARGUMENTS, 'utf8'), 350);
  assert.equal(MAX_RECORD_BYTES, 1024 * 1024);
});

test('serial critical sources do not leave a running call', async t => {
  const seen = await trial(t, 1_046_700, 1, 'finish');
  assert.equal(seen.executed, 0);
  assert.equal(seen.runningSources, 0);
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
  assert.equal(seen.recoverError, undefined);
  if (seen.calls.length === 1) {
    assert.equal(seen.calls[0]?.status, 'not-executed');
    assert.equal(seen.calls[0]?.error?.code, 'record-too-large');
  } else {
    assert.equal(seen.calls.length, 0);
    assert.equal(seen.outcome?.status, 'failed');
    assert.equal(seen.outcome?.code, 'record-too-large');
  }
});

test('four hundred kilobytes of sources still pairs running to a terminal', async t => {
  for (const concurrent of [1, 2]) {
    const seen = await trial(t, 400_000, concurrent, 'finish');
    assert.equal(seen.executed, 1);
    assertPaired(seen, 'succeeded');
    assert.equal(seen.outcome?.status, 'completed');
    assert.ok(seen.runningSources >= 1);
  }
});

test('a few dozen kilobytes of sources still pairs running to a terminal', async t => {
  for (const concurrent of [1, 2]) {
    const seen = await trial(t, 20_000, concurrent, 'finish');
    assert.equal(seen.executed, 1);
    assertPaired(seen, 'succeeded');
    assert.equal(seen.outcome?.status, 'completed');
    assert.ok(seen.runningSources >= 1);
    assert.ok(seen.runningLine > 20_000 && seen.runningLine < 40_000);
  }
});

test('the pairing preflight boundary still runs just below and refuses just above', async t => {
  const boundary = await threshold(t, 2);
  const below = await trial(t, boundary - 1, 2, 'finish');
  const above = await trial(t, boundary, 2, 'finish');
  assert.equal(below.executed, 1);
  assertPaired(below, 'succeeded');
  assertRefused(above);
  assert.ok(below.runningLine <= MAX_RECORD_BYTES);
  assert.ok(MAX_RECORD_BYTES - below.runningLine < 4096, `margin ${MAX_RECORD_BYTES - below.runningLine} at ${boundary - 1}`);
  const crashed = await trial(t, boundary - 1, 2, 'crash');
  assert.equal(crashed.executed, 1);
  assert.equal(crashed.recoverError, undefined);
  assert.equal(crashed.recovered.length, 1);
  assert.notEqual(crashed.recovered[0]?.status, 'running');
  assert.equal(crashed.recovered[0]?.error?.code, 'result-unknown');
  assert.ok(crashed.maxLine <= MAX_RECORD_BYTES);
});
