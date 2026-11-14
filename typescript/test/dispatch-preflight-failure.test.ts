/** A preflight that cannot measure the recovery line must not leave `running` calls.

    Two serial calls. The second measurement throws — once from the host clock
    while the stack is inside the preview, once from `recoveryBytes` itself.
    Both calls need a terminal, the turn must not become `internal-error`, and
    hot and cold `recover()` must not leave a `running` record behind. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { useClock, type Clock } from '../src/util/time.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const ARGUMENTS = JSON.stringify({ query: 'q' });

type CallView = { status?: string; error?: { code?: string }; dispatchStarted?: boolean };
type Outcome = { status?: string; code?: string };

function echoTool(executed: { n: number }): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    sources: ['seed'],
    execute: () => {
      executed.n += 1;
      return { ok: true };
    },
  });
}

function callsOf(session: Session): CallView[] {
  const found: CallView[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('call:') || typeof value !== 'object' || value === null) continue;
    found.push(value as CallView);
  }
  return found;
}

function receiptsOf(session: Session): number {
  let receipts = 0;
  for (const value of session.journal.records.values()) {
    if (typeof value === 'object' && value !== null && (value as { role?: string }).role === 'tool') receipts += 1;
  }
  return receipts;
}

function linesOf(session: Session): number {
  const text = readFileSync(session.journal.path, 'utf8').trimEnd();
  return text === '' ? 0 : text.split('\n').length;
}

function previewClock(hits: { n: number }): Clock {
  return {
    now() {
      const stack = new Error().stack ?? '';
      if (stack.includes('previewRecovery')) {
        hits.n += 1;
        if (hits.n >= 2) throw new Error('preview clock');
      }
      return new Date().toISOString();
    },
    callLater(milliseconds, callback) {
      const handle = setTimeout(callback, Math.max(0, milliseconds));
      return { cancel: () => clearTimeout(handle) };
    },
  };
}

type Sample = {
  executed: number;
  calls: CallView[];
  receipts: number;
  lines: number;
  outcome?: Outcome;
  previewNow: number;
  recoverError?: string;
  coldRecoverError?: string;
  coldRunning: boolean;
};

async function pair(t: TestContext, kind: 'clock' | 'throw'): Promise<Sample> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-preflight-failure-'));
  const servers: AgentServer[] = [];
  const hits = { n: 0 };
  const previous = kind === 'clock' ? useClock(previewClock(hits)) : undefined;
  const executed = { n: 0 };
  t.after(async () => {
    if (previous !== undefined) useClock(previous);
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: ['echo'],
    ...(kind === 'clock' ? { limits: { timeoutMs: 60_000 } } : {}),
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: ARGUMENTS }, { id: 'c2', name: 'echo', arguments: ARGUMENTS }] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [echoTool(executed)],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  if (kind === 'throw') {
    const original = session.previewRecoveryBytes.bind(session);
    let measured = 0;
    session.previewRecoveryBytes = (pending: readonly Change[]): number => {
      measured += 1;
      if (measured >= 2) throw new Error('recovery exploded');
      return original(pending);
    };
  }
  const submission = await session.submit('r1', 'hello');
  const outcome = await submission.wait() as Outcome;
  let recoverError: string | undefined;
  try {
    session.recover();
  } catch (error) {
    recoverError = error instanceof ServiceError ? error.code : String(error);
  }
  const sessionId = session.sessionId;
  await server.close();
  const reopened = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [echoTool({ n: 0 })],
    authorize: () => true, resolveCredential: () => 'secret', protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  servers.push(reopened);
  const again = reopened.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  let coldRecoverError: string | undefined;
  try {
    again.recover();
  } catch (error) {
    coldRecoverError = error instanceof ServiceError ? error.code : String(error);
  }
  return {
    executed: executed.n,
    calls: callsOf(session),
    receipts: receiptsOf(session),
    lines: linesOf(session),
    outcome,
    previewNow: hits.n,
    recoverError,
    coldRecoverError,
    coldRunning: callsOf(again).some(call => call.status === 'running'),
  };
}

test('a clock that throws during preview does not leave running calls', async t => {
  const seen = await pair(t, 'clock');
  assert.equal(seen.previewNow, 0);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(seen.outcome?.code, undefined);
  assert.equal(seen.executed, 2);
  assert.equal(seen.calls.length, 2);
  assert.equal(seen.calls.every(call => call.status === 'succeeded'), true);
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
  assert.equal(seen.receipts, 2);
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});

test('a thrown recovery measurement refuses the call instead of faulting the turn', async t => {
  const seen = await pair(t, 'throw');
  assert.equal(seen.outcome?.status, 'completed');
  assert.notEqual(seen.outcome?.code, 'internal-error');
  assert.equal(seen.executed, 1);
  assert.equal(seen.calls.length, 2);
  assert.equal(seen.calls[0]?.status, 'succeeded');
  assert.equal(seen.calls[1]?.status, 'not-executed');
  assert.equal(seen.calls[1]?.error?.code, 'record-too-large');
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
  assert.equal(seen.receipts, 2);
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});
