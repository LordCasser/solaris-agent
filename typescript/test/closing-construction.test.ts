/** Closing a batch must not discard the draft because evidence failed to build.

    The host clock, a throwing `ownKeys`, a details getter, `toString`, or a
    `toJSON` proxy may fail while the terminal record and receipt are staged.
    That failure has to degrade the draft and still submit it. It must not
    leave `running` calls, and a clock failure must not become the turn's
    `internal-error`. Journal rejection stays on the existing ladder. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { PREVIEW_STAMP } from '../src/core/conversation/delegation/receipts.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { useClock, type Clock } from '../src/util/time.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const ARGUMENTS = JSON.stringify({ query: 'q' });

type CallView = { status?: string; error?: { code?: string; message?: string; details?: unknown }; callRef?: string };
type ReceiptView = { callRef?: string; createdAt?: string; content?: string; isError?: boolean };
type Outcome = { status?: string; code?: string; output?: unknown };

type Sample = {
  executed: number;
  calls: CallView[];
  receipts: ReceiptView[];
  lines: number;
  outcome?: Outcome;
  clockThrows: number;
  recoverError?: string;
  coldRecoverError?: string;
  coldRunning: boolean;
};

function linesOf(session: Session): number {
  const text = readFileSync(session.journal.path, 'utf8').trimEnd();
  return text === '' ? 0 : text.split('\n').length;
}

function callsOf(session: Session): CallView[] {
  const found: CallView[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('call:') || typeof value !== 'object' || value === null) continue;
    found.push(value as CallView);
  }
  return found;
}

function receiptsOf(session: Session): ReceiptView[] {
  const found: ReceiptView[] = [];
  for (const value of session.journal.records.values()) {
    if (typeof value === 'object' && value !== null && (value as { role?: string }).role === 'tool') found.push(value as ReceiptView);
  }
  return found;
}

/** Throws once, on the first `now()` after a preflight measurement has failed. */
function armedClock(state: { arm: boolean; throws: number }): Clock {
  return {
    now() {
      if (state.arm) {
        state.arm = false;
        state.throws += 1;
        throw new Error('receipt clock');
      }
      return new Date().toISOString();
    },
    callLater(milliseconds, callback) {
      const handle = setTimeout(callback, Math.max(0, milliseconds));
      return { cancel: () => clearTimeout(handle) };
    },
  };
}

function ownKeysDetails(): Record<string, unknown> {
  return new Proxy({} as Record<string, unknown>, {
    ownKeys() {
      throw new Error('ownKeys');
    },
    getOwnPropertyDescriptor() {
      return undefined;
    },
  });
}

function throwingDetails(): ServiceError {
  const error = new ServiceError('upstream-invalid', 400, { note: 'kept' });
  Object.defineProperty(error, 'details', {
    configurable: true,
    get() {
      throw new Error('details getter');
    },
  });
  return error;
}

function messageProxy(): Error {
  const error = new Error('plain');
  const message = new Proxy({} as { toJSON?: () => never }, {
    get(target, prop, receiver) {
      if (prop === 'toJSON') return () => { throw new Error('toJSON'); };
      return Reflect.get(target, prop, receiver);
    },
  });
  Object.defineProperty(error, 'message', { configurable: true, value: message });
  return error;
}

async function run(t: TestContext, options: {
  parallel: boolean;
  execute: () => unknown;
  failMeasurementAt?: number;
  clock?: boolean;
  cold?: boolean;
}): Promise<Sample> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-closing-construction-'));
  const servers: AgentServer[] = [];
  const clockState = { arm: false, throws: 0 };
  const previous = options.clock === true ? useClock(armedClock(clockState)) : undefined;
  const executed = { n: 0 };
  t.after(async () => {
    if (previous !== undefined) useClock(previous);
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const tool: ToolDefinition = defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    sources: ['seed'],
    execute: () => {
      executed.n += 1;
      return options.execute();
    },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: ['echo'],
    ...(options.parallel ? { limits: { maxConcurrentTools: 2 } } : {}),
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: ARGUMENTS }, { id: 'c2', name: 'echo', arguments: ARGUMENTS }] },
    { text: 'done' },
  ]);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  if (options.failMeasurementAt !== undefined) {
    const original = session.previewRecoveryBytes.bind(session);
    let measured = 0;
    const failAt = options.failMeasurementAt;
    session.previewRecoveryBytes = (pending: readonly Change[]): number => {
      measured += 1;
      if (measured >= failAt) {
        clockState.arm = true;
        throw new Error('recovery exploded');
      }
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
  const sample: Sample = {
    executed: executed.n,
    calls: callsOf(session),
    receipts: receiptsOf(session),
    lines: linesOf(session),
    outcome,
    clockThrows: clockState.throws,
    recoverError,
    coldRunning: false,
  };
  if (options.cold === true) {
    await server.close();
    const reopened = createAgentServer({
      dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
      authorize: () => true, resolveCredential: () => 'secret', protocol: new ScriptedProtocol([]),
    }) as AgentServer;
    servers.push(reopened);
    const again = reopened.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    try {
      again.recover();
    } catch (error) {
      sample.coldRecoverError = error instanceof ServiceError ? error.code : String(error);
    }
    sample.coldRunning = callsOf(again).some(call => call.status === 'running');
  }
  t.diagnostic(`lines=${sample.lines} receipts=${sample.receipts.length} executed=${sample.executed} clock=${sample.clockThrows} outcome=${JSON.stringify(sample.outcome)} calls=${JSON.stringify(sample.calls.map(call => ({ status: call.status, code: call.error?.code })))}`);
  return sample;
}

function assertPaired(seen: Sample): void {
  assert.equal(seen.calls.length, 2);
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
  assert.equal(seen.receipts.length, 2);
  assert.equal(seen.outcome?.code, undefined);
  assert.notEqual(seen.outcome?.status, 'failed');
  assert.equal(seen.recoverError, undefined);
}

test('a receipt clock that throws once after the second preflight still pairs both calls', async t => {
  const seen = await run(t, {
    parallel: false,
    clock: true,
    cold: true,
    failMeasurementAt: 2,
    execute: () => ({ ok: true }),
  });
  assert.equal(seen.clockThrows, 1);
  assert.equal(seen.executed, 1);
  assertPaired(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(seen.calls[0]?.status, 'succeeded');
  assert.equal(seen.calls[1]?.status, 'not-executed');
  assert.equal(seen.calls[1]?.error?.code, 'record-too-large');
  assert.equal(seen.calls[1]?.error?.message, 'the dispatch record cannot be paired');
  const refused = seen.receipts.find(receipt => receipt.callRef === seen.calls[1]?.callRef);
  const kept = seen.receipts.find(receipt => receipt.callRef === seen.calls[0]?.callRef);
  assert.equal(refused?.createdAt, PREVIEW_STAMP);
  assert.equal(refused?.content, 'record-too-large: the dispatch record cannot be paired');
  assert.notEqual(kept?.createdAt, PREVIEW_STAMP);
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});

test('a parallel preflight refusal still pairs when the receipt clock throws once', async t => {
  const seen = await run(t, {
    parallel: true,
    clock: true,
    cold: true,
    failMeasurementAt: 1,
    execute: () => ({ ok: true }),
  });
  assert.equal(seen.clockThrows, 1);
  assert.equal(seen.executed, 0);
  assertPaired(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(seen.calls.every(call => call.status === 'not-executed' && call.error?.code === 'record-too-large'), true);
  assert.equal(seen.receipts.filter(receipt => receipt.createdAt === PREVIEW_STAMP).length, 1);
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});

test('details whose ownKeys throws are omitted and both serial calls still close', async t => {
  let first = true;
  const seen = await run(t, {
    parallel: false,
    cold: true,
    execute: () => {
      if (!first) return { ok: true };
      first = false;
      throw new ServiceError('upstream-invalid', 400, ownKeysDetails());
    },
  });
  assert.equal(seen.executed, 2);
  assertPaired(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(seen.calls[0]?.status, 'failed');
  assert.deepEqual(seen.calls[0]?.error, { code: 'upstream-invalid', message: 'upstream-invalid' });
  assert.equal(seen.calls[1]?.status, 'succeeded');
  assert.equal(seen.receipts.find(receipt => receipt.callRef === seen.calls[0]?.callRef)?.content, 'upstream-invalid: upstream-invalid');
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});

test('parallel calls whose details ownKeys throws still close without details', async t => {
  const seen = await run(t, {
    parallel: true,
    cold: true,
    execute: () => { throw new ServiceError('upstream-invalid', 400, ownKeysDetails()); },
  });
  assert.equal(seen.executed, 2);
  assertPaired(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.equal(seen.calls.every(call => call.status === 'failed'), true);
  assert.deepEqual(seen.calls.map(call => call.error), [
    { code: 'upstream-invalid', message: 'upstream-invalid' },
    { code: 'upstream-invalid', message: 'upstream-invalid' },
  ]);
  assert.equal(seen.coldRecoverError, undefined);
  assert.equal(seen.coldRunning, false);
});

test('a throwing details getter, toString, or toJSON message still closes the serial batch', async t => {
  const cases: { name: string; execute: () => unknown; error: CallView['error'] }[] = [
    { name: 'getter', execute: () => { throw throwingDetails(); }, error: { code: 'upstream-invalid', message: 'upstream-invalid' } },
    { name: 'toString', execute: () => { throw { toString() { throw new Error('nope'); } }; }, error: { code: 'tool-error', message: 'unreadable error' } },
    { name: 'toJSON', execute: () => { throw messageProxy(); }, error: { code: 'tool-error', message: '[object Object]' } },
  ];
  for (const item of cases) {
    let first = true;
    const seen = await run(t, {
      parallel: false,
      execute: () => {
        if (!first) return { ok: true };
        first = false;
        return item.execute();
      },
    });
    assert.equal(seen.calls.some(call => call.status === 'running'), false, item.name);
    assert.equal(seen.receipts.length, 2, item.name);
    assert.equal(seen.outcome?.status, 'completed', item.name);
    assert.notEqual(seen.outcome?.code, 'internal-error', item.name);
    assert.equal(seen.calls[0]?.status, 'failed', item.name);
    assert.deepEqual(seen.calls[0]?.error, item.error, item.name);
    assert.equal(seen.calls[1]?.status, 'succeeded', item.name);
    assert.equal(Object.hasOwn(seen.calls[0]?.error ?? {}, 'details'), false, item.name);
  }
});

test('parallel batches close when details, toString, or the message proxy throws', async t => {
  const bodies = [
    () => { throw throwingDetails(); },
    () => { throw { toString() { throw new Error('nope'); } }; },
    () => { throw messageProxy(); },
  ];
  for (const execute of bodies) {
    const seen = await run(t, { parallel: true, execute });
    assert.equal(seen.executed, 2);
    assert.equal(seen.calls.some(call => call.status === 'running'), false);
    assert.equal(seen.receipts.length, 2);
    assert.equal(seen.outcome?.status, 'completed');
    assert.notEqual(seen.outcome?.code, 'internal-error');
    assert.equal(seen.calls.every(call => call.status === 'failed'), true);
  }
});

test('a legal failure keeps its receipt bytes and a real timestamp', async t => {
  let first = true;
  const seen = await run(t, {
    parallel: false,
    execute: () => {
      if (!first) return { ok: true };
      first = false;
      throw new ServiceError('upstream-invalid', 400, { note: 'kept' });
    },
  });
  assertPaired(seen);
  assert.equal(seen.outcome?.status, 'completed');
  assert.deepEqual(seen.calls[0]?.error, { code: 'upstream-invalid', message: 'upstream-invalid', details: { note: 'kept' } });
  assert.equal(seen.calls[1]?.status, 'succeeded');
  const failed = seen.receipts.find(receipt => receipt.callRef === seen.calls[0]?.callRef);
  assert.equal(failed?.content, JSON.stringify({ error: seen.calls[0]?.error }));
  assert.notEqual(failed?.createdAt, PREVIEW_STAMP);
  assert.equal(seen.receipts.every(receipt => receipt.createdAt !== PREVIEW_STAMP), true);
});
