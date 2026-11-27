/** A scheduled service whose `parse` materializes a non-object snapshot keeps that snapshot on every later read.

    The ready value is a string: `prepare` runs the declared `parse`, whose
    `toJSON` result is what gets materialized, so the call record's `prepared`
    is a string (inline, or a `preparedRef` marker once it is large). Every
    read of that producer — the task list, a control, a frozen request's
    background notes — must ask the host for that same string, and a refusal
    must disclose none of it. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { referencePrepared } from '../src/core/tool/arguments.js';
import { backgroundOrigin, backgroundOriginPrepared } from '../src/core/tool/backgroundMaterial.js';
import { assistantToolCallsMessage, loadCalls, toolReceiptMessage, type CallRecord } from '../src/core/tool/records.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SERVICE = 'serve';
const CONTROL = 'background_task';
const READY = { url: 'http://127.0.0.1:1/' };
const SCOPE = { requestId: 'start', conversationId: 'main' };
const error = (code: string, status?: number) => (value: unknown) =>
  value instanceof ServiceError && value.code === code && (status === undefined || value.status === status);
const control = (id: string, taskId: string): ModelEvent => ({
  type: 'result', text: '', stop: 'tools', toolCalls: [{ id, name: CONTROL, arguments: JSON.stringify({ action: 'status', taskId }) }],
});

/** Every service read since the last check asked for the original string over its frozen sources. */
function serviceReads(observed: Access[], original: string, atLeast: number): void {
  const reads = observed.splice(0);
  assert.ok(reads.length >= atLeast, `expected at least ${atLeast} service reads, saw ${reads.length}`);
  for (const access of reads) {
    assert.deepEqual(access.tool, { name: SERVICE, arguments: original });
    assert.deepEqual(access.sources, ['service-scope']);
  }
}

/** One P2 service whose parse materializes `original`.

    The model starts the service, then is parked before its `status` control
    and again before the final answer, so the host can read the task between
    the ready receipt and the control. Only the service's `read` is observed. */
async function start(t: TestContext, original: string) {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-scheduled-service-material-'));
  const receipt = Promise.withResolvers<string>();
  const entered = Promise.withResolvers<void>();
  const allowStatus = Promise.withResolvers<void>();
  const statusAsked = Promise.withResolvers<void>();
  const allowFinish = Promise.withResolvers<void>();
  const issued: ModelRequest[] = [];
  const received: unknown[] = [];
  const observed: Access[] = [];
  let policy: boolean | null = true;
  let aborted = false;
  const serve = defineTool({
    name: SERVICE, description: 'Serve a local endpoint until stopped.', sources: ['service-scope'],
    parameters: { type: 'object' },
    parse: () => ({ toJSON: () => original }),
    background: { kind: 'service', foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000 },
    execute: (args, context) => {
      received.push(args);
      assert.ok(context.ready, 'a declared service did not receive context.ready');
      context.ready(READY);
      entered.resolve();
      return new Promise(resolve => {
        assert.ok(context.signal, 'a background execution did not receive a signal');
        context.signal.addEventListener('abort', () => { aborted = true; resolve('gone'); }, { once: true });
      });
    },
  });
  const protocol: ProviderProtocol = { async *stream(request) {
    issued.push(request);
    const last = request.payload.messages.findLast(message => message.role !== 'system')!;
    if (last.role === 'user') {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'serve-1', name: SERVICE, arguments: '{}' }] };
      return;
    }
    assert.equal(last.role, 'tool');
    if (last.callId === 'serve-1') {
      receipt.resolve(last.content);
      await allowStatus.promise;
      yield control('status-1', 'serve-1');
      return;
    }
    if (last.callId === 'status-1') {
      statusAsked.resolve();
      await allowFinish.promise;
      yield { type: 'result', text: 'done', stop: 'stop' };
      return;
    }
    assert.fail(`unexpected receipt ${last.callId}: ${last.content}`);
  } };
  const server = createAgentServer({
    dataDir: dir,
    channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the service.', tools: [SERVICE],
      toolScheduling: {}, limits: { timeoutMs: 20_000 } })],
    providers: [PROVIDER], registeredTools: [serve], protocol, resolveCredential: () => 'secret',
    authorize: access => {
      if (access.action !== 'read' || access.tool?.name !== SERVICE) return true;
      observed.push(structuredClone(access));
      return policy;
    },
  }) as AgentServer;
  t.after(async () => {
    allowStatus.resolve();
    allowFinish.resolve();
    try { await server.close(); } finally { rmSync(dir, { recursive: true, force: true }); }
  });
  const session: Session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit(SCOPE.requestId, 'start the service');
  return {
    session, submission, observed, issued,
    receipt: receipt.promise, entered: entered.promise, statusAsked: statusAsked.promise, allowStatus, allowFinish,
    isAborted: () => aborted, deny: (value: boolean | null) => { policy = value; },
    received: () => received,
  };
}

for (const [shape, original, inline] of [
  ['an inline string', '范围📦 service binding', true],
  ['a preparedRef marker', '范围📦'.repeat(10_000), false],
] as const) test(`a ready service keeps its materialized string for list, control and source reads: ${shape}`, { timeout: 15_000 }, async t => {
  const env = await start(t, original);
  const { session, submission, observed } = env;
  assert.deepEqual(JSON.parse(await env.receipt), READY, 'ready did not deliver its value');
  await env.entered;
  assert.deepEqual(env.received(), [original], 'the host work received the materialized string');
  // The request after the receipt froze the running service as a background note.
  serviceReads(observed, original, 1);
  const listed = session.listBackgroundTasks();
  assert.deepEqual(listed.map(task => [task.origin.toolName, task.status, task.retention]), [[SERVICE, 'running', 'turn']]);
  const taskId = listed[0].origin.taskId;
  serviceReads(observed, original, 1);

  // A refusal hides the task and refuses the host stop without touching the process.
  env.deny(false);
  assert.deepEqual(session.listBackgroundTasks(), []);
  assert.throws(() => session.cancelBackgroundTask(taskId), error('forbidden', 403));
  assert.equal(env.isAborted(), false);
  env.deny(null);
  assert.throws(() => session.listBackgroundTasks(), error('authorization-unavailable', 503));
  serviceReads(observed, original, 3);
  env.deny(true);

  // The status control reaches the ready service through the P1-style delegation and reads the same string.
  env.allowStatus.resolve();
  await env.statusAsked;
  serviceReads(observed, original, 1);
  // A ready service keeps its slot until it really exits, so the turn ends
  // only after the host stops it; the stop is one more original read.
  assert.equal(session.cancelBackgroundTask(taskId).status, 'stopping');
  serviceReads(observed, original, 1);
  env.allowFinish.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  await session.whenIdle();
  assert.equal(env.isAborted(), true, 'the cancelled service left on its stop signal');

  const calls = [...loadCalls(session.journal.records).values()];
  const service = calls.find(call => call.name === SERVICE)!;
  const status = calls.find(call => call.name === CONTROL)!;
  assert.equal(service.status, 'backgrounded');
  assert.equal(service.rawArguments, '{}');
  assert.ok(service.schedule?.content !== undefined, 'the ready projection is saved on the original call');
  if (inline) assert.equal(service.prepared, original);
  else assert.deepEqual(Object.keys(service.prepared as object).sort(), ['bytes', 'preparedRef']);
  assert.equal(status.status, 'succeeded');
  assert.deepEqual(status.prepared, { action: 'status', taskId: service.callRef });
  assert.deepEqual(status.backgroundOriginRefs, [service.callRef]);
  const evidence = { ...SCOPE, callRef: status.callRef, field: 'evidence' as const };
  assert.deepEqual(JSON.parse(session.readToolValue(evidence).text), { taskId: service.callRef, status: 'running' });

  // A frozen request that noted the service asks for the original string again when its answer is read.
  const noted = [...session.journal.records].find(([id, value]) => id.startsWith('request:')
    && (value as FrozenRequest).backgroundNotes?.some(note => note.taskId === service.callRef));
  assert.ok(noted, 'no frozen request noted the service');
  const requestRef = noted[0].slice('request:'.length);
  assert.ok(session.response(requestRef));
  serviceReads(observed, original, 1);

  // Revocation discloses nothing: no answer, history, tool fact or model send.
  env.deny(false);
  assert.throws(() => session.response(requestRef), error('forbidden', 403));
  assert.throws(() => session.messages(), error('forbidden', 403));
  assert.throws(() => session.readToolValue(evidence), error('forbidden', 403));
  assert.throws(() => session.toolFacts(SCOPE), error('forbidden', 403));
  const sent = env.issued.length;
  assert.deepEqual(await (await session.submit('after', 'read it again')).wait(), { status: 'failed', code: 'forbidden' });
  assert.equal(env.issued.length, sent, 'a revoked producer never reaches the model');
  serviceReads(observed, original, 1);
  env.deny(null);
  assert.throws(() => session.response(requestRef), error('authorization-unavailable', 503));
  serviceReads(observed, original, 1);
  env.deny(true);
  assert.ok(session.response(requestRef));
  serviceReads(observed, original, 1);
});

test('a P1 handoff stays object-only while a scheduled handoff restores any materialized JSON', t => {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-scheduled-service-material-unit-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const when = '2026-01-01T00:00:00.000Z';
  const base: CallRecord = { callRef: randomUUID(), name: SERVICE, status: 'backgrounded', rawArguments: '{}', prepared: 'text',
    sources: ['service-scope'], turnId: 'turn', requestId: 'input' };
  const scheduled: CallRecord = { ...base, schedule: { batchRef: randomUUID(), callId: 'serve-1' } };
  const marker = referencePrepared('x'.repeat(70_000), dir);
  const corrupt = error('corrupt-session', 503);
  /** Locate the call on a path that holds its declaration and receipt. */
  const located = (call: CallRecord) => backgroundOrigin(
    new Map<string, unknown>([[`call:${call.callRef}`, call]]),
    [
      assistantToolCallsMessage(1, [{ callRef: call.callRef, id: call.callRef, name: call.name, arguments: call.rawArguments }], when, call.requestId, call.turnId),
      toolReceiptMessage(2, call.callRef, call.name, '{}', false, when, call.requestId, call.turnId),
    ],
    call.callRef,
  );
  // P1: a non-object snapshot is damage at both entries, and a marker must still decode to an object.
  for (const prepared of ['text', null, undefined]) {
    assert.throws(() => backgroundOriginPrepared(dir, { ...base, prepared }), corrupt);
    assert.throws(() => located({ ...base, prepared }), corrupt);
  }
  assert.equal(located({ ...base, prepared: marker }).prepared, marker);
  assert.throws(() => backgroundOriginPrepared(dir, { ...base, prepared: marker }), corrupt);
  // Scheduled: the snapshot is whatever JSON the parse materialized, inline or by marker.
  for (const prepared of ['text', null, ['first', 'second'], 0, false]) {
    assert.deepEqual(backgroundOriginPrepared(dir, { ...scheduled, prepared }), prepared);
    assert.equal(located({ ...scheduled, prepared }).prepared, prepared);
  }
  assert.equal(located({ ...scheduled, prepared: marker }).prepared, marker);
  assert.equal(backgroundOriginPrepared(dir, { ...scheduled, prepared: marker }), 'x'.repeat(70_000));
  // A handoff without any snapshot is damage on either path.
  assert.throws(() => located({ ...scheduled, prepared: undefined }), corrupt);
});
