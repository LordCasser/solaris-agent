import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { CONVERSATION_KEY, type ConversationMessage } from '../src/core/conversation/conversation.js';
import { referencePrepared } from '../src/core/tool/arguments.js';
import { BackgroundTasks } from '../src/core/tool/background.js';
import { authorizeBackgroundOperation, runBackgroundOperation, type BackgroundOperationScope } from '../src/core/tool/backgroundOperations.js';
import { parseBackgroundArguments } from '../src/core/tool/backgroundSpec.js';
import { assistantToolCallsMessage, toolReceiptMessage, type CallRecord } from '../src/core/tool/records.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { newRef } from '../src/util/ids.js';

const CREATED_AT = '2026-01-01T00:00:00.000Z';
const PRODUCER = 'load_report';
type Access = Parameters<BackgroundOperationScope['authorize']>[0];

const failure = (code: string, status?: number) => (error: unknown): boolean =>
  error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);

function fixture(t: TestContext, decide: BackgroundOperationScope['authorize'] = () => true) {
  const artifactsDir = mkdtempSync(join(tmpdir(), 'solaris-background-operations-'));
  const records = new Map<string, unknown>();
  const messages: ConversationMessage[] = [];
  const accesses: Access[] = [];
  const tasks = new BackgroundTasks(4);
  const stop = new AbortController();
  const scope: BackgroundOperationScope = {
    tasks, records, messages: () => messages, branchId: newRef(), conversationKey: CONVERSATION_KEY,
    turnId: newRef(), allowDetach: true, artifactsDir, signal: stop.signal,
    authorize(access) { accesses.push(access); return decide(access); },
  };
  records.set('input:input', { requestId: 'input', branchId: scope.branchId, turnId: scope.turnId });
  t.after(async () => {
    stop.abort();
    await tasks.close(0);
    rmSync(artifactsDir, { recursive: true, force: true });
  });

  function pair(prepared: unknown, sources: readonly string[], name = PRODUCER): CallRecord {
    const call: CallRecord = {
      callRef: newRef(), name, sources, prepared, rawArguments: '{"raw":true}',
      status: 'backgrounded', turnId: scope.turnId, requestId: 'input',
    };
    const { callRef, requestId, turnId } = call;
    messages.push(
      assistantToolCallsMessage(messages.length + 1, [{ callRef, name, id: callRef, arguments: call.rawArguments }], CREATED_AT, requestId, turnId),
      toolReceiptMessage(messages.length + 2, callRef, name, JSON.stringify({ status: 'backgrounded', taskId: callRef }), false, CREATED_AT, requestId, turnId),
    );
    records.set(`call:${callRef}`, call);
    return call;
  }

  async function handoff(call: CallRecord, toModel?: (value: unknown) => string) {
    const work = Promise.withResolvers<unknown>();
    t.after(() => { work.resolve(null); });
    const task = tasks.start({
      taskId: call.callRef, branchId: scope.branchId, conversationKey: scope.conversationKey,
      turnId: call.turnId, requestId: call.requestId, toolName: call.name, allowDetach: true,
    }, { foregroundTimeoutMs: 100, maxLifetimeMs: 30_000, toModel }, scope.signal, () => work.promise);
    assert.ok(task);
    assert.deepEqual(await task.foreground, { kind: 'handoff' });
    assert.equal(task.publish(), true);
    return work;
  }

  return { scope, stop, accesses, pair, handoff };
}

const producerRead = (call: CallRecord, prepared: unknown): Access => ({
  action: 'read', tool: { name: call.name, arguments: prepared }, sources: call.sources ?? [],
});

test('all control actions authorize normalized arguments and original material before reporting a cold task', async t => {
  const { scope, accesses, pair } = fixture(t);
  const prepared = { query: 'a'.repeat(70_000) };
  const first = pair(referencePrepared(prepared, scope.artifactsDir), ['reports', 'shared']);
  const second = pair({ region: 'east' }, ['shared', 'regions'], 'load_region');
  const taskId = first.callRef;
  const taskIds = [second.callRef, taskId];
  for (const action of ['status', 'wait', 'cancel', 'detach'] as const) {
    const args = parseBackgroundArguments(action === 'wait' ? { action, taskIds } : { action, taskId }, scope.tasks.maxTasks());
    await assert.rejects(runBackgroundOperation(args, scope), failure('result-unknown'));
    const system: Access = {
      action: action === 'status' || action === 'wait' ? 'read' : 'execute',
      tool: { name: 'background_task', arguments: args },
      sources: action === 'wait' ? ['shared', 'regions', 'reports'] : ['reports', 'shared'],
    };
    const producers = action === 'wait' ? [producerRead(second, { region: 'east' })] : [];
    producers.push(producerRead(first, prepared));
    assert.deepEqual(accesses.splice(0), [system, ...producers], action);
  }
});

test('a denied or unavailable system gate never restores the prepared artifact', async t => {
  let decision: boolean | null = false;
  const { scope, accesses, pair } = fixture(t, () => decision);
  const call = pair({ preparedRef: '0'.repeat(64), bytes: 70_000 }, ['reports']);
  const args = { action: 'status', taskId: call.callRef } as const;

  await assert.rejects(runBackgroundOperation(args, scope), failure('forbidden', 403));
  decision = null;
  await assert.rejects(runBackgroundOperation(args, scope), failure('authorization-unavailable', 503));
  decision = true;
  await assert.rejects(runBackgroundOperation(args, scope), failure('corrupt-session', 503));
  assert.deepEqual(accesses.map(access => access.tool.name), Array(3).fill('background_task'));
});

test('a suspended wait denies a newly forbidden producer without consuming its result', { timeout: 5_000 }, async t => {
  let read = true;
  const { scope, accesses, pair, handoff } = fixture(t, access => access.tool.name !== PRODUCER || read);
  const prepared = { report: 'R1' };
  const call = pair(prepared, ['reports']);
  const work = await handoff(call);
  const args = parseBackgroundArguments({ action: 'wait', taskIds: [call.callRef] }, scope.tasks.maxTasks());
  const blocked = assert.rejects(runBackgroundOperation(args, scope), failure('forbidden', 403));
  const system: Access = { action: 'read', tool: { name: 'background_task', arguments: args }, sources: ['reports'] };
  const producer = producerRead(call, prepared);
  assert.deepEqual(accesses.splice(0), [system, producer]);

  read = false;
  work.resolve('private report');
  await blocked;
  assert.deepEqual(accesses, [system, producer]);
  assert.deepEqual(scope.tasks.get(call.callRef)?.result, { state: 'available', value: 'private report' });
});

test('the batch-facing recheck sees a producer decision made unavailable by toModel', { timeout: 5_000 }, async t => {
  let read: boolean | null = true;
  const { scope, accesses, pair, handoff } = fixture(t, access => access.tool.name === PRODUCER ? read : true);
  const prepared = { report: 'R2' };
  const call = pair(prepared, ['reports']);
  const work = await handoff(call, value => { read = null; return `formatted ${value}`; });
  const args = parseBackgroundArguments({ action: 'wait', taskIds: [call.callRef] }, scope.tasks.maxTasks());
  const pending = runBackgroundOperation(args, scope);
  work.resolve('private report');
  const outcome = await pending;
  assert.deepEqual(outcome.originRefs, [call.callRef]);
  assert.deepEqual(outcome.sources, ['reports']);
  assert.match(outcome.format?.(outcome.value) ?? '', /formatted private report/);
  accesses.length = 0;

  assert.throws(() => authorizeBackgroundOperation(args, scope), failure('authorization-unavailable', 503));
  assert.deepEqual(accesses, [
    { action: 'read', tool: { name: 'background_task', arguments: args }, sources: ['reports'] },
    producerRead(call, prepared),
  ]);
  assert.deepEqual(scope.tasks.get(call.callRef)?.result, { state: 'available', value: 'private report' });
});

test('cancel needs producer read permission and requests stop only after its receipt is committed', { timeout: 5_000 }, async t => {
  let read = false;
  const { scope, pair, handoff } = fixture(t, access => access.tool.name !== PRODUCER || read);
  const call = pair({ report: 'R3' }, ['reports']);
  const work = await handoff(call);
  const taskId = call.callRef;
  const args = { action: 'cancel', taskId } as const;

  await assert.rejects(runBackgroundOperation(args, scope), failure('forbidden', 403));
  assert.equal(scope.tasks.get(taskId)?.status, 'running');

  read = true;
  const outcome = await runBackgroundOperation(args, scope);
  assert.deepEqual(outcome.value, { taskId, status: 'stopping' });
  assert.equal(scope.tasks.get(taskId)?.status, 'running');
  assert.ok(outcome.commit);
  outcome.commit();
  assert.equal(scope.tasks.get(taskId)?.status, 'stopping');
  assert.equal((await runBackgroundOperation(args, scope)).commit, undefined);
  assert.equal((await runBackgroundOperation({ action: 'status', taskId }, scope)).commit, undefined);

  work.resolve('late result');
  await work.promise;
  const repeated = await runBackgroundOperation(args, scope);
  assert.deepEqual(repeated.value, { taskId, status: 'cancelled' });
  assert.equal(scope.tasks.get(taskId)?.notified, false);
  assert.ok(repeated.commit);
  repeated.commit();
  assert.equal(scope.tasks.get(taskId)?.notified, true);
});

for (const action of ['status', 'cancel'] as const) {
  test(`${action} marks a terminal receipt as notified only on commit and preserves the staged result`, { timeout: 5_000 }, async t => {
    const { scope, pair, handoff } = fixture(t);
    const call = pair({ report: 'R4' }, ['reports']);
    const taskId = call.callRef;
    const work = await handoff(call);
    work.resolve('private report');
    await work.promise;

    const outcome = await runBackgroundOperation({ action, taskId }, scope);
    assert.deepEqual(outcome.value, { taskId, status: 'completed' });
    assert.equal(scope.tasks.get(taskId)?.notified, false);
    assert.ok(outcome.commit);
    outcome.commit();
    const view = scope.tasks.get(taskId);
    assert.equal(view?.notified, true);
    assert.deepEqual(view?.result, { state: 'available', value: 'private report' });
  });
}

test('a live deadline and reentrant stop take priority over the system decision', async t => {
  let deadlineAt: string | undefined;
  let stopInGate = false;
  const { scope, stop, accesses, pair } = fixture(t, () => {
    deadlineAt = new Date(0).toISOString();
    if (stopInGate) stop.abort();
    return null;
  });
  const liveScope: BackgroundOperationScope = { ...scope, get deadlineAt() { return deadlineAt; } };
  const call = pair({ preparedRef: '0'.repeat(64), bytes: 70_000 }, ['reports']);
  const args = { action: 'status', taskId: call.callRef } as const;

  await assert.rejects(runBackgroundOperation(args, liveScope), failure('deadline'));
  deadlineAt = undefined;
  stopInGate = true;
  await assert.rejects(runBackgroundOperation(args, liveScope), failure('cancelled'));
  assert.deepEqual(accesses.map(access => access.tool.name), ['background_task', 'background_task']);
});
