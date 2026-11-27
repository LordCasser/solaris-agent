/** Background control through the real ToolBatch, task manager, and fsynced Journal. */
import assert from 'node:assert/strict';
import { copyFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { checkPairing, CONVERSATION_KEY, loadMessages } from '../src/core/conversation/conversation.js';
import { stageRunningClosures } from '../src/core/conversation/delegation/receipts.js';
import type { TurnOutcome } from '../src/core/conversation/turn.js';
import { BackgroundTasks } from '../src/core/tool/background.js';
import { BACKGROUND_TASK_TOOL } from '../src/core/tool/backgroundSpec.js';
import { runToolBatch, type ToolChain } from '../src/core/tool/batch.js';
import { producerRef } from '../src/core/tool/evidence.js';
import { backgroundOrigins } from '../src/core/tool/backgroundMaterial.js';
import { parseCall } from '../src/core/tool/records.js';
import { defineTool } from '../src/definitions/tool.js';
import { Journal, MAX_RECORD_BYTES, type Change } from '../src/storage/journal.js';
import { isJsonObject } from '../src/util/json.js';
import { isoAt, useClock } from '../src/util/time.js';

const CONTROL = BACKGROUND_TASK_TOOL.name;
const START = Date.parse('2099-01-01T00:00:00.000Z');
const TURN = { requestId: 'input', turnId: 'turn' };
const call = (id: string, name: string, args: unknown) => ({ id, name, arguments: JSON.stringify(args) });
const tick = () => new Promise<void>(resolve => setImmediate(resolve));

function harness(t: TestContext, limit = 1, toModel?: (value: unknown) => string) {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-background-batch-'));
  const journal = new Journal(join(dir, 'live.jsonl'));
  const branchId = 'branch';
  const sessionId = 'background-session';
  journal.append([
    { id: 'session', value: { sessionId, toolSources: { work: ['source:original'], side: [] } } },
    { id: 'input:input', value: { ...TURN, branchId } },
  ]);
  const messages = () => loadMessages(journal.records);
  let milliseconds = START;
  const timers = new Map<() => void, number>();
  const previous = useClock({
    now: () => isoAt(milliseconds),
    callLater: (delay, run) => {
      const callback = () => run();
      timers.set(callback, milliseconds + delay);
      return { cancel: () => { timers.delete(callback); } };
    },
  });
  function advance(delay: number): void {
    milliseconds += delay;
    for (const [callback, at] of [...timers]) {
      if (at <= milliseconds && timers.delete(callback)) callback();
    }
  }

  const tasks = new BackgroundTasks(4);
  const abort = new AbortController();
  const work = Promise.withResolvers<unknown>();
  const started = Promise.withResolvers<void>();
  const order: unknown[] = [];
  const settlements: TurnOutcome[] = [];
  const hooks: {
    decision: ToolChain['authorize'];
    commit: (changes: readonly Change[]) => void;
    deadlineAt?: string;
  } = {
    decision: () => true,
    commit: changes => { journal.append(changes); },
  };
  const origin = defineTool({ name: 'work', description: 'Work.', parameters: { type: 'object' }, toModel,
    sources: ['source:original'], background: { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000, allowDetach: true },
    execute: () => { started.resolve(); return work.promise; } });
  const side = defineTool({ name: 'side', description: 'Record order.', parameters: { type: 'object' },
    execute: args => { order.push(args); return args; } });
  const definitions = new Map([origin, side, BACKGROUND_TASK_TOOL].map(tool => [tool.name, tool]));
  const chain: ToolChain = {
    ...TURN, definitions, registry: definitions, maxConcurrentTools: limit, artifactsDir: join(dir, 'artifacts'),
    background: { tasks, branchId, conversationKey: CONVERSATION_KEY, allowDetach: true },
    get deadlineAt() { return hooks.deadlineAt; },
    records: journal.records, messages, artifactMessages: messages, trackTool: () => () => {},
    authorize: action => hooks.decision(action), commit: changes => hooks.commit(changes),
    settle: outcome => { settlements.push(outcome); },
  };
  const run = (calls: ReturnType<typeof call>[], used = 0) => runToolBatch(chain, abort.signal, calls, used);
  function record(id: string, records = journal.records) {
    const entry = loadMessages(records).flatMap(message => message.toolCalls ?? []).find(entry => entry.id === id);
    assert.ok(entry, id);
    return parseCall(entry.callRef, records.get(`call:${entry.callRef}`));
  }
  function receipt(ref: string) {
    const found = messages().filter(message => message.role === 'tool' && message.callRef === ref);
    assert.equal(found.length, 1);
    return found[0];
  }
  async function handoff(): Promise<string> {
    const initial = run([call('handoff', 'work', { query: 'frozen' })]);
    await started.promise;
    advance(100);
    assert.deepEqual(await initial, { done: false, used: 1 });
    const original = record('handoff');
    assert.equal(original.status, 'backgrounded');
    assert.equal(receipt(original.callRef).isError, false);
    assert.equal(tasks.get(original.callRef)?.status, 'running');
    return original.callRef;
  }
  t.after(async () => {
    abort.abort();
    work.resolve(null);
    try { await tasks.close(); } finally {
      useClock(previous);
      journal.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
  return { abort, journal, sessionId, messages, tasks, work, order, settlements, hooks, run, record, receipt, handoff, dir };
}

for (const limit of [1, 3]) {
  test(`wait is a serial barrier at concurrency ${limit} and claims only after its receipt`, async t => {
    const raw = { secret: 'raw-private-text' };
    const display = 'visible-'.repeat(1500);
    const h = harness(t, limit, input => { assert.deepEqual(input, raw); return display; });
    const target = await h.handoff();
    let done = false;
    const batch = h.run([
      call('before', 'side', { label: 'before' }), call('wait', CONTROL, { action: 'wait', taskIds: [target] }),
      call('after', 'side', { label: 'after' }),
    ], 1).then(value => { done = true; return value; });
    await tick();
    assert.equal(done, false);
    const waiting = h.record('wait');
    assert.deepEqual(waiting.prepared, { action: 'wait', taskIds: [target], mode: 'all', until: 'terminal', timeoutMs: 30_000 });
    assert.equal(waiting.status, 'running');
    assert.equal(waiting.dispatchStarted, limit > 1 ? true : undefined);
    assert.equal(h.record('before').status, 'succeeded');
    assert.equal(h.record('after').dispatchStarted, false);
    assert.deepEqual(h.order, [{ label: 'before' }]);

    // Reopen the actual journal at the suspension point and use its normal closure constructor.
    const recoveryPath = join(h.dir, 'recovery.jsonl');
    copyFileSync(h.journal.path, recoveryPath);
    const cold = new Journal(recoveryPath);
    try {
      const messages = loadMessages(cold.records);
      const changes: Change[] = [];
      stageRunningClosures(changes, messages, cold.records, TURN, messages.length, 'result-unknown');
      cold.append(changes);
      assert.equal(h.record('wait', cold.records).status, 'failed');
      assert.deepEqual(h.record('wait', cold.records).error, { code: 'result-unknown' });
      assert.equal(h.record('after', cold.records).status, 'not-executed');
      checkPairing(loadMessages(cold.records));
    } finally { cold.close(); }

    let observedAppend = false;
    h.hooks.commit = changes => {
      const success = changes.some(change => change.id === `call:${waiting.callRef}` && isJsonObject(change.value) && change.value.status === 'succeeded');
      h.journal.append(changes);
      if (success) {
        observedAppend = true;
        assert.equal(h.tasks.get(target)?.result?.state, 'available');
        assert.equal(h.receipt(waiting.callRef).isError, false);
      }
    };
    h.work.resolve(raw);
    assert.deepEqual(await batch, { done: false, used: 4 });
    assert.equal(observedAppend, true);
    assert.equal(h.tasks.get(target)?.result?.state, 'consumed');
    assert.deepEqual(h.order, [{ label: 'before' }, { label: 'after' }]);
    const claimed = h.record('wait');
    assert.deepEqual(claimed.backgroundOriginRefs, [target]);
    assert.deepEqual(claimed.sources, ['source:original']);
    assert.deepEqual(backgroundOrigins(h.journal.records, h.messages(), claimed).map(origin => origin.callRef), [target]);
    assert.deepEqual(claimed.evidence, { value: { reason: 'terminal', items: [{ taskId: target, status: 'completed' }], result: { state: 'available', value: raw } } });
    assert.equal(claimed.continuation?.p1, producerRef(h.sessionId, claimed.callRef, 'projection'));
    const text = h.receipt(claimed.callRef).content;
    assert.ok(text.includes('visible-visible-'));
    assert.ok(!text.includes(raw.secret));
    assert.ok(text.includes(claimed.continuation!.p1));
    assert.ok(Buffer.byteLength(text) <= 8192);
    checkPairing(h.messages());
  });
}

for (const revokeAt of ['microtask', 'formatter'] as const) {
  test(`wait rechecks producer read permission at ${revokeAt}`, async t => {
    let permission: boolean | null = true;
    let formats = 0;
    const h = harness(t, 1, () => {
      formats += 1;
      permission = null;
      throw new Error('raw-secret-must-not-escape');
    });
    const target = await h.handoff();
    h.work.resolve('raw-secret-must-not-escape');
    await tick();
    let reads = 0;
    h.hooks.decision = action => {
      if (action.action !== 'read' || action.tool.name !== 'work') return true;
      assert.deepEqual(action.tool.arguments, { query: 'frozen' });
      assert.deepEqual(action.sources, ['source:original']);
      if (revokeAt === 'microtask' && ++reads === 1) queueMicrotask(() => { permission = false; });
      return permission;
    };
    const result = await h.run([call('wait', CONTROL, { action: 'wait', taskIds: [target] }), call('later', 'side', {})], 1);
    const claimed = h.record('wait');
    const blocked = revokeAt === 'formatter';
    assert.deepEqual(result, { done: blocked, used: 3 });
    assert.equal(formats, blocked ? 1 : 0);
    assert.equal(claimed.status, 'failed');
    assert.equal(claimed.error?.code, blocked ? 'authorization-unavailable' : 'forbidden');
    assert.equal(claimed.evidence, undefined);
    assert.equal(claimed.backgroundOriginRefs, undefined);
    assert.ok(!h.receipt(claimed.callRef).content.includes('raw-secret'));
    assert.equal(h.tasks.get(target)?.result?.state, 'available');
    assert.equal(h.tasks.get(target)?.notified, false);
    assert.equal(h.record('later').status, blocked ? 'not-executed' : 'succeeded');
    assert.deepEqual(h.settlements, blocked ? [{ status: 'blocked', code: 'authorization-unavailable' }] : []);
    checkPairing(h.messages());
  });
}

for (const stop of ['deadline', 'cancelled'] as const) {
  test(`${stop} during the formatter prevents a successful claim`, async t => {
    const h = harness(t, 1, () => {
      h.hooks.deadlineAt = isoAt(START);
      if (stop === 'cancelled') h.abort.abort();
      return 'late formatted text';
    });
    const target = await h.handoff();
    h.work.resolve('raw result');
    await tick();
    assert.deepEqual(await h.run([
      call('wait', CONTROL, { action: 'wait', taskIds: [target] }), call('later', 'side', {}),
    ], 1), { done: true, used: 3 });
    const wait = h.record('wait');
    assert.equal(wait.status, 'failed');
    assert.equal(wait.error?.code, stop === 'deadline' ? 'deadline' : 'result-unknown');
    assert.equal(wait.evidence, undefined);
    assert.equal(wait.backgroundOriginRefs, undefined);
    assert.equal(h.receipt(wait.callRef).isError, true);
    assert.equal(h.record('later').status, 'not-executed');
    assert.deepEqual(h.settlements, stop === 'deadline' ? [{ status: 'failed', code: 'deadline' }] : []);
    checkPairing(h.messages());
  });
}

for (const write of ['accept', 'skip', 'reject'] as const) {
  test(`detach applies only when the Journal ${write}s its success pair`, async t => {
    const h = harness(t);
    const target = await h.handoff();
    h.hooks.commit = changes => {
      if (changes.some(change => isJsonObject(change.value) && change.value.name === CONTROL && change.value.status === 'succeeded')) {
        assert.equal(h.tasks.get(target)?.retention, 'turn');
        if (write === 'skip') return;
        if (write === 'reject') {
          h.journal.append([...changes, { id: 'oversized', value: 'x'.repeat(MAX_RECORD_BYTES) }]);
          assert.fail('oversized success must be rejected');
        }
      }
      h.journal.append(changes);
      assert.equal(h.tasks.get(target)?.retention, 'turn');
    };
    const detached = h.run([call('detach', CONTROL, { action: 'detach', taskId: target })], 1);
    if (write === 'reject') await assert.rejects(detached, { code: 'record-too-large' });
    else await detached;
    assert.equal(h.record('detach').status, write === 'accept' ? 'succeeded' : 'failed');
    assert.equal(h.tasks.get(target)?.retention, write === 'accept' ? 'session' : 'turn');
    assert.equal(h.receipt(h.record('detach').callRef).isError, write !== 'accept');
    checkPairing(h.messages());
  });
}

test('detach closes with an error when final authorization cancels the task reentrantly', async t => {
  const h = harness(t, 3);
  const target = await h.handoff();
  let producerReads = 0;
  h.hooks.decision = action => {
    if (action.action === 'read' && action.tool.name === 'work' && ++producerReads === 2) h.tasks.cancel(target);
    return true;
  };
  await h.run([call('detach', CONTROL, { action: 'detach', taskId: target })], 1);
  const detached = h.record('detach');
  assert.equal(producerReads, 2);
  assert.equal(h.tasks.get(target)?.status, 'stopping');
  assert.equal(h.tasks.get(target)?.retention, 'turn');
  assert.equal(detached.error?.code, 'background-task-not-running');
  assert.equal(detached.backgroundOriginRefs, undefined);
  assert.equal(detached.evidence, undefined);
  assert.equal(h.receipt(detached.callRef).isError, true);
  checkPairing(h.messages());
});
