import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';
import { providerToolReceiptMessages } from '../src/core/context/messages.js';
import { CONVERSATION_KEY } from '../src/core/conversation/conversation.js';
import { BackgroundTasks } from '../src/core/tool/background.js';
import { BACKGROUND_TASK_TOOL } from '../src/core/tool/backgroundSpec.js';
import type { ToolAction } from '../src/core/tool/batch.js';
import { boundedText } from '../src/core/tool/projection.js';
import { assistantToolCallsMessage, toolReceiptMessage } from '../src/core/tool/records.js';
import type { CallRecord } from '../src/core/tool/records.js';
import {
  parseScheduleControlArguments, resolveScheduleTargets, runScheduledBackgroundOperation, SCHEDULE_CONTROL_TOOL, schedulingControlViews,
} from '../src/core/tool/schedulingControl.js';
import type { SchedulingControlScope, SchedulingControlView } from '../src/core/tool/schedulingControl.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { newRef } from '../src/util/ids.js';
import { isoAt, useClock } from '../src/util/time.js';

const START = Date.parse('2099-01-01T00:00:00.000Z');
const STAMP = isoAt(START);
const parse = parseScheduleControlArguments;
const typed = (code: string) => (error: unknown): boolean => error instanceof ServiceError && error.code === code;
const qualified = (view: SchedulingControlView) => {
  assert.ok(view.schedule);
  return { batch_ref: view.schedule.batchRef, call_id: view.schedule.callId };
};

function call(callId: string, extra: Partial<CallRecord> = {}): CallRecord & { schedule: NonNullable<CallRecord['schedule']> } {
  const schedule = extra.schedule ?? { batchRef: newRef(), callId };
  return {
    callRef: newRef(), name: 'report', turnId: 'turn', requestId: 'request', rawArguments: '{}',
    prepared: null, sources: ['reports'], status: 'running', dispatchStarted: false, ...extra, schedule,
  };
}

function harness(initial: readonly SchedulingControlView[]) {
  const views = new Map(initial.map(view => [view.callRef, view]));
  const events = new Set<() => void>();
  const boundaries = new Set<() => void>();
  const abort = new AbortController();
  const auth: { decide: (action: ToolAction) => boolean | null } = { decide: () => true };
  const decisions: ToolAction[] = [];
  const cancels: string[] = [];
  const parked = { started: 0, ended: 0 };
  let boundary = false;
  let answerActive = false;
  let deadline: string | undefined;
  const emit = () => { for (const wake of [...events]) wake(); };
  const scope: SchedulingControlScope = {
    signal: abort.signal,
    get deadlineAt() { return deadline; },
    views: () => [...views.values()],
    authorize: action => { decisions.push(action); return auth.decide(action); },
    subscribe: wake => { events.add(wake); return () => { events.delete(wake); }; },
    onBoundary: wake => { boundaries.add(wake); return () => { boundaries.delete(wake); }; },
    hasBoundary: () => boundary,
    canParkWait: () => !answerActive,
    beginWait: () => {
      assert.equal(answerActive, false, 'the answer must release its ownership before the wait parks');
      parked.started += 1;
      return () => { parked.ended += 1; };
    },
    cancel: ref => { cancels.push(ref); },
  };
  return {
    scope, views, events, emit, boundaries, abort, auth, decisions, cancels, parked,
    setAnswerActive(value: boolean) { answerActive = value; emit(); },
    deadlineWhen(value: string) { deadline = value; },
    message() { boundary = true; for (const wake of [...boundaries]) wake(); },
    update(ref: string, changes: Partial<SchedulingControlView>) {
      const view = views.get(ref);
      assert.ok(view);
      views.set(ref, { ...view, ...changes });
      emit();
    },
  };
}

function clock() {
  let time = START;
  const timers = new Map<() => void, number>();
  let armed = 0;
  const previous = useClock({
    now: () => isoAt(time),
    callLater(ms, wake) {
      armed += 1;
      timers.set(wake, time + ms);
      return { cancel() { timers.delete(wake); } };
    },
  });
  return {
    timers, get armed() { return armed; },
    advance(ms: number) {
      time += ms;
      for (const [wake, at] of [...timers]) {
        if (at <= time) { timers.delete(wake); wake(); }
      }
    },
    restore() { useClock(previous); },
  };
}

const run = (raw: unknown, scope: SchedulingControlScope) => runScheduledBackgroundOperation(parse(raw, scope), scope);

function declaration(index: number, ...calls: CallRecord[]) {
  const { requestId, turnId } = calls[0];
  return assistantToolCallsMessage(index, calls.map(c => ({ callRef: c.callRef, id: c.schedule?.callId ?? c.callRef, name: c.name, arguments: c.rawArguments })), STAMP, requestId, turnId);
}

function receipt(index: number, c: CallRecord) {
  return toolReceiptMessage(index, c.callRef, c.name, '{}', false, STAMP, c.requestId, c.turnId);
}

test('P2 parses normalized targets and queue filters with hard bounds while P1 keeps its schema', () => {
  const a = newRef();
  assert.equal(SCHEDULE_CONTROL_TOOL.system, BACKGROUND_TASK_TOOL.system);
  const props = SCHEDULE_CONTROL_TOOL.parameters.properties as Record<string, { description?: unknown }>;
  const p1Props = BACKGROUND_TASK_TOOL.parameters.properties as Record<string, { description?: unknown }>;
  assert.ok('queueId' in props);
  assert.ok(!('queue_id' in props) && !('force_serial' in props));
  assert.ok(!('queueId' in p1Props));
  for (const key of ['action', 'taskId', 'taskIds', 'mode', 'until', 'timeoutMs', 'queueId', 'cursor', 'limit']) {
    assert.equal(typeof props[key]?.description, 'string');
    assert.ok((props[key]?.description as string).length > 0);
  }
  assert.match(props.taskId.description as string, /never use taskId for wait/);
  assert.match(props.taskIds.description as string, /wait only/);
  const waitExample = SCHEDULE_CONTROL_TOOL.description.match(/\{"action":"wait","taskIds":\[\{[^}]+\}\][^}]*\}/);
  assert.ok(waitExample, 'SCHEDULE_CONTROL_TOOL.description must include a concrete wait JSON example with taskIds');
  assert.ok(waitExample[0].includes('"taskIds":[{'));
  assert.ok(waitExample[0].includes('"batch_ref"') && waitExample[0].includes('"call_id"'));
  const parsedExample = parse(JSON.parse(waitExample[0]));
  assert.equal(parsedExample.action, 'wait');
  assert.equal(parsedExample.targets[0]?.ref, 'qualified');
  assert.equal(p1Props.taskId?.description, 'One task id; the only target field of status, cancel and detach.');
  assert.equal(p1Props.taskIds?.description, 'One or more distinct task ids for wait, at most the session background capacity.');
  assert.notEqual(p1Props.taskId?.description, props.taskId.description);
  assert.notEqual(p1Props.taskIds?.description, props.taskIds.description);
  assert.deepEqual(parse({ action: 'list', queueId: 300 }, { concurrencyLimit: 300 }), { action: 'list', queueId: 300, limit: 20 });
  assert.deepEqual(parse({ action: 'wait', taskIds: ['raw', { batch_ref: 'batch', call_id: 'raw' }, { call_ref: a }] }), {
    action: 'wait', targets: [{ ref: 'raw', id: 'raw' }, { ref: 'qualified', batchRef: 'batch', callId: 'raw' }, { ref: 'call', callRef: a }],
    mode: 'all', until: 'terminal', timeoutMs: 30_000,
  });
  let waitErr: ServiceError | undefined;
  assert.throws(() => parse({ action: 'wait', taskId: 'x' }), error => {
    assert.ok(error instanceof ServiceError);
    waitErr = error;
    return true;
  });
  assert.ok(waitErr);
  assert.equal(waitErr.code, 'invalid-arguments');
  assert.equal(waitErr.status, 400);
  assert.equal(waitErr.details?.status, 'failed');
  assert.equal(typeof waitErr.details?.reason, 'string');
  assert.ok((waitErr.details?.reason as string).length > 0);
  const structuredReceipt = boundedText(JSON.stringify({
    error: { code: waitErr.code, message: waitErr.message, details: waitErr.details },
  }));
  const projected = providerToolReceiptMessages([
    { role: 'system', content: 'Frozen system instructions.' },
    { role: 'assistant', content: '', toolCalls: [{ id: 'call-1', name: 'background_task', arguments: '{"action":"wait","taskId":"x"}' }] },
    { role: 'tool', callId: 'call-1', content: structuredReceipt, isError: true },
  ]);
  assert.equal(projected[0]?.role, 'system');
  assert.equal(projected[0]?.content, 'Frozen system instructions.');
  assert.ok(!projected[0]?.content.includes('SDK tool receipt errors'));
  for (const value of [
    { action: 'status', taskId: { call_ref: a, call_id: 'mixed' } },
    { action: 'status' },
    { action: 'cancel', taskId: '' },
    { action: 'list', queue_id: 1 },
    { action: 'list', queueId: 301 },
    { action: 'list', cursor: 'not-a-uuid' },
    { action: 'list', limit: 51 },
    { action: 'wait', taskIds: '["a"]' },
    { action: 'wait', taskIds: ['a', 'a'] },
    { action: 'wait', taskIds: Array.from({ length: 33 }, (_, i) => `${i}`) },
    { action: 'wait', taskIds: ['a'], timeoutMs: 60_001 },
  ]) {
    assert.throws(() => parse(value, { concurrencyLimit: 300 }), error => (
      error instanceof ServiceError
      && error.code === 'invalid-arguments'
      && error.status === 400
      && error.details?.status === 'failed'
      && typeof error.details.reason === 'string'
      && error.details.reason.length > 0
    ));
  }
});

test('the declaration path excludes sibling paths, old ordinary calls, self and later calls', () => {
  const old = call('old', { turnId: 'old-turn' });
  const otherPath = call('other-path');
  const earlier = call('earlier');
  const control = call('control', { name: 'background_task' });
  const later = call('later');
  const records = new Map([old, otherPath, earlier, control, later].map(c => [`call:${c.callRef}`, c]));
  const path = [declaration(0, old), declaration(1, earlier, control, later)];
  const views = schedulingControlViews(records, path, 'turn', control.callRef);
  assert.deepEqual(views.map(view => view.callRef), [earlier.callRef]);
  for (const denied of [old, otherPath, control, later]) {
    assert.deepEqual(resolveScheduleTargets(parse({ action: 'status', taskId: { call_ref: denied.callRef } }), views), [{ kind: 'missing' }]);
  }
  assert.throws(() => schedulingControlViews(records, path, 'turn', newRef()), typed('corrupt-session'));
});

test('a revoked or completed alias stays ambiguous and reveals currently authorized alternatives only', async () => {
  const prior = call('dup', { name: 'private_report', status: 'succeeded' });
  const current = call('dup');
  const h = harness([prior, current]);
  h.auth.decide = action => action.tool.name !== prior.name;
  const raw = await run({ action: 'status', taskId: 'dup' }, h.scope);
  assert.deepEqual(raw.value, { status: 'ambiguous', alternatives: [qualified(current)] });
  assert.deepEqual(raw.scheduleOriginRefs, [current.callRef]);
  await assert.rejects(run({ action: 'status', taskId: qualified(prior) }, h.scope), typed('forbidden'));
  const selected = await run({ action: 'status', taskId: qualified(current) }, h.scope);
  assert.deepEqual(selected.scheduleOriginRefs, [current.callRef]);
  const selectedByRef = await run({ action: 'status', taskId: { call_ref: current.callRef } }, h.scope);
  assert.deepEqual(selectedByRef.value, selected.value);
});

test('queued cancel uses the original read and control execute decisions and only takes effect after receipt', async () => {
  const producer = call('queued', { schedule: { batchRef: newRef(), callId: 'queued', queueId: 3, ack: 'queued' } });
  const h = harness([producer]);
  const action = { action: 'cancel', taskId: 'queued' };
  const result = await run(action, h.scope);
  assert.deepEqual(result.value, { taskId: qualified(producer), tool: 'report', status: 'not-executed', queue_id: 3 });
  assert.deepEqual(result.scheduleOriginRefs, [producer.callRef]);
  assert.deepEqual(h.decisions, [
    { action: 'execute', tool: { name: 'background_task', arguments: parse(action) }, sources: ['reports'] },
    { action: 'read', tool: { name: 'report', arguments: null }, sources: ['reports'] },
  ]);
  assert.deepEqual(h.cancels, []);
  h.auth.decide = action => action.tool.name === 'background_task' ? true : null;
  assert.throws(result.recheck, typed('authorization-unavailable'));
  assert.deepEqual(h.cancels, []);
  h.auth.decide = () => true;
  result.recheck();
  result.commit?.();
  assert.deepEqual(h.cancels, [producer.callRef]);
  h.update(producer.callRef, { dispatchStarted: true, prepared: { key: 'actual' } });
  assert.throws(result.recheck, typed('result-unknown'), 'a queued cancellation receipt cannot be adopted after dispatch');
  const nowRunning = await run({ action: 'status', taskId: 'queued' }, h.scope);
  assert.equal((nowRunning.value as { status: string }).status, 'running');
  assert.deepEqual(h.decisions.at(-1)?.tool.arguments, { key: 'actual' });
  await assert.rejects(run({ action: 'detach', taskId: 'queued' }, h.scope), typed('background-detach-not-allowed'));
});

test('list cursor fixes queue membership, hides denied tails and rechecks visible origins before adoption', async () => {
  const make = (id: string, queueId?: number) => call(id, { schedule: { batchRef: newRef(), callId: id, queueId } });
  const first = make('first', 1);
  const second = make('second', 1);
  const unassigned = make('unassigned');
  const hidden = { ...make('hidden', 1), name: 'secret' };
  const h = harness([first, second, unassigned, hidden]);
  h.auth.decide = ({ tool }) => tool.name !== 'secret';
  const page = await run({ action: 'list', queueId: 1, limit: 1 }, h.scope);
  const { items, nextCursor } = page.value as { items: { taskId: unknown }[]; nextCursor: string };
  assert.deepEqual(items.map(item => item.taskId), [qualified(first)]);
  assert.ok(nextCursor);
  await assert.rejects(run({ action: 'list', queueId: 1, cursor: nextCursor }, h.scope), typed('invalid-arguments'));
  page.recheck();
  page.commit?.();
  h.update(unassigned.callRef, { schedule: { ...unassigned.schedule, queueId: 1 } });
  h.update(second.callRef, { status: 'succeeded', dispatchStarted: true, prepared: { now: 'new input' }, schedule: { ...second.schedule, queueId: 2 } });
  h.auth.decide = () => true;
  const appended = make('appended', 1);
  h.views.set(appended.callRef, appended);
  const last = await run({ action: 'list', queueId: 1, cursor: nextCursor }, h.scope);
  assert.deepEqual(last.value, { items: [{ taskId: qualified(second), tool: 'report', status: 'queued', queue_id: 1 }] });
  assert.deepEqual(last.scheduleOriginRefs, [second.callRef]);
  h.auth.decide = ({ tool }) => tool.name === 'background_task';
  assert.throws(last.recheck, typed('forbidden'));
  await assert.rejects(run({ action: 'list', queueId: 2, cursor: nextCursor }, h.scope), typed('invalid-arguments'));
});

test('queued waits pin the producer ref, park without polling and return their exact normal projection', async t => {
  const time = clock();
  t.after(() => time.restore());
  const first = call('same-id');
  const h = harness([first]);
  const waiting = run({ action: 'wait', taskIds: ['same-id'], timeoutMs: 1000 }, h.scope);
  assert.deepEqual(h.parked, { started: 1, ended: 0 });
  assert.equal(time.timers.size, 1);
  const reads = h.decisions.length;
  time.advance(200);
  await Promise.resolve();
  assert.equal(h.decisions.length, reads);
  const duplicate = call('same-id');
  h.views.set(duplicate.callRef, duplicate);
  const content = `preview\nread_artifact({"artifactRef":"p1.${'d'.repeat(64)}","offset":7,"limit":8192})`;
  h.update(first.callRef, { status: 'succeeded', dispatchStarted: true, prepared: { actual: true }, schedule: { ...first.schedule, content } });
  const result = await waiting;
  assert.deepEqual(result.scheduleOriginRefs, [first.callRef]);
  assert.equal(result.deliveredRef, first.callRef);
  assert.deepEqual(result.value, {
    reason: 'terminal', items: [{ taskId: qualified(first), tool: 'report', status: 'succeeded' }],
    result: { call_ref: first.callRef, content },
  });
  assert.equal(h.events.size, 0);
  assert.equal(time.timers.size, 0);
  assert.equal(time.armed, 1);
  assert.equal(getEventListeners(h.abort.signal, 'abort').length, 0);
  assert.deepEqual(h.parked, { started: 1, ended: 1 });
});

test('an in-flight answer delays parking while task completion and the original timeout still release the wait', async t => {
  const time = clock();
  t.after(() => time.restore());
  const task = call('task');
  const args = { action: 'wait', taskIds: ['task'], timeoutMs: 100 };
  const terminal = harness([task]);
  terminal.setAnswerActive(true);
  const ready = run(args, terminal.scope);
  terminal.update(task.callRef, { status: 'succeeded', dispatchStarted: true });
  assert.equal(((await ready).value as { reason: string }).reason, 'terminal');
  assert.deepEqual(terminal.parked, { started: 0, ended: 0 });

  const timeout = harness([task]);
  timeout.setAnswerActive(true);
  const expiring = run(args, timeout.scope);
  time.advance(80);
  timeout.setAnswerActive(false);
  await Promise.resolve();
  assert.deepEqual(timeout.parked, { started: 1, ended: 0 });
  time.advance(20);
  assert.equal(((await expiring).value as { reason: string }).reason, 'timeout');
  assert.deepEqual(timeout.parked, { started: 1, ended: 1 });

  const cancel = harness([task]);
  cancel.setAnswerActive(true);
  const stopping = run(args, cancel.scope);
  cancel.abort.abort();
  await assert.rejects(stopping, typed('cancelled'));
  assert.deepEqual(cancel.parked, { started: 0, ended: 0 });
  assert.equal(cancel.events.size + cancel.boundaries.size, 0);
  assert.equal(time.timers.size, 0);
});

test('a reentrant wake that changes the target while checking does not acquire the parking lease', async () => {
  const task = call('task');
  const h = harness([task]);
  let reads = 0;
  h.auth.decide = ({ tool }) => {
    if (tool.name === task.name && ++reads === 2) {
      h.setAnswerActive(false);
      h.update(task.callRef, { status: 'succeeded', dispatchStarted: true });
    }
    return true;
  };
  h.setAnswerActive(true);
  const result = await run({ action: 'wait', taskIds: ['task'], timeoutMs: 100 }, h.scope);
  assert.equal((result.value as { reason: string }).reason, 'terminal');
  assert.deepEqual(h.parked, { started: 0, ended: 0 });
  assert.equal(h.events.size + h.boundaries.size, 0);
});

test('long provider IDs use the shared explicit locator, and an oversized wait envelope leaves the projection pending', async () => {
  const producer = call('x'.repeat(1024), { status: 'succeeded', dispatchStarted: true });
  const h = harness([{ ...producer, schedule: { ...producer.schedule, content: 'z'.repeat(8192) } }]);
  const ref = { call_ref: producer.callRef };
  const listed = await run({ action: 'list' }, h.scope);
  assert.deepEqual(listed.value, { items: [{ taskId: ref, tool: 'report', status: 'succeeded' }] });
  const result = await run({ action: 'wait', taskIds: [ref] }, h.scope);
  assert.deepEqual(result.value, { reason: 'terminal', items: [{ taskId: ref, tool: 'report', status: 'succeeded' }] });
  assert.equal(result.deliveredRef, undefined);
  assert.deepEqual(result.scheduleOriginRefs, [producer.callRef]);
});

test('all and any distinguish progress, terminal, an unpassable barrier and normal timeout', async t => {
  const time = clock();
  t.after(() => time.restore());
  const first = call('ahead');
  const second = call('behind');
  const h = harness([first, { ...second, barrier: true }]);
  const all = await run({ action: 'wait', taskIds: ['ahead', 'behind'] }, h.scope);
  assert.equal((all.value as { reason: string }).reason, 'barrier');
  assert.deepEqual(h.parked, { started: 0, ended: 0 });
  const any = run({ action: 'wait', taskIds: ['ahead', 'behind'], mode: 'any', until: 'progress' }, h.scope);
  h.update(first.callRef, { progress: 'started' });
  assert.equal(((await any).value as { reason: string }).reason, 'progress');
  const timed = run({ action: 'wait', taskIds: ['ahead'], timeoutMs: 100 }, h.scope);
  time.advance(100);
  assert.equal(((await timed).value as { reason: string }).reason, 'timeout');
  assert.deepEqual(h.cancels, []);
  h.update(first.callRef, { status: 'succeeded' });
  const settled = await run({ action: 'wait', taskIds: ['ahead', 'behind'], mode: 'any' }, h.scope);
  assert.equal((settled.value as { reason: string }).reason, 'terminal');
  assert.equal(settled.deliveredRef, undefined);
  assert.equal((settled.value as { result?: unknown }).result, undefined);
});

test('wait reauthorizes after wake and handles message, deadline and stop with no leaked registrations', async t => {
  const time = clock();
  t.after(() => time.restore());
  const target = call('task');
  const wait = { action: 'wait', taskIds: ['task'] };
  const revoked = harness([target]);
  const recovering = run(wait, revoked.scope);
  revoked.auth.decide = ({ tool }) => tool.name === 'background_task';
  revoked.emit();
  await assert.rejects(recovering, typed('forbidden'));
  assert.deepEqual(revoked.parked, { started: 1, ended: 1 });
  const messaged = harness([target]);
  const waiting = run(wait, messaged.scope);
  messaged.message();
  assert.equal(((await waiting).value as { reason: string }).reason, 'message');
  const deadline = harness([target]);
  deadline.deadlineWhen(isoAt(START + 50));
  const expiring = run(wait, deadline.scope);
  time.advance(50);
  await assert.rejects(expiring, typed('deadline'));
  const stopped = harness([target]);
  stopped.deadlineWhen(isoAt(START + 100));
  const stopping = run(wait, stopped.scope);
  time.advance(50);
  stopped.abort.abort();
  await assert.rejects(stopping, typed('cancelled'));
  for (const h of [revoked, messaged, deadline, stopped]) {
    assert.equal(h.events.size + h.boundaries.size + getEventListeners(h.abort.signal, 'abort').length, 0);
  }
  assert.equal(time.timers.size, 0);
});

test('a detached service uses its P1 path, authorization, result and commit in a later turn', async t => {
  const time = clock();
  t.after(() => time.restore());
  const owner = new AbortController();
  const manager = new BackgroundTasks(2);
  const original = call('service', { turnId: 'original', requestId: 'input-1', prepared: { port: 8080 }, status: 'backgrounded', dispatchStarted: true });
  const detached = call('detach', {
    name: 'background_task', turnId: original.turnId, requestId: original.requestId,
    status: 'succeeded', prepared: { action: 'detach', taskId: original.callRef }, backgroundOriginRefs: [original.callRef],
  });
  const work = Promise.withResolvers<string>();
  const live = manager.start({
    taskId: original.callRef, branchId: 'branch', conversationKey: CONVERSATION_KEY,
    turnId: original.turnId, requestId: original.requestId, toolName: original.name, allowDetach: true,
  }, { foregroundTimeoutMs: 1, maxLifetimeMs: 1000 }, owner.signal, () => work.promise);
  assert.ok(live);
  time.advance(1);
  assert.deepEqual(await live.foreground, { kind: 'handoff' });
  assert.equal(live.publish(), true);
  manager.detach(original.callRef);
  const records = new Map<string, unknown>([
    [`call:${original.callRef}`, original], [`call:${detached.callRef}`, detached],
    ['input:input-1', { requestId: original.requestId, turnId: original.turnId, branchId: 'branch' }],
  ]);
  const control = call('control', { name: 'background_task' });
  const messages = [declaration(0, original), receipt(1, original), declaration(2, detached), receipt(3, detached), declaration(4, control)];
  const h = harness(schedulingControlViews(records, messages, 'turn', control.callRef));
  const background = {
    tasks: manager, records, messages: () => messages, branchId: 'branch', turnId: 'turn', conversationKey: CONVERSATION_KEY,
    allowDetach: true, artifactsDir: '', signal: h.abort.signal, authorize: h.scope.authorize,
  };
  const scope = { ...h.scope, background };
  const lookup = { action: 'status', taskId: qualified(original) };
  const status = await run(lookup, scope);
  assert.equal(status.delegated, 'background');
  assert.deepEqual(status.backgroundPrepared, { action: 'status', taskId: original.callRef });
  assert.deepEqual(status.originRefs, [original.callRef]);
  assert.equal(status.scheduleOriginRefs, undefined);
  await assert.rejects(run(lookup, { ...scope, background: { ...background, branchId: 'fork' } }), typed('background-task-not-found'));
  await assert.rejects(run({ action: 'status', taskId: original.callRef }, scope), typed('background-task-not-found'));
  await assert.rejects(run({ action: 'status', taskId: 'service' }, scope), typed('background-task-not-found'));
  h.setAnswerActive(true);
  const waiting = run({ action: 'wait', taskIds: [qualified(original)] }, scope);
  assert.deepEqual(h.parked, { started: 0, ended: 0 });
  work.resolve('stopped normally');
  const result = await waiting;
  assert.deepEqual((result.value as { result: unknown }).result, { state: 'available', value: 'stopped normally' });
  assert.deepEqual(h.parked, { started: 0, ended: 0 });
  h.setAnswerActive(false);
  assert.equal(manager.get(original.callRef)?.result?.state, 'available');
  result.recheck();
  result.commit?.();
  assert.equal(manager.get(original.callRef)?.result?.state, 'consumed');
  const ordinary = call('ordinary', { status: 'succeeded' });
  h.views.set(ordinary.callRef, ordinary);
  const mixed = await run({ action: 'wait', taskIds: ['ordinary', qualified(original)] }, scope);
  assert.deepEqual(mixed.scheduleOriginRefs, [ordinary.callRef, original.callRef]);
  assert.deepEqual((mixed.value as { items: { status: string }[] }).items.map(item => item.status), ['succeeded', 'completed']);
  assert.equal(mixed.originRefs, undefined);
});

test('a mixed ordinary and service wait observes service readiness as running and wakes upon real exit', async t => {
  const time = clock();
  t.after(() => time.restore());
  const ordinary = call('ordinary');
  const starting = call('service');
  const control = call('control', { name: 'background_task' });
  const records = new Map<string, unknown>([[`call:${starting.callRef}`, starting]]);
  const h = harness([ordinary, starting]);
  const manager = new BackgroundTasks(2);
  const work = Promise.withResolvers<void>();
  let ready: ((value: unknown) => void) | undefined;
  const live = manager.start({
    taskId: starting.callRef, branchId: 'branch', conversationKey: CONVERSATION_KEY,
    turnId: starting.turnId, requestId: starting.requestId, toolName: starting.name, allowDetach: true,
  }, { kind: 'service', foregroundTimeoutMs: 10, maxLifetimeMs: 1000 }, new AbortController().signal, context => {
    ready = context.ready;
    return work.promise;
  });
  assert.ok(live && ready);
  const messages = [declaration(0, ordinary, starting, control)];
  const scope = { ...h.scope, background: {
    tasks: manager, records, messages: () => messages, branchId: 'branch', turnId: 'turn', conversationKey: CONVERSATION_KEY,
    allowDetach: true, artifactsDir: '', signal: h.abort.signal, authorize: h.scope.authorize,
  } };
  const waiting = run({ action: 'wait', taskIds: ['ordinary', 'service'], timeoutMs: 500 }, scope);
  const completed = waiting.then(() => true);
  h.update(ordinary.callRef, { status: 'succeeded', dispatchStarted: true });
  ready({ url: 'http://127.0.0.1:8080' });
  assert.equal((await live.foreground).kind, 'ready');
  const handoff = { ...starting, prepared: { port: 8080 }, status: 'backgrounded', dispatchStarted: true } as const;
  records.set(`call:${starting.callRef}`, handoff);
  assert.equal(live.publish(), true);
  h.update(starting.callRef, handoff);
  assert.equal(await Promise.race([completed, Promise.resolve(false)]), false);
  assert.equal(manager.get(starting.callRef)?.status, 'running');
  assert.deepEqual(h.parked, { started: 1, ended: 0 });
  work.resolve();
  const result = await waiting;
  assert.deepEqual(result.scheduleOriginRefs, [ordinary.callRef, starting.callRef]);
  assert.equal(result.deliveredRef, undefined);
  assert.deepEqual(result.value, {
    reason: 'terminal', items: [
      { taskId: qualified(ordinary), tool: 'report', status: 'succeeded' },
      { taskId: qualified(starting), tool: 'report', status: 'completed' },
    ],
  });
  assert.deepEqual(h.parked, { started: 1, ended: 1 });
  assert.equal(h.events.size, 0);
  assert.equal(time.timers.size, 1, 'only the manager retains its service metadata TTL');
  result.recheck();
  await manager.close(0);
  assert.equal(time.timers.size, 0);
});
