import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test, { type TestContext } from 'node:test';
import { setImmediate as nextEvent } from 'node:timers/promises';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import type { ToolSchedulingMode } from '../src/definitions/interactiveChannel.js';
import { providerRequest, type FrozenRequest } from '../src/core/model/request.js';
import { schedulingMessages } from '../src/core/model/scheduleProjection.js';
import { assistantToolCallsMessage, parseCall, toolReceiptMessage, type CallRecord, type CallSchedule } from '../src/core/tool/records.js';
import {
  isAdoptableSchedulingReply, nextScheduleTerminalOrder, scheduleBarrierAt, scheduleDeliveredAt, scheduleViewsAt, SchedulingTurn,
} from '../src/core/tool/schedulingTurn.js';
import type { ScheduledCall } from '../src/core/tool/turnScheduler.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { useClock, type Clock } from '../src/util/time.js';

const TURN = 'turn';
const INPUT = 'input';
const AT = '2026-01-01T00:00:00.000Z';

class ManualClock implements Clock {
  private at = Date.parse(AT);
  readonly timers = new Set<{ at: number; fire: () => void }>();

  now(): string { return new Date(this.at).toISOString(); }

  callLater(ms: number, fire: () => void) {
    const timer = { at: this.at + ms, fire };
    this.timers.add(timer);
    return { cancel: () => { this.timers.delete(timer); } };
  }

  advance(ms: number, fire = true): void {
    this.at += ms;
    if (!fire) return;
    for (const timer of [...this.timers]) {
      if (timer.at <= this.at && this.timers.delete(timer)) timer.fire();
    }
  }
}

function setup(t: TestContext, limit = 2, mode: ToolSchedulingMode = 'control') {
  const clock = new ManualClock();
  const previous = useClock(clock);
  const records = new Map<string, unknown>();
  const decisions = new Map<string, boolean | null>();
  const boundary = { eligible: false, deadlineAt: undefined as string | undefined };
  const listeners = new Set<() => void>();
  const commits: string[] = [];
  const starts: string[] = [];
  const turn = new SchedulingTurn(limit, ['serial'], {
    turnId: TURN, records,
    read: call => decisions.has(call.callRef) ? decisions.get(call.callRef)! : true,
    commit: changes => {
      for (const { id, value } of changes) {
        commits.push(id);
        records.set(id, structuredClone(value));
      }
    },
    get deadlineAt() { return boundary.deadlineAt; },
    onBoundary: wake => {
      listeners.add(wake);
      return () => { listeners.delete(wake); };
    },
    hasBoundary: () => boundary.eligible,
  }, mode);
  const controller = new AbortController();
  t.after(() => { turn.stop(); useClock(previous); });

  function declare(callRef: string, schedule: Partial<CallSchedule> = {}, name = 'work', turnId = TURN): void {
    const record: CallRecord = {
      callRef, name, rawArguments: '{}', prepared: {}, turnId, requestId: INPUT,
      status: 'running', dispatchStarted: false, schedule: { batchRef: 'declaring-answer', callId: callRef, ...schedule },
    };
    records.set(`call:${callRef}`, record);
  }

  function update(callRef: string, change: (call: CallRecord, schedule: CallSchedule) => CallRecord): void {
    const call = parseCall(callRef, records.get(`call:${callRef}`));
    assert.ok(call.schedule);
    records.set(`call:${callRef}`, change(call, call.schedule));
    turn.notify();
  }

  function end(callRef: string, content: string, terminal: Partial<CallSchedule> = {}): void {
    update(callRef, (call, schedule) => ({ ...call, status: 'succeeded', schedule: {
      ...schedule, ...terminal, content, terminalOrder: nextScheduleTerminalOrder(records, call.turnId),
    } }));
  }

  function fail(callRef: string, content = 'error', code = 'tool-failed', terminal: Partial<CallSchedule> = {}): void {
    update(callRef, (call, schedule) => ({
      ...call, status: 'failed', error: { code, message: content },
      schedule: { ...schedule, ...terminal, content, terminalOrder: nextScheduleTerminalOrder(records, call.turnId) },
    }));
  }

  function job(callRef: string, mode: ScheduledCall['mode'], work: () => Promise<void>): ScheduledCall {
    return {
      callRef, mode,
      start: async queueId => {
        update(callRef, (call, schedule) => ({ ...call, dispatchStarted: true, schedule: { ...schedule, queueId } }));
        starts.push(callRef);
        await work();
      },
    };
  }

  function freeze(ref: string, messages: FrozenRequest['messages'] = []): FrozenRequest {
    const request: FrozenRequest = {
      model: 'provider/model', wireModel: 'model', maxOutputTokens: 100, origin: 'interactive-turn',
      purpose: 'answer', owner: { turnId: TURN, submissionId: INPUT, conversationKey: 'conversation' },
      messages, frozenAt: clock.now(), scheduling: turn.freeze(records, messages),
    };
    records.set(`request:${ref}`, structuredClone(request));
    return request;
  }

  function attempt(ref: string, number: number, status: 'pending' | 'failed' = 'pending'): void {
    records.set(`attempt:${ref}:${number}`, { number, status });
  }

  function adopt(ref: string, request: FrozenRequest, accepted = true, stop = 'stop'): void {
    const result = { text: 'answer', blocks: [{ type: 'text', text: 'answer' }], stop };
    records.set(`request:${ref}`, { ...structuredClone(request), result });
    records.set(`attempt:${ref}:1`, {
      ...result, number: 1, status: 'succeeded', responseRef: ref, ...(accepted ? { schedulingAccepted: true } : {}),
    });
    turn.accepted(ref, request);
  }

  return {
    clock, records, decisions, boundary, listeners, controller, starts, commits, turn,
    declare, update, end, fail, job, freeze, attempt, adopt,
    inputChanged: () => { for (const wake of listeners) wake(); },
  };
}

function originalPair(callRef: string, batchRef: string, callId: string, content: string) {
  return buildInteractiveMessages([
    assistantToolCallsMessage(0, [{ callRef, id: callId, name: 'work', arguments: '{}' }], AT, INPUT, TURN,
      { responseRef: batchRef, text: '', blocks: [], stop: 'tools' }),
    toolReceiptMessage(1, callRef, 'work', content, false, AT, INPUT, TURN),
  ]);
}

test('a terminal commit wakes the original batch while work still holds its slot', async t => {
  const run = setup(t);
  run.declare('own', { queueId: 1 });
  run.declare('same-queue', { queueId: 1 });
  const exit = Promise.withResolvers<void>();
  run.turn.scheduler.admit([
    { ...run.job('own', 'parallel', () => exit.promise), queueId: 1 },
    { ...run.job('same-queue', 'parallel', async () => { run.end('same-queue', 'done'); }), queueId: 1 },
  ]);
  assert.deepEqual([...run.turn.serialTools], ['serial']);
  let sampling = 0;
  const round = run.turn.waitForRound(['own'], run.controller.signal).then(() => { sampling += 1; });
  await nextEvent();
  assert.equal(sampling, 0);
  const committed = Promise.withResolvers<void>();
  const unsubscribe = run.turn.subscribe(committed.resolve);
  run.end('own', 'committed');
  await committed.promise;
  unsubscribe();
  await round;
  assert.equal(sampling, 1);
  assert.equal(run.turn.scheduler.snapshot()[0]?.state, 'running');
  assert.deepEqual(run.starts, ['own']);
  assert.equal(run.listeners.size, 0);
  assert.equal(run.clock.timers.size, 0);
  exit.resolve();
  await nextEvent();
  assert.deepEqual(run.starts, ['own', 'same-queue']);
});

test('a parked control wait remains the sampling boundary through input, a terminal, and grace windows', async t => {
  const run = setup(t);
  run.declare('slow');
  run.declare('late', { ack: 'running' });
  const resume = run.turn.beginWait();
  assert.ok(resume);
  let sampling = 0;
  const round = run.turn.waitForRound(['slow'], run.controller.signal).then(() => { sampling += 1; });
  run.end('late', 'available');
  run.boundary.eligible = true;
  run.inputChanged();
  run.clock.advance(15_000);
  await nextEvent();
  assert.equal(sampling, 0);
  assert.equal(run.clock.timers.size, 0);
  resume();
  resume();
  await round;
  assert.equal(sampling, 1);
});

test('an answer takes ownership synchronously and a parked control wait holds the next answer', async t => {
  const run = setup(t);
  const acquiring = run.turn.acquireAnswer(run.controller.signal);
  assert.equal(run.turn.canParkWait(), false);
  assert.equal(run.turn.beginWait(), undefined);
  const release = await acquiring;

  // Retries use the same lease, and an ordinary terminal does not release it.
  run.declare('ordinary', { ack: 'running' });
  run.end('ordinary', 'available');
  assert.equal(run.turn.beginWait(), undefined);
  const changed = Promise.withResolvers<void>();
  const unsubscribe = run.turn.subscribe(changed.resolve);
  release();
  await changed.promise;
  unsubscribe();
  const leave = run.turn.beginWait();
  assert.ok(leave);

  let entered = false;
  const next = run.turn.acquireAnswer(run.controller.signal).then(done => { entered = true; return done; });
  release();
  await nextEvent();
  assert.equal(entered, false);
  leave();
  const finishNext = await next;
  assert.equal(run.turn.canParkWait(), false);
  finishNext();
  assert.equal(run.turn.canParkWait(), true);
});

test('stopping the Turn wakes an answer waiting to acquire ownership', async t => {
  const run = setup(t);
  const leave = run.turn.beginWait();
  assert.ok(leave);
  const waiting = assert.rejects(run.turn.acquireAnswer(run.controller.signal), { code: 'cancelled' });
  run.turn.stop();
  await waiting;
  assert.equal(run.turn.canParkWait(), false);
  assert.equal(run.listeners.size, 0);
  leave();
});

test('an all-slow batch with queue updates and unreadable results stays in zero-sampling mode until slow finishes', async t => {
  const run = setup(t);
  run.declare('slow');
  run.declare('late', { ack: 'queued' });
  run.decisions.set('late', false);
  let sampling = 0;
  const round = run.turn.waitForRound(['slow'], run.controller.signal).then(() => { sampling += 1; });
  await nextEvent();
  assert.equal(sampling, 0);
  assert.equal(run.clock.timers.size, 0);

  run.clock.advance(7_000);
  run.update('slow', (call, schedule) => ({ ...call, dispatchStarted: true, schedule: { ...schedule, queueId: 1 } }));
  run.end('late', 'hidden');
  await nextEvent();
  assert.equal(sampling, 0);
  assert.equal(run.clock.timers.size, 0);

  run.clock.advance(8_000);
  await nextEvent();
  assert.equal(sampling, 0);
  assert.equal(run.clock.timers.size, 0);

  run.clock.advance(45_000);
  await nextEvent();
  assert.equal(sampling, 0);
  assert.equal(run.clock.timers.size, 0);

  run.end('slow', 'done');
  await round;
  assert.equal(sampling, 1);
  assert.equal(run.listeners.size, 0);
  assert.equal(run.clock.timers.size, 0);
});

test('a pending message boundary wakes immediately while a pre-existing unseen result grants a 2-second grace window', async t => {
  const run = setup(t);
  run.declare('new');
  run.boundary.eligible = true;
  await run.turn.waitForRound(['new'], run.controller.signal);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);
  run.boundary.eligible = false;

  run.declare('late', { ack: 'queued' });
  run.end('late', 'available');
  let wokeFast = false;
  const fastRound = run.turn.waitForRound(['new'], run.controller.signal).then(() => { wokeFast = true; });
  await nextEvent();
  assert.equal(wokeFast, false);
  assert.equal(run.clock.timers.size, 1);
  run.clock.advance(500);
  await nextEvent();
  assert.equal(wokeFast, false);
  run.end('new', 'new-done');
  await fastRound;
  assert.equal(wokeFast, true);
  assert.equal(parseCall('new', run.records.get('call:new')).status, 'succeeded');
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);

  run.declare('slow-new');
  let wokeGrace = false;
  const graceRound = run.turn.waitForRound(['slow-new'], run.controller.signal).then(() => { wokeGrace = true; });
  await nextEvent();
  assert.equal(wokeGrace, false);
  assert.equal(run.clock.timers.size, 1);
  run.clock.advance(1_999);
  await nextEvent();
  assert.equal(wokeGrace, false);
  run.clock.advance(1);
  await graceRound;
  assert.equal(wokeGrace, true);
  assert.deepEqual(run.turn.freeze().results.map(item => item.callRef), ['late']);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);
});

test('batch completions wake in 0ms when all finish, coalesce across 250ms quiet windows, and cap at 1200ms', async t => {
  const run = setup(t);
  run.declare('fast-a');
  run.declare('fast-b');
  let wokeComplete = false;
  const completeRound = run.turn.waitForRound(['fast-a', 'fast-b'], run.controller.signal).then(() => { wokeComplete = true; });
  run.end('fast-a', 'a');
  await nextEvent();
  assert.equal(wokeComplete, false);
  assert.equal(run.clock.timers.size, 1);
  run.clock.advance(50);
  run.end('fast-b', 'b');
  await completeRound;
  assert.equal(wokeComplete, true);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);

  run.declare('c1');
  run.declare('c2');
  run.declare('bg');
  let wokeQuiet = false;
  const quietRound = run.turn.waitForRound(['c1', 'c2', 'bg'], run.controller.signal).then(() => { wokeQuiet = true; });
  run.clock.advance(100);
  run.end('c1', '1');
  await nextEvent();
  assert.equal(wokeQuiet, false);
  run.clock.advance(200);
  await nextEvent();
  assert.equal(wokeQuiet, false);
  run.end('c2', '2');
  await nextEvent();
  run.clock.advance(249);
  await nextEvent();
  assert.equal(wokeQuiet, false);
  run.clock.advance(1);
  await quietRound;
  assert.equal(wokeQuiet, true);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);

  const staggered = ['s1', 's2', 's3', 's4', 's5', 's6', 's7'];
  for (const ref of [...staggered, 'bg2']) run.declare(ref);
  let wokeCap = false;
  const capRound = run.turn.waitForRound([...staggered, 'bg2'], run.controller.signal).then(() => { wokeCap = true; });
  run.end('s1', '1');
  await nextEvent();
  for (const ref of ['s2', 's3', 's4', 's5', 's6']) {
    run.clock.advance(200);
    await nextEvent();
    assert.equal(wokeCap, false);
    run.end(ref, ref);
    await nextEvent();
  }
  run.clock.advance(100);
  run.end('s7', '7');
  await nextEvent();
  run.clock.advance(99);
  await nextEvent();
  assert.equal(wokeCap, false);
  run.clock.advance(1);
  await capRound;
  assert.equal(wokeCap, true);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);
});

test('a partial-batch failure grants running siblings a 1500ms grace window and wakes immediately if all finish sooner', async t => {
  const run = setup(t);
  run.declare('valid');
  run.declare('bad');
  let wokeSibling = false;
  const siblingRound = run.turn.waitForRound(['valid', 'bad'], run.controller.signal).then(() => { wokeSibling = true; });
  run.fail('bad', 'invalid-argument');
  await nextEvent();
  assert.equal(wokeSibling, false);
  assert.equal(run.clock.timers.size, 1);
  run.clock.advance(700);
  await nextEvent();
  assert.equal(wokeSibling, false);
  run.end('valid', 'ok');
  await siblingRound;
  assert.equal(wokeSibling, true);
  assert.equal(parseCall('valid', run.records.get('call:valid')).status, 'succeeded');
  assert.equal(parseCall('bad', run.records.get('call:bad')).status, 'failed');
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);

  run.declare('slow-sibling');
  run.declare('bad2');
  let wokeGrace = false;
  const graceRound = run.turn.waitForRound(['slow-sibling', 'bad2'], run.controller.signal).then(() => { wokeGrace = true; });
  run.fail('bad2', 'invalid-argument');
  await nextEvent();
  assert.equal(wokeGrace, false);
  run.clock.advance(1_499);
  await nextEvent();
  assert.equal(wokeGrace, false);
  run.clock.advance(1);
  await graceRound;
  assert.equal(wokeGrace, true);
  assert.equal(run.clock.timers.size, 0);
  assert.equal(run.listeners.size, 0);
});

test('a tightened deadline and cancellation wake the parked driver and clear its registrations', async t => {
  const run = setup(t);
  run.declare('slow');
  const expired = assert.rejects(run.turn.waitForRound(['slow'], run.controller.signal), { code: 'deadline' });
  run.boundary.deadlineAt = '2026-01-01T00:00:02.000Z';
  run.inputChanged();
  await nextEvent();
  run.clock.advance(2_000);
  await expired;
  run.boundary.deadlineAt = undefined;
  const cancelled = assert.rejects(run.turn.waitForRound(['slow'], run.controller.signal), { code: 'cancelled' });
  run.controller.abort();
  await cancelled;
  assert.equal(run.listeners.size, 0);
  assert.equal(run.clock.timers.size, 0);
});

test('frozen views keep the Journal cut and check the reader before exposing an eligible result', t => {
  const run = setup(t);
  run.declare('current', { queueId: 2 });
  run.declare('other', { queueId: 2 }, 'work', 'child');
  run.declare('late', { ack: 'running' });
  const before = new Map(run.records);
  run.end('late', 'private');
  assert.deepEqual(run.turn.freeze(before).results, []);
  assert.deepEqual(run.turn.views().map(task => task.callRef), ['current', 'late']);
  assert.equal(scheduleViewsAt(before, TURN)[1].state, 'queued');
  run.decisions.set('late', false);
  assert.deepEqual(run.turn.freeze().results, []);
  assert.deepEqual(run.turn.views().map(task => task.callRef), ['current']);
  run.decisions.set('late', null);
  assert.throws(() => run.turn.freeze(), { code: 'authorization-unavailable' });
});

test('an interrupted or invalid response keeps results pending, and adoption uses its frozen result selection', t => {
  const run = setup(t);
  run.declare('first', { ack: 'queued' });
  run.declare('second', { ack: 'running' });
  run.end('second', 'second finished first');
  const interrupted = run.freeze('interrupted');
  run.attempt('interrupted', 1);
  run.records.set('interrupt:interrupted:1', { turnId: TURN });
  run.turn.accepted('interrupted', interrupted);
  run.adopt('interrupted', interrupted);
  assert.deepEqual(run.turn.freeze().results.map(item => item.callRef), ['second']);

  const invalid = run.freeze('invalid');
  run.adopt('invalid', invalid, false, 'tools');
  assert.deepEqual([...scheduleDeliveredAt(run.records, TURN)], []);
  const accepted = run.freeze('accepted');
  run.end('first', 'first finished second');
  assert.deepEqual(accepted.scheduling?.results.map(item => item.callRef), ['second']);
  assert.deepEqual(run.turn.freeze().results.map(item => item.callRef), ['second', 'first']);
  run.adopt('accepted', accepted);
  assert.deepEqual([...scheduleDeliveredAt(run.records, TURN)], ['second']);
  assert.deepEqual(run.turn.freeze().results.map(item => item.callRef), ['first']);
});

test('delivery uses the actual original pair and a control receipt that carried the original body', t => {
  const run = setup(t);
  const target = randomUUID();
  run.declare('older', { batchRef: 'old-batch', callId: 'id-from-provider' });
  run.declare('newer', { batchRef: 'new-batch', callId: 'id-from-provider' });
  run.declare(target, { ack: 'running' });
  run.declare('status', { batchRef: 'status-batch' }, 'background_task');
  run.end('older', 'equal display text');
  run.end('newer', 'equal display text');
  run.end('status', 'state only', { originRefs: [target] });
  const status = run.freeze('status-answer', [
    ...originalPair('older', 'old-batch', 'id-from-provider', 'equal display text'),
    ...originalPair('status', 'status-batch', 'status', 'state only'),
  ]);
  run.end(target, 'the actual result');
  run.adopt('status-answer', status);
  assert.deepEqual([...scheduleDeliveredAt(run.records, TURN)], ['older', 'status']);

  run.declare('wait', { batchRef: 'wait-batch' }, 'background_task');
  run.end('wait', 'the terminal body', { originRefs: [target], deliveredRef: target });
  const waitReceipt = originalPair('wait', 'wait-batch', 'wait', 'the terminal body');
  const interrupted = run.freeze('interrupted-wait-answer', waitReceipt);
  assert.deepEqual(interrupted.scheduling?.results, []);
  run.records.set('interrupt:interrupted-wait-answer:1', { turnId: TURN });
  run.adopt('interrupted-wait-answer', interrupted);
  assert.deepEqual(run.turn.freeze().results.map(({ callRef, content }) => ({ callRef, content })), [
    { callRef: target, content: 'the actual result' },
  ]);
  const answer = run.freeze('wait-answer', waitReceipt);
  assert.deepEqual(answer.scheduling?.results, []);
  run.adopt('wait-answer', answer);
  assert.deepEqual([...scheduleDeliveredAt(run.records, TURN)], ['older', 'status', 'wait', target]);
  assert.deepEqual(run.turn.freeze().results, []);
});

test('a force-serial successor waits for both a durable send proof and actual predecessor exit', async t => {
  const run = setup(t, 1);
  run.declare('force', { forceSerial: true, ack: 'running' });
  run.declare('successor');
  const exit = Promise.withResolvers<void>();
  run.turn.scheduler.admit([run.job('force', 'force', () => exit.promise), run.job('successor', 'parallel', async () => {
    assert.deepEqual(run.records.get('schedule-release:force'), { callRef: 'force', turnId: TURN, requestRef: 'valid', attempt: 2 });
    run.end('successor', 'done');
  })]);
  run.end('force', 'force body', { awaitingSend: true });
  assert.equal(scheduleBarrierAt(run.records, TURN), 'force');
  assert.equal(await run.turn.readyToFinish(run.controller.signal), false);
  const xmlOnly = run.freeze('xml-only');
  assert.ok(xmlOnly.scheduling);
  xmlOnly.scheduling = { ...xmlOnly.scheduling, results: [] };
  run.records.set('request:xml-only', structuredClone(xmlOnly));
  run.attempt('xml-only', 1);
  assert.throws(() => run.turn.confirmed('xml-only', xmlOnly, 1), { code: 'corrupt-session' });

  const interrupted = run.freeze('interrupted');
  run.attempt('interrupted', 1);
  run.records.set('interrupt:interrupted:1', { turnId: TURN });
  run.turn.confirmed('interrupted', interrupted, 1);
  const valid = run.freeze('valid');
  run.attempt('valid', 1);
  run.attempt('valid', 2);
  run.turn.confirmed('valid', valid, 1);
  assert.deepEqual(run.commits, []);

  const finishAnswer = await run.turn.acquireAnswer(run.controller.signal);
  run.turn.confirmed('valid', valid, 2);
  run.turn.confirmed('valid', valid, 2);
  assert.deepEqual(run.commits, ['schedule-release:force']);
  assert.equal(scheduleBarrierAt(run.records, TURN), undefined);
  assert.deepEqual(run.starts, ['force']);
  exit.resolve();
  await nextEvent();
  assert.deepEqual(run.starts, ['force', 'successor']);
  assert.equal(run.turn.beginWait(), undefined);
  finishAnswer();
  assert.equal(run.turn.canParkWait(), true);
  run.clock.advance(60_000);
  run.turn.checkSendWindow();
  assert.equal(run.turn.failureSignal.aborted, false);
});

test('a force-serial result in the original tool receipt supplies the send proof', async t => {
  const run = setup(t, 1);
  run.declare('force', { forceSerial: true, batchRef: 'declaration', callId: 'provider-force' });
  run.turn.scheduler.admit([run.job('force', 'force', async () => { run.end('force', 'immediate', { awaitingSend: true }); })]);
  await nextEvent();
  const request = run.freeze('carried', originalPair('force', 'declaration', 'provider-force', 'immediate'));
  assert.ok(request.scheduling);
  const visible = schedulingMessages(request.messages, request.scheduling, []);
  assert.deepEqual(visible.filter(message => message.content.includes('immediate')).map(message => message.role), ['tool']);
  run.attempt('carried', 1);
  run.decisions.set('force', false);
  assert.throws(() => run.turn.confirmed('carried', request, 1), { code: 'forbidden' });
  run.decisions.set('force', true);
  run.turn.confirmed('carried', request, 1);
  assert.deepEqual(run.commits, ['schedule-release:force']);
  assert.deepEqual(run.turn.scheduler.snapshot(), []);
});

test('the send cap survives an adopted reply and another attempt without a transport proof', async t => {
  const run = setup(t, 1);
  run.declare('force', { forceSerial: true, ack: 'running' });
  run.declare('successor');
  run.turn.scheduler.admit([
    run.job('force', 'force', async () => { run.end('force', 'awaiting proof', { awaitingSend: true }); }),
    run.job('successor', 'parallel', async () => { assert.fail('successor entered without transport confirmation'); }),
  ]);
  await nextEvent();
  run.clock.advance(45_000);
  const delivered = run.freeze('first-answer');
  run.adopt('first-answer', delivered);
  assert.deepEqual([...scheduleDeliveredAt(run.records, TURN)], ['force']);
  const next = run.freeze('second-answer');
  assert.deepEqual(next.scheduling?.results.map(({ callRef, content }) => ({ callRef, content })), [
    { callRef: 'force', content: 'awaiting proof' },
  ]);
  run.attempt('second-answer', 1);
  run.clock.advance(14_999);
  assert.equal(run.turn.failureSignal.aborted, false);
  run.clock.advance(1);
  assert.equal(run.turn.failureSignal.reason?.code, 'deadline');
  run.turn.confirmed('second-answer', next, 1);
  assert.deepEqual(run.commits, []);
  assert.deepEqual(run.starts, ['force']);
});

test('a retry sees the absolute send cap while the timeout callback is still queued', async t => {
  const run = setup(t, 1);
  run.declare('force', { forceSerial: true });
  run.turn.scheduler.admit([run.job('force', 'force', async () => { run.end('force', 'held', { awaitingSend: true }); })]);
  await nextEvent();
  run.clock.advance(60_000, false);
  assert.equal(run.turn.failureSignal.aborted, false);
  assert.throws(() => run.turn.checkSendWindow(), { code: 'deadline' });
  assert.equal(run.turn.failureSignal.reason?.code, 'deadline');
  assert.equal(run.clock.timers.size, 0);
});

test('final completion waits for all work, yields to unseen results, and can accept a child end', async t => {
  const run = setup(t);
  run.declare('first', { ack: 'running' });
  run.declare('second', { ack: 'running' });
  const first = Promise.withResolvers<void>();
  const second = Promise.withResolvers<void>();
  run.turn.scheduler.admit([
    run.job('first', 'parallel', async () => { await first.promise; run.end('first', 'one'); }),
    run.job('second', 'parallel', async () => { await second.promise; run.end('second', 'two'); }),
  ]);
  let sampled = 0;
  const final = run.turn.readyToFinish(run.controller.signal).then(ready => { sampled += 1; return ready; });
  first.resolve();
  await nextEvent();
  assert.equal(sampled, 0);
  second.resolve();
  assert.equal(await final, false);
  const result = run.freeze('result');
  run.adopt('result', result);
  run.declare('end', {}, 'end');
  run.end('end', '{"complete":true}');
  assert.equal(await run.turn.readyToFinish(run.controller.signal), true);
});

test('a fatal scheduler callback failure reaches an already parked driver', async t => {
  const run = setup(t);
  run.declare('fatal');
  const failure = Promise.withResolvers<void>();
  run.turn.scheduler.admit([run.job('fatal', 'parallel', () => failure.promise)]);
  const error = new ServiceError('storage-failed', 503);
  const round = assert.rejects(run.turn.waitForRound(['fatal'], run.controller.signal), caught => caught === error);
  failure.reject(error);
  await round;
  assert.equal(run.turn.failureSignal.reason, error);
  assert.equal(run.listeners.size, 0);
});

test('a batch failure after a terminal commit still wakes the final gate before actual tool exit', async t => {
  const run = setup(t);
  run.declare('work', { ack: 'running' });
  const exit = Promise.withResolvers<void>();
  run.turn.scheduler.admit([run.job('work', 'parallel', () => exit.promise)]);
  run.end('work', 'timed out');
  const final = assert.rejects(run.turn.readyToFinish(run.controller.signal), { code: 'stop-unconfirmed' });
  run.turn.fail(new ServiceError('stop-unconfirmed'));
  await final;
  assert.equal(run.turn.failureSignal.reason?.code, 'stop-unconfirmed');
  assert.equal(run.turn.scheduler.snapshot()[0]?.state, 'running');
  exit.resolve();
});

test('an unexpected scheduler failure is available to the ordinary transport as a service error', async t => {
  const run = setup(t);
  run.declare('fatal');
  const failure = Promise.withResolvers<void>();
  run.turn.scheduler.admit([run.job('fatal', 'parallel', () => failure.promise)]);
  failure.reject(new Error('scheduler callback failed'));
  await nextEvent();
  assert.ok(run.turn.failureSignal.reason instanceof ServiceError);
  assert.equal(run.turn.failureSignal.reason.code, 'internal-error');
});

test('an empty freeze is a version-5 control projection with no tasks notice', t => {
  const run = setup(t, 2);
  const frozen = run.turn.freeze();
  assert.deepEqual(frozen, { version: 5, limit: 2, mode: 'control', results: [], origins: [] });
  assert.equal(frozen.xml, undefined);
});

test('a freeze with a running call carries the snapshot and the control tier', t => {
  const run = setup(t);
  run.declare('live', { ack: 'running', queueId: 1 });
  run.update('live', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  const frozen = run.turn.freeze();
  assert.equal(frozen.mode, 'control');
  assert.match(frozen.xml ?? '', /^<tasks view="snapshot"/);
});

test('settlement is reported once, on the freeze that delivers the last shown task', t => {
  const run = setup(t);
  run.declare('live', { ack: 'running', queueId: 1 });
  run.update('live', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  const running = run.turn.freeze();
  assert.equal(running.allSettled, undefined);
  run.end('live', 'done');
  const settled = run.turn.freeze();
  assert.equal(settled.allSettled, true);
  assert.deepEqual(settled.results.map(item => item.callRef), ['live']);
  assert.equal(run.turn.freeze().allSettled, undefined);
});

test('revoking a shown task before it settles suppresses allSettled', t => {
  const run = setup(t);
  run.declare('shown', { ack: 'running', queueId: 1 });
  run.update('shown', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  assert.equal(run.turn.freeze().allSettled, undefined);
  run.decisions.set('shown', false);
  run.end('shown', 'done');
  const suppressed = run.turn.freeze();
  assert.equal(suppressed.allSettled, undefined);
  assert.equal(suppressed.xml, undefined);
  assert.deepEqual(suppressed.results, []);
});

test('an overlap turn freezes the active notice without queue layout', t => {
  const run = setup(t, 2, 'overlap');
  run.declare('live', { queueId: 1 });
  run.update('live', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  const frozen = run.turn.freeze();
  assert.equal(frozen.mode, 'overlap');
  assert.match(frozen.xml ?? '', /^<tasks view="active"/);
  assert.equal(frozen.xml?.includes('<queue'), false);
  assert.equal(frozen.xml?.includes('awaiting_send'), false);
});

test('consecutive freezes of the same state keep the provider prefix and tool schema byte-identical', t => {
  const run = setup(t);
  run.declare('live', { queueId: 1 });
  run.update('live', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  const messages = [{ role: 'system' as const, content: 'Answer.' }];
  const tools = [{ name: 'work', description: 'Do work.', parameters: { type: 'object', properties: { label: { type: 'string' } } } }];
  const first = run.turn.freeze(run.records, messages);
  const second = run.turn.freeze(run.records, messages);
  const record = (scheduling: NonNullable<FrozenRequest['scheduling']>): FrozenRequest => ({
    model: 'provider/model', wireModel: 'model', maxOutputTokens: 100, origin: 'interactive-turn',
    purpose: 'answer', owner: { turnId: TURN, submissionId: INPUT, conversationKey: 'conversation' },
    messages, tools, frozenAt: AT, scheduling,
  });
  assert.equal(schedulingMessages(messages, first, [])[0].content, schedulingMessages(messages, second, [])[0].content);
  assert.equal(JSON.stringify(providerRequest(record(first)).tools), JSON.stringify(providerRequest(record(second)).tools));
});

test('the adoption predicate accepts complete plain or uniquely paired tool replies', () => {
  const call = { id: 'one', name: 'work', arguments: '{}' };
  assert.equal(isAdoptableSchedulingReply({ stop: 'stop' }), true);
  assert.equal(isAdoptableSchedulingReply({ stop: 'tools', toolCalls: [call] }), true);
  assert.equal(isAdoptableSchedulingReply({ stop: 'tools', toolCalls: [call, { ...call }] }), false);
  assert.equal(isAdoptableSchedulingReply({ stop: 'tools', toolCalls: [] }), false);
  assert.equal(isAdoptableSchedulingReply({ stop: 'tools', toolCalls: [{ ...call, arguments: {} }] }), false);
  assert.equal(isAdoptableSchedulingReply({ stop: 'stop', toolCalls: [call] }), false);
  assert.equal(isAdoptableSchedulingReply({ stop: 'length' }), false);
});

test('recordModelLatency adapts coalescing quiet, max, error-grace, and unseen-grace windows via EMA', async t => {
  // Fast LLM (500ms) stays at baseline floors: quiet=250, max=1200, errorGrace=1500, unseenGrace=2000.
  {
    const run = setup(t);
    run.turn.recordModelLatency(500);
    run.turn.recordModelLatency(Number.NaN);
    run.turn.recordModelLatency(-100);
    run.declare('a');
    run.declare('b');
    let woke = false;
    const round = run.turn.waitForRound(['a', 'b'], run.controller.signal).then(() => { woke = true; });
    run.end('a', 'ok');
    await nextEvent();
    run.clock.advance(249);
    await nextEvent();
    assert.equal(woke, false);
    run.clock.advance(1);
    await round;
    assert.equal(woke, true);
  }

  // 3000ms LLM: quiet=600, max=1500, errorGrace=1800, unseenGrace=2000.
  {
    const run = setup(t);
    run.turn.recordModelLatency(3_000);
    run.declare('a');
    run.declare('b');
    let woke = false;
    const round = run.turn.waitForRound(['a', 'b'], run.controller.signal).then(() => { woke = true; });
    run.end('a', 'ok');
    await nextEvent();
    run.clock.advance(599);
    await nextEvent();
    assert.equal(woke, false);
    run.clock.advance(1);
    await round;
    assert.equal(woke, true);

    run.declare('err');
    run.declare('sib');
    let wokeErr = false;
    const errRound = run.turn.waitForRound(['err', 'sib'], run.controller.signal).then(() => { wokeErr = true; });
    run.fail('err', 'boom');
    await nextEvent();
    run.clock.advance(1_799);
    await nextEvent();
    assert.equal(wokeErr, false);
    run.clock.advance(1);
    await errRound;
    assert.equal(wokeErr, true);

    // EMA update: 3000 * 0.5 + 1000 * 0.5 = 2000ms -> quiet = 400ms.
    run.turn.recordModelLatency(1_000);
    run.declare('e1');
    run.declare('e2');
    let wokeEma = false;
    const emaRound = run.turn.waitForRound(['e1', 'e2'], run.controller.signal).then(() => { wokeEma = true; });
    run.end('e1', 'ok');
    await nextEvent();
    run.clock.advance(399);
    await nextEvent();
    assert.equal(wokeEma, false);
    run.clock.advance(1);
    await emaRound;
    assert.equal(wokeEma, true);
  }

  // 8000ms LLM: quiet=900, max=2400, errorGrace=3000, unseenGrace=3500.
  {
    const run = setup(t);
    run.turn.recordModelLatency(8_000);
    run.declare('s1');
    run.declare('s2');
    run.declare('s3');
    run.declare('s4');
    run.declare('bg');
    let wokeCap = false;
    const capRound = run.turn.waitForRound(['s1', 's2', 's3', 's4', 'bg'], run.controller.signal).then(() => { wokeCap = true; });
    run.end('s1', '1');
    await nextEvent();
    for (const ref of ['s2', 's3', 's4']) {
      run.clock.advance(700);
      await nextEvent();
      assert.equal(wokeCap, false);
      run.end(ref, ref);
      await nextEvent();
    }
    // 2100ms elapsed since firstSuccessAt; cap is 2400ms (300ms remaining).
    run.clock.advance(299);
    await nextEvent();
    assert.equal(wokeCap, false);
    run.clock.advance(1);
    await capRound;
    assert.equal(wokeCap, true);

    // Unseen grace clamps to 3500ms.
    run.declare('late', { ack: 'running' });
    run.end('late', 'arrived');
    run.declare('cur');
    let wokeUnseen = false;
    const unseenRound = run.turn.waitForRound(['cur'], run.controller.signal).then(() => { wokeUnseen = true; });
    await nextEvent();
    run.clock.advance(3_499);
    await nextEvent();
    assert.equal(wokeUnseen, false);
    run.clock.advance(1);
    await unseenRound;
    assert.equal(wokeUnseen, true);
  }
});

test('rolling-refill multi-wave coalesces homogeneous wave 2 but wakes early on wave-1 slow tail', async t => {
  // Homogeneous Wave 2 coalesced: limit=2, 4 calls; wave 1 finishes at 400ms, wave 2 backfills at 400ms and finishes at 800ms.
  {
    const run = setup(t, 2);
    const gates = {
      w1a: Promise.withResolvers<void>(),
      w1b: Promise.withResolvers<void>(),
      w2a: Promise.withResolvers<void>(),
      w2b: Promise.withResolvers<void>(),
    };
    for (const ref of Object.keys(gates)) run.declare(ref);
    run.turn.scheduler.admit([
      run.job('w1a', 'parallel', async () => { await gates.w1a.promise; run.end('w1a', '1a'); }),
      run.job('w1b', 'parallel', async () => { await gates.w1b.promise; run.end('w1b', '1b'); }),
      run.job('w2a', 'parallel', async () => { await gates.w2a.promise; run.end('w2a', '2a'); }),
      run.job('w2b', 'parallel', async () => { await gates.w2b.promise; run.end('w2b', '2b'); }),
    ]);
    let woke = false;
    const round = run.turn.waitForRound(['w1a', 'w1b', 'w2a', 'w2b'], run.controller.signal).then(() => { woke = true; });
    await nextEvent();
    // Wave 1 completes at t=400ms -> wave 2 backfills at t=400ms.
    run.clock.advance(400);
    gates.w1a.resolve();
    gates.w1b.resolve();
    await nextEvent();
    await nextEvent();
    // Past normal 250ms quiet window (t=700ms): wave target is 400 + ceil(400*1.25) + 50 = 950ms.
    run.clock.advance(300);
    await nextEvent();
    assert.equal(woke, false, 'homogeneous wave-2 refill waits past base 250ms quiet');
    // Wave 2 finishes at t=800ms -> wakes immediately with all 4 complete.
    run.clock.advance(100);
    gates.w2a.resolve();
    gates.w2b.resolve();
    await round;
    assert.equal(woke, true);
  }

  // Wave-1 slow tail: both fast and slow start at t=0 (<= startedAt); NO wave delay is added.
  {
    const run = setup(t, 2);
    const fast = Promise.withResolvers<void>();
    const slow = Promise.withResolvers<void>();
    run.declare('fast');
    run.declare('slow');
    run.turn.scheduler.admit([
      run.job('fast', 'parallel', async () => { await fast.promise; run.end('fast', 'done'); }),
      run.job('slow', 'parallel', async () => { await slow.promise; run.end('slow', 'late'); }),
    ]);
    let woke = false;
    const round = run.turn.waitForRound(['fast', 'slow'], run.controller.signal).then(() => { woke = true; });
    await nextEvent();
    run.clock.advance(400);
    fast.resolve();
    await nextEvent();
    await nextEvent();
    // Should wake at 400 + 250 = 650ms (no wave delay because slow started at <= startedAt).
    run.clock.advance(249);
    await nextEvent();
    assert.equal(woke, false);
    run.clock.advance(1);
    await round;
    assert.equal(woke, true);
    slow.resolve();
    await nextEvent();
  }
});

test('in-turn wastedCandidates backs off coalescing windows and resets after a productive tool round', async t => {
  const run = setup(t, 2);
  // First rejected candidate (solely due to unseen result) -> wastedCandidates = 1 (scale = 1.5 -> quiet = 375ms).
  run.declare('u1', { ack: 'running' });
  run.end('u1', 'late-1');
  assert.equal(await run.turn.readyToFinish(run.controller.signal), false);

  run.declare('b1a');
  run.declare('b1b');
  let woke1 = false;
  const round1 = run.turn.waitForRound(['b1a', 'b1b'], run.controller.signal).then(() => { woke1 = true; });
  run.end('b1a', 'ok');
  await nextEvent();
  run.clock.advance(374);
  await nextEvent();
  assert.equal(woke1, false);
  run.clock.advance(1);
  await round1;
  assert.equal(woke1, true);

  // Second rejected candidate -> wastedCandidates = 2 (scale = 2.0 -> quiet = 500ms).
  assert.equal(await run.turn.readyToFinish(run.controller.signal), false);

  run.declare('b2a');
  run.declare('b2b');
  let woke2 = false;
  const round2 = run.turn.waitForRound(['b2a', 'b2b'], run.controller.signal).then(() => { woke2 = true; });
  run.end('b2a', 'ok');
  await nextEvent();
  run.clock.advance(499);
  await nextEvent();
  assert.equal(woke2, false);
  run.clock.advance(1);
  await round2;
  assert.equal(woke2, true);

  // Productive tool round while active work is visible resets wastedCandidates to 0 -> quiet returns to 250ms.
  const activeReq = run.freeze('productive');
  assert.ok(activeReq.scheduling?.xml !== undefined);
  run.adopt('productive', activeReq, true, 'tools');

  run.declare('b3a');
  run.declare('b3b');
  let woke3 = false;
  const round3 = run.turn.waitForRound(['b3a', 'b3b'], run.controller.signal).then(() => { woke3 = true; });
  run.end('b3a', 'ok');
  await nextEvent();
  run.clock.advance(249);
  await nextEvent();
  assert.equal(woke3, false);
  run.clock.advance(1);
  await round3;
  assert.equal(woke3, true);
});

test('delta-only active notice suppresses unchanged xml, re-emits on change/compaction/unadopted, and preserves allSettled', t => {
  const run = setup(t, 2, 'overlap');
  run.declare('a', { ack: 'running', queueId: 1 });
  run.update('a', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));

  const baseMessages: FrozenRequest['messages'] = [
    { role: 'system', content: 'Answer.' },
    { role: 'user', content: 'Start.' },
  ];

  // Round 1: emits active xml.
  const r1 = run.freeze('r1', baseMessages);
  assert.match(r1.scheduling?.xml ?? '', /^<tasks view="active"/);
  assert.deepEqual(r1.scheduling?.origins, ['a']);

  // Non-adopted round (not in messages): still emits xml.
  const unadopted = run.turn.freeze(run.records, baseMessages);
  assert.equal(unadopted.xml, r1.scheduling?.xml);

  // Adopt r1 and place its assistant anchor in messages.
  run.adopt('r1', r1, true, 'tools');
  const afterR1: FrozenRequest['messages'] = [
    ...baseMessages,
    ...originalPair('a', 'r1', 'a', '{"status":"running"}'),
  ];

  // Round 2: same active set {'a'} -> suppresses duplicate xml!
  const r2 = run.freeze('r2', afterR1);
  assert.equal(r2.scheduling?.xml, undefined);
  assert.deepEqual(r2.scheduling?.origins, []);
  assert.equal(r2.scheduling?.allSettled, undefined);

  // Compaction drops r1 anchor from messages -> re-emits xml automatically!
  const compacted: FrozenRequest['messages'] = [
    { role: 'system', content: 'Answer.' },
    { role: 'user', content: 'Summary of earlier context.' },
  ];
  const afterCompaction = run.turn.freeze(run.records, compacted);
  assert.equal(afterCompaction.xml, r1.scheduling?.xml);

  // Restore consecutive suppressed state, then drain 'a' -> allSettled still fires ONCE!
  run.adopt('r2', r2, true, 'tools');
  const afterR2: FrozenRequest['messages'] = [
    ...afterR1,
    { role: 'assistant', content: 'still waiting', responseRef: 'r2' } as FrozenRequest['messages'][number],
  ];
  const suppressedAgain = run.turn.freeze(run.records, afterR2);
  assert.equal(suppressedAgain.xml, undefined);

  // Now active set changes: add 'b' -> re-emits xml with both 'a' and 'b'.
  run.declare('b', { ack: 'running', queueId: 2 });
  run.update('b', (call, schedule) => ({ ...call, dispatchStarted: true, schedule }));
  const r3 = run.freeze('r3', afterR2);
  assert.ok(r3.scheduling?.xml !== undefined);
  assert.deepEqual(r3.scheduling?.origins, ['a', 'b']);

  // Adopt r3, then suppress once more, then settle both 'a' and 'b' -> allSettled fires once!
  run.adopt('r3', r3, true, 'tools');
  const afterR3: FrozenRequest['messages'] = [
    ...afterR2,
    { role: 'assistant', content: 'tracking', responseRef: 'r3' } as FrozenRequest['messages'][number],
  ];
  assert.equal(run.turn.freeze(run.records, afterR3).xml, undefined);
  run.end('a', 'done-a');
  run.end('b', 'done-b');
  const settled = run.turn.freeze(run.records, afterR3);
  assert.equal(settled.xml, undefined);
  assert.equal(settled.allSettled, true);
  assert.deepEqual(settled.results.map(item => item.callRef).sort(), ['a', 'b']);
  // Subsequent freeze does not repeat allSettled.
  assert.equal(run.turn.freeze(run.records, afterR3).allSettled, undefined);
});
