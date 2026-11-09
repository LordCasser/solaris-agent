/** InputView over fixed native records; real drivers prove the writer shapes. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { inputView } from '../src/core/surface/inputs.js';
import type { InputViewOptions } from '../src/core/surface/inputs.js';
import { succeededAttempt } from '../src/core/model/attempt.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { Session } from '../src/session/session.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PRINCIPAL, ScriptProtocol } from './fakes.js';

type Records = Map<string, unknown>;
const OPTIONS: InputViewOptions = { contentVersion: 'original', historyHead: 'original-node' };
const LIVE = { ...OPTIONS, runtime: { drivingInputs: ['r'] } };
function data(kind = 'generation'): Records {
  return new Map<string, unknown>([
    ['session', { sessionId: 's', channel: 'ch', kind }],
    ['input:r', { requestId: 'r', status: 'accepted', content: 'private' }],
  ]);
}
function row(records: Records, key: string): Record<string, unknown> {
  return records.get(key) as Record<string, unknown>;
}
function interactive(): Records {
  const records = data('interactive');
  records.set('input:r', { requestId: 'r', status: 'included', turnId: 'main', branchId: 'b' });
  records.set('input:steer', { requestId: 'steer', status: 'included', turnId: 'main', branchId: 'b' });
  records.set('turn:main', { turnId: 'main', requestId: 'r', status: 'running' });
  records.set('turn:child', { turnId: 'child', requestId: 'r', status: 'completed', output: 'child-only' });
  return records;
}
function answer(records: Records, extra: Record<string, unknown> = {}): void {
  records.set('request:q', { origin: 'generation', purpose: 'answer', owner: { submissionId: 'r' }, ...extra });
}
function project(records: Records, requestId = 'r', options: InputViewOptions = LIVE) {
  return inputView(records, 17, requestId, options)!;
}
function corrupt(call: () => unknown): void {
  assert.throws(call, (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503);
}
function traps(value: Record<string, unknown>, names: readonly string[]): Record<string, unknown> {
  for (const name of names) Object.defineProperty(value, name, { enumerable: true, get() { throw new Error(`private field read: ${name}`); } });
  return value;
}

test('unknown input is null and damaged snapshot identities are corrupt', () => {
  assert.equal(inputView(data('interactive'), 1, 'unknown', { contentVersion: 'v' }), null);
  for (const value of [null, [], { requestId: 'other', status: 'accepted' }]) {
    const records = data(); records.set('input:r', value);
    corrupt(() => project(records));
  }
  for (const changes of [{ sessionId: '' }, { channel: 3 }, { kind: 'alien' }]) {
    const records = data(); Object.assign(row(records, 'session'), changes);
    corrupt(() => project(records));
  }
  corrupt(() => inputView(data(), -1, 'r', OPTIONS));
  corrupt(() => project(data(), 'r', { contentVersion: '' }));
  corrupt(() => project(interactive(), 'r', { contentVersion: 'v' }));
  corrupt(() => project(interactive(), 'r', { contentVersion: 'v', historyHead: '' }));
});

test('runtime is plain driving input identities and never a status override', () => {
  for (const runtime of [null, [], 'r', {}, { drivingInputs: null }, { drivingInputs: 'r' }, { drivingInputs: [false] }, { drivingInputs: [''] }]) {
    assert.throws(() => project(data(), 'r', { ...OPTIONS, runtime: runtime as InputViewOptions['runtime'] }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-input' && error.status === 400);
  }
});

test('shared steer retains target identity and uses only canonical main input driving', () => {
  const records = interactive();
  const view = project(records, 'steer');
  assert.deepEqual([view.requestId, view.turnId, view.delivery, view.status, view.progress],
    ['steer', 'main', 'included', 'working', { phase: 'conversation' }]);
  assert.equal(project(records, 'steer', { ...OPTIONS, runtime: { drivingInputs: ['steer', 'child'] } }).status, 'blocked');
  for (const mutate of [
    (r: Records) => r.delete('turn:main'),
    (r: Records) => { row(r, 'turn:main').turnId = 'child'; },
    (r: Records) => { row(r, 'turn:main').requestId = 'missing'; },
    (r: Records) => { row(r, 'input:r').turnId = 'child'; },
    (r: Records) => { row(r, 'input:r').status = 'queued'; },
  ]) {
    const broken = interactive(); mutate(broken);
    corrupt(() => project(broken, 'steer'));
  }
  for (const foreignKey of ['conversation:child:c', 'conversation:investigation:root']) {
    const broken = interactive();
    broken.set(foreignKey, { key: foreignKey, turnId: 'foreign', requestId: 'r', status: 'completed', output: 'foreign' });
    row(broken, 'input:r').turnId = 'foreign';
    // Real child/root drivers do not write a main turn record.
    corrupt(() => project(broken));
  }
});

test('queued steer keeps queued delivery while cold and discarded reads native reason', () => {
  const records = interactive();
  records.set('input:waiting', { requestId: 'waiting', status: 'queued', branchId: 'b', delivery: 'next-step' });
  for (const options of [OPTIONS, LIVE]) {
    const view = project(records, 'waiting', options);
    assert.deepEqual([view.status, view.delivery, view.progress], ['accepted', 'queued', { phase: 'queued' }]);
    assert.ok(!('turnId' in view));
  }
  Object.assign(row(records, 'input:waiting'), { status: 'discarded', reason: 'deadline' });
  const view = project(records, 'waiting');
  assert.deepEqual([view.status, view.delivery, view.error], ['discarded', 'discarded', { code: 'deadline', message: 'deadline' }]);
  assert.equal(view.cancelRequested, false);
});

test('business terminals and persisted blocked outrank live drivers', async t => {
  for (const kind of ['generation', 'interactive']) for (const status of ['completed', 'failed', 'cancelled', 'blocked']) {
    await t.test(`${kind}/${status}`, () => {
      const records = kind === 'interactive' ? interactive() : data();
      const result = row(records, kind === 'interactive' ? 'turn:main' : 'input:r');
      Object.assign(result, { status, output: { answer: [1] }, code: 'original', message: 'reason', details: { allowed: [1] } });
      const view = project(records);
      assert.deepEqual([view.status, view.progress.phase], [status, status]);
      assert.equal('output' in view, status === 'completed');
      assert.equal('error' in view, ['failed', 'blocked'].includes(status));
      assert.equal(view.cancelRequested, status === 'cancelled');
      if (view.error !== undefined) {
        assert.equal(view.error.message, 'reason');
        (view.error.details as { allowed: number[] }).allowed.push(2);
        assert.deepEqual(result.details, { allowed: [1] });
      }
      if (status === 'completed') {
        (view.output as { answer: number[] }).answer.push(2);
        assert.deepEqual(result.output, { answer: [1] });
      }
    });
  }
  const records = data(); row(records, 'input:r').status = 'blocked';
  assert.equal(project(records).error, undefined);
});

test('cold inputs stay blocked with the saved deadline and no invented cancellation', () => {
  for (const kind of ['generation', 'interactive', 'workflow', 'loop']) {
    const records = kind === 'interactive' ? interactive() : data(kind);
    row(records, 'input:r').deadlineAt = '1900-01-01T00:00:00Z';
    const before = structuredClone(records);
    const view = project(records, 'r', OPTIONS);
    assert.deepEqual([view.status, view.progress, view.cancelRequested], ['blocked', { phase: 'blocked' }, false]);
    assert.equal(view.deadlineAt, '1900-01-01T00:00:00Z');
    assert.deepEqual(records, before);
  }
});

test('generation distinguishes no attempt, active attempt and complete native response', () => {
  const records = data();
  assert.deepEqual([project(records).status, project(records).progress.phase], ['accepted', 'accepted']);
  answer(records);
  for (const status of ['pending', 'failed', 'succeeded']) {
    records.set('attempt:q:1', { number: 1, status });
    assert.equal(project(records).progress.phase, 'generating');
  }
  records.set('attempt:q:1', succeededAttempt({ text: 'protocol answer', stop: 'stop' }));
  assert.equal(project(records).progress.phase, 'validating');
  assert.ok(!('output' in project(records)));
  records.set('attempt:q:1', { number: 1, status: 'failed' });
  for (const result of [{ text: 'accepted', stop: 'stop' }, { status: 'completed' }]) {
    row(records, 'request:q').result = result;
    assert.equal(project(records).progress.phase, 'validating');
  }
  row(records, 'request:q').result = { text: 'partial' };
  assert.equal(project(records).progress.phase, 'generating');
});

test('generation ignores summaries, child/root turns, foreign input and unrelated old attempt keys', () => {
  for (const extra of [
    { purpose: 'summary' }, { origin: 'child-generation' },
    { owner: { submissionId: 'other' } },
    { owner: { submissionId: 'r', turnId: 'child', conversationKey: 'conversation:child:x' } },
    { origin: 'investigation', owner: { submissionId: 'r', turnId: 'root', conversationKey: 'conversation:investigation:x' } },
  ]) {
    const records = data(); answer(records, { result: { status: 'completed' }, ...extra });
    records.set('attempt:q:1', succeededAttempt({ text: 'private', stop: 'stop' }));
    records.set('attempt:unrelated', { number: 1, status: 'succeeded' });
    assert.equal(project(records).progress.phase, 'accepted');
  }
});

test('generation uses authoritative mixed keys and highest attempt identity', () => {
  const records = data(); answer(records);
  records.set('attempt:q', { number: 1, status: 'pending' });
  records.set('attempt:q:1', succeededAttempt({ text: 'answer', stop: 'stop' }));
  assert.equal(project(records).progress.phase, 'validating');
  records.set('attempt:q:2', { number: 2, status: 'pending' });
  assert.equal(project(records).progress.phase, 'generating');
  row(records, 'attempt:q:2').number = 3;
  corrupt(() => project(records));
  records.delete('attempt:q:2');
  records.set('attempt:q', { number: 1, status: 'failed' });
  corrupt(() => project(records));
  records.set('attempt:q', { number: 1, status: 'succeeded', text: 'conflict', stop: 'stop' });
  corrupt(() => project(records));
});

test('workflow/loop only clone selected committed progress, including null/false/zero', () => {
  for (const kind of ['workflow', 'loop']) {
    for (const details of [null, false, 0, { steps: [1] }]) {
      const workflow = traps({ progress: details }, ['saved', 'requests', 'investigations', 'state', 'candidate']);
      const view = project(data(kind), 'r', { ...LIVE, workflow });
      assert.deepEqual(view.progress, { phase: 'workflow', details });
      assert.equal(view.status, 'working');
      if (typeof details === 'object' && details !== null) {
        (view.progress.details as { steps: number[] }).steps.push(2);
        assert.deepEqual(details, { steps: [1] });
      }
      assert.ok(!('turnId' in view) && !('delivery' in view) && !('historyHead' in view));
    }
    assert.deepEqual(project(data(kind), 'r', { ...OPTIONS, workflow: traps({}, ['saved', 'requests', 'investigations']) }).progress, { phase: 'blocked' });
  }
});

test('stop belongs to the target or its canonical input, later unrelated stop does not mark old completion', () => {
  const records = interactive();
  for (const [requestId, expected] of [['later', false], ['r', true], ['steer', true]] as const) {
    records.set('stop', { status: 'cancelled', requestId });
    assert.equal(project(records, 'steer').cancelRequested, expected);
  }
  Object.assign(row(records, 'turn:main'), { status: 'completed', output: 'done' });
  records.set('stop', { status: 'cancelled', requestId: 'later' });
  assert.equal(project(records, 'steer').cancelRequested, false);
  records.set('stop', { status: 'cancelled' });
  assert.equal(project(records, 'steer').cancelRequested, false);
  row(records, 'turn:main').status = 'cancelled';
  assert.equal(project(records, 'steer').cancelRequested, true);
});

test('private input, model payload, checkpoint and unrelated records are never read', () => {
  const records = data();
  traps(row(records, 'input:r'), ['content', 'messages']);
  answer(records);
  traps(row(records, 'request:q'), ['messages', 'tools']);
  const attempt = succeededAttempt({ text: 'answer', stop: 'stop' });
  records.set('attempt:q:1', traps(attempt as Record<string, unknown>, ['private']));
  records.set('private:candidate', traps({}, ['candidate']));
  assert.equal(project(records).progress.phase, 'validating');
  const workflowRecords = data('workflow');
  traps(row(workflowRecords, 'input:r'), ['content']);
  assert.deepEqual(project(workflowRecords, 'r', { ...LIVE, workflow: traps({ progress: false }, ['saved', 'requests', 'investigations']) }).progress,
    { phase: 'workflow', details: false });
});

test('real generation readOutput sees validating before business terminal commits', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'input-generation-'));
  let session: Session;
  let observed = false;
  const server = makeServer(directory, new FakeProtocol({ text: 'answer' }), (text: string) => {
    const seq = session.journal.seq;
    const fixed = session.journal.snapshot({ untilSeq: seq });
    const view = inputView(fixed, seq, 'r', { contentVersion: '1', runtime: { drivingInputs: ['r'] } })!;
    assert.deepEqual([view.status, view.progress], ['working', { phase: 'validating' }]);
    assert.ok(!('output' in view));
    assert.equal((fixed.get('input:r') as { status: string }).status, 'accepted');
    observed = true;
    return { text: text.toUpperCase() };
  });
  t.after(async () => { await server.close(); rmSync(directory, { recursive: true, force: true }); });
  session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const result = await (await session.submit('r', 'hello')).wait();
  assert.equal(observed, true);
  const seq = session.journal.seq;
  const view = inputView(session.journal.snapshot({ untilSeq: seq }), seq, 'r', { contentVersion: '1' })!;
  assert.deepEqual([view.status, view.output], [result.status, { text: 'ANSWER' }]);
});

test('real interactive pending and queued snapshots project before completion and stay fixed', async t => {
  const directory = mkdtempSync(join(tmpdir(), 'input-interactive-'));
  const protocol = new ScriptProtocol({ holdFirst: true });
  const server = makeInteractiveServer(directory, protocol);
  t.after(async () => { protocol.release(); await server.close(); rmSync(directory, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r', 'hello');
  await protocol.started.promise;
  const queued = await session.submit('queued', 'later');
  const steer = await session.submit('steer', 'direction', { mode: 'steer' });
  const seq = session.journal.seq;
  const fixed = session.journal.snapshot({ untilSeq: seq });
  assert.equal(inputView(fixed, seq, 'r', LIVE)!.progress.phase, 'conversation');
  assert.equal(inputView(fixed, seq, 'r', OPTIONS)!.status, 'blocked');
  assert.deepEqual(inputView(fixed, seq, 'queued', LIVE)!.progress, { phase: 'queued' });
  assert.equal(inputView(fixed, seq, 'steer', LIVE)!.delivery, 'queued');
  protocol.release();
  await submission.wait(); await queued.wait(); await steer.wait();
  const finalSeq = session.journal.seq;
  const final = session.journal.snapshot({ untilSeq: finalSeq });
  const view = inputView(final, finalSeq, 'r', OPTIONS)!;
  assert.equal(view.status, 'completed');
  assert.equal(view.output, 'echo:direction');
  const steerView = inputView(final, finalSeq, 'steer', OPTIONS)!;
  assert.deepEqual([steerView.requestId, steerView.turnId, steerView.delivery, steerView.status, steerView.output],
    ['steer', view.turnId, 'included', 'completed', view.output]);
  assert.equal(inputView(fixed, seq, 'r', OPTIONS)!.status, 'blocked');
});
