/** `background_task(detach)` planning: owner-first judgement, a pure plan,
    and the ownership switch only at the commit boundary.

    The tests run the real in-memory manager so the assertions see the
    actual task state: before the receipt commit the old `turn` retention
    and the original `expiresAt` must still hold, the commit alone moves
    retention to `session` while keeping the TTL, a repeat of a successful
    detach by the same original turn answers idempotently, and every
    refusal is its typed code without touching the manager. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { BackgroundTasks, type BackgroundTaskView } from '../src/core/tool/background.js';
import { planBackgroundDetach, type BackgroundDetachContext } from '../src/core/tool/backgroundDetach.js';
import { ServiceError } from '../src/errors/serviceError.js';

const BRANCH = 'branch:main';
const KEY = 'conversation';
const TURN = 'turn-1';

const delay = (ms: number): Promise<void> => new Promise(resolve => setTimeout(resolve, ms));

/** One published, still-running task of the real manager: the work never
    settles, the foreground handoff fires at once, and the batch-equivalent
    `publish` admits the task for control operations. */
async function startRunningTask(tasks: BackgroundTasks, allowDetach: boolean): Promise<BackgroundTaskView> {
  const taskId = randomUUID();
  const started = tasks.start(
    { taskId, branchId: BRANCH, conversationKey: KEY, turnId: TURN, requestId: randomUUID(), toolName: 'alpha', allowDetach },
    { foregroundTimeoutMs: 1, maxLifetimeMs: 3_600_000 },
    new AbortController().signal,
    () => new Promise<never>(() => {}),
  );
  assert.ok(started !== null, 'the manager admitted the task');
  for (let tries = 0; started.publish() !== true; tries += 1) {
    assert.ok(tries < 250, 'the foreground handoff never happened');
    await delay(2);
  }
  const view = tasks.get(taskId);
  assert.ok(view !== undefined, 'the published task is readable');
  return view;
}

/** The context of the legal original owner over one resolved view. */
function ownerContext(tasks: BackgroundTasks, view: BackgroundTaskView, allowDetach = true): BackgroundDetachContext {
  return { tasks, view, branchId: BRANCH, conversationKey: KEY, turnId: TURN, allowDetach };
}

/** Every refusal is the typed code alone: status 400, the code as the whole
    message, and no details that could describe the task or its policy. */
function assertRefusal(plan: () => unknown, code: string): void {
  assert.throws(plan, (error: unknown) => error instanceof ServiceError
    && error.code === code && error.status === 400 && error.message === code && error.details === undefined);
}

test('a legal detach plans the receipt and keeps the old ownership and TTL until the commit', async t => {
  const tasks = new BackgroundTasks(8);
  t.after(() => tasks.close(0));
  const view = await startRunningTask(tasks, true);
  assert.equal(view.retention, 'turn');
  const taskId = view.origin.taskId;

  const plan = planBackgroundDetach(taskId, ownerContext(tasks, view));
  // The receipt states the planned end state and keeps the existing TTL field.
  assert.deepEqual(plan.value, { taskId, status: 'running', retention: 'session', expiresAt: view.expiresAt });
  // Before the receipt commit: the task is still owned and bounded exactly as before.
  const untouched = tasks.get(taskId);
  assert.equal(untouched?.retention, 'turn');
  assert.equal(untouched?.expiresAt, view.expiresAt);
  assert.equal(untouched?.status, 'running');

  plan.commit();
  // The commit alone moves the ownership; the lifetime is untouched.
  const transferred = tasks.get(taskId);
  assert.equal(transferred?.retention, 'session');
  assert.equal(transferred?.expiresAt, view.expiresAt);
  assert.equal(transferred?.status, 'running');
});

test('the same original turn repeating a successful detach is idempotent', async t => {
  const tasks = new BackgroundTasks(8);
  t.after(() => tasks.close(0));
  const view = await startRunningTask(tasks, true);
  const taskId = view.origin.taskId;
  const first = planBackgroundDetach(taskId, ownerContext(tasks, view));
  first.commit();

  const repeated = planBackgroundDetach(taskId, ownerContext(tasks, tasks.get(taskId)!));
  assert.deepEqual(repeated.value, first.value);
  repeated.commit();
  const after = tasks.get(taskId);
  assert.equal(after?.retention, 'session');
  assert.equal(after?.expiresAt, view.expiresAt);
  assert.equal(after?.status, 'running');
});

test('a later turn, another conversation or another branch is not the owner and cannot detach', async t => {
  const tasks = new BackgroundTasks(8);
  t.after(() => tasks.close(0));
  const view = await startRunningTask(tasks, true);
  const taskId = view.origin.taskId;
  const laterTurn: BackgroundDetachContext = { ...ownerContext(tasks, view), turnId: 'turn-2' };
  const childConversation: BackgroundDetachContext = { ...ownerContext(tasks, view), conversationKey: 'conversation:child:other:helper' };
  const otherBranch: BackgroundDetachContext = { ...ownerContext(tasks, view), branchId: 'branch:other' };
  for (const context of [laterTurn, childConversation, otherBranch]) {
    assertRefusal(() => planBackgroundDetach(taskId, context), 'background-detach-not-allowed');
  }
  // Refusals leave the task exactly as it was.
  const untouched = tasks.get(taskId);
  assert.equal(untouched?.retention, 'turn');
  assert.equal(untouched?.expiresAt, view.expiresAt);
});

test('the task declaration and the channel grant must both admit the transfer', async t => {
  const tasks = new BackgroundTasks(8);
  t.after(() => tasks.close(0));
  // The task was handed off under a non-detachable declaration.
  const nonDetachable = await startRunningTask(tasks, false);
  assertRefusal(() => planBackgroundDetach(nonDetachable.origin.taskId, ownerContext(tasks, nonDetachable, true)), 'background-detach-not-allowed');
  // A detachable task loses the transfer when the channel grant is absent now.
  const detachable = await startRunningTask(tasks, true);
  assertRefusal(() => planBackgroundDetach(detachable.origin.taskId, ownerContext(tasks, detachable, false)), 'background-detach-not-allowed');
  assert.equal(tasks.get(detachable.origin.taskId)?.retention, 'turn');
});

test('only a still-running task transfers; the owner check precedes the status check', async t => {
  const tasks = new BackgroundTasks(8);
  t.after(() => tasks.close(0));
  const view = await startRunningTask(tasks, true);
  const taskId = view.origin.taskId;
  tasks.cancel(taskId);
  const stopping = tasks.get(taskId);
  assert.equal(stopping?.status, 'stopping');
  assertRefusal(() => planBackgroundDetach(taskId, ownerContext(tasks, stopping!)), 'background-task-not-running');
  assert.equal(tasks.get(taskId)?.retention, 'turn');

  // A non-owner over a non-running task is refused as a non-owner, not as not-running.
  const laterTurn: BackgroundDetachContext = { ...ownerContext(tasks, stopping!), turnId: 'turn-2' };
  assertRefusal(() => planBackgroundDetach(taskId, laterTurn), 'background-detach-not-allowed');
});
