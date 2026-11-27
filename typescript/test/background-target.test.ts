/** `requireBackgroundTarget`: who may read one background task by id, proven from committed facts alone.

    Every case here goes through the exported resolver with a committed
    record set and a conversation history the way the batch fixes them. The
    Session's live table is a Map. The real batch and Session wiring are
    verified by the batch's own suite; this file fixes the resolver's
    decisions: same turn, a committed `detach`, the creating branch, the
    main/child line, the uniform not-found answer, and the line between an
    absent task and damaged facts. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { CONVERSATION_KEY, type ConversationMessage, type ToolCallEntry } from '../src/core/conversation/conversation.js';
import type { BackgroundTaskView } from '../src/core/tool/background.js';
import { requireBackgroundTarget, type BackgroundTargetPort } from '../src/core/tool/backgroundTarget.js';
import { assistantToolCallsMessage, toolReceiptMessage, type CallRecord } from '../src/core/tool/records.js';
import { ServiceError } from '../src/errors/serviceError.js';

const TOOL = 'slow_task';
const CONTROL = 'background_task';
const WHEN = '2025-01-01T00:00:00.000Z';
const EXPIRES = '2025-01-01T00:30:00.000Z';
const CHILD_KEY = 'conversation:child:leaf';

type Scope = { requestId: string; turnId: string };

const refusal = (code: string, status: number) => (error: unknown) => error instanceof ServiceError && error.code === code && error.status === status;
const entry = (call: CallRecord): ToolCallEntry => ({ callRef: call.callRef, id: call.callRef, name: call.name, arguments: call.rawArguments });
const declaration = (index: number, calls: readonly CallRecord[], scope: Scope): ConversationMessage => assistantToolCallsMessage(index, calls.map(entry), WHEN, scope.requestId, scope.turnId);
const receipt = (index: number, call: CallRecord, scope: Scope, isError = false): ConversationMessage => toolReceiptMessage(index, call.callRef, call.name, isError ? 'denied' : '{}', isError, WHEN, scope.requestId, scope.turnId);
const input = (requestId: string, turnId: string, branchId: string): Record<string, unknown> => ({ requestId, content: requestId, status: 'included', acceptedAt: WHEN, turnId, branchId });
/** The manager's published view of `origin`: created on `branch-1` by the main conversation unless said otherwise. */
const viewOf = (origin: CallRecord, over: Partial<BackgroundTaskView['origin']> = {}, status: BackgroundTaskView['status'] = 'running'): BackgroundTaskView => ({
  origin: { taskId: origin.callRef, branchId: 'branch-1', conversationKey: CONVERSATION_KEY, turnId: origin.turnId, requestId: origin.requestId, toolName: origin.name, allowDetach: true, ...over },
  expiresAt: EXPIRES, retention: 'turn', status, notified: false,
});

function job(scope: Scope): CallRecord {
  return { ...scope, callRef: randomUUID(), name: TOOL, rawArguments: '{}', prepared: { id: 'R1' }, status: 'backgrounded', sources: ['reports'] };
}

function detachOf(target: CallRecord, scope: Scope): CallRecord {
  return { ...scope, callRef: randomUUID(), name: CONTROL, rawArguments: '{}', prepared: { action: 'detach', taskId: target.callRef }, status: 'succeeded', sources: [], backgroundOriginRefs: [target.callRef] };
}

/** The main conversation: the task and its `detach` were committed in turn one; the caller is a later turn on the same branch. */
function mainWorld() {
  const first: Scope = { requestId: 'in-1', turnId: 'turn-1' };
  const task = job(first);
  const detach = detachOf(task, first);
  const records = new Map<string, unknown>([
    [`call:${task.callRef}`, task],
    [`call:${detach.callRef}`, detach],
    ['input:in-1', input('in-1', 'turn-1', 'branch-1')],
    ['input:in-2', input('in-2', 'turn-2', 'branch-1')],
  ]);
  const messages = [declaration(1, [task], first), receipt(2, task, first), declaration(3, [detach], first), receipt(4, detach, first)];
  const views = new Map<string, BackgroundTaskView>([[task.callRef, viewOf(task)]]);
  const port = (over: Partial<BackgroundTargetPort> = {}): BackgroundTargetPort => ({
    tasks: { get: (taskId: string) => views.get(taskId) }, records, messages, branchId: 'branch-1', conversationKey: CONVERSATION_KEY, turnId: 'turn-2', ...over,
  });
  return { first, task, detach, records, messages, views, port };
}

/** A child conversation: its own turn, its own history, the parent input `in-1` as the request every call names. */
function childWorld() {
  const scope: Scope = { requestId: 'in-1', turnId: 'child-turn' };
  const task = job(scope);
  const detach = detachOf(task, scope);
  const records = new Map<string, unknown>([
    [`call:${task.callRef}`, task],
    [`call:${detach.callRef}`, detach],
    ['input:in-1', input('in-1', 'turn-1', 'branch-1')],
    [CHILD_KEY, { key: CHILD_KEY, conversationId: 'child-1', turnId: 'child-turn', requestId: 'in-1', parent: { conversationKey: CONVERSATION_KEY, conversationId: 'main', turnId: 'turn-1' } }],
  ]);
  const messages = [declaration(1, [task], scope), receipt(2, task, scope), declaration(3, [detach], scope), receipt(4, detach, scope)];
  const views = new Map<string, BackgroundTaskView>([[task.callRef, viewOf(task, { conversationKey: CHILD_KEY })]]);
  const port = (over: Partial<BackgroundTargetPort> = {}): BackgroundTargetPort => ({
    tasks: { get: (taskId: string) => views.get(taskId) }, records, messages, branchId: 'branch-1', conversationKey: CHILD_KEY, turnId: 'child-turn', ...over,
  });
  return { scope, task, detach, records, messages, views, port };
}

test('the creating turn resolves its own task with the original material and the live view', () => {
  const world = mainWorld();
  const resolved = requireBackgroundTarget(world.port({ turnId: 'turn-1' }), world.task.callRef);
  assert.equal(resolved.origin, world.task);
  assert.deepEqual(resolved.sources, ['reports']);
  assert.equal(resolved.view, world.views.get(world.task.callRef));
  // The same-turn read does not depend on any detach at all.
  world.records.delete(`call:${world.detach.callRef}`);
  world.messages.splice(2);
  assert.equal(requireBackgroundTarget(world.port({ turnId: 'turn-1' }), world.task.callRef).view?.status, 'running');
});

test('a later turn on the same branch resolves a task the main conversation detached in the creating turn', () => {
  const world = mainWorld();
  const resolved = requireBackgroundTarget(world.port(), world.task.callRef);
  assert.equal(resolved.origin.callRef, world.task.callRef);
  assert.equal(resolved.origin.prepared, world.task.prepared);
  assert.deepEqual(resolved.sources, ['reports']);
  assert.equal(resolved.view?.origin.turnId, 'turn-1');
  assert.equal(resolved.view?.origin.requestId, 'in-1');
  assert.equal(resolved.view?.origin.toolName, TOOL);
});

test('without a committed detach a later turn gets the same not-found as an unknown id', () => {
  const world = mainWorld();
  world.records.delete(`call:${world.detach.callRef}`);
  world.messages.splice(2);
  assert.throws(() => requireBackgroundTarget(world.port(), world.task.callRef), refusal('background-task-not-found', 404));
  // An unknown id, a call that never handed off and a bare non-id are that same answer.
  assert.throws(() => requireBackgroundTarget(world.port(), randomUUID()), refusal('background-task-not-found', 404));
  const plain: CallRecord = { ...world.first, callRef: randomUUID(), name: TOOL, rawArguments: '{}', prepared: { id: 'R2' }, status: 'succeeded' };
  world.records.set(`call:${plain.callRef}`, plain);
  assert.throws(() => requireBackgroundTarget(world.port(), plain.callRef), refusal('background-task-not-found', 404));
  assert.throws(() => requireBackgroundTarget(world.port(), 'not-a-task'), refusal('background-task-not-found', 404));
});

test('a detach that did not succeed, froze another target, or belongs to another turn proves nothing', () => {
  for (const shape of ['running', 'failed', 'other-target', 'later-turn'] as const) {
    const world = mainWorld();
    const { records, messages } = world;
    if (shape === 'running') {
      // Admitted but not completed: a declaration, no receipt, no frozen target.
      const running = { ...world.detach };
      delete running.backgroundOriginRefs;
      records.set(`call:${running.callRef}`, { ...running, status: 'running' });
      messages.splice(3);
    } else if (shape === 'failed') {
      const failed = { ...world.detach };
      delete failed.backgroundOriginRefs;
      records.set(`call:${failed.callRef}`, { ...failed, status: 'failed', error: { code: 'forbidden' } });
      messages[3] = receipt(4, world.detach, world.first, true);
    } else if (shape === 'other-target') {
      const other = randomUUID();
      records.set(`call:${world.detach.callRef}`, { ...world.detach, prepared: { action: 'detach', taskId: other }, backgroundOriginRefs: [other] });
    } else {
      // Paired and successful, but committed in a turn that did not create the task.
      const later: Scope = { requestId: 'in-2', turnId: 'turn-2' };
      records.set(`call:${world.detach.callRef}`, { ...world.detach, ...later });
      messages.splice(2, 2, declaration(3, [world.detach], later), receipt(4, { ...world.detach, ...later }, later));
    }
    assert.throws(() => requireBackgroundTarget(world.port(), world.task.callRef), refusal('background-task-not-found', 404), shape);
  }
});

test('a detach record without its paired receipt on this path is not a proof, and a duplicated receipt is damage', () => {
  const world = mainWorld();
  // Forged into the record set alone: the history holds no receipt for it.
  world.messages.splice(2);
  assert.throws(() => requireBackgroundTarget(world.port(), world.task.callRef), refusal('background-task-not-found', 404));
  // Forged into both: two receipts for one control call.
  const twice = mainWorld();
  twice.messages.push(receipt(5, twice.detach, twice.first));
  assert.throws(() => requireBackgroundTarget(twice.port(), twice.task.callRef), refusal('corrupt-session', 503));
});

test('a repeated successful detach of the same task stays one proof', () => {
  const world = mainWorld();
  const again = detachOf(world.task, world.first);
  world.records.set(`call:${again.callRef}`, again);
  world.messages.push(declaration(5, [again], world.first), receipt(6, again, world.first));
  const resolved = requireBackgroundTarget(world.port(), world.task.callRef);
  assert.equal(resolved.origin.callRef, world.task.callRef);
  assert.equal(resolved.view?.origin.taskId, world.task.callRef);
});

test('a forked branch sees the handoff on its ancestor path but cannot resolve the task', () => {
  const world = mainWorld();
  // The handoff, its input and the detach are all on the forked branch's path;
  // only the creating input's branch tells them apart.
  assert.equal(world.messages.some(message => message.callRef === world.task.callRef), true);
  assert.throws(() => requireBackgroundTarget(world.port({ branchId: 'branch-2' }), world.task.callRef), refusal('background-task-not-found', 404));
  assert.throws(() => requireBackgroundTarget(world.port({ branchId: 'branch-2', turnId: 'turn-1' }), world.task.callRef), refusal('background-task-not-found', 404));
  // The batch hands the journal-wide record set, so a fork made before the
  // handoff still finds its records; only this path's history is absent.
  assert.throws(() => requireBackgroundTarget(world.port({ branchId: 'branch-2', messages: [] }), world.task.callRef), refusal('background-task-not-found', 404));
  // The same id on its own branch resolves; another branch's id does not exist for it.
  const other = mainWorld();
  other.records.set('input:in-1', input('in-1', 'turn-1', 'branch-2'));
  other.views.set(other.task.callRef, viewOf(other.task, { branchId: 'branch-2' }));
  assert.throws(() => requireBackgroundTarget(other.port({ branchId: 'branch-1' }), other.task.callRef), refusal('background-task-not-found', 404));
  assert.equal(requireBackgroundTarget(other.port({ branchId: 'branch-2' }), other.task.callRef).view?.status, 'running');
});

test('the main conversation cannot reach a child task by id, and a child never crosses its own turn', () => {
  const child = childWorld();
  const main = mainWorld();
  // The child's handoff lives only in the child's history: not in main's records or messages.
  assert.throws(() => requireBackgroundTarget(main.port(), child.task.callRef), refusal('background-task-not-found', 404));
  // Main's records with the child's record but main's history: still not main's task.
  main.records.set(`call:${child.task.callRef}`, child.task);
  assert.throws(() => requireBackgroundTarget(main.port(), child.task.callRef), refusal('background-task-not-found', 404));
  // The child's own turn resolves it, under the child's identity.
  const own = requireBackgroundTarget(child.port(), child.task.callRef);
  assert.equal(own.view?.origin.conversationKey, CHILD_KEY);
  assert.deepEqual(own.sources, ['reports']);
  // A later child turn cannot, even with a succeeded detach record paired in its own history.
  assert.throws(() => requireBackgroundTarget(child.port({ turnId: 'child-turn-2' }), child.task.callRef), refusal('background-task-not-found', 404));
});

test('a proven handoff whose live task is gone resolves without a view; the caller decides what that means', () => {
  const world = mainWorld();
  world.views.clear();
  const resolved = requireBackgroundTarget(world.port(), world.task.callRef);
  assert.equal(resolved.view, undefined);
  assert.equal(resolved.origin.callRef, world.task.callRef);
  assert.deepEqual(resolved.sources, ['reports']);
  // Same for the creating turn after a cold open.
  assert.equal(requireBackgroundTarget(world.port({ turnId: 'turn-1' }), world.task.callRef).view, undefined);
});

test('a live view that does not match the committed handoff is damage, never delivered', () => {
  const world = mainWorld();
  for (const mismatch of [
    { turnId: 'turn-9' },
    { requestId: 'in-9' },
    { taskId: randomUUID() },
    { toolName: 'other_tool' },
    { conversationKey: CHILD_KEY },
    { branchId: 'branch-2' },
  ]) {
    const origin = world.views.get(world.task.callRef)!.origin;
    world.views.set(world.task.callRef, { ...viewOf(world.task), origin: { ...origin, ...mismatch } });
    assert.throws(() => requireBackgroundTarget(world.port(), world.task.callRef), refusal('corrupt-session', 503), JSON.stringify(mismatch));
  }
});

test('inconsistent committed facts stay corrupt-session instead of becoming not-found', () => {
  // The handoff's receipt is an error: not a normal handoff.
  const errored = mainWorld();
  errored.messages[1] = receipt(2, errored.task, errored.first, true);
  assert.throws(() => requireBackgroundTarget(errored.port({ turnId: 'turn-1' }), errored.task.callRef), refusal('corrupt-session', 503));
  // The creating input is gone or unreadable.
  const missing = mainWorld();
  missing.records.delete('input:in-1');
  assert.throws(() => requireBackgroundTarget(missing.port({ turnId: 'turn-1' }), missing.task.callRef), refusal('corrupt-session', 503));
  const unbranched = mainWorld();
  unbranched.records.set('input:in-1', { requestId: 'in-1', status: 'included' });
  assert.throws(() => requireBackgroundTarget(unbranched.port({ turnId: 'turn-1' }), unbranched.task.callRef), refusal('corrupt-session', 503));
  // A record whose status cannot be read is damage, not an absent task.
  const damaged = mainWorld();
  damaged.records.set(`call:${damaged.task.callRef}`, { ...damaged.task, status: 7 });
  assert.throws(() => requireBackgroundTarget(damaged.port({ turnId: 'turn-1' }), damaged.task.callRef), refusal('corrupt-session', 503));
  // The main turn's input names another turn.
  const foreign = mainWorld();
  foreign.records.set('input:in-1', input('in-1', 'turn-7', 'branch-1'));
  assert.throws(() => requireBackgroundTarget(foreign.port({ turnId: 'turn-1' }), foreign.task.callRef), refusal('corrupt-session', 503));
});

test('older records beside the handoff need no rewrite and do not disturb the resolution', () => {
  const world = mainWorld();
  // Shapes written before `sources`, `dispatchStarted`, `includedAt` or any
  // background field existed: a succeeded business call and a bare input.
  const legacy: CallRecord = { ...world.first, callRef: randomUUID(), name: 'legacy_tool', rawArguments: '{}', prepared: null, status: 'succeeded' };
  world.records.set(`call:${legacy.callRef}`, legacy);
  world.records.set('input:in-2', { requestId: 'in-2', content: 'in-2', status: 'included', acceptedAt: WHEN, turnId: 'turn-2', branchId: 'branch-1' });
  assert.equal(requireBackgroundTarget(world.port(), world.task.callRef).view?.status, 'running');
  assert.throws(() => requireBackgroundTarget(world.port(), legacy.callRef), refusal('background-task-not-found', 404));
});
