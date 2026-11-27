import assert from 'node:assert/strict';
import test from 'node:test';
import { BACKGROUND_TASK_TOOL, parseBackgroundArguments } from '../src/core/tool/backgroundSpec.js';
import { argumentViolation } from '../src/core/tool/schema.js';
import type { ToolContext } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { newRef } from '../src/util/ids.js';

const parse = (value: unknown, maxTasks = 8): unknown => parseBackgroundArguments(value, maxTasks);
const fail = (error: unknown): boolean => error instanceof ServiceError && error.code === 'invalid-arguments';

const context: ToolContext = {
  callRef: newRef(),
  name: 'background_task',
  requestId: newRef(),
  turnId: newRef(),
  configurationKey: null,
  generation: 0,
  parentConversationId: null,
};

test('the frozen declaration is one system schema for the four actions', () => {
  assert.equal(BACKGROUND_TASK_TOOL.name, 'background_task');
  assert.equal(BACKGROUND_TASK_TOOL.system, 'background-task');
  assert.equal(BACKGROUND_TASK_TOOL.parameters.type, 'object');
  assert.deepEqual(BACKGROUND_TASK_TOOL.parameters.required, ['action']);
  assert.equal(BACKGROUND_TASK_TOOL.parameters.additionalProperties, false);
  const properties = BACKGROUND_TASK_TOOL.parameters.properties as Record<string, { type: string; enum?: string[] }>;
  assert.deepEqual(properties.action.enum, ['status', 'wait', 'cancel', 'detach']);
  assert.equal(properties.taskId.type, 'string');
  assert.equal(properties.taskIds.type, 'array');
  assert.deepEqual(properties.mode.enum, ['any', 'all']);
  assert.deepEqual(properties.until.enum, ['progress', 'terminal']);
  assert.equal(properties.timeoutMs.type, 'integer');
  assert.deepEqual(BACKGROUND_TASK_TOOL.sources, []);
  assert.equal(BACKGROUND_TASK_TOOL.replay, 'unsafe');
});

test('the fixed internal callback never reaches the host', () => {
  assert.throws(() => BACKGROUND_TASK_TOOL.execute({}, context), (error: unknown): boolean => error instanceof ServiceError && error.code === 'internal-error');
});

test('single-target actions accept exactly {action, taskId} with a newRef-shaped id', () => {
  const taskId = newRef();
  for (const action of ['status', 'cancel', 'detach'] as const) {
    assert.deepEqual(parse({ action, taskId }), { action, taskId });
  }
});

test('wait fills in the documented defaults', () => {
  const taskId = newRef();
  assert.deepEqual(parse({ action: 'wait', taskIds: [taskId] }), {
    action: 'wait',
    taskIds: [taskId],
    mode: 'all',
    until: 'terminal',
    timeoutMs: 30000,
  });
});

test('wait keeps explicit options inside the bounds', () => {
  const [first, second] = [newRef(), newRef()];
  assert.deepEqual(parse({ action: 'wait', taskIds: [first, second], mode: 'any', until: 'progress', timeoutMs: 60000 }), {
    action: 'wait',
    taskIds: [first, second],
    mode: 'any',
    until: 'progress',
    timeoutMs: 60000,
  });
  const single = parse({ action: 'wait', taskIds: [first], timeoutMs: 100 }) as { timeoutMs: number };
  assert.equal(single.timeoutMs, 100);
});

test('wait target count obeys the session cap the runtime passes in', () => {
  const [first, second] = [newRef(), newRef()];
  assert.deepEqual(parse({ action: 'wait', taskIds: [first] }, 1), {
    action: 'wait',
    taskIds: [first],
    mode: 'all',
    until: 'terminal',
    timeoutMs: 30000,
  });
  assert.throws(() => parse({ action: 'wait', taskIds: [first, second] }, 1), fail);
});

test('every non-conforming input is invalid-arguments', () => {
  const id = newRef();
  const rejected: unknown[] = [
    // Not an argument object at all.
    null,
    undefined,
    7,
    'wait',
    [],
    true,
    // Missing or unknown action.
    {},
    { action: 'resume', taskId: id },
    { action: 1, taskId: id },
    // Single-target actions take exactly one uuid taskId, nothing else.
    { action: 'status' },
    { action: 'status', taskId: id, mode: 'all' },
    { action: 'status', taskId: id, taskIds: [id] },
    { action: 'cancel', taskIds: [id] },
    { action: 'detach', taskId: id, taskIds: [id] },
    { action: 'status', taskId: id, extra: 1 },
    { action: 'cancel', taskId: id.toUpperCase() },
    { action: 'status', taskId: 'call-ref-not-a-uuid' },
    { action: 'status', taskId: 42 },
    { action: 'cancel', taskId: null },
    // wait takes taskIds, never taskId, and no unknown fields.
    { action: 'wait', taskId: id },
    { action: 'wait' },
    { action: 'wait', taskIds: [] },
    { action: 'wait', taskIds: [id, id] },
    { action: 'wait', taskIds: [id, newRef(), 'x'] },
    { action: 'wait', taskIds: ['not-a-uuid'] },
    { action: 'wait', taskIds: [id, 5] },
    { action: 'wait', taskIds: id },
    { action: 'wait', taskIds: [id], mode: 'both' },
    { action: 'wait', taskIds: [id], mode: 'ANY' },
    { action: 'wait', taskIds: [id], until: 'done' },
    { action: 'wait', taskIds: [id], timeoutMs: 99 },
    { action: 'wait', taskIds: [id], timeoutMs: 60001 },
    { action: 'wait', taskIds: [id], timeoutMs: 30000.5 },
    { action: 'wait', taskIds: [id], timeoutMs: '30000' },
    { action: 'wait', taskIds: [id], timeoutMs: null },
    { action: 'wait', taskIds: [id], timeoutMs: true },
    { action: 'wait', taskIds: [id], surprise: 1 },
  ];
  for (const value of rejected) assert.throws(() => parse(value), fail, JSON.stringify(value));
});

test('parsed snapshots satisfy the frozen schema the persisted arguments answer to', () => {
  const id = newRef();
  const schema = BACKGROUND_TASK_TOOL.parameters;
  const values: unknown[] = [
    { action: 'status', taskId: id },
    { action: 'cancel', taskId: id },
    { action: 'detach', taskId: id },
    { action: 'wait', taskIds: [id], mode: 'any', until: 'progress', timeoutMs: 100 },
    parse({ action: 'wait', taskIds: [id] }),
  ];
  for (const value of values) assert.equal(argumentViolation(schema, value, 'arguments', '$'), null);
});
