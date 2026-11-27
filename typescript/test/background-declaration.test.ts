/** Background execution declaration: tool eligibility, channel experiment gate, reserved name. */
import assert from 'node:assert/strict';
import test from 'node:test';

import { defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import {
  DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
  DEFAULT_TOOL_MAX_LIFETIME_MS,
  readDeferredNames,
  RESERVED_TOOL_NAMES,
} from '../src/definitions/tool.js';
import type { InteractiveChannel, InteractiveChannelInput } from '../src/definitions/interactiveChannel.js';
import type { ToolContext, ToolDefinition, ToolInput } from '../src/definitions/tool.js';

function serviceError(error: unknown, code: string): boolean {
  return error instanceof ServiceError && error.code === code;
}

/** Declare one tool with a background value the caller controls; valid shapes come typed. */
function declareTool(background: unknown): ToolDefinition {
  return defineTool({ name: 'slow_task', description: 'Long work.', parameters: { type: 'object' }, execute: () => 1, background } as unknown as ToolInput);
}

/** Declare one interactive channel with a background value the caller controls. */
function declareChannel(background: unknown): InteractiveChannel {
  return defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', background } as unknown as InteractiveChannelInput);
}

test('a tool without a background declaration stays foreground-only', () => {
  const omitted = declareTool(undefined);
  assert.equal(omitted.background, undefined);
  assert.equal(omitted.system, undefined);
});

test('an empty tool background enables the experiment and only declared fields freeze', () => {
  assert.deepEqual(declareTool({}).background, {});
  assert.deepEqual(declareTool({ allowDetach: true }).background, { allowDetach: true });
  assert.deepEqual(declareTool({ foregroundTimeoutMs: 20000 }).background, { foregroundTimeoutMs: 20000 });
  assert.deepEqual(declareTool({ foregroundTimeoutMs: 20000, maxLifetimeMs: 40000, allowDetach: true }).background, {
    foregroundTimeoutMs: 20000,
    maxLifetimeMs: 40000,
    allowDetach: true,
  });
});

test('the declaration cross-check uses the pinned runtime defaults for omitted deadlines', () => {
  assert.equal(DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, 15000);
  assert.equal(DEFAULT_TOOL_MAX_LIFETIME_MS, 1800000);
  // The default window is 15000 ms, so a lifetime at or below it can never satisfy foreground < lifetime.
  assert.throws(() => declareTool({ maxLifetimeMs: 15000 }), (error: unknown) => serviceError(error, 'invalid-tool'));
  assert.ok(declareTool({ maxLifetimeMs: 15001 }).background);
});

test('valid tool deadlines cover the declared boundaries', () => {
  assert.deepEqual(declareTool({ foregroundTimeoutMs: 100 }).background, { foregroundTimeoutMs: 100 });
  assert.deepEqual(declareTool({ foregroundTimeoutMs: 60000 }).background, { foregroundTimeoutMs: 60000 });
  assert.deepEqual(declareTool({ maxLifetimeMs: 15001 }).background, { maxLifetimeMs: 15001 });
  assert.deepEqual(declareTool({ maxLifetimeMs: 7200000 }).background, { maxLifetimeMs: 7200000 });
});

test('malformed tool background declarations are invalid-tool', () => {
  for (const background of [5, 'background', null, [], { unknown: true }, { foregroundTimeoutMs: 99 }, { foregroundTimeoutMs: 60001 }, { foregroundTimeoutMs: 1500.5 }, { foregroundTimeoutMs: '100' }, { foregroundTimeoutMs: Number.NaN }, { maxLifetimeMs: 999 }, { maxLifetimeMs: 7200001 }, { maxLifetimeMs: 1000.5 }, { maxLifetimeMs: 1000 }, { allowDetach: 'yes' }, { foregroundTimeoutMs: 20000, maxLifetimeMs: 20000 }, { foregroundTimeoutMs: 60000, maxLifetimeMs: 60000 }, { maxLifetimeMs: 1000, foregroundTimeoutMs: 1000 }]) {
    assert.throws(() => declareTool(background), (error: unknown) => serviceError(error, 'invalid-tool'), `expected invalid-tool for ${JSON.stringify(background)}`);
  }
});

test('the frozen tool background is independent of the host object', () => {
  const declared = { allowDetach: true };
  const definition = declareTool(declared);
  declared.allowDetach = false;
  assert.deepEqual(definition.background, { allowDetach: true });
});

test('the background-task system label and context surface are part of the declaration', () => {
  const systemTool: ToolDefinition = {
    name: 'background_task',
    description: 'Reserved system tool.',
    parameters: { type: 'object' },
    system: 'background-task',
    execute: () => 1,
    sources: [],
    replay: 'unsafe',
  };
  assert.equal(systemTool.system, 'background-task');

  let reported: string | undefined;
  const context: ToolContext = {
    callRef: 'call-1',
    name: 'slow_task',
    requestId: 'request-1',
    turnId: 'turn-1',
    configurationKey: null,
    generation: 0,
    parentConversationId: null,
    signal: new AbortController().signal,
    expiresAt: '2026-01-01T00:00:00.000Z',
    reportProgress: summary => {
      reported = summary;
    },
  };
  context.reportProgress?.('halfway');
  assert.equal(reported, 'halfway');
  assert.ok(context.signal instanceof AbortSignal);
  assert.equal(context.expiresAt, '2026-01-01T00:00:00.000Z');
});

test('background_task is a reserved tool name', () => {
  assert.ok(RESERVED_TOOL_NAMES.includes('background_task'));
  assert.throws(
    () => defineTool({ name: 'background_task', description: 'x', parameters: { type: 'object' }, execute: () => 1 }),
    (error: unknown) => serviceError(error, 'reserved-tool-name'),
  );
  assert.throws(() => readDeferredNames(['background_task']), (error: unknown) => serviceError(error, 'invalid-channel'));
  assert.throws(
    () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', deferredTools: ['background_task'] }),
    (error: unknown) => serviceError(error, 'invalid-channel'),
  );
});

test('a channel without a background declaration keeps the experiment closed', () => {
  assert.equal(declareChannel(undefined).background, undefined);
});

test('an empty channel background enables the experiment and only declared fields freeze', () => {
  assert.deepEqual(declareChannel({}).background, {});
  assert.deepEqual(declareChannel({ maxTasks: 8 }).background, { maxTasks: 8 });
  assert.deepEqual(declareChannel({ allowDetach: false }).background, { allowDetach: false });
  assert.deepEqual(declareChannel({ maxTasks: 8, allowDetach: true }).background, { maxTasks: 8, allowDetach: true });
});

test('channel maxTasks covers 1..32 and rejects everything else', () => {
  assert.deepEqual(declareChannel({ maxTasks: 1 }).background, { maxTasks: 1 });
  assert.deepEqual(declareChannel({ maxTasks: 32 }).background, { maxTasks: 32 });
  for (const background of [{ maxTasks: 0 }, { maxTasks: 33 }, { maxTasks: 2.5 }, { maxTasks: '8' }, { maxTasks: Number.NaN }, { allowDetach: 'true' }, { unknown: true }, 5, null, []]) {
    assert.throws(() => declareChannel(background), (error: unknown) => serviceError(error, 'invalid-channel'), `expected invalid-channel for ${JSON.stringify(background)}`);
  }
});

test('the frozen channel background is independent of the host object', () => {
  const declared = { maxTasks: 8 };
  const channel = declareChannel(declared);
  declared.maxTasks = 1;
  assert.deepEqual(channel.background, { maxTasks: 8 });
});
