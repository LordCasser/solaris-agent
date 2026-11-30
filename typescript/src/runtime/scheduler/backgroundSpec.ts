/** Built-in `background_task` specification and argument parser (on-demand mounted for background/service tools). */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { isUuid } from '../../util/ids.js';
import { isJsonObject } from '../../util/json.js';
import { oversizedRaw } from '../tools/arguments.js';

/** Return outbound tool schemas untouched (zero business-tool schema tax). */
export function projectSchedulingSchema(tools: readonly ModelTool[]): readonly ModelTool[] {
  return tools;
}

/** Validate the 1 MiB raw argument bound and preserve the provider's exact argument bytes. */
export function splitSchedulingArguments(raw: string): { raw: string; queueId?: undefined; forceSerial: false } {
  if (oversizedRaw(raw)) throw new ServiceError('tool-arguments-too-large');
  return { raw, forceSerial: false };
}

export type BackgroundArguments =
  | { action: 'status'; taskId: string }
  | { action: 'cancel'; taskId: string }
  | { action: 'detach'; taskId: string }
  | { action: 'list' }
  | {
      action: 'wait';
      taskIds: readonly string[];
      mode: 'any' | 'all';
      until: 'progress' | 'terminal';
      timeoutMs: number;
    };

const WAIT_TIMEOUT_MIN_MS = 100;
const WAIT_TIMEOUT_MAX_MS = 60_000;
const WAIT_TIMEOUT_DEFAULT_MS = 30_000;

const PARAMETERS = {
  type: 'object',
  properties: {
    action: { type: 'string', enum: ['status', 'list', 'wait', 'cancel', 'detach'] },
    taskId: { type: 'string', description: 'One task id; required for status, cancel and detach.' },
    taskIds: {
      type: 'array',
      items: { type: 'string' },
      description: 'Array of distinct task ids for wait (never use singular taskId for wait). Example: {"action":"wait","taskIds":["<id>"],"mode":"any","until":"terminal"}.',
    },
    mode: { type: 'string', enum: ['any', 'all'], description: 'wait: release on "all" (default) or "any" qualifying target.' },
    until: { type: 'string', enum: ['progress', 'terminal'], description: 'wait: release on "terminal" (default) or "progress".' },
    timeoutMs: { type: 'integer', description: 'wait: own timeout in ms (100..60000, default 30000).' },
  },
  required: ['action'],
};

export const BACKGROUND_TASK_TOOL: ToolDefinition = {
  name: 'background_task',
  description:
    'Manage long-running background tasks and services owned by this conversation. '
    + 'Use action "status" | "cancel" | "detach" with {action, taskId}, action "list" with {action:"list"}, '
    + 'or action "wait" with {"action":"wait","taskIds":["<taskId>"],"mode":"any","until":"terminal","timeoutMs":30000}. '
    + 'wait runs on the zero-slot SuspendWait lane and never cancels running tasks on timeout.',
  parameters: PARAMETERS,
  system: 'background-task',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

export function parseBackgroundArguments(value: unknown, maxTasks: number): BackgroundArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  const keys = Object.keys(value);
  if (value.action === 'list') {
    if (keys.length !== 1) throw new ServiceError('invalid-arguments');
    return { action: 'list' };
  }
  if (value.action === 'wait') return parseWait(value, keys, maxTasks);
  if (value.action === 'status' || value.action === 'cancel' || value.action === 'detach') {
    if (!sameKeys(keys, ['action', 'taskId']) || !isUuid(value.taskId)) throw new ServiceError('invalid-arguments');
    return { action: value.action, taskId: value.taskId };
  }
  throw new ServiceError('invalid-arguments');
}

const WAIT_KEYS = ['action', 'taskIds', 'mode', 'until', 'timeoutMs'];

function parseWait(value: Record<string, unknown>, keys: readonly string[], maxTasks: number): BackgroundArguments {
  if (!keys.every(key => WAIT_KEYS.includes(key))) throw new ServiceError('invalid-arguments');
  const taskIds = value.taskIds;
  if (!Array.isArray(taskIds) || taskIds.length < 1 || taskIds.length > maxTasks) throw new ServiceError('invalid-arguments');
  if (!taskIds.every((id): id is string => isUuid(id)) || new Set(taskIds).size !== taskIds.length) {
    throw new ServiceError('invalid-arguments');
  }
  const mode = value.mode === undefined ? 'all' : value.mode;
  const until = value.until === undefined ? 'terminal' : value.until;
  const timeoutMs = value.timeoutMs === undefined ? WAIT_TIMEOUT_DEFAULT_MS : value.timeoutMs;
  if ((mode !== 'any' && mode !== 'all') || (until !== 'progress' && until !== 'terminal')) {
    throw new ServiceError('invalid-arguments');
  }
  if (typeof timeoutMs !== 'number' || !Number.isInteger(timeoutMs) || timeoutMs < WAIT_TIMEOUT_MIN_MS || timeoutMs > WAIT_TIMEOUT_MAX_MS) {
    throw new ServiceError('invalid-arguments');
  }
  return { action: 'wait', taskIds, mode, until, timeoutMs };
}

function sameKeys(present: readonly string[], declared: readonly string[]): boolean {
  return present.length === declared.length && declared.every(key => present.includes(key));
}
