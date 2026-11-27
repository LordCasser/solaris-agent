/** The system background_task tool: one frozen schema, four external actions.

    Identity is the frozen schema, not the name: a historical business tool of
    the same name does not gain this identity. The runtime executes the tool
    itself — `execute` is fixed internal and never reaches the host — and it
    parses arguments through `parseBackgroundArguments` with the session's
    task cap, so the declaration carries no `parse` conversion. The parser is
    the precise contract: it rejects undeclared and cross-action fields the
    shared schema subset cannot see, and it returns a total discriminated
    union whose `wait` defaults are already applied — the snapshot the
    authorization decision and the journal both see. */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { isUuid } from '../../util/ids.js';
import { isJsonObject } from '../../util/json.js';

/** One parsed background_task call: the action with exactly its own fields.

    `wait` always carries its resolved `mode`, `until` and `timeoutMs`, so
    every variant is total and no consumer re-applies defaults. */
export type BackgroundArguments =
  | { action: 'status'; taskId: string }
  | { action: 'cancel'; taskId: string }
  | { action: 'detach'; taskId: string }
  | {
      action: 'wait';
      taskIds: readonly string[];
      mode: 'any' | 'all';
      until: 'progress' | 'terminal';
      timeoutMs: number;
    };

/** `wait`'s own window: 100 ms to 60 s, defaulting to 30 s. */
const WAIT_TIMEOUT_MIN_MS = 100;
const WAIT_TIMEOUT_MAX_MS = 60_000;
const WAIT_TIMEOUT_DEFAULT_MS = 30_000;

/** The frozen argument schema shown to the model and declared to providers.

    The shared subset checks shape only; per-action field sets, the id shape
    and the bounds below are the parser's contract. */
const PARAMETERS = {
  type: 'object',
  properties: {
    action: { type: 'string', enum: ['status', 'wait', 'cancel', 'detach'] },
    taskId: { type: 'string', description: 'One task id; the only target field of status, cancel and detach.' },
    taskIds: { type: 'array', items: { type: 'string' }, description: 'One or more distinct task ids for wait, at most the session background capacity.' },
    mode: { type: 'string', enum: ['any', 'all'], description: 'wait: release when every target qualifies ("all", default) or when the first one does ("any").' },
    until: { type: 'string', enum: ['progress', 'terminal'], description: 'wait: release on terminal states (default) or already on the first progress report.' },
    timeoutMs: { type: 'integer', description: 'wait: own timeout in ms, 100..60000, default 30000. Expiry is a normal receipt; targets keep running.' },
  },
  required: ['action'],
  additionalProperties: false,
};

/** The system background_task tool. The batch runs it; `execute` is never the host. */
export const BACKGROUND_TASK_TOOL: ToolDefinition = {
  name: 'background_task',
  description:
    'Manage tasks this conversation handed to the background. status, cancel and detach each take exactly {action, taskId}: ' +
    'status reads a task\'s state and progress, cancel requests termination (a "stopping" reply is not yet a stopped task), ' +
    'detach moves a still-running task to Session-level completion — allowed only where the host and channel permit, and only for a task this conversation created in its own turn. ' +
    'wait takes {action, taskIds, mode?, until?, timeoutMs?} and suspends this call until its targets qualify; it never cancels anything — ' +
    'an expired timeout is a normal receipt and every target keeps running. ' +
    'mode "all" (default) waits for every target, "any" for the first; until "terminal" (default) or "progress"; timeoutMs 100..60000 ms, default 30000. ' +
    'A wait on one target until terminal returns that task\'s result; a multi-target wait returns statuses only, so collect a finished task\'s result with a single-target wait.',
  parameters: PARAMETERS,
  system: 'background-task',
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** Parse one background_task call's arguments against its action.

    `maxTasks` is the session's background capacity and bounds one wait's
    target list. Every violation is `invalid-arguments`: the receipt code is
    the whole model-facing diagnostic, so the rejected value is never echoed
    back. */
export function parseBackgroundArguments(value: unknown, maxTasks: number): BackgroundArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  const keys = Object.keys(value);
  if (value.action === 'wait') return parseWait(value, keys, maxTasks);
  if (value.action === 'status' || value.action === 'cancel' || value.action === 'detach') {
    if (!sameKeys(keys, ['action', 'taskId']) || !isUuid(value.taskId)) throw new ServiceError('invalid-arguments');
    return { action: value.action, taskId: value.taskId };
  }
  throw new ServiceError('invalid-arguments');
}

const WAIT_KEYS = ['action', 'taskIds', 'mode', 'until', 'timeoutMs'];

/** `{action, taskIds}` plus the wait options; `taskId` and unknown keys fail.

    Distinctness and the session cap are parse facts: a target list that
    duplicates an id, is empty, or exceeds the capacity is not a call the
    runtime can admit, whatever its runtime state says later. */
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

/** Whether the present keys are exactly one action's declared set. */
function sameKeys(present: readonly string[], declared: readonly string[]): boolean {
  return present.length === declared.length && declared.every(key => present.includes(key));
}
