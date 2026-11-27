/** Public tool declaration: the host-authored unit of one external action. */
import { ServiceError } from '../errors/serviceError.js';
import type { Submitter } from '../session/input.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';

export type { Submitter };

/** Declared tool name shape; the same rule for every tool. */
export const TOOL_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

/** Names reserved for the SDK's own system tools. `background_task` is offered by opted-in interactive channels. */
export const RESERVED_TOOL_NAMES: readonly string[] = [
  'end',
  'read_artifact',
  'recall',
  'search_tools',
  'conversation_create',
  'conversation_observe',
  'conversation_cancel',
  'conversation_message',
  'search_skills',
  'load_skill',
  'background_task',
];

/** The four reserved names of the supervised-conversation coordination tools. */
export const COORDINATION_TOOL_NAMES: readonly string[] = [
  'conversation_create',
  'conversation_observe',
  'conversation_cancel',
  'conversation_message',
];

const TOOL_KEYS = ['name', 'description', 'parameters', 'parse', 'execute', 'toModel', 'sources', 'replay', 'background'];

/** Identity of one call, plus where its conversation sits.

    configurationKey and parentConversationId are null when the owning
    conversation has none. These facts do not replace authorization.

    `submitter` and `sessionId` are present together only when the frozen main
    turn had exactly one included external input and that input carried a
    trusted submitter. Other calls omit both keys. */
export type ToolContext = {
  callRef: string;
  name: string;
  requestId: string;
  turnId: string;
  configurationKey: string | null;
  generation: number;
  parentConversationId: string | null;
  submitter?: Submitter;
  sessionId?: string;
  /** Cancellation signal of one admitted background execution; absent for foreground calls. */
  signal?: AbortSignal;
  /** Absolute task lifetime deadline (ISO 8601), fixed before a background-eligible execution starts. */
  expiresAt?: string;
  /** Optional progress reporter for one admitted background execution. */
  reportProgress?: (summary: string) => void;
  /** One-shot readiness report of a service start (`background.kind: 'service'`); absent otherwise.

      The host calls it once the started process is actually usable, with the
      start result (for example a reachable URL). It resolves the foreground
      start; `execute` still runs until the real process exits. A second call,
      or one after a stop, an exit or the start window, is ignored. */
  ready?: (value: unknown) => void;
};

/** The tool facts one authorization check carries.

    `arguments` is what the action actually uses: a dispatch's prepared
    snapshot, or an evidence read's own prepared arguments. A host decides on
    the value that will run, never on the model's raw string. */
export type ToolAccess = { name: string; arguments: unknown };

/** The frozen declaration `defineTool` returns; callbacks are erased to unknown. */
export type ToolDefinition = {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
  system?: 'end' | 'read-artifact' | 'recall' | 'search' | 'conversation' | 'skill-search' | 'skill-load' | 'background-task';
  parse?: (value: unknown) => unknown;
  execute: (args: unknown, context: ToolContext) => unknown | Promise<unknown>;
  toModel?: (evidence: unknown) => string;
  sources: readonly string[];
  replay: 'safe' | 'unsafe';
  background?: ToolBackground;
};

/** The background execution declaration of one tool; absence keeps it foreground-only.

    `foregroundTimeoutMs` bounds the foreground window before one handoff and
    accepts 100..60000; `maxLifetimeMs` bounds the whole task lifetime from
    dispatch and accepts 1000..7200000. An omitted deadline takes the runtime
    default below, and the effective window must stay shorter than the
    effective lifetime. `allowDetach` admits a later `background_task(detach)`
    ownership transfer; omission declines it. `kind: 'service'` declares a
    long-lived process: `foregroundTimeoutMs` becomes the start window the
    host has to call `context.ready(value)` within, and `execute` must stay
    pending until the process really exits. The frozen shape keeps only the
    declared fields; defaults are applied by the runtime, not stored here. */
export type ToolBackground = {
  foregroundTimeoutMs?: number;
  maxLifetimeMs?: number;
  allowDetach?: boolean;
  kind?: 'service';
};

/** The foreground window a background-eligible tool gets when it omits `foregroundTimeoutMs`. */
export const DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS = 15000;

/** The task lifetime a background-eligible tool gets when it omits `maxLifetimeMs`. */
export const DEFAULT_TOOL_MAX_LIFETIME_MS = 1800000;

/** The host-facing declaration shape; generics only type the two callbacks. */
export type ToolInput<Args = unknown, Result = unknown> = {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
  parse?: (value: unknown) => Args;
  execute: (args: Args, context: ToolContext) => Result | Promise<Result>;
  toModel?: (evidence: Result) => string;
  sources?: readonly string[];
  replay?: 'safe' | 'unsafe';
  background?: ToolBackground;
};

/** Freeze one `deferredTools` list. Omission and `[]` both mean every ordinary tool is shown.

    Duplicates, malformed names and system names are `invalid-channel`.
    Whether the name is registered and inside the position's static ceiling
    is an assembly check: this reader does not see the registry. */
export function readDeferredNames(value: unknown): readonly string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !TOOL_NAME.test(item))) {
    throw new ServiceError('invalid-channel');
  }
  if (value.length === 0) return undefined;
  if (new Set(value).size !== value.length) throw new ServiceError('invalid-channel');
  for (const name of value) {
    if (RESERVED_TOOL_NAMES.includes(name)) throw new ServiceError('invalid-channel');
  }
  return clone(value);
}

/** Validate one tool declaration and freeze it with its defaults. */
export function defineTool<Args, Result>(input: ToolInput<Args, Result>): ToolDefinition {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-tool');
  onlyKeys(raw, TOOL_KEYS, 'invalid-tool');
  if (typeof raw.name !== 'string' || !TOOL_NAME.test(raw.name)) throw new ServiceError('invalid-tool');
  if (RESERVED_TOOL_NAMES.includes(raw.name)) throw new ServiceError('reserved-tool-name');
  if (typeof raw.description !== 'string' || !raw.description) throw new ServiceError('invalid-tool');
  if (!isJsonObject(raw.parameters)) throw new ServiceError('invalid-tool');
  if (raw.parameters.type !== 'object') throw new ServiceError('invalid-tool');
  if (raw.parse !== undefined && typeof raw.parse !== 'function') throw new ServiceError('invalid-tool');
  if (typeof raw.execute !== 'function') throw new ServiceError('invalid-tool');
  if (raw.toModel !== undefined && typeof raw.toModel !== 'function') throw new ServiceError('invalid-tool');
  const definition: ToolDefinition = {
    name: raw.name,
    description: raw.description,
    parameters: clone(raw.parameters),
    execute: raw.execute as ToolDefinition['execute'],
    sources: readSources(raw.sources),
    replay: raw.replay === 'safe' ? 'safe' : 'unsafe',
  };
  if (raw.parse !== undefined) definition.parse = raw.parse as ToolDefinition['parse'];
  if (raw.toModel !== undefined) definition.toModel = raw.toModel as ToolDefinition['toModel'];
  const background = readToolBackground(raw.background);
  if (background !== undefined) definition.background = background;
  return definition;
}

/** Read the declared material sources; the default is no source. */
function readSources(value: unknown): readonly string[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !item)) {
    throw new ServiceError('invalid-tool');
  }
  return clone(value);
}

/** Read one declared deadline; `undefined` keeps the runtime default. */
function readDeadlineMs(value: unknown, min: number, max: number): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new ServiceError('invalid-tool');
  }
  return value;
}

/** Validate and freeze one tool's background declaration; omission keeps the tool foreground-only.

    The foreground window accepts 100..60000 ms and the lifetime accepts
    1000..7200000 ms. Omitted deadlines take the runtime defaults, and the
    effective window must stay shorter than the effective lifetime, so a
    declaration that only works under defaults the host did not choose is
    still rejected here. */
function readToolBackground(value: unknown): ToolBackground | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw new ServiceError('invalid-tool');
  onlyKeys(value, ['foregroundTimeoutMs', 'maxLifetimeMs', 'allowDetach', 'kind'], 'invalid-tool');
  const foregroundTimeoutMs = readDeadlineMs(value.foregroundTimeoutMs, 100, 60000);
  const maxLifetimeMs = readDeadlineMs(value.maxLifetimeMs, 1000, 7200000);
  if (value.allowDetach !== undefined && typeof value.allowDetach !== 'boolean') throw new ServiceError('invalid-tool');
  // The kind is a closed union: only a declared service is accepted here.
  if (value.kind !== undefined && value.kind !== 'service') throw new ServiceError('invalid-tool');
  const foreground = foregroundTimeoutMs ?? DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS;
  const lifetime = maxLifetimeMs ?? DEFAULT_TOOL_MAX_LIFETIME_MS;
  if (foreground >= lifetime) throw new ServiceError('invalid-tool');
  const background: ToolBackground = {};
  if (foregroundTimeoutMs !== undefined) background.foregroundTimeoutMs = foregroundTimeoutMs;
  if (maxLifetimeMs !== undefined) background.maxLifetimeMs = maxLifetimeMs;
  if (value.allowDetach !== undefined) background.allowDetach = value.allowDetach;
  if (value.kind !== undefined) background.kind = 'service';
  return clone(background);
}
