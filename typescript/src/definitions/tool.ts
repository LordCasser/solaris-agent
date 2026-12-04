/** Public domain tool declaration: host-authored action with optional usagePrompt and HITL approvalPolicy. */
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart } from './content.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';

/** Declared tool name shape; shared across local and MCP domain tools. */
export const TOOL_NAME = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

/** Neutral domain tool kind shape (default `'custom'`, MCP `'mcp'`). */
export const TOOL_KIND = /^[a-z][a-z0-9_.-]{0,63}$/;

/** Strict ASCII tool group identifier shape (`'default'` reserved for static core tools). */
export const TOOL_GROUP = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

export const DEFAULT_TOOL_GROUP = 'default';
export const DEFAULT_TOOL_KIND = 'custom';

export type ToolOwner = 'system' | 'registered';
export type ToolDelivery = 'eager' | 'deferred';

/** Validate one `Profile.toolPool.groups` pattern (`'*'`, exact `groupId`, or `<prefix>*`). */
export function isValidGroupPattern(pattern: unknown): pattern is string {
  if (typeof pattern !== 'string' || pattern.length === 0) return false;
  if (pattern === '*') return true;
  if (pattern.endsWith('*')) {
    const prefix = pattern.slice(0, -1);
    return TOOL_GROUP.test(prefix);
  }
  return TOOL_GROUP.test(pattern);
}

/** Match a single dynamic `groupId` against one validated pattern (never matches `'default'`). */
export function matchGroupPattern(pattern: string, groupId: string): boolean {
  if (groupId === DEFAULT_TOOL_GROUP) return false;
  if (pattern === '*') return true;
  if (pattern.endsWith('*')) return groupId.startsWith(pattern.slice(0, -1));
  return pattern === groupId;
}

/** Match a dynamic `groupId` against any pattern in `patterns`. */
export function matchAnyGroupPattern(patterns: readonly string[], groupId: string): boolean {
  if (groupId === DEFAULT_TOOL_GROUP) return false;
  return patterns.some(pattern => matchGroupPattern(pattern, groupId));
}

function patternCovers(wider: string, narrower: string): boolean {
  if (wider === narrower || wider === '*') return true;
  if (narrower === '*') return false;
  if (wider.endsWith('*')) {
    const wp = wider.slice(0, -1);
    if (narrower.endsWith('*')) return narrower.slice(0, -1).startsWith(wp);
    return narrower.startsWith(wp);
  }
  return false;
}

function intersectPatternPair(a: string, b: string): string | null {
  if (a === '*') return b;
  if (b === '*') return a;
  const aWild = a.endsWith('*');
  const bWild = b.endsWith('*');
  if (aWild && bWild) {
    const p = a.slice(0, -1);
    const q = b.slice(0, -1);
    if (p.startsWith(q)) return a;
    if (q.startsWith(p)) return b;
    return null;
  }
  if (aWild && !bWild) {
    return b.startsWith(a.slice(0, -1)) ? b : null;
  }
  if (!aWild && bWild) {
    return a.startsWith(b.slice(0, -1)) ? a : null;
  }
  return a === b ? a : null;
}

/** Deduplicate, eliminate subsumed patterns, and sort by ASCII code point ascending. */
export function canonicalizeGroupPatterns(patterns: readonly string[]): string[] {
  const unique = [...new Set(patterns)];
  const minimal = unique.filter(p => !unique.some(other => other !== p && patternCovers(other, p)));
  minimal.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return minimal;
}

/** Exact deterministic prefix-algebra intersection of two group pattern lists. */
export function intersectGroupPatterns(left: readonly string[], right: readonly string[]): string[] {
  const raw: string[] = [];
  for (const a of left) {
    for (const b of right) {
      const hit = intersectPatternPair(a, b);
      if (hit !== null) raw.push(hit);
    }
  }
  return canonicalizeGroupPatterns(raw);
}

/** Built-in Layer 7 ephemeral notice event names folded by protocol adapters. */
export const LAYER7_NOTICE_NAMES: ReadonlySet<string> = new Set([
  'task_board_notice',
  'tool_changes_notice',
]);

/** Names reserved for SDK built-in runtime tools and native runtime event symbols (aligned cross-language superset). */
export const RESERVED_TOOL_NAMES: readonly string[] = [
  'submit_turn_output',
  'read_artifact',
  'recall_context',
  'search_tools',
  'search_skills',
  'load_skill',
  'read_skill_resource',
  'conversation_spawn',
  'conversation_configure',
  'conversation_cancel',
  'conversation_terminate',
  'conversation_observe',
  'conversation_ask',
  'conversation_delegate',
  'conversation_send',
  'background_task',
  'ask_user',
  'task_board',
  'conversation_consulted',
  'conversation_inbox_delivery',
  'delegation_assigned',
  'delegation_settled',
  'compacted_context_anchor',
  'route_handoff',
  'tool_scheduling_results',
  'strict_mode_nudge',
  'task_board_settle_reminder',
  'completion_settle_feedback',
  'task_board_notice',
  'tool_changes_notice',
  'completion_gate_reminder',
  'completion_output_required',
];

/** Built-in cross-conversation collaboration tool names (canonical Segment 2 order). */
export const COLLABORATION_TOOL_NAMES: readonly string[] = [
  'conversation_spawn',
  'conversation_configure',
  'conversation_cancel',
  'conversation_terminate',
  'conversation_observe',
  'conversation_ask',
  'conversation_delegate',
  'conversation_send',
];

const TOOL_KEYS = [
  'name',
  'description',
  'parameters',
  'usagePrompt',
  'kind',
  'group',
  'delivery',
  'parse',
  'execute',
  'toModel',
  'toModelParts',
  'replay',
  'idempotent',
  'background',
  'approvalPolicy',
];

/** Read-only topology and call context supplied to domain tool `execute()`. */
export type ToolContext = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly parentConversationId: string | null;
  readonly depth: number;
  readonly profileKey: string;
  readonly turnId: string;
  readonly callId: string;
  readonly callRef: string;
  readonly name: string;
  readonly signal: AbortSignal;
  /** Optional read-only custom isolation metadata bound to this conversation (`conv:<id>.metadata`). */
  readonly conversationMetadata?: Readonly<Record<string, unknown>>;
  /** Reset the single-tool liveness watchdog timer for long-running healthy calls. */
  readonly heartbeat?: () => void;
  /** Absolute task lifetime deadline (ISO 8601) for background-eligible executions. */
  readonly expiresAt?: string;
  /** Real-time bounded progress reporter (fan-out to `watch` `tool_progress`, plus background task progress). */
  readonly reportProgress?: (summary: string) => void;
  /** One-shot readiness report of a service tool (`background.kind: 'service'`). */
  readonly ready?: (value: unknown) => void;
};

/** Context passed to dynamic `approvalPolicy` predicates prior to dispatch. */
export type ApprovalEvaluationContext = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly parentConversationId: string | null;
  readonly depth: number;
  readonly profileKey: string;
  readonly turnId: string;
  readonly callId: string;
  readonly callRef: string;
  readonly name: string;
  readonly conversationMetadata?: Readonly<Record<string, unknown>>;
};

/** Result of evaluating a dynamic `approvalPolicy` function. */
export type ApprovalDecision =
  | boolean
  | {
      readonly status: 'allow' | 'deny' | 'require_approval';
      readonly summary?: string;
      readonly reason?: string;
      readonly metadata?: Record<string, unknown>;
    };

/** Tool-level HITL approval gate policy (Layer 5). */
export type ApprovalPolicy<Args = unknown> =
  | 'never'
  | 'always'
  | ((args: Args, ctx: ApprovalEvaluationContext) => ApprovalDecision | Promise<ApprovalDecision>);

/** Background execution declaration for long-running or service tools. */
export type ToolBackground = {
  foregroundTimeoutMs?: number;
  maxLifetimeMs?: number;
  allowDetach?: boolean;
  kind?: 'service';
};

/** Default foreground window before background handoff (ms). */
export const DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS = 15_000;

/** Default maximum lifetime for a background task (ms). */
export const DEFAULT_TOOL_MAX_LIFETIME_MS = 1_800_000;

/** Built-in system tool role tag. */
export type SystemToolRole =
  | 'submit-output'
  | 'read-artifact'
  | 'recall'
  | 'search-tools'
  | 'skill-search'
  | 'skill-load'
  | 'conversation'
  | 'background-task'
  | 'ask-user'
  | 'task-board';

/** Frozen tool declaration stored in the server registry. */
export type ToolDefinition = {
  readonly name: string;
  readonly description: string;
  readonly parameters: Record<string, unknown>;
  readonly system?: SystemToolRole;
  /** Optional domain-specific prompt guidance injected into Layer 4b when active. */
  readonly usagePrompt?: string;
  /** Optional neutral tool kind (defaults to `'custom'` on surface; MCP sets `'mcp'`). */
  readonly kind?: string;
  /** Optional tool group (`'default'` for static core tools; dynamic group key otherwise). */
  readonly group?: string;
  /** Optional tool-level delivery hint (`'eager' | 'deferred'`). */
  readonly delivery?: ToolDelivery;
  readonly parse?: (value: unknown) => unknown;
  readonly execute: (args: unknown, context: ToolContext) => unknown | Promise<unknown>;
  readonly toModel?: (evidence: unknown) => string;
  readonly toModelParts?: (evidence: unknown) => readonly InputContentPart[];
  readonly replay: 'safe' | 'unsafe';
  readonly idempotent: boolean;
  readonly background?: ToolBackground;
  readonly approvalPolicy?: ApprovalPolicy<unknown>;
};

/** Host-facing declaration input for `defineTool`. */
export type ToolInput<Args = unknown, Result = unknown> = {
  readonly name: string;
  readonly description: string;
  readonly parameters: Record<string, unknown>;
  readonly usagePrompt?: string;
  readonly kind?: string;
  readonly group?: string;
  readonly delivery?: ToolDelivery;
  readonly parse?: (value: unknown) => Args;
  readonly execute: (args: Args, context: ToolContext) => Result | Promise<Result>;
  readonly toModel?: (evidence: Result) => string;
  readonly toModelParts?: (evidence: Result) => readonly InputContentPart[];
  readonly replay?: 'safe' | 'unsafe';
  readonly idempotent?: boolean;
  readonly background?: ToolBackground;
  readonly approvalPolicy?: ApprovalPolicy<Args>;
};

/** Validate and freeze a `deferredTools` name list. */
/** Whether a tool name is reserved by the SDK (exact built-in / runtime event symbol OR the `conversation_*` namespace). */
export function isReservedToolName(name: string): boolean {
  return RESERVED_TOOL_NAMES.includes(name) || name.startsWith('conversation_');
}

export function readDeferredNames(value: unknown, code = 'invalid-profile'): readonly string[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value) || value.some(item => typeof item !== 'string' || !TOOL_NAME.test(item))) {
    throw new ServiceError(code);
  }
  if (value.length === 0) return undefined;
  if (new Set(value).size !== value.length) throw new ServiceError(code);
  for (const name of value) {
    if (isReservedToolName(name)) throw new ServiceError(code);
  }
  return clone(value);
}

/** Validate one domain tool declaration and freeze its pure data fields. */
export function defineTool<Args = unknown, Result = unknown>(input: ToolInput<Args, Result>): ToolDefinition {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw new ServiceError('invalid-tool');
  onlyKeys(raw, TOOL_KEYS, 'invalid-tool');
  if (typeof raw.name !== 'string' || !TOOL_NAME.test(raw.name)) throw new ServiceError('invalid-tool');
  if (isReservedToolName(raw.name)) throw new ServiceError('reserved-tool-name', 400, { tool: raw.name });
  if (typeof raw.description !== 'string' || !raw.description) throw new ServiceError('invalid-tool');
  if (!isJsonObject(raw.parameters) || raw.parameters.type !== 'object') throw new ServiceError('invalid-tool');
  if (raw.usagePrompt !== undefined && (typeof raw.usagePrompt !== 'string' || raw.usagePrompt.trim().length === 0)) {
    throw new ServiceError('invalid-tool');
  }
  if (raw.kind !== undefined && (typeof raw.kind !== 'string' || !TOOL_KIND.test(raw.kind))) {
    throw new ServiceError('invalid-tool', 400, { field: 'kind' });
  }
  if (raw.group !== undefined && (typeof raw.group !== 'string' || !TOOL_GROUP.test(raw.group))) {
    throw new ServiceError('invalid-tool', 400, { field: 'group' });
  }
  if (raw.delivery !== undefined && raw.delivery !== 'eager' && raw.delivery !== 'deferred') {
    throw new ServiceError('invalid-tool', 400, { field: 'delivery' });
  }
  if (raw.parse !== undefined && typeof raw.parse !== 'function') throw new ServiceError('invalid-tool');
  if (typeof raw.execute !== 'function') throw new ServiceError('invalid-tool');
  if (raw.toModel !== undefined && typeof raw.toModel !== 'function') throw new ServiceError('invalid-tool');
  if (raw.toModelParts !== undefined && typeof raw.toModelParts !== 'function') throw new ServiceError('invalid-tool');
  if (raw.replay !== undefined && raw.replay !== 'safe' && raw.replay !== 'unsafe') throw new ServiceError('invalid-tool');
  if (raw.idempotent !== undefined && typeof raw.idempotent !== 'boolean') throw new ServiceError('invalid-tool');
  if (raw.approvalPolicy !== undefined
    && raw.approvalPolicy !== 'never'
    && raw.approvalPolicy !== 'always'
    && typeof raw.approvalPolicy !== 'function') {
    throw new ServiceError('invalid-tool');
  }
  const idempotent = raw.idempotent === true || raw.replay === 'safe';
  const replay: 'safe' | 'unsafe' = idempotent ? 'safe' : 'unsafe';
  const background = readToolBackground(raw.background);
  return {
    name: raw.name,
    description: raw.description,
    parameters: clone(raw.parameters),
    execute: raw.execute as ToolDefinition['execute'],
    replay,
    idempotent,
    ...(raw.usagePrompt === undefined ? {} : { usagePrompt: raw.usagePrompt.trim() }),
    ...(raw.kind === undefined ? {} : { kind: raw.kind }),
    ...(raw.group === undefined ? {} : { group: raw.group }),
    ...(raw.delivery === undefined ? {} : { delivery: raw.delivery }),
    ...(raw.parse === undefined ? {} : { parse: raw.parse as ToolDefinition['parse'] }),
    ...(raw.toModel === undefined ? {} : { toModel: raw.toModel as ToolDefinition['toModel'] }),
    ...(raw.toModelParts === undefined ? {} : { toModelParts: raw.toModelParts as ToolDefinition['toModelParts'] }),
    ...(background === undefined ? {} : { background }),
    ...(raw.approvalPolicy === undefined ? {} : { approvalPolicy: raw.approvalPolicy as ApprovalPolicy<unknown> }),
  };
}

function readDeadlineMs(value: unknown, min: number, max: number): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new ServiceError('invalid-tool');
  }
  return value;
}

function readToolBackground(value: unknown): ToolBackground | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw new ServiceError('invalid-tool');
  onlyKeys(value, ['foregroundTimeoutMs', 'maxLifetimeMs', 'allowDetach', 'kind'], 'invalid-tool');
  const foregroundTimeoutMs = readDeadlineMs(value.foregroundTimeoutMs, 100, 60_000);
  const maxLifetimeMs = readDeadlineMs(value.maxLifetimeMs, 1_000, 7_200_000);
  if (value.allowDetach !== undefined && typeof value.allowDetach !== 'boolean') throw new ServiceError('invalid-tool');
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
