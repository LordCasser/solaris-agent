/** Declarative Profile contract: completion policy, retention, scheduling, HITL, compaction, TaskBoard, and 3-tier quotas. */
import { ServiceError } from '../errors/serviceError.js';
import type { Usage } from './content.js';
import type { TaskBoardItemInput, TaskBoardRecord } from './taskBoard.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';
import {
  isReasoningEffort,
  optionalNonNegativeInt,
  optionalPositiveInt,
  PROFILE_ID,
  type ReasoningEffort,
} from './configOptions.js';
import { splitModel } from './provider.js';
import {
  isValidSkillId,
  isValidSkillPattern,
  type SkillDisclosurePolicy,
} from './skill.js';
import {
  isReservedToolName,
  isValidGroupPattern,
  readDeferredNames,
  TOOL_NAME,
  type ApprovalPolicy,
  type ToolDelivery,
} from './tool.js';

export type CompletionMode = 'open' | 'strict' | 'collaborative';

export type RetentionPolicy = 'persistent' | 'ephemeral';

export type ToolPoolMode = 'locked' | 'dynamic';

export type ToolDiscoveryMode = 'auto' | 'always';

export type SidebandToolsMode = 'inherit' | 'disabled';

/** Profile-level neutral tool pool policy (defaults to `mode: 'locked'`). */
export type ToolPoolOptions = {
  readonly mode?: ToolPoolMode;
  readonly groups?: readonly string[];
  readonly dynamicDelivery?: ToolDelivery;
  readonly discovery?: ToolDiscoveryMode;
};

/** Context passed to host `CompletionPolicy.validate(candidate, ctx)`. */
export type TurnValidationContext = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly parentConversationId: string | null;
  readonly depth: number;
  readonly profileKey: string;
  readonly turnId: string;
  readonly callRef: string;
  readonly conversationMetadata?: Readonly<Record<string, unknown>>;
  readonly signal: AbortSignal;
};

/** Verdict returned by host `CompletionPolicy.validate`. Supports both `accepted` and `ok` spellings. */
export type ValidationVerdict =
  | { readonly accepted: true; readonly normalizedOutput?: unknown }
  | { readonly accepted: false; readonly feedback: string; readonly code?: string }
  | { readonly ok: true; readonly normalizedOutput?: unknown }
  | { readonly ok: false; readonly feedback: string; readonly code?: string };

/** Candidate turn output inspected by `CompletionPolicy.onBeforeSettle` / `settlePresets`. */
export type SettleCandidate<TOutput = unknown> =
  | {
      readonly kind: 'reply';
      readonly text: string;
      readonly model: string;
      readonly responseRef: string;
    }
  | {
      readonly kind: 'contract';
      readonly output: TOutput;
    };

/** Zero-mutation sideband probe options exposed inside `TurnSettleContext`. */
export type SettleProbeOptions = {
  readonly prompt: string;
  readonly outputSchema?: Record<string, unknown>;
  readonly model?: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly toolsMode?: SidebandToolsMode;
  readonly signal?: AbortSignal;
};

/** Result of invoking `ctx.probe(...)` inside `TurnSettleContext`. */
export type SettleProbeResult<TProbe = string> = {
  readonly output: TProbe;
  readonly rawText: string;
  readonly snapshotSeq: number;
  readonly requestRef: string;
  readonly usage?: Usage;
};

/** Read-only context supplied to `CompletionPolicy.onBeforeSettle` and `settlePresets[preset]`. */
export type TurnSettleContext<TOutput = unknown> = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly parentConversationId: string | null;
  readonly depth: number;
  readonly profileKey: string;
  readonly turnId: string;
  readonly candidate: SettleCandidate<TOutput>;
  readonly bounceCount: number;
  readonly maxSettleBounces: number;
  readonly preset: string | null;
  readonly conversationMetadata?: Readonly<Record<string, unknown>>;
  readonly taskBoard: TaskBoardRecord | null;
  readonly probe: <TProbe = string>(options: SettleProbeOptions) => Promise<SettleProbeResult<TProbe>>;
  readonly signal: AbortSignal;
};

/** Decision returned by `CompletionPolicy.onBeforeSettle` / `settlePresets[preset]`. */
export type SettleDecision<TOutput = unknown> =
  | { readonly action: 'settle'; readonly normalizedOutput?: TOutput }
  | { readonly action: 'continue'; readonly feedback: string; readonly source?: string }
  | { readonly action: 'pause'; readonly reason?: string };

export type SettlePolicyFn<TOutput = unknown> = (
  ctx: TurnSettleContext<TOutput>,
) => SettleDecision<TOutput> | Promise<SettleDecision<TOutput>>;

export type CompletionSettleOptions<TOutput = unknown> = {
  readonly onBeforeSettle?: SettlePolicyFn<TOutput>;
  readonly settlePresets?: Readonly<Record<string, SettlePolicyFn<TOutput>>>;
  readonly maxSettleBounces?: number;
};

/** Three-mode turn completion contract with universal optional `CompletionGate` settle policies. */
export type CompletionPolicy<TOutput = unknown> =
  | ({ readonly mode: 'open' } & CompletionSettleOptions<TOutput>)
  | ({
      readonly mode: 'strict' | 'collaborative';
      readonly outputSchema: Record<string, unknown>;
      readonly validate?: (
        candidate: TOutput,
        ctx: TurnValidationContext,
      ) => ValidationVerdict | Promise<ValidationVerdict>;
    } & CompletionSettleOptions<TOutput>);

/** Cross-conversation read visibility scope for a conversation's optional `TaskBoard`. */
export type TaskBoardVisibility = 'self' | 'ancestors' | 'tree';

/** Progressive configuration options for per-conversation `TaskBoard`. */
export type TaskBoardOptions = {
  readonly visibility?: TaskBoardVisibility;
  readonly staleStepsReminder?: number;
  readonly requireCleanOnSettle?: boolean;
  readonly maxItems?: number;
};

export type NormalizedTaskBoardConfig = {
  readonly visibility: TaskBoardVisibility;
  readonly staleStepsReminder: number;
  readonly requireCleanOnSettle: boolean;
  readonly maxItems: number;
};

/** Conversation-level HITL interaction and bounded timeout options (Layer 5). */
export type HumanInteractionOptions = {
  readonly allowAskUser?: boolean;
  readonly askTimeoutMs?: number;
  readonly onAskTimeout?: 'return_timeout_notice' | 'fail_tool';
  readonly approvalTimeoutMs?: number;
  readonly onApprovalTimeout?: 'deny_and_fail';
  readonly approvalPolicy?: ApprovalPolicy;
};

/** Unified single-mode async tool scheduling options (Layer 2). */
export type ToolSchedulingOptions = {
  readonly maxConcurrentTools?: number;
  readonly serialTools?: readonly string[];
};

/** Background service and task table options. */
export type BackgroundOptions = {
  readonly maxTasks?: number;
  readonly allowDetach?: boolean;
};

export type SkillInheritancePolicy = 'none' | 'intersect';

/** Sub-conversation delegation and tree-communication options. */
export type DelegationOptions = {
  readonly allowedProfiles?: readonly string[];
  readonly maxDepth: number;
  readonly maxOpenChildren: number;
  readonly defaultRetention?: RetentionPolicy;
  readonly allowCommunication?: boolean;
  readonly allowConfigure?: boolean;
  readonly inheritSkills?: SkillInheritancePolicy;
};

/** Read-only context supplied to `AgentServerOptions.resolveSpawn(ctx)` outside `commitMutex`. */
export type SpawnResolveContext = {
  readonly sessionId: string;
  readonly parentConversationId: string;
  readonly parentProfileId: string;
  readonly parentModel: string;
  readonly parentEffort: ReasoningEffort | null;
  readonly parentMetadata?: Readonly<Record<string, unknown>>;
  readonly parentPinnedSkills: readonly string[];
  readonly parentInstructionPreset: string | null;
  readonly childConversationId: string;
  readonly profileId: string;
  readonly requestedModel?: string;
  readonly requestedEffort?: ReasoningEffort | null;
  readonly requestedSkills?: readonly string[];
  readonly signal: AbortSignal;
};

/** Host override returned by `AgentServerOptions.resolveSpawn(ctx)`.
 *  - Top-level `null` / `undefined`: use all default rules (inherit `parentMetadata`, base skills, no preset/tasks).
 *  - Inside object: omitted `metadata` inherits `parentMetadata`; `metadata: null` clears metadata.
 *  - `model`: omitted retains requested/default; `null` is rejected (`400 invalid-spawn-resolution`).
 *  - `effort`: omitted retains requested/default; `null` clears effort explicitly; string overrides.
 *  - `maxOutputTokens`: omitted/`null` falls back to clamped profile default; positive integer overrides. */
export type SpawnResolution = {
  readonly metadata?: Record<string, unknown> | null;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string | null;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
};

export type ResolveSpawn = (
  ctx: SpawnResolveContext,
) => SpawnResolution | null | undefined | Promise<SpawnResolution | null | undefined>;

/** Pure declarative knowledge and skill selector options (references server-level `HostSurface.skills`). */
export type KnowledgeOptions = {
  readonly staticText?: string;
  readonly defaultSkills?: readonly string[];
  readonly allowedSkills?: readonly string[];
  readonly disclosure?: SkillDisclosurePolicy;
  readonly catalogBudgetTokens?: number | null;
};

/** Context compaction options (Layer 4). */
export type CompactionOptions = {
  readonly prompt?: string;
  readonly backgroundTriggerRatio?: number;
  readonly blockingLimitRatio?: number;
  readonly model?: string;
  readonly toolsMode?: SidebandToolsMode;
  readonly maxOutputTokens?: number;
  readonly effort?: ReasoningEffort;
};

/** Bounded local recall pagination and projection-time `<unit_spine>` options (Layer 4). */
export type RecallOptions = {
  /** Max UTF-8 serialized JSON bytes per `recall_context` response page. Default: `16_384`. Range: `[2_048, 65_536]`. */
  readonly maxPageBytes?: number;
  /** Max UTF-8 bytes allocated to `<unit_spine>` per compacted anchor (`0` disables `<unit_spine>`). Default: `2_048`. Range: `[0, 8_192]`. */
  readonly spineMaxBytes?: number;
};

/** Context budget, compaction, recall, and dynamic tool output limit options. */
export type ContextOptions = {
  readonly headroomTokens?: number;
  readonly compaction?: CompactionOptions;
  readonly recall?: RecallOptions;
  /** Fraction of active model `contextTokens` allocated per single tool output. Default: `0.10`. Range: `(0, 0.5]`. */
  readonly toolOutputContextRatio?: number;
  /** Hard per-tool output byte ceiling (also overrides default fallback when smaller). Default: `262_144`. Range: `[4_096, 262_144]`. */
  readonly maxToolOutputBytes?: number;
};

/** Tier 1: per-turn soft autonomy budgets (auto-reset to 0 whenever conversation returns to 'idle'). */
export type TurnQuotaOptions = {
  readonly maxTurnSteps?: number;
  readonly maxTurnModelCalls?: number;
  readonly maxTurnToolCalls?: number;
  readonly turnDurationMs?: number;
  readonly maxQueuedInputs?: number;
};

/** Tier 2: per-step liveness watchdogs. */
export type WatchdogOptions = {
  readonly streamIdleTimeoutMs?: number;
  readonly toolExecutionTimeoutMs?: number;
};

/** Bounded in-step automatic retry policy for retryable model protocol failures. */
export type ModelRetryOptions = {
  /** Total attempts per frozen model request (1 disables automatic retries). Default: 4. Range: 1..=10. */
  readonly maxAttempts?: number;
  /** Base backoff delay before the first retry in ms (0 allows instant deterministic tests). Default: 500. Range: 0..=60_000. */
  readonly initialDelayMs?: number;
  /** Maximum backoff delay cap in ms (effective maxDelayMs must be >= effective initialDelayMs). Default: 30_000. Range: 0..=300_000. */
  readonly maxDelayMs?: number;
  /** Whether to retry after >= 1 preview delta was emitted on the failed attempt. Default: true. */
  readonly retryOnMidStream?: boolean;
};

/** Fully resolved canonical 4-field model retry policy. */
export type NormalizedModelRetryPolicy = {
  readonly maxAttempts: number;
  readonly initialDelayMs: number;
  readonly maxDelayMs: number;
  readonly retryOnMidStream: boolean;
};

/** Tier 3: optional cumulative session token watermark (parks in Paused(quota_paused), never destroys session). */
export type SessionLimitOptions = {
  readonly maxSessionTokens?: number;
};

export type ProfileLimits = TurnQuotaOptions & WatchdogOptions & SessionLimitOptions & {
  readonly modelRetry?: ModelRetryOptions;
};

/** Model catalog bindings for a Profile. */
export type ProfileModelsOptions = {
  readonly default: string;
  readonly allowed?: readonly string[];
  readonly defaultEffort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
};

/** Declarative Profile definition. Pure data fields are frozen; `completion.validate` stays an explicit callback slot. */
export type ProfileDefinition<TOutput = unknown> = {
  readonly id: string;
  readonly instructions: string;
  readonly instructionPresets?: Readonly<Record<string, string>>;
  readonly models: ProfileModelsOptions;
  readonly tools: readonly string[];
  readonly deferredTools?: readonly string[];
  readonly toolPool?: ToolPoolOptions;
  readonly completion: CompletionPolicy<TOutput>;
  readonly retention: RetentionPolicy;
  readonly delegation?: DelegationOptions;
  readonly toolScheduling?: ToolSchedulingOptions;
  readonly background?: BackgroundOptions;
  readonly humanInteraction?: HumanInteractionOptions;
  readonly knowledge?: KnowledgeOptions;
  readonly context?: ContextOptions;
  readonly taskBoard?: NormalizedTaskBoardConfig;
  readonly limits: ProfileLimits;
};

export type ProfileInput<TOutput = unknown> = {
  readonly id: string;
  readonly instructions: string;
  readonly instructionPresets?: Readonly<Record<string, string>>;
  readonly models: ProfileModelsOptions;
  readonly tools?: readonly string[];
  readonly deferredTools?: readonly string[];
  readonly toolPool?: ToolPoolOptions;
  readonly completion?: CompletionPolicy<TOutput>;
  readonly retention?: RetentionPolicy;
  readonly delegation?: DelegationOptions;
  readonly toolScheduling?: ToolSchedulingOptions;
  readonly background?: BackgroundOptions;
  readonly humanInteraction?: HumanInteractionOptions;
  readonly knowledge?: KnowledgeOptions;
  readonly context?: ContextOptions;
  readonly taskBoard?: boolean | TaskBoardOptions;
  readonly limits?: ProfileLimits;
};

export const DEFAULT_ASK_TIMEOUT_MS = 300_000;
export const DEFAULT_APPROVAL_TIMEOUT_MS = 300_000;
export const DEFAULT_BACKGROUND_TRIGGER_RATIO = 0.75;
export const DEFAULT_BLOCKING_LIMIT_RATIO = 0.95;
export const DEFAULT_MAX_SETTLE_BOUNCES = 5;
export const DEFAULT_TASK_BOARD_VISIBILITY: TaskBoardVisibility = 'tree';
export const DEFAULT_TASK_BOARD_STALE_STEPS = 4;
export const DEFAULT_TASK_BOARD_MAX_ITEMS = 24;
export const DEFAULT_MODEL_RETRY_MAX_ATTEMPTS = 4;
export const DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS = 500;
export const DEFAULT_MODEL_RETRY_MAX_DELAY_MS = 30_000;
export const DEFAULT_MODEL_RETRY_ON_MID_STREAM = true;
export const MAX_MODEL_RETRY_ATTEMPTS = 10;
export const MAX_MODEL_RETRY_INITIAL_DELAY_MS = 60_000;
export const MAX_MODEL_RETRY_MAX_DELAY_MS = 300_000;

export const TOOL_OUTPUT_BYTES_PER_TOKEN = 4;
export const DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO = 0.10;
export const MAX_TOOL_OUTPUT_CONTEXT_RATIO = 0.50;
export const MIN_TOOL_OUTPUT_BYTES = 8_192;
export const MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES = 4_096;
export const MAX_TOOL_OUTPUT_BYTES = 262_144;
export const DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES = 65_536;
export const BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES = 393_216;
export const MIN_BATCH_PER_CALL_OUTPUT_BYTES = 1_024;
export const ERROR_CONTENT_MAX_BYTES = 8_192;

export const DEFAULT_RECALL_MAX_PAGE_BYTES = 16_384;
export const MIN_RECALL_MAX_PAGE_BYTES = 2_048;
export const MAX_RECALL_MAX_PAGE_BYTES = 65_536;
export const DEFAULT_RECALL_SPINE_MAX_BYTES = 2_048;
export const MAX_RECALL_SPINE_MAX_BYTES = 8_192;

const BATCH_FLOOR_MAX_BYTES = 16_384;
const MAX_BATCH_CONTEXT_RATIO = 0.30;

/** Resolve the dynamic single-tool serialized output byte limit from active model `contextTokens` and optional `Profile.context` tuning. */
export function resolveSingleToolOutputLimit(
  contextTokens?: number,
  profileContext?: ContextOptions,
): number {
  const ratio = profileContext?.toolOutputContextRatio ?? DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO;
  const ceiling = profileContext?.maxToolOutputBytes ?? MAX_TOOL_OUTPUT_BYTES;
  if (typeof contextTokens === 'number' && Number.isSafeInteger(contextTokens) && contextTokens > 0) {
    const windowBytes = contextTokens * TOOL_OUTPUT_BYTES_PER_TOKEN;
    const floorBytes = Math.max(
      MIN_BATCH_PER_CALL_OUTPUT_BYTES,
      Math.min(MIN_TOOL_OUTPUT_BYTES, ceiling, windowBytes),
    );
    const raw = Math.floor(contextTokens * ratio * TOOL_OUTPUT_BYTES_PER_TOKEN);
    return Math.min(ceiling, Math.max(floorBytes, raw));
  }
  return Math.min(ceiling, DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES);
}

/** Resolve the per-call serialized tool output byte limit for a batch of `batchSize` parallel calls (default `1`). */
export function resolveToolOutputLimit(
  contextTokens?: number,
  profileContext?: ContextOptions,
  batchSize = 1,
): number {
  const singleLimit = resolveSingleToolOutputLimit(contextTokens, profileContext);
  const k = Number.isSafeInteger(batchSize) && batchSize > 1 ? batchSize : 1;
  if (k <= 1) return singleLimit;
  const ratio = profileContext?.toolOutputContextRatio ?? DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO;
  const ceiling = profileContext?.maxToolOutputBytes ?? MAX_TOOL_OUTPUT_BYTES;
  let batchCap: number;
  if (typeof contextTokens === 'number' && Number.isSafeInteger(contextTokens) && contextTokens > 0) {
    const windowBytes = contextTokens * TOOL_OUTPUT_BYTES_PER_TOKEN;
    const batchFloor = Math.max(
      MIN_BATCH_PER_CALL_OUTPUT_BYTES,
      Math.min(BATCH_FLOOR_MAX_BYTES, ceiling * k, windowBytes),
    );
    const batchRatio = Math.min(ratio * 2.0, MAX_BATCH_CONTEXT_RATIO);
    batchCap = Math.min(
      BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
      Math.max(batchFloor, Math.floor(contextTokens * batchRatio * TOOL_OUTPUT_BYTES_PER_TOKEN)),
    );
  } else {
    batchCap = BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES;
  }
  const perCallShare = Math.max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, Math.floor(batchCap / k));
  return Math.min(singleLimit, perCallShare);
}

const PROFILE_KEYS = [
  'id',
  'instructions',
  'instructionPresets',
  'models',
  'tools',
  'deferredTools',
  'toolPool',
  'completion',
  'retention',
  'delegation',
  'toolScheduling',
  'background',
  'humanInteraction',
  'knowledge',
  'context',
  'taskBoard',
  'limits',
];

function invalidProfile(details?: Record<string, unknown>): ServiceError {
  return new ServiceError('invalid-profile', 400, details);
}

function readUniqueNames(value: unknown, allowEmpty = true): readonly string[] {
  if (!Array.isArray(value)) throw invalidProfile();
  if (!allowEmpty && value.length === 0) throw invalidProfile();
  const seen = new Set<string>();
  const out: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string' || !TOOL_NAME.test(item) || seen.has(item)) throw invalidProfile();
    seen.add(item);
    out.push(item);
  }
  return out;
}

function readModels(value: unknown): ProfileModelsOptions {
  if (!isJsonObject(value)) throw invalidProfile({ field: 'models' });
  onlyKeys(value, ['default', 'allowed', 'defaultEffort', 'maxOutputTokens'], 'invalid-profile');
  try {
    splitModel(value.default);
  } catch {
    throw invalidProfile({ field: 'models.default' });
  }
  const def = value.default as string;
  let allowed: readonly string[] | undefined;
  if (value.allowed !== undefined) {
    if (!Array.isArray(value.allowed) || value.allowed.length === 0) throw invalidProfile({ field: 'models.allowed' });
    const seen = new Set<string>();
    const list: string[] = [];
    for (const item of value.allowed) {
      try {
        splitModel(item);
      } catch {
        throw invalidProfile({ field: 'models.allowed' });
      }
      if (seen.has(item as string)) throw invalidProfile({ field: 'models.allowed' });
      seen.add(item as string);
      list.push(item as string);
    }
    if (!seen.has(def)) throw invalidProfile({ field: 'models.allowed', reason: 'default-not-in-allowed' });
    allowed = list;
  }
  let defaultEffort: ReasoningEffort | undefined;
  if (value.defaultEffort !== undefined) {
    if (!isReasoningEffort(value.defaultEffort)) throw invalidProfile({ field: 'models.defaultEffort' });
    defaultEffort = value.defaultEffort;
  }
  const maxOutputTokens = optionalPositiveInt(value.maxOutputTokens, 'invalid-profile');
  return clone({
    default: def,
    ...(allowed === undefined ? {} : { allowed }),
    ...(defaultEffort === undefined ? {} : { defaultEffort }),
    ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
  });
}

function readSettleOptions<TOutput>(value: Record<string, unknown>): CompletionSettleOptions<TOutput> {
  if (value.onBeforeSettle !== undefined && typeof value.onBeforeSettle !== 'function') {
    throw invalidProfile({ field: 'completion.onBeforeSettle' });
  }
  let settlePresets: Record<string, SettlePolicyFn<TOutput>> | undefined;
  if (value.settlePresets !== undefined) {
    if (!isJsonObject(value.settlePresets)) {
      throw invalidProfile({ field: 'completion.settlePresets' });
    }
    settlePresets = {};
    for (const [key, fn] of Object.entries(value.settlePresets)) {
      if (key.trim().length === 0 || typeof fn !== 'function') {
        throw invalidProfile({ field: 'completion.settlePresets', preset: key });
      }
      settlePresets[key] = fn as SettlePolicyFn<TOutput>;
    }
  }
  const maxSettleBounces = optionalPositiveInt(value.maxSettleBounces, 'invalid-profile', 1, 64);
  return {
    ...(value.onBeforeSettle === undefined ? {} : { onBeforeSettle: value.onBeforeSettle as SettlePolicyFn<TOutput> }),
    ...(settlePresets === undefined ? {} : { settlePresets: Object.freeze(settlePresets) }),
    ...(maxSettleBounces === undefined ? {} : { maxSettleBounces }),
  };
}

function readCompletion<TOutput>(value: unknown): CompletionPolicy<TOutput> {
  if (value === undefined) return { mode: 'open' };
  if (!isJsonObject(value)) throw invalidProfile({ field: 'completion' });
  const mode = value.mode;
  if (mode === 'open') {
    onlyKeys(value, ['mode', 'onBeforeSettle', 'settlePresets', 'maxSettleBounces'], 'invalid-profile');
    return {
      mode: 'open',
      ...readSettleOptions<TOutput>(value),
    };
  }
  if (mode !== 'strict' && mode !== 'collaborative') {
    throw invalidProfile({ field: 'completion.mode' });
  }
  onlyKeys(
    value,
    ['mode', 'outputSchema', 'validate', 'onBeforeSettle', 'settlePresets', 'maxSettleBounces'],
    'invalid-profile',
  );
  if (!isJsonObject(value.outputSchema) || value.outputSchema.type !== 'object') {
    throw invalidProfile({ field: 'completion.outputSchema' });
  }
  if (value.validate !== undefined && typeof value.validate !== 'function') {
    throw invalidProfile({ field: 'completion.validate' });
  }
  return {
    mode,
    outputSchema: clone(value.outputSchema),
    ...(value.validate === undefined
      ? {}
      : { validate: value.validate as Extract<CompletionPolicy<TOutput>, { mode: 'strict' | 'collaborative' }>['validate'] }),
    ...readSettleOptions<TOutput>(value),
  };
}

function readTaskBoard(value: unknown): NormalizedTaskBoardConfig | undefined {
  if (value === undefined || value === false) return undefined;
  if (value === true) {
    return clone({
      visibility: DEFAULT_TASK_BOARD_VISIBILITY,
      staleStepsReminder: DEFAULT_TASK_BOARD_STALE_STEPS,
      requireCleanOnSettle: true,
      maxItems: DEFAULT_TASK_BOARD_MAX_ITEMS,
    });
  }
  if (!isJsonObject(value)) throw invalidProfile({ field: 'taskBoard' });
  onlyKeys(value, ['visibility', 'staleStepsReminder', 'requireCleanOnSettle', 'maxItems'], 'invalid-profile');
  const visibility = value.visibility === undefined ? DEFAULT_TASK_BOARD_VISIBILITY : value.visibility;
  if (visibility !== 'self' && visibility !== 'ancestors' && visibility !== 'tree') {
    throw invalidProfile({ field: 'taskBoard.visibility' });
  }
  const staleStepsReminder = value.staleStepsReminder === undefined
    ? DEFAULT_TASK_BOARD_STALE_STEPS
    : optionalNonNegativeInt(value.staleStepsReminder, 'invalid-profile');
  if (staleStepsReminder === undefined || staleStepsReminder > 64) {
    throw invalidProfile({ field: 'taskBoard.staleStepsReminder' });
  }
  if (value.requireCleanOnSettle !== undefined && typeof value.requireCleanOnSettle !== 'boolean') {
    throw invalidProfile({ field: 'taskBoard.requireCleanOnSettle' });
  }
  const maxItems = value.maxItems === undefined
    ? DEFAULT_TASK_BOARD_MAX_ITEMS
    : optionalPositiveInt(value.maxItems, 'invalid-profile', 1, 100);
  if (maxItems === undefined) {
    throw invalidProfile({ field: 'taskBoard.maxItems' });
  }
  return clone({
    visibility,
    staleStepsReminder,
    requireCleanOnSettle: (value.requireCleanOnSettle as boolean | undefined) ?? true,
    maxItems,
  });
}

/** Resolve effective `maxSessionTokens` watermark: explicit session override (`number` or `null`) takes precedence
 *  over the target conversation's `Profile.limits.maxSessionTokens`, while `undefined` inherits the profile default. */
export function resolveEffectiveMaxSessionTokens(
  sessionMaxTokens: number | null | undefined,
  profile: Pick<ProfileDefinition, 'limits'> | undefined,
): number | null {
  return sessionMaxTokens !== undefined ? sessionMaxTokens : (profile?.limits.maxSessionTokens ?? null);
}

/** Validate and normalize `Profile.delegation` (shared by `defineProfile` and `buildHostSurfaceSnapshot`). */
export function validateProfileDelegation(value: unknown): DelegationOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'delegation' });
  onlyKeys(
    value,
    ['allowedProfiles', 'maxDepth', 'maxOpenChildren', 'defaultRetention', 'allowCommunication', 'allowConfigure', 'inheritSkills'],
    'invalid-profile',
  );
  const maxDepth = optionalNonNegativeInt(value.maxDepth, 'invalid-profile');
  const maxOpenChildren = optionalNonNegativeInt(value.maxOpenChildren, 'invalid-profile');
  if (maxDepth === undefined || maxOpenChildren === undefined) throw invalidProfile({ field: 'delegation' });
  let allowedProfiles: readonly string[] | undefined;
  if (value.allowedProfiles !== undefined) {
    if (!Array.isArray(value.allowedProfiles)) throw invalidProfile({ field: 'delegation.allowedProfiles' });
    const seen = new Set<string>();
    const list: string[] = [];
    for (const id of value.allowedProfiles) {
      if (typeof id !== 'string' || !PROFILE_ID.test(id) || seen.has(id)) throw invalidProfile({ field: 'delegation.allowedProfiles' });
      seen.add(id);
      list.push(id);
    }
    allowedProfiles = list;
  }
  if (value.defaultRetention !== undefined && value.defaultRetention !== 'persistent' && value.defaultRetention !== 'ephemeral') {
    throw invalidProfile({ field: 'delegation.defaultRetention' });
  }
  if (value.allowCommunication !== undefined && typeof value.allowCommunication !== 'boolean') {
    throw invalidProfile({ field: 'delegation.allowCommunication' });
  }
  if (value.allowConfigure !== undefined && typeof value.allowConfigure !== 'boolean') {
    throw invalidProfile({ field: 'delegation.allowConfigure' });
  }
  if (value.inheritSkills !== undefined && value.inheritSkills !== 'none' && value.inheritSkills !== 'intersect') {
    throw invalidProfile({ field: 'delegation.inheritSkills' });
  }
  return clone({
    ...(allowedProfiles === undefined ? {} : { allowedProfiles }),
    maxDepth,
    maxOpenChildren,
    ...(value.defaultRetention === undefined ? {} : { defaultRetention: value.defaultRetention as RetentionPolicy }),
    ...(value.allowCommunication === undefined ? {} : { allowCommunication: value.allowCommunication as boolean }),
    ...(value.allowConfigure === undefined ? {} : { allowConfigure: value.allowConfigure as boolean }),
    ...(value.inheritSkills === undefined ? {} : { inheritSkills: value.inheritSkills as SkillInheritancePolicy }),
  });
}

function readToolScheduling(value: unknown): ToolSchedulingOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'toolScheduling' });
  if ('mode' in value) {
    throw invalidProfile({ field: 'toolScheduling', reason: 'legacy-scheduling-mode-removed' });
  }
  onlyKeys(value, ['maxConcurrentTools', 'serialTools'], 'invalid-profile');
  const maxConcurrentTools = optionalPositiveInt(value.maxConcurrentTools, 'invalid-profile');
  let serialTools: readonly string[] | undefined;
  if (value.serialTools !== undefined) {
    serialTools = readUniqueNames(value.serialTools, true);
    for (const name of serialTools) {
      if (isReservedToolName(name)) throw invalidProfile({ field: 'toolScheduling.serialTools' });
    }
  }
  return clone({
    ...(maxConcurrentTools === undefined ? {} : { maxConcurrentTools }),
    ...(serialTools === undefined ? {} : { serialTools }),
  });
}

function readBackground(value: unknown): BackgroundOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'background' });
  onlyKeys(value, ['maxTasks', 'allowDetach'], 'invalid-profile');
  const maxTasks = optionalPositiveInt(value.maxTasks, 'invalid-profile', 1, 32);
  if (value.allowDetach !== undefined && typeof value.allowDetach !== 'boolean') throw invalidProfile({ field: 'background.allowDetach' });
  return clone({
    ...(maxTasks === undefined ? {} : { maxTasks }),
    ...(value.allowDetach === undefined ? {} : { allowDetach: value.allowDetach as boolean }),
  });
}

function readHumanInteraction(value: unknown): HumanInteractionOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'humanInteraction' });
  onlyKeys(value, ['allowAskUser', 'askTimeoutMs', 'onAskTimeout', 'approvalTimeoutMs', 'onApprovalTimeout', 'approvalPolicy'], 'invalid-profile');
  if (value.allowAskUser !== undefined && typeof value.allowAskUser !== 'boolean') throw invalidProfile({ field: 'humanInteraction.allowAskUser' });
  const askTimeoutMs = optionalPositiveInt(value.askTimeoutMs, 'invalid-profile');
  const approvalTimeoutMs = optionalPositiveInt(value.approvalTimeoutMs, 'invalid-profile');
  if (value.onAskTimeout !== undefined && value.onAskTimeout !== 'return_timeout_notice' && value.onAskTimeout !== 'fail_tool') {
    throw invalidProfile({ field: 'humanInteraction.onAskTimeout' });
  }
  if (value.onApprovalTimeout !== undefined && value.onApprovalTimeout !== 'deny_and_fail') {
    throw invalidProfile({ field: 'humanInteraction.onApprovalTimeout' });
  }
  const approvalPolicy = value.approvalPolicy;
  if (
    approvalPolicy !== undefined
    && approvalPolicy !== 'never'
    && approvalPolicy !== 'always'
    && typeof approvalPolicy !== 'function'
  ) {
    throw invalidProfile({ field: 'humanInteraction.approvalPolicy' });
  }
  const out: HumanInteractionOptions = {
    ...(value.allowAskUser === undefined ? {} : { allowAskUser: value.allowAskUser as boolean }),
    ...(askTimeoutMs === undefined ? {} : { askTimeoutMs }),
    ...(value.onAskTimeout === undefined ? {} : { onAskTimeout: value.onAskTimeout as HumanInteractionOptions['onAskTimeout'] }),
    ...(approvalTimeoutMs === undefined ? {} : { approvalTimeoutMs }),
    ...(value.onApprovalTimeout === undefined ? {} : { onApprovalTimeout: value.onApprovalTimeout as HumanInteractionOptions['onApprovalTimeout'] }),
    ...(approvalPolicy === undefined ? {} : { approvalPolicy: approvalPolicy as ApprovalPolicy }),
  };
  return out;
}

function readKnowledge(value: unknown): KnowledgeOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'knowledge' });
  // Explicitly reject removed v0.8 disk-scanning keys (`skillsDirectory`, `onDemandSkills`, `discoverableSkills`).
  onlyKeys(value, ['staticText', 'defaultSkills', 'allowedSkills', 'disclosure', 'catalogBudgetTokens'], 'invalid-profile');
  if (value.staticText !== undefined && typeof value.staticText !== 'string') {
    throw invalidProfile({ field: 'knowledge.staticText' });
  }

  let defaultSkills: readonly string[] | undefined;
  if (value.defaultSkills !== undefined) {
    if (!Array.isArray(value.defaultSkills)) throw invalidProfile({ field: 'knowledge.defaultSkills' });
    const seen = new Set<string>();
    const list: string[] = [];
    for (const item of value.defaultSkills) {
      if (!isValidSkillId(item)) throw invalidProfile({ field: 'knowledge.defaultSkills', skillId: item });
      if (!seen.has(item)) {
        seen.add(item);
        list.push(item);
      }
    }
    defaultSkills = list;
  }

  let allowedSkills: readonly string[] | undefined;
  if (value.allowedSkills !== undefined) {
    if (!Array.isArray(value.allowedSkills)) throw invalidProfile({ field: 'knowledge.allowedSkills' });
    const seen = new Set<string>();
    const list: string[] = [];
    for (const item of value.allowedSkills) {
      if (!isValidSkillPattern(item)) throw invalidProfile({ field: 'knowledge.allowedSkills', pattern: item });
      if (!seen.has(item)) {
        seen.add(item);
        list.push(item);
      }
    }
    allowedSkills = list;
  }

  let disclosure: SkillDisclosurePolicy | undefined;
  if (value.disclosure !== undefined) {
    if (value.disclosure !== 'auto' && value.disclosure !== 'inline' && value.disclosure !== 'search_only') {
      throw invalidProfile({ field: 'knowledge.disclosure' });
    }
    disclosure = value.disclosure;
  }

  let catalogBudgetTokens: number | null | undefined;
  if (value.catalogBudgetTokens !== undefined) {
    if (value.catalogBudgetTokens === null) {
      catalogBudgetTokens = null;
    } else {
      catalogBudgetTokens = optionalPositiveInt(value.catalogBudgetTokens, 'invalid-profile');
    }
  }

  return clone({
    ...(value.staticText === undefined ? {} : { staticText: value.staticText as string }),
    ...(defaultSkills === undefined ? {} : { defaultSkills }),
    ...(allowedSkills === undefined ? {} : { allowedSkills }),
    ...(disclosure === undefined ? {} : { disclosure }),
    ...(catalogBudgetTokens === undefined ? {} : { catalogBudgetTokens }),
  });
}

/** Validate optional `Profile.context` options (shared by `defineProfile` and `buildHostSurfaceSnapshot`). */
export function validateProfileContext(value: unknown): ContextOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'context' });
  onlyKeys(
    value,
    ['headroomTokens', 'compaction', 'recall', 'toolOutputContextRatio', 'maxToolOutputBytes'],
    'invalid-profile',
  );
  const headroomTokens = optionalPositiveInt(value.headroomTokens, 'invalid-profile');
  let compaction: CompactionOptions | undefined;
  if (value.compaction !== undefined) {
    const raw = value.compaction;
    if (!isJsonObject(raw)) throw invalidProfile({ field: 'context.compaction' });
    onlyKeys(
      raw,
      ['prompt', 'backgroundTriggerRatio', 'blockingLimitRatio', 'model', 'toolsMode', 'maxOutputTokens', 'effort'],
      'invalid-profile',
    );
    if (raw.prompt !== undefined && (typeof raw.prompt !== 'string' || raw.prompt.trim().length === 0)) {
      throw invalidProfile({ field: 'context.compaction.prompt' });
    }
    const bg = raw.backgroundTriggerRatio;
    const bl = raw.blockingLimitRatio;
    if (bg !== undefined && (typeof bg !== 'number' || !Number.isFinite(bg) || bg <= 0 || bg >= 1)) {
      throw invalidProfile({ field: 'context.compaction.backgroundTriggerRatio' });
    }
    if (bl !== undefined && (typeof bl !== 'number' || !Number.isFinite(bl) || bl <= 0 || bl >= 1)) {
      throw invalidProfile({ field: 'context.compaction.blockingLimitRatio' });
    }
    if ((bg ?? DEFAULT_BACKGROUND_TRIGGER_RATIO) >= (bl ?? DEFAULT_BLOCKING_LIMIT_RATIO)) {
      throw invalidProfile({ field: 'context.compaction', reason: 'background-ratio-not-below-blocking' });
    }
    if (raw.model !== undefined) {
      try {
        splitModel(raw.model);
      } catch {
        throw invalidProfile({ field: 'context.compaction.model' });
      }
    }
    if (raw.toolsMode !== undefined && raw.toolsMode !== 'inherit' && raw.toolsMode !== 'disabled') {
      throw invalidProfile({ field: 'context.compaction.toolsMode' });
    }
    let maxOutputTokens: number | undefined;
    if (raw.maxOutputTokens !== undefined) {
      if (typeof raw.maxOutputTokens !== 'number' || !Number.isSafeInteger(raw.maxOutputTokens) || raw.maxOutputTokens < 1) {
        throw invalidProfile({ field: 'context.compaction.maxOutputTokens' });
      }
      maxOutputTokens = raw.maxOutputTokens;
    }
    let effort: ReasoningEffort | undefined;
    if (raw.effort !== undefined) {
      if (!isReasoningEffort(raw.effort)) {
        throw invalidProfile({ field: 'context.compaction.effort' });
      }
      effort = raw.effort;
    }
    compaction = {
      ...(raw.prompt === undefined ? {} : { prompt: (raw.prompt as string).trim() }),
      ...(bg === undefined ? {} : { backgroundTriggerRatio: bg as number }),
      ...(bl === undefined ? {} : { blockingLimitRatio: bl as number }),
      ...(raw.model === undefined ? {} : { model: raw.model as string }),
      ...(raw.toolsMode === undefined ? {} : { toolsMode: raw.toolsMode as SidebandToolsMode }),
      ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
      ...(effort === undefined ? {} : { effort }),
    };
  }
  let recall: RecallOptions | undefined;
  if (value.recall !== undefined) {
    const raw = value.recall;
    if (!isJsonObject(raw)) throw invalidProfile({ field: 'context.recall' });
    onlyKeys(raw, ['maxPageBytes', 'spineMaxBytes'], 'invalid-profile');
    let maxPageBytes: number | undefined;
    if (raw.maxPageBytes !== undefined) {
      const m = raw.maxPageBytes;
      if (
        typeof m !== 'number'
        || !Number.isSafeInteger(m)
        || m < MIN_RECALL_MAX_PAGE_BYTES
        || m > MAX_RECALL_MAX_PAGE_BYTES
      ) {
        throw invalidProfile({ field: 'context.recall.maxPageBytes' });
      }
      maxPageBytes = m;
    }
    let spineMaxBytes: number | undefined;
    if (raw.spineMaxBytes !== undefined) {
      const s = raw.spineMaxBytes;
      if (
        typeof s !== 'number'
        || !Number.isSafeInteger(s)
        || s < 0
        || s > MAX_RECALL_SPINE_MAX_BYTES
      ) {
        throw invalidProfile({ field: 'context.recall.spineMaxBytes' });
      }
      spineMaxBytes = s;
    }
    recall = {
      ...(maxPageBytes === undefined ? {} : { maxPageBytes }),
      ...(spineMaxBytes === undefined ? {} : { spineMaxBytes }),
    };
  }
  let toolOutputContextRatio: number | undefined;
  if (value.toolOutputContextRatio !== undefined) {
    const r = value.toolOutputContextRatio;
    if (typeof r !== 'number' || !Number.isFinite(r) || r <= 0 || r > MAX_TOOL_OUTPUT_CONTEXT_RATIO) {
      throw invalidProfile({ field: 'context.toolOutputContextRatio' });
    }
    toolOutputContextRatio = r;
  }
  let maxToolOutputBytes: number | undefined;
  if (value.maxToolOutputBytes !== undefined) {
    const m = value.maxToolOutputBytes;
    if (
      typeof m !== 'number'
      || !Number.isSafeInteger(m)
      || m < MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES
      || m > MAX_TOOL_OUTPUT_BYTES
    ) {
      throw invalidProfile({ field: 'context.maxToolOutputBytes' });
    }
    maxToolOutputBytes = m;
  }
  return clone({
    ...(headroomTokens === undefined ? {} : { headroomTokens }),
    ...(compaction === undefined ? {} : { compaction }),
    ...(recall === undefined ? {} : { recall }),
    ...(toolOutputContextRatio === undefined ? {} : { toolOutputContextRatio }),
    ...(maxToolOutputBytes === undefined ? {} : { maxToolOutputBytes }),
  });
}

/** Validate optional `Profile.limits.modelRetry` options against bounds and effective delay ordering (`400 invalid-profile`). */
export function validateModelRetry(value: unknown): ModelRetryOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'limits.modelRetry' });
  onlyKeys(value, ['maxAttempts', 'initialDelayMs', 'maxDelayMs', 'retryOnMidStream'], 'invalid-profile');

  let maxAttempts: number | undefined;
  if (value.maxAttempts !== undefined) {
    if (
      typeof value.maxAttempts !== 'number'
      || !Number.isSafeInteger(value.maxAttempts)
      || value.maxAttempts < 1
      || value.maxAttempts > MAX_MODEL_RETRY_ATTEMPTS
    ) {
      throw invalidProfile({ field: 'limits.modelRetry.maxAttempts' });
    }
    maxAttempts = value.maxAttempts;
  }

  let initialDelayMs: number | undefined;
  if (value.initialDelayMs !== undefined) {
    if (
      typeof value.initialDelayMs !== 'number'
      || !Number.isSafeInteger(value.initialDelayMs)
      || value.initialDelayMs < 0
      || value.initialDelayMs > MAX_MODEL_RETRY_INITIAL_DELAY_MS
    ) {
      throw invalidProfile({ field: 'limits.modelRetry.initialDelayMs' });
    }
    initialDelayMs = value.initialDelayMs;
  }

  let maxDelayMs: number | undefined;
  if (value.maxDelayMs !== undefined) {
    if (
      typeof value.maxDelayMs !== 'number'
      || !Number.isSafeInteger(value.maxDelayMs)
      || value.maxDelayMs < 0
      || value.maxDelayMs > MAX_MODEL_RETRY_MAX_DELAY_MS
    ) {
      throw invalidProfile({ field: 'limits.modelRetry.maxDelayMs' });
    }
    maxDelayMs = value.maxDelayMs;
  }

  let retryOnMidStream: boolean | undefined;
  if (value.retryOnMidStream !== undefined) {
    if (typeof value.retryOnMidStream !== 'boolean') {
      throw invalidProfile({ field: 'limits.modelRetry.retryOnMidStream' });
    }
    retryOnMidStream = value.retryOnMidStream;
  }

  // Enforce effective delay ordering even when `maxAttempts === 1`.
  const effectiveInitial = initialDelayMs ?? DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS;
  const effectiveMax = maxDelayMs ?? DEFAULT_MODEL_RETRY_MAX_DELAY_MS;
  if (effectiveMax < effectiveInitial) {
    throw invalidProfile({ field: 'limits.modelRetry', reason: 'max-delay-below-initial' });
  }

  return clone({
    ...(maxAttempts === undefined ? {} : { maxAttempts }),
    ...(initialDelayMs === undefined ? {} : { initialDelayMs }),
    ...(maxDelayMs === undefined ? {} : { maxDelayMs }),
    ...(retryOnMidStream === undefined ? {} : { retryOnMidStream }),
  });
}

/** Resolve optional `ModelRetryOptions` into its canonical 4-field policy object. */
export function resolveModelRetryPolicy(options?: ModelRetryOptions): NormalizedModelRetryPolicy {
  return {
    maxAttempts: options?.maxAttempts ?? DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
    initialDelayMs: options?.initialDelayMs ?? DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
    maxDelayMs: options?.maxDelayMs ?? DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
    retryOnMidStream: options?.retryOnMidStream ?? DEFAULT_MODEL_RETRY_ON_MID_STREAM,
  };
}

function readLimits(value: unknown): ProfileLimits {
  if (value === undefined) return {};
  if (!isJsonObject(value)) throw invalidProfile({ field: 'limits' });
  onlyKeys(
    value,
    [
      'maxTurnSteps',
      'maxTurnModelCalls',
      'maxTurnToolCalls',
      'turnDurationMs',
      'maxQueuedInputs',
      'streamIdleTimeoutMs',
      'toolExecutionTimeoutMs',
      'maxSessionTokens',
      'modelRetry',
    ],
    'invalid-profile',
  );
  const maxTurnSteps = optionalPositiveInt(value.maxTurnSteps, 'invalid-profile');
  const maxTurnModelCalls = optionalPositiveInt(value.maxTurnModelCalls, 'invalid-profile');
  const maxTurnToolCalls = optionalPositiveInt(value.maxTurnToolCalls, 'invalid-profile');
  const turnDurationMs = optionalPositiveInt(value.turnDurationMs, 'invalid-profile');
  const maxQueuedInputs = optionalPositiveInt(value.maxQueuedInputs, 'invalid-profile');
  const streamIdleTimeoutMs = optionalPositiveInt(value.streamIdleTimeoutMs, 'invalid-profile');
  const toolExecutionTimeoutMs = optionalPositiveInt(value.toolExecutionTimeoutMs, 'invalid-profile');
  const maxSessionTokens = optionalPositiveInt(value.maxSessionTokens, 'invalid-profile');
  const modelRetry = validateModelRetry(value.modelRetry);
  return clone({
    ...(maxTurnSteps === undefined ? {} : { maxTurnSteps }),
    ...(maxTurnModelCalls === undefined ? {} : { maxTurnModelCalls }),
    ...(maxTurnToolCalls === undefined ? {} : { maxTurnToolCalls }),
    ...(turnDurationMs === undefined ? {} : { turnDurationMs }),
    ...(maxQueuedInputs === undefined ? {} : { maxQueuedInputs }),
    ...(streamIdleTimeoutMs === undefined ? {} : { streamIdleTimeoutMs }),
    ...(toolExecutionTimeoutMs === undefined ? {} : { toolExecutionTimeoutMs }),
    ...(maxSessionTokens === undefined ? {} : { maxSessionTokens }),
    ...(modelRetry === undefined ? {} : { modelRetry }),
  });
}

function readInstructionPresets(value: unknown): Readonly<Record<string, string>> | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'instructionPresets' });
  const out: Record<string, string> = {};
  for (const [key, text] of Object.entries(value)) {
    if (key === '' || typeof text !== 'string' || text === '') throw invalidProfile({ field: 'instructionPresets' });
    out[key] = text;
  }
  return clone(out);
}

/** Validate and clone optional `Profile.toolPool` policy (defaults to `'locked'`). */
export function validateProfileToolPool(value: unknown): ToolPoolOptions | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw invalidProfile({ field: 'toolPool' });
  onlyKeys(value, ['mode', 'groups', 'dynamicDelivery', 'discovery'], 'invalid-profile');
  if (value.mode !== undefined && value.mode !== 'locked' && value.mode !== 'dynamic') {
    throw invalidProfile({ field: 'toolPool.mode' });
  }
  let groups: readonly string[] | undefined;
  if (value.groups !== undefined) {
    if (!Array.isArray(value.groups)) throw invalidProfile({ field: 'toolPool.groups' });
    const seen = new Set<string>();
    const list: string[] = [];
    for (const pattern of value.groups) {
      if (!isValidGroupPattern(pattern)) {
        throw invalidProfile({ field: 'toolPool.groups', pattern });
      }
      if (!seen.has(pattern)) {
        seen.add(pattern);
        list.push(pattern);
      }
    }
    groups = list;
  }
  if (value.dynamicDelivery !== undefined && value.dynamicDelivery !== 'deferred' && value.dynamicDelivery !== 'eager') {
    throw invalidProfile({ field: 'toolPool.dynamicDelivery' });
  }
  if (value.discovery !== undefined && value.discovery !== 'auto' && value.discovery !== 'always') {
    throw invalidProfile({ field: 'toolPool.discovery' });
  }
  return clone({
    ...(value.mode === undefined ? {} : { mode: value.mode as ToolPoolMode }),
    ...(groups === undefined ? {} : { groups }),
    ...(value.dynamicDelivery === undefined ? {} : { dynamicDelivery: value.dynamicDelivery as ToolDelivery }),
    ...(value.discovery === undefined ? {} : { discovery: value.discovery as ToolDiscoveryMode }),
  });
}

/** Validate and freeze a declarative `ProfileDefinition`. */
export function defineProfile<TOutput = unknown>(input: ProfileInput<TOutput>): ProfileDefinition {
  const raw = input as unknown;
  if (!isJsonObject(raw)) throw invalidProfile();
  onlyKeys(raw, PROFILE_KEYS, 'invalid-profile');
  if (typeof raw.id !== 'string' || !PROFILE_ID.test(raw.id)) throw invalidProfile({ field: 'id' });
  if (typeof raw.instructions !== 'string') throw invalidProfile({ field: 'instructions' });
  const instructionPresets = readInstructionPresets(raw.instructionPresets);
  const models = readModels(raw.models);
  const tools = raw.tools === undefined ? [] : readUniqueNames(raw.tools, true);
  for (const name of tools) {
    if (isReservedToolName(name)) throw invalidProfile({ field: 'tools', tool: name });
  }
  const deferredTools = readDeferredNames(raw.deferredTools, 'invalid-profile');
  if (deferredTools !== undefined) {
    const allowed = new Set(tools);
    for (const name of deferredTools) {
      if (!allowed.has(name)) throw invalidProfile({ field: 'deferredTools', tool: name });
    }
  }
  const toolPool = validateProfileToolPool(raw.toolPool);
  const completion = readCompletion<unknown>(raw.completion);
  const retention = raw.retention === undefined ? 'persistent' : raw.retention;
  if (retention !== 'persistent' && retention !== 'ephemeral') throw invalidProfile({ field: 'retention' });
  const delegation = validateProfileDelegation(raw.delegation);
  const toolScheduling = readToolScheduling(raw.toolScheduling);
  if (toolScheduling?.serialTools !== undefined) {
    const allowed = new Set(tools);
    for (const name of toolScheduling.serialTools) {
      if (!allowed.has(name)) throw invalidProfile({ field: 'toolScheduling.serialTools', tool: name });
    }
  }
  const background = readBackground(raw.background);
  const humanInteraction = readHumanInteraction(raw.humanInteraction);
  const knowledge = readKnowledge(raw.knowledge);
  const context = validateProfileContext(raw.context);
  const taskBoard = readTaskBoard(raw.taskBoard);
  const limits = readLimits(raw.limits);

  return {
    id: raw.id,
    instructions: raw.instructions,
    ...(instructionPresets === undefined ? {} : { instructionPresets }),
    models,
    tools: [...tools],
    ...(deferredTools === undefined ? {} : { deferredTools }),
    ...(toolPool === undefined ? {} : { toolPool }),
    completion,
    retention,
    ...(delegation === undefined ? {} : { delegation }),
    ...(toolScheduling === undefined ? {} : { toolScheduling }),
    ...(background === undefined ? {} : { background }),
    ...(humanInteraction === undefined ? {} : { humanInteraction }),
    ...(knowledge === undefined ? {} : { knowledge }),
    ...(context === undefined ? {} : { context }),
    ...(taskBoard === undefined ? {} : { taskBoard }),
    limits,
  };
}
