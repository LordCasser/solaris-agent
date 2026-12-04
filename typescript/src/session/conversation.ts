/** ConversationHandle facade, SidebandPort wiring, peer observe projection, and unified `resolveSpawn` child delegation. */
import { isReasoningEffort, type ReasoningEffort } from '../definitions/configOptions.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ProviderProtocol } from '../llm/types.js';
import type { ActivityView } from '../observation/activity.js';
import type { ContextView } from '../observation/context.js';
import type { ToolFactsByRefsOptions, ToolFactsByRefsResult } from '../observation/facts.js';
import { projectTurns, type TurnListEntry } from '../observation/inputs.js';
import type {
  ConversationMessagesPageOptions,
  ConversationMessageSummariesOptions,
  MessagePage,
  MessagesPage,
  MessageSummaryPage,
} from '../observation/views.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  conversationChange,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  maybeResetForegroundOnClose,
  messageChange,
  messageKey,
  parseStoredMessage,
  pendingDirectiveChange,
  sessionMetaChange,
  SIDEBAND_PREFIX,
  sidebandChange,
  turnChange,
  validateConversationMetadata,
  type CompactionViewRecord,
  type ConversationRecord,
  type ReActPhase,
  type SessionMetaRecord,
  type SidebandRunRecord,
  type StoredMessage,
  type TurnRecord,
} from '../records/conversation.js';
import { loadTaskBoard, type TaskBoardItemInput, type TaskBoardRecord } from '../records/taskBoard.js';
import type { CloseSubtreeResult } from '../runtime/collaboration/close.js';
import { cancelQueuedInboxChanges, type PostEventOptions, type PostEventResult } from '../runtime/collaboration/inbox.js';
import type { ObserveItem } from '../runtime/collaboration/observe.js';
import type { SpawnArguments } from '../runtime/collaboration/spawn.js';
import { effectiveMaxOutputTokens, type ContextBudgetSnapshot } from '../runtime/context/request.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import { raceWithAbort } from '../runtime/execution/types.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { AttemptRetryWatchEvent } from '../runtime/modelRetry.js';
import type { BackgroundTasks } from '../runtime/scheduler/background.js';
import {
  runConversationProbe,
  type ProbeOptions,
  type ProbeResult,
  type SidebandOutcome,
  type SidebandPort,
  type SidebandSpec,
} from '../runtime/sideband.js';
import { canReadConversationTaskBoard } from '../runtime/taskboard.js';
import { errorContent } from '../runtime/tools/projection.js';
import { callChange, parseCall, type CallRecord } from '../runtime/tools/records.js';
import type { Change } from '../storage/journal.js';
import {
  resolveProfileAllowedSkillIds,
  resolveProfileDefaultSkillIds,
  validateExplicitSkillIds,
} from '../surface/skills.js';
import type { CommitMutex, HostSurfaceSnapshot } from '../surface/snapshot.js';
import type { ListToolsFilter, SessionToolView } from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import { cancelledAttemptChangesForConversations } from './attempts.js';
import type {
  ConfigureConversationPatch,
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
} from './directive.js';
import type { ConversationRegistry } from './registry.js';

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

export type ConversationHandle = {
  readonly id: string;
  record(): ConversationRecord;
  phase(): ReActPhase;
  directive(control: DirectiveControl, behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  followUp(messageOrBehaviors: string | readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  steer(messageOrBehaviors: string | readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  interrupt(behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  cancel(options?: DirectiveOptions): Promise<DirectiveResult>;
  configure(patch: ConfigureConversationPatch): Promise<ConversationRecord>;
  postEvent(options: PostEventOptions): Promise<PostEventResult>;
  sideband<TOutput = string>(spec: SidebandSpec<TOutput>): Promise<SidebandOutcome<TOutput>>;
  probe<TOutput = string>(options: ProbeOptions): Promise<ProbeResult<TOutput>>;
  compact(options?: CompactionRunOptions): Promise<CompactionOutcome>;
  messages(options?: { readonly limit?: number; readonly cursor?: number }): MessagePage;
  messagesPage(options?: ConversationMessagesPageOptions): MessagesPage;
  messageSummaries(options?: ConversationMessageSummariesOptions): MessageSummaryPage;
  toolFactsByRefs(callRefs: readonly string[], options?: ToolFactsByRefsOptions): ToolFactsByRefsResult;
  rawMessages(): StoredMessage[];
  turns(): TurnListEntry[];
  activity(): ActivityView;
  taskBoard(): TaskBoardRecord | null;
  contextBudget(): ContextBudgetSnapshot;
  context(): ContextView;
  listTools(filter?: ListToolsFilter): SessionToolView[];
  activeCompactionView(): CompactionViewRecord | null;
  whenIdle(): Promise<void>;
  resume(): Promise<void>;
  close(): Promise<ConversationRecord>;
};

export type ConversationHandleContext = {
  readonly registry: ConversationRegistry;
  requireOpen(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  executeDirective(
    conversationId: string,
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: DirectiveOptions,
  ): Promise<DirectiveResult>;
  configureConversation(
    conversationId: string,
    patch: ConfigureConversationPatch,
  ): Promise<ConversationRecord>;
  executePostEvent(conversationId: string, options: PostEventOptions): Promise<PostEventResult>;
  runSidebandOn<TOutput = string>(conversationId: string, spec: SidebandSpec<TOutput>): Promise<SidebandOutcome<TOutput>>;
  createSidebandPort(conversationId: string): SidebandPort;
  messages(options: { readonly conversationId: string; readonly limit?: number; readonly cursor?: number }): MessagePage;
  messagesPage(conversationId: string, options?: ConversationMessagesPageOptions): MessagesPage;
  messageSummaries(conversationId: string, options?: ConversationMessageSummariesOptions): MessageSummaryPage;
  toolFactsByRefs(
    conversationId: string,
    callRefs: readonly string[],
    options?: ToolFactsByRefsOptions,
  ): ToolFactsByRefsResult;
  turns(conversationId: string): TurnListEntry[];
  activity(conversationId: string): ActivityView;
  taskBoard(conversationId: string): TaskBoardRecord | null;
  context(conversationId: string): ContextView;
  listTools(conversationId: string, filter?: ListToolsFilter): SessionToolView[];
  activeCompactionViewOf(conversationId: string): CompactionViewRecord | null;
  resume(conversationId: string): Promise<void>;
  closeConversation(conversationId: string): Promise<ConversationRecord>;
};

/** Create a thin `ConversationHandle` bound to one conversation id. */
export function createConversationHandle(
  ctx: ConversationHandleContext,
  conversationId: string,
): ConversationHandle {
  const toBehaviors = (input: string | readonly DirectiveBehavior[]): readonly DirectiveBehavior[] =>
    typeof input === 'string' ? [{ type: 'message', content: input }] : input;

  return {
    id: conversationId,
    record: () => {
      ctx.requireOpen();
      const rec = ctx.registry.get(conversationId);
      if (rec === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
      return rec;
    },
    phase: () => {
      ctx.requireOpen();
      return ctx.ensureDriver(conversationId).phase;
    },
    directive: (control, behaviors, options) => ctx.executeDirective(conversationId, control, behaviors, options),
    followUp: (input, options) => ctx.executeDirective(conversationId, 'followUp', toBehaviors(input), options),
    steer: (input, options) => ctx.executeDirective(conversationId, 'steer', toBehaviors(input), options),
    interrupt: (behaviors, options) => ctx.executeDirective(conversationId, 'interrupt', behaviors ?? [], options),
    cancel: options => ctx.executeDirective(conversationId, 'cancel', [], options),
    configure: patch => ctx.configureConversation(conversationId, patch),
    postEvent: options => ctx.executePostEvent(conversationId, options),
    sideband: spec => ctx.runSidebandOn(conversationId, spec),
    probe: options => runConversationProbe(ctx.createSidebandPort(conversationId), options),
    compact: options => ctx.ensureDriver(conversationId).compactNow(options),
    messages: options => ctx.messages({ conversationId, ...options }),
    messagesPage: options => ctx.messagesPage(conversationId, options),
    messageSummaries: options => ctx.messageSummaries(conversationId, options),
    toolFactsByRefs: (callRefs, options) => ctx.toolFactsByRefs(conversationId, callRefs, options),
    rawMessages: () => {
      ctx.requireOpen();
      return loadConversationMessages(ctx.getBranchRecords(), conversationId);
    },
    turns: () => ctx.turns(conversationId),
    activity: () => ctx.activity(conversationId),
    taskBoard: () => ctx.taskBoard(conversationId),
    contextBudget: () => {
      ctx.requireOpen();
      return ctx.ensureDriver(conversationId).currentContextBudget();
    },
    context: () => ctx.context(conversationId),
    listTools: filter => ctx.listTools(conversationId, filter),
    activeCompactionView: () => {
      ctx.requireOpen();
      return ctx.activeCompactionViewOf(conversationId);
    },
    whenIdle: async () => {
      while (true) {
        await ctx.ensureDriver(conversationId).whenIdle();
        if (!ctx.isClosing(conversationId)) return;
        await new Promise(resolve => setTimeout(resolve, 10));
      }
    },
    resume: () => ctx.resume(conversationId),
    close: () => ctx.closeConversation(conversationId),
  };
}

/** Build a peer observation snapshot for `conversation_observe`, respecting TaskBoard visibility rules. */
export function buildObserveItem(
  params: {
    readonly registry: ConversationRegistry;
    readonly branchRecords: ReadonlyMap<string, unknown>;
    readonly surface: HostSurfaceSnapshot;
  },
  callerId: string,
  cid: string,
): ObserveItem | undefined {
  const { registry, branchRecords, surface } = params;
  const rec = registry.peek(cid);
  if (rec === undefined) return undefined;
  const convTurns = projectTurns(branchRecords, cid);
  const lastTurn = convTurns.at(-1);
  let lastAssistantContent: string | undefined;
  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    const slots = metaView.messagesForConversation(cid);
    for (let i = slots.length - 1; i >= 0; i -= 1) {
      const slot = slots[i]!;
      if (slot.meta.role !== 'assistant' || slot.meta.contentBytes === 0) continue;
      if (slot.meta.preview.trim().length === 0) {
        const key = messageKey(cid, slot.meta.index);
        const raw = branchRecords.get(key);
        if (raw === undefined) continue;
        const parsed = parseStoredMessage(key, cid, raw);
        if (parsed.content.trim().length > 0) {
          lastAssistantContent = parsed.content;
          break;
        }
        continue;
      }
      const key = messageKey(cid, slot.meta.index);
      const raw = branchRecords.get(key);
      if (raw === undefined) continue;
      const parsed = parseStoredMessage(key, cid, raw);
      if (parsed.content.trim().length > 0) {
        lastAssistantContent = parsed.content;
        break;
      }
    }
  } else {
    const msgs = loadConversationMessages(branchRecords, cid);
    const lastAssistant = [...msgs].reverse().find(m => m.role === 'assistant' && m.content.trim().length > 0);
    lastAssistantContent = lastAssistant?.content;
  }
  const callerConv = registry.peek(callerId);
  const canSeeBoard = canReadConversationTaskBoard({
    callerId,
    targetId: cid,
    callerProfile: callerConv === undefined ? undefined : surface.profiles.get(callerConv.profileKey),
    targetProfile: surface.profiles.get(rec.profileKey),
    isDescendant: (anc, tgt) => registry.isDescendant(anc, tgt),
  });
  const effectiveEffort = resolveEffectiveEffort(rec.activeBinding);
  const board = canSeeBoard ? loadTaskBoard(branchRecords, cid) : null;
  return {
    conversationId: rec.conversationId,
    parentId: rec.parentId,
    profileKey: rec.profileKey,
    model: rec.activeBinding.model,
    ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
    lifecycle: rec.lifecycle,
    acceptsSend: rec.lifecycle !== 'closed',
    ...(rec.closedAt === undefined ? {} : { closedAt: rec.closedAt }),
    ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
    ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
    activeTurnId: rec.activeTurnId,
    ...(lastTurn === undefined ? {} : { lastTurnStatus: lastTurn.status }),
    ...(lastTurn !== undefined && lastTurn.status === 'completed' ? { lastTurnOutput: lastTurn.output } : {}),
    ...(lastTurn !== undefined && lastTurn.status === 'failed'
      ? { lastTurnError: { code: lastTurn.code } }
      : {}),
    ...(lastAssistantContent === undefined ? {} : { lastAssistantPreview: lastAssistantContent.slice(0, 200) }),
    ...(board === null
      ? {}
      : {
          activeHeadline: board.activeHeadline,
          taskBoard: clone(board.summary),
        }),
  };
}

export type SidebandPortContext = {
  readonly protocol: ProviderProtocol;
  readonly sessionSignal: AbortSignal;
  readonly artifactsDir: string;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly inFlightSidebands: Set<string>;
  isClosing(conversationId: string): boolean;
  getSurface(): HostSurfaceSnapshot;
  resolveCredential(credentialRef: string): string | Promise<string>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  currentBranchId(): string;
  activeCompactionViewOf(conversationId: string): CompactionViewRecord | null;
  commitInternal(changes: readonly Change[]): number;
  onAttemptRetry?(event: AttemptRetryWatchEvent): void;
};

/** Wire a conversation-scoped `SidebandPort` for `sideband()`, `probe()`, and `conversation_ask`. */
export function createSidebandPort(
  ctx: SidebandPortContext,
  conversationId: string,
): SidebandPort {
  const conv = ctx.registry.peek(conversationId);
  if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
  const initialSurface = ctx.getSurface();
  const initialProfile = initialSurface.profiles.get(conv.profileKey);
  if (initialProfile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

  return {
    conversationId,
    protocol: ctx.protocol,
    sessionSignal: ctx.sessionSignal,
    artifactsDir: ctx.artifactsDir,
    streamIdleTimeoutMs: initialProfile.limits.streamIdleTimeoutMs,
    modelRetry: initialProfile.limits.modelRetry,
    headroomTokens: initialProfile.context?.headroomTokens,
    captureSnapshot: () => ctx.ensureDriver(conversationId).captureSidebandSnapshot(),
    resolveModel: (overrideModel, overrideMaxOut, overrideEffort, kind, explicitFlags) => {
      const liveConv = ctx.registry.peek(conversationId) ?? conv;
      const liveSurface = ctx.getSurface();
      const profile = liveSurface.profiles.get(liveConv.profileKey) ?? initialProfile;
      const allowed = new Set<string>(profile.models.allowed ?? [profile.models.default]);
      allowed.add(profile.models.default);
      if (kind === 'compaction' && profile.context?.compaction?.model !== undefined) {
        allowed.add(profile.context.compaction.model);
      }
      if (overrideModel !== undefined) {
        if (typeof overrideModel !== 'string' || overrideModel.length === 0) {
          throw new ServiceError('invalid-arguments', 400, { field: 'model' });
        }
        if (!allowed.has(overrideModel)) {
          throw new ServiceError('model-not-allowed', 400, {
            model: overrideModel,
            allowedModels: [...allowed],
          });
        }
      }
      const modelKey = overrideModel ?? liveConv.activeBinding.model;
      const binding = liveSurface.modelCatalog.get(modelKey);
      if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: modelKey });
      const supportedEfforts: readonly ReasoningEffort[] = binding.entry.reasoningEfforts ?? [];

      let maxOut: number;
      let effort: ReasoningEffort | undefined;

      if (kind === 'compaction') {
        if (explicitFlags?.maxOutputTokens === true) {
          if (
            typeof overrideMaxOut !== 'number'
            || !Number.isSafeInteger(overrideMaxOut)
            || overrideMaxOut < 1
            || overrideMaxOut > binding.entry.maxOutputTokens
          ) {
            throw new ServiceError('invalid-sampling', 400, {
              maxOutputTokens: overrideMaxOut,
              limit: binding.entry.maxOutputTokens,
            });
          }
          maxOut = effectiveMaxOutputTokens(binding.entry, overrideMaxOut, binding.provider);
        } else if (overrideMaxOut !== undefined) {
          const clamped = Math.min(overrideMaxOut, binding.entry.maxOutputTokens);
          maxOut = effectiveMaxOutputTokens(binding.entry, clamped, binding.provider);
        } else {
          const defaultCompactionMaxOut = Math.min(
            32_768,
            binding.entry.maxOutputTokens,
            Math.max(1_024, Math.floor(binding.entry.contextTokens / 4)),
          );
          maxOut = effectiveMaxOutputTokens(binding.entry, defaultCompactionMaxOut, binding.provider);
        }

        // Compaction NEVER inherits main conversation's `effort`!
        if (explicitFlags?.effort === true) {
          if (typeof overrideEffort !== 'string') {
            throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
          }
          if (!isReasoningEffort(overrideEffort) || !supportedEfforts.includes(overrideEffort)) {
            throw new ServiceError('effort-not-allowed', 400, {
              model: modelKey,
              effort: overrideEffort,
              supportedEfforts: [...supportedEfforts],
            });
          }
          effort = overrideEffort;
        } else if (overrideEffort !== undefined) {
          // Profile-configured compaction effort: auto-degrade cleanly if active model doesn't support it.
          if (isReasoningEffort(overrideEffort) && supportedEfforts.includes(overrideEffort)) {
            effort = overrideEffort;
          }
        }
      } else {
        if (overrideMaxOut !== undefined) {
          if (
            typeof overrideMaxOut !== 'number'
            || !Number.isSafeInteger(overrideMaxOut)
            || overrideMaxOut < 1
            || overrideMaxOut > binding.entry.maxOutputTokens
          ) {
            throw new ServiceError('invalid-sampling', 400, {
              maxOutputTokens: overrideMaxOut,
              limit: binding.entry.maxOutputTokens,
            });
          }
        }
        const requestedMaxOut = overrideMaxOut ?? liveConv.activeBinding.maxOutputTokens;
        maxOut = effectiveMaxOutputTokens(
          binding.entry,
          requestedMaxOut,
          binding.provider,
        );
        if (overrideEffort !== undefined) {
          if (typeof overrideEffort !== 'string') {
            throw new ServiceError('invalid-arguments', 400, { field: 'effort' });
          }
          if (!isReasoningEffort(overrideEffort) || !supportedEfforts.includes(overrideEffort)) {
            throw new ServiceError('effort-not-allowed', 400, {
              model: modelKey,
              effort: overrideEffort,
              supportedEfforts: [...supportedEfforts],
            });
          }
          effort = overrideEffort;
        } else {
          const inheritedEffort = liveConv.activeBinding.effort ?? undefined;
          if (inheritedEffort !== undefined && (overrideModel === undefined || supportedEfforts.includes(inheritedEffort))) {
            effort = inheritedEffort;
          }
        }
      }

      return {
        model: binding.model,
        wireModel: binding.entry.wireModelId ?? binding.entry.id,
        provider: binding.provider,
        entry: binding.entry,
        maxOutputTokens: maxOut,
        ...(effort === undefined ? {} : { effort }),
      };
    },
    resolveSecret: async provider => await ctx.resolveCredential(provider.auth.credentialRef),
    runWithCommitLock: fn => ctx.commitMutex.run(fn),
    currentConversation: () => ctx.registry.get(conversationId),
    isClosing: () => ctx.isClosing(conversationId),
    isClosed: () => ctx.registry.peek(conversationId)?.lifecycle === 'closed',
    currentBranchId: () => ctx.currentBranchId(),
    currentCompactionView: () => ctx.activeCompactionViewOf(conversationId),
    commitChanges: changes => ctx.commitInternal(changes),
    onSidebandStart: runId => {
      ctx.inFlightSidebands.add(runId);
    },
    onSidebandEnd: runId => {
      ctx.inFlightSidebands.delete(runId);
    },
    ...(ctx.onAttemptRetry === undefined ? {} : { onAttemptRetry: ev => ctx.onAttemptRetry?.(ev) }),
    onCommitted: updatedConv => {
      if (updatedConv !== null) {
        ctx.registry.adoptConversation(updatedConv);
        ctx.drivers.get(conversationId)?.notifyBoundary();
      }
    },
  };
}

export type SpawnChildContext = {
  readonly sessionId: string;
  readonly sessionSignal: AbortSignal;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly pendingSpawnIds: Set<string>;
  readonly pendingSpawnProfiles: Map<string, string>;
  readonly pendingSpawnModels: Map<string, { readonly profileKey: string; readonly model: string }>;
  readonly pendingSpawnCountsByParent: Map<string, number>;
  readonly resolveSpawn?: ResolveSpawn;
  requireOpen(): void;
  isClosing(conversationId: string): boolean;
  getSurface(): HostSurfaceSnapshot;
  currentBranchId(): string;
  currentSeq(): number;
  commitInternal(changes: readonly Change[]): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

type ParsedSpawnResolution = {
  readonly metadataOverride: 'inherit' | 'clear' | 'set';
  readonly metadata?: Record<string, unknown>;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly model?: string;
  readonly effortOverride: 'inherit' | 'clear' | 'set';
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokensOverride: 'inherit' | 'clear' | 'set';
  readonly maxOutputTokens?: number;
};

const SPAWN_RESOLUTION_KEYS = new Set([
  'metadata',
  'skills',
  'instructionPreset',
  'initialTasks',
  'model',
  'effort',
  'maxOutputTokens',
]);

function parseRawSpawnResolution(raw: unknown): ParsedSpawnResolution {
  if (raw === null || raw === undefined) {
    return { metadataOverride: 'inherit', effortOverride: 'inherit', maxOutputTokensOverride: 'inherit' };
  }
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-spawn-resolution', 400, { reason: 'resolution-must-be-object' });
  }
  for (const key of Object.keys(raw)) {
    if (!SPAWN_RESOLUTION_KEYS.has(key)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: key });
    }
  }

  let metadataOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let metadata: Record<string, unknown> | undefined;
  if (Object.hasOwn(raw, 'metadata') && raw.metadata !== undefined) {
    if (raw.metadata === null) {
      metadataOverride = 'clear';
    } else if (!isJsonObject(raw.metadata)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'metadata' });
    } else {
      metadataOverride = 'set';
      metadata = validateConversationMetadata(raw.metadata);
    }
  }

  let skills: readonly string[] | undefined;
  if (Object.hasOwn(raw, 'skills') && raw.skills !== undefined) {
    if (!Array.isArray(raw.skills) || raw.skills.some(s => typeof s !== 'string')) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'skills' });
    }
    skills = [...(raw.skills as string[])];
  }

  let instructionPreset: string | undefined;
  if (Object.hasOwn(raw, 'instructionPreset') && raw.instructionPreset !== undefined && raw.instructionPreset !== null) {
    if (typeof raw.instructionPreset !== 'string' || raw.instructionPreset.length === 0) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'instructionPreset' });
    }
    instructionPreset = raw.instructionPreset;
  }

  let initialTasks: readonly TaskBoardItemInput[] | undefined;
  if (Object.hasOwn(raw, 'initialTasks') && raw.initialTasks !== undefined) {
    if (!Array.isArray(raw.initialTasks)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'initialTasks' });
    }
    initialTasks = raw.initialTasks as readonly TaskBoardItemInput[];
  }

  let model: string | undefined;
  if (Object.hasOwn(raw, 'model') && raw.model !== undefined) {
    if (typeof raw.model !== 'string' || raw.model.length === 0) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'model' });
    }
    model = raw.model;
  }

  let effortOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let effort: ReasoningEffort | undefined;
  if (Object.hasOwn(raw, 'effort') && raw.effort !== undefined) {
    if (raw.effort === null) {
      effortOverride = 'clear';
    } else if (typeof raw.effort === 'string' && raw.effort.length > 0) {
      effortOverride = 'set';
      effort = raw.effort as ReasoningEffort;
    } else {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'effort' });
    }
  }

  let maxOutputTokensOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let maxOutputTokens: number | undefined;
  if (Object.hasOwn(raw, 'maxOutputTokens') && raw.maxOutputTokens !== undefined) {
    if (raw.maxOutputTokens === null) {
      maxOutputTokensOverride = 'clear';
    } else if (typeof raw.maxOutputTokens === 'number' && Number.isSafeInteger(raw.maxOutputTokens)) {
      maxOutputTokensOverride = 'set';
      maxOutputTokens = raw.maxOutputTokens;
    } else {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'maxOutputTokens' });
    }
  }

  return {
    metadataOverride,
    ...(metadata === undefined ? {} : { metadata }),
    ...(skills === undefined ? {} : { skills }),
    ...(instructionPreset === undefined ? {} : { instructionPreset }),
    ...(initialTasks === undefined ? {} : { initialTasks }),
    ...(model === undefined ? {} : { model }),
    effortOverride,
    ...(effort === undefined ? {} : { effort }),
    maxOutputTokensOverride,
    ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
  };
}

function dedupPreserveOrder(items: Iterable<string>): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const item of items) {
    if (!seen.has(item)) {
      seen.add(item);
      out.push(item);
    }
  }
  return out;
}

/** Two-phase short-lock child spawn protocol with `resolveSpawn`, `inheritSkills`, Phase-2 live re-validation,
 *  cancel-signal racing, incremental profile skill materialization, and atomic `finally` slot release. */
export async function spawnChildConversation(
  ctx: SpawnChildContext,
  parentId: string,
  turnId: string,
  callRef: string,
  args: SpawnArguments,
  signal: AbortSignal,
): Promise<{ conversation: ConversationRecord; turnId: string }> {
  const childConversationId = args.conversationId ?? `conv_${newRef().slice(0, 12)}`;
  const effectiveSignal = AbortSignal.any([signal, ctx.sessionSignal]);

  let reservationHeld = false;
  const releaseReservationLocked = (): void => {
    if (!reservationHeld) return;
    reservationHeld = false;
    ctx.pendingSpawnIds.delete(childConversationId);
    ctx.pendingSpawnProfiles.delete(childConversationId);
    ctx.pendingSpawnModels.delete(childConversationId);
    const cur = ctx.pendingSpawnCountsByParent.get(parentId) ?? 0;
    if (cur <= 1) ctx.pendingSpawnCountsByParent.delete(parentId);
    else ctx.pendingSpawnCountsByParent.set(parentId, cur - 1);
  };

  // Phase 1 (holding `commitMutex`): pre-validate topology, delegation, requested model/effort/skills, and reserve slot/ID.
  const resolveContext = await ctx.commitMutex.run(async (): Promise<SpawnResolveContext> => {
    ctx.requireOpen();
    if (effectiveSignal.aborted) {
      throw new ServiceError('cancelled');
    }
    const parentConv = ctx.registry.peek(parentId);
    if (parentConv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
    }
    if (parentConv.lifecycle === 'closed' || ctx.isClosing(parentId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: parentId });
    }
    if (parentConv.lifecycle !== 'active' || parentConv.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }
    const hasRequestedEffort = Object.hasOwn(args, 'effort') && args.effort !== undefined;
    // Dry-run topology, depth, maxActiveChildren, allowedProfiles, toolPool, model/effort, and ID uniqueness.
    const dryPrepared = ctx.registry.prepareCreate({
      conversationId: childConversationId,
      parentId,
      profileId: args.profileId,
      ...(args.model === undefined ? {} : { model: args.model }),
      ...(hasRequestedEffort ? { effort: args.effort } : {}),
      retention: args.retention,
      tools: args.tools,
      allowAskUser: args.allowAskUser,
      remainingDepth: args.remainingDepth,
      reservedIds: ctx.pendingSpawnIds,
      reservedChildCount: ctx.pendingSpawnCountsByParent.get(parentId) ?? 0,
      createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
      branchId: ctx.currentBranchId(),
    });

    const surface = ctx.getSurface();
    const parentProfile = surface.profiles.get(parentConv.profileKey);

    // Validate model-requested `skills` strictly against `surface.skills` (`skill-not-registered`)
    // and `parentVisibleSkills ∩ childAllowedSkills` (`skill-not-allowed`) BEFORE `resolveSpawn`.
    if (args.skills !== undefined) {
      const parentVisible = parentProfile === undefined
        ? new Set<string>()
        : new Set(resolveProfileAllowedSkillIds(parentProfile, surface.skills));
      const childProfile = surface.profiles.get(args.profileId)!;
      const childAllowed = new Set(resolveProfileAllowedSkillIds(childProfile, surface.skills));
      const intersection = new Set([...parentVisible].filter(id => childAllowed.has(id)));
      validateExplicitSkillIds({
        skills: args.skills,
        serverSkills: surface.skills,
        allowedSet: intersection,
        profileId: args.profileId,
      });
    }

    ctx.pendingSpawnIds.add(childConversationId);
    ctx.pendingSpawnProfiles.set(childConversationId, args.profileId);
    ctx.pendingSpawnModels.set(childConversationId, {
      profileKey: args.profileId,
      model: dryPrepared.record.activeBinding.model,
    });
    ctx.pendingSpawnCountsByParent.set(parentId, (ctx.pendingSpawnCountsByParent.get(parentId) ?? 0) + 1);
    reservationHeld = true;

    const parentModel = parentConv.activeBinding.model || parentProfile?.models.default || '';
    const parentEffort = resolveEffectiveEffort(parentConv.activeBinding);

    return {
      sessionId: ctx.sessionId,
      parentConversationId: parentId,
      parentProfileId: parentConv.profileKey,
      parentModel,
      parentEffort,
      ...(parentConv.metadata === undefined
        ? {}
        : { parentMetadata: Object.freeze(clone(parentConv.metadata)) }),
      parentPinnedSkills: Object.freeze([...parentConv.activeBinding.loadedSkills]),
      parentInstructionPreset: parentConv.activeBinding.instructionPreset ?? null,
      childConversationId,
      profileId: args.profileId,
      ...(args.model === undefined ? {} : { requestedModel: args.model }),
      ...(hasRequestedEffort ? { requestedEffort: args.effort } : {}),
      ...(args.skills === undefined ? {} : { requestedSkills: Object.freeze([...args.skills]) }),
      signal: effectiveSignal,
    };
  });

  try {
    // Unlocked external `resolveSpawn` invocation raced against cancel/session abort signal.
    let parsedResolution: ParsedSpawnResolution = {
      metadataOverride: 'inherit',
      effortOverride: 'inherit',
      maxOutputTokensOverride: 'inherit',
    };
    if (ctx.resolveSpawn !== undefined) {
      const raced = await raceWithAbort(Promise.resolve(ctx.resolveSpawn(resolveContext)), effectiveSignal);
      if (raced === 'aborted') {
        throw new ServiceError('cancelled');
      }
      parsedResolution = parseRawSpawnResolution(raced);
    }

    // Phase 2 (re-acquiring `commitMutex`): re-read live immutable `HostSurfaceSnapshot`,
    // recompute & re-validate `baseSkills` / `resolution.skills`, commit, and launch first turn.
    return await ctx.commitMutex.run(async () => {
      ctx.requireOpen();
      if (effectiveSignal.aborted) {
        throw new ServiceError('cancelled');
      }
      const liveParent = ctx.registry.peek(parentId);
      if (liveParent !== undefined && (liveParent.lifecycle === 'closed' || ctx.isClosing(parentId))) {
        throw new ServiceError('conversation-closed', 409, { conversationId: parentId });
      }
      if (liveParent === undefined || liveParent.lifecycle !== 'active' || liveParent.activeTurnId !== turnId) {
        throw new ServiceError('cancelled');
      }

      const liveSurface = ctx.getSurface();
      const liveChildProfile = liveSurface.profiles.get(args.profileId);
      if (liveChildProfile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: args.profileId });
      }
      const liveParentProfile = liveSurface.profiles.get(liveParent.profileKey);

      const childAllowedSet = new Set<string>(resolveProfileAllowedSkillIds(liveChildProfile, liveSurface.skills));
      const childDefaultSkills = resolveProfileDefaultSkillIds(liveChildProfile, liveSurface.skills);

      // Re-validate model `requestedSkills` against LIVE `surface.skills` and `parentVisible ∩ childAllowed` (TOCTOU guard!).
      const liveParentVisible = liveParentProfile === undefined
        ? new Set<string>()
        : new Set<string>(resolveProfileAllowedSkillIds(liveParentProfile, liveSurface.skills));
      if (args.skills !== undefined) {
        const liveIntersection = new Set([...liveParentVisible].filter(id => childAllowedSet.has(id)));
        validateExplicitSkillIds({
          skills: args.skills,
          serverSkills: liveSurface.skills,
          allowedSet: liveIntersection,
          profileId: args.profileId,
        });
      }

      // Compute LIVE `baseSkills = dedup((childDefault ∩ liveCatalog) + (inheritSkills==='intersect' ? parentPinned ∩ liveCatalog ∩ childAllowed : []) + requestedSkills)`.
      const inheritSkills = liveParentProfile?.delegation?.inheritSkills === 'intersect'
        ? liveParent.activeBinding.loadedSkills.filter(sid => liveSurface.skills.has(sid) && childAllowedSet.has(sid))
        : [];
      const baseSkills = dedupPreserveOrder([
        ...childDefaultSkills,
        ...inheritSkills,
        ...(args.skills ?? []),
      ]);

      let finalLoadedSkills: readonly string[];
      if (parsedResolution.skills !== undefined) {
        finalLoadedSkills = validateExplicitSkillIds({
          skills: parsedResolution.skills,
          serverSkills: liveSurface.skills,
          allowedSet: childAllowedSet,
          profileId: args.profileId,
        });
      } else {
        finalLoadedSkills = baseSkills;
      }

      // Validate `instructionPreset` against LIVE `childProfile.instructionPresets`.
      if (parsedResolution.instructionPreset !== undefined) {
        const presets = liveChildProfile.instructionPresets;
        if (presets === undefined || !Object.hasOwn(presets, parsedResolution.instructionPreset)) {
          throw new ServiceError('invalid-instruction-preset', 400, { preset: parsedResolution.instructionPreset });
        }
      }

      // Resolve metadata: omitted -> inherit live parent metadata; `null` -> clear; object -> validated set.
      let childMetadata: Record<string, unknown> | undefined;
      if (parsedResolution.metadataOverride === 'inherit') {
        childMetadata = liveParent.metadata === undefined ? undefined : clone(liveParent.metadata);
      } else if (parsedResolution.metadataOverride === 'clear') {
        childMetadata = undefined;
      } else {
        childMetadata = parsedResolution.metadata;
      }

      // Merge final model/effort/maxOutputTokens overrides (host `resolveSpawn` takes precedence over model request).
      const finalModel = parsedResolution.model ?? args.model;
      let hasFinalEffort = false;
      let finalEffort: ReasoningEffort | null | undefined;
      if (parsedResolution.effortOverride === 'clear') {
        hasFinalEffort = true;
        finalEffort = null;
      } else if (parsedResolution.effortOverride === 'set') {
        hasFinalEffort = true;
        finalEffort = parsedResolution.effort;
      } else if (Object.hasOwn(args, 'effort') && args.effort !== undefined) {
        hasFinalEffort = true;
        finalEffort = args.effort;
      }
      let finalMaxOutputTokens: number | null | undefined;
      if (parsedResolution.maxOutputTokensOverride === 'clear') {
        finalMaxOutputTokens = null;
      } else if (parsedResolution.maxOutputTokensOverride === 'set') {
        finalMaxOutputTokens = parsedResolution.maxOutputTokens;
      }

      // Release our own reservation atomically inside `commitMutex` right before `prepareCreate` + commit.
      releaseReservationLocked();
      const prepared = ctx.registry.prepareCreate({
        conversationId: childConversationId,
        parentId,
        profileId: args.profileId,
        ...(finalModel === undefined ? {} : { model: finalModel }),
        ...(hasFinalEffort ? { effort: finalEffort } : {}),
        ...(finalMaxOutputTokens === undefined ? {} : { maxOutputTokens: finalMaxOutputTokens }),
        retention: args.retention,
        tools: args.tools,
        allowAskUser: args.allowAskUser,
        remainingDepth: args.remainingDepth,
        reservedIds: ctx.pendingSpawnIds,
        reservedChildCount: ctx.pendingSpawnCountsByParent.get(parentId) ?? 0,
        commitSeq: ctx.currentSeq() + 1,
        ...(childMetadata === undefined ? {} : { metadata: childMetadata }),
        loadedSkills: finalLoadedSkills,
        ...(parsedResolution.instructionPreset === undefined
          ? {}
          : { instructionPreset: parsedResolution.instructionPreset }),
        ...(parsedResolution.initialTasks === undefined ? {} : { initialTasks: parsedResolution.initialTasks }),
        createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
        branchId: ctx.currentBranchId(),
      });
      ctx.commitInternal(prepared.changes);
      ctx.registry.adoptConversation(prepared.record);

      const childDriver = ctx.ensureDriver(prepared.record.conversationId);
      const reqId = newRef();
      const submitted = childDriver.submitFollowUp({
        requestId: reqId,
        control: 'followUp',
        reduced: { message: args.prompt },
        nextBinding: prepared.record.activeBinding,
      });

      return {
        conversation: ctx.registry.get(prepared.record.conversationId)!,
        turnId: submitted.turnId ?? newRef(),
      };
    });
  } finally {
    if (reservationHeld) {
      await ctx.commitMutex.run(() => {
        releaseReservationLocked();
      }).catch(() => {
        releaseReservationLocked();
      });
    }
  }
}

/** Wake or notify a peer conversation after inbox delivery. */
export function wakePeerConversation(
  registry: ConversationRegistry,
  ensureDriver: (cid: string) => ConversationTurnDriver,
  targetId: string,
  mode: 'auto-wake' | 'notify',
): void {
  const driver = ensureDriver(targetId);
  if (mode === 'auto-wake') {
    driver.wakeForPendingWork('inbox');
  } else {
    driver.notifyBoundary();
  }
  registry.waitGraph.notify(targetId);
}

/** Cancel active work on a conversation subtree bottom-up without permanently closing persistent targets/descendants.
 *  Verifies existence and optional `requiredAncestor` atomically inside `commitMutex` (eliminating `reparent` TOCTOU),
 *  penetrates already-closed intermediate nodes, and skips redundant writes on already-closed nodes. */
export async function cancelConversationSubtree(
  commitMutex: CommitMutex,
  registry: ConversationRegistry,
  ensureDriver: (cid: string) => ConversationTurnDriver,
  isClosing: (cid: string) => boolean,
  rootId: string,
  requiredAncestor?: string,
): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }> {
  const subtree = await commitMutex.run(async () => {
    if (registry.peek(rootId) === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: rootId });
    }
    if (requiredAncestor !== undefined && !registry.isDescendant(requiredAncestor, rootId)) {
      throw new ServiceError('not-descendant', 403, {
        callerId: requiredAncestor,
        targetId: rootId,
      });
    }
    return registry.subtreeIds(rootId);
  });
  const reverseOrder = [...subtree].reverse();
  let totalInteractions = 0;
  for (const cid of reverseOrder) {
    const rec = registry.peek(cid);
    if (rec === undefined || rec.lifecycle === 'closed' || isClosing(cid)) continue;
    const driver = ensureDriver(cid);
    const res = await driver.submitCancel(newRef(), false);
    totalInteractions += res.cancelledInteractions;
  }
  return { cancelledIds: subtree, cancelledInteractions: totalInteractions };
}

const CLOSE_SETTLED_ATTEMPT_PURPOSES: ReadonlySet<string> = new Set(['turn', 'compaction', 'recall']);
const CLOSE_SETTLED_SIDEBAND_PURPOSES: ReadonlySet<string> = new Set(['compaction', 'recall']);

export type CloseSubtreeContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly interactionChannel: InteractionChannelImpl;
  readonly backgroundTasks: BackgroundTasks;
  readonly closingConversations: Map<string, number>;
  requireOpen(): void;
  requireCompatible(): void;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  commitInternal(changes: readonly Change[], options?: { readonly safePoint?: boolean }): number;
};

export type CloseSubtreeOptions = {
  readonly requiredAncestor?: string;
  readonly skipCompatibleCheck?: boolean;
  readonly buildExtraChanges?: (conv: ConversationRecord) => readonly Change[];
};

function registerClosingIds(
  closingMap: Map<string, number>,
  acquired: Set<string>,
  ids: readonly string[],
): void {
  for (const id of ids) {
    if (acquired.has(id)) continue;
    acquired.add(id);
    closingMap.set(id, (closingMap.get(id) ?? 0) + 1);
  }
}

function releaseClosingIds(closingMap: Map<string, number>, acquired: ReadonlySet<string>): void {
  for (const id of acquired) {
    const cur = closingMap.get(id) ?? 0;
    if (cur <= 1) closingMap.delete(id);
    else closingMap.set(id, cur - 1);
  }
}

/** Convergent, race-free, cancellation-safe subtree close kernel shared by
 *  `session.conversations.close()`, `handle.close()`, `conversation_close`, and `cancel({ closeConversation: true })`. */
export async function closeConversationSubtree(
  ctx: CloseSubtreeContext,
  targetId: string,
  options: CloseSubtreeOptions = {},
): Promise<CloseSubtreeResult> {
  ctx.requireOpen();
  if (options.skipCompatibleCheck !== true) {
    ctx.requireCompatible();
  }

  const acquiredClosing = new Set<string>();
  let finalAllSubtreeIds: string[] = [];

  try {
    while (true) {
      const step = await ctx.commitMutex.run(async () => {
        ctx.requireOpen();
        if (options.skipCompatibleCheck !== true) {
          ctx.requireCompatible();
        }
        const target = ctx.registry.peek(targetId);
        if (target === undefined) {
          throw new ServiceError('conversation-not-found', 404, { conversationId: targetId });
        }
        if (options.requiredAncestor !== undefined && !ctx.registry.isDescendant(options.requiredAncestor, targetId)) {
          throw new ServiceError('not-descendant', 403, {
            callerId: options.requiredAncestor,
            targetId,
          });
        }
        if (targetId === ctx.registry.rootConversationId) {
          throw new ServiceError('cannot-close-root', 409, { conversationId: targetId });
        }

        // `subtreeIds` traverses ALL children (`includeClosed = true`), penetrating closed intermediate nodes.
        const allSubtreeIds = ctx.registry.subtreeIds(targetId);
        registerClosingIds(ctx.closingConversations, acquiredClosing, allSubtreeIds);
        finalAllSubtreeIds = allSubtreeIds;

        // Quiesce ALL active drivers & compactions across `allSubtreeIds` BEFORE any fast-return check!
        const busyDrivers: ConversationTurnDriver[] = [];
        for (const cid of allSubtreeIds) {
          const drv = ctx.drivers.get(cid);
          if (drv !== undefined && (drv.isRunning || drv.isDraining || drv.compaction.isInFlight())) {
            busyDrivers.push(drv);
          }
        }
        if (busyDrivers.length > 0) {
          return { kind: 'quiesce' as const, drivers: busyDrivers };
        }

        const targetIds = allSubtreeIds.filter(id => ctx.registry.peek(id)?.lifecycle !== 'closed');
        const nextMeta: SessionMetaRecord | null = maybeResetForegroundOnClose(
          ctx.registry.meta,
          new Set(allSubtreeIds),
        );
        if (targetIds.length === 0 && nextMeta === null && options.buildExtraChanges === undefined) {
          return {
            kind: 'done' as const,
            result: {
              conversationId: targetId,
              lifecycle: 'closed' as const,
              closedAt: target.closedAt ?? now(),
              closedSubtreeCount: 0,
              alreadyClosed: true,
            },
          };
        }

        const stamp = now();
        const targetSet = new Set(targetIds);
        const branchRecords = ctx.getBranchRecords();
        const metaView = getBranchMetaView(branchRecords);
        const changes: Change[] = [];
        let hasBusinessSettlement = false;

        // 1. Pending HITL interactions
        const preparedHitl = ctx.interactionChannel.prepareCancelForConversations(targetSet, 'conversation-closed');
        if (preparedHitl.changes.length > 0) {
          changes.push(...preparedHitl.changes);
          hasBusinessSettlement = true;
        }

        // 2. Orphan pending `attempt:*` ONLY for `purpose ∈ {'turn', 'compaction', 'recall'}` (NEVER `sideband`/`probe`!)
        const attemptChanges = cancelledAttemptChangesForConversations(
          branchRecords,
          targetSet,
          CLOSE_SETTLED_ATTEMPT_PURPOSES,
        );
        if (attemptChanges.length > 0) {
          changes.push(...attemptChanges);
          hasBusinessSettlement = true;
        }

        // 3. Orphan running `sideband:*` ONLY for `compaction` / `recall` (NEVER concurrent read-only `ask`/`probe`!)
        const shouldSettleSideband = (run: SidebandRunRecord): boolean => {
          if (run.status !== 'running' || !targetSet.has(run.conversationId)) return false;
          if (metaView !== undefined) {
            const reqSlot = metaView.requestByRef(run.requestRef);
            if (reqSlot?.meta.purpose !== undefined) {
              return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(reqSlot.meta.purpose);
            }
          }
          const rawReq = branchRecords.get(`request:${run.requestRef}`);
          if (isJsonObject(rawReq) && typeof rawReq.purpose === 'string') {
            return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(rawReq.purpose);
          }
          return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(run.kind);
        };
        if (metaView !== undefined) {
          for (const slot of metaView.lifecycleByKind('sideband')) {
            if (slot.meta.status !== 'running') continue;
            const raw = branchRecords.get(slot.meta.id);
            if (!isJsonObject(raw)) continue;
            const run = raw as unknown as SidebandRunRecord;
            if (!shouldSettleSideband(run)) continue;
            changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        } else {
          for (const key of branchRecords.keys()) {
            if (!key.startsWith(SIDEBAND_PREFIX)) continue;
            const raw = branchRecords.get(key);
            if (!isJsonObject(raw)) continue;
            const run = raw as unknown as SidebandRunRecord;
            if (!shouldSettleSideband(run)) continue;
            changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        }

        // 4. Per-conversation atomic settlement (queued directives, queued inbox, running turns, running & unpaired calls, stagedBackfills)
        const updatedConvs: ConversationRecord[] = [];
        for (const tid of targetIds) {
          const conv = ctx.registry.peek(tid)!;
          let msgCursor = conv.messageCount;

          // 4a. Queued pending directives -> reclaimed
          for (const rec of loadQueuedPendingDirectives(branchRecords, tid)) {
            changes.push(pendingDirectiveChange({ ...rec, status: 'reclaimed', settledAt: stamp }));
            hasBusinessSettlement = true;
          }

          // 4b. Queued inbox -> cancelled
          const inboxCancels = cancelQueuedInboxChanges(branchRecords, tid, stamp);
          if (inboxCancels.length > 0) {
            changes.push(...inboxCancels);
            hasBusinessSettlement = true;
          }

          // 4c. Running turns -> cancelled
          const settledTurnIds = new Set<string>();
          if (conv.activeTurnId !== null) {
            const rawTurn = branchRecords.get(`conv:${tid}:turn:${conv.activeTurnId}`);
            if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
              const turn = rawTurn as unknown as TurnRecord;
              changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
              settledTurnIds.add(turn.turnId);
              hasBusinessSettlement = true;
            }
          }
          if (metaView !== undefined) {
            for (const slot of metaView.lifecycleByKind('turn')) {
              if (slot.meta.cid !== tid || slot.meta.status !== 'running') continue;
              const rawTurn = branchRecords.get(slot.meta.id);
              if (!isJsonObject(rawTurn) || rawTurn.status !== 'running') continue;
              const turn = rawTurn as unknown as TurnRecord;
              if (settledTurnIds.has(turn.turnId)) continue;
              changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
              settledTurnIds.add(turn.turnId);
              hasBusinessSettlement = true;
            }
          } else {
            const turnPrefix = `conv:${tid}:turn:`;
            for (const key of branchRecords.keys()) {
              if (!key.startsWith(turnPrefix)) continue;
              const rawTurn = branchRecords.get(key);
              if (!isJsonObject(rawTurn) || rawTurn.status !== 'running') continue;
              const turn = rawTurn as unknown as TurnRecord;
              if (settledTurnIds.has(turn.turnId)) continue;
              changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
              settledTurnIds.add(turn.turnId);
              hasBusinessSettlement = true;
            }
          }

          // 4d. Unpaired `assistant.toolCalls` in declaration order + stray `running` calls
          const pairedRefs = new Set<string>();
          const callIdByRef = new Map<string, string>();
          const unpairedDecls: Array<{
            readonly callRef: string;
            readonly callId: string;
            readonly name: string;
            readonly turnId?: string;
            readonly requestId?: string;
          }> = [];
          if (metaView !== undefined) {
            const slots = metaView.messagesForConversation(tid);
            for (const slot of slots) {
              if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0) {
                pairedRefs.add(slot.meta.callRef);
              }
            }
            for (const slot of slots) {
              const refs = slot.meta.assistantToolCallRefs;
              if (slot.meta.role !== 'assistant' || refs === undefined || refs.length === 0) continue;
              if (!refs.some(ref => !pairedRefs.has(ref))) continue;
              const key = messageKey(tid, slot.meta.index);
              const rawMsg = branchRecords.get(key);
              if (rawMsg === undefined) continue;
              const msg = parseStoredMessage(key, tid, rawMsg);
              for (const tc of msg.toolCalls ?? []) {
                callIdByRef.set(tc.callRef, tc.id);
                if (!pairedRefs.has(tc.callRef)) {
                  unpairedDecls.push({
                    callRef: tc.callRef,
                    callId: tc.id,
                    name: tc.name,
                    ...(msg.turnId === undefined ? {} : { turnId: msg.turnId }),
                    ...(msg.requestId === undefined ? {} : { requestId: msg.requestId }),
                  });
                }
              }
            }
          } else {
            const msgs = loadConversationMessages(branchRecords, tid);
            for (const msg of msgs) {
              if (msg.role === 'tool' && msg.callRef) pairedRefs.add(msg.callRef);
            }
            for (const msg of msgs) {
              if (msg.role !== 'assistant' || msg.toolCalls === undefined) continue;
              for (const tc of msg.toolCalls) {
                callIdByRef.set(tc.callRef, tc.id);
                if (!pairedRefs.has(tc.callRef)) {
                  unpairedDecls.push({
                    callRef: tc.callRef,
                    callId: tc.id,
                    name: tc.name,
                    ...(msg.turnId === undefined ? {} : { turnId: msg.turnId }),
                    ...(msg.requestId === undefined ? {} : { requestId: msg.requestId }),
                  });
                }
              }
            }
          }

          const processedCallRefs = new Set<string>();
          for (const decl of unpairedDecls) {
            processedCallRefs.add(decl.callRef);
            const rawCall = branchRecords.get(`call:${decl.callRef}`);
            if (!isJsonObject(rawCall)) {
              const receipt = errorContent('cancelled', `Tool "${decl.name}" cancelled because conversation closed.`);
              changes.push(
                messageChange(tid, {
                  index: msgCursor,
                  role: 'tool',
                  content: receipt,
                  callRef: decl.callRef,
                  callId: decl.callId,
                  name: decl.name,
                  isError: true,
                  ...(decl.turnId === undefined ? {} : { turnId: decl.turnId }),
                  ...(decl.requestId === undefined ? {} : { requestId: decl.requestId }),
                  createdAt: stamp,
                }),
              );
              msgCursor += 1;
              pairedRefs.add(decl.callRef);
              hasBusinessSettlement = true;
              continue;
            }
            const call = parseCall(decl.callRef, rawCall);
            if (call.status === 'running') {
              const receipt = errorContent('cancelled', `Tool "${call.name}" cancelled because conversation closed.`);
              changes.push(
                callChange({
                  ...call,
                  ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                    ? { schedule: { ...call.schedule, delivered: true } }
                    : {}),
                  status: 'failed',
                  receiptContent: receipt,
                  receiptIsError: true,
                  error: { code: 'cancelled' },
                }),
              );
              changes.push(
                messageChange(tid, {
                  index: msgCursor,
                  role: 'tool',
                  content: receipt,
                  callRef: call.callRef,
                  callId: decl.callId,
                  name: call.name,
                  isError: true,
                  turnId: call.turnId,
                  requestId: call.requestId,
                  createdAt: stamp,
                }),
              );
            } else {
              const content = call.receiptContent ?? errorContent('cancelled', `Tool "${call.name}" cancelled because conversation closed.`);
              const isError = call.receiptIsError ?? (call.status !== 'succeeded');
              if (call.schedule?.ack !== undefined && call.schedule.delivered !== true) {
                changes.push(callChange({ ...call, schedule: { ...call.schedule, delivered: true } }));
              }
              changes.push(
                messageChange(tid, {
                  index: msgCursor,
                  role: 'tool',
                  content,
                  ...(call.receiptParts === undefined ? {} : { parts: call.receiptParts }),
                  callRef: call.callRef,
                  callId: decl.callId,
                  name: call.name,
                  isError,
                  turnId: call.turnId,
                  requestId: call.requestId,
                  createdAt: stamp,
                }),
              );
            }
            msgCursor += 1;
            pairedRefs.add(decl.callRef);
            hasBusinessSettlement = true;
          }

          // Stray `running` calls not already covered by `unpairedDecls`
          const strayRunningCalls: CallRecord[] = [];
          if (metaView !== undefined) {
            for (const slot of metaView.calls(tid)) {
              if (slot.meta.status !== 'running' || processedCallRefs.has(slot.meta.callRef)) continue;
              const rawCall = branchRecords.get(`call:${slot.meta.callRef}`);
              if (!isJsonObject(rawCall)) continue;
              const call = parseCall(slot.meta.callRef, rawCall);
              if (call.status === 'running') strayRunningCalls.push(call);
            }
          } else {
            for (const key of branchRecords.keys()) {
              if (!key.startsWith('call:')) continue;
              const callRef = key.slice('call:'.length);
              if (processedCallRefs.has(callRef)) continue;
              const rawCall = branchRecords.get(key);
              if (!isJsonObject(rawCall)) continue;
              const call = parseCall(callRef, rawCall);
              if (call.conversationId === tid && call.status === 'running') strayRunningCalls.push(call);
            }
          }
          for (const call of strayRunningCalls) {
            const receipt = errorContent('cancelled', `Tool "${call.name}" cancelled because conversation closed.`);
            changes.push(
              callChange({
                ...call,
                ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                  ? { schedule: { ...call.schedule, delivered: true } }
                  : {}),
                status: 'failed',
                receiptContent: receipt,
                receiptIsError: true,
                error: { code: 'cancelled' },
              }),
            );
            if (!pairedRefs.has(call.callRef)) {
              const callId = callIdByRef.get(call.callRef) ?? call.callId ?? call.schedule?.callId ?? call.callRef;
              changes.push(
                messageChange(tid, {
                  index: msgCursor,
                  role: 'tool',
                  content: receipt,
                  callRef: call.callRef,
                  callId,
                  name: call.name,
                  isError: true,
                  turnId: call.turnId,
                  requestId: call.requestId,
                  createdAt: stamp,
                }),
              );
              msgCursor += 1;
              pairedRefs.add(call.callRef);
            }
            hasBusinessSettlement = true;
          }

          if (conv.stagedBackfills.length > 0) {
            hasBusinessSettlement = true;
          }

          const closedConv: ConversationRecord = {
            ...conv,
            lifecycle: 'closed',
            pauseReason: undefined,
            pauseNote: undefined,
            activeTurnId: null,
            messageCount: msgCursor,
            stagedBackfills: [],
            closedAt: stamp,
          };
          changes.push(conversationChange(closedConv));
          updatedConvs.push(closedConv);
        }

        if (nextMeta !== null) {
          changes.push(sessionMetaChange(nextMeta));
        }
        const rootClosed = updatedConvs.find(c => c.conversationId === targetId) ?? target;
        if (options.buildExtraChanges !== undefined) {
          changes.push(...options.buildExtraChanges(rootClosed));
        }

        if (changes.length > 0) {
          ctx.commitInternal(changes, { safePoint: hasBusinessSettlement });
        }
        if (nextMeta !== null) {
          ctx.registry.adoptMeta(nextMeta);
        }
        for (const updated of updatedConvs) {
          ctx.registry.adoptConversation(updated);
          ctx.drivers.get(updated.conversationId)?.markClosedSynchronized();
        }
        if (preparedHitl.cancelled.length > 0) {
          ctx.interactionChannel.adoptCancelled(preparedHitl.cancelled);
        }

        return {
          kind: 'done' as const,
          result: {
            conversationId: targetId,
            lifecycle: 'closed' as const,
            closedAt: rootClosed.closedAt ?? stamp,
            closedSubtreeCount: targetIds.length,
            alreadyClosed: targetIds.length === 0,
          },
        };
      });

      if (step.kind === 'quiesce') {
        await Promise.all(step.drivers.map(d => d.abortForClose()));
        continue;
      }

      // Synchronous post-commit notification & cancellation-safe background task cleanup (including detached tasks!)
      for (const cid of finalAllSubtreeIds) {
        ctx.registry.waitGraph.notify(cid);
        ctx.backgroundTasks.stopConversation(cid);
      }
      return step.result;
    }
  } finally {
    releaseClosingIds(ctx.closingConversations, acquiredClosing);
  }
}
