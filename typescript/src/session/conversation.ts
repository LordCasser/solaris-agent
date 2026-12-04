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
  CLOSE_CHUNK_BUDGET_BYTES,
  compactReclaimedPendingDirective,
  conversationChange,
  estimateChangesBytes,
  loadActiveSubtreeCloseIntents,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  maybeResetForegroundOnClose,
  messageChange,
  messageKey,
  packChangeGroupsIntoChunks,
  parseStoredMessage,
  pendingDirectiveChange,
  sessionMetaChange,
  SIDEBAND_PREFIX,
  sidebandChange,
  subtreeCloseChange,
  subtreeCloseKey,
  turnChange,
  validateConversationMetadata,
  type CompactionViewRecord,
  type ConversationRecord,
  type PendingDirectiveRecord,
  type ReActPhase,
  type SessionMetaRecord,
  type SidebandRunRecord,
  type StoredMessage,
  type SubtreeCloseIntentRecord,
  type TurnRecord,
} from '../records/conversation.js';
import { delegationChange, type DelegationRecord } from '../records/delegation.js';
import { buildDelegationAssignedEvent, materializeRuntimeEvents } from '../records/runtimeEvent.js';
import { loadTaskBoard, type TaskBoardItemInput, type TaskBoardRecord } from '../records/taskBoard.js';
import type { CloseSubtreeResult } from '../runtime/collaboration/close.js';
import type { DelegateArguments, DelegateResult } from '../runtime/collaboration/delegate.js';
import {
  collectDelegatorTurnOpenCallRefs,
  settleClosedSubtreeDelegationsChanges,
} from '../runtime/collaboration/delegationLifecycle.js';
import {
  cancelQueuedInboxChanges,
  resolveSessionArtifactProducer,
  type PostEventOptions,
  type PostEventResult,
} from '../runtime/collaboration/inbox.js';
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
import { ARTIFACT_REF, CONTINUATION_REF } from '../runtime/tools/evidence.js';
import { errorContent } from '../runtime/tools/projection.js';
import { callChange, parseCall, type CallRecord } from '../runtime/tools/records.js';
import type { Change } from '../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackPolicy,
} from '../surface/bindingFallback.js';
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
    readonly isClosing?: (cid: string) => boolean;
  },
  callerId: string,
  cid: string,
): ObserveItem | undefined {
  const { registry, branchRecords, surface, isClosing } = params;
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
    acceptsSend: rec.lifecycle !== 'closed' && !(isClosing?.(cid) ?? false),
    ...(rec.closedAt === undefined ? {} : { closedAt: rec.closedAt }),
    ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
    ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
    activeTurnId: rec.activeTurnId,
    ...(lastTurn === undefined ? {} : { lastTurnId: lastTurn.turnId, lastTurnStatus: lastTurn.status }),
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
  readonly sessionId: string;
  readonly bindingFallback: BindingFallbackPolicy;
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
      let binding;
      let effectiveInheritedBinding = liveConv.activeBinding;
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
        binding = liveSurface.modelCatalog.get(overrideModel);
        if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: overrideModel });
      } else {
        const resolved = resolveExecutionBindingOrThrow({
          surface: liveSurface,
          policy: ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
          sessionId: ctx.sessionId,
          conversationId,
          profileId: liveConv.profileKey,
          currentBinding: liveConv.activeBinding,
        });
        effectiveInheritedBinding = resolved.binding;
        binding = resolved.catalogBinding;
      }
      const modelKey = binding.model;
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
        const requestedMaxOut = overrideMaxOut ?? effectiveInheritedBinding.maxOutputTokens;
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
          const inheritedEffort = effectiveInheritedBinding.effort ?? undefined;
          if (inheritedEffort !== undefined && supportedEfforts.includes(inheritedEffort)) {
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
  readonly pendingSpawnModels: Map<string, { readonly profileKey: string; readonly model: string; readonly effort?: ReasoningEffort | null }>;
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
): Promise<{ conversation: ConversationRecord; turnId?: string; delegationRef?: string }> {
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
      ...(dryPrepared.record.activeBinding.effort === undefined
        ? {}
        : { effort: dryPrepared.record.activeBinding.effort }),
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

      // Omit `prompt`: single-batch atomic creation of an `idle` child (no turn, no delegation, no waitGraph edge).
      if (args.prompt === undefined) {
        ctx.commitInternal(prepared.changes);
        ctx.registry.adoptConversation(prepared.record);
        return {
          conversation: ctx.registry.get(prepared.record.conversationId)!,
        };
      }

      // Present `prompt`: SINGLE-BATCH atomic commit of `active` child, `msg:0` (`role: 'user'`), `turn(running)`,
      // optional initial `taskBoard`, AND `delegation:<callRef>` (`kind: 'spawn'`, `status: 'running'`),
      // registering the mirror delegation edge under lock order `commitMutex -> waitGraph`.
      const childId = prepared.record.conversationId;
      const childTurnId = newRef();
      const reqId = newRef();
      const stamp = now();
      const activeChild: ConversationRecord = {
        ...prepared.record,
        lifecycle: 'active',
        activeTurnId: childTurnId,
        messageCount: 1,
      };
      const openingMsg: StoredMessage = {
        index: 0,
        role: 'user',
        content: args.prompt,
        turnId: childTurnId,
        requestId: reqId,
        createdAt: stamp,
      };
      const turnRecord: TurnRecord = {
        turnId: childTurnId,
        conversationId: childId,
        requestId: reqId,
        branchId: activeChild.activeBranchId,
        status: 'running',
        startedAt: stamp,
      };
      const delegationRecord: DelegationRecord = {
        delegationRef: callRef,
        kind: 'spawn',
        delegatorConversationId: parentId,
        delegatorTurnId: turnId,
        targetConversationId: childId,
        targetTurnId: childTurnId,
        status: 'running',
        createdAt: stamp,
        settledAt: null,
        pauseReason: null,
        outcome: null,
        deliveredToDelegator: false,
        observedByDelegator: false,
      };
      const otherChanges = prepared.changes.filter(c => c.id !== `conversation:${childId}`);
      const batchChanges: Change[] = [
        conversationChange(activeChild),
        ...otherChanges,
        messageChange(childId, openingMsg),
        turnChange(turnRecord),
        delegationChange(delegationRecord),
      ];

      ctx.registry.waitGraph.tryAddDelegationEdge(callRef, parentId, childId);
      try {
        ctx.commitInternal(batchChanges);
      } catch (err) {
        ctx.registry.waitGraph.removeDelegationEdge(callRef);
        throw err;
      }
      ctx.registry.adoptConversation(activeChild);
      const childDriver = ctx.ensureDriver(childId);
      childDriver.attachRunningTurn({ turnId: childTurnId, requestId: reqId });

      return {
        conversation: ctx.registry.get(childId)!,
        turnId: childTurnId,
        delegationRef: callRef,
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

export type DelegateTaskContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly interactionChannel: InteractionChannelImpl;
  requireOpen(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  commitInternal(changes: readonly Change[]): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

/** Formal `conversation_delegate({ targetId, prompt, artifactRefs? })` (`1 delegation = 1 dedicated Turn`).
 *  Executes under lock order `commitMutex -> waitGraph` with exact validation ordering:
 *  self-target -> not-found -> target-closed -> target-paused -> artifactRefs provenance -> waitGraph cycle check. */
export async function delegateTaskToConversation(
  ctx: DelegateTaskContext,
  callerId: string,
  turnId: string,
  callRef: string,
  args: DelegateArguments,
): Promise<DelegateResult> {
  return await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    const caller = ctx.registry.peek(callerId);
    if (caller === undefined || caller.lifecycle === 'closed' || ctx.isClosing(callerId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: callerId });
    }
    if (caller.lifecycle !== 'active' || caller.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }

    if (args.targetId === callerId) {
      throw new ServiceError('self-target-forbidden', 400, { conversationId: callerId });
    }
    const target = ctx.registry.peek(args.targetId);
    if (target === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: args.targetId });
    }
    if (target.lifecycle === 'closed' || ctx.isClosing(args.targetId)) {
      throw new ServiceError('target-closed', 409, {
        conversationId: args.targetId,
        retention: target.retention,
        canAsk: true,
        ...(target.closedAt === undefined ? {} : { closedAt: target.closedAt }),
      });
    }
    if (target.lifecycle === 'paused') {
      throw new ServiceError('target-paused', 409, {
        conversationId: args.targetId,
        ...(target.pauseReason === undefined ? {} : { pauseReason: target.pauseReason }),
      });
    }

    const branchRecords = ctx.getBranchRecords();
    let uniqueArtifactRefs: string[] | undefined;
    let producerCallRefs: Record<string, string> | undefined;
    if (args.artifactRefs !== undefined && args.artifactRefs.length > 0) {
      const seen = new Set<string>();
      const cleaned: string[] = [];
      for (const rawRef of args.artifactRefs) {
        const trimmed = rawRef.trim();
        if (!ARTIFACT_REF.test(trimmed) && !CONTINUATION_REF.test(trimmed)) {
          throw new ServiceError('invalid-input', 400, { field: 'artifactRefs', artifactRef: rawRef });
        }
        if (!seen.has(trimmed)) {
          seen.add(trimmed);
          cleaned.push(trimmed);
        }
      }
      if (cleaned.length > 0) {
        uniqueArtifactRefs = cleaned;
        producerCallRefs = {};
        for (const ref of uniqueArtifactRefs) {
          producerCallRefs[ref] = resolveSessionArtifactProducer(branchRecords, ref, callerId);
        }
      }
    }

    // Lock order: `commitMutex -> waitGraph` atomic cycle check & mirror edge pre-insertion.
    ctx.registry.waitGraph.tryAddDelegationEdge(callRef, callerId, args.targetId);

    const targetDriver = ctx.drivers.get(args.targetId);
    const queuedDirectives = loadQueuedPendingDirectives(branchRecords, args.targetId);
    const hasPendingAskUser = ctx.interactionChannel
      .listPending({ conversationId: args.targetId })
      .some(item => item.kind === 'ask_user');
    const canStartImmediately =
      target.lifecycle === 'idle'
      && targetDriver?.isRunning !== true
      && queuedDirectives.length === 0
      && !hasPendingAskUser;

    const stamp = now();
    if (canStartImmediately) {
      const childTurnId = newRef();
      const reqId = newRef();
      const assignedEvent = buildDelegationAssignedEvent({
        delegationRef: callRef,
        fromConversationId: callerId,
        fromTurnId: turnId,
        prompt: args.prompt,
        ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
        createdAt: stamp,
      });
      const materialized = materializeRuntimeEvents({
        events: [assignedEvent],
        startIndex: target.messageCount,
        turnId: childTurnId,
        requestId: reqId,
      });
      const activeTarget: ConversationRecord = {
        ...target,
        lifecycle: 'active',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: childTurnId,
        messageCount: target.messageCount + materialized.length,
      };
      const turnRecord: TurnRecord = {
        turnId: childTurnId,
        conversationId: args.targetId,
        requestId: reqId,
        branchId: target.activeBranchId,
        status: 'running',
        startedAt: stamp,
      };
      const delegationRecord: DelegationRecord = {
        delegationRef: callRef,
        kind: 'delegate',
        delegatorConversationId: callerId,
        delegatorTurnId: turnId,
        targetConversationId: args.targetId,
        targetTurnId: childTurnId,
        status: 'running',
        ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
        ...(producerCallRefs === undefined ? {} : { producerCallRefs }),
        createdAt: stamp,
        settledAt: null,
        pauseReason: null,
        outcome: null,
        deliveredToDelegator: false,
        observedByDelegator: false,
      };
      try {
        ctx.commitInternal([
          ...materialized.map(msg => messageChange(args.targetId, msg)),
          turnChange(turnRecord),
          delegationChange(delegationRecord),
          conversationChange(activeTarget),
        ]);
      } catch (err) {
        ctx.registry.waitGraph.removeDelegationEdge(callRef);
        throw err;
      }
      ctx.registry.adoptConversation(activeTarget);
      const driver = ctx.ensureDriver(args.targetId);
      driver.attachRunningTurn({ turnId: childTurnId, requestId: reqId });
      return {
        delegationRef: callRef,
        targetConversationId: args.targetId,
        status: 'running',
        turnId: childTurnId,
      };
    }

    // Target is active, has earlier queued directives, or has pending `ask_user`:
    // persist `delegation:<callRef>` (`queued`) + dedicated FIFO `pending-directive` (NEVER `inbox:*`).
    const reqId = newRef();
    const driver = ctx.ensureDriver(args.targetId);
    const order = driver.allocateDirectiveOrder();
    const delegationPayload = {
      delegationRef: callRef,
      fromConversationId: callerId,
      fromTurnId: turnId,
      prompt: args.prompt,
      ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
    };
    const delegationRecord: DelegationRecord = {
      delegationRef: callRef,
      kind: 'delegate',
      delegatorConversationId: callerId,
      delegatorTurnId: turnId,
      targetConversationId: args.targetId,
      targetTurnId: null,
      status: 'queued',
      ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
      ...(producerCallRefs === undefined ? {} : { producerCallRefs }),
      createdAt: stamp,
      settledAt: null,
      pauseReason: null,
      outcome: null,
      deliveredToDelegator: false,
      observedByDelegator: false,
    };
    const pendingDir: PendingDirectiveRecord = {
      requestId: reqId,
      conversationId: args.targetId,
      control: 'followUp',
      reduced: {},
      nextBinding: clone(target.activeBinding),
      delegation: delegationPayload,
      status: 'queued',
      order,
      createdAt: stamp,
    };
    try {
      ctx.commitInternal([delegationChange(delegationRecord), pendingDirectiveChange(pendingDir)]);
    } catch (err) {
      ctx.registry.waitGraph.removeDelegationEdge(callRef);
      throw err;
    }
    driver.adoptQueuedDelegationDirective({
      requestId: reqId,
      control: 'followUp',
      reduced: {},
      nextBinding: clone(target.activeBinding),
      delegation: delegationPayload,
    });
    ctx.registry.waitGraph.notify(args.targetId);
    return {
      delegationRef: callRef,
      targetConversationId: args.targetId,
      status: 'queued',
    };
  });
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
  getSurface(): HostSurfaceSnapshot;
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

        const branchRecords = ctx.getBranchRecords();
        const metaView = getBranchMetaView(branchRecords);
        const allSubtreeSet = new Set(allSubtreeIds);

        // Discover any lingering open `subtree-close:<tid>` intents (`status === 'closing'`) inside this subtree
        // (either on `targetId` itself or on a nested descendant from an earlier crashed multi-batch close).
        const lingeringIntentsById = new Map<string, SubtreeCloseIntentRecord>();
        for (const intent of loadActiveSubtreeCloseIntents(branchRecords)) {
          if (allSubtreeSet.has(intent.targetConversationId)) {
            lingeringIntentsById.set(intent.targetConversationId, intent);
          }
        }
        const lingeringIntentIds = [...lingeringIntentsById.keys()];

        const newlyClosedIds = allSubtreeIds.filter(id => ctx.registry.peek(id)?.lifecycle !== 'closed');
        const newlyClosedSet = new Set(newlyClosedIds);
        const nextMeta: SessionMetaRecord | null = maybeResetForegroundOnClose(
          ctx.registry.meta,
          allSubtreeSet,
        );
        if (
          newlyClosedIds.length === 0
          && lingeringIntentIds.length === 0
          && nextMeta === null
          && options.buildExtraChanges === undefined
        ) {
          return {
            kind: 'done' as const,
            affectedDelegatorIds: [] as string[],
            result: {
              conversationId: targetId,
              lifecycle: 'closed' as const,
              closedAt: target.closedAt ?? now(),
              closedSubtreeCount: 0,
              alreadyClosed: true,
            },
          };
        }

        // `settlementIds` includes every newly-closed conversation PLUS any already-closed conversation covered
        // by a lingering `subtree-close:<tid>` intent whose Phase 2/3 records may not have been settled before crash.
        const settlementSet = new Set<string>(newlyClosedIds);
        if (lingeringIntentIds.length > 0) {
          for (const cid of allSubtreeIds) {
            if (settlementSet.has(cid)) continue;
            for (const intentRootId of lingeringIntentIds) {
              if (cid === intentRootId || ctx.registry.isDescendant(intentRootId, cid)) {
                settlementSet.add(cid);
                break;
              }
            }
          }
        }
        const settlementIds = allSubtreeIds.filter(id => settlementSet.has(id));

        const stamp = now();
        // Structured buckets enabling single-batch atomic close (`<= 512 KiB`) OR
        // 3-invariant recoverable chunked close (`> 512 KiB`):
        //   - Phase 1: `lifecycle: 'closed'` barriers (`targetId` + `nextMeta` guaranteed in chunk 1)
        //   - Phase 2: `(callChange?, messageChange, conversationChange(messageCount++))` atomic per receipt
        //   - Phase 3: remaining settlements & compact cancel tombstones
        //   - Final tail: `options.buildExtraChanges` + completed `subtree-close:*` intents + `{ safePoint }` ONLY on final chunk
        const phase3Changes: Change[] = [];
        const phase2ReceiptGroups: Change[][] = [];
        const singleBatchReceiptChanges: Change[] = [];
        const initialClosedById = new Map<string, ConversationRecord>();
        let hasBusinessSettlement = false;

        // 1. Pending HITL interactions
        const preparedHitl = ctx.interactionChannel.prepareCancelForConversations(settlementSet, 'conversation-closed');
        if (preparedHitl.changes.length > 0) {
          phase3Changes.push(...preparedHitl.changes);
          hasBusinessSettlement = true;
        }

        // 2. Orphan pending `attempt:*` ONLY for `purpose ∈ {'turn', 'compaction', 'recall'}` (NEVER `sideband`/`probe`!)
        const attemptChanges = cancelledAttemptChangesForConversations(
          branchRecords,
          settlementSet,
          CLOSE_SETTLED_ATTEMPT_PURPOSES,
        );
        if (attemptChanges.length > 0) {
          phase3Changes.push(...attemptChanges);
          hasBusinessSettlement = true;
        }

        // 3. Orphan running `sideband:*` ONLY for `compaction` / `recall` (NEVER concurrent read-only `ask`/`probe`!)
        const shouldSettleSideband = (run: SidebandRunRecord): boolean => {
          if (run.status !== 'running' || !settlementSet.has(run.conversationId)) return false;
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
            phase3Changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        } else {
          for (const key of branchRecords.keys()) {
            if (!key.startsWith(SIDEBAND_PREFIX)) continue;
            const raw = branchRecords.get(key);
            if (!isJsonObject(raw)) continue;
            const run = raw as unknown as SidebandRunRecord;
            if (!shouldSettleSideband(run)) continue;
            phase3Changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        }

        // 4. Per-conversation atomic settlement (queued directives, queued inbox, running turns, running & unpaired calls, stagedEvents, delegations)
        const liveTools = ctx.getSurface().allTools;
        const buildCloseRunningCallSettlement = (call: CallRecord): {
          readonly status: CallRecord['status'];
          readonly code: string;
          readonly message: string;
          readonly isUncertain: boolean;
          readonly receipt: string;
        } => {
          const def = liveTools.get(call.name);
          const notStarted = call.dispatchStarted !== true;
          const isUncertain = !notStarted && def?.idempotent !== true && def?.system === undefined;
          const code = isUncertain ? 'result-unknown' : 'cancelled';
          const status: CallRecord['status'] = notStarted ? 'not-executed' : 'failed';
          const message = isUncertain
            ? `Tool "${call.name}" cancelled because conversation closed after dispatch started; external effect is uncertain.`
            : `Tool "${call.name}" cancelled because conversation closed.`;
          return { status, code, message, isUncertain, receipt: errorContent(code, message) };
        };

        const updatedConvs: ConversationRecord[] = [];
        const closingOwnedOpenRefs: string[] = [];
        for (const tid of settlementIds) {
          const conv = ctx.registry.peek(tid)!;
          const isNewlyClosed = newlyClosedSet.has(tid);
          const alreadyClosedNeedsCleanup = !isNewlyClosed && (
            conv.stagedEvents.length > 0
            || conv.activeTurnId !== null
            || conv.pauseReason !== undefined
            || conv.pauseNote !== undefined
          );
          let msgCursor = conv.messageCount;
          const initialClosedConv: ConversationRecord = {
            ...conv,
            lifecycle: 'closed',
            pauseReason: undefined,
            pauseNote: undefined,
            activeTurnId: null,
            messageCount: conv.messageCount,
            stagedEvents: [],
            closedAt: isNewlyClosed ? stamp : (conv.closedAt ?? stamp),
          };
          if (isNewlyClosed || alreadyClosedNeedsCleanup) {
            initialClosedById.set(tid, initialClosedConv);
          }

          if (conv.activeTurnId !== null) {
            closingOwnedOpenRefs.push(...collectDelegatorTurnOpenCallRefs(branchRecords, tid, conv.activeTurnId));
          }

          // 4a. Queued pending directives -> compact reclaimed tombstones
          for (const rec of loadQueuedPendingDirectives(branchRecords, tid)) {
            phase3Changes.push(pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp)));
            hasBusinessSettlement = true;
          }

          // 4b. Queued inbox -> compact cancelled tombstones
          const inboxCancels = cancelQueuedInboxChanges(branchRecords, tid, stamp);
          if (inboxCancels.length > 0) {
            phase3Changes.push(...inboxCancels);
            hasBusinessSettlement = true;
          }

          // 4c. Running turns -> cancelled
          const settledTurnIds = new Set<string>();
          if (conv.activeTurnId !== null) {
            const rawTurn = branchRecords.get(`conv:${tid}:turn:${conv.activeTurnId}`);
            if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
              const turn = rawTurn as unknown as TurnRecord;
              phase3Changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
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
              phase3Changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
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
              phase3Changes.push(turnChange({ ...turn, status: 'cancelled', error: { code: 'cancelled' }, finishedAt: stamp }));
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

          const recordPairedReceipt = (optionalCallCh: Change | null, msgCh: Change, nextCount: number): void => {
            if (optionalCallCh !== null) singleBatchReceiptChanges.push(optionalCallCh);
            singleBatchReceiptChanges.push(msgCh);
            const atomicGroup: Change[] = [];
            if (optionalCallCh !== null) atomicGroup.push(optionalCallCh);
            atomicGroup.push(msgCh);
            atomicGroup.push(conversationChange({ ...initialClosedConv, messageCount: nextCount }));
            phase2ReceiptGroups.push(atomicGroup);
          };

          const processedCallRefs = new Set<string>();
          for (const decl of unpairedDecls) {
            processedCallRefs.add(decl.callRef);
            const rawCall = branchRecords.get(`call:${decl.callRef}`);
            if (!isJsonObject(rawCall)) {
              const receipt = errorContent('cancelled', `Tool "${decl.name}" cancelled because conversation closed.`);
              const msgCh = messageChange(tid, {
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
              });
              msgCursor += 1;
              recordPairedReceipt(null, msgCh, msgCursor);
              pairedRefs.add(decl.callRef);
              hasBusinessSettlement = true;
              continue;
            }
            const call = parseCall(decl.callRef, rawCall);
            if (call.status === 'running') {
              const settled = buildCloseRunningCallSettlement(call);
              const callCh = callChange({
                ...call,
                ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                  ? { schedule: { ...call.schedule, delivered: true } }
                  : {}),
                status: settled.status,
                ...(settled.isUncertain ? { effectUncertain: true } : {}),
                receiptContent: settled.receipt,
                receiptIsError: true,
                error: {
                  code: settled.code,
                  message: settled.message,
                  ...(settled.isUncertain ? { effectUncertain: true } : {}),
                },
              });
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content: settled.receipt,
                callRef: call.callRef,
                callId: decl.callId,
                name: call.name,
                isError: true,
                turnId: call.turnId,
                requestId: call.requestId,
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
            } else {
              const content = call.receiptContent ?? errorContent('cancelled', `Tool "${call.name}" cancelled because conversation closed.`);
              const isError = call.receiptIsError ?? (call.status !== 'succeeded');
              const callCh = call.schedule?.ack !== undefined && call.schedule.delivered !== true
                ? callChange({ ...call, schedule: { ...call.schedule, delivered: true } })
                : null;
              const msgCh = messageChange(tid, {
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
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
            }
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
            const settled = buildCloseRunningCallSettlement(call);
            const callCh = callChange({
              ...call,
              ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                ? { schedule: { ...call.schedule, delivered: true } }
                : {}),
              status: settled.status,
              ...(settled.isUncertain ? { effectUncertain: true } : {}),
              receiptContent: settled.receipt,
              receiptIsError: true,
              error: {
                code: settled.code,
                message: settled.message,
                ...(settled.isUncertain ? { effectUncertain: true } : {}),
              },
            });
            if (!pairedRefs.has(call.callRef)) {
              const callId = callIdByRef.get(call.callRef) ?? call.callId ?? call.schedule?.callId ?? call.callRef;
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content: settled.receipt,
                callRef: call.callRef,
                callId,
                name: call.name,
                isError: true,
                turnId: call.turnId,
                requestId: call.requestId,
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
              pairedRefs.add(call.callRef);
            } else {
              phase3Changes.push(callCh);
            }
            hasBusinessSettlement = true;
          }

          if (conv.stagedEvents.length > 0) {
            hasBusinessSettlement = true;
          }

          const closedConv: ConversationRecord = {
            ...initialClosedConv,
            messageCount: msgCursor,
          };
          const convMutated = isNewlyClosed
            || alreadyClosedNeedsCleanup
            || msgCursor !== conv.messageCount;
          if (convMutated) {
            updatedConvs.push(closedConv);
          }
        }

        // 5. OTP `DOWN`: settle all remaining open `delegation:*` targeting any settled conversation in subtree.
        const closedDels = settleClosedSubtreeDelegationsChanges(branchRecords, settlementSet, new Set(), stamp);
        if (closedDels.changes.length > 0) {
          phase3Changes.push(...closedDels.changes);
          hasBusinessSettlement = true;
        }

        const rootClosed = updatedConvs.find(c => c.conversationId === targetId) ?? target;
        const extraChanges = options.buildExtraChanges !== undefined
          ? options.buildExtraChanges(rootClosed)
          : [];

        const completedLingeringIntentChanges: Change[] = lingeringIntentIds.map(tid => {
          const existing = lingeringIntentsById.get(tid)!;
          return subtreeCloseChange({
            targetConversationId: tid,
            status: 'completed',
            startedAt: existing.startedAt,
            completedAt: stamp,
          });
        });
        const emitSafePoint = hasBusinessSettlement || lingeringIntentIds.length > 0;

        const singleBatchChanges: Change[] = [
          ...phase3Changes,
          ...singleBatchReceiptChanges,
          ...updatedConvs.map(c => conversationChange(c)),
          ...(nextMeta === null ? [] : [sessionMetaChange(nextMeta)]),
          ...extraChanges,
          ...completedLingeringIntentChanges,
        ];

        if (singleBatchChanges.length > 0) {
          if (estimateChangesBytes(singleBatchChanges) <= CLOSE_CHUNK_BUDGET_BYTES) {
            ctx.commitInternal(singleBatchChanges, { safePoint: emitSafePoint });
          } else {
            // 3-invariant recoverable chunked close (`<= 512 KiB` per commit) with durable `subtree-close:<targetId>` intent:
            //   - Batch 1 atomically commits `subtree-close:<targetId>(status: 'closing')` + `targetId(closed)` + `nextMeta`
            //     so even a mid-Phase-1 crash blocks admissions on every unsealed descendant until `recover()` converges.
            //   - Final chunk atomically commits `status: 'completed'` for `targetId` AND every lingering nested intent
            //     + `extraChanges` + `safePoint`.
            const existingTargetIntent = lingeringIntentsById.get(targetId);
            const intentStart: SubtreeCloseIntentRecord = {
              targetConversationId: targetId,
              status: 'closing',
              startedAt: existingTargetIntent !== undefined ? existingTargetIntent.startedAt : stamp,
            };

            const phase1Groups: Change[][] = [];
            const targetInit = initialClosedById.get(targetId);
            const firstBarrierGroup: Change[] = [subtreeCloseChange(intentStart)];
            if (targetInit !== undefined) firstBarrierGroup.push(conversationChange(targetInit));
            if (nextMeta !== null) firstBarrierGroup.push(sessionMetaChange(nextMeta));
            phase1Groups.push(firstBarrierGroup);
            for (const tid of settlementIds) {
              if (tid === targetId) continue;
              const initConv = initialClosedById.get(tid);
              if (initConv !== undefined) phase1Groups.push([conversationChange(initConv)]);
            }

            const chunks: Change[][] = [
              ...packChangeGroupsIntoChunks(phase1Groups),
              ...packChangeGroupsIntoChunks(phase2ReceiptGroups),
              ...packChangeGroupsIntoChunks(phase3Changes.map(ch => [ch])),
            ];
            const finalCompletedIntentIds = new Set<string>([...lingeringIntentIds, targetId]);
            const finalCompletedIntentChanges: Change[] = [...finalCompletedIntentIds].map(tid => {
              const existing = lingeringIntentsById.get(tid);
              return subtreeCloseChange({
                targetConversationId: tid,
                status: 'completed',
                startedAt: existing !== undefined ? existing.startedAt : stamp,
                completedAt: stamp,
              });
            });
            const finalTailChanges: Change[] = [
              ...extraChanges,
              ...finalCompletedIntentChanges,
            ];
            if (chunks.length === 1 && finalTailChanges.length > 0 && estimateChangesBytes([...chunks[0]!, ...finalTailChanges]) <= CLOSE_CHUNK_BUDGET_BYTES) {
              // Collapsed into a single commit: strip redundant `closing` intent for `targetId` while still completing all pre-existing lingering intents.
              const collapsed = chunks[0]!.filter(ch => ch.id !== subtreeCloseKey(targetId));
              chunks[0] = [
                ...collapsed,
                ...extraChanges,
                ...completedLingeringIntentChanges,
              ];
            } else if (finalTailChanges.length > 0) {
              const last = chunks[chunks.length - 1];
              if (
                chunks.length > 1
                && last !== undefined
                && estimateChangesBytes([...last, ...finalTailChanges]) <= CLOSE_CHUNK_BUDGET_BYTES
              ) {
                chunks[chunks.length - 1] = [...last, ...finalTailChanges];
              } else {
                chunks.push(...packChangeGroupsIntoChunks(finalTailChanges.map(ch => [ch])));
              }
            }
            for (let i = 0; i < chunks.length; i += 1) {
              const chunk = chunks[i]!;
              const isFinal = i === chunks.length - 1;
              ctx.commitInternal(chunk, { safePoint: isFinal && emitSafePoint });
              for (const ch of chunk) {
                if (ch.id === 'session:meta' && nextMeta !== null) {
                  ctx.registry.adoptMeta(nextMeta);
                } else if (ch.id.startsWith('conversation:')) {
                  const adopted = ch.value as ConversationRecord;
                  ctx.registry.adoptConversation(adopted);
                  ctx.drivers.get(adopted.conversationId)?.markClosedSynchronized();
                }
              }
            }
          }
        }
        ctx.registry.waitGraph.removeDelegationEdges([...closedDels.settledCallRefs, ...closingOwnedOpenRefs]);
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
          affectedDelegatorIds: [...closedDels.affectedDelegatorIds],
          result: {
            conversationId: targetId,
            lifecycle: 'closed' as const,
            closedAt: rootClosed.closedAt ?? stamp,
            closedSubtreeCount: newlyClosedIds.length,
            alreadyClosed: newlyClosedIds.length === 0,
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
      if ('affectedDelegatorIds' in step) {
        for (const delegatorId of step.affectedDelegatorIds) {
          ctx.registry.waitGraph.notify(delegatorId);
        }
      }
      return step.result;
    }
  } finally {
    releaseClosingIds(ctx.closingConversations, acquiredClosing);
  }
}
