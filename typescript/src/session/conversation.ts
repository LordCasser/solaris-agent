/** ConversationHandle facade, SidebandPort wiring, peer observe projection, and unified `resolveSpawn` child delegation. */
import { isReasoningEffort } from '../definitions/configOptions.js';
import { isValidSkillId } from '../definitions/skill.js';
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
  loadConversationMessages,
  messageKey,
  parseStoredMessage,
  validateConversationMetadata,
  type CompactionViewRecord,
  type ConversationRecord,
  type ReActPhase,
  type StoredMessage,
} from '../records/conversation.js';
import { loadTaskBoard, type TaskBoardItemInput, type TaskBoardRecord } from '../records/taskBoard.js';
import type { PostEventOptions, PostEventResult } from '../runtime/collaboration/inbox.js';
import type { ObserveItem } from '../runtime/collaboration/observe.js';
import type { SpawnArguments } from '../runtime/collaboration/spawn.js';
import { effectiveMaxOutputTokens, type ContextBudgetSnapshot } from '../runtime/context/request.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import { raceWithAbort } from '../runtime/execution/types.js';
import {
  runConversationProbe,
  type ProbeOptions,
  type ProbeResult,
  type SidebandOutcome,
  type SidebandPort,
  type SidebandSpec,
} from '../runtime/sideband.js';
import { canReadConversationTaskBoard } from '../runtime/taskboard.js';
import type { Change } from '../storage/journal.js';
import { resolveProfileAllowedSkillIds, type LoadedSkillSnapshot } from '../surface/skills.js';
import type { CommitMutex, HostSurfaceSnapshot } from '../surface/snapshot.js';
import type { ListToolsFilter, SessionToolView } from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';
import type {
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
  readonly parentMetadata?: Readonly<Record<string, unknown>>;
  readonly parentPinnedSkills: readonly string[];
  readonly parentInstructionPreset: string | null;
  readonly childConversationId: string;
  readonly profileId: string;
  readonly requestedSkills?: readonly string[];
  readonly signal: AbortSignal;
};

/** Host override returned by `AgentServerOptions.resolveSpawn(ctx)`.
 *  - Top-level `null` / `undefined`: use all default rules (inherit `parentMetadata`, base skills, no preset/tasks).
 *  - Inside object: omitted `metadata` inherits `parentMetadata`; `metadata: null` clears metadata. */
export type SpawnResolution = {
  readonly metadata?: Record<string, unknown> | null;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string | null;
  readonly initialTasks?: readonly TaskBoardItemInput[];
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
};

export type ConversationHandleContext = {
  readonly registry: ConversationRegistry;
  requireOpen(): void;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  executeDirective(
    conversationId: string,
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: DirectiveOptions,
  ): Promise<DirectiveResult>;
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
    whenIdle: () => ctx.ensureDriver(conversationId).whenIdle(),
    resume: () => ctx.resume(conversationId),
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
  const board = canSeeBoard ? loadTaskBoard(branchRecords, cid) : null;
  return {
    conversationId: rec.conversationId,
    parentId: rec.parentId,
    profileKey: rec.profileKey,
    lifecycle: rec.lifecycle,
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
  getSurface(): HostSurfaceSnapshot;
  resolveCredential(credentialRef: string): string | Promise<string>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  currentBranchId(): string;
  activeCompactionViewOf(conversationId: string): CompactionViewRecord | null;
  commitInternal(changes: readonly Change[]): number;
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
    headroomTokens: initialProfile.context?.headroomTokens,
    captureSnapshot: () => ctx.ensureDriver(conversationId).captureSidebandSnapshot(),
    resolveModel: (overrideModel, overrideMaxOut, overrideEffort, kind) => {
      const liveConv = ctx.registry.peek(conversationId) ?? conv;
      const liveSurface = ctx.getSurface();
      const profile = liveSurface.profiles.get(liveConv.profileKey) ?? initialProfile;
      const allowed = new Set<string>(profile.models.allowed ?? [profile.models.default]);
      if (kind === 'compaction' && profile.context?.compaction?.model !== undefined) {
        allowed.add(profile.context.compaction.model);
      }
      if (overrideModel !== undefined && !allowed.has(overrideModel)) {
        throw new ServiceError('model-not-allowed', 400, {
          model: overrideModel,
          allowed: [...allowed],
        });
      }
      const modelKey = overrideModel ?? liveConv.activeBinding.model;
      const binding = liveSurface.modelCatalog.get(modelKey);
      if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: modelKey });
      const requestedMaxOut = overrideMaxOut !== undefined
        ? overrideMaxOut
        : kind === 'compaction'
          ? Math.min(4096, binding.entry.maxOutputTokens)
          : liveConv.activeBinding.maxOutputTokens;
      const maxOut = effectiveMaxOutputTokens(
        binding.entry,
        requestedMaxOut,
        binding.provider,
      );
      const effort = overrideEffort ?? liveConv.activeBinding.effort;
      if (overrideEffort !== undefined) {
        if (!isReasoningEffort(overrideEffort)) {
          throw new ServiceError('invalid-effort', 400, { effort: overrideEffort });
        }
        if (binding.entry.reasoningEfforts !== undefined && !binding.entry.reasoningEfforts.includes(overrideEffort)) {
          throw new ServiceError('effort-not-supported', 400, {
            model: modelKey,
            effort: overrideEffort,
            supported: binding.entry.reasoningEfforts,
          });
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
    currentBranchId: () => ctx.currentBranchId(),
    currentCompactionView: () => ctx.activeCompactionViewOf(conversationId),
    commitChanges: changes => ctx.commitInternal(changes),
    onSidebandStart: runId => {
      ctx.inFlightSidebands.add(runId);
    },
    onSidebandEnd: runId => {
      ctx.inFlightSidebands.delete(runId);
    },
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
  readonly pendingSpawnCountsByParent: Map<string, number>;
  readonly resolveSpawn?: ResolveSpawn;
  requireOpen(): void;
  getSurface(): HostSurfaceSnapshot;
  getSkillSnapshot(): LoadedSkillSnapshot;
  ensureProfileSkillSnapshot(profileId: string): LoadedSkillSnapshot;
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
};

const SPAWN_RESOLUTION_KEYS = new Set(['metadata', 'skills', 'instructionPreset', 'initialTasks']);

function parseRawSpawnResolution(raw: unknown): ParsedSpawnResolution {
  if (raw === null || raw === undefined) {
    return { metadataOverride: 'inherit' };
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

  return {
    metadataOverride,
    ...(metadata === undefined ? {} : { metadata }),
    ...(skills === undefined ? {} : { skills }),
    ...(instructionPreset === undefined ? {} : { instructionPreset }),
    ...(initialTasks === undefined ? {} : { initialTasks }),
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
    const cur = ctx.pendingSpawnCountsByParent.get(parentId) ?? 0;
    if (cur <= 1) ctx.pendingSpawnCountsByParent.delete(parentId);
    else ctx.pendingSpawnCountsByParent.set(parentId, cur - 1);
  };

  // Phase 1 (holding `commitMutex`): pre-validate topology, delegation, requested skills, and reserve slot/ID.
  const resolveContext = await ctx.commitMutex.run(async (): Promise<SpawnResolveContext> => {
    ctx.requireOpen();
    if (effectiveSignal.aborted) {
      throw new ServiceError('cancelled');
    }
    const parentConv = ctx.registry.peek(parentId);
    if (parentConv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
    }
    if (parentConv.lifecycle !== 'active' || parentConv.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }
    // Dry-run topology, depth, maxActiveChildren, allowedProfiles, toolPool, and ID uniqueness.
    ctx.registry.prepareCreate({
      conversationId: childConversationId,
      parentId,
      profileId: args.profileId,
      retention: args.retention,
      tools: args.tools,
      allowAskUser: args.allowAskUser,
      remainingDepth: args.remainingDepth,
      reservedIds: ctx.pendingSpawnIds,
      reservedChildCount: ctx.pendingSpawnCountsByParent.get(parentId) ?? 0,
      createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
      branchId: ctx.currentBranchId(),
    });

    // Validate model-requested `skills` strictly against `parentVisibleSkills ∩ childAllowedSkills` BEFORE `resolveSpawn`.
    if (args.skills !== undefined) {
      const surface = ctx.getSurface();
      const snapshot = ctx.getSkillSnapshot();
      const parentVisible = new Set<string>([
        ...(snapshot.manifest.profiles[parentConv.profileKey]?.allowedSkillIds ?? []),
        ...parentConv.activeBinding.loadedSkills,
      ]);
      const childProfile = surface.profiles.get(args.profileId)!;
      const childAllowed = Object.hasOwn(snapshot.manifest.profiles, args.profileId)
        ? new Set(snapshot.manifest.profiles[args.profileId]!.allowedSkillIds)
        : new Set(resolveProfileAllowedSkillIds(childProfile, surface.skills));
      for (const sid of args.skills) {
        if (!isValidSkillId(sid) || !parentVisible.has(sid) || !childAllowed.has(sid)) {
          throw new ServiceError('skill-not-allowed', 400, { skillId: sid, profileId: args.profileId });
        }
      }
    }

    ctx.pendingSpawnIds.add(childConversationId);
    ctx.pendingSpawnProfiles.set(childConversationId, args.profileId);
    ctx.pendingSpawnCountsByParent.set(parentId, (ctx.pendingSpawnCountsByParent.get(parentId) ?? 0) + 1);
    reservationHeld = true;

    return {
      sessionId: ctx.sessionId,
      parentConversationId: parentId,
      parentProfileId: parentConv.profileKey,
      ...(parentConv.metadata === undefined
        ? {}
        : { parentMetadata: Object.freeze(clone(parentConv.metadata)) }),
      parentPinnedSkills: Object.freeze([...parentConv.activeBinding.loadedSkills]),
      parentInstructionPreset: parentConv.activeBinding.instructionPreset ?? null,
      childConversationId,
      profileId: args.profileId,
      ...(args.skills === undefined ? {} : { requestedSkills: Object.freeze([...args.skills]) }),
      signal: effectiveSignal,
    };
  });

  try {
    // Unlocked external `resolveSpawn` invocation raced against cancel/session abort signal.
    let parsedResolution: ParsedSpawnResolution = { metadataOverride: 'inherit' };
    if (ctx.resolveSpawn !== undefined) {
      const raced = await raceWithAbort(Promise.resolve(ctx.resolveSpawn(resolveContext)), effectiveSignal);
      if (raced === 'aborted') {
        throw new ServiceError('cancelled');
      }
      parsedResolution = parseRawSpawnResolution(raced);
    }

    // Phase 2 (re-acquiring `commitMutex`): re-read live surface & live `skills.json`, incrementally materialize
    // `childProfile` if needed, recompute & re-validate `baseSkills` / `resolution.skills`, commit, and launch first turn.
    return await ctx.commitMutex.run(async () => {
      ctx.requireOpen();
      if (effectiveSignal.aborted) {
        throw new ServiceError('cancelled');
      }
      const liveParent = ctx.registry.peek(parentId);
      if (liveParent === undefined || liveParent.lifecycle !== 'active' || liveParent.activeTurnId !== turnId) {
        throw new ServiceError('cancelled');
      }

      const liveSurface = ctx.getSurface();
      const liveChildProfile = liveSurface.profiles.get(args.profileId);
      if (liveChildProfile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: args.profileId });
      }
      const liveParentProfile = liveSurface.profiles.get(liveParent.profileKey);

      // Incrementally materialize `childProfile` into `.skill-blobs/` and `skills.json` if newly introduced!
      const liveSkillSnapshot = ctx.ensureProfileSkillSnapshot(args.profileId);
      const childProfileSnap = liveSkillSnapshot.manifest.profiles[args.profileId];
      const childAllowedSet = new Set<string>(childProfileSnap?.allowedSkillIds ?? []);
      const childDefaultSkills = (childProfileSnap?.defaultSkills ?? []).filter(id => childAllowedSet.has(id));

      // Re-validate model `requestedSkills` against LIVE `parentVisibleSkills ∩ childAllowedSkills` (TOCTOU guard!).
      const liveParentVisible = new Set<string>([
        ...(liveSkillSnapshot.manifest.profiles[liveParent.profileKey]?.allowedSkillIds ?? []),
        ...liveParent.activeBinding.loadedSkills,
      ]);
      if (args.skills !== undefined) {
        for (const sid of args.skills) {
          if (!isValidSkillId(sid) || !liveParentVisible.has(sid) || !childAllowedSet.has(sid)) {
            throw new ServiceError('skill-not-allowed', 400, { skillId: sid, profileId: args.profileId });
          }
        }
      }

      // Compute LIVE `baseSkills = dedup(childDefault + (inheritSkills==='intersect' ? parentPinned ∩ childAllowed : []) + requestedSkills)`.
      const inheritSkills = liveParentProfile?.delegation?.inheritSkills === 'intersect'
        ? liveParent.activeBinding.loadedSkills.filter(sid => childAllowedSet.has(sid))
        : [];
      const baseSkills = dedupPreserveOrder([
        ...childDefaultSkills,
        ...inheritSkills,
        ...(args.skills ?? []),
      ]);

      let finalLoadedSkills: readonly string[];
      if (parsedResolution.skills !== undefined) {
        for (const sid of parsedResolution.skills) {
          if (!isValidSkillId(sid) || !childAllowedSet.has(sid)) {
            throw new ServiceError('skill-not-allowed', 400, { skillId: sid, profileId: args.profileId });
          }
        }
        finalLoadedSkills = dedupPreserveOrder(parsedResolution.skills);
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

      // Release our own reservation atomically inside `commitMutex` right before `prepareCreate` + commit.
      releaseReservationLocked();
      const prepared = ctx.registry.prepareCreate({
        conversationId: childConversationId,
        parentId,
        profileId: args.profileId,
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

/** Cancel a conversation subtree bottom-up so descendants stop cleanly before their ancestor. */
export async function cancelConversationSubtree(
  registry: ConversationRegistry,
  ensureDriver: (cid: string) => ConversationTurnDriver,
  rootId: string,
  closeTarget: boolean,
): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }> {
  const subtree = registry.subtreeIds(rootId);
  const reverseOrder = [...subtree].reverse();
  let totalInteractions = 0;
  for (const cid of reverseOrder) {
    const driver = ensureDriver(cid);
    const shouldClose = cid === rootId ? closeTarget : true;
    const res = await driver.submitCancel(newRef(), shouldClose);
    totalInteractions += res.cancelledInteractions;
  }
  return { cancelledIds: subtree, cancelledInteractions: totalInteractions };
}
