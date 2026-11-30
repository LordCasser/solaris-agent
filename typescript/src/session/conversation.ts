/** ConversationHandle facade, SidebandPort wiring, peer observe projection, and child delegation spawning. */
import { isReasoningEffort } from '../definitions/configOptions.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ProviderProtocol } from '../llm/types.js';
import type { ActivityView } from '../observation/activity.js';
import type { ContextView } from '../observation/context.js';
import { projectTurns, type TurnListEntry } from '../observation/inputs.js';
import type { MessagePage } from '../observation/views.js';
import { BINDING_KEY, bindingRecord } from '../records/binding.js';
import {
  loadConversationMessages,
  type CompactionViewRecord,
  type ConversationRecord,
  type ReActPhase,
  type StoredMessage,
} from '../records/conversation.js';
import { loadTaskBoard, type TaskBoardRecord } from '../records/taskBoard.js';
import type { PostEventOptions, PostEventResult } from '../runtime/collaboration/inbox.js';
import type { ObserveItem } from '../runtime/collaboration/observe.js';
import type { SpawnArguments } from '../runtime/collaboration/spawn.js';
import { effectiveMaxOutputTokens, type ContextBudgetSnapshot } from '../runtime/context/request.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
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
import type { CommitMutex, HostSurfaceSnapshot } from '../surface/snapshot.js';
import type { ListToolsFilter, SessionToolView } from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { clone } from '../util/json.js';
import { now } from '../util/time.js';
import type {
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
} from './directive.js';
import type { ConversationRegistry } from './registry.js';

export type ResolveSpawnMetadataContext = {
  readonly sessionId: string;
  readonly parentConversationId: string;
  readonly parentProfileId: string;
  readonly parentMetadata?: Readonly<Record<string, unknown>>;
  readonly childConversationId: string;
  readonly profileId: string;
};

export type ResolveSpawnMetadata = (
  ctx: ResolveSpawnMetadataContext,
) => Record<string, unknown> | null | undefined | Promise<Record<string, unknown> | null | undefined>;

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
  const msgs = loadConversationMessages(branchRecords, cid);
  const lastAssistant = [...msgs].reverse().find(m => m.role === 'assistant' && m.content.trim().length > 0);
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
    ...(lastAssistant === undefined ? {} : { lastAssistantPreview: lastAssistant.content.slice(0, 200) }),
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
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly pendingSpawnIds: Set<string>;
  readonly pendingSpawnProfiles: Map<string, string>;
  readonly pendingSpawnCountsByParent: Map<string, number>;
  readonly resolveSpawnMetadata?: ResolveSpawnMetadata;
  readonly computeAvailableHash?: (profileIds: Iterable<string>) => string;
  requireOpen(): void;
  currentBranchId(): string;
  currentSeq(): number;
  getAvailableHash(): string;
  setAvailableHash(hash: string): void;
  commitInternal(changes: readonly Change[]): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

/** Reserve slot under lock, invoke optional host `resolveSpawnMetadata`, commit child conversation, and submit initial prompt. */
export async function spawnChildConversation(
  ctx: SpawnChildContext,
  parentId: string,
  turnId: string,
  callRef: string,
  args: SpawnArguments,
  signal: AbortSignal,
): Promise<{ conversation: ConversationRecord; turnId: string }> {
  const childConversationId = args.conversationId ?? `conv_${newRef().slice(0, 12)}`;

  let reservationReleased = false;
  const releaseReservation = (): void => {
    if (reservationReleased) return;
    reservationReleased = true;
    ctx.pendingSpawnIds.delete(childConversationId);
    ctx.pendingSpawnProfiles.delete(childConversationId);
    const cur = ctx.pendingSpawnCountsByParent.get(parentId) ?? 0;
    if (cur <= 1) ctx.pendingSpawnCountsByParent.delete(parentId);
    else ctx.pendingSpawnCountsByParent.set(parentId, cur - 1);
  };

  // Pre-validate topology & delegation invariants AND reserve ID/slot under lock BEFORE running external `resolveSpawnMetadata`.
  const parentSnapshot = await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    if (signal.aborted) {
      throw new ServiceError('cancelled');
    }
    const parentConv = ctx.registry.peek(parentId);
    if (parentConv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
    }
    if (parentConv.lifecycle !== 'active' || parentConv.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }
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
    ctx.pendingSpawnIds.add(childConversationId);
    ctx.pendingSpawnProfiles.set(childConversationId, args.profileId);
    ctx.pendingSpawnCountsByParent.set(parentId, (ctx.pendingSpawnCountsByParent.get(parentId) ?? 0) + 1);
    return clone(parentConv);
  });

  try {
    let childMetadata: Record<string, unknown> | undefined =
      parentSnapshot.metadata === undefined ? undefined : clone(parentSnapshot.metadata);
    if (ctx.resolveSpawnMetadata !== undefined) {
      const resolved = await ctx.resolveSpawnMetadata({
        sessionId: ctx.sessionId,
        parentConversationId: parentId,
        parentProfileId: parentSnapshot.profileKey,
        ...(parentSnapshot.metadata === undefined
          ? {}
          : { parentMetadata: Object.freeze(clone(parentSnapshot.metadata)) }),
        childConversationId,
        profileId: args.profileId,
      });
      if (resolved === null) {
        childMetadata = undefined;
      } else if (resolved !== undefined) {
        childMetadata = resolved;
      }
    }

    return await ctx.commitMutex.run(async () => {
      ctx.requireOpen();
      if (signal.aborted) {
        throw new ServiceError('cancelled');
      }
      const liveParent = ctx.registry.peek(parentId);
      if (liveParent === undefined || liveParent.lifecycle !== 'active' || liveParent.activeTurnId !== turnId) {
        throw new ServiceError('cancelled');
      }
      releaseReservation();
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
        createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
        branchId: ctx.currentBranchId(),
      });
      const changes: Change[] = [...prepared.changes];
      if (ctx.computeAvailableHash !== undefined) {
        const profileIds = new Set(ctx.registry.all().map(c => c.profileKey));
        profileIds.add(prepared.record.profileKey);
        const expandedHash = ctx.computeAvailableHash(profileIds);
        if (expandedHash !== ctx.getAvailableHash()) {
          ctx.setAvailableHash(expandedHash);
          changes.push({ id: BINDING_KEY, value: bindingRecord(expandedHash, now()) });
        }
      }
      ctx.commitInternal(changes);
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
    releaseReservation();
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
