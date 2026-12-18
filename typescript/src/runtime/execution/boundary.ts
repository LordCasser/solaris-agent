/** BoundaryCommit funnel, core surface pinning, 3-point atomic pre-dispatch re-check, and FrozenRequest preparation. */
import {
  DEFAULT_BACKGROUND_TRIGGER_RATIO,
  DEFAULT_BLOCKING_LIMIT_RATIO,
  DEFAULT_RECALL_SPINE_MAX_BYTES,
  resolveEffectiveMaxSessionTokens,
  type ProfileDefinition,
} from '../../definitions/profile.js';
import { modelBindingHash } from '../../definitions/provider.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import { latestClosedMessageIndex } from '../../records/closure.js';
import {
  compactReclaimedPendingDirective,
  compactionViewKey,
  conversationChange,
  loadActiveWindowMessages,
  loadQueuedPendingDirectives,
  messageChange,
  messageKey,
  parseStoredMessage,
  pendingDirectiveChange,
  pendingDirectiveKey,
  sessionMetaChange,
  type ActiveBinding,
  type CompactionViewRecord,
  type ConversationRecord,
  type PendingDirectiveRecord,
  type PendingDirectiveStatus,
  type SessionMetaRecord,
  type StoredMessage,
} from '../../records/conversation.js';
import { delegationChange } from '../../records/delegation.js';
import {
  buildDelegationSettledEvent,
  buildRouteHandoffEvent,
  materializeRuntimeEvents,
  type StagedRuntimeEventRecord,
} from '../../records/runtimeEvent.js';
import { loadTaskBoard } from '../../records/taskBoard.js';
import type { Change } from '../../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackReason,
} from '../../surface/bindingFallback.js';
import {
  toolFingerprint,
  type HostSurfaceSnapshot,
  type ModelBinding,
  type ToolGroupSnapshot,
} from '../../surface/snapshot.js';
import {
  deriveAdmittedDeferredTools,
  resolveConversationToolStates,
} from '../../surface/toolPool.js';
import { newRef } from '../../util/ids.js';
import { clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  collectDelegatorTurnOpenCallRefs,
  collectUndeliveredSettledDelegations,
  settleTargetPausedDelegationsChanges,
} from '../collaboration/delegationLifecycle.js';
import {
  drainInboxToEvents,
  hasConversationPersistedArtifacts,
  hasTransferredArtifacts,
  loadQueuedInbox,
} from '../collaboration/inbox.js';
import { buildConversationMessages, providerToolReceiptMessages } from '../context/messages.js';
import {
  buildAnnouncedToolPool,
  buildToolChangesNotice,
  buildToolFingerprints,
  computeBudgetWithRaw,
  computeContextBudget,
  effectiveMaxOutputTokens,
  findLastCommittedTurnAnnouncedPool,
  projectLayer7NoticeMessages,
  resolveInputTokenCalibrationRatio,
  type AnnouncedToolPool,
  type ContextBudgetSnapshot,
  type FrozenRequest,
  type Layer7Notice,
} from '../context/request.js';
import { modelTools } from '../context/registry.js';
import {
  assembleConversationCapabilities,
  resolveEffectiveEffort,
  type AssembledCapabilities,
} from '../context/selection.js';
import { deriveContextUnits, projectEffectiveMessages } from '../context/units.js';
import {
  collectPendingLateSchedulingResults,
  type SchedulingTurn,
} from '../scheduler/schedulingTurn.js';
import type { SidebandSnapshot } from '../sideband.js';
import { computeTaskBoardNotice } from '../taskboard.js';
import { isSessionTokenWatermarkReached } from './quotas.js';
import type { DriverExecutionContext, PendingDirectiveItem, ReducedBehaviorSet } from './types.js';

/** Compose effective HostSurface for one conversation: pins core surface for the active turn
 *  while applying live dynamic `toolGroups` at every BoundaryCommit. */
export function resolveEffectiveTurnSurface(
  pinnedCoreSurface: HostSurfaceSnapshot | null,
  live: HostSurfaceSnapshot,
): HostSurfaceSnapshot {
  if (pinnedCoreSurface === null || pinnedCoreSurface === live) {
    return live;
  }

  let coreTools = pinnedCoreSurface.coreTools;
  let coreCopied = false;
  for (const [name, pinnedTool] of pinnedCoreSurface.coreTools) {
    const liveTool = live.coreTools.get(name);
    if (
      liveTool !== undefined
      && liveTool !== pinnedTool
      && toolFingerprint(liveTool) === toolFingerprint(pinnedTool)
    ) {
      if (!coreCopied) {
        coreTools = new Map(pinnedCoreSurface.coreTools);
        coreCopied = true;
      }
      (coreTools as Map<string, ToolDefinition>).set(name, liveTool);
    }
  }

  let toolGroups = live.toolGroups;
  let groupsCopied = false;
  for (const [gid, gSnap] of live.toolGroups) {
    let hasConflict = false;
    for (const name of gSnap.tools.keys()) {
      if (coreTools.has(name)) {
        hasConflict = true;
        break;
      }
    }
    if (hasConflict) {
      if (!groupsCopied) {
        toolGroups = new Map(live.toolGroups);
        groupsCopied = true;
      }
      const filteredTools = new Map<string, ToolDefinition>();
      for (const [name, tool] of gSnap.tools) {
        if (!coreTools.has(name)) {
          filteredTools.set(name, tool);
        }
      }
      (toolGroups as Map<string, ToolGroupSnapshot>).set(gid, {
        ...gSnap,
        tools: filteredTools,
      });
    }
  }

  const allTools = new Map<string, ToolDefinition>(coreTools);
  for (const groupSnap of toolGroups.values()) {
    for (const [name, tool] of groupSnap.tools) {
      if (!allTools.has(name)) {
        allTools.set(name, tool);
      }
    }
  }
  return {
    ...pinnedCoreSurface,
    generation: live.generation,
    coreTools,
    toolGroups,
    allTools,
  };
}

/** Single shared atomic pre-dispatch re-check against `effectiveTurnSurface()` + 3-layer overrides + `toolFingerprint`.
 *  Guards (1) before `evaluateToolApproval`, (2) inside `commitMutex` right before writing `dispatchStarted: true`,
 *  and (3) inside `commitMutex` in `resumeRecoveredPendingInteractions`. */
export function recheckDomainToolBeforeDispatch(
  ctx: DriverExecutionContext,
  conv: ConversationRecord,
  callName: string,
  expectedFingerprint?: string,
):
  | { readonly ok: true; readonly def: ToolDefinition }
  | { readonly ok: false; readonly code: 'tool-disabled' | 'tool-changed'; readonly message: string } {
  const surface = ctx.effectiveTurnSurface();
  const profile = surface.profiles.get(conv.profileKey);
  if (profile === undefined) {
    return {
      ok: false,
      code: 'tool-disabled',
      message: `Profile "${conv.profileKey}" is no longer available for tool "${callName}".`,
    };
  }
  const admitted = deriveAdmittedDeferredTools(ctx.host.records, conv.conversationId, ctx.host.firstCommitSeq);
  const resolved = resolveConversationToolStates({
    conversation: conv,
    profile,
    surface,
    overrides: ctx.host.getOverrides(),
    admittedOrdered: admitted,
  });
  const state = resolved.byName.get(callName);
  if (state === undefined || state.status !== 'active') {
    return {
      ok: false,
      code: 'tool-disabled',
      message: `Tool "${callName}" is disabled or no longer available before dispatch.`,
    };
  }
  if (expectedFingerprint !== undefined) {
    const liveFingerprint = toolFingerprint(state.tool);
    if (liveFingerprint !== expectedFingerprint) {
      return {
        ok: false,
        code: 'tool-changed',
        message: `Tool "${callName}" declaration changed before dispatch.`,
      };
    }
  }
  return { ok: true, def: state.tool };
}

/** Assemble deterministic capabilities & KV-cacheable prefix for this conversation. */
export function assembleDriverCapabilities(
  ctx: DriverExecutionContext,
  conv?: ConversationRecord,
  surfaceOverride?: HostSurfaceSnapshot,
  includeDeferredToolCatalog = true,
): AssembledCapabilities {
  const record = conv ?? ctx.host.getConversation(ctx.host.conversationId);
  if (record === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: ctx.host.conversationId });
  }
  const surface = surfaceOverride ?? ctx.effectiveTurnSurface();
  const profile = ctx.activeProfile(surface);
  const activeView = ctx.host.getActiveCompactionView(ctx.host.conversationId);
  const admittedOrdered = deriveAdmittedDeferredTools(
    ctx.host.records,
    ctx.host.conversationId,
    ctx.host.firstCommitSeq,
  );
  return assembleConversationCapabilities({
    conversation: record,
    profile,
    surface,
    overrides: ctx.host.getOverrides(),
    workspaceInstructions: surface.workspaceInstructions,
    admittedDeferredTools: admittedOrdered,
    includeDeferredToolCatalog,
    hasCompactedHistory: activeView !== null && activeView.entries.some(e => e.kind === 'compact'),
    hasAnyDescendants: ctx.host.hasAnyDescendants(),
    hasActiveBackgroundTasks: ctx.host.backgroundTasks.hasActiveForConversation(ctx.host.conversationId),
    hasInboxArtifacts: hasTransferredArtifacts(ctx.host.records, ctx.host.conversationId),
    hasOwnPersistedArtifacts: hasConversationPersistedArtifacts(ctx.host.records, ctx.host.conversationId),
    effort: record.activeBinding.effort,
  });
}

/** Capture a non-blocking Stage 1 SidebandSnapshot with exact KV Prefix & closed ContextUnits. */
export function captureDriverSidebandSnapshot(
  ctx: DriverExecutionContext,
  includeDeferredToolCatalog?: boolean,
): SidebandSnapshot {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: ctx.host.conversationId });
  }
  const surface = ctx.effectiveTurnSurface();
  const profile = ctx.activeProfile(surface);
  const spineMaxBytes = profile.context?.recall?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES;
  const caps = assembleDriverCapabilities(ctx, conv, surface, includeDeferredToolCatalog);
  const activeView = ctx.host.getActiveCompactionView(conv.conversationId);
  const rawMessages = loadActiveWindowMessages(ctx.host.records, conv.conversationId, activeView);
  const maxClosedIndex = latestClosedMessageIndex(ctx.host.records, conv.conversationId, rawMessages);
  const closedRaw = maxClosedIndex < 0 ? [] : rawMessages.filter(m => m.index <= maxClosedIndex);
  const derived = deriveContextUnits(
    closedRaw,
    activeView,
    idx => ctx.host.firstCommitSeq(`conv:${conv.conversationId}:msg:${idx}`) ?? (idx + 1),
    {
      spineMaxBytes,
      spineSource: { conversationId: conv.conversationId, records: ctx.host.records },
    },
  );
  const closedMessages: StoredMessage[] = [];
  for (const unit of derived.units) {
    closedMessages.push(...unit.messages);
  }
  if (conv.stagedEvents.length > 0) {
    const overlay = materializeRuntimeEvents({
      events: conv.stagedEvents,
      startIndex: derived.snapshotMsgIndex >= 0 ? derived.snapshotMsgIndex + 1 : 0,
    });
    closedMessages.push(...overlay);
  }
  const logicalHistory = buildConversationMessages(closedMessages);
  const messages: ModelMessage[] = providerToolReceiptMessages([
    { role: 'system', content: caps.systemPrefix },
    ...logicalHistory,
  ]);
  return {
    conversationId: conv.conversationId,
    branchId: conv.activeBranchId,
    snapshotSeq: derived.snapshotSeq,
    snapshotMsgIndex: derived.snapshotMsgIndex,
    nextUnitOrdinal: derived.nextUnitOrdinal,
    nextSummaryOrdinal: derived.nextSummaryOrdinal,
    units: derived.units,
    activeCompactionView: activeView,
    systemPrefix: caps.systemPrefix,
    lockedTools: modelTools(caps.tools),
    messages,
  };
}

/** Compute current live context budget snapshot for `conversation.contextBudget()`. */
export function computeDriverContextBudget(ctx: DriverExecutionContext): ContextBudgetSnapshot {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: ctx.host.conversationId });
  }
  const surface = ctx.effectiveTurnSurface();
  const profile = ctx.activeProfile(surface);
  const caps = ctx.assembleCapabilities(conv, surface);
  const activeView = ctx.host.getActiveCompactionView(conv.conversationId);
  const rawMessages = loadActiveWindowMessages(ctx.host.records, conv.conversationId, activeView);
  const projected = projectEffectiveMessages(rawMessages, activeView, {
    spineMaxBytes: profile.context?.recall?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES,
    spineSource: { conversationId: conv.conversationId, records: ctx.host.records },
  });
  const logical = buildConversationMessages(projected);
  const messages: ModelMessage[] = [
    { role: 'system', content: caps.systemPrefix },
    ...logical,
  ];
  const resolved = resolveExecutionBindingOrThrow({
    surface,
    policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
    sessionId: ctx.host.sessionId,
    conversationId: conv.conversationId,
    profileId: conv.profileKey,
    currentBinding: conv.activeBinding,
  });
  const binding = resolved.catalogBinding;
  const bindingHash = modelBindingHash(binding.model, binding.provider, binding.entry);
  const maxOut = effectiveMaxOutputTokens(binding.entry, resolved.binding.maxOutputTokens, binding.provider);
  const tools = modelTools(caps.tools);
  const compactionViewCommitSeq = activeView === null
    ? 0
    : (ctx.host.firstCommitSeq(compactionViewKey(conv.conversationId, activeView.viewId)) ?? 0);
  const calibrationRatio = resolveInputTokenCalibrationRatio({
    records: ctx.host.records,
    conversationId: conv.conversationId,
    activeModel: binding.model,
    activeModelBindingHash: bindingHash,
    activeCompactionView: activeView,
    compactionViewCommitSeq,
    firstCommitSeq: ctx.host.firstCommitSeq,
  });
  const effectiveEffort = resolveEffectiveEffort(resolved.binding);
  return computeContextBudget({
    entry: binding.entry,
    protocol: binding.provider.type,
    maxOutputTokens: maxOut,
    headroomOverride: profile.context?.headroomTokens,
    messages,
    ...(tools.length === 0 ? {} : { tools }),
    ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
    activeModelKey: binding.model,
    activeModelBindingHash: bindingHash,
    calibrationRatio,
  });
}

export function toPendingDirectiveRecord(
  ctx: DriverExecutionContext,
  item: PendingDirectiveItem,
  status: PendingDirectiveStatus,
  stamp: string,
): PendingDirectiveRecord {
  const order = ++ctx.nextDirectiveOrder;
  return {
    requestId: item.requestId,
    conversationId: ctx.host.conversationId,
    control: item.control as 'followUp' | 'steer' | 'interrupt',
    reduced: clone(item.reduced) as Record<string, unknown>,
    nextBinding: clone(item.nextBinding),
    ...(item.nextMaxSessionTokens === undefined ? {} : { nextMaxSessionTokens: item.nextMaxSessionTokens }),
    ...(item.delegation === undefined ? {} : { delegation: clone(item.delegation) }),
    ...(item.reclaimQueuedInputs === undefined ? {} : { reclaimQueuedInputs: item.reclaimQueuedInputs }),
    ...(item.cancelRunningTools === undefined ? {} : { cancelRunningTools: item.cancelRunningTools }),
    ...(item.discardUncommittedDraft === undefined ? {} : { discardUncommittedDraft: item.discardUncommittedDraft }),
    status,
    order,
    createdAt: stamp,
    ...(status === 'queued' ? {} : { settledAt: stamp }),
  };
}

export function settleDurableDirectiveChange(
  ctx: DriverExecutionContext,
  requestId: string,
  status: 'included' | 'reclaimed',
  stamp: string,
): Change | null {
  const raw = ctx.host.records.get(pendingDirectiveKey(ctx.host.conversationId, requestId));
  if (!isJsonObject(raw) || raw.status !== 'queued') return null;
  const existing = raw as unknown as PendingDirectiveRecord;
  if (status === 'reclaimed') {
    return pendingDirectiveChange(compactReclaimedPendingDirective(existing, stamp));
  }
  return pendingDirectiveChange({ ...existing, status, settledAt: stamp });
}

export function reclaimDurableDirectives(
  ctx: DriverExecutionContext,
  includeFollowUps: boolean,
  stamp: string,
): { readonly changes: Change[]; readonly reclaimed: PendingDirectiveRecord[] } {
  const changes: Change[] = [];
  const reclaimed: PendingDirectiveRecord[] = [];
  for (const rec of loadQueuedPendingDirectives(ctx.host.records, ctx.host.conversationId)) {
    if (!includeFollowUps && rec.control === 'followUp') continue;
    changes.push(pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp)));
    reclaimed.push(rec);
  }
  return { changes, reclaimed };
}

export function reclaimDurableDirectivesChanges(
  ctx: DriverExecutionContext,
  includeFollowUps: boolean,
  stamp: string,
): Change[] {
  return reclaimDurableDirectives(ctx, includeFollowUps, stamp).changes;
}

/** Whether a reduced directive carries a user message payload (text or multimodal parts). */
export function hasDirectiveMessage(reduced: ReducedBehaviorSet): boolean {
  return reduced.message !== undefined || reduced.messageParts !== undefined;
}

/** Pure sequential binding delta application with cross-model `effort` clearing and `maxOutputTokens` clamping.
 *  Shared by Stage 2 sequential preflight (`session/directive.ts`), `configure()`, `BoundaryCommit`,
 *  idle binding-only commit, and post-turn / recovery `followUp` drain so queued directives NEVER clobber each other. */
export function applyBindingDelta(
  base: ActiveBinding,
  reduced: ReducedBehaviorSet,
  catalog: ReadonlyMap<string, ModelBinding>,
  profile?: ProfileDefinition,
): ActiveBinding {
  if (Object.keys(reduced).length === 0) {
    return clone(base);
  }
  const nextModel = reduced.model ?? base.model;
  const modelBinding = catalog.get(nextModel);

  let nextEffort = reduced.effort !== undefined ? reduced.effort : base.effort;
  if (
    reduced.model !== undefined
    && reduced.effort === undefined
    && nextEffort !== undefined
    && nextEffort !== null
    && modelBinding !== undefined
  ) {
    const supportedEfforts = modelBinding.entry.reasoningEfforts ?? [];
    if (!supportedEfforts.includes(nextEffort)) {
      nextEffort = null;
    }
  }

  let nextMaxOutputTokens: number | undefined;
  if (reduced.maxOutputTokens === null) {
    if (profile?.models.maxOutputTokens !== undefined) {
      nextMaxOutputTokens = modelBinding !== undefined
        ? Math.min(profile.models.maxOutputTokens, effectiveMaxOutputTokens(modelBinding.entry, undefined, modelBinding.provider))
        : profile.models.maxOutputTokens;
    } else {
      nextMaxOutputTokens = undefined;
    }
  } else if (reduced.maxOutputTokens !== undefined) {
    nextMaxOutputTokens = reduced.maxOutputTokens;
  } else {
    nextMaxOutputTokens = base.maxOutputTokens ?? undefined;
  }
  if (nextMaxOutputTokens !== undefined && modelBinding !== undefined) {
    const modelCap = effectiveMaxOutputTokens(modelBinding.entry, undefined, modelBinding.provider);
    if (nextMaxOutputTokens > modelCap) {
      nextMaxOutputTokens = modelCap;
    }
  }

  const nextInstructionPreset = reduced.instructionPreset === undefined
    ? base.instructionPreset
    : reduced.instructionPreset === null
      ? undefined
      : reduced.instructionPreset;

  const nextSettlePreset = reduced.settlePreset === undefined
    ? base.settlePreset
    : reduced.settlePreset;

  const nextTools = reduced.tools === undefined
    ? base.tools
    : reduced.tools === null
      ? undefined
      : [...reduced.tools];

  const nextAllowAskUser = reduced.allowAskUser !== undefined
    ? reduced.allowAskUser
    : base.allowAskUser;

  const nextLoadedSkills = reduced.skills !== undefined
    ? [...reduced.skills]
    : [...base.loadedSkills];

  const nextTurnDurationMs = reduced.turnDurationMs === undefined
    ? base.turnDurationMs
    : reduced.turnDurationMs === null
      ? undefined
      : reduced.turnDurationMs;

  return clone({
    model: nextModel,
    ...(nextEffort === undefined ? {} : { effort: nextEffort }),
    ...(nextMaxOutputTokens === undefined ? {} : { maxOutputTokens: nextMaxOutputTokens }),
    ...(nextInstructionPreset === undefined ? {} : { instructionPreset: nextInstructionPreset }),
    ...(nextSettlePreset === undefined ? {} : { settlePreset: nextSettlePreset }),
    ...(nextTools === undefined ? {} : { tools: [...nextTools] }),
    allowAskUser: nextAllowAskUser,
    loadedSkills: [...nextLoadedSkills],
    ...(nextTurnDurationMs === undefined ? {} : { turnDurationMs: nextTurnDurationMs }),
  });
}

function upsertSessionMetaChange(changes: Change[], nextMeta: SessionMetaRecord): void {
  const change = sessionMetaChange(nextMeta);
  const idx = changes.findIndex(c => c.id === change.id);
  if (idx >= 0) {
    changes[idx] = change;
  } else {
    changes.push(change);
  }
}

export function applyDirectiveToConv(
  ctx: DriverExecutionContext,
  conv: ConversationRecord,
  item: PendingDirectiveItem,
  changes: Change[],
  msgCursor: number,
  stamp: string,
  turnId?: string,
  metaBox?: { current: SessionMetaRecord | null },
  catalogOverride?: ReadonlyMap<string, ModelBinding>,
): ConversationRecord {
  let nextCursor = msgCursor;
  if (hasDirectiveMessage(item.reduced)) {
    const userMsg: StoredMessage = {
      index: nextCursor,
      role: 'user',
      content: item.reduced.message ?? '',
      ...(item.reduced.messageParts === undefined ? {} : { parts: item.reduced.messageParts }),
      ...(turnId === undefined ? {} : { turnId }),
      requestId: item.requestId,
      createdAt: stamp,
    };
    changes.push(messageChange(conv.conversationId, userMsg));
    nextCursor += 1;
  }
  const nextMaxSessionTokens = item.reduced.maxSessionTokens !== undefined
    ? item.reduced.maxSessionTokens
    : item.nextMaxSessionTokens;
  if (nextMaxSessionTokens !== undefined) {
    const baseMeta = metaBox?.current ?? ctx.host.getSessionMeta();
    const nextMeta: SessionMetaRecord = { ...baseMeta, maxSessionTokens: nextMaxSessionTokens };
    upsertSessionMetaChange(changes, nextMeta);
    if (metaBox !== undefined) {
      metaBox.current = nextMeta;
    } else {
      ctx.host.adoptMeta(nextMeta);
    }
  }
  const surface = ctx.effectiveTurnSurface();
  const catalog = catalogOverride ?? surface.modelCatalog;
  const profile = surface.profiles.get(conv.profileKey) ?? ctx.host.getSurface().profiles.get(conv.profileKey);
  const nextBinding = applyBindingDelta(conv.activeBinding, item.reduced, catalog, profile);
  return {
    ...conv,
    activeBinding: nextBinding,
    pauseReason: undefined,
    pauseNote: undefined,
    messageCount: nextCursor,
  };
}

function pruneFollowUpIds(queue: PendingDirectiveItem[], ids: ReadonlySet<string>): void {
  if (ids.size === 0) return;
  for (let i = queue.length - 1; i >= 0; i -= 1) {
    if (ids.has(queue[i]!.requestId)) {
      queue.splice(i, 1);
    }
  }
}

/** BoundaryCommit:
 *  1. Apply staged `interrupt` / `steer` Directives sequentially via delta merge (empty `interrupt([])` pauses via WUNTRACED)
 *  2. Drain `stagedEvents`, queued `inbox`, late `tool_scheduling_results`, and QNX-filtered unseen `delegation_settled` as native `role: 'event'`
 *  3. Enforce Tier 3 `maxSessionTokens` -> `Paused(quota_paused)` (with POSIX WUNTRACED delegation settlement)
 *  4. Append single atomic `route_handoff` `role: 'event'` on cross-route tool continuations. */
export async function executeBoundaryCommit(
  ctx: DriverExecutionContext,
  turnId: string,
  currentRequestId: string,
): Promise<
  | { readonly kind: 'continue'; readonly requestId: string }
  | { readonly kind: 'paused' }
  | { readonly kind: 'cancelled' }
> {
  const cid = ctx.host.conversationId;
  return await ctx.host.runWithCommitLock(async () => {
    if (ctx.pendingCancel !== null || ctx.turnAbort?.signal.aborted || ctx.host.isClosing(cid)) {
      return { kind: 'cancelled' as const };
    }
    let conv = ctx.host.getConversation(cid);
    if (conv === undefined || conv.lifecycle === 'closed') {
      return { kind: 'cancelled' as const };
    }
    const changes: Change[] = [];
    const metaBox: { current: SessionMetaRecord | null } = { current: null };
    let nextRequestId = currentRequestId;
    const initialMsgCount = conv.messageCount;
    let msgCursor = conv.messageCount;
    const stamp = now();
    let fallbackReason: BindingFallbackReason | undefined;
    let bindingChangedByFallback = false;
    const boundarySurface = ctx.effectiveTurnSurface();
    const policy = ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK;

    const resolveConvBindingInBoundary = (target: ConversationRecord): ConversationRecord => {
      const res = resolveExecutionBindingOrThrow({
        surface: boundarySurface,
        policy,
        sessionId: ctx.host.sessionId,
        conversationId: cid,
        profileId: target.profileKey,
        currentBinding: target.activeBinding,
      });
      if (res.fallbackReason !== undefined) {
        fallbackReason = res.fallbackReason;
        bindingChangedByFallback = true;
        return { ...target, activeBinding: res.binding };
      }
      return target;
    };

    // Step 1: Apply Interrupt (highest priority) -> Steer (never dequeue queued followUps mid-Turn!).
    const interruptItem = ctx.pendingInterrupt;
    if (interruptItem !== null) {
      ctx.pendingInterrupt = null;
      nextRequestId = interruptItem.requestId;
      const settledInt = settleDurableDirectiveChange(ctx, interruptItem.requestId, 'included', stamp);
      if (settledInt !== null) changes.push(settledInt);
      const isEmpty = Object.keys(interruptItem.reduced).length === 0;
      if (isEmpty) {
        const pausedDels = settleTargetPausedDelegationsChanges(ctx.host.records, cid, 'user_interrupt', stamp);
        const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'user_interrupt',
          pauseNote: undefined,
          messageCount: msgCursor,
        };
        changes.push(...pausedDels.changes, conversationChange(pausedConv));
        ctx.host.commitChanges(changes);
        ctx.host.waitGraph.removeDelegationEdges([...pausedDels.settledCallRefs, ...ownedOpenRefs]);
        pruneFollowUpIds(ctx.followUpQueue, pausedDels.reclaimedDirectiveIds);
        if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
        ctx.host.adoptConversation(pausedConv);
        for (const delegatorId of pausedDels.affectedDelegatorIds) {
          ctx.host.waitGraph.notify(delegatorId);
        }
        return { kind: 'paused' as const };
      }
      if (interruptItem.reduced.model === undefined) {
        conv = resolveConvBindingInBoundary(conv);
      }
      conv = applyDirectiveToConv(ctx, conv, interruptItem, changes, msgCursor, stamp, turnId, metaBox);
      conv = resolveConvBindingInBoundary(conv);
      msgCursor = conv.messageCount;
    }

    while (ctx.steerQueue.length > 0) {
      const steer = ctx.steerQueue.shift()!;
      nextRequestId = steer.requestId;
      const settledSteer = settleDurableDirectiveChange(ctx, steer.requestId, 'included', stamp);
      if (settledSteer !== null) changes.push(settledSteer);
      if (steer.reduced.model === undefined) {
        conv = resolveConvBindingInBoundary(conv);
      }
      conv = applyDirectiveToConv(ctx, conv, steer, changes, msgCursor, stamp, turnId, metaBox);
      conv = resolveConvBindingInBoundary(conv);
      msgCursor = conv.messageCount;
    }

    // Resolve persisted `activeBinding` even when no steer/interrupt arrived (e.g. post-updateSurface or post-resume).
    conv = resolveConvBindingInBoundary(conv);

    // Step 2: Deterministic native `role: 'event'` drain:
    //         stagedEvents -> conversation_inbox_delivery -> late tool_scheduling_results -> delegation_settled.
    const eventsToMaterialize: StagedRuntimeEventRecord[] = [...conv.stagedEvents];

    const queuedInbox = loadQueuedInbox(ctx.host.records, cid);
    const drainedInbox = drainInboxToEvents(queuedInbox, stamp);
    if (drainedInbox.events.length > 0) {
      eventsToMaterialize.push(...drainedInbox.events);
      changes.push(...drainedInbox.changes);
    }

    let deliveredLateRefs: readonly string[] = [];
    if (ctx.schedulingTurn !== null) {
      const late = collectPendingLateSchedulingResults(
        ctx.host.records,
        turnId,
        ctx.schedulingTurn.limit,
        stamp,
      );
      if (late !== null) {
        eventsToMaterialize.push(late.event);
        changes.push(...late.callChanges);
        deliveredLateRefs = late.deliveredRefs;
      }
    }

    const undeliveredDelegations = collectUndeliveredSettledDelegations(ctx.host.records, cid, turnId);
    for (const d of undeliveredDelegations) {
      const settledStatus = d.status as 'completed' | 'failed' | 'cancelled' | 'closed' | 'paused';
      eventsToMaterialize.push(
        buildDelegationSettledEvent({
          delegationRef: d.delegationRef,
          targetConversationId: d.targetConversationId,
          targetTurnId: d.targetTurnId,
          status: settledStatus,
          ...(d.outcome?.summary === undefined ? {} : { summary: d.outcome.summary }),
          ...(d.outcome?.output === undefined ? {} : { output: d.outcome.output }),
          ...(d.outcome?.error === undefined ? {} : { error: d.outcome.error }),
          ...(d.pauseReason === null ? {} : { pauseReason: d.pauseReason }),
          createdAt: stamp,
        }),
      );
      changes.push(delegationChange({ ...d, deliveredToDelegator: true }));
    }

    if (eventsToMaterialize.length > 0 || conv.stagedEvents.length > 0) {
      const materialized = materializeRuntimeEvents({
        events: eventsToMaterialize,
        startIndex: msgCursor,
        turnId,
        requestId: nextRequestId,
      });
      for (const msg of materialized) {
        changes.push(messageChange(cid, msg));
      }
      msgCursor += materialized.length;
      conv = { ...conv, stagedEvents: [], messageCount: msgCursor };
    }

    if (msgCursor > initialMsgCount) {
      if (ctx.acceptedContractOutput.hasOutput) {
        ctx.acceptedContractOutput = { hasOutput: false, value: undefined };
      }
      ctx.pendingReplyCandidate = null;
    } else if (interruptItem !== null && ctx.pendingReplyCandidate !== null && ctx.pendingReplyCandidate.alreadyCommitted !== true) {
      ctx.pendingReplyCandidate = null;
    }

    // Step 3: Tier 3 `maxSessionTokens` watermark check -> recoverable `Paused(quota_paused)` (POSIX WUNTRACED).
    const meta = metaBox.current ?? ctx.host.getSessionMeta();
    const effectiveMaxSessionTokens = resolveEffectiveMaxSessionTokens(
      meta.maxSessionTokens,
      ctx.effectiveTurnSurface().profiles.get(conv.profileKey),
    );
    if (effectiveMaxSessionTokens !== null) {
      const totalTokens = ctx.host.getConfirmedSessionTokensLowerBound();
      if (isSessionTokenWatermarkReached(totalTokens, effectiveMaxSessionTokens)) {
        const pausedDels = settleTargetPausedDelegationsChanges(ctx.host.records, cid, 'quota_paused', stamp);
        const ownedOpenRefs = collectDelegatorTurnOpenCallRefs(ctx.host.records, cid, turnId);
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'quota_paused',
          pauseNote: undefined,
          messageCount: msgCursor,
        };
        const withoutConv = changes.filter(c => c.id !== `conversation:${cid}`);
        withoutConv.push(...pausedDels.changes, conversationChange(pausedConv));
        const fallbackReasons = fallbackReason === undefined
          ? undefined
          : new Map<string, BindingFallbackReason>([[cid, fallbackReason]]);
        ctx.host.commitChanges(withoutConv, fallbackReasons === undefined ? undefined : { fallbackReasons });
        ctx.host.waitGraph.removeDelegationEdges([...pausedDels.settledCallRefs, ...ownedOpenRefs]);
        pruneFollowUpIds(ctx.followUpQueue, pausedDels.reclaimedDirectiveIds);
        if (deliveredLateRefs.length > 0) ctx.schedulingTurn?.markDelivered(deliveredLateRefs);
        if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
        ctx.host.adoptConversation(pausedConv);
        for (const delegatorId of pausedDels.affectedDelegatorIds) {
          ctx.host.waitGraph.notify(delegatorId);
        }
        return { kind: 'paused' as const };
      }
    }

    // Step 4: Single atomic `route_handoff` boundary when continuing to `Sampling` after real tool receipts
    //         if the actual route (`model` key or `modelBindingHash`) changed from the tool-batch assistant.
    //         Evaluated EVEN when `changes.length === 0` (e.g. `paused -> configure(m2) -> resume()`).
    if (!ctx.acceptedContractOutput.hasOutput && ctx.pendingReplyCandidate === null && msgCursor > 0) {
      const overlayMsgs = new Map<number, StoredMessage>();
      for (const ch of changes) {
        if (!ch.id.startsWith(`conv:${cid}:msg:`)) continue;
        const parsed = parseStoredMessage(ch.id, cid, ch.value);
        overlayMsgs.set(parsed.index, parsed);
      }
      const activeView = ctx.host.getActiveCompactionView(cid);
      const isInActiveWindow = (idx: number): boolean => {
        if (activeView === null) return true;
        if (idx > activeView.coveredThroughMsgIndex) return true;
        return activeView.entries.some(
          entry => entry.kind === 'keep' && idx >= entry.startMsgIndex && idx <= entry.endMsgIndex,
        );
      };
      const readMsg = (idx: number): StoredMessage | undefined => {
        const fromOverlay = overlayMsgs.get(idx);
        if (fromOverlay !== undefined) return fromOverlay;
        const key = messageKey(cid, idx);
        const raw = ctx.host.records.get(key);
        return raw === undefined ? undefined : parseStoredMessage(key, cid, raw);
      };

      const tailIdx = msgCursor - 1;
      if (isInActiveWindow(tailIdx)) {
        const tailMsg = readMsg(tailIdx);
        if (tailMsg !== undefined && tailMsg.role === 'tool') {
          let lastAsst: StoredMessage | null = null;
          for (let i = tailIdx - 1; i >= 0; i -= 1) {
            if (!isInActiveWindow(i)) break;
            const msg = readMsg(i);
            if (msg === undefined) break;
            if (msg.role === 'tool') continue;
            if (msg.role === 'assistant' && msg.toolCalls !== undefined && msg.toolCalls.length > 0) {
              lastAsst = msg;
            }
            break;
          }
          if (lastAsst !== null) {
            const targetModelKey = conv.activeBinding.model;
            const targetBinding = ctx.effectiveTurnSurface().modelCatalog.get(targetModelKey);
            const targetBindingHash = targetBinding !== undefined
              ? modelBindingHash(targetBinding.model, targetBinding.provider, targetBinding.entry)
              : undefined;
            const lastModel = typeof lastAsst.model === 'string' && lastAsst.model.length > 0 ? lastAsst.model : undefined;
            const lastHash = typeof lastAsst.modelBindingHash === 'string' && lastAsst.modelBindingHash.length > 0
              ? lastAsst.modelBindingHash
              : undefined;
            const routeChanged = lastModel !== targetModelKey
              || (lastHash !== undefined && targetBindingHash !== undefined && lastHash !== targetBindingHash);
            if (routeChanged) {
              const handoffEvent = buildRouteHandoffEvent({
                fromModel: lastModel ?? '',
                toModel: targetModelKey,
                createdAt: stamp,
              });
              const handoffMsgs = materializeRuntimeEvents({
                events: [handoffEvent],
                startIndex: msgCursor,
                turnId,
                requestId: nextRequestId,
              });
              for (const hm of handoffMsgs) {
                changes.push(messageChange(cid, hm));
              }
              msgCursor += handoffMsgs.length;
              conv = { ...conv, messageCount: msgCursor };
            }
          }
        }
      }
    }

    if (changes.length > 0 || bindingChangedByFallback) {
      const finalConv: ConversationRecord = { ...conv, messageCount: msgCursor };
      const withoutConv = changes.filter(c => c.id !== `conversation:${cid}`);
      withoutConv.push(conversationChange(finalConv));
      const fallbackReasons = fallbackReason === undefined
        ? undefined
        : new Map<string, BindingFallbackReason>([[cid, fallbackReason]]);
      ctx.host.commitChanges(withoutConv, fallbackReasons === undefined ? undefined : { fallbackReasons });
      if (deliveredLateRefs.length > 0) ctx.schedulingTurn?.markDelivered(deliveredLateRefs);
      if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
      ctx.host.adoptConversation(finalConv);
    }

    return { kind: 'continue' as const, requestId: nextRequestId };
  });
}

/** Assemble context, run dual-watermark compaction logic (75% async / 95% blocking), and build FrozenRequest. */
export async function prepareFrozenRequest(
  ctx: DriverExecutionContext,
  conv: ConversationRecord,
  turnId: string,
  requestId: string,
  schedulingTurn: SchedulingTurn,
  schedulingEnabled: boolean,
  signal: AbortSignal,
): Promise<{ request: FrozenRequest; binding: ModelBinding; capabilities: AssembledCapabilities }> {
  const cid = conv.conversationId;
  const initialSurface = ctx.effectiveTurnSurface();
  const profile: ProfileDefinition = ctx.activeProfile(initialSurface);
  const resolvedInitial = resolveExecutionBindingOrThrow({
    surface: initialSurface,
    policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
    sessionId: ctx.host.sessionId,
    conversationId: cid,
    profileId: conv.profileKey,
    currentBinding: conv.activeBinding,
  });
  const binding = resolvedInitial.catalogBinding;
  const bindingHash = modelBindingHash(binding.model, binding.provider, binding.entry);
  const maxOut = effectiveMaxOutputTokens(binding.entry, resolvedInitial.binding.maxOutputTokens, binding.provider);
  const autoCompactionEnabled = profile.context?.compaction !== undefined;
  const bgRatio = profile.context?.compaction?.backgroundTriggerRatio ?? DEFAULT_BACKGROUND_TRIGGER_RATIO;
  const blockRatio = profile.context?.compaction?.blockingLimitRatio ?? DEFAULT_BLOCKING_LIMIT_RATIO;

  const buildCandidate = (): {
    capabilities: AssembledCapabilities;
    messages: ModelMessage[];
    budget: ContextBudgetSnapshot;
    rawEstimatedInputTokens: number;
    activeView: CompactionViewRecord | null;
    layer7Notices: readonly Layer7Notice[];
    announcedToolPool: AnnouncedToolPool;
    toolFingerprints: Readonly<Record<string, string>>;
  } => {
    const latestConv = ctx.host.getConversation(cid)!;
    const surface = ctx.effectiveTurnSurface();
    const latestProfile = ctx.activeProfile(surface);
    const capabilities = ctx.assembleCapabilities(latestConv, surface);
    const activeView = ctx.host.getActiveCompactionView(cid);
    const rawMessages = loadActiveWindowMessages(ctx.host.records, cid, activeView);
    const projected = projectEffectiveMessages(rawMessages, activeView, {
      spineMaxBytes: latestProfile.context?.recall?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES,
      spineSource: { conversationId: cid, records: ctx.host.records },
    });
    const logical = buildConversationMessages(projected);
    const messages: ModelMessage[] = [
      { role: 'system', content: capabilities.systemPrefix },
      ...logical,
    ];

    const layer7Notices: Layer7Notice[] = [];
    const metaView = getBranchMetaView(ctx.host.records);
    const boardMessages = metaView !== undefined
      ? metaView.messagesForConversation(cid).map(s => s.meta)
      : rawMessages;
    const taskBoardProj = latestProfile.taskBoard === undefined
      ? undefined
      : computeTaskBoardNotice({
          board: loadTaskBoard(ctx.host.records, cid),
          rawMessages: boardMessages,
          activeCompactionView: activeView,
          staleStepsReminder: latestProfile.taskBoard.staleStepsReminder,
        });
    if (taskBoardProj !== undefined) {
      layer7Notices.push({
        event: 'task_board_notice',
        content: taskBoardProj.content,
        meta: { reason: taskBoardProj.reason, rev: taskBoardProj.rev },
      });
    }

    const announcedToolPool = buildAnnouncedToolPool(capabilities.activeDomainTools, capabilities.deferredPool);
    const toolFingerprints = buildToolFingerprints(capabilities.activeDomainTools);
    const prevAnnouncedPool = findLastCommittedTurnAnnouncedPool(
      ctx.host.records,
      cid,
      ctx.host.firstCommitSeq,
    );
    const toolChangesNotice = buildToolChangesNotice({
      prev: prevAnnouncedPool,
      curr: announcedToolPool,
      searchToolsMounted: capabilities.tools.has('search_tools'),
    });
    if (toolChangesNotice !== undefined) {
      layer7Notices.push(toolChangesNotice);
    }

    const noticeMessages = projectLayer7NoticeMessages(layer7Notices);
    const budgetMessages: ModelMessage[] = noticeMessages.length === 0
      ? messages
      : [...messages, ...noticeMessages];
    const tools = modelTools(capabilities.tools);
    const compactionViewCommitSeq = activeView === null
      ? 0
      : (ctx.host.firstCommitSeq(compactionViewKey(cid, activeView.viewId)) ?? 0);
    const calibrationRatio = resolveInputTokenCalibrationRatio({
      records: ctx.host.records,
      conversationId: cid,
      activeModel: binding.model,
      activeModelBindingHash: bindingHash,
      activeCompactionView: activeView,
      compactionViewCommitSeq,
      firstCommitSeq: ctx.host.firstCommitSeq,
    });
    const effectiveEffort = resolveEffectiveEffort(latestConv.activeBinding);
    const { budget, rawEstimatedInputTokens } = computeBudgetWithRaw({
      entry: binding.entry,
      protocol: binding.provider.type,
      maxOutputTokens: maxOut,
      headroomOverride: latestProfile.context?.headroomTokens,
      messages: budgetMessages,
      ...(tools.length === 0 ? {} : { tools }),
      ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
      activeModelKey: binding.model,
      activeModelBindingHash: bindingHash,
      calibrationRatio,
    });
    return {
      capabilities,
      messages,
      budget,
      rawEstimatedInputTokens,
      activeView,
      layer7Notices,
      announcedToolPool,
      toolFingerprints,
    };
  };

  let candidate = buildCandidate();

  // Dual-watermark check (Layer 4): strictly disabled when `Profile.context.compaction` is omitted!
  if (!autoCompactionEnabled) {
    if (candidate.budget.remainingInputTokens < 0) {
      throw new ServiceError('context-overflow', 400, {
        estimatedInputTokens: candidate.budget.estimatedInputTokens,
        availableInputTokens: candidate.budget.availableInputBudget,
      });
    }
  } else if (candidate.budget.ratio >= blockRatio || candidate.budget.remainingInputTokens < 0) {
    ctx.phaseValue = 'BlockingCompact';
    const sidebandPort = ctx.host.createSidebandPort(cid);
    const compactionAbort = new AbortController();
    const onTurnAbort = (): void => {
      if (!compactionAbort.signal.aborted) compactionAbort.abort(signal.reason);
    };
    if (signal.aborted) {
      onTurnAbort();
    } else {
      signal.addEventListener('abort', onTurnAbort, { once: true });
    }
    const turnDurationLimit = ctx.host.getConversation(cid)?.activeBinding.turnDurationMs
      ?? conv.activeBinding.turnDurationMs;
    let deadlineFired = false;
    let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
    const armDeadline = (): void => {
      if (deadlineTimer !== undefined) {
        clearTimeout(deadlineTimer);
        deadlineTimer = undefined;
      }
      if (compactionAbort.signal.aborted) return;
      const rem = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
      if (rem === undefined) return;
      if (rem <= 0) {
        deadlineFired = true;
        if (!compactionAbort.signal.aborted) compactionAbort.abort(new ServiceError('deadline'));
        return;
      }
      deadlineTimer = setTimeout(() => {
        deadlineTimer = undefined;
        const left = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
        if (left !== undefined && left > 0) {
          armDeadline();
          return;
        }
        deadlineFired = true;
        if (!compactionAbort.signal.aborted) compactionAbort.abort(new ServiceError('deadline'));
      }, rem);
      deadlineTimer.unref?.();
    };
    armDeadline();
    ctx.streamAbort = compactionAbort;
    try {
      await ctx.compaction.runBlocking(
        sidebandPort,
        () => {
          const check = buildCandidate();
          return check.budget.ratio >= blockRatio || check.budget.remainingInputTokens < 0;
        },
        ctx.compactionOptions(compactionAbort.signal),
      );
    } catch (error) {
      if (signal.aborted || ctx.pendingCancel !== null || ctx.host.isClosing(cid)) {
        throw error;
      }
      if (ctx.pendingInterrupt !== null) {
        throw error;
      }
      const postRemainingMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
      if (deadlineFired || (postRemainingMs !== undefined && postRemainingMs <= 0)) {
        throw new ServiceError('turn-duration-exceeded', 408, {
          limit: turnDurationLimit,
          actual: ctx.quotaTracker.elapsedComputeMs(),
        });
      }
      // Graceful degradation when foreground payload still fits within physical headroom.
    } finally {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
      signal.removeEventListener('abort', onTurnAbort);
      if (ctx.streamAbort === compactionAbort) ctx.streamAbort = null;
    }
    candidate = buildCandidate();
    if (candidate.budget.remainingInputTokens < 0) {
      throw new ServiceError('context-overflow', 400, {
        estimatedInputTokens: candidate.budget.estimatedInputTokens,
        availableInputTokens: candidate.budget.availableInputBudget,
      });
    }
  } else if (candidate.budget.ratio >= bgRatio) {
    const sidebandPort = ctx.host.createSidebandPort(cid);
    ctx.compaction.triggerBackground(sidebandPort, ctx.compactionOptions(ctx.host.sessionSignal));
  }

  const latestConv = ctx.host.getConversation(cid)!;
  const latestEffectiveEffort = resolveEffectiveEffort(latestConv.activeBinding);
  const tools = modelTools(candidate.capabilities.tools);
  const activeScheduling = schedulingEnabled && tools.length > 0;
  const scheduling = activeScheduling ? schedulingTurn.freeze(ctx.host.records, candidate.messages) : undefined;
  const request: FrozenRequest = {
    requestRef: newRef(),
    purpose: 'turn',
    owner: {
      conversationId: cid,
      branchId: latestConv.activeBranchId,
      turnId,
      submissionId: requestId,
    },
    model: binding.model,
    wireModel: binding.entry.wireModelId ?? binding.entry.id,
    providerId: binding.provider.id,
    modelBindingHash: bindingHash,
    estimatedInputTokens: candidate.rawEstimatedInputTokens,
    maxOutputTokens: maxOut,
    ...(latestEffectiveEffort === null ? {} : { effort: latestEffectiveEffort }),
    messages: candidate.messages,
    ...(tools.length === 0 ? {} : { tools }),
    budget: candidate.budget,
    compactionViewId: candidate.activeView?.viewId ?? null,
    ...(scheduling === undefined ? {} : { scheduling }),
    ...(candidate.layer7Notices.length === 0 ? {} : { layer7Notices: candidate.layer7Notices }),
    announcedToolPool: candidate.announcedToolPool,
    toolFingerprints: candidate.toolFingerprints,
    createdAt: now(),
  };

  return { request, binding, capabilities: candidate.capabilities };
}
