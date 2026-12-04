/** BoundaryCommit funnel, core surface pinning, 3-point atomic pre-dispatch re-check, and FrozenRequest preparation. */
import {
  DEFAULT_BACKGROUND_TRIGGER_RATIO,
  DEFAULT_BLOCKING_LIMIT_RATIO,
  type ProfileDefinition,
} from '../../definitions/profile.js';
import { modelBindingHash } from '../../definitions/provider.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import { latestClosedMessageIndex } from '../../records/closure.js';
import {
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
import { buildRouteHandoffExchange, materializeSyntheticMessages } from '../../records/synthetic.js';
import { loadTaskBoard } from '../../records/taskBoard.js';
import type { Change } from '../../storage/journal.js';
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
  drainInboxToSynthetic,
  hasConversationInboxArtifacts,
  hasConversationPersistedArtifacts,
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
import { attachSchedulingHistory } from '../scheduler/scheduleProjection.js';
import { modelTools } from '../context/registry.js';
import {
  assembleConversationCapabilities,
  resolveEffectiveEffort,
  type AssembledCapabilities,
} from '../context/selection.js';
import { deriveContextUnits, projectEffectiveMessages } from '../context/units.js';
import type { SchedulingTurn } from '../scheduler/schedulingTurn.js';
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
    hasCompactedHistory: activeView !== null,
    hasAnyDescendants: ctx.host.hasAnyDescendants(),
    hasActiveBackgroundTasks: ctx.host.backgroundTasks.hasActiveForConversation(ctx.host.conversationId),
    hasInboxArtifacts: hasConversationInboxArtifacts(ctx.host.records, ctx.host.conversationId),
    hasOwnPersistedArtifacts: hasConversationPersistedArtifacts(ctx.host.records, ctx.host.conversationId),
    effort: record.activeBinding.effort,
  });
}

/** Capture a non-blocking Stage 1 SidebandSnapshot with exact KV Prefix & closed ContextUnits. */
export function captureDriverSidebandSnapshot(ctx: DriverExecutionContext): SidebandSnapshot {
  const conv = ctx.host.getConversation(ctx.host.conversationId);
  if (conv === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: ctx.host.conversationId });
  }
  const caps = ctx.assembleCapabilities(conv);
  const activeView = ctx.host.getActiveCompactionView(conv.conversationId);
  const rawMessages = loadActiveWindowMessages(ctx.host.records, conv.conversationId, activeView);
  const maxClosedIndex = latestClosedMessageIndex(ctx.host.records, conv.conversationId, rawMessages);
  const closedRaw = maxClosedIndex < 0 ? [] : rawMessages.filter(m => m.index <= maxClosedIndex);
  const derived = deriveContextUnits(
    closedRaw,
    activeView,
    idx => ctx.host.firstCommitSeq(`conv:${conv.conversationId}:msg:${idx}`) ?? (idx + 1),
  );
  const closedMessages: StoredMessage[] = [];
  for (const unit of derived.units) {
    closedMessages.push(...unit.messages);
  }
  if (conv.stagedBackfills.length > 0) {
    const overlay = materializeSyntheticMessages(
      conv.stagedBackfills,
      derived.snapshotMsgIndex >= 0 ? derived.snapshotMsgIndex + 1 : 0,
      now(),
    );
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
  const projected = projectEffectiveMessages(rawMessages, activeView);
  const logical = buildConversationMessages(projected);
  const messages: ModelMessage[] = [
    { role: 'system', content: caps.systemPrefix },
    ...logical,
  ];
  const binding = surface.modelCatalog.get(conv.activeBinding.model)!;
  const bindingHash = modelBindingHash(binding.model, binding.provider, binding.entry);
  const maxOut = effectiveMaxOutputTokens(binding.entry, conv.activeBinding.maxOutputTokens, binding.provider);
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
  const effectiveEffort = resolveEffectiveEffort(conv.activeBinding);
  return computeContextBudget({
    entry: binding.entry,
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
    ...(item.closeConversation === undefined ? {} : { closeConversation: item.closeConversation }),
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
  return pendingDirectiveChange({ ...existing, status, settledAt: stamp });
}

export function reclaimDurableDirectivesChanges(
  ctx: DriverExecutionContext,
  includeFollowUps: boolean,
  stamp: string,
): Change[] {
  const out: Change[] = [];
  for (const rec of loadQueuedPendingDirectives(ctx.host.records, ctx.host.conversationId)) {
    if (!includeFollowUps && rec.control === 'followUp') continue;
    out.push(pendingDirectiveChange({ ...rec, status: 'reclaimed', settledAt: stamp }));
  }
  return out;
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

/** BoundaryCommit:
 *  1. Drain `stagedBackfills` + queued `inbox` into paired synthetic messages (NEVER `role: 'user'`)
 *  2. Apply staged `interrupt` / `steer` Directives sequentially via delta merge
 *  3. Enforce Tier 3 `maxSessionTokens` -> `Paused(quota_paused)` */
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

    // Step 1: Drain stagedBackfills + queued inbox into paired synthetic exchanges.
    const queuedInbox = loadQueuedInbox(ctx.host.records, cid);
    const drainedInbox = drainInboxToSynthetic(queuedInbox, stamp);
    const allSynthetic = [...conv.stagedBackfills, ...drainedInbox.exchanges];
    if (allSynthetic.length > 0) {
      const syntheticMsgs = materializeSyntheticMessages(allSynthetic, msgCursor, stamp, turnId, nextRequestId);
      for (const msg of syntheticMsgs) {
        changes.push(messageChange(cid, msg));
      }
      msgCursor += syntheticMsgs.length;
      changes.push(...drainedInbox.changes);
      conv = { ...conv, stagedBackfills: [], messageCount: msgCursor };
    }

    // Step 2: Apply Interrupt (highest priority) -> Steer (never dequeue queued followUps mid-Turn!).
    const interruptItem = ctx.pendingInterrupt;
    if (interruptItem !== null) {
      ctx.pendingInterrupt = null;
      nextRequestId = interruptItem.requestId;
      const settledInt = settleDurableDirectiveChange(ctx, interruptItem.requestId, 'included', stamp);
      if (settledInt !== null) changes.push(settledInt);
      const isEmpty = Object.keys(interruptItem.reduced).length === 0;
      if (isEmpty) {
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'user_interrupt',
          pauseNote: undefined,
          messageCount: msgCursor,
        };
        changes.push(conversationChange(pausedConv));
        ctx.host.commitChanges(changes);
        if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
        ctx.host.adoptConversation(pausedConv);
        return { kind: 'paused' as const };
      }
      conv = applyDirectiveToConv(ctx, conv, interruptItem, changes, msgCursor, stamp, turnId, metaBox);
      msgCursor = conv.messageCount;
    }

    while (ctx.steerQueue.length > 0) {
      const steer = ctx.steerQueue.shift()!;
      nextRequestId = steer.requestId;
      const settledSteer = settleDurableDirectiveChange(ctx, steer.requestId, 'included', stamp);
      if (settledSteer !== null) changes.push(settledSteer);
      conv = applyDirectiveToConv(ctx, conv, steer, changes, msgCursor, stamp, turnId, metaBox);
      msgCursor = conv.messageCount;
    }

    if (msgCursor > initialMsgCount) {
      if (ctx.acceptedContractOutput.hasOutput) {
        ctx.acceptedContractOutput = { hasOutput: false, value: undefined };
      }
      ctx.pendingReplyCandidate = null;
    } else if (interruptItem !== null && ctx.pendingReplyCandidate !== null && ctx.pendingReplyCandidate.alreadyCommitted !== true) {
      ctx.pendingReplyCandidate = null;
    }

    // Step 3: Tier 3 `maxSessionTokens` watermark check -> recoverable `Paused(quota_paused)`.
    const meta = metaBox.current ?? ctx.host.getSessionMeta();
    const totalTokens = ctx.host.getSessionTotalTokens();
    if (isSessionTokenWatermarkReached(totalTokens, meta.maxSessionTokens)) {
      const pausedConv: ConversationRecord = {
        ...conv,
        lifecycle: 'paused',
        pauseReason: 'quota_paused',
        pauseNote: undefined,
        messageCount: msgCursor,
      };
      changes.push(conversationChange(pausedConv));
      ctx.host.commitChanges(changes);
      if (metaBox.current !== null) ctx.host.adoptMeta(metaBox.current);
      ctx.host.adoptConversation(pausedConv);
      return { kind: 'paused' as const };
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
          entry => entry.action === 'keep' && idx >= entry.startMsgIndex && idx <= entry.endMsgIndex,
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
        if (tailMsg !== undefined && tailMsg.role === 'tool' && tailMsg.synthetic !== true) {
          let lastAsst: StoredMessage | null = null;
          for (let i = tailIdx - 1; i >= 0; i -= 1) {
            if (!isInActiveWindow(i)) break;
            const msg = readMsg(i);
            if (msg === undefined) break;
            if (msg.role === 'tool' && msg.synthetic !== true) continue;
            if (msg.role === 'assistant' && msg.synthetic !== true && msg.toolCalls !== undefined && msg.toolCalls.length > 0) {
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
              const handoffExchange = buildRouteHandoffExchange({
                fromModel: lastModel ?? '',
                toModel: targetModelKey,
                createdAt: stamp,
              });
              const handoffMsgs = materializeSyntheticMessages([handoffExchange], msgCursor, stamp, turnId, nextRequestId);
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

    if (changes.length > 0) {
      const finalConv: ConversationRecord = { ...conv, messageCount: msgCursor };
      const withoutConv = changes.filter(c => c.id !== `conversation:${cid}`);
      withoutConv.push(conversationChange(finalConv));
      ctx.host.commitChanges(withoutConv);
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
  const binding = initialSurface.modelCatalog.get(conv.activeBinding.model);
  if (binding === undefined) {
    throw new ServiceError('invalid-model', 400, { model: conv.activeBinding.model });
  }
  const bindingHash = modelBindingHash(binding.model, binding.provider, binding.entry);
  const maxOut = effectiveMaxOutputTokens(binding.entry, conv.activeBinding.maxOutputTokens, binding.provider);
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
    const projected = projectEffectiveMessages(rawMessages, activeView);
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
        name: 'task_board_notice',
        callId: taskBoardProj.callId,
        arguments: JSON.stringify({ reason: taskBoardProj.reason, rev: taskBoardProj.rev }),
        content: taskBoardProj.content,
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

  // Dual-watermark check (Layer 4):
  if (candidate.budget.ratio >= blockRatio || candidate.budget.remainingInputTokens < 0) {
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
    const remainingTurnMs = ctx.quotaTracker.remainingTurnDurationMs(turnDurationLimit);
    const deadlineTimer = remainingTurnMs !== undefined
      ? setTimeout(() => {
          if (!compactionAbort.signal.aborted) compactionAbort.abort(new ServiceError('deadline'));
        }, Math.max(0, remainingTurnMs))
      : undefined;
    deadlineTimer?.unref?.();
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
      if (postRemainingMs !== undefined && postRemainingMs <= 0) {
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
  if (activeScheduling) {
    attachSchedulingHistory(request, ctx.host.records);
  }

  return { request, binding, capabilities: candidate.capabilities };
}
