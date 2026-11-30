/** Unified 11-phase ReActLoop & 5-lane ToolScheduler driver for one Conversation (Layers 1–5). */
import type {
  ProfileDefinition,
  SettleCandidate,
  SettleDecision,
  SettlePolicyFn,
  TurnSettleContext,
} from '../../definitions/profile.js';
import {
  DEFAULT_APPROVAL_TIMEOUT_MS,
  DEFAULT_ASK_TIMEOUT_MS,
  DEFAULT_BACKGROUND_TRIGGER_RATIO,
  DEFAULT_BLOCKING_LIMIT_RATIO,
  DEFAULT_MAX_SETTLE_BOUNCES,
} from '../../definitions/profile.js';
import {
  DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
  DEFAULT_TOOL_MAX_LIFETIME_MS,
  type ToolContext,
  type ToolDefinition,
} from '../../definitions/tool.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ContentBlock, ModelMessage, ProviderProtocol, StoredMessagePart } from '../../llm/types.js';
import {
  conversationChange,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  messageChange,
  messageKey,
  pendingDirectiveChange,
  pendingDirectiveKey,
  sessionMetaChange,
  turnChange,
  type ActiveBinding,
  type CompactionViewRecord,
  type ConversationRecord,
  type PauseReason,
  type PendingDirectiveRecord,
  type PendingDirectiveStatus,
  type ReActPhase,
  type SessionMetaRecord,
  type StoredMessage,
  type StoredToolCallEntry,
  type TurnRecord,
} from '../../records/conversation.js';
import {
  buildCompletionReminderExchange,
  buildSettleFeedbackExchange,
  buildTaskBoardCleanReminderExchange,
  materializeSyntheticMessages,
} from '../../records/synthetic.js';
import {
  applyTaskBoardUpdate,
  computeTaskBoardNotice,
  emptyTaskBoardSummary,
  loadTaskBoard,
  taskBoardChange,
} from '../../records/taskBoard.js';
import type { InteractionRecord } from '../../records/interaction.js';
import { latestClosedMessageIndex } from '../../records/closure.js';
import type { Change } from '../../storage/journal.js';
import { newRef } from '../../util/ids.js';
import { canPersist, clone, isJsonObject } from '../../util/json.js';
import { deadlineAfter, epochMs, now } from '../../util/time.js';
import { buildConversationMessages, providerToolReceiptMessages } from '../context/messages.js';
import { deriveContextUnits, projectEffectiveMessages } from '../context/units.js';
import { parseAskArguments, runConversationAsk } from '../conversation/delegation/ask.js';
import { parseCancelArguments, runConversationCancel } from '../conversation/delegation/cancel.js';
import { parseObserveArguments, runConversationObserve, type ObserveItem } from '../conversation/delegation/observe.js';
import { parseSendArguments, runConversationSend } from '../conversation/delegation/send.js';
import { parseSpawnArguments, runConversationSpawn, type SpawnArguments } from '../conversation/delegation/spawn.js';
import type { DependencyWaitGraph } from '../conversation/delegation/waitGraph.js';
import {
  drainInboxToSynthetic,
  hasActiveWakeableInbox,
  hasIdleWakeableInbox,
  loadQueuedInbox,
  resolveSessionArtifactProducer,
} from '../conversation/inbox.js';
import {
  AttemptAborted,
  failedAttempt,
  pendingAttempt,
  runAttempt,
  succeededAttempt,
} from '../model/attempt.js';
import { AttemptObservation } from '../model/observation.js';
import {
  buildAnnouncedToolPool,
  buildToolChangesNotice,
  buildToolFingerprints,
  computeContextBudget,
  effectiveMaxOutputTokens,
  findLastCommittedTurnAnnouncedPool,
  projectLayer7NoticeMessages,
  type AnnouncedToolPool,
  type ContextBudgetSnapshot,
  type FrozenRequest,
  type Layer7Notice,
} from '../model/request.js';
import { attachSchedulingHistory } from '../model/scheduleProjection.js';
import {
  assembleConversationCapabilities,
  deriveAdmittedDeferredTools,
  resolveConversationToolStates,
  type AssembledCapabilities,
  type ModelBinding,
  type SessionOverridesPair,
  type SkillDisclosureMode,
} from '../model/selection.js';
import {
  runDetachedFromCommitLock,
  type HostSurfaceSnapshot,
  type ToolGroupSnapshot,
} from '../../server/surface.js';
import {
  collectCompactedRecallItems,
  formatRecallEvidence,
  parseRecallArguments,
  readCompactedUnitRange,
  recallPage,
  searchCompactedRecall,
} from '../recall/recall.js';
import { buildRecallSynthesisMessages, validateSynthesisResult } from '../recall/synthesis.js';
import type { SidebandSnapshot } from '../sideband/commit.js';
import type { SidebandOutcome, SidebandPort, SidebandSpec } from '../sideband/sideband.js';
import {
  approvalDeniedReceipt,
  approvalTimeoutReceipt,
  evaluateToolApproval,
} from '../tool/approvalGate.js';
import {
  originalPrepared,
  oversizedPrepared,
  oversizedRaw,
  referenceArguments,
  referencePrepared,
} from '../tool/arguments.js';
import {
  ASK_USER_TOOL_NAME,
  askUserFailTimeoutReceipt,
  askUserTimeoutReceipt,
  parseAskUserArguments,
} from '../tool/askUser.js';
import type { BackgroundTasks } from '../tool/background.js';
import { runBackgroundWait } from '../tool/backgroundControl.js';
import { parseBackgroundArguments } from '../tool/backgroundSpec.js';
import { parseSearchToolsArguments, searchDeferredTools, toolFingerprint } from '../tool/discovery.js';
import {
  CONTINUATION_REF,
  readArtifactPage,
  storeEvidence,
} from '../tool/evidence.js';
import { resolveModelMessagesModalities } from '../tool/imageArtifact.js';
import { errorContent, projectedToolReceipt } from '../tool/projection.js';
import {
  callChange,
  newCallRef,
  parseCall,
  type CallRecord,
} from '../tool/records.js';
import { modelTools } from '../tool/registry.js';
import { SchedulingTurn, nextScheduleTerminalOrder } from '../tool/schedulingTurn.js';
import { argumentViolation, type Schema } from '../tool/schema.js';
import {
  loadSkillBody,
  parseLoadSkillArguments,
  parseSearchSkillsArguments,
  searchSkillCatalog,
} from '../tool/skillTools.js';
import {
  evaluateTurnOutput,
  SUBMIT_TURN_OUTPUT_NAME,
} from '../tool/submitTurnOutput.js';
import {
  canReadConversationTaskBoard,
  parseTaskBoardArguments,
} from '../tool/taskBoard.js';
import type { ScheduledCall } from '../tool/turnScheduler.js';
import type {
  DirectiveControl,
  ReducedBehaviorSet,
} from '../../session/directive.js';
import type { InteractionChannelImpl } from '../../session/interactions.js';
import { runConversationProbe } from '../../session/probe.js';
import {
  CompactionCoordinator,
  type CompactionLifecycleEvent,
  type CompactionOutcome,
  type CompactionRunOptions,
} from './compaction.js';
import {
  createToolWatchdog,
  isSessionTokenWatermarkReached,
  TurnQuotaTracker,
} from './quotas.js';

export type PendingDirectiveItem = {
  readonly requestId: string;
  readonly control: DirectiveControl;
  readonly reduced: ReducedBehaviorSet;
  readonly nextBinding: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
  readonly closeConversation?: boolean;
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly discardUncommittedDraft?: boolean;
};

export type TurnDriverHost = {
  readonly sessionId: string;
  readonly conversationId: string;
  readonly protocol: ProviderProtocol;
  readonly artifactsDir: string;
  readonly sessionSignal: AbortSignal;
  readonly waitGraph: DependencyWaitGraph;
  readonly interactions: InteractionChannelImpl;
  readonly backgroundTasks: BackgroundTasks;
  readonly records: ReadonlyMap<string, unknown>;
  readonly firstCommitSeq: (recordId: string) => number | undefined;
  readonly getSurface: () => HostSurfaceSnapshot;
  readonly getSkillSnapshot: () => Readonly<Record<string, string>>;
  readonly getOverrides: () => SessionOverridesPair;
  readonly acquireToolLease: (def: ToolDefinition) => () => void;
  readonly skillDisclosure: (searchHitIds: ReadonlySet<string>) => SkillDisclosureMode;
  readonly hasTreePeers: () => boolean;
  readonly getConversation: (cid?: string) => ConversationRecord | undefined;
  readonly currentSeq: () => number;
  readonly getSessionMeta: () => SessionMetaRecord;
  readonly getActiveCompactionView: (cid: string) => CompactionViewRecord | null;
  readonly getAllCompactionViews: (cid: string) => readonly CompactionViewRecord[];
  readonly getSessionTotalTokens: () => number;
  readonly resolveSecret: (provider: ModelBinding['provider']) => Promise<string>;
  readonly commitChanges: (changes: readonly Change[], options?: { safePoint?: boolean }) => number;
  readonly runWithCommitLock: <T>(fn: () => Promise<T>) => Promise<T>;
  readonly adoptConversation: (record: ConversationRecord) => void;
  readonly adoptMeta: (meta: SessionMetaRecord) => void;
  readonly activeChildIds: (cid: string) => string[];
  readonly isDescendant: (ancestorId: string, targetId: string) => boolean;
  readonly spawnChild: (
    parentId: string,
    turnId: string,
    callRef: string,
    args: SpawnArguments,
    signal: AbortSignal,
  ) => Promise<{ conversation: ConversationRecord; turnId: string }>;
  readonly runPeerSideband: (targetId: string, spec: SidebandSpec<string>) => Promise<SidebandOutcome<string>>;
  readonly wakePeer: (targetId: string, mode: 'auto-wake' | 'notify') => void;
  readonly cancelSubtree: (targetId: string) => Promise<{ cancelledIds: readonly string[]; cancelledInteractions: number }>;
  readonly resolveObserveTargets: (callerId: string, requested?: readonly string[]) => string[];
  readonly snapshotObserveItem: (callerId: string, cid: string) => ObserveItem | undefined;
  readonly createSidebandPort: (cid: string) => SidebandPort;
  readonly onObservation?: (requestRef: string, attempt: number, observation: AttemptObservation, turnId: string) => void;
  readonly onToolProgress?: (turnId: string, callRef: string, name: string, summary: string) => void;
  readonly onCompactionEvent?: (event: CompactionLifecycleEvent) => void;
  readonly onStateChanged?: () => void;
};

const STRICT_REMINDER =
  'Strict completion mode is enabled: you must call `submit_turn_output` alone in a tool call '
  + 'with JSON matching the required output schema before finishing this turn.';

/** Single-actor driver executing the 11-phase ReActLoop & 5-lane ToolScheduler for one Conversation. */
export class ConversationTurnDriver {
  private phaseValue: ReActPhase = 'Idle';
  private activeTurnId: string | null = null;
  private activeRequestId: string | null = null;
  private loopPromise: Promise<void> | null = null;
  private turnAbort: AbortController | null = null;
  private streamAbort: AbortController | null = null;
  private batchToolsAbort: AbortController | null = null;
  private schedulingTurn: SchedulingTurn | null = null;
  private readonly quotaTracker = new TurnQuotaTracker();
  readonly compaction: CompactionCoordinator;

  private readonly followUpQueue: PendingDirectiveItem[] = [];
  private readonly steerQueue: PendingDirectiveItem[] = [];
  private pendingInterrupt: PendingDirectiveItem | null = null;
  private nextDirectiveOrder = 0;
  private pendingCancel: {
    requestId: string;
    closeConversation: boolean;
    reclaimQueuedInputs: boolean;
    buildExtraChanges?: (conv: ConversationRecord) => readonly Change[];
    extraCommitted?: boolean;
  } | null = null;
  private activeSuspendCount = 0;
  private lastCancelledInteractions = 0;
  private readonly boundaryListeners = new Set<() => void>();
  private readonly idleWaiters = new Set<() => void>();
  private readonly searchSkillHitIds = new Set<string>();
  private readonly activeToolCallRefs = new Set<string>();
  private pinnedCoreSurface: HostSurfaceSnapshot | null = null;
  private acceptedContractOutput: { hasOutput: boolean; value: unknown } = { hasOutput: false, value: undefined };
  private pendingReplyCandidate: {
    readonly kind: 'reply';
    readonly model: string;
    readonly text: string;
    readonly blocks: ContentBlock[];
    readonly responseRef: string;
    readonly alreadyCommitted?: boolean;
  } | null = null;
  private settleBounceCount = 0;
  private cleanBoardRemindedRev: number | null = null;
  private interruptedStreamRef: { requestRef: string; attempt: number } | null = null;

  constructor(private readonly host: TurnDriverHost) {
    this.compaction = new CompactionCoordinator(ev => this.host.onCompactionEvent?.(ev));
    this.syncFromRecord();
  }

  private makeProgressReporter(
    turnId: string,
    callRef: string,
    name: string,
    bgReport?: (summary: string) => void,
  ): (summary: string) => void {
    return (summary: string): void => {
      if (typeof summary !== 'string') return;
      const codePoints = Array.from(summary);
      const bounded = codePoints.length > 512 ? codePoints.slice(0, 512).join('') : summary;
      bgReport?.(bounded);
      this.host.onToolProgress?.(turnId, callRef, name, bounded);
    };
  }

  private frozenConversationMetadata(conv: ConversationRecord): Readonly<Record<string, unknown>> | undefined {
    return conv.metadata === undefined ? undefined : Object.freeze(clone(conv.metadata));
  }

  /** Effective HostSurface for this conversation: pins core surface for the active turn while applying live `toolGroups` at every BoundaryCommit.
   *  - Seamlessly adopts refreshed core tool closures from `live.coreTools` when `toolFingerprint` is identical.
   *  - Filters any `live.toolGroups` tool sharing a name with a pinned core tool out of the composed `toolGroups` map (zero-copy reuse when no conflict) so `byName` never overwrites a pinned core tool. */
  effectiveTurnSurface(): HostSurfaceSnapshot {
    const live = this.host.getSurface();
    if (this.pinnedCoreSurface === null || this.pinnedCoreSurface === live) {
      return live;
    }

    let coreTools = this.pinnedCoreSurface.coreTools;
    let coreCopied = false;
    for (const [name, pinnedTool] of this.pinnedCoreSurface.coreTools) {
      const liveTool = live.coreTools.get(name);
      if (
        liveTool !== undefined
        && liveTool !== pinnedTool
        && toolFingerprint(liveTool) === toolFingerprint(pinnedTool)
      ) {
        if (!coreCopied) {
          coreTools = new Map(this.pinnedCoreSurface.coreTools);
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
      ...this.pinnedCoreSurface,
      generation: live.generation,
      coreTools,
      toolGroups,
      allTools,
    };
  }

  /** Active Profile definition from `surface` (defaults to `effectiveTurnSurface()`). */
  private activeProfile(surface?: HostSurfaceSnapshot): ProfileDefinition {
    const effective = surface ?? this.effectiveTurnSurface();
    const conv = this.host.getConversation(this.host.conversationId);
    const profileKey = conv?.profileKey;
    const profile = profileKey !== undefined ? effective.profiles.get(profileKey) : undefined;
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: profileKey ?? 'unknown' });
    }
    return profile;
  }

  /** Single shared atomic pre-dispatch re-check against `effectiveTurnSurface()` (pinned core + live dynamic `toolGroups`)
   *  + 3-layer overrides + `toolFingerprint`.
   *  Guards (1) before `evaluateToolApproval`, (2) inside `commitMutex` right before writing `dispatchStarted: true`,
   *  and (3) inside `commitMutex` in `resumeRecoveredPendingInteractions` (where `pinnedCoreSurface === null`, so live surface applies). */
  private recheckDomainToolBeforeDispatch(
    conv: ConversationRecord,
    callName: string,
    expectedFingerprint?: string,
  ):
    | { readonly ok: true; readonly def: ToolDefinition }
    | { readonly ok: false; readonly code: 'tool-disabled' | 'tool-changed'; readonly message: string } {
    const surface = this.effectiveTurnSurface();
    const profile = surface.profiles.get(conv.profileKey);
    if (profile === undefined) {
      return {
        ok: false,
        code: 'tool-disabled',
        message: `Profile "${conv.profileKey}" is no longer available for tool "${callName}".`,
      };
    }
    const admitted = deriveAdmittedDeferredTools(this.host.records, conv.conversationId, this.host.firstCommitSeq);
    const resolved = resolveConversationToolStates({
      conversation: conv,
      profile,
      surface,
      overrides: this.host.getOverrides(),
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

  /** Re-synchronize driver phase and discovered skills from current journal records. */
  syncFromRecord(): void {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) {
      this.phaseValue = 'Closed';
      return;
    }
    if (conv.lifecycle === 'closed') this.phaseValue = 'Closed';
    else if (conv.lifecycle === 'paused') this.phaseValue = 'Paused';
    else if (conv.lifecycle === 'active') this.phaseValue = this.loopPromise !== null ? this.phaseValue : 'Idle';
    else this.phaseValue = 'Idle';

    this.searchSkillHitIds.clear();
    for (const [key, value] of this.host.records) {
      if (!key.startsWith('call:') || !isJsonObject(value)) continue;
      if (value.conversationId !== this.host.conversationId || value.status !== 'succeeded') continue;
      if (value.name === 'search_skills' && Array.isArray(value.skillHits)) {
        for (const item of value.skillHits) {
          if (isJsonObject(item) && typeof item.id === 'string') this.searchSkillHitIds.add(item.id);
        }
      }
    }

    // Re-hydrate durably queued directives from journal when not actively running (survives SIGKILL!).
    const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    for (const rec of durableQueued) {
      if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
    }
    if (this.loopPromise === null) {
      this.followUpQueue.length = 0;
      this.steerQueue.length = 0;
      for (const rec of durableQueued) {
        const item: PendingDirectiveItem = {
          requestId: rec.requestId,
          control: rec.control,
          reduced: clone(rec.reduced) as ReducedBehaviorSet,
          nextBinding: clone(rec.nextBinding),
          ...(rec.nextMaxSessionTokens === undefined ? {} : { nextMaxSessionTokens: rec.nextMaxSessionTokens }),
          ...(rec.closeConversation === undefined ? {} : { closeConversation: rec.closeConversation }),
          ...(rec.reclaimQueuedInputs === undefined ? {} : { reclaimQueuedInputs: rec.reclaimQueuedInputs }),
          ...(rec.cancelRunningTools === undefined ? {} : { cancelRunningTools: rec.cancelRunningTools }),
          ...(rec.discardUncommittedDraft === undefined ? {} : { discardUncommittedDraft: rec.discardUncommittedDraft }),
        };
        if (rec.control === 'followUp') {
          this.followUpQueue.push(item);
        } else if (Object.keys(item.reduced).length > 0) {
          this.steerQueue.push(item);
        }
      }
    }
  }

  get phase(): ReActPhase {
    return this.phaseValue;
  }

  get currentTurnId(): string | null {
    return this.activeTurnId;
  }

  get queuedCount(): number {
    return this.followUpQueue.length + this.steerQueue.length;
  }

  get isRunning(): boolean {
    return this.loopPromise !== null;
  }

  get activeToolRefs(): readonly string[] {
    return [...this.activeToolCallRefs];
  }

  hasExternalBoundary(): boolean {
    return this.steerQueue.length > 0 || this.pendingInterrupt !== null || this.pendingCancel !== null;
  }

  /** Whether an interruptive external boundary arrived (config-only steer does NOT prematurely wake wait loops!). */
  hasInterruptiveBoundary(): boolean {
    return this.steerQueue.some(item => item.reduced.message !== undefined || item.reduced.messageParts !== undefined)
      || this.pendingInterrupt !== null
      || this.pendingCancel !== null;
  }

  private enterSuspendPhase(): () => void {
    this.activeSuspendCount += 1;
    this.phaseValue = 'SuspendedWait';
    let exited = false;
    return () => {
      if (exited) return;
      exited = true;
      this.activeSuspendCount = Math.max(0, this.activeSuspendCount - 1);
      if (this.activeSuspendCount === 0 && this.phaseValue === 'SuspendedWait') {
        this.phaseValue = 'Coalescing';
      }
    };
  }

  onBoundary(wake: () => void): () => void {
    this.boundaryListeners.add(wake);
    return () => {
      this.boundaryListeners.delete(wake);
    };
  }

  notifyBoundary(): void {
    this.schedulingTurn?.notify();
    for (const wake of [...this.boundaryListeners]) {
      if (!this.boundaryListeners.has(wake)) continue;
      try { wake(); } catch { /* isolate listener */ }
    }
  }

  /** Assemble deterministic capabilities & KV-cacheable prefix for this conversation. */
  assembleCapabilities(conv?: ConversationRecord, surfaceOverride?: HostSurfaceSnapshot): AssembledCapabilities {
    const record = conv ?? this.host.getConversation(this.host.conversationId);
    if (record === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: this.host.conversationId });
    }
    const surface = surfaceOverride ?? this.effectiveTurnSurface();
    const profile = this.activeProfile(surface);
    const activeView = this.host.getActiveCompactionView(this.host.conversationId);
    const admittedOrdered = deriveAdmittedDeferredTools(
      this.host.records,
      this.host.conversationId,
      this.host.firstCommitSeq,
    );
    return assembleConversationCapabilities({
      conversation: record,
      profile,
      surface,
      overrides: this.host.getOverrides(),
      workspaceInstructions: surface.workspaceInstructions,
      admittedDeferredTools: admittedOrdered,
      hasCompactedHistory: activeView !== null,
      hasTreePeers: this.host.hasTreePeers(),
      hasActiveBackgroundTasks: this.host.backgroundTasks.hasActiveForConversation(this.host.conversationId),
      skillSnapshot: this.host.getSkillSnapshot(),
      skillDisclosure: this.host.skillDisclosure(this.searchSkillHitIds),
      defaultSkillIds: record.activeBinding.skills ?? profile.knowledge?.defaultSkills,
      effort: record.activeBinding.effort,
    });
  }

  /** Capture a non-blocking Stage 1 SidebandSnapshot with exact KV Prefix & closed ContextUnits. */
  captureSidebandSnapshot(): SidebandSnapshot {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: this.host.conversationId });
    }
    const caps = this.assembleCapabilities(conv);
    const activeView = this.host.getActiveCompactionView(conv.conversationId);
    const rawMessages = loadConversationMessages(this.host.records, conv.conversationId);
    const maxClosedIndex = latestClosedMessageIndex(this.host.records, conv.conversationId, rawMessages);
    const closedRaw = maxClosedIndex < 0 ? [] : rawMessages.filter(m => m.index <= maxClosedIndex);
    const derived = deriveContextUnits(
      closedRaw,
      activeView,
      idx => this.host.firstCommitSeq(`conv:${conv.conversationId}:msg:${idx}`) ?? (idx + 1),
    );
    const closedMessages: StoredMessage[] = [];
    for (const unit of derived.units) {
      closedMessages.push(...unit.messages);
    }
    // Overlay stagedBackfills onto the closed view so concurrent sidebands see recent consultations.
    if (conv.stagedBackfills.length > 0) {
      const overlay = materializeSyntheticMessages(
        conv.stagedBackfills,
        (derived.snapshotMsgIndex >= 0 ? derived.snapshotMsgIndex + 1 : 0),
        now(),
      );
      closedMessages.push(...overlay);
    }
    const logicalHistory = buildConversationMessages(closedMessages);
    // Project through the exact same `providerToolReceiptMessages` pipeline as foreground turns for 100% KV prefix parity!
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
  currentContextBudget(): ContextBudgetSnapshot {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: this.host.conversationId });
    }
    const surface = this.effectiveTurnSurface();
    const profile = this.activeProfile(surface);
    const caps = this.assembleCapabilities(conv, surface);
    const activeView = this.host.getActiveCompactionView(conv.conversationId);
    const rawMessages = loadConversationMessages(this.host.records, conv.conversationId);
    const projected = projectEffectiveMessages(rawMessages, activeView);
    const logical = buildConversationMessages(projected);
    const messages: ModelMessage[] = [
      { role: 'system', content: caps.systemPrefix },
      ...logical,
    ];
    const binding = surface.modelCatalog.get(conv.activeBinding.model)!;
    const maxOut = effectiveMaxOutputTokens(binding.entry, conv.activeBinding.maxOutputTokens, binding.provider);
    const tools = modelTools(caps.tools);
    return computeContextBudget({
      entry: binding.entry,
      maxOutputTokens: maxOut,
      headroomOverride: profile.context?.headroomTokens,
      messages,
      ...(tools.length === 0 ? {} : { tools }),
      ...(conv.activeBinding.effort === undefined ? {} : { effort: conv.activeBinding.effort }),
    });
  }

  private toPendingDirectiveRecord(
    item: PendingDirectiveItem,
    status: PendingDirectiveStatus,
    stamp: string,
  ): PendingDirectiveRecord {
    const order = ++this.nextDirectiveOrder;
    return {
      requestId: item.requestId,
      conversationId: this.host.conversationId,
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

  private settleDurableDirectiveChange(
    requestId: string,
    status: 'included' | 'reclaimed',
    stamp: string,
  ): Change | null {
    const raw = this.host.records.get(pendingDirectiveKey(this.host.conversationId, requestId));
    if (!isJsonObject(raw) || raw.status !== 'queued') return null;
    const existing = raw as unknown as PendingDirectiveRecord;
    return pendingDirectiveChange({ ...existing, status, settledAt: stamp });
  }

  private reclaimDurableDirectivesChanges(includeFollowUps: boolean, stamp: string): Change[] {
    const out: Change[] = [];
    for (const rec of loadQueuedPendingDirectives(this.host.records, this.host.conversationId)) {
      if (!includeFollowUps && rec.control === 'followUp') continue;
      out.push(pendingDirectiveChange({ ...rec, status: 'reclaimed', settledAt: stamp }));
    }
    return out;
  }

  /** Enqueue a validated `followUp` directive. Starts a turn immediately if currently `Idle` or `Paused`.
   *  Caller MUST hold commit lock; commits payload + idempotency atomically in ONE single batch! */
  submitFollowUp(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: { turnId?: string; lifecycle: ConversationRecord['lifecycle'] }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle'] } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed') throw new ServiceError('conversation-closed', 409);

    const maxQueued = this.activeProfile().limits.maxQueuedInputs;
    if (this.loopPromise !== null && maxQueued !== undefined && this.followUpQueue.length >= maxQueued) {
      throw new ServiceError('queue-full', 429, { limit: maxQueued });
    }

    if (this.loopPromise === null) {
      const resumeExisting = conv.lifecycle === 'paused';
      const turnId = this.startLoop(item.requestId, {
        resumeExistingTurn: resumeExisting,
        openingDirective: item,
        buildExtraChanges: tid => buildExtraChanges?.({ turnId: tid, lifecycle: 'active' }) ?? [],
      });
      return { turnId, lifecycle: 'active' };
    }
    const stamp = now();
    const applied = { ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }), lifecycle: 'active' as const };
    const extra = buildExtraChanges?.(applied) ?? [];
    // Durably persist queued directive payload in the EXACT SAME batch as `directive:<cid>:<requestId>` (P0-A)!
    this.host.commitChanges([
      pendingDirectiveChange(this.toPendingDirectiveRecord(item, 'queued', stamp)),
      ...extra,
    ]);
    this.followUpQueue.push(item);
    return applied;
  }

  /** Stage a validated `steer` directive. If `Idle` or `Paused`, starts/resumes the conversation.
   *  Caller MUST hold commit lock; commits payload + idempotency atomically in ONE single batch! */
  submitSteer(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: { turnId?: string; lifecycle: ConversationRecord['lifecycle'] }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle'] } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed') throw new ServiceError('conversation-closed', 409);

    if (this.loopPromise === null) {
      const resumeExisting = conv.lifecycle === 'paused';
      const turnId = this.startLoop(item.requestId, {
        resumeExistingTurn: resumeExisting,
        openingDirective: item,
        buildExtraChanges: tid => buildExtraChanges?.({ turnId: tid, lifecycle: 'active' }) ?? [],
      });
      return { turnId, lifecycle: 'active' };
    }

    const stamp = now();
    const applied = { ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }), lifecycle: 'active' as const };
    const extra = buildExtraChanges?.(applied) ?? [];
    // Durably persist staged steer payload in the EXACT SAME batch as `directive:<cid>:<requestId>` (P0-A)!
    this.host.commitChanges([
      pendingDirectiveChange(this.toPendingDirectiveRecord(item, 'queued', stamp)),
      ...extra,
    ]);
    this.steerQueue.push(item);
    this.notifyBoundary();
    return applied;
  }

  /** Apply an `interrupt` directive:
   *  - ONLY aborts the target conversation's in-flight model/compaction stream (`streamAbort`) unless `cancelRunningTools` is true;
   *  - With `cancelRunningTools: true`, cancels active tools & pending HITL WITHOUT killing `SchedulingTurn`;
   *  - Empty behaviors (`[]`) parks in `Paused(user_interrupt)`;
   *  - Non-empty behaviors replaces/steers immediately at next `BoundaryCommit`. */
  submitInterrupt(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: { turnId?: string; lifecycle: ConversationRecord['lifecycle']; pauseReason?: PauseReason }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; pauseReason?: PauseReason } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed') throw new ServiceError('conversation-closed', 409);

    const stamp = now();
    const reclaimChanges: Change[] = item.reclaimQueuedInputs === true
      ? this.reclaimDurableDirectivesChanges(true, stamp)
      : [];
    if (item.reclaimQueuedInputs === true) {
      this.followUpQueue.length = 0;
    }

    const isEmpty = Object.keys(item.reduced).length === 0;
    if (this.loopPromise === null) {
      if (isEmpty) {
        // Already idle or paused -> persist Paused(user_interrupt) + optional HITL cancel + idempotency receipt atomically.
        const preparedHitl = item.cancelRunningTools === true
          ? this.host.interactions.prepareCancelForConversations(new Set([this.host.conversationId]), 'directive-interrupted')
          : { changes: [] as Change[], cancelled: [] };
        const paused: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'user_interrupt',
          pauseNote: undefined,
        };
        const applied = { lifecycle: 'paused' as const, pauseReason: 'user_interrupt' as const };
        const extra = buildExtraChanges?.(applied) ?? [];
        this.host.commitChanges([...preparedHitl.changes, ...reclaimChanges, conversationChange(paused), ...extra]);
        if (preparedHitl.cancelled.length > 0) this.host.interactions.adoptCancelled(preparedHitl.cancelled);
        this.host.adoptConversation(paused);
        this.phaseValue = 'Paused';
        this.host.onStateChanged?.();
        return applied;
      }
      const resumeExisting = conv.lifecycle === 'paused';
      const turnId = this.startLoop(item.requestId, {
        resumeExistingTurn: resumeExisting,
        openingDirective: item,
        buildExtraChanges: tid => [...reclaimChanges, ...(buildExtraChanges?.({ turnId: tid, lifecycle: 'active' }) ?? [])],
      });
      return { turnId, lifecycle: 'active' };
    }

    const applied = {
      ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }),
      lifecycle: (isEmpty ? 'paused' : 'active') as ConversationRecord['lifecycle'],
      ...(isEmpty ? { pauseReason: 'user_interrupt' as const } : {}),
    };
    const extra = buildExtraChanges?.(applied) ?? [];
    const preparedHitl = item.cancelRunningTools === true
      ? this.host.interactions.prepareCancelForConversations(new Set([this.host.conversationId]), 'directive-interrupted')
      : { changes: [] as Change[], cancelled: [] };
    const commitBatch: Change[] = [
      ...preparedHitl.changes,
      ...reclaimChanges,
      ...(isEmpty ? [] : [pendingDirectiveChange(this.toPendingDirectiveRecord(item, 'queued', stamp))]),
      ...extra,
    ];
    if (commitBatch.length > 0) this.host.commitChanges(commitBatch);
    if (preparedHitl.cancelled.length > 0) this.host.interactions.adoptCancelled(preparedHitl.cancelled);

    this.pendingInterrupt = item;
    // Abort the active model/compaction stream & optional running tools detached from caller's commitMutex ALS context.
    runDetachedFromCommitLock(() => {
      this.streamAbort?.abort(new ServiceError('directive-interrupted'));
      if (item.cancelRunningTools === true) {
        // Cancel ALL running & queued calls of the current batch WITHOUT stopping SchedulingTurn (P1-A / P1-R3-2)!
        // Skip 'awaiting-approval' entries because preparedHitl + batchToolsAbort settles them cleanly without double-commit.
        const toCancel = new Set<string>(this.activeToolCallRefs);
        for (const snap of this.schedulingTurn?.scheduler.snapshot() ?? []) {
          if (snap.state === 'running' || snap.state === 'queued') {
            toCancel.add(snap.callRef);
          }
        }
        for (const ref of toCancel) {
          this.schedulingTurn?.scheduler.cancel(ref);
        }
        this.batchToolsAbort?.abort(new ServiceError('directive-interrupted'));
      }
      this.notifyBoundary();
    });
    return applied;
  }

  /** Apply a `cancel` directive on this conversation (aborts stream + tools + turns + optionally closes).
   *  Pending HITL cancellations, reclaimed queued directives, turn terminal state, and idempotency commit atomically! */
  async submitCancel(
    requestId: string,
    closeConversation: boolean,
    buildExtraChanges?: (conv: ConversationRecord) => readonly Change[],
    reclaimQueuedInputs = true,
  ): Promise<{ cancelledInteractions: number }> {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) return { cancelledInteractions: 0 };

    const cancelState: NonNullable<typeof this.pendingCancel> = {
      requestId,
      closeConversation,
      reclaimQueuedInputs,
      buildExtraChanges,
      extraCommitted: false,
    };
    this.pendingCancel = cancelState;
    this.lastCancelledInteractions = 0;
    if (reclaimQueuedInputs) {
      this.followUpQueue.length = 0;
    }
    this.steerQueue.length = 0;
    this.pendingInterrupt = null;

    if (this.loopPromise !== null) {
      // Abort both active stream and in-flight tools of THIS conversation; `finalizeCancelledTurn`
      // atomically bundles pending HITL cancellations + reclaimed directives + turn terminal + conversation lifecycle + buildExtraChanges!
      this.streamAbort?.abort(new ServiceError('cancelled'));
      this.batchToolsAbort?.abort(new ServiceError('cancelled'));
      this.turnAbort?.abort(new ServiceError('cancelled'));
      this.schedulingTurn?.stop();
      this.notifyBoundary();
      await this.loopPromise.catch(() => undefined);
    }

    if (!cancelState.extraCommitted) {
      // Either the driver was idle/paused OR the running loop completed right before cancel took effect.
      await this.host.runWithCommitLock(async () => {
        const stamp = now();
        const latest = this.host.getConversation(this.host.conversationId);
        const prepared = this.host.interactions.prepareCancelForConversations(
          new Set([this.host.conversationId]),
          'conversation-cancelled',
        );
        const reclaimChanges = this.reclaimDurableDirectivesChanges(reclaimQueuedInputs, stamp);
        const changes: Change[] = [...prepared.changes, ...reclaimChanges];
        let nextConv = latest;
        if (latest !== undefined && latest.lifecycle !== 'closed') {
          // Settle any `running` calls belonging to this conversation (e.g., surviving pending HITL on a drifted session)
          // and pair their missing `role: 'tool'` receipts in the EXACT SAME atomic cancel batch!
          const existingMsgs = loadConversationMessages(this.host.records, this.host.conversationId);
          const pairedRefs = new Set<string>();
          const callIdByRef = new Map<string, string>();
          for (const msg of existingMsgs) {
            if (msg.role === 'assistant') {
              for (const tc of msg.toolCalls ?? []) callIdByRef.set(tc.callRef, tc.id);
            } else if (msg.role === 'tool' && msg.callRef) {
              pairedRefs.add(msg.callRef);
            }
          }
          let msgCursor = latest.messageCount;
          for (const [key, raw] of this.host.records) {
            if (!key.startsWith('call:') || !isJsonObject(raw)) continue;
            const callRef = key.slice('call:'.length);
            const call = parseCall(callRef, raw);
            if (call.conversationId !== this.host.conversationId || call.status !== 'running') continue;
            const receipt = errorContent('cancelled', `Tool "${call.name}" cancelled.`);
            changes.push(
              callChange({
                ...call,
                status: 'failed',
                receiptContent: receipt,
                receiptIsError: true,
                error: { code: 'cancelled' },
              }),
            );
            if (!pairedRefs.has(callRef)) {
              const callId = callIdByRef.get(callRef) ?? call.schedule?.callId ?? callRef;
              changes.push(
                messageChange(this.host.conversationId, {
                  index: msgCursor,
                  role: 'tool',
                  content: receipt,
                  callRef,
                  callId,
                  name: call.name,
                  isError: true,
                  turnId: call.turnId,
                  requestId: call.requestId,
                  createdAt: stamp,
                }),
              );
              msgCursor += 1;
              pairedRefs.add(callRef);
            }
          }
          // P1-B: If cancelling a `Paused` conversation that still holds an active `running` TurnRecord,
          // mark that TurnRecord `cancelled` in the EXACT SAME atomic batch so `safePoints()` never stalls!
          if (latest.activeTurnId !== null) {
            const rawTurn = this.host.records.get(`conv:${this.host.conversationId}:turn:${latest.activeTurnId}`);
            if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
              const turn = rawTurn as unknown as TurnRecord;
              changes.push(
                turnChange({
                  ...turn,
                  status: 'cancelled',
                  error: { code: 'cancelled' },
                  finishedAt: stamp,
                }),
              );
            }
          }
          const shouldClose = closeConversation || latest.retention === 'ephemeral';
          const needsLifecycleUpdate =
            shouldClose
            || latest.lifecycle !== 'idle'
            || latest.activeTurnId !== null
            || latest.pauseReason !== undefined
            || latest.pauseNote !== undefined
            || msgCursor !== latest.messageCount;
          if (needsLifecycleUpdate) {
            nextConv = {
              ...latest,
              lifecycle: shouldClose ? 'closed' : 'idle',
              pauseReason: undefined,
              pauseNote: undefined,
              activeTurnId: null,
              messageCount: msgCursor,
              ...(shouldClose ? { closedAt: stamp } : {}),
            };
            changes.push(conversationChange(nextConv));
          }
        }
        if (nextConv !== undefined && buildExtraChanges !== undefined) {
          changes.push(...buildExtraChanges(nextConv));
        }
        if (changes.length > 0) {
          this.host.commitChanges(changes);
        }
        cancelState.extraCommitted = true;
        if (prepared.cancelled.length > 0) {
          this.host.interactions.adoptCancelled(prepared.cancelled);
          this.lastCancelledInteractions += prepared.cancelled.length;
        }
        if (nextConv !== undefined && nextConv !== latest) {
          this.host.adoptConversation(nextConv);
          this.activeTurnId = null;
          this.phaseValue = nextConv.lifecycle === 'closed' ? 'Closed' : 'Idle';
          if (nextConv.lifecycle === 'idle') this.quotaTracker.reset();
        }
      });
    }

    const cancelledInteractions = this.lastCancelledInteractions;
    this.pendingCancel = null;
    this.host.onStateChanged?.();
    this.wakeIdleWaiters();
    return { cancelledInteractions };
  }

  /** Auto-wake an `idle` + `persistent` conversation after `conversation_send` / `postEvent`, wake a `Paused` conversation
   *  via `session.resume()`, or drain durably recovered queued directives on an `idle` conversation.
   *  Caller MUST hold commit lock. */
  wakeForPendingWork(
    reason: 'inbox' | 'resume' | 'queued',
    options?: {
      readonly requestId?: string;
      readonly buildExtraChanges?: (turnId: string) => readonly Change[];
    },
  ): string | null {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined || conv.lifecycle === 'closed') return null;
    if (this.loopPromise !== null) {
      this.notifyBoundary();
      return this.activeTurnId;
    }
    if (reason === 'inbox' && conv.lifecycle !== 'idle') return null;
    if (reason === 'queued') {
      if (conv.lifecycle !== 'idle') return null;
      if (this.followUpQueue.length > 0) {
        const next = this.followUpQueue.shift()!;
        return this.startLoop(next.requestId, { openingDirective: next });
      }
      if (this.steerQueue.length > 0) {
        const next = this.steerQueue.shift()!;
        return this.startLoop(next.requestId, { openingDirective: next });
      }
      return null;
    }
    if (reason === 'resume') {
      if (conv.lifecycle === 'paused') {
        return this.startLoop(newRef(), { resumeExistingTurn: true });
      }
      if (conv.lifecycle === 'idle' && (this.followUpQueue.length > 0 || this.steerQueue.length > 0)) {
        return this.wakeForPendingWork('queued');
      }
      return null;
    }
    return this.startLoop(options?.requestId ?? newRef(), {
      resumeExistingTurn: false,
      ...(options?.buildExtraChanges === undefined ? {} : { buildExtraChanges: options.buildExtraChanges }),
    });
  }

  /** Resume surviving unexpired `pending` HITL interactions restored after crash recovery (`Session.recover()`).
   *  Waits for host `interactions.resolve()` or re-armed timer expiry, settles receipts / runs approved tools,
   *  and seamlessly resumes the Turn's ReActLoop to completion! */
  resumeRecoveredPendingInteractions(
    items: readonly { readonly call: CallRecord; readonly callId: string; readonly interaction: InteractionRecord }[],
  ): void {
    if (items.length === 0 || this.loopPromise !== null) return;
    const cid = this.host.conversationId;
    const conv = this.host.getConversation(cid);
    if (conv === undefined || conv.lifecycle === 'closed') return;

    const firstCall = items[0]!.call;
    const turnId = conv.activeTurnId ?? firstCall.turnId;
    const requestId = firstCall.requestId;
    // Leave `pinnedCoreSurface` null while waiting on crash-recovered pending interactions so Point 3
    // validates against the live surface; pin right before resuming `driveTurn()` below.
    this.pinnedCoreSurface = null;
    this.activeTurnId = turnId;
    this.activeRequestId = requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
    this.quotaTracker.resumeTurn();

    const signal = this.turnAbort.signal;
    const loop = runDetachedFromCommitLock(() => (async () => {
      const exitSuspend = this.enterSuspendPhase();
      const exitHitl = this.quotaTracker.enterHitlWait();
      const onSessionAbort = (): void => {
        this.streamAbort?.abort(new ServiceError('cancelled'));
        this.batchToolsAbort?.abort(new ServiceError('cancelled'));
        this.turnAbort?.abort(new ServiceError('cancelled'));
        this.schedulingTurn?.stop();
      };
      if (this.host.sessionSignal.aborted) {
        onSessionAbort();
      } else {
        this.host.sessionSignal.addEventListener('abort', onSessionAbort, { once: true });
      }

      try {
        // Respect maxConcurrentTools & serialTools when executing multiple recovered approved tools (P2-3).
        const pinnedProfile = this.activeProfile();
        const maxConc = pinnedProfile.toolScheduling?.maxConcurrentTools ?? 1;
        const serialSet = new Set(pinnedProfile.toolScheduling?.serialTools ?? []);
        let activeApproved = 0;
        let serialActive = false;
        const slotWaiters: Array<() => void> = [];
        const acquireExecSlot = async (isSerial: boolean): Promise<() => void> => {
          while (serialActive || (isSerial ? activeApproved > 0 : activeApproved >= maxConc)) {
            await new Promise<void>(r => slotWaiters.push(r));
          }
          if (isSerial) serialActive = true;
          activeApproved += 1;
          return () => {
            activeApproved -= 1;
            if (isSerial) serialActive = false;
            for (const wake of slotWaiters.splice(0)) wake();
          };
        };

        // Resolve every surviving pending interaction in parallel.
        await Promise.all(
          items.map(async ({ call, callId, interaction }) => {
            const outcome = await raceWithAbort(
              this.host.interactions.waitForSettlement(interaction.interactionId),
              signal,
            );
            // Clean session shutdown (`session.close()`) leaves unexpired interactions untouched on disk!
            if (this.host.sessionSignal.aborted && this.pendingCancel === null) {
              return;
            }
            const commitSettled = async (
              status: CallRecord['status'],
              content: string,
              isError: boolean,
              extra?: {
                evidence?: CallRecord['evidence'];
                continuation?: CallRecord['continuation'];
                error?: CallRecord['error'];
                dispatchStarted?: boolean;
                parts?: readonly StoredMessagePart[];
              },
            ): Promise<void> => {
              await this.host.runWithCommitLock(async () => {
                const liveConv = this.host.getConversation(cid);
                if (liveConv === undefined) return;
                const stamp = now();
                const updatedCall: CallRecord = {
                  ...call,
                  status,
                  receiptContent: content,
                  ...(extra?.parts === undefined ? {} : { receiptParts: extra.parts }),
                  receiptIsError: isError,
                  ...(extra?.dispatchStarted === undefined ? {} : { dispatchStarted: extra.dispatchStarted }),
                  ...(extra?.evidence === undefined ? {} : { evidence: extra.evidence }),
                  ...(extra?.continuation === undefined ? {} : { continuation: extra.continuation }),
                  ...(extra?.error === undefined ? {} : { error: extra.error }),
                };
                const receiptMsg: StoredMessage = {
                  index: liveConv.messageCount,
                  role: 'tool',
                  content,
                  ...(extra?.parts === undefined ? {} : { parts: extra.parts }),
                  callRef: call.callRef,
                  callId,
                  name: call.name,
                  isError,
                  turnId,
                  requestId,
                  createdAt: stamp,
                };
                const nextConv: ConversationRecord = { ...liveConv, messageCount: liveConv.messageCount + 1 };
                this.host.commitChanges([
                  callChange(updatedCall),
                  messageChange(cid, receiptMsg),
                  conversationChange(nextConv),
                ]);
                this.host.adoptConversation(nextConv);
              });
            };

            if (outcome === 'aborted' || outcome.status === 'cancelled') {
              await commitSettled('failed', errorContent('cancelled', 'Interaction was cancelled.'), true, {
                error: { code: 'cancelled' },
                dispatchStarted: call.dispatchStarted ?? false,
              });
              return;
            }

            if (interaction.kind === 'ask_user') {
              if (outcome.status === 'expired') {
                const receipt = interaction.timeoutBehavior === 'fail_tool'
                  ? askUserFailTimeoutReceipt()
                  : askUserTimeoutReceipt();
                await commitSettled(
                  receipt.isError ? 'failed' : 'succeeded',
                  receipt.content,
                  receipt.isError,
                  receipt.isError
                    ? { error: { code: 'ask-user-timed-out' }, dispatchStarted: true }
                    : { evidence: { value: JSON.parse(receipt.content) }, dispatchStarted: true },
                );
                return;
              }
              const payload = {
                status: 'answered',
                interactionId: interaction.interactionId,
                ...(outcome.resolution ?? {}),
              };
              await commitSettled('succeeded', JSON.stringify(payload), false, {
                evidence: { value: payload },
                dispatchStarted: true,
              });
              return;
            }

            // `tool_approval`
            if (outcome.status === 'expired') {
              await commitSettled('failed', approvalTimeoutReceipt(), true, {
                error: { code: 'approval-timed-out' },
                dispatchStarted: false,
              });
              return;
            }
            if (outcome.resolution?.approved !== true) {
              const reason = typeof outcome.resolution?.reason === 'string' ? outcome.resolution.reason : undefined;
              await commitSettled('failed', approvalDeniedReceipt(reason), true, {
                error: { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) },
                dispatchStarted: false,
              });
              return;
            }

            // Approved! Hold approved-pending lease until atomic Point-3 pre-dispatch re-check inside commitMutex!
            const pendingDef = this.effectiveTurnSurface().allTools.get(call.name);
            let releasePendingLease: (() => void) | null = pendingDef !== undefined
              ? this.host.acquireToolLease(pendingDef)
              : null;
            const releasePending = (): void => {
              releasePendingLease?.();
              releasePendingLease = null;
            };
            let releaseSlot: (() => void) | null = null;
            const execLeaseBox: { release: (() => void) | null } = { release: null };
            try {
              releaseSlot = await acquireExecSlot(serialSet.has(call.name));
              let liveConv: ConversationRecord | undefined;
              let liveDef: ToolDefinition | undefined;
              let blocked = false;
              await this.host.runWithCommitLock(async () => {
                liveConv = this.host.getConversation(cid);
                if (liveConv === undefined) {
                  blocked = true;
                  return;
                }
                const checked = this.recheckDomainToolBeforeDispatch(liveConv, call.name, call.toolFingerprint);
                if (!checked.ok) {
                  blocked = true;
                  const stamp = now();
                  const content = errorContent(checked.code, checked.message);
                  const updatedCall: CallRecord = {
                    ...call,
                    status: 'not-executed',
                    receiptContent: content,
                    receiptIsError: true,
                    dispatchStarted: false,
                    error: { code: checked.code, message: checked.message },
                  };
                  const receiptMsg: StoredMessage = {
                    index: liveConv.messageCount,
                    role: 'tool',
                    content,
                    callRef: call.callRef,
                    callId,
                    name: call.name,
                    isError: true,
                    turnId,
                    requestId,
                    createdAt: stamp,
                  };
                  const nextConv: ConversationRecord = { ...liveConv, messageCount: liveConv.messageCount + 1 };
                  this.host.commitChanges([
                    callChange(updatedCall),
                    messageChange(cid, receiptMsg),
                    conversationChange(nextConv),
                  ]);
                  this.host.adoptConversation(nextConv);
                  return;
                }
                liveDef = checked.def;
                execLeaseBox.release = this.host.acquireToolLease(liveDef);
                this.host.commitChanges([callChange({ ...call, dispatchStarted: true })]);
              });
              releasePending();
              if (blocked || liveDef === undefined || liveConv === undefined) {
                return;
              }
              const preparedArgs = originalPrepared(call.prepared, this.host.artifactsDir);
              const watchdog = createToolWatchdog(this.activeProfile().limits.toolExecutionTimeoutMs, signal);
              try {
                const convMeta = this.frozenConversationMetadata(liveConv);
                const ctx: ToolContext = {
                  sessionId: this.host.sessionId,
                  conversationId: cid,
                  parentConversationId: liveConv.parentId,
                  depth: liveConv.depth,
                  profileKey: liveConv.profileKey,
                  turnId,
                  callId,
                  callRef: call.callRef,
                  name: liveDef.name,
                  signal: watchdog.signal,
                  ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
                  heartbeat: () => watchdog.heartbeat(),
                  reportProgress: this.makeProgressReporter(turnId, call.callRef, liveDef.name),
                };
                const execPromise = Promise.resolve(liveDef.execute(clone(preparedArgs), ctx));
                const abortedPromise = new Promise<never>((_, reject) => {
                  if (watchdog.signal.aborted) {
                    reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
                    return;
                  }
                  watchdog.signal.addEventListener('abort', () => {
                    reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
                  }, { once: true });
                });
                const rawValue = await Promise.race([execPromise, abortedPromise]);
                const evidence = storeEvidence(rawValue, this.host.artifactsDir);
                const projected = projectedToolReceipt(liveDef, evidence, rawValue, this.host.artifactsDir, {
                  callRef: call.callRef,
                  sessionId: () => this.host.sessionId,
                });
                await commitSettled('succeeded', projected.content, false, {
                  evidence,
                  continuation: projected.continuation,
                  parts: projected.parts,
                  dispatchStarted: true,
                });
              } catch (err) {
                const code = watchdog.timedOut()
                  ? 'tool-timeout'
                  : signal.aborted
                    ? 'cancelled'
                    : err instanceof ServiceError
                      ? err.code
                      : 'tool-error';
                const msg = watchdog.timedOut()
                  ? `Tool "${liveDef.name}" exceeded toolExecutionTimeoutMs.`
                  : err instanceof Error && err.message
                    ? err.message
                    : `Tool "${liveDef.name}" failed.`;
                await commitSettled('failed', errorContent(code, msg), true, {
                  error: { code, message: msg },
                  dispatchStarted: true,
                });
              } finally {
                watchdog.dispose();
              }
            } finally {
              releasePending();
              execLeaseBox.release?.();
              releaseSlot?.();
            }
          }),
        );
      } finally {
        this.host.sessionSignal.removeEventListener('abort', onSessionAbort);
        exitHitl();
        exitSuspend();
      }

      if (this.host.sessionSignal.aborted && this.pendingCancel === null) {
        return;
      }
      if (signal.aborted || this.pendingCancel !== null) {
        await this.finalizeCancelledTurn(turnId, requestId);
        return;
      }
      // Pin core surface for the remainder of the resumed ReActLoop, then continue with newly paired receipts!
      this.pinnedCoreSurface = this.host.getSurface();
      await this.driveTurn(turnId, requestId);
    })())
      .catch(() => undefined)
      .finally(() => {
        this.finishLoopCleanup(loop);
      });

    this.loopPromise = loop;
  }

  /** Explicit manual compaction on this conversation. */
  async compactNow(options: CompactionRunOptions = {}): Promise<CompactionOutcome> {
    const port = this.host.createSidebandPort(this.host.conversationId);
    const cfg = this.activeProfile().context?.compaction;
    return await this.compaction.compactNow(port, {
      ...options,
      ...(options.prompt === undefined && cfg?.prompt !== undefined
        ? { prompt: cfg.prompt }
        : {}),
      ...(options.model === undefined && cfg?.model !== undefined
        ? { model: cfg.model }
        : {}),
      ...(options.toolsMode === undefined && cfg?.toolsMode !== undefined
        ? { toolsMode: cfg.toolsMode }
        : {}),
    });
  }

  /** Wait until this conversation reaches `Idle`, `Paused`, or `Closed` AND any in-flight compaction finishes. */
  async whenIdle(): Promise<void> {
    while (this.loopPromise !== null || this.compaction.isInFlight()) {
      if (this.loopPromise !== null) {
        await this.loopPromise.catch(() => undefined);
      }
      if (this.compaction.isInFlight()) {
        await this.compaction.waitForInFlight();
      }
    }
  }

  /** Abort all in-flight streams, scheduled tools, and compactions and wait for full drain during `Session.close()`. */
  async stopForClose(): Promise<void> {
    const err = new ServiceError('session-closed', 503);
    this.streamAbort?.abort(err);
    this.batchToolsAbort?.abort(err);
    this.turnAbort?.abort(err);
    this.schedulingTurn?.stop();
    this.notifyBoundary();
    await this.compaction.close();
    await this.whenIdle().catch(() => undefined);
  }

  private wakeIdleWaiters(): void {
    for (const resolve of [...this.idleWaiters]) {
      this.idleWaiters.delete(resolve);
      resolve();
    }
  }

  private finishLoopCleanup(loop: Promise<void>): void {
    if (this.loopPromise === loop) {
      this.loopPromise = null;
      this.turnAbort = null;
      this.streamAbort = null;
      this.pinnedCoreSurface = null;
      this.schedulingTurn?.stop();
      this.schedulingTurn = null;
    }
    // If follow-ups or queued inbox messages arrived while settling an idle persistent conversation,
    // acquire commitMutex before kicking off the next turn so journal writes are strictly serialized!
    const latest = this.host.getConversation(this.host.conversationId);
    const shouldRestart =
      latest !== undefined
      && latest.lifecycle === 'idle'
      && !this.host.sessionSignal.aborted
      && this.pendingCancel === null
      && (
        this.followUpQueue.length > 0
        || this.steerQueue.length > 0
        || (latest.retention === 'persistent' && hasIdleWakeableInbox(this.host.records, latest.conversationId))
      );
    if (shouldRestart) {
      void runDetachedFromCommitLock(() => this.host.runWithCommitLock(async () => {
        if (this.loopPromise !== null || this.host.sessionSignal.aborted || this.pendingCancel !== null) return;
        const fresh = this.host.getConversation(this.host.conversationId);
        if (fresh === undefined || fresh.lifecycle !== 'idle') return;
        if (this.followUpQueue.length > 0) {
          const next = this.followUpQueue.shift()!;
          this.startLoop(next.requestId, { openingDirective: next });
          return;
        }
        if (this.steerQueue.length > 0) {
          const next = this.steerQueue.shift()!;
          this.startLoop(next.requestId, { openingDirective: next });
          return;
        }
        if (fresh.retention === 'persistent' && hasIdleWakeableInbox(this.host.records, fresh.conversationId)) {
          this.startLoop(newRef());
        }
      })).catch(() => undefined);
      return;
    }
    this.wakeIdleWaiters();
    this.host.onStateChanged?.();
  }

  /** Start the single-actor turn loop synchronously under the caller's commit lock.
   *  Atomically commits opening directive payload (`conv:<cid>:msg:*`, `activeBinding`, `pending-directive` -> `'included'`),
   *  `conversation(active)`, `turn(running)`, and `buildExtraChanges` (`directive:<cid>:<requestId>`) in ONE single batch (P0-A)! */
  private startLoop(
    requestId: string,
    options?: {
      readonly resumeExistingTurn?: boolean;
      readonly openingDirective?: PendingDirectiveItem;
      readonly buildExtraChanges?: (turnId: string) => readonly Change[];
    },
  ): string {
    const conv = this.host.getConversation(this.host.conversationId)!;
    const isResuming = options?.resumeExistingTurn === true || conv.lifecycle === 'paused';
    const turnId = (isResuming && conv.activeTurnId !== null) ? conv.activeTurnId : newRef();
    this.pinnedCoreSurface = this.host.getSurface();
    this.activeTurnId = turnId;
    this.activeRequestId = requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
    // Tier 1 soft quotas & per-turn settle bounce counters ONLY reset on fresh Turn start from 'idle', NEVER on resume from 'paused'!
    if (isResuming) {
      this.quotaTracker.resumeTurn();
    } else {
      this.quotaTracker.startTurn();
      this.settleBounceCount = 0;
      this.cleanBoardRemindedRev = null;
    }
    this.phaseValue = 'BoundaryCommit';

    const stamp = now();
    const existingTurn = this.host.records.get(`conv:${conv.conversationId}:turn:${turnId}`);
    const changes: Change[] = [];
    let activeConv: ConversationRecord = {
      ...conv,
      lifecycle: 'active',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: turnId,
    };
    if (options?.openingDirective !== undefined) {
      activeConv = this.applyDirectiveToConv(activeConv, options.openingDirective, changes, activeConv.messageCount, stamp, turnId);
      const settled = this.settleDurableDirectiveChange(options.openingDirective.requestId, 'included', stamp);
      if (settled !== null) changes.push(settled);
    }
    // If resuming a Paused turn without appending a new user message, rehydrate `acceptedContractOutput`
    // or an already-committed plain `reply` candidate (`Paused(host_pause)`) so `CompletionGate` re-evaluates directly.
    if (isResuming && activeConv.messageCount === conv.messageCount && activeConv.messageCount > 0) {
      const tailRaw = this.host.records.get(messageKey(conv.conversationId, activeConv.messageCount - 1));
      if (isJsonObject(tailRaw) && tailRaw.turnId === turnId) {
        if (
          tailRaw.role === 'tool'
          && tailRaw.name === 'submit_turn_output'
          && tailRaw.isError !== true
          && typeof tailRaw.callRef === 'string'
        ) {
          const callRec = this.host.records.get(`call:${tailRaw.callRef}`);
          if (isJsonObject(callRec) && callRec.status === 'succeeded' && isJsonObject(callRec.evidence) && 'value' in callRec.evidence) {
            this.acceptedContractOutput = { hasOutput: true, value: clone(callRec.evidence.value) };
          }
        } else if (
          tailRaw.role === 'assistant'
          && tailRaw.synthetic !== true
          && (!Array.isArray(tailRaw.toolCalls) || tailRaw.toolCalls.length === 0)
          && typeof tailRaw.responseRef === 'string'
        ) {
          this.pendingReplyCandidate = {
            kind: 'reply',
            model: typeof tailRaw.model === 'string' ? tailRaw.model : activeConv.activeBinding.model,
            text: typeof tailRaw.content === 'string' ? tailRaw.content : '',
            blocks: Array.isArray(tailRaw.blocks) ? clone(tailRaw.blocks as ContentBlock[]) : [],
            responseRef: tailRaw.responseRef,
            alreadyCommitted: true,
          };
        }
      }
    }
    changes.push(conversationChange(activeConv));
    if (!isJsonObject(existingTurn) || existingTurn.status !== 'running') {
      const turnRecord: TurnRecord = {
        turnId,
        conversationId: conv.conversationId,
        requestId,
        branchId: conv.activeBranchId,
        status: 'running',
        startedAt: stamp,
      };
      changes.push(turnChange(turnRecord));
    }
    const extra = options?.buildExtraChanges?.(turnId) ?? [];
    if (extra.length > 0) changes.push(...extra);
    this.host.commitChanges(changes);
    this.host.adoptConversation(activeConv);
    this.host.onStateChanged?.();

    const loop = runDetachedFromCommitLock(() => this.driveTurn(turnId, requestId))
      .catch(() => undefined)
      .finally(() => {
        this.finishLoopCleanup(loop);
      });

    this.loopPromise = loop;
    return turnId;
  }

  private async driveTurn(turnId: string, initialRequestId: string): Promise<void> {
    const cid = this.host.conversationId;
    const signal = this.turnAbort!.signal;
    const onSessionAbort = (): void => {
      this.streamAbort?.abort(new ServiceError('cancelled'));
      this.batchToolsAbort?.abort(new ServiceError('cancelled'));
      this.turnAbort?.abort(new ServiceError('cancelled'));
      this.schedulingTurn?.stop();
    };
    if (this.host.sessionSignal.aborted) {
      onSessionAbort();
    } else {
      this.host.sessionSignal.addEventListener('abort', onSessionAbort, { once: true });
    }

    const turnProfile = this.activeProfile();
    const schedulingEnabled = turnProfile.toolScheduling !== undefined;
    const concurrencyLimit = turnProfile.toolScheduling !== undefined
      ? (turnProfile.toolScheduling.maxConcurrentTools ?? 4)
      : 1;
    const serialTools = turnProfile.toolScheduling?.serialTools ?? [];

    const self = this;
    const schedulingTurn = new SchedulingTurn(concurrencyLimit, serialTools, {
      turnId,
      records: this.host.records,
      commit: changes => {
        this.host.commitChanges(changes);
      },
      get deadlineAt() {
        const ms = self.quotaTracker.remainingTurnDurationMs(self.host.getConversation(cid)?.activeBinding.turnDurationMs);
        return ms === undefined ? undefined : deadlineAfter(ms);
      },
      onBoundary: wake => this.onBoundary(wake),
      hasBoundary: () => this.hasExternalBoundary() || hasActiveWakeableInbox(this.host.records, cid),
    });
    this.schedulingTurn = schedulingTurn;
    const offHitlQuota = this.quotaTracker.onHitlChange(() => schedulingTurn.notify());

    let currentRequestId = initialRequestId;

    try {
      let overflowRetried = false;

      while (true) {
        if (signal.aborted || this.pendingCancel !== null) {
          await this.finalizeCancelledTurn(turnId, currentRequestId);
          return;
        }

        // ==================== PHASE: BoundaryCommit ====================
        this.phaseValue = 'BoundaryCommit';
        const boundary = await this.executeBoundaryCommit(turnId, currentRequestId);
        if (boundary.kind === 'paused') {
          this.phaseValue = 'Paused';
          return;
        }
        if (boundary.kind === 'cancelled') {
          await this.finalizeCancelledTurn(turnId, currentRequestId);
          return;
        }
        currentRequestId = boundary.requestId;

        // If `submit_turn_output` or a preempted/resumed `reply` candidate is awaiting CompletionGate, evaluate it now.
        if (this.acceptedContractOutput.hasOutput) {
          const gateRes = await this.executeCompletionGate(
            turnId,
            currentRequestId,
            schedulingTurn,
            schedulingEnabled,
            { kind: 'contract', output: this.acceptedContractOutput.value },
            signal,
          );
          if (gateRes === 'finished') {
            this.acceptedContractOutput = { hasOutput: false, value: undefined };
            return;
          }
          if (gateRes === 'clear-candidate') {
            this.acceptedContractOutput = { hasOutput: false, value: undefined };
          }
          continue;
        }
        if (this.pendingReplyCandidate !== null) {
          const replyCand = this.pendingReplyCandidate;
          const gateRes = await this.executeCompletionGate(
            turnId,
            currentRequestId,
            schedulingTurn,
            schedulingEnabled,
            replyCand,
            signal,
          );
          if (gateRes === 'finished') {
            this.pendingReplyCandidate = null;
            return;
          }
          if (gateRes === 'clear-candidate') {
            this.pendingReplyCandidate = null;
          }
          continue;
        }

        // Check Tier 1 turn duration before sampling.
        const conv = this.host.getConversation(cid)!;
        this.quotaTracker.checkTurnDuration(conv.activeBinding.turnDurationMs);

        // Assemble effective context & check Layer 4 dual watermarks.
        let prepared;
        try {
          prepared = await this.prepareFrozenRequest(conv, turnId, currentRequestId, schedulingTurn, schedulingEnabled, signal);
        } catch (error) {
          if (this.pendingInterrupt !== null && !signal.aborted && this.pendingCancel === null) {
            continue;
          }
          throw error;
        }

        // ==================== PHASE: Sampling ====================
        this.phaseValue = 'Sampling';
        const samplingProfile = this.activeProfile();
        this.quotaTracker.recordStep(samplingProfile.limits);
        this.quotaTracker.checkAndRecordModelCall(samplingProfile.limits);

        const releaseAnswer = schedulingEnabled ? await schedulingTurn.acquireAnswer(signal) : () => undefined;
        let sampleResult;
        const attemptNumber = 1;
        const pending = pendingAttempt();
        const observation = new AttemptObservation();
        this.host.onObservation?.(prepared.request.requestRef, attemptNumber, observation, turnId);

        const streamController = new AbortController();
        this.streamAbort = streamController;
        const onTurnAbort = (): void => {
          if (!streamController.signal.aborted) streamController.abort(signal.reason);
        };
        signal.addEventListener('abort', onTurnAbort, { once: true });

        try {
          await this.host.runWithCommitLock(async () => {
            this.host.commitChanges([
              { id: `request:${prepared.request.requestRef}`, value: prepared.request },
              { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: pending },
            ]);
          });

          const secret = await this.host.resolveSecret(prepared.binding.provider);
          const remainingTurnMs = this.quotaTracker.remainingTurnDurationMs(conv.activeBinding.turnDurationMs);
          const turnDeadlineAt = remainingTurnMs !== undefined ? deadlineAfter(remainingTurnMs) : undefined;
          const supportsImage = (prepared.binding.entry.inputModalities ?? ['text']).includes('image');
          const t0 = epochMs(now());
          sampleResult = await runAttempt(
            this.host.protocol,
            prepared.binding.provider,
            prepared.request,
            secret,
            {
              signal: streamController.signal,
              ...(turnDeadlineAt === undefined ? {} : { deadlineAt: turnDeadlineAt }),
              streamIdleTimeoutMs: samplingProfile.limits.streamIdleTimeoutMs,
              outbound: visible => ({
                ...visible,
                messages: resolveModelMessagesModalities(visible.messages, supportsImage, this.host.artifactsDir),
              }),
              onTransportConfirmed: schedulingEnabled
                ? () => schedulingTurn.confirmed(prepared.request.requestRef, prepared.request, attemptNumber)
                : undefined,
            },
            observation,
          );
          schedulingTurn.recordModelLatency(Math.max(0, epochMs(now()) - t0));
          overflowRetried = false;
        } catch (error) {
          const wasInterrupt = this.pendingInterrupt !== null && !signal.aborted && this.pendingCancel === null;
          if (wasInterrupt) {
            this.interruptedStreamRef = { requestRef: prepared.request.requestRef, attempt: attemptNumber };
            await this.host.runWithCommitLock(async () => {
              const observed = observation.snapshot();
              this.host.commitChanges([
                {
                  id: `directive-interrupt:${prepared.request.requestRef}:${attemptNumber}`,
                  value: { requestRef: prepared.request.requestRef, attempt: attemptNumber, createdAt: now() },
                },
                {
                  id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
                  value: {
                    number: attemptNumber,
                    status: 'cancelled',
                    startedAt: pending.startedAt,
                    finishedAt: now(),
                    ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
                    ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
                  },
                },
              ]);
            });
            continue;
          }

          // Recoverable `context-overflow`: attempt one BlockingCompact retry if units exist.
          if (error instanceof ModelError && error.code === 'context-overflow' && !overflowRetried) {
            overflowRetried = true;
            await this.host.runWithCommitLock(async () => {
              this.host.commitChanges([
                { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt(error.code, pending.startedAt, error) },
              ]);
            });
            this.phaseValue = 'BlockingCompact';
            const compactPort = this.host.createSidebandPort(cid);
            const outcome = await this.compaction.runBlocking(
              compactPort,
              () => true,
              this.compactionOptions(signal),
            );
            if (outcome.compacted) {
              continue;
            }
          }

          if (error instanceof AttemptAborted && error.reason === 'deadline') {
            await this.host.runWithCommitLock(async () => {
              this.host.commitChanges([
                { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt('turn-duration-exceeded', pending.startedAt, error) },
              ]);
            });
            throw new ServiceError('turn-duration-exceeded', 408);
          }

          if (signal.aborted || this.pendingCancel !== null) {
            await this.host.runWithCommitLock(async () => {
              this.host.commitChanges([
                { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt('cancelled', pending.startedAt, error) },
              ]);
            });
            await this.finalizeCancelledTurn(turnId, currentRequestId);
            return;
          }

          const code = error instanceof ModelError || error instanceof ServiceError ? error.code : 'model-failed';
          await this.host.runWithCommitLock(async () => {
            this.host.commitChanges([
              { id: `attempt:${prepared.request.requestRef}:${attemptNumber}`, value: failedAttempt(code, pending.startedAt, error) },
            ]);
          });
          throw error;
        } finally {
          signal.removeEventListener('abort', onTurnAbort);
          if (this.streamAbort === streamController) this.streamAbort = null;
          releaseAnswer();
        }

        // If an interrupt landed right as the stream finished, discard this response and re-enter BoundaryCommit.
        if (this.pendingInterrupt !== null && !signal.aborted && this.pendingCancel === null) {
          await this.host.runWithCommitLock(async () => {
            const observed = observation.snapshot();
            this.host.commitChanges([
              {
                id: `directive-interrupt:${prepared.request.requestRef}:${attemptNumber}`,
                value: { requestRef: prepared.request.requestRef, attempt: attemptNumber, createdAt: now() },
              },
              {
                id: `attempt:${prepared.request.requestRef}:${attemptNumber}`,
                value: {
                  number: attemptNumber,
                  status: 'cancelled',
                  startedAt: pending.startedAt,
                  finishedAt: now(),
                  ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
                  ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
                },
              },
            ]);
          });
          continue;
        }

        const completedBlocks: ContentBlock[] = sampleResult.blocks
          ?? (sampleResult.text === '' ? [] : [{ type: 'text', text: sampleResult.text }]);
        const completedRequest: FrozenRequest = {
          ...prepared.request,
          result: {
            text: sampleResult.text,
            blocks: completedBlocks,
            stop: sampleResult.stop,
          },
        };
        const succeeded = {
          ...succeededAttempt(sampleResult, pending.startedAt),
          responseRef: completedRequest.requestRef,
          ...(schedulingEnabled ? { schedulingAccepted: true as const } : {}),
        };

        await this.host.runWithCommitLock(async () => {
          this.host.commitChanges([
            { id: `request:${completedRequest.requestRef}`, value: completedRequest },
            { id: `attempt:${completedRequest.requestRef}:${attemptNumber}`, value: succeeded },
          ]);
        });
        schedulingTurn.accepted(completedRequest.requestRef, completedRequest);

        // ==================== BRANCH: Tool Calls vs CompletionGate ====================
        if (sampleResult.stop === 'tools') {
          if (!sampleResult.toolCalls || sampleResult.toolCalls.length === 0) {
            throw new ModelError('invalid-stream', false);
          }
          await this.executeToolBatch({
            turnId,
            requestId: currentRequestId,
            responseRef: completedRequest.requestRef,
            assistantModel: completedRequest.model,
            assistantText: sampleResult.text,
            assistantBlocks: completedBlocks,
            toolCalls: sampleResult.toolCalls,
            capabilities: prepared.capabilities,
            ...(completedRequest.toolFingerprints === undefined ? {} : { toolFingerprints: completedRequest.toolFingerprints }),
            schedulingTurn,
            schedulingEnabled,
            signal,
          });
          continue;
        }

        // Plain stop / length -> enter CompletionGate.
        const replyCandidate = {
          kind: 'reply' as const,
          model: completedRequest.model,
          text: sampleResult.text,
          blocks: completedBlocks,
          responseRef: completedRequest.requestRef,
        };
        this.pendingReplyCandidate = replyCandidate;
        const gateRes = await this.executeCompletionGate(
          turnId,
          currentRequestId,
          schedulingTurn,
          schedulingEnabled,
          replyCandidate,
          signal,
        );
        if (gateRes === 'finished') {
          this.pendingReplyCandidate = null;
          return;
        }
        if (gateRes === 'clear-candidate') {
          this.pendingReplyCandidate = null;
        }
      }
    } catch (error) {
      if (signal.aborted || this.pendingCancel !== null) {
        await this.finalizeCancelledTurn(turnId, currentRequestId);
        return;
      }
      const mapped = error instanceof ServiceError && error.code === 'deadline'
        ? new ServiceError('turn-duration-exceeded', 408)
        : error;
      await this.finalizeFailedTurn(turnId, currentRequestId, mapped);
    } finally {
      offHitlQuota();
      this.host.sessionSignal.removeEventListener('abort', onSessionAbort);
      this.host.backgroundTasks.stopTurn(cid, turnId);
    }
  }

  /** BoundaryCommit:
   *  1. Drain `stagedBackfills` + queued `inbox` into paired synthetic messages (NEVER `role: 'user'`)
   *  2. Apply staged `interrupt` / `steer` / `followUp` Directives
   *  3. Enforce Tier 3 `maxSessionTokens` -> `Paused(quota_paused)` */
  private async executeBoundaryCommit(
    turnId: string,
    currentRequestId: string,
  ): Promise<
    | { readonly kind: 'continue'; readonly requestId: string }
    | { readonly kind: 'paused' }
    | { readonly kind: 'cancelled' }
  > {
    const cid = this.host.conversationId;
    return await this.host.runWithCommitLock(async () => {
      if (this.pendingCancel !== null || this.turnAbort?.signal.aborted) {
        return { kind: 'cancelled' as const };
      }
      let conv = this.host.getConversation(cid)!;
      const changes: Change[] = [];
      let nextRequestId = currentRequestId;
      const initialMsgCount = conv.messageCount;
      let msgCursor = conv.messageCount;
      const stamp = now();

      // Step 1: Drain stagedBackfills + queued inbox into paired synthetic exchanges.
      const queuedInbox = loadQueuedInbox(this.host.records, cid);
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
      const interruptItem = this.pendingInterrupt;
      if (interruptItem !== null) {
        this.pendingInterrupt = null;
        nextRequestId = interruptItem.requestId;
        const settledInt = this.settleDurableDirectiveChange(interruptItem.requestId, 'included', stamp);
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
          this.host.commitChanges(changes);
          this.host.adoptConversation(pausedConv);
          return { kind: 'paused' as const };
        }
        conv = this.applyDirectiveToConv(conv, interruptItem, changes, msgCursor, stamp, turnId);
        msgCursor = conv.messageCount;
      }

      while (this.steerQueue.length > 0) {
        const steer = this.steerQueue.shift()!;
        nextRequestId = steer.requestId;
        const settledSteer = this.settleDurableDirectiveChange(steer.requestId, 'included', stamp);
        if (settledSteer !== null) changes.push(settledSteer);
        conv = this.applyDirectiveToConv(conv, steer, changes, msgCursor, stamp, turnId);
        msgCursor = conv.messageCount;
      }

      if (msgCursor > initialMsgCount) {
        if (this.acceptedContractOutput.hasOutput) {
          this.acceptedContractOutput = { hasOutput: false, value: undefined };
        }
        this.pendingReplyCandidate = null;
      } else if (interruptItem !== null && this.pendingReplyCandidate !== null && this.pendingReplyCandidate.alreadyCommitted !== true) {
        this.pendingReplyCandidate = null;
      }

      // Step 3: Tier 3 `maxSessionTokens` watermark check -> recoverable `Paused(quota_paused)`.
      const meta = this.host.getSessionMeta();
      const totalTokens = this.host.getSessionTotalTokens();
      if (isSessionTokenWatermarkReached(totalTokens, meta.maxSessionTokens)) {
        const pausedConv: ConversationRecord = {
          ...conv,
          lifecycle: 'paused',
          pauseReason: 'quota_paused',
          pauseNote: undefined,
          messageCount: msgCursor,
        };
        changes.push(conversationChange(pausedConv));
        this.host.commitChanges(changes);
        this.host.adoptConversation(pausedConv);
        return { kind: 'paused' as const };
      }

      if (changes.length > 0) {
        const finalConv: ConversationRecord = { ...conv, messageCount: msgCursor };
        // Ensure conversationChange is in batch if not already updated at end.
        const withoutConv = changes.filter(c => c.id !== `conversation:${cid}`);
        withoutConv.push(conversationChange(finalConv));
        this.host.commitChanges(withoutConv);
        this.host.adoptConversation(finalConv);
      }

      return { kind: 'continue' as const, requestId: nextRequestId };
    });
  }

  private applyDirectiveToConv(
    conv: ConversationRecord,
    item: PendingDirectiveItem,
    changes: Change[],
    msgCursor: number,
    stamp: string,
    turnId: string,
  ): ConversationRecord {
    let nextCursor = msgCursor;
    if (item.reduced.message !== undefined || item.reduced.messageParts !== undefined) {
      const userMsg: StoredMessage = {
        index: nextCursor,
        role: 'user',
        content: item.reduced.message ?? '',
        ...(item.reduced.messageParts === undefined ? {} : { parts: item.reduced.messageParts }),
        turnId,
        requestId: item.requestId,
        createdAt: stamp,
      };
      changes.push(messageChange(conv.conversationId, userMsg));
      nextCursor += 1;
    }
    if (item.nextMaxSessionTokens !== undefined) {
      const meta = this.host.getSessionMeta();
      const nextMeta: SessionMetaRecord = { ...meta, maxSessionTokens: item.nextMaxSessionTokens };
      changes.push(sessionMetaChange(nextMeta));
      this.host.adoptMeta(nextMeta);
    }
    return {
      ...conv,
      activeBinding: item.nextBinding,
      pauseReason: undefined,
      pauseNote: undefined,
      messageCount: nextCursor,
    };
  }

  private compactionOptions(signal?: AbortSignal): CompactionRunOptions {
    const cfg = this.activeProfile().context?.compaction;
    return {
      ...(cfg?.prompt === undefined ? {} : { prompt: cfg.prompt }),
      ...(cfg?.model === undefined ? {} : { model: cfg.model }),
      ...(cfg?.toolsMode === undefined ? {} : { toolsMode: cfg.toolsMode }),
      ...(signal === undefined ? {} : { signal }),
    };
  }

  /** Assemble context, run dual-watermark compaction logic (75% async / 95% blocking), and build FrozenRequest. */
  private async prepareFrozenRequest(
    conv: ConversationRecord,
    turnId: string,
    requestId: string,
    schedulingTurn: SchedulingTurn,
    schedulingEnabled: boolean,
    signal: AbortSignal,
  ): Promise<{ request: FrozenRequest; binding: ModelBinding; capabilities: AssembledCapabilities }> {
    const cid = conv.conversationId;
    const initialSurface = this.effectiveTurnSurface();
    const profile = this.activeProfile(initialSurface);
    const binding = initialSurface.modelCatalog.get(conv.activeBinding.model);
    if (binding === undefined) {
      throw new ServiceError('invalid-model', 400, { model: conv.activeBinding.model });
    }
    const maxOut = effectiveMaxOutputTokens(binding.entry, conv.activeBinding.maxOutputTokens, binding.provider);
    const bgRatio = profile.context?.compaction?.backgroundTriggerRatio ?? DEFAULT_BACKGROUND_TRIGGER_RATIO;
    const blockRatio = profile.context?.compaction?.blockingLimitRatio ?? DEFAULT_BLOCKING_LIMIT_RATIO;

    const buildCandidate = (): {
      capabilities: AssembledCapabilities;
      messages: ModelMessage[];
      budget: ContextBudgetSnapshot;
      activeView: CompactionViewRecord | null;
      layer7Notices: readonly Layer7Notice[];
      announcedToolPool: AnnouncedToolPool;
      toolFingerprints: Readonly<Record<string, string>>;
    } => {
      const latestConv = this.host.getConversation(cid)!;
      const surface = this.effectiveTurnSurface();
      const latestProfile = this.activeProfile(surface);
      const capabilities = this.assembleCapabilities(latestConv, surface);
      const activeView = this.host.getActiveCompactionView(cid);
      const rawMessages = loadConversationMessages(this.host.records, cid);
      const projected = projectEffectiveMessages(rawMessages, activeView);
      const logical = buildConversationMessages(projected);
      const messages: ModelMessage[] = [
        { role: 'system', content: capabilities.systemPrefix },
        ...logical,
      ];

      const layer7Notices: Layer7Notice[] = [];
      const taskBoardProj = latestProfile.taskBoard === undefined
        ? undefined
        : computeTaskBoardNotice({
            board: loadTaskBoard(this.host.records, cid),
            rawMessages,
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
        this.host.records,
        cid,
        this.host.firstCommitSeq,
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
      const budget = computeContextBudget({
        entry: binding.entry,
        maxOutputTokens: maxOut,
        headroomOverride: latestProfile.context?.headroomTokens,
        messages: budgetMessages,
        ...(tools.length === 0 ? {} : { tools }),
        ...(latestConv.activeBinding.effort === undefined ? {} : { effort: latestConv.activeBinding.effort }),
      });
      return {
        capabilities,
        messages,
        budget,
        activeView,
        layer7Notices,
        announcedToolPool,
        toolFingerprints,
      };
    };

    let candidate = buildCandidate();

    // Dual-watermark check (Layer 4):
    if (candidate.budget.ratio >= blockRatio || candidate.budget.remainingInputTokens < 0) {
      this.phaseValue = 'BlockingCompact';
      const sidebandPort = this.host.createSidebandPort(cid);
      const compactionAbort = new AbortController();
      const onTurnAbort = (): void => {
        if (!compactionAbort.signal.aborted) compactionAbort.abort(signal.reason);
      };
      if (signal.aborted) {
        onTurnAbort();
      } else {
        signal.addEventListener('abort', onTurnAbort, { once: true });
      }
      this.streamAbort = compactionAbort;
      try {
        await this.compaction.runBlocking(
          sidebandPort,
          () => {
            const check = buildCandidate();
            return check.budget.ratio >= blockRatio || check.budget.remainingInputTokens < 0;
          },
          this.compactionOptions(compactionAbort.signal),
        );
      } catch (error) {
        if (signal.aborted || this.pendingInterrupt !== null || this.pendingCancel !== null) {
          throw error;
        }
        // Graceful degradation: if compaction failed (bad JSON / transient model error) while the
        // foreground payload still fits within physical input headroom, continue foreground sampling!
      } finally {
        signal.removeEventListener('abort', onTurnAbort);
        if (this.streamAbort === compactionAbort) this.streamAbort = null;
      }
      candidate = buildCandidate();
      if (candidate.budget.remainingInputTokens < 0) {
        throw new ServiceError('context-budget', 413, {
          estimatedInputTokens: candidate.budget.estimatedInputTokens,
          availableInputBudget: candidate.budget.availableInputBudget,
        });
      }
    } else if (candidate.budget.ratio >= bgRatio) {
      // Soft watermark: fire-and-forget background compaction (single-flight, fault-isolated).
      const sidebandPort = this.host.createSidebandPort(cid);
      this.compaction.triggerBackground(sidebandPort, this.compactionOptions(this.host.sessionSignal));
    }

    const latestConv = this.host.getConversation(cid)!;
    const tools = modelTools(candidate.capabilities.tools);
    const activeScheduling = schedulingEnabled && tools.length > 0;
    const scheduling = activeScheduling ? schedulingTurn.freeze(this.host.records, candidate.messages) : undefined;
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
      maxOutputTokens: maxOut,
      ...(latestConv.activeBinding.effort === undefined ? {} : { effort: latestConv.activeBinding.effort }),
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
      attachSchedulingHistory(request, this.host.records);
    }

    return { request, binding, capabilities: candidate.capabilities };
  }

  /** BatchAdmit -> Coalescing / SuspendedWait -> PairReceipts across all 5 scheduling lanes. */
  private async executeToolBatch(params: {
    readonly turnId: string;
    readonly requestId: string;
    readonly responseRef: string;
    readonly assistantModel: string;
    readonly assistantText: string;
    readonly assistantBlocks: ContentBlock[];
    readonly toolCalls: readonly { id: string; name: string; arguments: string }[];
    readonly capabilities: AssembledCapabilities;
    readonly toolFingerprints?: Readonly<Record<string, string>>;
    readonly schedulingTurn: SchedulingTurn;
    readonly schedulingEnabled: boolean;
    readonly signal: AbortSignal;
  }): Promise<void> {
    const {
      turnId,
      requestId,
      responseRef,
      assistantModel,
      assistantText,
      assistantBlocks,
      toolCalls,
      capabilities,
      toolFingerprints,
      schedulingTurn,
      schedulingEnabled,
      signal,
    } = params;
    const cid = this.host.conversationId;
    const batchProfile = this.activeProfile();

    this.phaseValue = 'BatchAdmit';
    const batchAbort = new AbortController();
    this.batchToolsAbort = batchAbort;
    const effectiveBatchSignal = AbortSignal.any([signal, batchAbort.signal]);
    try {
      // Tier 1 tool call budget check before admitting batch (avoids leaving unpaired assistant tool calls).
      this.quotaTracker.recordToolCalls(toolCalls.length, batchProfile.limits);

    // Allocate callRefs, offload >64 KiB arguments to `.artifacts/` (or replace >1 MiB oversized args with safe placeholder
    // so the assistant+calls Journal batch NEVER breaches the 1 MiB record limit!).
    const batchEntries: {
      callRef: string;
      callId: string;
      name: string;
      rawArguments: string;
      persistedRawArguments: string;
      isOversized: boolean;
      def: ToolDefinition | undefined;
      expectedFingerprint?: string;
    }[] = toolCalls.map(tc => {
      const isOversized = oversizedRaw(tc.arguments);
      const persistedRawArguments = isOversized
        ? JSON.stringify({ _oversizedBytes: Buffer.byteLength(tc.arguments, 'utf8') })
        : referenceArguments(tc.arguments, this.host.artifactsDir);
      const expectedFingerprint = toolFingerprints?.[tc.name];
      return {
        callRef: newCallRef(),
        callId: tc.id,
        name: tc.name,
        rawArguments: tc.arguments,
        persistedRawArguments,
        isOversized,
        def: capabilities.tools.get(tc.name),
        ...(expectedFingerprint === undefined ? {} : { expectedFingerprint }),
      };
    });

    const storedCalls: StoredToolCallEntry[] = batchEntries.map(e => ({
      callRef: e.callRef,
      id: e.callId,
      name: e.name,
      arguments: e.persistedRawArguments,
    }));

    await this.host.runWithCommitLock(async () => {
      const conv = this.host.getConversation(cid)!;
      const assistantMsg: StoredMessage = {
        index: conv.messageCount,
        role: 'assistant',
        content: assistantText,
        model: assistantModel,
        blocks: assistantBlocks,
        responseRef,
        toolCalls: storedCalls,
        turnId,
        requestId,
        createdAt: now(),
      };
      const changes: Change[] = [
        messageChange(cid, assistantMsg),
        conversationChange({ ...conv, messageCount: conv.messageCount + 1 }),
      ];
      for (const entry of batchEntries) {
        const record: CallRecord = {
          callRef: entry.callRef,
          conversationId: cid,
          name: entry.name,
          rawArguments: entry.persistedRawArguments,
          prepared: null,
          status: 'running',
          dispatchStarted: false,
          ...(entry.expectedFingerprint === undefined ? {} : { toolFingerprint: entry.expectedFingerprint }),
          turnId,
          requestId,
          ...(schedulingEnabled
            ? {
                schedule: {
                  batchRef: responseRef,
                  callId: entry.callId,
                },
              }
            : {}),
        };
        changes.push(callChange(record));
      }
      this.host.commitChanges(changes);
      this.host.adoptConversation({ ...conv, messageCount: conv.messageCount + 1 });
    });

    // Track in-batch terminal results & promises for non-scheduling wait.
    const batchTerminal = new Map<string, { content: string; isError: boolean; parts?: readonly StoredMessagePart[] }>();
    const nonAckRefs = new Set<string>();
    const allCallPromises: Promise<void>[] = [];
    const scheduledBatch: ScheduledCall[] = [];
    const serialSet = new Set(capabilities.serialTools);

    const commitCallTerminal = async (
      entry: typeof batchEntries[number],
      update: {
        status: CallRecord['status'];
        content: string;
        isError: boolean;
        parts?: readonly StoredMessagePart[];
        prepared?: unknown;
        evidence?: CallRecord['evidence'];
        continuation?: CallRecord['continuation'];
        error?: CallRecord['error'];
        discovery?: CallRecord['discovery'];
        skillHits?: CallRecord['skillHits'];
        producerCallRef?: string;
        recallRequestRef?: string;
        interactionId?: string;
        dispatchStarted?: boolean;
      },
    ): Promise<void> => {
      await this.host.runWithCommitLock(async () => {
        const existingRaw = this.host.records.get(`call:${entry.callRef}`);
        const existing = isJsonObject(existingRaw) ? parseCall(entry.callRef, existingRaw) : undefined;
        const order = schedulingEnabled ? nextScheduleTerminalOrder(this.host.records, turnId) : undefined;
        const fp = existing?.toolFingerprint ?? entry.expectedFingerprint;
        const nextRecord: CallRecord = {
          callRef: entry.callRef,
          conversationId: cid,
          name: entry.name,
          rawArguments: entry.persistedRawArguments,
          prepared: update.prepared !== undefined
            ? referencePrepared(update.prepared, this.host.artifactsDir)
            : (existing?.prepared ?? null),
          status: update.status,
          dispatchStarted: update.dispatchStarted !== undefined ? update.dispatchStarted : existing?.dispatchStarted,
          ...(fp === undefined ? {} : { toolFingerprint: fp }),
          turnId,
          requestId,
          ...(update.evidence === undefined ? {} : { evidence: update.evidence }),
          ...(update.continuation === undefined ? {} : { continuation: update.continuation }),
          ...(update.error === undefined ? {} : { error: update.error }),
          ...(update.discovery === undefined ? {} : { discovery: update.discovery }),
          ...(update.skillHits === undefined ? {} : { skillHits: update.skillHits }),
          ...(update.producerCallRef === undefined ? {} : { producerCallRef: update.producerCallRef }),
          ...(update.recallRequestRef === undefined ? {} : { recallRequestRef: update.recallRequestRef }),
          ...(update.interactionId === undefined
            ? (existing?.interactionId === undefined ? {} : { interactionId: existing.interactionId })
            : { interactionId: update.interactionId }),
          receiptContent: update.content,
          ...(update.parts === undefined ? {} : { receiptParts: update.parts }),
          receiptIsError: update.isError,
          ...(schedulingEnabled
            ? {
                schedule: {
                  ...(existing?.schedule ?? { batchRef: responseRef, callId: entry.callId }),
                  content: update.content,
                  ...(order === undefined ? {} : { terminalOrder: order }),
                },
              }
            : {}),
        };
        this.host.commitChanges([callChange(nextRecord)]);
      });
      batchTerminal.set(entry.callRef, {
        content: update.content,
        isError: update.isError,
        ...(update.parts === undefined ? {} : { parts: update.parts }),
      });
      this.activeToolCallRefs.delete(entry.callRef);
      schedulingTurn.notify();
    };

    const failCallImmediately = (entry: typeof batchEntries[number], code: string, message: string): void => {
      const content = errorContent(code, message);
      const p = commitCallTerminal(entry, {
        status: 'failed',
        content,
        isError: true,
        error: { code, message },
        dispatchStarted: false,
      });
      allCallPromises.push(p);
    };

    // P1-R4-1: Every queued ScheduledCall (domain AND non-domain) MUST settle its CallRecord as
    // `not-executed` and resolve its batch promise if cancelled before `start()` runs.
    const makeCancelQueued = (
      entry: typeof batchEntries[number],
      prepared: unknown,
      resolve: () => void,
      cleanup?: () => void,
    ): (() => void) => () => {
      cleanup?.();
      void runDetachedFromCommitLock(() =>
        commitCallTerminal(entry, {
          status: 'not-executed',
          content: errorContent('cancelled', 'Queued tool call was cancelled.'),
          isError: true,
          error: { code: 'cancelled' },
          prepared,
          dispatchStarted: false,
        }),
      ).finally(() => {
        nonAckRefs.delete(entry.callRef);
        resolve();
      });
    };

    // Check Lane 5 (`submit_turn_output`) batch exclusivity rule.
    const hasSubmitOutput = batchEntries.some(e => e.name === SUBMIT_TURN_OUTPUT_NAME);
    if (hasSubmitOutput && batchEntries.length > 1) {
      for (const entry of batchEntries) {
        if (entry.name === SUBMIT_TURN_OUTPUT_NAME) {
          failCallImmediately(
            entry,
            'invalid-tool-batch',
            'submit_turn_output must be called alone in its own tool batch without sibling tool calls.',
          );
        } else {
          failCallImmediately(
            entry,
            'invalid-tool-batch',
            'Cannot mix sibling tool calls with submit_turn_output in the same batch.',
          );
        }
      }
      await Promise.all(allCallPromises);
      await this.commitBatchReceipts(cid, turnId, requestId, batchEntries, batchTerminal, schedulingEnabled);
      return;
    }

    // Build ScheduledCall entries for every call in the batch, performing synchronous BatchAdmit checks!
    for (const entry of batchEntries) {
      if (entry.isOversized) {
        failCallImmediately(entry, 'tool-arguments-too-large', 'Tool arguments exceed the 1 MiB byte bound.');
        continue;
      }
      if (entry.def === undefined) {
        failCallImmediately(entry, 'unknown-tool', `Tool "${entry.name}" is not available on this conversation.`);
        continue;
      }

      const def = entry.def;

      // Lane 5: ExclusiveTerminal (`submit_turn_output`)
      if (def.system === 'submit-output') {
        nonAckRefs.add(entry.callRef);
        const { promise, resolve } = Promise.withResolvers<void>();
        allCallPromises.push(promise);
        scheduledBatch.push({
          callRef: entry.callRef,
          mode: 'serial',
          start: async (_queueId, callSignal) => {
            try {
              const policy = batchProfile.completion;
              if (policy.mode !== 'strict' && policy.mode !== 'collaborative') {
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent('invalid-tool', 'submit_turn_output is not enabled on this profile.'),
                  isError: true,
                  error: { code: 'invalid-tool' },
                });
                return;
              }
              const conv = this.host.getConversation(cid)!;
              const validationMeta = this.frozenConversationMetadata(conv);
              const evaluation = await evaluateTurnOutput({
                policy,
                rawArguments: entry.rawArguments,
                ctx: {
                  sessionId: this.host.sessionId,
                  conversationId: cid,
                  parentConversationId: conv.parentId,
                  depth: conv.depth,
                  profileKey: conv.profileKey,
                  turnId,
                  callRef: entry.callRef,
                  ...(validationMeta === undefined ? {} : { conversationMetadata: validationMeta }),
                },
                parentSignal: callSignal,
                timeoutMs: batchProfile.limits.toolExecutionTimeoutMs,
              });
              if (evaluation.accepted) {
                this.acceptedContractOutput = { hasOutput: true, value: evaluation.output };
                await commitCallTerminal(entry, {
                  status: 'succeeded',
                  content: evaluation.receiptContent,
                  isError: false,
                  evidence: { value: evaluation.output },
                  dispatchStarted: true,
                });
              } else {
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: evaluation.receiptContent,
                  isError: true,
                  error: { code: evaluation.code, message: evaluation.feedback },
                  dispatchStarted: true,
                });
              }
            } finally {
              resolve();
            }
          },
          cancelQueued: makeCancelQueued(entry, undefined, resolve),
        });
        continue;
      }

      // Parse raw JSON arguments first.
      let rawParsed: unknown;
      try {
        rawParsed = JSON.parse(entry.rawArguments);
      } catch {
        failCallImmediately(entry, 'invalid-arguments', 'Tool arguments must be valid JSON.');
        continue;
      }

      // Lane 2 (`SuspendWait`): `ask_user`
      if (def.system === 'ask-user' || entry.name === ASK_USER_TOOL_NAME) {
        const conv = this.host.getConversation(cid)!;
        if (conv.activeBinding.allowAskUser !== true) {
          failCallImmediately(entry, 'ask-user-not-allowed', 'ask_user is disabled on this conversation.');
          continue;
        }
        let askArgs;
        try {
          askArgs = parseAskUserArguments(rawParsed);
        } catch {
          failCallImmediately(entry, 'invalid-arguments', 'Invalid ask_user arguments.');
          continue;
        }
        nonAckRefs.add(entry.callRef);
        const { promise, resolve } = Promise.withResolvers<void>();
        allCallPromises.push(promise);
        scheduledBatch.push({
          callRef: entry.callRef,
          mode: 'suspend',
          start: async (_queueId, callSignal) => {
            const releaseWait = schedulingTurn.beginWait();
            const exitSuspend = this.enterSuspendPhase();
            const exitHitl = this.quotaTracker.enterHitlWait();
            try {
              const cfg = batchProfile.humanInteraction;
              const timeoutMs = askArgs.timeoutMs ?? cfg?.askTimeoutMs ?? DEFAULT_ASK_TIMEOUT_MS;
              const timeoutBehavior = cfg?.onAskTimeout ?? 'return_timeout_notice';
              // Single atomic journal batch commits BOTH `call:<ref>` (with `interactionId`) AND `interaction:<id>` BEFORE broadcasting!
              const { record: interaction, settled } = await this.host.interactions.createPending({
                conversationId: cid,
                turnId,
                callRef: entry.callRef,
                kind: 'ask_user',
                payload: {
                  question: askArgs.question,
                  ...(askArgs.options === undefined ? {} : { options: askArgs.options }),
                  ...(askArgs.multiSelect === undefined ? {} : { multiSelect: askArgs.multiSelect }),
                  ...(askArgs.responseSchema === undefined ? {} : { responseSchema: askArgs.responseSchema }),
                },
                timeoutMs,
                timeoutBehavior,
                buildExtraChanges: interactionId => [
                  callChange({
                    callRef: entry.callRef,
                    conversationId: cid,
                    name: entry.name,
                    rawArguments: entry.persistedRawArguments,
                    prepared: referencePrepared(askArgs, this.host.artifactsDir),
                    status: 'running',
                    dispatchStarted: true,
                    interactionId,
                    turnId,
                    requestId,
                    ...(schedulingEnabled ? { schedule: { batchRef: responseRef, callId: entry.callId } } : {}),
                  }),
                ],
              });

              const outcome = await raceWithAbort(settled, AbortSignal.any([callSignal, batchAbort.signal]));
              if (outcome === 'aborted' || outcome.status === 'cancelled') {
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent('cancelled', 'ask_user interaction was cancelled.'),
                  isError: true,
                  error: { code: 'cancelled' },
                  interactionId: interaction.interactionId,
                  prepared: askArgs,
                  dispatchStarted: true,
                });
                return;
              }
              if (outcome.status === 'expired') {
                const receipt = timeoutBehavior === 'fail_tool'
                  ? askUserFailTimeoutReceipt()
                  : askUserTimeoutReceipt();
                await commitCallTerminal(entry, {
                  status: receipt.isError ? 'failed' : 'succeeded',
                  content: receipt.content,
                  isError: receipt.isError,
                  ...(receipt.isError ? { error: { code: 'ask-user-timed-out' } } : { evidence: { value: JSON.parse(receipt.content) } }),
                  interactionId: interaction.interactionId,
                  prepared: askArgs,
                  dispatchStarted: true,
                });
                return;
              }
              const resolution = outcome.resolution ?? {};
              const resultPayload = {
                status: 'answered',
                interactionId: interaction.interactionId,
                ...resolution,
              };
              await commitCallTerminal(entry, {
                status: 'succeeded',
                content: JSON.stringify(resultPayload),
                isError: false,
                evidence: { value: resultPayload },
                interactionId: interaction.interactionId,
                prepared: askArgs,
                dispatchStarted: true,
              });
            } finally {
              exitHitl();
              exitSuspend();
              releaseWait?.();
              resolve();
            }
          },
          cancelQueued: makeCancelQueued(entry, askArgs, resolve),
        });
        continue;
      }

      // Built-in Conversation Collaboration tools (`spawn` / `observe` / `ask` / `send` / `cancel`)
      if (def.system === 'conversation') {
        if (entry.name === 'conversation_observe') {
          let obsArgs;
          try {
            obsArgs = parseObserveArguments(rawParsed);
          } catch {
            failCallImmediately(entry, 'invalid-arguments', 'Invalid conversation_observe arguments.');
            continue;
          }
          if (!obsArgs.wait) {
            // Lane 1: ImmediateControl snapshot
            nonAckRefs.add(entry.callRef);
            const { promise, resolve } = Promise.withResolvers<void>();
            allCallPromises.push(promise);
            scheduledBatch.push({
              callRef: entry.callRef,
              mode: 'control',
              start: async (_q, callSignal) => {
                try {
                  const res = await runConversationObserve(obsArgs, {
                    callerId: cid,
                    signal: callSignal,
                    waitGraph: this.host.waitGraph,
                    resolveTargetIds: req => this.host.resolveObserveTargets(cid, req),
                    snapshotItem: id => this.host.snapshotObserveItem(cid, id),
                    hasQueuedInbox: id => hasActiveWakeableInbox(this.host.records, id),
                    hasExternalBoundary: () => this.hasExternalBoundary(),
                    onExternalBoundary: wake => this.onBoundary(wake),
                  });
                  await commitCallTerminal(entry, {
                    status: 'succeeded',
                    content: JSON.stringify(res),
                    isError: false,
                    evidence: { value: res },
                    prepared: obsArgs,
                    dispatchStarted: true,
                  });
                } catch (err) {
                  const code = err instanceof ServiceError ? err.code : 'tool-error';
                  const msg = err instanceof Error ? err.message : 'conversation_observe failed';
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: errorContent(code, msg),
                    isError: true,
                    error: { code, message: msg },
                    prepared: obsArgs,
                    dispatchStarted: true,
                  });
                } finally {
                  resolve();
                }
              },
              cancelQueued: makeCancelQueued(entry, obsArgs, resolve),
            });
            continue;
          }

          // Lane 2 (`SuspendWait`): `conversation_observe({ wait: true })`
          // Synchronous WaitGraph cycle check at `BatchAdmit`!
          let targetIds: string[];
          try {
            targetIds = this.host.resolveObserveTargets(cid, obsArgs.conversationIds);
            for (const tid of targetIds) {
              if (this.host.snapshotObserveItem(cid, tid) === undefined) {
                throw new ServiceError('conversation-not-found', 404, { conversationId: tid });
              }
            }
          } catch (err) {
            const code = err instanceof ServiceError ? err.code : 'conversation-not-found';
            failCallImmediately(entry, code, `Unknown target conversation for observe.`);
            continue;
          }

          let preAcquiredRelease: (() => void) | undefined;
          try {
            if (targetIds.length > 0) {
              preAcquiredRelease = this.host.waitGraph.tryAcquireWaitEdge(cid, targetIds);
            }
          } catch (err) {
            const code = err instanceof ServiceError ? err.code : 'deadlock-detected';
            failCallImmediately(entry, code, 'Cyclic cross-conversation wait detected (deadlock-detected).');
            continue;
          }

          nonAckRefs.add(entry.callRef);
          const { promise, resolve } = Promise.withResolvers<void>();
          allCallPromises.push(promise);
          scheduledBatch.push({
            callRef: entry.callRef,
            mode: 'suspend',
            start: async (_q, callSignal) => {
              const releaseWait = schedulingTurn.beginWait();
              const exitSuspend = this.enterSuspendPhase();
              try {
                const res = await runConversationObserve(
                  obsArgs,
                  {
                    callerId: cid,
                    signal: callSignal,
                    waitGraph: this.host.waitGraph,
                    resolveTargetIds: () => targetIds,
                    snapshotItem: id => this.host.snapshotObserveItem(cid, id),
                    hasQueuedInbox: id => hasActiveWakeableInbox(this.host.records, id),
                    hasExternalBoundary: () => this.hasInterruptiveBoundary(),
                    onExternalBoundary: wake => this.onBoundary(wake),
                  },
                  preAcquiredRelease,
                );
                await commitCallTerminal(entry, {
                  status: 'succeeded',
                  content: JSON.stringify(res),
                  isError: false,
                  evidence: { value: res },
                  prepared: obsArgs,
                  dispatchStarted: true,
                });
              } catch (err) {
                preAcquiredRelease?.();
                const code = err instanceof ServiceError ? err.code : 'tool-error';
                const msg = err instanceof Error ? err.message : 'conversation_observe failed';
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent(code, msg),
                  isError: true,
                  error: { code, message: msg },
                  prepared: obsArgs,
                  dispatchStarted: true,
                });
              } finally {
                exitSuspend();
                releaseWait?.();
                resolve();
              }
            },
            cancelQueued: makeCancelQueued(entry, obsArgs, resolve, () => {
              preAcquiredRelease?.();
            }),
          });
          continue;
        }

        // `conversation_spawn`, `conversation_send`, `conversation_cancel` -> Lane 1 (`control`)
        // `conversation_ask` -> Lane 3 (`parallel`, async sideband call, registered in DependencyWaitGraph!)
        const isAsk = entry.name === 'conversation_ask';
        let preAcquiredAskEdge: (() => void) | undefined;
        let parsedAskArgs: ReturnType<typeof parseAskArguments> | undefined;
        if (isAsk) {
          try {
            parsedAskArgs = parseAskArguments(rawParsed);
          } catch {
            failCallImmediately(entry, 'invalid-arguments', 'Invalid conversation_ask arguments.');
            continue;
          }
          if (parsedAskArgs.targetId === cid) {
            failCallImmediately(entry, 'self-target-forbidden', 'A conversation cannot ask itself.');
            continue;
          }
          try {
            preAcquiredAskEdge = this.host.waitGraph.tryAcquireWaitEdge(cid, [parsedAskArgs.targetId]);
          } catch (err) {
            const code = err instanceof ServiceError ? err.code : 'deadlock-detected';
            failCallImmediately(entry, code, 'Cyclic cross-conversation ask/wait detected (deadlock-detected).');
            continue;
          }
        }
        if (!isAsk) nonAckRefs.add(entry.callRef);
        const { promise, resolve } = Promise.withResolvers<void>();
        allCallPromises.push(promise);
        scheduledBatch.push({
          callRef: entry.callRef,
          mode: isAsk ? 'parallel' : 'control',
          start: async (_q, callSignal) => {
            try {
              let value: Record<string, unknown>;
              if (entry.name === 'conversation_spawn') {
                const parsed = parseSpawnArguments(rawParsed);
                value = await runConversationSpawn(parsed, {
                  callerId: cid,
                  turnId,
                  callRef: entry.callRef,
                  spawnChild: args =>
                    this.host.spawnChild(
                      cid,
                      turnId,
                      entry.callRef,
                      args,
                      AbortSignal.any([callSignal, batchAbort.signal]),
                    ),
                });
              } else if (entry.name === 'conversation_send') {
                const parsed = parseSendArguments(rawParsed);
                // Strictly serialize inbox persistence & auto-wake inside commitMutex!
                value = await this.host.runWithCommitLock(async () =>
                  runConversationSend(parsed, {
                    callerId: cid,
                    callRef: entry.callRef,
                    records: this.host.records,
                    getConversation: id => this.host.getConversation(id),
                    commitChanges: ch => this.host.commitChanges(ch),
                    wakeTarget: (targetId, mode) => this.host.wakePeer(targetId, mode),
                  }),
                );
              } else if (entry.name === 'conversation_cancel') {
                const parsed = parseCancelArguments(rawParsed);
                value = await runConversationCancel(parsed, {
                  callerId: cid,
                  isDescendant: (anc, tgt) => this.host.isDescendant(anc, tgt),
                  hasConversation: id => this.host.getConversation(id) !== undefined,
                  cancelSubtree: targetId => this.host.cancelSubtree(targetId),
                });
              } else {
                this.activeToolCallRefs.add(entry.callRef);
                value = await runConversationAsk(parsedAskArgs!, {
                  callerId: cid,
                  signal: AbortSignal.any([callSignal, batchAbort.signal]),
                  getConversation: id => this.host.getConversation(id),
                  runSideband: (targetId, spec) => this.host.runPeerSideband(targetId, spec),
                });
              }
              await commitCallTerminal(entry, {
                status: 'succeeded',
                content: JSON.stringify(value),
                isError: false,
                evidence: { value },
                prepared: rawParsed,
                dispatchStarted: true,
              });
            } catch (err) {
              const code = err instanceof ServiceError ? err.code : 'tool-error';
              const msg = err instanceof Error ? err.message : `${entry.name} failed`;
              await commitCallTerminal(entry, {
                status: 'failed',
                content: errorContent(code, msg),
                isError: true,
                error: { code, message: msg },
                prepared: rawParsed,
                dispatchStarted: true,
              });
            } finally {
              preAcquiredAskEdge?.();
              resolve();
            }
          },
          cancelQueued: makeCancelQueued(entry, rawParsed, resolve, () => {
            preAcquiredAskEdge?.();
          }),
        });
        continue;
      }

      // Built-in `search_tools`, `search_skills`, `load_skill` (Lane 1 control),
      // `read_artifact`, `recall_context` (Lane 4 serial per spec!),
      // `background_task` (wait -> Lane 2 suspend; other actions -> Lane 1 control).
      if (def.system !== undefined) {
        const isBackgroundWait = def.system === 'background-task' && isJsonObject(rawParsed) && rawParsed.action === 'wait';
        const isSerialBuiltin = def.system === 'read-artifact' || def.system === 'recall';
        nonAckRefs.add(entry.callRef);
        const { promise, resolve } = Promise.withResolvers<void>();
        allCallPromises.push(promise);
        scheduledBatch.push({
          callRef: entry.callRef,
          mode: isBackgroundWait ? 'suspend' : isSerialBuiltin ? 'serial' : 'control',
          start: async (_q, callSignal) => {
            const releaseWait = isBackgroundWait ? schedulingTurn.beginWait() : undefined;
            const exitSuspend = isBackgroundWait ? this.enterSuspendPhase() : undefined;
            try {
              const outcome = await this.executeBuiltinTool(def.system!, entry, rawParsed, capabilities, turnId, requestId, callSignal);
              await commitCallTerminal(entry, {
                status: 'succeeded',
                content: outcome.content,
                isError: false,
                evidence: outcome.evidence,
                discovery: outcome.discovery,
                skillHits: outcome.skillHits,
                producerCallRef: outcome.producerCallRef,
                recallRequestRef: outcome.recallRequestRef,
                prepared: rawParsed,
                dispatchStarted: true,
              });
            } catch (err) {
              const code = err instanceof ServiceError ? err.code : 'tool-error';
              const msg = err instanceof Error ? err.message : `${entry.name} failed`;
              await commitCallTerminal(entry, {
                status: 'failed',
                content: errorContent(code, msg),
                isError: true,
                error: { code, message: msg },
                prepared: rawParsed,
                dispatchStarted: true,
              });
            } finally {
              exitSuspend?.();
              releaseWait?.();
              resolve();
            }
          },
          cancelQueued: makeCancelQueued(entry, rawParsed, resolve),
        });
        continue;
      }

      // Domain tools (Lane 3 ConcurrentPool or Lane 4 ExclusiveSerial)
      const violation = argumentViolation(def.parameters as Schema, rawParsed, 'arguments', '$');
      if (violation !== null) {
        failCallImmediately(entry, 'invalid-arguments', `${violation.field}: ${violation.message}`);
        continue;
      }

      const mode: ScheduledCall['mode'] = serialSet.has(def.name) ? 'serial' : 'parallel';
      const effectiveApprovalPolicy = def.approvalPolicy ?? batchProfile.humanInteraction?.approvalPolicy;
      if (effectiveApprovalPolicy !== undefined && effectiveApprovalPolicy !== 'never') {
        // Hold out of premature queued ACK while approval policy is evaluated / awaiting human reply!
        nonAckRefs.add(entry.callRef);
      }
      const { promise, resolve } = Promise.withResolvers<void>();
      allCallPromises.push(promise);

      const runDomainBody = async (
        callSignal: AbortSignal,
        preparedArgs: unknown,
        persistedPrepared: unknown,
        releasePendingLease?: () => void,
      ): Promise<void> => {
        // P1-R3-2: Never dispatch or mark `dispatchStarted: true` if already cancelled before start!
        if (callSignal.aborted) {
          releasePendingLease?.();
          await commitCallTerminal(entry, {
            status: 'not-executed',
            content: errorContent('cancelled', 'Tool call cancelled before execution started.'),
            isError: true,
            error: { code: 'cancelled' },
            prepared: preparedArgs,
            dispatchStarted: false,
          });
          return;
        }

        // Point 2 atomic pre-dispatch re-check + lease acquisition INSIDE commitMutex right before writing `dispatchStarted: true`!
        let liveDef: ToolDefinition | undefined;
        let conv: ConversationRecord | undefined;
        const execLeaseBox: { release: (() => void) | null } = { release: null };
        let blockedResult: { code: 'tool-disabled' | 'tool-changed' | 'cancelled'; message: string } | null = null;

        await this.host.runWithCommitLock(async () => {
          if (callSignal.aborted) {
            blockedResult = { code: 'cancelled', message: 'Tool call cancelled before execution started.' };
          } else {
            conv = this.host.getConversation(cid);
            if (conv === undefined) {
              blockedResult = { code: 'tool-disabled', message: `Conversation "${cid}" no longer exists.` };
            } else {
              const checked = this.recheckDomainToolBeforeDispatch(conv, entry.name, entry.expectedFingerprint);
              if (!checked.ok) {
                blockedResult = { code: checked.code, message: checked.message };
              } else {
                liveDef = checked.def;
                execLeaseBox.release = this.host.acquireToolLease(liveDef);
              }
            }
          }

          const existingRaw = this.host.records.get(`call:${entry.callRef}`);
          const existing = isJsonObject(existingRaw) ? parseCall(entry.callRef, existingRaw) : undefined;
          const fp = existing?.toolFingerprint ?? entry.expectedFingerprint;

          if (blockedResult !== null) {
            const content = errorContent(blockedResult.code, blockedResult.message);
            const order = schedulingEnabled ? nextScheduleTerminalOrder(this.host.records, turnId) : undefined;
            const blockedRecord: CallRecord = {
              ...(existing ?? {
                callRef: entry.callRef,
                conversationId: cid,
                name: entry.name,
                rawArguments: entry.persistedRawArguments,
                prepared: persistedPrepared,
                status: 'running' as const,
                turnId,
                requestId,
              }),
              prepared: persistedPrepared,
              status: 'not-executed',
              dispatchStarted: false,
              ...(fp === undefined ? {} : { toolFingerprint: fp }),
              error: { code: blockedResult.code, message: blockedResult.message },
              receiptContent: content,
              receiptIsError: true,
              ...(schedulingEnabled
                ? {
                    schedule: {
                      ...(existing?.schedule ?? { batchRef: responseRef, callId: entry.callId }),
                      content,
                      ...(order === undefined ? {} : { terminalOrder: order }),
                    },
                  }
                : {}),
            };
            this.host.commitChanges([callChange(blockedRecord)]);
            batchTerminal.set(entry.callRef, { content, isError: true });
            return;
          }

          const started: CallRecord = {
            ...(existing ?? {
              callRef: entry.callRef,
              conversationId: cid,
              name: entry.name,
              rawArguments: entry.persistedRawArguments,
              prepared: persistedPrepared,
              status: 'running' as const,
              turnId,
              requestId,
            }),
            prepared: persistedPrepared,
            dispatchStarted: true,
            ...(fp === undefined ? {} : { toolFingerprint: fp }),
          };
          this.host.commitChanges([callChange(started)]);
        });

        releasePendingLease?.();

        if (blockedResult !== null || liveDef === undefined || conv === undefined) {
          this.activeToolCallRefs.delete(entry.callRef);
          schedulingTurn.notify();
          return;
        }

        const execDef = liveDef;
        const execConv = conv;
        this.activeToolCallRefs.add(entry.callRef);

        // Background-eligible domain tool vs standard domain tool with Tier 2 watchdog.
        const convMeta = this.frozenConversationMetadata(execConv);
        if (execDef.background !== undefined) {
          const fgMs = execDef.background.foregroundTimeoutMs ?? DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS;
          const lifeMs = execDef.background.maxLifetimeMs ?? DEFAULT_TOOL_MAX_LIFETIME_MS;
          const startedBg = this.host.backgroundTasks.start(
            {
              taskId: entry.callRef,
              branchId: execConv.activeBranchId,
              conversationKey: cid,
              turnId,
              requestId,
              toolName: execDef.name,
              allowDetach: execDef.background.allowDetach === true && batchProfile.background?.allowDetach !== false,
            },
            {
              foregroundTimeoutMs: fgMs,
              maxLifetimeMs: lifeMs,
              toModel: execDef.toModel,
              ...(execDef.background.kind === undefined ? {} : { kind: execDef.background.kind }),
            },
            callSignal,
            bgCtx => {
              const ctx: ToolContext = {
                sessionId: this.host.sessionId,
                conversationId: cid,
                parentConversationId: execConv.parentId,
                depth: execConv.depth,
                profileKey: execConv.profileKey,
                turnId,
                callId: entry.callId,
                callRef: entry.callRef,
                name: execDef.name,
                signal: bgCtx.signal,
                ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
                expiresAt: bgCtx.expiresAt,
                reportProgress: this.makeProgressReporter(turnId, entry.callRef, execDef.name, bgCtx.reportProgress),
                ...(bgCtx.ready === undefined ? {} : { ready: bgCtx.ready }),
              };
              return execDef.execute(clone(preparedArgs), ctx);
            },
          );
          if (startedBg === null) {
            execLeaseBox.release?.();
            await commitCallTerminal(entry, {
              status: 'failed',
              content: errorContent('background-capacity', 'Background task capacity reached.'),
              isError: true,
              error: { code: 'background-capacity' },
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          const releaseBgLease = execLeaseBox.release;
          void startedBg.exited.finally(() => {
            releaseBgLease?.();
          });
          const fg = await startedBg.foreground;
          if (fg.kind === 'finished') {
            if ('failure' in fg.outcome) {
              const err = fg.outcome.failure;
              const code = err instanceof ServiceError ? err.code : 'tool-error';
              const msg = err instanceof Error ? err.message : 'Tool execution failed';
              await commitCallTerminal(entry, {
                status: 'failed',
                content: errorContent(code, msg),
                isError: true,
                error: { code, message: msg },
                prepared: preparedArgs,
                dispatchStarted: true,
              });
            } else {
              const evidence = storeEvidence(fg.outcome.value, this.host.artifactsDir);
              const projected = projectedToolReceipt(execDef, evidence, fg.outcome.value, this.host.artifactsDir, {
                callRef: entry.callRef,
                sessionId: () => this.host.sessionId,
              });
              await commitCallTerminal(entry, {
                status: 'succeeded',
                content: projected.content,
                isError: false,
                parts: projected.parts,
                evidence,
                continuation: projected.continuation,
                prepared: preparedArgs,
                dispatchStarted: true,
              });
            }
            return;
          }
          if (fg.kind === 'handoff') {
            startedBg.publish();
            const receipt = JSON.stringify({ status: 'backgrounded', taskId: entry.callRef });
            await commitCallTerminal(entry, {
              status: 'backgrounded',
              content: receipt,
              isError: false,
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          if (fg.kind === 'ready') {
            startedBg.publish();
            const evidence = storeEvidence(fg.value, this.host.artifactsDir);
            const projected = projectedToolReceipt(execDef, evidence, fg.value, this.host.artifactsDir, {
              callRef: entry.callRef,
              sessionId: () => this.host.sessionId,
            });
            await commitCallTerminal(entry, {
              status: schedulingEnabled ? 'backgrounded' : 'succeeded',
              content: projected.content,
              isError: false,
              parts: projected.parts,
              evidence,
              continuation: projected.continuation,
              prepared: preparedArgs,
              dispatchStarted: true,
            });
            return;
          }
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent(fg.reason === 'timed_out' ? 'tool-timeout' : 'cancelled', `Tool ${fg.reason}`),
            isError: true,
            error: { code: fg.reason === 'timed_out' ? 'tool-timeout' : 'cancelled' },
            prepared: preparedArgs,
            dispatchStarted: true,
          });
          return;
        }

        // Standard domain tool with Tier 2 isolated single-tool watchdog + `heartbeat()`.
        const watchdog = createToolWatchdog(batchProfile.limits.toolExecutionTimeoutMs, callSignal);
        try {
          const ctx: ToolContext = {
            sessionId: this.host.sessionId,
            conversationId: cid,
            parentConversationId: execConv.parentId,
            depth: execConv.depth,
            profileKey: execConv.profileKey,
            turnId,
            callId: entry.callId,
            callRef: entry.callRef,
            name: execDef.name,
            signal: watchdog.signal,
            ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
            heartbeat: () => watchdog.heartbeat(),
            reportProgress: this.makeProgressReporter(turnId, entry.callRef, execDef.name),
          };
          const execPromise = Promise.resolve(execDef.execute(clone(preparedArgs), ctx));
          const abortedPromise = new Promise<never>((_, reject) => {
            if (watchdog.signal.aborted) {
              reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
              return;
            }
            watchdog.signal.addEventListener('abort', () => {
              reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
            }, { once: true });
          });
          const rawValue = await Promise.race([execPromise, abortedPromise]);
          const evidence = storeEvidence(rawValue, this.host.artifactsDir);
          const projected = projectedToolReceipt(execDef, evidence, rawValue, this.host.artifactsDir, {
            callRef: entry.callRef,
            sessionId: () => this.host.sessionId,
          });
          await commitCallTerminal(entry, {
            status: 'succeeded',
            content: projected.content,
            isError: false,
            parts: projected.parts,
            evidence,
            continuation: projected.continuation,
            prepared: preparedArgs,
            dispatchStarted: true,
          });
        } catch (err) {
          const code = watchdog.timedOut()
            ? 'tool-timeout'
            : callSignal.aborted
              ? 'cancelled'
              : err instanceof ServiceError
                ? err.code
                : 'tool-error';
          const msg = watchdog.timedOut()
            ? `Tool "${execDef.name}" exceeded toolExecutionTimeoutMs.`
            : err instanceof Error && err.message
              ? err.message
              : `Tool "${execDef.name}" failed.`;
          await commitCallTerminal(entry, {
            status: 'failed',
            content: errorContent(code, msg),
            isError: true,
            error: { code, message: msg },
            prepared: preparedArgs,
            dispatchStarted: true,
          });
        } finally {
          watchdog.dispose();
          execLeaseBox.release?.();
        }
      };

      scheduledBatch.push({
        callRef: entry.callRef,
        mode,
        start: async (_queueId, callSignal) => {
          const conv = this.host.getConversation(cid)!;
          // Point 1 atomic pre-dispatch re-check BEFORE `parse` / `referencePrepared` / `evaluateToolApproval`
          // (blocks disabled/changed tools before running `parse` or creating HITL, and uses fresh hot-swapped closures!).
          const preApprovalCheck = this.recheckDomainToolBeforeDispatch(conv, entry.name, entry.expectedFingerprint);
          if (!preApprovalCheck.ok) {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'not-executed',
                content: errorContent(preApprovalCheck.code, preApprovalCheck.message),
                isError: true,
                error: { code: preApprovalCheck.code, message: preApprovalCheck.message },
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }
          const approvalDef = preApprovalCheck.def;
          let preparedArgs: unknown = rawParsed;
          if (approvalDef.parse !== undefined) {
            try {
              preparedArgs = approvalDef.parse(clone(rawParsed));
            } catch (err) {
              nonAckRefs.delete(entry.callRef);
              const msg = err instanceof Error ? err.message : 'Argument parse failed';
              try {
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent('invalid-arguments', msg),
                  isError: true,
                  error: { code: 'invalid-arguments', message: msg },
                  dispatchStarted: false,
                });
              } finally {
                resolve();
              }
              return;
            }
          }
          if (oversizedPrepared(preparedArgs)) {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'not-executed',
                content: errorContent('tool-arguments-too-large', 'Prepared tool arguments exceed the 1 MiB byte bound.'),
                isError: true,
                error: { code: 'tool-arguments-too-large' },
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }
          const persistedPrepared = referencePrepared(preparedArgs, this.host.artifactsDir);
          const approvalMeta = this.frozenConversationMetadata(conv);
          // Layer 5 ApprovalGate (Tool > Profile > 'never'): evaluated BEFORE writing `dispatchStarted: true`.
          const approval = await evaluateToolApproval(
            approvalDef,
            preparedArgs,
            {
              sessionId: this.host.sessionId,
              conversationId: cid,
              parentConversationId: conv.parentId,
              depth: conv.depth,
              profileKey: conv.profileKey,
              turnId,
              callId: entry.callId,
              callRef: entry.callRef,
              name: approvalDef.name,
              ...(approvalMeta === undefined ? {} : { conversationMetadata: approvalMeta }),
            },
            batchProfile.humanInteraction?.approvalPolicy,
          );

          if (approval.action === 'deny') {
            nonAckRefs.delete(entry.callRef);
            try {
              await commitCallTerminal(entry, {
                status: 'failed',
                content: approvalDeniedReceipt(approval.reason),
                isError: true,
                error: { code: 'approval-denied', message: approval.reason },
                prepared: preparedArgs,
                dispatchStarted: false,
              });
            } finally {
              resolve();
            }
            return;
          }

          if (approval.action === 'require_approval') {
            const timeoutMs = batchProfile.humanInteraction?.approvalTimeoutMs ?? DEFAULT_APPROVAL_TIMEOUT_MS;
            const exitSuspend = this.enterSuspendPhase();
            const exitHitl = this.quotaTracker.enterHitlWait();
            let pendingCreated: Awaited<ReturnType<InteractionChannelImpl['createPending']>>;
            try {
              // Single atomic journal batch commits BOTH `call:<ref>` (with `interactionId`, `dispatchStarted: false`) AND `interaction:<id>` BEFORE broadcasting!
              pendingCreated = await this.host.interactions.createPending({
                conversationId: cid,
                turnId,
                callRef: entry.callRef,
                kind: 'tool_approval',
                payload: {
                  toolName: approvalDef.name,
                  arguments: clone(preparedArgs),
                  summary: approval.summary,
                  ...(approval.metadata === undefined ? {} : { metadata: approval.metadata }),
                },
                timeoutMs,
                timeoutBehavior: 'deny_and_fail',
                buildExtraChanges: interactionId => {
                  const rawCall = this.host.records.get(`call:${entry.callRef}`);
                  const base = isJsonObject(rawCall)
                    ? parseCall(entry.callRef, rawCall)
                    : {
                        callRef: entry.callRef,
                        conversationId: cid,
                        name: entry.name,
                        rawArguments: entry.persistedRawArguments,
                        prepared: persistedPrepared,
                        status: 'running' as const,
                        ...(entry.expectedFingerprint === undefined ? {} : { toolFingerprint: entry.expectedFingerprint }),
                        turnId,
                        requestId,
                        ...(schedulingEnabled ? { schedule: { batchRef: responseRef, callId: entry.callId } } : {}),
                      };
                  return [
                    callChange({
                      ...base,
                      prepared: persistedPrepared,
                      interactionId,
                      dispatchStarted: false,
                    }),
                  ];
                },
              });
            } catch (err) {
              exitHitl();
              exitSuspend();
              nonAckRefs.delete(entry.callRef);
              const code = err instanceof ServiceError ? err.code : 'tool-error';
              await commitCallTerminal(entry, {
                status: 'failed',
                content: errorContent(code, 'Failed to create tool approval request.'),
                isError: true,
                error: { code },
                prepared: preparedArgs,
                dispatchStarted: false,
              }).catch(() => undefined);
              resolve();
              return;
            }
            const { record: interaction, settled } = pendingCreated;

            // Release concurrency slot IMMEDIATELY so waiting sibling tools can run!
            schedulingTurn.scheduler.suspendForApproval(entry.callRef);

            // Monitor resolution asynchronously without blocking this slot-released start() promise!
            void (async () => {
              let releasePendingLease: (() => void) | null = null;
              const releasePending = (): void => {
                releasePendingLease?.();
                releasePendingLease = null;
              };
              try {
                const outcome = await raceWithAbort(settled, effectiveBatchSignal);
                exitHitl();
                exitSuspend();
                // Clean session shutdown (`session.close()`) leaves unexpired pending HITL untouched on disk!
                if (this.host.sessionSignal.aborted && this.pendingCancel === null) {
                  nonAckRefs.delete(entry.callRef);
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                if (outcome === 'aborted' || outcome.status === 'cancelled') {
                  nonAckRefs.delete(entry.callRef);
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: errorContent('cancelled', 'Tool approval was cancelled.'),
                    isError: true,
                    error: { code: 'cancelled' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                if (outcome.status === 'expired') {
                  nonAckRefs.delete(entry.callRef);
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: approvalTimeoutReceipt(),
                    isError: true,
                    error: { code: 'approval-timed-out' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }
                const approved = outcome.resolution?.approved === true;
                if (!approved) {
                  nonAckRefs.delete(entry.callRef);
                  const reason = typeof outcome.resolution?.reason === 'string' ? outcome.resolution.reason : undefined;
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: approvalDeniedReceipt(reason),
                    isError: true,
                    error: { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                  resolve();
                  return;
                }

                // Approved! Hold approved-pending lease until `runDomainBody` re-checks inside `commitMutex`, then reclaim slot!
                const currentLiveDef = this.effectiveTurnSurface().allTools.get(entry.name);
                if (currentLiveDef !== undefined) {
                  releasePendingLease = this.host.acquireToolLease(currentLiveDef);
                }
                nonAckRefs.delete(entry.callRef);
                schedulingTurn.notify();
                const resumed = schedulingTurn.scheduler.resumeApproved(entry.callRef, async (_q, approvedSignal) => {
                  try {
                    await runDomainBody(approvedSignal, preparedArgs, persistedPrepared, releasePending);
                  } finally {
                    releasePending();
                    resolve();
                  }
                });
                if (!resumed) {
                  releasePending();
                  await commitCallTerminal(entry, {
                    status: 'failed',
                    content: errorContent('cancelled', 'Scheduler closed before approved tool could run.'),
                    isError: true,
                    error: { code: 'cancelled' },
                    interactionId: interaction.interactionId,
                    prepared: preparedArgs,
                    dispatchStarted: false,
                  });
                  resolve();
                }
              } catch (err) {
                releasePending();
                exitHitl();
                exitSuspend();
                nonAckRefs.delete(entry.callRef);
                const code = err instanceof ServiceError ? err.code : 'tool-error';
                await commitCallTerminal(entry, {
                  status: 'failed',
                  content: errorContent(code, 'Tool approval failed.'),
                  isError: true,
                  error: { code },
                  interactionId: interaction.interactionId,
                  prepared: preparedArgs,
                  dispatchStarted: false,
                }).catch(() => undefined);
                schedulingTurn.scheduler.finishWithoutSlot(entry.callRef);
                resolve();
              }
            })();
            return;
          }

          // Action === 'allow': release approval gate hold immediately so normal async coalescing applies!
          if (nonAckRefs.delete(entry.callRef)) {
            schedulingTurn.notify();
          }
          try {
            await runDomainBody(AbortSignal.any([callSignal, batchAbort.signal]), preparedArgs, persistedPrepared);
          } finally {
            resolve();
          }
        },
        cancelQueued: makeCancelQueued(entry, rawParsed, resolve),
      });
    }

    // Admit entire batch synchronously into TurnScheduler.
    if (scheduledBatch.length > 0) {
      schedulingTurn.scheduler.admit(scheduledBatch);
    }

    // ==================== PHASE: Coalescing / Wait ====================
    if (this.activeSuspendCount > 0) {
      this.phaseValue = 'SuspendedWait';
    } else {
      this.phaseValue = 'Coalescing';
    }
    const batchRefs = batchEntries.map(e => e.callRef);
    if (schedulingEnabled) {
      // Live pausable `turnDurationMs` is enforced via `schedulingTurn`'s `port.deadlineAt` getter!
      await schedulingTurn.waitForRound(batchRefs, signal, undefined, nonAckRefs);
      if (batchAbort.signal.aborted && !signal.aborted) {
        await Promise.all(allCallPromises);
      }
    } else {
      await this.quotaTracker.raceWithTurnDuration(
        Promise.all(allCallPromises),
        () => this.host.getConversation(cid)?.activeBinding.turnDurationMs,
        signal,
      );
    }

    // ==================== PHASE: PairReceipts ====================
    this.phaseValue = 'PairReceipts';
    await this.commitBatchReceipts(cid, turnId, requestId, batchEntries, batchTerminal, schedulingEnabled);
    } finally {
      if (this.batchToolsAbort === batchAbort) this.batchToolsAbort = null;
    }
  }

  /** Commit all paired `role: 'tool'` receipts in exact original declaration order in ONE atomic batch. */
  private async commitBatchReceipts(
    cid: string,
    turnId: string,
    requestId: string,
    batchEntries: readonly { callRef: string; callId: string; name: string }[],
    batchTerminal: ReadonlyMap<string, { content: string; isError: boolean; parts?: readonly StoredMessagePart[] }>,
    schedulingEnabled: boolean,
  ): Promise<void> {
    await this.host.runWithCommitLock(async () => {
      const conv = this.host.getConversation(cid)!;
      const changes: Change[] = [];
      let cursor = conv.messageCount;
      const stamp = now();

      for (const entry of batchEntries) {
        const terminal = batchTerminal.get(entry.callRef);
        if (terminal !== undefined) {
          changes.push(
            messageChange(cid, {
              index: cursor,
              role: 'tool',
              content: terminal.content,
              ...(terminal.parts === undefined ? {} : { parts: terminal.parts }),
              callRef: entry.callRef,
              callId: entry.callId,
              name: entry.name,
              isError: terminal.isError,
              turnId,
              requestId,
              createdAt: stamp,
            }),
          );
          cursor += 1;
          continue;
        }
        // Still running under async scheduling: emit compact ACK (`{"status":"running"}` or `{"status":"queued"}`).
        const rawCall = this.host.records.get(`call:${entry.callRef}`);
        const callRec = isJsonObject(rawCall) ? parseCall(entry.callRef, rawCall) : undefined;
        const ack: 'running' | 'queued' = callRec?.dispatchStarted === true ? 'running' : 'queued';
        const content = JSON.stringify({ status: ack });
        if (schedulingEnabled && callRec?.schedule !== undefined) {
          changes.push(
            callChange({
              ...callRec,
              schedule: { ...callRec.schedule, ack },
            }),
          );
        }
        changes.push(
          messageChange(cid, {
            index: cursor,
            role: 'tool',
            content,
            callRef: entry.callRef,
            callId: entry.callId,
            name: entry.name,
            isError: false,
            turnId,
            requestId,
            createdAt: stamp,
          }),
        );
        cursor += 1;
      }

      const updatedConv: ConversationRecord = { ...conv, messageCount: cursor };
      changes.push(conversationChange(updatedConv));
      this.host.commitChanges(changes);
      this.host.adoptConversation(updatedConv);
    });
  }

  /** Execute built-in utility tools (`search_tools`, `search_skills`, `load_skill`, `read_artifact`, `recall_context`, `background_task`). */
  private async executeBuiltinTool(
    role: NonNullable<ToolDefinition['system']>,
    entry: { callRef: string; name: string },
    rawParsed: unknown,
    capabilities: AssembledCapabilities,
    turnId: string,
    requestId: string,
    signal: AbortSignal,
  ): Promise<{
    content: string;
    evidence?: CallRecord['evidence'];
    discovery?: CallRecord['discovery'];
    skillHits?: CallRecord['skillHits'];
    producerCallRef?: string;
    recallRequestRef?: string;
  }> {
    const cid = this.host.conversationId;
    const surface = this.effectiveTurnSurface();
    const profile = this.activeProfile(surface);

    if (role === 'search-tools') {
      const { query } = parseSearchToolsArguments(rawParsed);
      const matches = searchDeferredTools(query, capabilities.deferredPool);
      const value = { query, matches: matches.map(m => ({ name: m.name, description: m.description })) };
      return {
        content: JSON.stringify(value),
        evidence: { value },
        discovery: {
          requestRef: requestId,
          candidates: matches.map(m => ({ name: m.name, fingerprint: m.fingerprint })),
        },
      };
    }

    if (role === 'skill-search') {
      const { query } = parseSearchSkillsArguments(rawParsed);
      const entries = profile.knowledge?.discoverableSkills?.entries ?? [];
      const hits = searchSkillCatalog(query, entries);
      for (const h of hits) this.searchSkillHitIds.add(h.id);
      const value = { query, matches: hits };
      return {
        content: JSON.stringify(value),
        evidence: { value },
        skillHits: hits,
      };
    }

    if (role === 'skill-load') {
      const { id } = parseLoadSkillArguments(rawParsed);
      const allowedIds = new Set<string>([
        ...(profile.knowledge?.defaultSkills ?? []),
        ...(profile.knowledge?.onDemandSkills ?? []),
        ...(profile.knowledge?.discoverableSkills?.entries.map(e => e.id) ?? []),
        ...this.searchSkillHitIds,
      ]);
      const body = loadSkillBody(id, allowedIds, this.host.getSkillSnapshot());
      const value = { id, content: body };
      return { content: JSON.stringify(value), evidence: { value } };
    }

    if (role === 'read-artifact') {
      if (!isJsonObject(rawParsed)
        || typeof rawParsed.artifactRef !== 'string'
        || typeof rawParsed.offset !== 'number'
        || typeof rawParsed.limit !== 'number') {
        throw new ServiceError('invalid-arguments');
      }
      const ref = rawParsed.artifactRef;
      // Enforce conversation-scoped reachability (own produced artifact OR handed off via inbox to `cid`).
      const producerCallRef = resolveSessionArtifactProducer(this.host.records, ref, cid);
      const rawProducer = this.host.records.get(`call:${producerCallRef}`);
      const producerCall = isJsonObject(rawProducer) ? parseCall(producerCallRef, rawProducer) : undefined;
      const continuation = CONTINUATION_REF.test(ref) && producerCall?.continuation?.p1 === ref
        ? producerCall.continuation
        : undefined;
      const encoded = readArtifactPage(this.host.artifactsDir, ref, rawParsed.offset, rawParsed.limit, continuation);
      return {
        content: encoded.content,
        evidence: { value: encoded.page },
        producerCallRef,
      };
    }

    if (role === 'recall') {
      const args = parseRecallArguments(rawParsed);
      const activeView = this.host.getActiveCompactionView(cid);
      const allViews = this.host.getAllCompactionViews(cid);
      const rawMessages = loadConversationMessages(this.host.records, cid);

      if (args.kind === 'read_units') {
        // Exact coordinate read: ALWAYS zero model sampling!
        const res = readCompactedUnitRange({
          rawMessages,
          activeView,
          allViews,
          startUnitId: args.startUnitId,
          endUnitId: args.endUnitId,
          unitIds: args.unitIds,
        });
        return { content: res.content, evidence: { value: res.messages } };
      }

      const items = collectCompactedRecallItems(cid, rawMessages, activeView);
      if (args.kind === 'read_ref') {
        const item = items.find(i => i.ref === args.ref);
        if (item === undefined) throw new ServiceError('recall-not-found', 404);
        const page = recallPage(item, args.offset, args.limit);
        return { content: page.content, evidence: { value: page.page } };
      }

      // Lexical query with optional recall synthesis
      const scope = `${cid}:${activeView?.viewId ?? 'none'}`;
      const found = searchCompactedRecall(items, args.query, scope, args.cursor);
      let synthesisStatus: 'off' | 'skipped' | 'answered' | 'ambiguous' | 'unavailable' =
        profile.context?.recall?.synthesis === true ? 'skipped' : 'off';
      let answer: string | null = null;
      let citations: string[] = [];
      let recallRequestRef: string | undefined;

      if (profile.context?.recall?.synthesis === true && found.selected.length > 0) {
        const baseFormatted = formatRecallEvidence(found.selected, found.phrase, undefined, found.next);
        const conv = this.host.getConversation(cid)!;
        const binding = surface.modelCatalog.get(conv.activeBinding.model)!;
        const maxOut = Math.min(512, effectiveMaxOutputTokens(binding.entry, 512, binding.provider));
        const synthMessages = buildRecallSynthesisMessages(args.query, found.selected, found.phrase, {
          model: binding.model,
          maxOutputTokens: maxOut,
          contextTokens: binding.entry.contextTokens,
        });
        if (synthMessages !== null) {
          const budget = computeContextBudget({ entry: binding.entry, maxOutputTokens: maxOut, messages: synthMessages });
          const reqRef = newRef();
          const synthReq: FrozenRequest = {
            requestRef: reqRef,
            purpose: 'recall',
            owner: { conversationId: cid, branchId: conv.activeBranchId, turnId, submissionId: requestId },
            model: binding.model,
            wireModel: binding.entry.wireModelId ?? binding.entry.id,
            providerId: binding.provider.id,
            maxOutputTokens: maxOut,
            messages: synthMessages,
            budget,
            createdAt: now(),
          };
          const pending = pendingAttempt();
          await this.host.runWithCommitLock(async () => {
            this.host.commitChanges([
              { id: `request:${reqRef}`, value: synthReq },
              { id: `attempt:${reqRef}:1`, value: pending },
            ]);
          });
          try {
            const secret = await this.host.resolveSecret(binding.provider);
            const res = await runAttempt(this.host.protocol, binding.provider, synthReq, secret, { signal });
            await this.host.runWithCommitLock(async () => {
              this.host.commitChanges([
                { id: `attempt:${reqRef}:1`, value: succeededAttempt(res, pending.startedAt) },
              ]);
            });
            recallRequestRef = reqRef;
            const allowedRefs = new Set(baseFormatted.result.evidence.map(e => e.ref));
            const validated = validateSynthesisResult(res, allowedRefs);
            if (validated !== null) {
              synthesisStatus = validated.status;
              answer = validated.answer;
              citations = [...validated.citations];
            } else {
              synthesisStatus = 'unavailable';
            }
          } catch {
            synthesisStatus = 'unavailable';
          }
        }
      }

      const formatted = formatRecallEvidence(
        found.selected,
        found.phrase,
        undefined,
        found.next,
        synthesisStatus,
        answer,
        citations,
      );
      return {
        content: formatted.content,
        evidence: { value: formatted.result },
        recallRequestRef,
      };
    }

    if (role === 'task-board') {
      const args = parseTaskBoardArguments(rawParsed);
      if (args.action === 'update') {
        if (args.conversationId !== undefined && args.conversationId !== cid) {
          throw new ServiceError('board-access-denied', 403, { conversationId: args.conversationId });
        }
        const boardCfg = profile.taskBoard;
        if (boardCfg === undefined) {
          throw new ServiceError('invalid-arguments', 400, { reason: 'task-board-disabled' });
        }
        const updated = await this.host.runWithCommitLock(async () => {
          const conv = this.host.getConversation(cid)!;
          const existing = loadTaskBoard(this.host.records, cid);
          const stamp = now();
          const msgIndex = Math.max(0, conv.messageCount - 1);
          const predictedSeq = this.host.currentSeq() + 1;
          const nextBoard = applyTaskBoardUpdate({
            conversationId: cid,
            existing,
            rawItems: args.items,
            maxItems: boardCfg.maxItems,
            step: this.quotaTracker.snapshot().steps,
            commitSeq: predictedSeq,
            msgIndex,
            updatedAt: stamp,
          });
          this.host.commitChanges([taskBoardChange(nextBoard)]);
          return nextBoard;
        });
        const value = {
          conversationId: cid,
          rev: updated.rev,
          activeHeadline: updated.activeHeadline,
          summary: updated.summary,
          items: updated.items,
        };
        return { content: JSON.stringify(value), evidence: { value } };
      }

      const targetId = args.conversationId ?? cid;
      const targetConv = this.host.getConversation(targetId);
      if (targetConv === undefined) {
        throw new ServiceError('conversation-not-found', 404, { conversationId: targetId });
      }
      const allowed = canReadConversationTaskBoard({
        callerId: cid,
        targetId,
        callerProfile: profile,
        targetProfile: surface.profiles.get(targetConv.profileKey),
        isDescendant: (anc, tgt) => this.host.isDescendant(anc, tgt),
      });
      if (!allowed) {
        throw new ServiceError('board-access-denied', 403, { conversationId: targetId });
      }
      const board = loadTaskBoard(this.host.records, targetId);
      const value = board === null
        ? {
            conversationId: targetId,
            rev: 0,
            activeHeadline: null,
            summary: emptyTaskBoardSummary(0),
            items: [],
          }
        : {
            conversationId: targetId,
            rev: board.rev,
            activeHeadline: board.activeHeadline,
            summary: board.summary,
            items: board.items,
          };
      return { content: JSON.stringify(value), evidence: { value } };
    }

    if (role === 'background-task') {
      const tasks = this.host.backgroundTasks;
      const args = parseBackgroundArguments(rawParsed, Math.max(1, tasks.maxTasks()));
      if (args.action === 'list') {
        const list = tasks.list().filter(t => t.origin.conversationKey === cid || t.retention === 'session');
        const value = {
          tasks: list.map(t => ({
            taskId: t.origin.taskId,
            toolName: t.origin.toolName,
            status: t.status,
            retention: t.retention,
            ...(t.progress === undefined ? {} : { progress: t.progress }),
            ...(t.errorCode === undefined ? {} : { errorCode: t.errorCode }),
          })),
        };
        return { content: JSON.stringify(value), evidence: { value } };
      }
      if (args.action === 'cancel') {
        const view = tasks.get(args.taskId);
        if (view === undefined) throw new ServiceError('background-task-not-found', 404);
        tasks.cancel(args.taskId);
        const value = { taskId: args.taskId, status: tasks.get(args.taskId)?.status ?? 'cancelled' };
        return { content: JSON.stringify(value), evidence: { value } };
      }
      if (args.action === 'detach') {
        const view = tasks.get(args.taskId);
        if (view === undefined) throw new ServiceError('background-task-not-found', 404);
        if (!view.origin.allowDetach) throw new ServiceError('background-detach-not-allowed', 403);
        tasks.detach(args.taskId);
        const value = { taskId: args.taskId, retention: tasks.get(args.taskId)?.retention ?? 'session' };
        return { content: JSON.stringify(value), evidence: { value } };
      }
      if (args.action === 'status') {
        const view = tasks.get(args.taskId);
        if (view === undefined) throw new ServiceError('background-task-not-found', 404);
        const val = {
          taskId: args.taskId,
          status: view.status,
          ...(view.progress === undefined ? {} : { progress: view.progress }),
          ...(view.result === undefined ? {} : { result: view.result }),
          ...(view.errorCode === undefined ? {} : { errorCode: view.errorCode }),
        };
        if (view.result?.state === 'available') tasks.consume(args.taskId);
        tasks.markNotified(args.taskId);
        return { content: JSON.stringify(val), evidence: { value: val } };
      }
      // action === 'wait'
      const waitOutcome = await runBackgroundWait(args, {
        tasks,
        signal,
        resolveTargets: () => args.taskIds.map(taskId => {
          const view = tasks.get(taskId);
          if (view === undefined) throw new ServiceError('background-task-not-found', 404);
          return { taskId, target: { view, originRef: view.origin.taskId } };
        }),
        onBoundary: wake => this.onBoundary(wake),
        hasBoundary: () => this.hasInterruptiveBoundary(),
      });
      waitOutcome.commit?.();
      const content = waitOutcome.format ? waitOutcome.format(waitOutcome.value) : JSON.stringify(waitOutcome.value);
      return { content, evidence: { value: waitOutcome.value } };
    }

    throw new ServiceError('internal-error', 500);
  }

  /** CompletionGate:
   *  1. Drain active scheduled tools & direct active child conversations;
   *  2. Enforce `CompletionPolicy` (`open` | `strict` | `collaborative`);
   *  3. Transition persistent -> `idle` (resetting Tier 1 quotas!) or ephemeral -> `closed`. */
  private async executeCompletionGate(
    turnId: string,
    requestId: string,
    schedulingTurn: SchedulingTurn,
    schedulingEnabled: boolean,
    candidate:
      | {
          readonly kind: 'reply';
          readonly model: string;
          readonly text: string;
          readonly blocks: ContentBlock[];
          readonly responseRef: string;
          readonly alreadyCommitted?: boolean;
        }
      | { readonly kind: 'contract'; readonly output: unknown },
    signal: AbortSignal,
  ): Promise<'finished' | 'keep-candidate' | 'clear-candidate'> {
    const cid = this.host.conversationId;
    this.phaseValue = 'CompletionGate';

    // 1. Wait for any in-flight scheduled tool work / unseen late results.
    if (schedulingEnabled) {
      const ready = await schedulingTurn.readyToFinish(signal);
      if (!ready) return 'clear-candidate';
    }

    // 2. Drain any active direct child conversations (implicit parent->child dependency).
    while (true) {
      if (signal.aborted || this.pendingCancel !== null) return 'clear-candidate';
      if (this.hasExternalBoundary() || hasActiveWakeableInbox(this.host.records, cid)) {
        return 'keep-candidate';
      }
      const activeChildren = this.host.activeChildIds(cid);
      if (activeChildren.length === 0) break;
      const { promise, resolve } = Promise.withResolvers<void>();
      const wake = (): void => resolve();
      const offGraph = this.host.waitGraph.subscribe(wake);
      const offBoundary = this.onBoundary(wake);
      signal.addEventListener('abort', wake, { once: true });
      try {
        await promise;
      } finally {
        offGraph();
        offBoundary();
        signal.removeEventListener('abort', wake);
      }
    }

    // Re-check for late arrivals right before committing turn completion.
    if (this.hasExternalBoundary() || hasActiveWakeableInbox(this.host.records, cid)) {
      return 'keep-candidate';
    }

    // 3. Enforce CompletionPolicy (`strict` rejects plain reply without `submit_turn_output`).
    //    Persist correction as a paired `synthetic: true` exchange (NEVER forge a `role: 'user'` message!).
    const gateProfile = this.activeProfile();
    if (candidate.kind === 'reply' && gateProfile.completion.mode === 'strict') {
      await this.host.runWithCommitLock(async () => {
        const conv = this.host.getConversation(cid)!;
        const stamp = now();
        const changes: Change[] = [];
        let cursor = conv.messageCount;
        if (candidate.alreadyCommitted !== true) {
          changes.push(
            messageChange(cid, {
              index: cursor,
              role: 'assistant',
              content: candidate.text,
              model: candidate.model,
              blocks: candidate.blocks,
              responseRef: candidate.responseRef,
              turnId,
              requestId,
              createdAt: stamp,
            }),
          );
          cursor += 1;
        }
        const reminderExchange = buildCompletionReminderExchange({ message: STRICT_REMINDER, createdAt: stamp });
        const syntheticMsgs = materializeSyntheticMessages([reminderExchange], cursor, stamp, turnId, requestId);
        for (const m of syntheticMsgs) changes.push(messageChange(cid, m));
        cursor += syntheticMsgs.length;
        const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
        changes.push(conversationChange(nextConv));
        this.host.commitChanges(changes);
        this.host.adoptConversation(nextConv);
      });
      return 'clear-candidate';
    }

    // 3b. Enforce optional TaskBoard clean-settle guard (`requireCleanOnSettle`, max once per board `rev`).
    if (gateProfile.taskBoard?.requireCleanOnSettle === true) {
      const board = loadTaskBoard(this.host.records, cid);
      const inProgressIds = board === null
        ? []
        : board.items.filter(item => item.status === 'in_progress').map(item => item.id);
      if (board !== null && inProgressIds.length > 0 && this.cleanBoardRemindedRev !== board.rev) {
        this.cleanBoardRemindedRev = board.rev;
        await this.host.runWithCommitLock(async () => {
          const conv = this.host.getConversation(cid)!;
          const stamp = now();
          const changes: Change[] = [];
          let cursor = conv.messageCount;
          if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
            changes.push(
              messageChange(cid, {
                index: cursor,
                role: 'assistant',
                content: candidate.text,
                model: candidate.model,
                blocks: candidate.blocks,
                responseRef: candidate.responseRef,
                turnId,
                requestId,
                createdAt: stamp,
              }),
            );
            cursor += 1;
          }
          const reminderExchange = buildTaskBoardCleanReminderExchange({
            rev: board.rev,
            inProgressIds,
            message:
              `Task board still has in_progress item(s) (${inProgressIds.join(', ')}). `
              + 'Update task_board to mark completed/blocked/skipped items before finishing this turn, or finish the remaining work.',
            createdAt: stamp,
          });
          const syntheticMsgs = materializeSyntheticMessages([reminderExchange], cursor, stamp, turnId, requestId);
          for (const msg of syntheticMsgs) changes.push(messageChange(cid, msg));
          cursor += syntheticMsgs.length;
          const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
          changes.push(conversationChange(nextConv));
          this.host.commitChanges(changes);
          this.host.adoptConversation(nextConv);
        });
        return 'clear-candidate';
      }
    }

    // 3c. Evaluate optional host settle policy (`settlePresets[activeBinding.settlePreset]` or `onBeforeSettle`).
    let resolvedOutput = candidate.kind === 'contract' ? candidate.output : candidate.text;
    const convSnapshot = this.host.getConversation(cid)!;
    const completion = gateProfile.completion;
    const activePreset = convSnapshot.activeBinding.settlePreset;
    let policyFn: SettlePolicyFn | undefined;
    let effectivePreset: string | null = null;
    if (activePreset === null) {
      policyFn = undefined;
      effectivePreset = null;
    } else if (typeof activePreset === 'string') {
      effectivePreset = activePreset;
      policyFn = completion.settlePresets?.[activePreset];
    } else {
      policyFn = completion.onBeforeSettle;
    }

    if (policyFn !== undefined) {
      const maxBounces = completion.maxSettleBounces ?? DEFAULT_MAX_SETTLE_BOUNCES;
      const settleAbort = new AbortController();
      this.streamAbort = settleAbort;
      const onTurnAbort = (): void => {
        if (!settleAbort.signal.aborted) settleAbort.abort(signal.reason);
      };
      signal.addEventListener('abort', onTurnAbort, { once: true });
      const offBoundaryAbort = this.onBoundary(() => {
        if (this.pendingInterrupt !== null || this.pendingCancel !== null) {
          if (!settleAbort.signal.aborted) settleAbort.abort(new ServiceError('cancelled'));
        }
      });

      const basePort = this.host.createSidebandPort(cid);
      const settlePort: SidebandPort = candidate.kind !== 'reply' || candidate.alreadyCommitted === true
        ? basePort
        : {
            ...basePort,
            captureSnapshot: () => {
              const snap = basePort.captureSnapshot();
              return {
                ...snap,
                messages: [
                  ...snap.messages,
                  {
                    role: 'assistant',
                    content: candidate.text,
                    model: candidate.model,
                    blocks: clone(candidate.blocks),
                  },
                ],
              };
            },
          };

      const settleCandidate: SettleCandidate = candidate.kind === 'reply'
        ? {
            kind: 'reply',
            text: candidate.text,
            model: candidate.model,
            responseRef: candidate.responseRef,
          }
        : {
            kind: 'contract',
            output: clone(candidate.output),
          };
      const convMeta = this.frozenConversationMetadata(convSnapshot);
      const settleCtx: TurnSettleContext = {
        sessionId: this.host.sessionId,
        conversationId: cid,
        parentConversationId: convSnapshot.parentId,
        depth: convSnapshot.depth,
        profileKey: convSnapshot.profileKey,
        turnId,
        candidate: settleCandidate,
        bounceCount: this.settleBounceCount,
        maxSettleBounces: maxBounces,
        preset: effectivePreset,
        ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
        taskBoard: loadTaskBoard(this.host.records, cid),
        probe: options =>
          runConversationProbe(settlePort, {
            ...options,
            signal: options.signal === undefined
              ? settleAbort.signal
              : AbortSignal.any([settleAbort.signal, options.signal]),
          }),
        signal: settleAbort.signal,
      };

      let decision: SettleDecision;
      try {
        decision = await this.quotaTracker.raceWithTurnDuration(
          Promise.resolve(policyFn(settleCtx)),
          () => this.host.getConversation(cid)?.activeBinding.turnDurationMs,
          settleAbort.signal,
        );
      } catch (err) {
        if (!settleAbort.signal.aborted) {
          settleAbort.abort(err);
        }
        if (signal.aborted || this.pendingCancel !== null || this.pendingInterrupt !== null) {
          return 'keep-candidate';
        }
        throw err;
      } finally {
        if (!settleAbort.signal.aborted) {
          settleAbort.abort(new ServiceError('cancelled'));
        }
        signal.removeEventListener('abort', onTurnAbort);
        offBoundaryAbort();
        if (this.streamAbort === settleAbort) this.streamAbort = null;
      }

      if (signal.aborted || this.pendingCancel !== null || this.hasExternalBoundary() || hasActiveWakeableInbox(this.host.records, cid)) {
        return 'keep-candidate';
      }
      if (!isJsonObject(decision) || (decision.action !== 'settle' && decision.action !== 'continue' && decision.action !== 'pause')) {
        throw new ServiceError('invalid-settle-decision', 500);
      }

      if (decision.action === 'continue') {
        if (typeof decision.feedback !== 'string' || decision.feedback.trim().length === 0) {
          throw new ServiceError('invalid-settle-decision', 500, { reason: 'missing-feedback' });
        }
        if (decision.source !== undefined && typeof decision.source !== 'string') {
          throw new ServiceError('invalid-settle-decision', 500, { reason: 'invalid-source' });
        }
        if (this.settleBounceCount < maxBounces) {
          this.settleBounceCount += 1;
          const feedback = decision.feedback.trim();
          const source = typeof decision.source === 'string' && decision.source.trim().length > 0
            ? decision.source.trim()
            : undefined;
          await this.host.runWithCommitLock(async () => {
            const conv = this.host.getConversation(cid)!;
            const stamp = now();
            const changes: Change[] = [];
            let cursor = conv.messageCount;
            if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
              changes.push(
                messageChange(cid, {
                  index: cursor,
                  role: 'assistant',
                  content: candidate.text,
                  model: candidate.model,
                  blocks: candidate.blocks,
                  responseRef: candidate.responseRef,
                  turnId,
                  requestId,
                  createdAt: stamp,
                }),
              );
              cursor += 1;
            }
            const feedbackExchange = buildSettleFeedbackExchange({
              feedback,
              bounce: this.settleBounceCount,
              maxBounces,
              ...(source === undefined ? {} : { source }),
              preset: effectivePreset,
              createdAt: stamp,
            });
            const syntheticMsgs = materializeSyntheticMessages([feedbackExchange], cursor, stamp, turnId, requestId);
            for (const msg of syntheticMsgs) changes.push(messageChange(cid, msg));
            cursor += syntheticMsgs.length;
            const nextConv: ConversationRecord = { ...conv, messageCount: cursor };
            changes.push(conversationChange(nextConv));
            this.host.commitChanges(changes);
            this.host.adoptConversation(nextConv);
          });
          return 'clear-candidate';
        }
      } else if (decision.action === 'pause') {
        if (decision.reason !== undefined && typeof decision.reason !== 'string') {
          throw new ServiceError('invalid-settle-decision', 500, { reason: 'invalid-pause-reason' });
        }
        const pauseNote = typeof decision.reason === 'string' && decision.reason.trim().length > 0
          ? decision.reason.trim()
          : undefined;
        await this.host.runWithCommitLock(async () => {
          const conv = this.host.getConversation(cid)!;
          const stamp = now();
          const changes: Change[] = [];
          let cursor = conv.messageCount;
          if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
            changes.push(
              messageChange(cid, {
                index: cursor,
                role: 'assistant',
                content: candidate.text,
                model: candidate.model,
                blocks: candidate.blocks,
                responseRef: candidate.responseRef,
                turnId,
                requestId,
                createdAt: stamp,
              }),
            );
            cursor += 1;
          }
          const pausedConv: ConversationRecord = {
            ...conv,
            lifecycle: 'paused',
            pauseReason: 'host_pause',
            pauseNote,
            messageCount: cursor,
          };
          changes.push(conversationChange(pausedConv));
          this.host.commitChanges(changes);
          this.host.adoptConversation(pausedConv);
          this.phaseValue = 'Paused';
        });
        return 'finished';
      } else if (decision.normalizedOutput !== undefined) {
        if (!canPersist(decision.normalizedOutput)) {
          throw new ServiceError('invalid-normalized-output', 500);
        }
        resolvedOutput = clone(decision.normalizedOutput);
      }
    }

    // 4. Commit terminal turn output + retention lifecycle transition atomically!
    await this.host.runWithCommitLock(async () => {
      const conv = this.host.getConversation(cid)!;
      const stamp = now();
      const changes: Change[] = [];
      let msgCount = conv.messageCount;

      if (candidate.kind === 'reply' && candidate.alreadyCommitted !== true) {
        changes.push(
          messageChange(cid, {
            index: msgCount,
            role: 'assistant',
            content: candidate.text,
            model: candidate.model,
            blocks: candidate.blocks,
            responseRef: candidate.responseRef,
            turnId,
            requestId,
            createdAt: stamp,
          }),
        );
        msgCount += 1;
      }

      const hasCustomNormalizedOutput = candidate.kind === 'reply' && resolvedOutput !== candidate.text;
      const outputKind: 'reply' | 'contract' = candidate.kind === 'contract'
        ? 'contract'
        : typeof resolvedOutput === 'string'
          ? 'reply'
          : 'contract';
      const turnRecord: TurnRecord = {
        turnId,
        conversationId: cid,
        requestId,
        branchId: conv.activeBranchId,
        status: 'completed',
        output: resolvedOutput,
        outputKind,
        ...(candidate.kind === 'reply' && !hasCustomNormalizedOutput ? { responseRef: candidate.responseRef } : {}),
        startedAt: isJsonObject(this.host.records.get(`conv:${cid}:turn:${turnId}`))
          ? String((this.host.records.get(`conv:${cid}:turn:${turnId}`) as Record<string, unknown>).startedAt ?? stamp)
          : stamp,
        finishedAt: stamp,
      };
      changes.push(turnChange(turnRecord));

      const isEphemeral = conv.retention === 'ephemeral';
      const nextConv: ConversationRecord = {
        ...conv,
        lifecycle: isEphemeral ? 'closed' : 'idle',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: null,
        messageCount: msgCount,
        ...(isEphemeral ? { closedAt: stamp } : {}),
      };
      changes.push(conversationChange(nextConv));

      this.host.commitChanges(changes, { safePoint: true });
      this.host.adoptConversation(nextConv);
      this.activeTurnId = null;
      this.phaseValue = isEphemeral ? 'Closed' : 'Idle';
      if (!isEphemeral) {
        // Tier 1 per-turn soft autonomy quotas reset automatically upon returning to 'idle'!
        this.quotaTracker.reset();
      }
    });

    return 'finished';
  }

  private async finalizeCancelledTurn(turnId: string, requestId: string): Promise<void> {
    const cid = this.host.conversationId;
    await this.host.runWithCommitLock(async () => {
      const conv = this.host.getConversation(cid);
      if (conv === undefined) return;
      const stamp = now();
      const existingTurn = this.host.records.get(`conv:${cid}:turn:${turnId}`);
      const startedAt = isJsonObject(existingTurn) && typeof existingTurn.startedAt === 'string'
        ? existingTurn.startedAt
        : stamp;
      const shouldClose = this.pendingCancel?.closeConversation === true || conv.retention === 'ephemeral';
      const nextConv: ConversationRecord = {
        ...conv,
        lifecycle: shouldClose ? 'closed' : 'idle',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: null,
        ...(shouldClose ? { closedAt: stamp } : {}),
      };
      const turnRecord: TurnRecord = {
        turnId,
        conversationId: cid,
        requestId,
        branchId: conv.activeBranchId,
        status: 'cancelled',
        error: { code: 'cancelled' },
        startedAt,
        finishedAt: stamp,
      };
      // Bundle pending HITL cancellations + reclaimed durable directives + turn terminal + conversation lifecycle + optional Directive idempotency record in ONE atomic batch!
      const preparedInteractions = this.host.interactions.prepareCancelForConversations(
        new Set([cid]),
        'conversation-cancelled',
      );
      const reclaimChanges = this.reclaimDurableDirectivesChanges(
        this.pendingCancel?.reclaimQueuedInputs !== false,
        stamp,
      );
      const extra = this.pendingCancel?.buildExtraChanges?.(nextConv) ?? [];
      this.host.commitChanges([
        ...preparedInteractions.changes,
        ...reclaimChanges,
        turnChange(turnRecord),
        conversationChange(nextConv),
        ...extra,
      ]);
      if (this.pendingCancel !== null) {
        this.pendingCancel.extraCommitted = true;
      }
      if (preparedInteractions.cancelled.length > 0) {
        this.host.interactions.adoptCancelled(preparedInteractions.cancelled);
        this.lastCancelledInteractions += preparedInteractions.cancelled.length;
      }
      this.host.adoptConversation(nextConv);
      this.activeTurnId = null;
      this.phaseValue = shouldClose ? 'Closed' : 'Idle';
      if (!shouldClose) this.quotaTracker.reset();
    });
  }

  private async finalizeFailedTurn(turnId: string, requestId: string, error: unknown): Promise<void> {
    const cid = this.host.conversationId;
    const code = error instanceof ServiceError || error instanceof ModelError ? error.code : 'internal-error';
    const details = error instanceof ServiceError && error.details !== undefined
      ? clone(error.details as Record<string, unknown>)
      : undefined;
    await this.host.runWithCommitLock(async () => {
      const conv = this.host.getConversation(cid);
      if (conv === undefined) return;
      const stamp = now();
      const existingTurn = this.host.records.get(`conv:${cid}:turn:${turnId}`);
      const startedAt = isJsonObject(existingTurn) && typeof existingTurn.startedAt === 'string'
        ? existingTurn.startedAt
        : stamp;
      const shouldClose = conv.retention === 'ephemeral';
      const nextConv: ConversationRecord = {
        ...conv,
        lifecycle: shouldClose ? 'closed' : 'idle',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: null,
        ...(shouldClose ? { closedAt: stamp } : {}),
      };
      const turnRecord: TurnRecord = {
        turnId,
        conversationId: cid,
        requestId,
        branchId: conv.activeBranchId,
        status: 'failed',
        error: { code, ...(details === undefined ? {} : { details }) },
        startedAt,
        finishedAt: stamp,
      };
      this.host.commitChanges([turnChange(turnRecord), conversationChange(nextConv)]);
      this.host.adoptConversation(nextConv);
      this.activeTurnId = null;
      this.phaseValue = shouldClose ? 'Closed' : 'Idle';
      if (!shouldClose) this.quotaTracker.reset();
    });
  }
}

async function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | 'aborted'> {
  if (signal.aborted) return 'aborted';
  return await new Promise<T | 'aborted'>((resolve, reject) => {
    const onAbort = (): void => resolve('aborted');
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(
      val => {
        signal.removeEventListener('abort', onAbort);
        resolve(val);
      },
      err => {
        signal.removeEventListener('abort', onAbort);
        reject(err);
      },
    );
  });
}
