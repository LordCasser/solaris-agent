/** Unified 11-phase ReActLoop & 5-lane ToolScheduler orchestrator for one Conversation (Layer 4). */
import type { ProfileDefinition } from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import { invalidStreamError } from '../../llm/transportDiagnostics.js';
import type { ContentBlock } from '../../llm/types.js';
import {
  conversationChange,
  loadQueuedPendingDirectives,
  messageChange,
  messageKey,
  turnChange,
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
  type ReActPhase,
  type SessionMetaRecord,
  type TurnRecord,
} from '../../records/conversation.js';
import {
  delegationChange,
  type DelegationRecord,
} from '../../records/delegation.js';
import type { TurnPartialOutputDraft } from '../../records/partialOutput.js';
import {
  buildDelegationAssignedEvent,
  materializeRuntimeEvents,
} from '../../records/runtimeEvent.js';
import type { Change } from '../../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackReason,
} from '../../surface/bindingFallback.js';
import { runDetachedFromCommitLock } from '../../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../../surface/snapshot.js';
import { newRef } from '../../util/ids.js';
import { clone, isJsonObject } from '../../util/json.js';
import { deadlineAfter, now } from '../../util/time.js';
import { collectActiveDelegationMirrorEdges } from '../collaboration/delegationLifecycle.js';
import { hasActiveWakeableInbox, hasIdleWakeableInbox } from '../collaboration/inbox.js';
import type { ContextBudgetSnapshot } from '../context/request.js';
import type { AssembledCapabilities } from '../context/selection.js';
import { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import type { SidebandSnapshot } from '../sideband.js';
import {
  applyDirectiveToConv,
  assembleDriverCapabilities,
  captureDriverSidebandSnapshot,
  computeDriverContextBudget,
  executeBoundaryCommit,
  prepareFrozenRequest,
  resolveEffectiveTurnSurface,
  settleDurableDirectiveChange,
} from './boundary.js';
import {
  CompactionCoordinator,
  type CompactionExplicitFlags,
  type CompactionOutcome,
  type CompactionRunOptions,
} from './compaction.js';
import { executeToolBatch } from './dispatch.js';
import {
  enqueueDriverConfigFollowUp,
  enqueueDriverConfigSteer,
  submitDriverCancel,
  submitDriverFollowUp,
  submitDriverInterrupt,
  submitDriverSteer,
  trySchedulePreservedDrain,
} from './driverControl.js';
import {
  drainDriverFollowUpsLocked,
  scheduleDriverDrain,
  wakeDriverForPendingWork,
  type DriverDrainContext,
  type DriverLoopStartOptions,
} from './driverDrain.js';
import { TurnQuotaTracker } from './quotas.js';
import {
  resumeDriverRecoveredPendingInteractions,
  type PausedUnpairedHitlPlan,
  type RecoveredPendingInteraction,
} from './recoveryHitl.js';
import { executeSamplingPhase } from './sampling.js';
import {
  executeCompletionGate,
  finalizeCancelledTurn,
  finalizeFailedTurn,
} from './settle.js';
import type {
  PendingCancelState,
  PendingDirectiveItem,
  ReducedBehaviorSet,
  ReplyCandidate,
  TurnDriverHost,
} from './types.js';

export type { PendingDirectiveItem, TurnDriverHost };

/** Single-actor driver orchestrating the 11-phase ReActLoop & 5-lane ToolScheduler for one Conversation. */
export class ConversationTurnDriver implements DriverDrainContext {
  phaseValue: ReActPhase = 'Idle';
  activeTurnId: string | null = null;
  activeRequestId: string | null = null;
  loopPromise: Promise<void> | null = null;
  drainPromise: Promise<void> | null = null;
  drainNeedsRescan = false;
  turnAbort: AbortController | null = null;
  streamAbort: AbortController | null = null;
  batchToolsAbort: AbortController | null = null;
  schedulingTurn: SchedulingTurn | null = null;
  readonly quotaTracker = new TurnQuotaTracker();
  readonly compaction: CompactionCoordinator;

  readonly followUpQueue: PendingDirectiveItem[] = [];
  readonly steerQueue: PendingDirectiveItem[] = [];
  pendingInterrupt: PendingDirectiveItem | null = null;
  nextDirectiveOrder = 0;
  pendingCancel: PendingCancelState | null = null;
  activeSuspendCount = 0;
  lastCancelledInteractions = 0;
  private readonly boundaryListeners = new Set<() => void>();
  private readonly idleWaiters = new Set<() => void>();
  readonly activeToolCallRefs = new Set<string>();
  pinnedCoreSurface: HostSurfaceSnapshot | null = null;
  acceptedContractOutput: { hasOutput: boolean; value: unknown } = { hasOutput: false, value: undefined };
  pendingReplyCandidate: ReplyCandidate | null = null;
  settleBounceCount = 0;
  cleanBoardRemindedRev: number | null = null;
  interruptedStreamRef: { requestRef: string; attempt: number } | null = null;
  private cancelledPartialOutput: { readonly turnId: string; readonly draft: TurnPartialOutputDraft } | null = null;

  constructor(readonly host: TurnDriverHost) {
    this.compaction = new CompactionCoordinator(
      ev => this.host.onCompactionEvent?.(ev),
      () => this.host.onIdleChange?.(),
    );
    this.syncFromRecord();
  }

  makeProgressReporter(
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

  frozenConversationMetadata(conv: ConversationRecord): Readonly<Record<string, unknown>> | undefined {
    return conv.metadata === undefined ? undefined : Object.freeze(clone(conv.metadata));
  }

  effectiveTurnSurface(): HostSurfaceSnapshot {
    return resolveEffectiveTurnSurface(this.pinnedCoreSurface, this.host.getSurface());
  }

  activeProfile(surface?: HostSurfaceSnapshot): ProfileDefinition {
    const effective = surface ?? this.effectiveTurnSurface();
    const conv = this.host.getConversation(this.host.conversationId);
    const profileKey = conv?.profileKey;
    const profile = profileKey !== undefined ? effective.profiles.get(profileKey) : undefined;
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: profileKey ?? 'unknown' });
    }
    return profile;
  }

  compactionOptions(signal?: AbortSignal): CompactionRunOptions {
    const cfg = this.activeProfile().context?.compaction;
    return {
      ...(cfg?.prompt === undefined ? {} : { prompt: cfg.prompt }),
      ...(cfg?.model === undefined ? {} : { model: cfg.model }),
      ...(cfg?.toolsMode === undefined ? {} : { toolsMode: cfg.toolsMode }),
      ...(cfg?.maxOutputTokens === undefined ? {} : { maxOutputTokens: cfg.maxOutputTokens }),
      ...(cfg?.effort === undefined ? {} : { effort: cfg.effort }),
      ...(signal === undefined ? {} : { signal }),
    };
  }

  /** Re-synchronize driver phase and queued directives from current journal records. */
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

    const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    for (const rec of durableQueued) {
      if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
    }
    if (this.loopPromise === null) {
      this.followUpQueue.length = 0;
      this.steerQueue.length = 0;
      this.pendingInterrupt = null;
      if (!this.host.isClosing(this.host.conversationId)) {
        this.clearCancelledPartialOutput();
      }
      for (const rec of durableQueued) {
        const item: PendingDirectiveItem = {
          requestId: rec.requestId,
          control: rec.control,
          reduced: clone(rec.reduced) as ReducedBehaviorSet,
          nextBinding: clone(rec.nextBinding),
          ...(rec.nextMaxSessionTokens === undefined ? {} : { nextMaxSessionTokens: rec.nextMaxSessionTokens }),
          ...(rec.delegation === undefined ? {} : { delegation: clone(rec.delegation) }),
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

  get isDraining(): boolean {
    return this.drainPromise !== null;
  }

  hasPendingAskUser(): boolean {
    return this.host.interactions
      .listPending({ conversationId: this.host.conversationId })
      .some(item => item.kind === 'ask_user');
  }

  pruneSettledQueues(settledRequestIds: ReadonlySet<string>): void {
    if (settledRequestIds.size === 0) return;
    for (let i = this.followUpQueue.length - 1; i >= 0; i -= 1) {
      if (settledRequestIds.has(this.followUpQueue[i]!.requestId)) {
        this.followUpQueue.splice(i, 1);
      }
    }
    for (let i = this.steerQueue.length - 1; i >= 0; i -= 1) {
      if (settledRequestIds.has(this.steerQueue[i]!.requestId)) {
        this.steerQueue.splice(i, 1);
      }
    }
    if (this.pendingInterrupt !== null && settledRequestIds.has(this.pendingInterrupt.requestId)) {
      this.pendingInterrupt = null;
    }
  }

  enqueueConfigSteer(item: PendingDirectiveItem): void {
    enqueueDriverConfigSteer(this, item);
  }

  enqueueConfigFollowUp(item: PendingDirectiveItem): void {
    enqueueDriverConfigFollowUp(this, item);
  }

  /** Allocate the next strictly monotonic durable directive order on this conversation (caller holds `commitMutex`). */
  allocateDirectiveOrder(): number {
    const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    for (const rec of durableQueued) {
      if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
    }
    this.nextDirectiveOrder += 1;
    return this.nextDirectiveOrder;
  }

  /** Adopt a freshly committed queued delegation directive into memory (and schedule drain if idle). */
  adoptQueuedDelegationDirective(item: PendingDirectiveItem): void {
    this.followUpQueue.push(item);
    const conv = this.host.getConversation(this.host.conversationId);
    if (
      conv !== undefined
      && conv.lifecycle === 'idle'
      && this.loopPromise === null
      && !this.host.sessionSignal.aborted
      && this.pendingCancel === null
      && this.host.isCompatible()
    ) {
      this.scheduleDrain();
    }
  }

  /** Launch the ReActLoop for an ALREADY-committed active turn (single-batch atomic `conversation_spawn(prompt)`
   *  and `conversation_delegate` on an idle target). Caller MUST hold `commitMutex` right after adopting the conv. */
  attachRunningTurn(params: { readonly turnId: string; readonly requestId: string }): void {
    if (this.loopPromise !== null) return;
    this.pinnedCoreSurface = this.host.getSurface();
    this.activeTurnId = params.turnId;
    this.activeRequestId = params.requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
    this.quotaTracker.startTurn();
    this.settleBounceCount = 0;
    this.cleanBoardRemindedRev = null;
    this.clearCancelledPartialOutput();
    this.phaseValue = 'BoundaryCommit';
    this.host.onStateChanged?.();
    this.launchLoopDetached(params.turnId, params.requestId);
  }

  get activeToolRefs(): readonly string[] {
    return [...this.activeToolCallRefs];
  }

  hasExternalBoundary(): boolean {
    return this.steerQueue.length > 0 || this.pendingInterrupt !== null || this.pendingCancel !== null;
  }

  hasInterruptiveBoundary(): boolean {
    return this.steerQueue.some(item => item.reduced.message !== undefined || item.reduced.messageParts !== undefined)
      || this.pendingInterrupt !== null
      || this.pendingCancel !== null;
  }

  enterSuspendPhase(): () => void {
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

  setCancelledPartialOutput(turnId: string, draft: TurnPartialOutputDraft | undefined): void {
    this.cancelledPartialOutput = draft === undefined ? null : { turnId, draft };
  }

  peekCancelledPartialOutput(turnId: string): TurnPartialOutputDraft | undefined {
    const captured = this.cancelledPartialOutput;
    if (captured === null || captured.turnId !== turnId) return undefined;
    return captured.draft;
  }

  takeCancelledPartialOutput(turnId: string): TurnPartialOutputDraft | undefined {
    const captured = this.cancelledPartialOutput;
    this.cancelledPartialOutput = null;
    if (captured === null || captured.turnId !== turnId) return undefined;
    return captured.draft;
  }

  clearCancelledPartialOutput(): void {
    this.cancelledPartialOutput = null;
  }

  assembleCapabilities(conv?: ConversationRecord, surfaceOverride?: HostSurfaceSnapshot): AssembledCapabilities {
    return assembleDriverCapabilities(this, conv, surfaceOverride);
  }

  captureSidebandSnapshot(includeDeferredToolCatalog?: boolean): SidebandSnapshot {
    return captureDriverSidebandSnapshot(this, includeDeferredToolCatalog);
  }

  currentContextBudget(): ContextBudgetSnapshot {
    return computeDriverContextBudget(this);
  }

  resolveBindingForDriver(
    conv: ConversationRecord,
    surface: HostSurfaceSnapshot,
  ): { readonly conv: ConversationRecord; readonly fallbackReason?: BindingFallbackReason } {
    const res = resolveExecutionBindingOrThrow({
      surface,
      policy: this.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
      sessionId: this.host.sessionId,
      conversationId: conv.conversationId,
      profileId: conv.profileKey,
      currentBinding: conv.activeBinding,
    });
    if (res.fallbackReason === undefined) {
      return { conv };
    }
    return {
      conv: { ...conv, activeBinding: res.binding },
      fallbackReason: res.fallbackReason,
    };
  }

  submitFollowUp(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
    return submitDriverFollowUp(this, item, buildExtraChanges);
  }

  submitSteer(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
    return submitDriverSteer(this, item, buildExtraChanges);
  }

  submitInterrupt(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      pauseReason?: PauseReason;
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; pauseReason?: PauseReason; binding?: ActiveBinding } {
    return submitDriverInterrupt(this, item, buildExtraChanges);
  }

  async submitCancel(
    requestId: string,
    buildExtraChanges?: (conv: ConversationRecord) => readonly Change[],
    reclaimQueuedInputs = true,
    options?: { readonly deferDrain?: boolean },
  ): Promise<{ cancelledInteractions: number }> {
    return await submitDriverCancel(
      this,
      requestId,
      buildExtraChanges,
      reclaimQueuedInputs,
      options?.deferDrain ?? false,
    );
  }

  schedulePreservedDrainAfterCancel(): void {
    if (trySchedulePreservedDrain(this)) {
      this.host.onStateChanged?.();
    }
  }

  scheduleDrain(): void {
    scheduleDriverDrain(this);
  }

  drainFollowUpsLocked(): string | null {
    return drainDriverFollowUpsLocked(this);
  }

  wakeForPendingWork(
    reason: 'inbox' | 'resume' | 'queued',
    options?: {
      readonly requestId?: string;
      readonly buildExtraChanges?: (turnId: string) => readonly Change[];
    },
  ): string | null {
    return wakeDriverForPendingWork(this, reason, options);
  }

  resumeRecoveredPendingInteractions(items: readonly RecoveredPendingInteraction[]): void {
    resumeDriverRecoveredPendingInteractions(this, items);
  }

  /** Commit a preflighted `paused -> active` transition under caller's `commitMutex` without immediately launching the driver loop.
   *  Used by single-target `session.resume()` and atomic batch `session.resumeAll()` so all targets commit before any loop starts. */
  commitPausedResumeLocked(params: {
    readonly conv: ConversationRecord;
    readonly resolvedBinding: ActiveBinding;
    readonly fallbackReason?: BindingFallbackReason;
    readonly hitlPlan: PausedUnpairedHitlPlan;
    readonly stamp: string;
  }): { readonly turnId: string; readonly launch: () => void } {
    const { conv, resolvedBinding, fallbackReason, hitlPlan, stamp } = params;
    const fallbackReasons = fallbackReason === undefined
      ? undefined
      : new Map<string, BindingFallbackReason>([[conv.conversationId, fallbackReason]]);

    if (hitlPlan.kind === 'waiting') {
      this.clearCancelledPartialOutput();
      const turnId = conv.activeTurnId ?? hitlPlan.waitingItems[0]!.call.turnId;
      const activeConv: ConversationRecord = {
        ...conv,
        lifecycle: 'active',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: turnId,
        activeBinding: resolvedBinding,
        messageCount: hitlPlan.nextMessageCount,
      };
      const changes: Change[] = [...hitlPlan.preChanges, conversationChange(activeConv)];
      const existingTurn = this.host.records.get(`conv:${conv.conversationId}:turn:${turnId}`);
      if (!isJsonObject(existingTurn) || existingTurn.status !== 'running') {
        changes.push(
          turnChange({
            turnId,
            conversationId: conv.conversationId,
            requestId: hitlPlan.waitingItems[0]!.call.requestId,
            branchId: conv.activeBranchId,
            status: 'running',
            startedAt: stamp,
          }),
        );
      }
      this.host.commitChanges(changes, fallbackReasons === undefined ? undefined : { fallbackReasons });
      if (hitlPlan.expiredInteractions.length > 0) {
        this.host.interactions.adoptRecovered(hitlPlan.expiredInteractions);
      }
      this.host.adoptConversation(activeConv);
      this.host.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(this.host.records));
      this.host.onStateChanged?.();
      return {
        turnId,
        launch: () => {
          resumeDriverRecoveredPendingInteractions(this, hitlPlan.waitingItems);
        },
      };
    }

    const turnId = conv.activeTurnId !== null ? conv.activeTurnId : newRef();
    const requestId = newRef();
    const turnSurface = this.host.getSurface();
    this.pinnedCoreSurface = turnSurface;
    this.activeTurnId = turnId;
    this.activeRequestId = requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
    this.clearCancelledPartialOutput();
    this.quotaTracker.resumeTurn();
    this.phaseValue = 'BoundaryCommit';

    const preMessageCount = hitlPlan.kind === 'settled' ? hitlPlan.nextMessageCount : conv.messageCount;
    const activeConv: ConversationRecord = {
      ...conv,
      lifecycle: 'active',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: turnId,
      activeBinding: resolvedBinding,
      messageCount: preMessageCount,
    };
    this.restoreResumedTailCandidate(conv.conversationId, turnId, conv.messageCount, activeConv);

    const changes: Change[] = [
      ...(hitlPlan.kind === 'settled' ? hitlPlan.changes : []),
      conversationChange(activeConv),
    ];
    const existingTurn = this.host.records.get(`conv:${conv.conversationId}:turn:${turnId}`);
    if (!isJsonObject(existingTurn) || existingTurn.status !== 'running') {
      changes.push(
        turnChange({
          turnId,
          conversationId: conv.conversationId,
          requestId,
          branchId: conv.activeBranchId,
          status: 'running',
          startedAt: stamp,
        }),
      );
    }
    this.host.commitChanges(changes, fallbackReasons === undefined ? undefined : { fallbackReasons });
    if (hitlPlan.kind === 'settled') {
      if (hitlPlan.cancelledInteractions.length > 0) {
        this.host.interactions.adoptCancelled(hitlPlan.cancelledInteractions);
      }
      if (hitlPlan.expiredInteractions.length > 0) {
        this.host.interactions.adoptRecovered(hitlPlan.expiredInteractions);
      }
    }
    this.host.adoptConversation(activeConv);
    this.host.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(this.host.records));
    this.host.onStateChanged?.();
    return {
      turnId,
      launch: () => {
        this.launchLoopDetached(turnId, requestId);
      },
    };
  }

  async compactNow(options: CompactionRunOptions = {}): Promise<CompactionOutcome> {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: this.host.conversationId });
    }
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }
    if (!isJsonObject(options)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'options' });
    }
    const port = this.host.createSidebandPort(this.host.conversationId);
    const cfg = this.activeProfile().context?.compaction;
    const explicitFlags: CompactionExplicitFlags = {
      ...(options.model !== undefined ? { model: true } : {}),
      ...(options.effort !== undefined ? { effort: true } : {}),
      ...(options.maxOutputTokens !== undefined ? { maxOutputTokens: true } : {}),
    };
    return await this.compaction.compactNow(
      port,
      {
        ...options,
        ...(options.prompt === undefined && cfg?.prompt !== undefined ? { prompt: cfg.prompt } : {}),
        ...(options.model === undefined && cfg?.model !== undefined ? { model: cfg.model } : {}),
        ...(options.toolsMode === undefined && cfg?.toolsMode !== undefined ? { toolsMode: cfg.toolsMode } : {}),
        ...(options.maxOutputTokens === undefined && cfg?.maxOutputTokens !== undefined
          ? { maxOutputTokens: cfg.maxOutputTokens }
          : {}),
        ...(options.effort === undefined && cfg?.effort !== undefined ? { effort: cfg.effort } : {}),
      },
      explicitFlags,
    );
  }

  async whenIdle(): Promise<void> {
    while (this.loopPromise !== null || this.drainPromise !== null || this.compaction.isInFlight()) {
      if (this.loopPromise !== null) {
        await this.loopPromise.catch(() => undefined);
      }
      if (this.drainPromise !== null) {
        await this.drainPromise.catch(() => undefined);
      }
      if (this.compaction.isInFlight()) {
        await this.compaction.waitForInFlight();
      }
    }
  }

  private abortForClosePromise: Promise<void> | null = null;

  /** Serialized quiesce for convergent subtree terminate: aborts in-flight turn/stream/tools/compaction and clears memory queues. */
  async abortForClose(): Promise<void> {
    if (this.abortForClosePromise !== null) {
      await this.abortForClosePromise;
      return;
    }
    const p = (async () => {
      const err = new ServiceError('cancelled');
      this.followUpQueue.length = 0;
      this.steerQueue.length = 0;
      this.pendingInterrupt = null;
      this.streamAbort?.abort(err);
      this.batchToolsAbort?.abort(err);
      this.turnAbort?.abort(err);
      this.schedulingTurn?.stop();
      this.notifyBoundary();
      await this.compaction.close();
      await this.whenIdle().catch(() => undefined);
    })();
    this.abortForClosePromise = p;
    try {
      await p;
    } finally {
      if (this.abortForClosePromise === p) {
        this.abortForClosePromise = null;
      }
    }
  }

  /** Clear in-memory directive queues & reset idle phase after convergent subtree terminate commits. */
  markClosedSynchronized(): void {
    this.followUpQueue.length = 0;
    this.steerQueue.length = 0;
    this.pendingInterrupt = null;
    this.clearCancelledPartialOutput();
    this.activeTurnId = null;
    this.phaseValue = 'Closed';
    this.wakeIdleWaiters();
  }

  async stopForClose(): Promise<void> {
    const err = new ServiceError('session-closed', 503);
    this.streamAbort?.abort(err);
    this.batchToolsAbort?.abort(err);
    this.turnAbort?.abort(err);
    this.schedulingTurn?.stop();
    this.notifyBoundary();
    await this.compaction.close();
    await this.whenIdle().catch(() => undefined);
    this.clearCancelledPartialOutput();
  }

  wakeIdleWaiters(): void {
    for (const resolve of [...this.idleWaiters]) {
      this.idleWaiters.delete(resolve);
      resolve();
    }
    this.host.onIdleChange?.();
  }

  finishLoopCleanup(loop: Promise<void>): void {
    if (this.loopPromise === loop) {
      this.loopPromise = null;
      this.turnAbort = null;
      this.streamAbort = null;
      this.pinnedCoreSurface = null;
      this.schedulingTurn?.stop();
      this.schedulingTurn = null;
      if (this.pendingInterrupt !== null && Object.keys(this.pendingInterrupt.reduced).length === 0) {
        this.pendingInterrupt = null;
      }
    }
    const latest = this.host.getConversation(this.host.conversationId);
    const shouldDrain =
      latest !== undefined
      && latest.lifecycle === 'idle'
      && !this.host.sessionSignal.aborted
      && this.pendingCancel === null
      && !this.host.isClosing(this.host.conversationId)
      && this.host.isCompatible()
      && (
        this.followUpQueue.length > 0
        || this.steerQueue.length > 0
        || this.pendingInterrupt !== null
        || loadQueuedPendingDirectives(this.host.records, latest.conversationId).length > 0
        || (hasIdleWakeableInbox(this.host.records, latest.conversationId) && !this.hasPendingAskUser())
      );
    if (shouldDrain) {
      // Assign `this.drainPromise` synchronously BEFORE releasing control so `whenIdle()` always awaits it!
      this.scheduleDrain();
      return;
    }
    this.wakeIdleWaiters();
    this.host.onStateChanged?.();
  }

  private launchLoopDetached(turnId: string, requestId: string): void {
    let loop!: Promise<void>;
    loop = runDetachedFromCommitLock(() =>
      this.driveTurn(turnId, requestId, () => this.loopPromise === loop)
        .catch(() => undefined)
        .finally(() => {
          this.finishLoopCleanup(loop);
        }),
    );
    this.loopPromise = loop;
  }

  private restoreResumedTailCandidate(
    cid: string,
    turnId: string,
    prevMessageCount: number,
    activeConv: ConversationRecord,
  ): void {
    if (activeConv.messageCount !== prevMessageCount || activeConv.messageCount <= 0) {
      return;
    }
    const tailRaw = this.host.records.get(messageKey(cid, activeConv.messageCount - 1));
    if (!isJsonObject(tailRaw) || tailRaw.turnId !== turnId) return;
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
      && (!Array.isArray(tailRaw.toolCalls) || tailRaw.toolCalls.length === 0)
      && typeof tailRaw.responseRef === 'string'
    ) {
      this.pendingReplyCandidate = {
        kind: 'reply',
        model: typeof tailRaw.model === 'string' ? tailRaw.model : activeConv.activeBinding.model,
        ...(typeof tailRaw.modelBindingHash === 'string' && tailRaw.modelBindingHash.length > 0
          ? { modelBindingHash: tailRaw.modelBindingHash }
          : {}),
        text: typeof tailRaw.content === 'string' ? tailRaw.content : '',
        blocks: Array.isArray(tailRaw.blocks) ? clone(tailRaw.blocks as ContentBlock[]) : [],
        responseRef: tailRaw.responseRef,
        alreadyCommitted: true,
      };
    }
  }

  startLoop(requestId: string, options?: DriverLoopStartOptions): string {
    const conv = options?.preAppliedConv ?? this.host.getConversation(this.host.conversationId)!;
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }
    const isResuming = options?.resumeExistingTurn === true || conv.lifecycle === 'paused';
    const turnId = (isResuming && conv.activeTurnId !== null) ? conv.activeTurnId : newRef();
    const turnSurface = this.host.getSurface();
    this.pinnedCoreSurface = turnSurface;
    this.activeTurnId = turnId;
    this.activeRequestId = requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
    this.clearCancelledPartialOutput();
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
    const changes: Change[] = [...(options?.preChanges ?? [])];
    const metaBox: { current: SessionMetaRecord | null } = { current: options?.prePendingMeta ?? null };
    let fallbackReason: BindingFallbackReason | undefined = options?.preFallbackReason;
    let activeConv: ConversationRecord = {
      ...conv,
      lifecycle: 'active',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: turnId,
    };
    if (options?.openingDelegation !== undefined) {
      const fb = this.resolveBindingForDriver(activeConv, turnSurface);
      activeConv = fb.conv;
      if (fb.fallbackReason !== undefined) fallbackReason = fb.fallbackReason;
      const { item, record: delRec } = options.openingDelegation;
      const payload = item.delegation!;
      const assignedEvent = buildDelegationAssignedEvent({
        delegationRef: payload.delegationRef,
        fromConversationId: payload.fromConversationId,
        fromTurnId: payload.fromTurnId,
        prompt: payload.prompt ?? '',
        ...(payload.artifactRefs === undefined ? {} : { artifactRefs: payload.artifactRefs }),
        createdAt: stamp,
      });
      const materialized = materializeRuntimeEvents({
        events: [assignedEvent],
        startIndex: activeConv.messageCount,
        turnId,
        requestId,
      });
      for (const msg of materialized) {
        changes.push(messageChange(conv.conversationId, msg));
      }
      activeConv = {
        ...activeConv,
        messageCount: activeConv.messageCount + materialized.length,
      };
      changes.push(
        delegationChange({
          ...delRec,
          status: 'running',
          targetTurnId: turnId,
        }),
      );
      const settled = settleDurableDirectiveChange(this, item.requestId, 'included', stamp);
      if (settled !== null) changes.push(settled);
    } else if (options?.openingDirective !== undefined) {
      if (options.openingDirective.reduced.model === undefined) {
        const profile = turnSurface.profiles.get(activeConv.profileKey);
        const allowed = profile === undefined ? undefined : new Set(profile.models.allowed ?? [profile.models.default]);
        const modelValid =
          profile !== undefined
          && turnSurface.modelCatalog.has(activeConv.activeBinding.model)
          && allowed!.has(activeConv.activeBinding.model);
        if (!modelValid || options.openingDirective.reduced.effort === undefined) {
          const fb = this.resolveBindingForDriver(activeConv, turnSurface);
          activeConv = fb.conv;
          if (fb.fallbackReason !== undefined) fallbackReason = fb.fallbackReason;
        }
      }
      activeConv = applyDirectiveToConv(
        this,
        activeConv,
        options.openingDirective,
        changes,
        activeConv.messageCount,
        stamp,
        turnId,
        metaBox,
        turnSurface.modelCatalog,
      );
      const postFb = this.resolveBindingForDriver(activeConv, turnSurface);
      activeConv = postFb.conv;
      if (postFb.fallbackReason !== undefined) fallbackReason = postFb.fallbackReason;
      const settled = settleDurableDirectiveChange(this, options.openingDirective.requestId, 'included', stamp);
      if (settled !== null) changes.push(settled);
    } else {
      const fb = this.resolveBindingForDriver(activeConv, turnSurface);
      activeConv = fb.conv;
      if (fb.fallbackReason !== undefined) fallbackReason = fb.fallbackReason;
    }
    if (isResuming) {
      this.restoreResumedTailCandidate(conv.conversationId, turnId, conv.messageCount, activeConv);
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
    const extra = options?.buildExtraChanges?.(turnId, activeConv.activeBinding) ?? [];
    if (extra.length > 0) changes.push(...extra);
    const fallbackReasons = fallbackReason === undefined
      ? undefined
      : new Map<string, BindingFallbackReason>([[conv.conversationId, fallbackReason]]);
    this.host.commitChanges(changes, fallbackReasons === undefined ? undefined : { fallbackReasons });
    if (metaBox.current !== null) this.host.adoptMeta(metaBox.current);
    this.host.adoptConversation(activeConv);
    if (isResuming) {
      this.host.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(this.host.records));
    }
    this.host.onStateChanged?.();
    this.launchLoopDetached(turnId, requestId);
    return turnId;
  }

  /** Core 11-phase ReActLoop orchestrator delegating to BoundaryCommit, Sampling, Dispatch, and CompletionGate. */
  async driveTurn(turnId: string, initialRequestId: string, isCurrentLoop?: () => boolean): Promise<void> {
    const ownsLoop = (): boolean => (isCurrentLoop === undefined ? true : isCurrentLoop());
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
      get deadlineAt() {
        const ms = self.quotaTracker.remainingTurnDurationMs(self.host.getConversation(cid)?.activeBinding.turnDurationMs);
        return ms === undefined ? undefined : deadlineAfter(ms);
      },
      onBoundary: wake => this.onBoundary(wake),
      hasBoundary: () => this.hasInterruptiveBoundary() || hasActiveWakeableInbox(this.host.records, cid),
    });
    this.schedulingTurn = schedulingTurn;
    const offHitlQuota = this.quotaTracker.onHitlChange(() => schedulingTurn.notify());

    let currentRequestId = initialRequestId;

    try {
      let overflowRetried = false;
      let skipStepQuota = false;

      while (true) {
        if (signal.aborted || this.pendingCancel !== null) {
          await finalizeCancelledTurn(this, turnId, currentRequestId);
          return;
        }

        // ==================== PHASE: BoundaryCommit ====================
        this.phaseValue = 'BoundaryCommit';
        this.clearCancelledPartialOutput();
        const boundary = await executeBoundaryCommit(this, turnId, currentRequestId);
        if (boundary.kind === 'paused') {
          if (ownsLoop()) this.phaseValue = 'Paused';
          return;
        }
        if (boundary.kind === 'cancelled') {
          await finalizeCancelledTurn(this, turnId, currentRequestId);
          return;
        }
        currentRequestId = boundary.requestId;

        if (this.acceptedContractOutput.hasOutput) {
          const gateRes = await executeCompletionGate(
            this,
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
          const gateRes = await executeCompletionGate(
            this,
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

        const conv = this.host.getConversation(cid)!;
        this.quotaTracker.checkTurnDuration(conv.activeBinding.turnDurationMs);

        let prepared;
        try {
          prepared = await prepareFrozenRequest(this, conv, turnId, currentRequestId, schedulingTurn, schedulingEnabled, signal);
        } catch (error) {
          if (this.pendingInterrupt !== null && !signal.aborted && this.pendingCancel === null) {
            skipStepQuota = false;
            continue;
          }
          throw error;
        }

        // ==================== PHASE: Sampling ====================
        const sampling = await executeSamplingPhase(this, {
          conv,
          turnId,
          prepared,
          schedulingTurn,
          schedulingEnabled,
          signal,
          overflowRetried,
          skipStepQuota,
        });
        skipStepQuota = false;
        if (sampling.kind === 'retry-overflow') {
          overflowRetried = true;
          skipStepQuota = true;
          continue;
        }
        if (sampling.kind === 'retry-boundary') {
          overflowRetried = sampling.overflowRetried;
          continue;
        }
        if (sampling.kind === 'cancelled') {
          await finalizeCancelledTurn(this, turnId, currentRequestId);
          return;
        }
        overflowRetried = sampling.overflowRetried;

        const { completedRequest, sampleResult, completedBlocks } = sampling;

        // ==================== BRANCH: Tool Calls vs CompletionGate ====================
        if (sampleResult.stop === 'tools') {
          if (!sampleResult.toolCalls || sampleResult.toolCalls.length === 0) {
            throw invalidStreamError('empty-tool-stop');
          }
          await executeToolBatch(this, {
            turnId,
            requestId: currentRequestId,
            responseRef: completedRequest.requestRef,
            assistantModel: completedRequest.model,
            ...(completedRequest.modelBindingHash === undefined
              ? {}
              : { assistantModelBindingHash: completedRequest.modelBindingHash }),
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

        const replyCandidate: ReplyCandidate = {
          kind: 'reply',
          model: completedRequest.model,
          ...(completedRequest.modelBindingHash === undefined
            ? {}
            : { modelBindingHash: completedRequest.modelBindingHash }),
          text: sampleResult.text,
          blocks: completedBlocks,
          responseRef: completedRequest.requestRef,
        };
        this.pendingReplyCandidate = replyCandidate;
        const gateRes = await executeCompletionGate(
          this,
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
        await finalizeCancelledTurn(this, turnId, currentRequestId);
        return;
      }
      const mapped = error instanceof ServiceError && error.code === 'deadline'
        ? new ServiceError('turn-duration-exceeded', 408)
        : error;
      await finalizeFailedTurn(this, turnId, currentRequestId, mapped);
    } finally {
      offHitlQuota();
      this.host.sessionSignal.removeEventListener('abort', onSessionAbort);
      if (ownsLoop()) {
        if (this.host.getConversation(cid)?.lifecycle === 'closed') {
          this.host.backgroundTasks.stopConversation(cid);
          void this.compaction.close();
        } else {
          this.host.backgroundTasks.stopTurn(cid, turnId);
        }
      }
    }
  }
}
