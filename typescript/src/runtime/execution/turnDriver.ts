/** Unified 11-phase ReActLoop & 5-lane ToolScheduler orchestrator for one Conversation (Layers 1–5). */
import type { ProfileDefinition } from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import { invalidStreamError } from '../../llm/transportDiagnostics.js';
import type { ContentBlock } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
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
  turnChange,
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
  type ReActPhase,
  type SessionMetaRecord,
  type TurnRecord,
} from '../../records/conversation.js';
import type { Change } from '../../storage/journal.js';
import {
  runDetachedFromCommitLock,
  type HostSurfaceSnapshot,
} from '../../surface/snapshot.js';
import { newRef } from '../../util/ids.js';
import { clone, isJsonObject } from '../../util/json.js';
import { deadlineAfter, now } from '../../util/time.js';
import { cancelQueuedInboxChanges, hasActiveWakeableInbox, hasIdleWakeableInbox } from '../collaboration/inbox.js';
import {
  CompactionCoordinator,
  type CompactionExplicitFlags,
  type CompactionOutcome,
  type CompactionRunOptions,
} from './compaction.js';
import type { ContextBudgetSnapshot } from '../context/request.js';
import type { AssembledCapabilities } from '../context/selection.js';
import { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import type { SidebandSnapshot } from '../sideband.js';
import { errorContent } from '../tools/projection.js';
import { callChange, parseCall, type CallRecord } from '../tools/records.js';
import {
  applyDirectiveToConv,
  assembleDriverCapabilities,
  captureDriverSidebandSnapshot,
  computeDriverContextBudget,
  executeBoundaryCommit,
  hasDirectiveMessage,
  prepareFrozenRequest,
  reclaimDurableDirectivesChanges,
  resolveEffectiveTurnSurface,
  settleDurableDirectiveChange,
  toPendingDirectiveRecord,
} from './boundary.js';
import { executeToolBatch } from './dispatch.js';
import { TurnQuotaTracker } from './quotas.js';
import {
  resumeDriverRecoveredPendingInteractions,
  type RecoveredPendingInteraction,
} from './recovery.js';
import { executeSamplingPhase } from './sampling.js';
import {
  executeCompletionGate,
  finalizeCancelledTurn,
  finalizeFailedTurn,
} from './settle.js';
import type {
  DriverExecutionContext,
  PendingCancelState,
  PendingDirectiveItem,
  ReducedBehaviorSet,
  ReplyCandidate,
  TurnDriverHost,
} from './types.js';

export type { PendingDirectiveItem, TurnDriverHost };

/** Single-actor driver orchestrating the 11-phase ReActLoop & 5-lane ToolScheduler for one Conversation. */
export class ConversationTurnDriver implements DriverExecutionContext {
  phaseValue: ReActPhase = 'Idle';
  activeTurnId: string | null = null;
  activeRequestId: string | null = null;
  loopPromise: Promise<void> | null = null;
  drainPromise: Promise<void> | null = null;
  private drainNeedsRescan = false;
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

  constructor(readonly host: TurnDriverHost) {
    this.compaction = new CompactionCoordinator(ev => this.host.onCompactionEvent?.(ev));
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

    const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    for (const rec of durableQueued) {
      if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
    }
    if (this.loopPromise === null) {
      this.followUpQueue.length = 0;
      this.steerQueue.length = 0;
      this.pendingInterrupt = null;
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

  get isDraining(): boolean {
    return this.drainPromise !== null;
  }

  private hasPendingAskUser(): boolean {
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

  /** Enqueue a non-interruptive config-only `steer` directive during an active turn (`conversations.configure` / `conversation_configure`).
   *  Persists a durable `PendingDirective(steer)` and queues it for the next safe `BoundaryCommit` WITHOUT triggering interruptive wakeup. */
  enqueueConfigSteer(item: PendingDirectiveItem): void {
    const stamp = now();
    this.host.commitChanges([
      pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp)),
    ]);
    this.steerQueue.push(item);
  }

  /** Enqueue a config-only `followUp` directive at FIFO tail behind existing message-bearing `followUp` directives in `idle` state. */
  enqueueConfigFollowUp(item: PendingDirectiveItem): void {
    const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    for (const rec of durableQueued) {
      if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
    }
    if (this.followUpQueue.length === 0 && durableQueued.length > 0) {
      this.syncFromRecord();
    }
    const stamp = now();
    this.host.commitChanges([
      pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp)),
    ]);
    this.followUpQueue.push(item);
    if (!this.host.sessionSignal.aborted && this.pendingCancel === null && this.host.isCompatible()) {
      this.scheduleDrain();
    }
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

  assembleCapabilities(conv?: ConversationRecord, surfaceOverride?: HostSurfaceSnapshot): AssembledCapabilities {
    return assembleDriverCapabilities(this, conv, surfaceOverride);
  }

  captureSidebandSnapshot(): SidebandSnapshot {
    return captureDriverSidebandSnapshot(this);
  }

  currentContextBudget(): ContextBudgetSnapshot {
    return computeDriverContextBudget(this);
  }

  private applyIdleBindingOnly(
    conv: ConversationRecord,
    item: PendingDirectiveItem,
    leadingChanges: readonly Change[],
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { lifecycle: 'idle'; binding: ActiveBinding } {
    const stamp = now();
    const changes: Change[] = [...leadingChanges];
    const metaBox: { current: SessionMetaRecord | null } = { current: null };
    const updatedConv: ConversationRecord = {
      ...applyDirectiveToConv(
        this,
        conv,
        item,
        changes,
        conv.messageCount,
        stamp,
        undefined,
        metaBox,
        this.host.getSurface().modelCatalog,
      ),
      lifecycle: 'idle',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: null,
    };
    const applied = { lifecycle: 'idle' as const, binding: updatedConv.activeBinding };
    const extra = buildExtraChanges?.(applied) ?? [];
    changes.push(conversationChange(updatedConv), ...extra);
    this.host.commitChanges(changes, { safePoint: true });
    if (metaBox.current !== null) this.host.adoptMeta(metaBox.current);
    this.host.adoptConversation(updatedConv);
    this.phaseValue = 'Idle';
    this.host.onStateChanged?.();
    return applied;
  }

  /** Enqueue a validated `followUp` directive.
   *  - When `idle` and no durable queued directives exist: binding-only updates `activeBinding` in-place staying `idle`
   *    (zero ghost turns); message-bearing opens a new Turn.
   *  - When `idle` and durable queued directives already exist: appends behind queue (strict FIFO) and triggers drain.
   *  - When `paused`: resumes paused turn (even if binding-only). */
  submitFollowUp(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }

    const maxQueued = this.activeProfile().limits.maxQueuedInputs;
    if (this.loopPromise !== null) {
      if (maxQueued !== undefined && this.followUpQueue.length >= maxQueued) {
        throw new ServiceError('queue-full', 429, { limit: maxQueued });
      }
      const stamp = now();
      const applied = {
        ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }),
        lifecycle: 'active' as const,
        binding: item.nextBinding,
      };
      const extra = buildExtraChanges?.(applied) ?? [];
      this.host.commitChanges([
        pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp)),
        ...extra,
      ]);
      this.followUpQueue.push(item);
      return applied;
    }

    if (conv.lifecycle === 'idle') {
      const durableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
      if (this.followUpQueue.length > 0 || durableQueued.length > 0) {
        const queuedFollowUpCount = Math.max(
          this.followUpQueue.length,
          durableQueued.filter(rec => rec.control === 'followUp').length,
        );
        if (maxQueued !== undefined && queuedFollowUpCount >= maxQueued) {
          throw new ServiceError('queue-full', 429, { limit: maxQueued });
        }
        for (const rec of durableQueued) {
          if (rec.order > this.nextDirectiveOrder) this.nextDirectiveOrder = rec.order;
        }
        if (this.followUpQueue.length === 0 && durableQueued.length > 0) {
          this.syncFromRecord();
        }
        const stamp = now();
        const applied = { lifecycle: 'idle' as const, binding: item.nextBinding };
        const extra = buildExtraChanges?.(applied) ?? [];
        this.host.commitChanges([
          pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp)),
          ...extra,
        ]);
        this.followUpQueue.push(item);
        if (!this.host.sessionSignal.aborted && this.pendingCancel === null && this.host.isCompatible()) {
          this.scheduleDrain();
        }
        return applied;
      }

      if (!hasDirectiveMessage(item.reduced)) {
        return this.applyIdleBindingOnly(conv, item, [], buildExtraChanges);
      }
    }

    const resumeExisting = conv.lifecycle === 'paused';
    let appliedBinding: ActiveBinding | undefined;
    const turnId = this.startLoop(item.requestId, {
      resumeExistingTurn: resumeExisting,
      openingDirective: item,
      buildExtraChanges: (tid, binding) => {
        appliedBinding = binding;
        return buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [];
      },
    });
    return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
  }

  /** Stage a validated `steer` directive.
   *  - When `idle` and binding-only: updates `activeBinding` in-place staying `idle` (zero ghost turns).
   *  - When `paused` or message-bearing on `idle`: starts/resumes a Turn. */
  submitSteer(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; binding?: ActiveBinding } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }

    if (this.loopPromise === null) {
      if (conv.lifecycle === 'idle' && !hasDirectiveMessage(item.reduced)) {
        return this.applyIdleBindingOnly(conv, item, [], buildExtraChanges);
      }
      const resumeExisting = conv.lifecycle === 'paused';
      let appliedBinding: ActiveBinding | undefined;
      const turnId = this.startLoop(item.requestId, {
        resumeExistingTurn: resumeExisting,
        openingDirective: item,
        buildExtraChanges: (tid, binding) => {
          appliedBinding = binding;
          return buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [];
        },
      });
      return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
    }

    const stamp = now();
    const applied = {
      ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }),
      lifecycle: 'active' as const,
      binding: item.nextBinding,
    };
    const extra = buildExtraChanges?.(applied) ?? [];
    this.host.commitChanges([
      pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp)),
      ...extra,
    ]);
    this.steerQueue.push(item);
    if (hasDirectiveMessage(item.reduced)) {
      this.notifyBoundary();
    }
    return applied;
  }

  /** Apply an `interrupt` directive. */
  submitInterrupt(
    item: PendingDirectiveItem,
    buildExtraChanges?: (applied: {
      turnId?: string;
      lifecycle: ConversationRecord['lifecycle'];
      pauseReason?: PauseReason;
      binding?: ActiveBinding;
    }) => readonly Change[],
  ): { turnId?: string; lifecycle: ConversationRecord['lifecycle']; pauseReason?: PauseReason; binding?: ActiveBinding } {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404);
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }

    const stamp = now();
    const reclaimChanges: Change[] = item.reclaimQueuedInputs === true
      ? reclaimDurableDirectivesChanges(this, true, stamp)
      : [];
    if (item.reclaimQueuedInputs === true) {
      this.followUpQueue.length = 0;
    }

    const isEmpty = Object.keys(item.reduced).length === 0;
    if (this.loopPromise === null) {
      if (isEmpty) {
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
      if (conv.lifecycle === 'idle' && !hasDirectiveMessage(item.reduced)) {
        const preparedHitl = item.cancelRunningTools === true
          ? this.host.interactions.prepareCancelForConversations(new Set([this.host.conversationId]), 'directive-interrupted')
          : { changes: [] as Change[], cancelled: [] };
        const result = this.applyIdleBindingOnly(
          conv,
          item,
          [...preparedHitl.changes, ...reclaimChanges],
          buildExtraChanges,
        );
        if (preparedHitl.cancelled.length > 0) this.host.interactions.adoptCancelled(preparedHitl.cancelled);
        return result;
      }
      const resumeExisting = conv.lifecycle === 'paused';
      let appliedBinding: ActiveBinding | undefined;
      const turnId = this.startLoop(item.requestId, {
        resumeExistingTurn: resumeExisting,
        openingDirective: item,
        buildExtraChanges: (tid, binding) => {
          appliedBinding = binding;
          return [...reclaimChanges, ...(buildExtraChanges?.({ turnId: tid, lifecycle: 'active', binding }) ?? [])];
        },
      });
      return { turnId, lifecycle: 'active', ...(appliedBinding === undefined ? {} : { binding: appliedBinding }) };
    }

    const applied = {
      ...(this.activeTurnId === null ? {} : { turnId: this.activeTurnId }),
      lifecycle: (isEmpty ? 'paused' : 'active') as ConversationRecord['lifecycle'],
      ...(isEmpty ? { pauseReason: 'user_interrupt' as const } : {}),
      binding: item.nextBinding,
    };
    const extra = buildExtraChanges?.(applied) ?? [];
    const preparedHitl = item.cancelRunningTools === true
      ? this.host.interactions.prepareCancelForConversations(new Set([this.host.conversationId]), 'directive-interrupted')
      : { changes: [] as Change[], cancelled: [] };
    const commitBatch: Change[] = [
      ...preparedHitl.changes,
      ...reclaimChanges,
      ...(isEmpty ? [] : [pendingDirectiveChange(toPendingDirectiveRecord(this, item, 'queued', stamp))]),
      ...extra,
    ];
    if (commitBatch.length > 0) this.host.commitChanges(commitBatch);
    if (preparedHitl.cancelled.length > 0) this.host.interactions.adoptCancelled(preparedHitl.cancelled);

    this.pendingInterrupt = item;
    runDetachedFromCommitLock(() => {
      this.streamAbort?.abort(new ServiceError('directive-interrupted'));
      if (item.cancelRunningTools === true) {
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

  /** Apply a `cancel` directive on this conversation (aborts stream + tools + turns + optionally closes). */
  async submitCancel(
    requestId: string,
    closeConversation: boolean,
    buildExtraChanges?: (conv: ConversationRecord) => readonly Change[],
    reclaimQueuedInputs = true,
  ): Promise<{ cancelledInteractions: number }> {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined || this.host.isClosing(this.host.conversationId)) {
      return { cancelledInteractions: 0 };
    }

    const cancelState: PendingCancelState = {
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
      this.streamAbort?.abort(new ServiceError('cancelled'));
      this.batchToolsAbort?.abort(new ServiceError('cancelled'));
      this.turnAbort?.abort(new ServiceError('cancelled'));
      this.schedulingTurn?.stop();
      this.notifyBoundary();
      await this.loopPromise.catch(() => undefined);
    }

    if (!cancelState.extraCommitted) {
      await this.host.runWithCommitLock(async () => {
        const latest = this.host.getConversation(this.host.conversationId);
        if (latest === undefined || this.host.isClosing(this.host.conversationId)) {
          return;
        }
        const stamp = now();
        const prepared = this.host.interactions.prepareCancelForConversations(
          new Set([this.host.conversationId]),
          'conversation-cancelled',
        );
        const reclaimChanges = reclaimDurableDirectivesChanges(this, reclaimQueuedInputs, stamp);
        const changes: Change[] = [...prepared.changes, ...reclaimChanges];
        let nextConv = latest;
        if (latest !== undefined && latest.lifecycle !== 'closed') {
          const metaView = getBranchMetaView(this.host.records);
          const runningCalls: CallRecord[] = [];
          if (metaView !== undefined) {
            for (const slot of metaView.calls(this.host.conversationId)) {
              if (slot.meta.status !== 'running') continue;
              const raw = this.host.records.get(`call:${slot.meta.callRef}`);
              if (!isJsonObject(raw)) continue;
              const call = parseCall(slot.meta.callRef, raw);
              if (call.conversationId === this.host.conversationId && call.status === 'running') {
                runningCalls.push(call);
              }
            }
          } else {
            for (const key of this.host.records.keys()) {
              if (!key.startsWith('call:')) continue;
              const raw = this.host.records.get(key);
              if (!isJsonObject(raw)) continue;
              const callRef = key.slice('call:'.length);
              const call = parseCall(callRef, raw);
              if (call.conversationId === this.host.conversationId && call.status === 'running') {
                runningCalls.push(call);
              }
            }
          }
          let msgCursor = latest.messageCount;
          if (runningCalls.length > 0) {
            const pairedRefs = new Set<string>();
            const callIdByRef = new Map<string, string>();
            if (metaView !== undefined) {
              const runningRefSet = new Set(runningCalls.map(c => c.callRef));
              const slots = metaView.messagesForConversation(this.host.conversationId);
              for (const slot of slots) {
                if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string') {
                  pairedRefs.add(slot.meta.callRef);
                }
              }
              for (const slot of slots) {
                const refs = slot.meta.assistantToolCallRefs;
                if (slot.meta.role !== 'assistant' || refs === undefined || !refs.some(r => runningRefSet.has(r))) continue;
                const key = messageKey(this.host.conversationId, slot.meta.index);
                const rawMsg = this.host.records.get(key);
                if (rawMsg === undefined) continue;
                const msg = parseStoredMessage(key, this.host.conversationId, rawMsg);
                for (const tc of msg.toolCalls ?? []) callIdByRef.set(tc.callRef, tc.id);
              }
            } else {
              const existingMsgs = loadConversationMessages(this.host.records, this.host.conversationId);
              for (const msg of existingMsgs) {
                if (msg.role === 'assistant') {
                  for (const tc of msg.toolCalls ?? []) callIdByRef.set(tc.callRef, tc.id);
                } else if (msg.role === 'tool' && msg.callRef) {
                  pairedRefs.add(msg.callRef);
                }
              }
            }
            for (const call of runningCalls) {
              const callRef = call.callRef;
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
                const callId = callIdByRef.get(callRef) ?? call.callId ?? call.schedule?.callId ?? callRef;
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
          }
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
          let nextMeta: SessionMetaRecord | null = null;
          if (shouldClose) {
            if (!reclaimQueuedInputs) {
              changes.push(...reclaimDurableDirectivesChanges(this, true, stamp));
            }
            changes.push(...cancelQueuedInboxChanges(this.host.records, this.host.conversationId, stamp));
            this.followUpQueue.length = 0;
            this.steerQueue.length = 0;
            this.pendingInterrupt = null;
            nextMeta = maybeResetForegroundOnClose(this.host.getSessionMeta(), new Set([this.host.conversationId]));
            if (nextMeta !== null) {
              changes.push(sessionMetaChange(nextMeta));
            }
          }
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
              ...(shouldClose ? { stagedBackfills: [], closedAt: stamp } : {}),
            };
            changes.push(conversationChange(nextConv));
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
          if (nextMeta !== null) {
            this.host.adoptMeta(nextMeta);
          }
          if (nextConv !== undefined && nextConv !== latest) {
            this.host.adoptConversation(nextConv);
            this.activeTurnId = null;
            this.phaseValue = nextConv.lifecycle === 'closed' ? 'Closed' : 'Idle';
            if (nextConv.lifecycle === 'idle') this.quotaTracker.reset();
          }
        } else {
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
        }
      });
    }

    if (this.host.getConversation(this.host.conversationId)?.lifecycle === 'closed') {
      this.host.backgroundTasks.stopConversation(this.host.conversationId);
      void this.compaction.close();
    }

    const cancelledInteractions = this.lastCancelledInteractions;
    this.pendingCancel = null;
    this.host.onStateChanged?.();
    this.wakeIdleWaiters();
    return { cancelledInteractions };
  }

  /** Synchronously schedule post-turn / idle FIFO queue drain with tracked `drainPromise` (awaited by `whenIdle()`). */
  scheduleDrain(): void {
    if (this.drainPromise !== null) {
      this.drainNeedsRescan = true;
      return;
    }
    let p!: Promise<void>;
    p = runDetachedFromCommitLock(async () => {
      try {
        do {
          this.drainNeedsRescan = false;
          await this.host.runWithCommitLock(async () => {
            this.drainFollowUpsLocked();
          });
        } while (
          this.drainNeedsRescan
          && this.loopPromise === null
          && !this.host.sessionSignal.aborted
          && this.pendingCancel === null
        );
      } catch {
        // Isolate background drain errors from unhandledRejection.
      } finally {
        if (this.drainPromise === p) {
          this.drainPromise = null;
        }
        if (this.loopPromise === null && this.drainPromise === null) {
          this.wakeIdleWaiters();
        }
      }
    });
    this.drainPromise = p;
  }

  /** Atomically drain leading binding-only queued directives in FIFO order inside an already-held `commitMutex`.
   *  - Consecutive leading binding-only directives apply sequentially onto `activeBinding` without launching ghost turns.
   *  - If followed by a `message` directive: opens ONE single Turn with all merged bindings.
   *  - Else if a `wake: 'always'` queued inbox exists (and no pending `ask_user`): opens ONE inbox Turn with merged bindings.
   *  - Else if `absorbedCount > 0`: stays `idle`, commits with `{ safePoint: true }` (`pointReady`-gated), zero turn events. */
  drainFollowUpsLocked(): string | null {
    if (
      this.loopPromise !== null
      || this.host.sessionSignal.aborted
      || this.pendingCancel !== null
      || this.host.isClosing(this.host.conversationId)
    ) {
      return null;
    }
    if (!this.host.isCompatible()) {
      return null;
    }
    const fresh = this.host.getConversation(this.host.conversationId);
    if (fresh === undefined || fresh.lifecycle !== 'idle') {
      return null;
    }

    const rawDurableQueued = loadQueuedPendingDirectives(this.host.records, this.host.conversationId);
    const durableQueued = [
      ...rawDurableQueued.filter(rec => rec.control !== 'followUp'),
      ...rawDurableQueued.filter(rec => rec.control === 'followUp'),
    ];
    const stamp = now();
    const catalog = this.host.getSurface().modelCatalog;
    let updConv: ConversationRecord = fresh;
    const metaBox: { current: SessionMetaRecord | null } = { current: null };
    const changes: Change[] = [];
    let absorbedCount = 0;
    let nextMessageItem: PendingDirectiveItem | null = null;
    const settledRequestIds = new Set<string>();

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
      if (!hasDirectiveMessage(item.reduced)) {
        if (Object.keys(item.reduced).length > 0) {
          updConv = {
            ...applyDirectiveToConv(
              this,
              updConv,
              item,
              changes,
              updConv.messageCount,
              stamp,
              undefined,
              metaBox,
              catalog,
            ),
            lifecycle: 'idle',
            pauseReason: undefined,
            pauseNote: undefined,
            activeTurnId: null,
          };
        }
        changes.push(pendingDirectiveChange({ ...rec, status: 'included', settledAt: stamp }));
        settledRequestIds.add(rec.requestId);
        absorbedCount += 1;
        continue;
      }
      nextMessageItem = item;
      settledRequestIds.add(rec.requestId);
      break;
    }

    if (nextMessageItem !== null) {
      const turnId = this.startLoop(nextMessageItem.requestId, {
        openingDirective: nextMessageItem,
        preAppliedConv: updConv,
        preChanges: changes,
        prePendingMeta: metaBox.current,
      });
      this.pruneSettledQueues(settledRequestIds);
      return turnId;
    }

    const canWakeInbox = hasIdleWakeableInbox(this.host.records, fresh.conversationId) && !this.hasPendingAskUser();
    if (canWakeInbox) {
      const turnId = this.startLoop(newRef(), {
        preAppliedConv: updConv,
        preChanges: changes,
        prePendingMeta: metaBox.current,
      });
      this.pruneSettledQueues(settledRequestIds);
      return turnId;
    }

    if (absorbedCount > 0) {
      changes.push(conversationChange(updConv));
      this.host.commitChanges(changes, { safePoint: true });
      if (metaBox.current !== null) this.host.adoptMeta(metaBox.current);
      this.host.adoptConversation(updConv);
      this.phaseValue = 'Idle';
      this.pruneSettledQueues(settledRequestIds);
      this.host.onStateChanged?.();
      return null;
    }

    // No durable queued directives and no wakeable inbox: ensure stale in-memory queues match durable state.
    this.followUpQueue.length = 0;
    this.steerQueue.length = 0;
    this.pendingInterrupt = null;
    return null;
  }

  /** Auto-wake an `idle` conversation, wake a `Paused` conversation, or drain recovered queued directives. */
  wakeForPendingWork(
    reason: 'inbox' | 'resume' | 'queued',
    options?: {
      readonly requestId?: string;
      readonly buildExtraChanges?: (turnId: string) => readonly Change[];
    },
  ): string | null {
    const conv = this.host.getConversation(this.host.conversationId);
    if (conv === undefined || conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) return null;
    if (this.loopPromise !== null) {
      this.notifyBoundary();
      return this.activeTurnId;
    }
    if (reason === 'inbox' && conv.lifecycle !== 'idle') return null;
    if (reason === 'queued') {
      return this.drainFollowUpsLocked();
    }
    if (reason === 'resume') {
      if (conv.lifecycle === 'paused') {
        return this.startLoop(newRef(), { resumeExistingTurn: true });
      }
      if (conv.lifecycle === 'idle') {
        return this.drainFollowUpsLocked();
      }
      return null;
    }
    return this.startLoop(options?.requestId ?? newRef(), {
      resumeExistingTurn: false,
      ...(options?.buildExtraChanges === undefined ? {} : { buildExtraChanges: tid => options.buildExtraChanges!(tid) }),
    });
  }

  resumeRecoveredPendingInteractions(items: readonly RecoveredPendingInteraction[]): void {
    resumeDriverRecoveredPendingInteractions(this, items);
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

  /** Serialized quiesce for convergent subtree close: aborts in-flight turn/stream/tools/compaction and clears memory queues. */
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

  /** Clear in-memory directive queues & reset idle phase after convergent subtree close commits. */
  markClosedSynchronized(): void {
    this.followUpQueue.length = 0;
    this.steerQueue.length = 0;
    this.pendingInterrupt = null;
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
  }

  private wakeIdleWaiters(): void {
    for (const resolve of [...this.idleWaiters]) {
      this.idleWaiters.delete(resolve);
      resolve();
    }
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

  private startLoop(
    requestId: string,
    options?: {
      readonly resumeExistingTurn?: boolean;
      readonly openingDirective?: PendingDirectiveItem;
      readonly preAppliedConv?: ConversationRecord;
      readonly preChanges?: readonly Change[];
      readonly prePendingMeta?: SessionMetaRecord | null;
      readonly buildExtraChanges?: (turnId: string, binding: ActiveBinding) => readonly Change[];
    },
  ): string {
    const conv = options?.preAppliedConv ?? this.host.getConversation(this.host.conversationId)!;
    if (conv.lifecycle === 'closed' || this.host.isClosing(this.host.conversationId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: this.host.conversationId });
    }
    const isResuming = options?.resumeExistingTurn === true || conv.lifecycle === 'paused';
    const turnId = (isResuming && conv.activeTurnId !== null) ? conv.activeTurnId : newRef();
    this.pinnedCoreSurface = this.host.getSurface();
    this.activeTurnId = turnId;
    this.activeRequestId = requestId;
    this.turnAbort = new AbortController();
    this.acceptedContractOutput = { hasOutput: false, value: undefined };
    this.pendingReplyCandidate = null;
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
    let activeConv: ConversationRecord = {
      ...conv,
      lifecycle: 'active',
      pauseReason: undefined,
      pauseNote: undefined,
      activeTurnId: turnId,
    };
    if (options?.openingDirective !== undefined) {
      activeConv = applyDirectiveToConv(
        this,
        activeConv,
        options.openingDirective,
        changes,
        activeConv.messageCount,
        stamp,
        turnId,
        metaBox,
        this.pinnedCoreSurface.modelCatalog,
      );
      const settled = settleDurableDirectiveChange(this, options.openingDirective.requestId, 'included', stamp);
      if (settled !== null) changes.push(settled);
    }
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
    this.host.commitChanges(changes);
    if (metaBox.current !== null) this.host.adoptMeta(metaBox.current);
    this.host.adoptConversation(activeConv);
    this.host.onStateChanged?.();

    let loop!: Promise<void>;
    loop = runDetachedFromCommitLock(() =>
      this.driveTurn(turnId, requestId)
        .catch(() => undefined)
        .finally(() => {
          this.finishLoopCleanup(loop);
        }),
    );

    this.loopPromise = loop;
    return turnId;
  }

  /** Core 11-phase ReActLoop orchestrator delegating to BoundaryCommit, Sampling, Dispatch, and CompletionGate. */
  async driveTurn(turnId: string, initialRequestId: string): Promise<void> {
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
        const boundary = await executeBoundaryCommit(this, turnId, currentRequestId);
        if (boundary.kind === 'paused') {
          this.phaseValue = 'Paused';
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
      if (this.host.getConversation(cid)?.lifecycle === 'closed') {
        this.host.backgroundTasks.stopConversation(cid);
        void this.compaction.close();
      } else {
        this.host.backgroundTasks.stopTurn(cid, turnId);
      }
    }
  }
}
