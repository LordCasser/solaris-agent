/** Shared execution driver types, ports, phase context interface, and abort-racing utility. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { ModelRetryOptions, ProfileDefinition } from '../../definitions/profile.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import type { AttemptObservation } from '../../llm/attempt.js';
import type {
  ContentBlock,
  ProviderProtocol,
  StoredMessagePart,
} from '../../llm/types.js';
import type { Change } from '../../records/change.js';
import type {
  ActiveBinding,
  CompactionViewRecord,
  ConversationRecord,
  PendingDelegationPayload,
  ReActPhase,
  SessionMetaRecord,
} from '../../records/conversation.js';
import type { HostSurfaceSnapshot, ModelBinding } from '../../surface/snapshot.js';
import type { BindingFallbackPolicy, BindingFallbackReason } from '../../surface/bindingFallback.js';
import type { SessionOverridesPair } from '../../surface/toolPool.js';
import type { CloseSubtreeResult } from '../collaboration/close.js';
import type { ConfigureToolResult } from '../collaboration/configure.js';
import type { DelegateArguments, DelegateResult } from '../collaboration/delegate.js';
import type { ObserveItem } from '../collaboration/observe.js';
import type { SpawnArguments } from '../collaboration/spawn.js';
import type { DependencyWaitGraph } from '../collaboration/waitGraph.js';
import type { AssembledCapabilities } from '../context/selection.js';
import type { InteractionChannelImpl } from '../interaction.js';
import type { BackgroundTasks } from '../scheduler/background.js';
import type { SchedulingTurn } from '../scheduler/schedulingTurn.js';
import type { AttemptRetryWatchEvent } from '../modelRetry.js';
import type { SidebandOutcome, SidebandPort, SidebandSpec } from '../sideband.js';
import type { CallRecord } from '../tools/records.js';
import type {
  CompactionCoordinator,
  CompactionLifecycleEvent,
  CompactionRunOptions,
} from './compaction.js';
import type { TurnQuotaTracker } from './quotas.js';

export type DirectiveControl = 'followUp' | 'steer' | 'interrupt' | 'cancel';

export type ReducedBehaviorSet = {
  readonly message?: string;
  readonly messageParts?: readonly StoredMessagePart[];
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
  readonly instructionPreset?: string | null;
  readonly settlePreset?: string | null;
  readonly tools?: readonly string[] | null;
  readonly allowAskUser?: boolean;
  readonly skills?: readonly string[];
  readonly turnDurationMs?: number | null;
  readonly maxSessionTokens?: number | null;
};

export type PendingDirectiveItem = {
  readonly requestId: string;
  readonly control: DirectiveControl;
  readonly reduced: ReducedBehaviorSet;
  readonly nextBinding: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
  readonly delegation?: PendingDelegationPayload;
  readonly closeConversation?: boolean;
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly discardUncommittedDraft?: boolean;
};

export type PendingCancelState = {
  requestId: string;
  closeConversation: boolean;
  reclaimQueuedInputs: boolean;
  buildExtraChanges?: (conv: ConversationRecord) => readonly Change[];
  extraCommitted?: boolean;
};

export type ReplyCandidate = {
  readonly kind: 'reply';
  readonly model: string;
  readonly modelBindingHash?: string;
  readonly text: string;
  readonly blocks: ContentBlock[];
  readonly responseRef: string;
  readonly alreadyCommitted?: boolean;
};

export type CompletionCandidate =
  | ReplyCandidate
  | { readonly kind: 'contract'; readonly output: unknown };

export type BatchEntry = {
  readonly callRef: string;
  readonly callId: string;
  readonly name: string;
  readonly rawArguments: string;
  readonly persistedRawArguments: string;
  readonly isOversized: boolean;
  readonly def: ToolDefinition | undefined;
  readonly expectedFingerprint?: string;
};

export type BatchTerminalEntry = {
  readonly content: string;
  readonly isError: boolean;
  readonly parts?: readonly StoredMessagePart[];
};

export type CallTerminalUpdate = {
  readonly status: CallRecord['status'];
  readonly content: string;
  readonly isError: boolean;
  readonly parts?: readonly StoredMessagePart[];
  readonly prepared?: unknown;
  readonly evidence?: CallRecord['evidence'];
  readonly continuation?: CallRecord['continuation'];
  readonly error?: CallRecord['error'];
  readonly discovery?: CallRecord['discovery'];
  readonly producerCallRef?: string;
  readonly recallRequestRef?: string;
  readonly interactionId?: string;
  readonly dispatchStarted?: boolean;
  readonly effectUncertain?: boolean;
};

export type BuiltinToolOutcome = {
  readonly content: string;
  readonly evidence?: CallRecord['evidence'];
  readonly continuation?: CallRecord['continuation'];
  readonly discovery?: CallRecord['discovery'];
  readonly producerCallRef?: string;
  readonly recallRequestRef?: string;
};

export type CommitCallTerminalFn = (entry: BatchEntry, update: CallTerminalUpdate) => Promise<void>;
export type FailCallImmediatelyFn = (
  entry: BatchEntry,
  code: string,
  message: string,
  details?: Record<string, unknown>,
) => void;
export type MakeCancelQueuedFn = (
  entry: BatchEntry,
  prepared: unknown,
  resolve: () => void,
  cleanup?: () => void,
) => () => void;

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
  readonly bindingFallback: BindingFallbackPolicy;
  readonly getOverrides: () => SessionOverridesPair;
  readonly isCompatible: () => boolean;
  readonly acquireToolLease: (def: ToolDefinition) => () => void;
  readonly hasAnyDescendants: () => boolean;
  readonly isClosing: (cid?: string) => boolean;
  readonly getConversation: (cid?: string) => ConversationRecord | undefined;
  readonly currentSeq: () => number;
  readonly getSessionMeta: () => SessionMetaRecord;
  readonly getActiveCompactionView: (cid: string) => CompactionViewRecord | null;
  readonly getAllCompactionViews: (cid: string) => readonly CompactionViewRecord[];
  readonly getConfirmedSessionTokensLowerBound: () => number;
  readonly resolveSecret: (provider: ModelBinding['provider']) => Promise<string>;
  readonly commitChanges: (
    changes: readonly Change[],
    options?: { readonly safePoint?: boolean; readonly fallbackReasons?: ReadonlyMap<string, BindingFallbackReason> },
  ) => number;
  readonly runWithCommitLock: <T>(fn: () => Promise<T>) => Promise<T>;
  readonly adoptConversation: (record: ConversationRecord) => void;
  readonly adoptMeta: (meta: SessionMetaRecord) => void;
  readonly hasPendingAskUser: (cid: string) => boolean;
  readonly isDescendant: (ancestorId: string, targetId: string) => boolean;
  readonly spawnChild: (
    parentId: string,
    turnId: string,
    callRef: string,
    args: SpawnArguments,
    signal: AbortSignal,
  ) => Promise<{ conversation: ConversationRecord; turnId?: string; delegationRef?: string }>;
  readonly delegateTask: (
    callerId: string,
    turnId: string,
    callRef: string,
    args: DelegateArguments,
  ) => Promise<DelegateResult>;
  readonly runPeerSideband: (targetId: string, spec: SidebandSpec<string>) => Promise<SidebandOutcome<string>>;
  readonly wakePeer: (targetId: string, mode: 'auto-wake' | 'notify') => void;
  readonly cancelSubtree: (
    targetId: string,
    requiredAncestor: string,
  ) => Promise<{ cancelledIds: readonly string[]; cancelledInteractions: number }>;
  readonly closeSubtree: (targetId: string, requiredAncestor: string) => Promise<CloseSubtreeResult>;
  readonly configureDescendant: (
    targetId: string,
    requiredAncestor: string,
    patch: { readonly model?: string; readonly effort?: ReasoningEffort | null; readonly hasEffort: boolean },
  ) => Promise<ConfigureToolResult>;
  readonly resolveObserveTargets: (callerId: string, requested?: readonly string[]) => string[];
  readonly snapshotObserveItem: (callerId: string, cid: string) => ObserveItem | undefined;
  readonly modelRetry?: ModelRetryOptions;
  readonly createSidebandPort: (cid: string) => SidebandPort;
  readonly onObservation?: (requestRef: string, attempt: number, observation: AttemptObservation, turnId: string) => void;
  readonly onAttemptRetry?: (event: AttemptRetryWatchEvent) => void;
  readonly onToolProgress?: (turnId: string, callRef: string, name: string, summary: string) => void;
  readonly onCompactionEvent?: (event: CompactionLifecycleEvent) => void;
  readonly onStateChanged?: () => void;
};

/** Internal execution context exposed by `ConversationTurnDriver` to its phase submodules. */
export interface DriverExecutionContext {
  readonly host: TurnDriverHost;
  readonly quotaTracker: TurnQuotaTracker;
  readonly compaction: CompactionCoordinator;
  readonly followUpQueue: PendingDirectiveItem[];
  readonly steerQueue: PendingDirectiveItem[];
  readonly activeToolCallRefs: Set<string>;

  phaseValue: ReActPhase;
  activeTurnId: string | null;
  activeRequestId: string | null;
  loopPromise: Promise<void> | null;
  turnAbort: AbortController | null;
  streamAbort: AbortController | null;
  batchToolsAbort: AbortController | null;
  schedulingTurn: SchedulingTurn | null;
  pendingInterrupt: PendingDirectiveItem | null;
  pendingCancel: PendingCancelState | null;
  nextDirectiveOrder: number;
  activeSuspendCount: number;
  lastCancelledInteractions: number;
  pinnedCoreSurface: HostSurfaceSnapshot | null;
  acceptedContractOutput: { hasOutput: boolean; value: unknown };
  pendingReplyCandidate: ReplyCandidate | null;
  settleBounceCount: number;
  cleanBoardRemindedRev: number | null;
  interruptedStreamRef: { requestRef: string; attempt: number } | null;

  effectiveTurnSurface(): HostSurfaceSnapshot;
  activeProfile(surface?: HostSurfaceSnapshot): ProfileDefinition;
  assembleCapabilities(conv?: ConversationRecord, surfaceOverride?: HostSurfaceSnapshot): AssembledCapabilities;
  compactionOptions(signal?: AbortSignal): CompactionRunOptions;
  makeProgressReporter(turnId: string, callRef: string, name: string, bgReport?: (summary: string) => void): (summary: string) => void;
  frozenConversationMetadata(conv: ConversationRecord): Readonly<Record<string, unknown>> | undefined;
  hasExternalBoundary(): boolean;
  hasInterruptiveBoundary(): boolean;
  enterSuspendPhase(): () => void;
  onBoundary(wake: () => void): () => void;
  notifyBoundary(): void;
  driveTurn(turnId: string, initialRequestId: string): Promise<void>;
  finishLoopCleanup(loop: Promise<void>): void;
}

/** Race `promise` against an `AbortSignal`, returning `'aborted'` if the signal fires first. */
export async function raceWithAbort<T>(promise: Promise<T>, signal: AbortSignal): Promise<T | 'aborted'> {
  if (signal.aborted) {
    void promise.catch(() => undefined);
    return 'aborted';
  }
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
