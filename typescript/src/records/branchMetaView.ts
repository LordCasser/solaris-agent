/** Neutral L1 secondary-index metadata DTOs and WeakMap attachment for branch-scoped O(working_set) queries. */
import type { ContentBlock } from '../definitions/content.js';

export type MessageMeta = {
  readonly cid: string;
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool' | 'event';
  readonly turnId: string | null;
  readonly createdAt: string | null;
  readonly recordedAt?: string;
  readonly hasToolCalls: boolean;
  readonly toolCallCount: number;
  readonly contentBytes: number;
  readonly preview: string;
  readonly event?: string;
  readonly imageArtifactRefs?: readonly string[];
  readonly callRef?: string;
  readonly name?: string;
  readonly isError?: boolean;
  readonly assistantToolCallRefs?: readonly string[];
};

export type AttemptMeta = {
  readonly key: string;
  readonly ref: string;
  readonly number: number;
  readonly conversationId: string | null;
  readonly turnId: string | null;
  readonly model: string;
  readonly purpose: string;
  readonly status: string;
  readonly usage?: Readonly<Record<string, number>>;
  readonly finalFields?: readonly string[];
  readonly malformed?: true;
};

export type CallMeta = {
  readonly callRef: string;
  readonly conversationId: string;
  readonly turnId: string;
  readonly name: string;
  readonly status: string;
  readonly dispatchStarted: boolean;
  readonly changeIndex: number;
  readonly isAdmittedSearchTools?: true;
  readonly admittedToolNames?: readonly string[];
  readonly p1?: string;
  readonly continuationKind?: 'evidence' | 'projection';
  readonly continuationBytes?: number;
  readonly continuationDigest?: string;
  readonly evidenceArtifactRef?: string;
  readonly argsArtifactRef?: string;
  readonly argumentsBytes?: number;
  readonly argumentsOversized?: true;
  readonly preparedArtifactRef?: string;
  readonly receiptImageRefs?: readonly string[];
  readonly isOwnArtifact?: true;
  readonly isResultProducer?: true;
  readonly hasSchedule?: true;
  readonly scheduleTerminalOrder?: number;
};

export type RequestMeta = {
  readonly requestRef: string;
  readonly conversationId: string | null;
  readonly turnId: string | null;
  readonly model: string;
  readonly purpose: string;
  readonly hasResult: boolean;
  readonly resultBodyArtifactRef?: string;
  readonly hasAnnouncedToolPool?: true;
  readonly createdAt?: string;
  readonly replaces?: string;
  readonly estimatedInputTokens?: number;
  readonly modelBindingHash?: string;
};

export type LifecycleMetaKind =
  | 'turn'
  | 'sideband'
  | 'interaction'
  | 'inbox'
  | 'pending-directive'
  | 'conversation'
  | 'delegation'
  | 'subtree-close'
  | 'subtree-reparent';

export type LifecycleMeta = {
  readonly id: string;
  readonly kind: LifecycleMetaKind;
  readonly cid: string;
  readonly status: string;
  readonly wake?: string;
  readonly hasArtifacts?: true;
  readonly maxTs?: string;
  readonly profileKey?: string;
  readonly model?: string;
  readonly instructionPreset?: string;
  readonly settlePreset?: string;
  readonly loadedSkills?: readonly string[];
  readonly delegatorCid?: string;
  readonly delegatorTurnId?: string;
  readonly deliveredToDelegator?: boolean;
  readonly observedByDelegator?: boolean;
};

export type TimelineRowMeta = {
  readonly nodes?: readonly { readonly id: string; readonly value: Record<string, unknown> }[];
  readonly branches?: readonly { readonly id: string; readonly value: Record<string, unknown> }[];
  readonly points?: readonly { readonly id: string; readonly value: Record<string, unknown> }[];
  readonly current?: Record<string, unknown>;
};

export type RowMeta = {
  readonly messages?: readonly MessageMeta[];
  readonly attempts?: readonly AttemptMeta[];
  readonly calls?: readonly CallMeta[];
  readonly requests?: readonly RequestMeta[];
  readonly lifecycle?: readonly LifecycleMeta[];
  readonly timeline?: TimelineRowMeta;
};

export type JournalManifestSummary = {
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly rootProfileId: string;
  readonly foregroundConversationId: string;
  readonly conversationMessageCounts: Readonly<Record<string, number>>;
  readonly activeBranchId?: string | null;
  readonly metadata?: Readonly<Record<string, unknown>>;
};

export type IndexedMessageSlot = {
  readonly seq: number;
  readonly meta: MessageMeta;
};

export type IndexedCallSlot = {
  readonly seq: number;
  readonly meta: CallMeta;
};

export type IndexedAttemptSlot = {
  readonly seq: number;
  readonly digest: string;
  readonly meta: AttemptMeta;
};

export type IndexedRequestSlot = {
  readonly seq: number;
  readonly meta: RequestMeta;
};

export type IndexedLifecycleSlot = {
  readonly seq: number;
  readonly meta: LifecycleMeta;
};

export type ShallowRequestResponse = {
  readonly requestRef: string;
  readonly model: string;
  readonly purpose: string;
  readonly conversationId: string | null;
  readonly turnId: string | null;
  readonly result: {
    readonly text: string;
    readonly blocks: ContentBlock[];
    readonly stop: 'stop' | 'tools' | 'length';
  };
};

export type CalibrationSampleSlot = {
  readonly requestCommitSeq: number;
  readonly attemptNumber: number;
  readonly requestRef: string;
  readonly model: string;
  readonly input: number;
};

/** Neutral read-only metadata view attached to `LazyBranchView` and `OverlayRecords` for O(working_set) queries. */
export interface BranchMetaView {
  messagesForConversation(cid: string): readonly IndexedMessageSlot[];
  allMessages(): readonly IndexedMessageSlot[];
  calls(cid?: string): readonly IndexedCallSlot[];
  callByRef(callRef: string): IndexedCallSlot | undefined;
  firstCallChangeIndex?(callRef: string): number | undefined;
  attempts(): readonly IndexedAttemptSlot[];
  attemptByKey?(key: string): IndexedAttemptSlot | undefined;
  /** Strict O(1) lookup of the latest branch-visible confirmed `purpose === 'turn'` calibration sample for `cid`
   *  ordered monotonically by `(requestCommitSeq, attemptNumber)`. Zero disk reads. */
  latestCalibrationSample?(cid: string): CalibrationSampleSlot | undefined;
  allPhysicalAttempts(): readonly IndexedAttemptSlot[];
  requests(cid?: string): readonly IndexedRequestSlot[];
  allPhysicalRequests?(): readonly IndexedRequestSlot[];
  requestByRef(requestRef: string): IndexedRequestSlot | undefined;
  lifecycleByKind(kind: LifecycleMetaKind, cid?: string): readonly IndexedLifecycleSlot[];
  /** O(turn delegations) lookup of branch-visible `delegation:*` slots owned by `(delegatorCid, delegatorTurnId)`. */
  delegationsForTurn?(delegatorCid: string, delegatorTurnId: string): readonly IndexedLifecycleSlot[];
  firstCommitSeq(id: string): number | undefined;
  readRequestAnnouncedToolPool?(requestRef: string): unknown | null;
  readRequestResponse?(requestRef: string): ShallowRequestResponse | null;
}

const BRANCH_META_VIEWS = new WeakMap<ReadonlyMap<string, unknown>, BranchMetaView>();

export function attachBranchMetaView(records: ReadonlyMap<string, unknown>, view: BranchMetaView): void {
  BRANCH_META_VIEWS.set(records, view);
}

export function getBranchMetaView(records: ReadonlyMap<string, unknown>): BranchMetaView | undefined {
  return BRANCH_META_VIEWS.get(records);
}
