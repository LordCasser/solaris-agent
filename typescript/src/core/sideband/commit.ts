/** Single-use sealed sideband commit handle for atomic post-sample commits (Layer 3 & Layer 4). */
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage, ModelTool } from '../../llm/types.js';
import {
  compactionViewChange,
  conversationChange,
  messageChange,
  type CompactionViewRecord,
  type ConversationRecord,
} from '../../records/conversation.js';
import {
  buildSyntheticExchange,
  materializeSyntheticMessages,
  type SyntheticExchangeRecord,
  type SyntheticExchangeSpec,
} from '../../records/synthetic.js';
import type { Change } from '../../storage/journal.js';
import { clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import type { ContextUnit } from '../context/units.js';

/** Read-only point-in-time snapshot captured at Stage 1 of `conversation.sideband`. */
export type SidebandSnapshot = {
  readonly conversationId: string;
  readonly branchId: string;
  readonly snapshotSeq: number;
  readonly snapshotMsgIndex: number;
  readonly nextUnitOrdinal?: number;
  readonly nextSummaryOrdinal?: number;
  readonly units: readonly ContextUnit[];
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly systemPrefix: string;
  readonly lockedTools: readonly ModelTool[];
  readonly messages: readonly ModelMessage[];
};

/** Single-use commit handle supplied only to `SidebandSpec.onComplete`.
 *
 *  Sealed immediately after `onComplete` returns or rejects; any retained/escaped
 *  reference throws `ServiceError('sideband-commit-closed')`. */
export type SidebandCommit = {
  readonly snapshot: SidebandSnapshot;
  recordSyntheticExchange(spec: SyntheticExchangeSpec): void;
  commitCompactionView(view: CompactionViewRecord): boolean;
  setConversationMeta(namespace: string, value: Record<string, unknown>): void;
};

/** Internal controller backing one `SidebandCommit` instance. */
export class SidebandCommitController {
  private sealed = false;
  private readonly syntheticSpecs: SyntheticExchangeSpec[] = [];
  private stagedCompactionView: CompactionViewRecord | null = null;
  private readonly metaUpdates = new Map<string, Record<string, unknown>>();

  constructor(
    readonly snapshot: SidebandSnapshot,
    private readonly currentBranchId: () => string,
    private readonly currentCompactionView: () => CompactionViewRecord | null,
  ) {}

  get handle(): SidebandCommit {
    return {
      snapshot: this.snapshot,
      recordSyntheticExchange: spec => this.recordSyntheticExchange(spec),
      commitCompactionView: view => this.commitCompactionView(view),
      setConversationMeta: (namespace, value) => this.setConversationMeta(namespace, value),
    };
  }

  private assertOpen(): void {
    if (this.sealed) {
      throw new ServiceError('sideband-commit-closed', 409);
    }
  }

  seal(): void {
    this.sealed = true;
  }

  hasStagedChanges(): boolean {
    return this.syntheticSpecs.length > 0
      || this.stagedCompactionView !== null
      || this.metaUpdates.size > 0;
  }

  recordSyntheticExchange(spec: SyntheticExchangeSpec): void {
    this.assertOpen();
    this.syntheticSpecs.push(clone(spec));
  }

  /** Compare-and-swap check for a new CompactionView:
   *  succeeds only if branch matches AND `view.coveredThroughSeq > current.coveredThroughSeq`. */
  commitCompactionView(view: CompactionViewRecord): boolean {
    this.assertOpen();
    if (view.conversationId !== this.snapshot.conversationId) {
      throw new ServiceError('invalid-change', 400, { reason: 'conversation-mismatch' });
    }
    if (this.currentBranchId() !== this.snapshot.branchId || view.branchId !== this.snapshot.branchId) {
      return false;
    }
    const existing = this.currentCompactionView();
    const existingCovered = existing?.coveredThroughSeq ?? 0;
    if (view.coveredThroughSeq <= existingCovered) {
      return false;
    }
    this.stagedCompactionView = clone(view);
    return true;
  }

  setConversationMeta(namespace: string, value: Record<string, unknown>): void {
    this.assertOpen();
    if (typeof namespace !== 'string' || namespace.trim().length === 0 || !isJsonObject(value)) {
      throw new ServiceError('invalid-input', 400, { reason: 'invalid-conversation-meta' });
    }
    this.metaUpdates.set(namespace.trim(), clone(value));
  }

  /** Build the single atomic `Change[]` batch against the live conversation under commit lock.
   *
   *  Returns `null` if the conversation closed or switched branches during sampling. */
  buildChanges(
    conversation: ConversationRecord | undefined,
    liveBranchId: string,
    liveCompactionView: CompactionViewRecord | null,
  ): { changes: Change[]; updatedConversation: ConversationRecord | null; committedView: CompactionViewRecord | null } | null {
    if (!this.hasStagedChanges()) {
      return { changes: [], updatedConversation: null, committedView: null };
    }
    if (conversation === undefined || conversation.lifecycle === 'closed') {
      return null;
    }
    if (liveBranchId !== this.snapshot.branchId) {
      return null;
    }

    const changes: Change[] = [];
    let updated: ConversationRecord = conversation;
    let convDirty = false;
    let committedView: CompactionViewRecord | null = null;
    const stamp = now();

    // 1. Optional CompactionView CAS check (re-verified right before atomic commit).
    if (this.stagedCompactionView !== null) {
      const liveCovered = liveCompactionView?.coveredThroughSeq ?? 0;
      if (this.stagedCompactionView.coveredThroughSeq > liveCovered) {
        changes.push(compactionViewChange(this.stagedCompactionView));
        committedView = this.stagedCompactionView;
      }
    }

    // 2. Synthetic exchanges:
    //    - If conversation is idle or paused, append paired synthetic messages directly to history.
    //    - If conversation is active, stage in `conversation.stagedBackfills` for next BoundaryCommit.
    if (this.syntheticSpecs.length > 0) {
      const exchanges: SyntheticExchangeRecord[] = this.syntheticSpecs.map(spec => buildSyntheticExchange(spec, stamp));
      if (updated.lifecycle === 'active') {
        updated = {
          ...updated,
          stagedBackfills: [...updated.stagedBackfills, ...exchanges],
        };
        convDirty = true;
      } else {
        const materialized = materializeSyntheticMessages(exchanges, updated.messageCount, stamp);
        for (const msg of materialized) {
          changes.push(messageChange(updated.conversationId, msg));
        }
        updated = {
          ...updated,
          messageCount: updated.messageCount + materialized.length,
        };
        convDirty = true;
      }
    }

    // 3. Conversation metadata namespaces.
    if (this.metaUpdates.size > 0) {
      const nextMeta: Record<string, Readonly<Record<string, unknown>>> = {
        ...(updated.meta ?? {}),
      };
      for (const [ns, val] of this.metaUpdates) {
        nextMeta[ns] = val;
      }
      updated = {
        ...updated,
        meta: nextMeta,
      };
      convDirty = true;
    }

    if (convDirty) {
      changes.push(conversationChange(updated));
    }

    return {
      changes,
      updatedConversation: convDirty ? updated : null,
      committedView,
    };
  }
}
