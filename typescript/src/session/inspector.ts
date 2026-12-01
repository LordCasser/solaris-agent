/** Lock-free point-in-time read-only `SessionInspector` backed by one pinned read-only `Journal` handle. */
import { ServiceError } from '../errors/serviceError.js';
import {
  projectToolFacts,
  projectToolFactsByRefs,
  projectToolValue,
  type ToolFactsByRefsOptions,
  type ToolFactsByRefsResult,
  type ToolFactView,
} from '../observation/facts.js';
import { projectUsageView, type UsageQuery, type UsageView } from '../observation/usage.js';
import {
  projectMessagesPage,
  projectMessageSummaries,
  type InspectorConversationSummary,
  type InspectorSessionView,
  type MessagesPage,
  type MessagesPageOptions,
  type MessageSummariesOptions,
  type MessageSummaryPage,
} from '../observation/views.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  assertSupportedSessionSchema,
  CONVERSATION_PREFIX,
  parseConversationRecord,
  type SessionMetaRecord,
} from '../records/conversation.js';
import { checkedTimeline, visible } from '../records/timeline.js';
import { artifactsDirOf } from '../runtime/tools/evidence.js';
import type { Journal } from '../storage/journal.js';
import type { LazyBranchView } from '../storage/secondaryIndex.js';
import { clone, isJsonObject } from '../util/json.js';
import { listSessionSafePoints, type SafePointsPage } from './timeline.js';

export type InspectorToolFactsOptions = {
  readonly conversationId?: string;
  readonly branchId?: string;
  readonly includeValues?: boolean;
};

export type InspectorToolValueOptions = {
  readonly branchId?: string;
};

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Independent lock-free synchronous point-in-time reader returned by `server.inspectSession(sessionId)`.
 *  Owns its own pinned read-only `Journal` fd until `close()` is called. */
export class SessionInspector {
  readonly sessionId: string;
  private readonly journal: Journal;
  private readonly artifactsDir: string;
  private readonly activeBranchRecords: LazyBranchView;
  private readonly meta: SessionMetaRecord;
  private closed = false;

  constructor(params: {
    readonly sessionId: string;
    readonly journal: Journal;
    readonly artifactsDir?: string;
  }) {
    this.sessionId = params.sessionId;
    this.journal = params.journal;
    this.artifactsDir = params.artifactsDir ?? artifactsDirOf(params.journal.path);

    const timeline = checkedTimeline(this.journal.records);
    const range = visible(timeline);
    this.activeBranchRecords = this.journal.branchView(range?.seqs ?? null);
    this.meta = assertSupportedSessionSchema(this.activeBranchRecords);
  }

  get isClosed(): boolean {
    return this.closed;
  }

  /** Unified 11-field read-only session view (deliberately omits `implementation`). */
  view(): InspectorSessionView {
    this.requireOpen();
    const timeline = checkedTimeline(this.journal.records);
    const branch = timeline.current === null
      ? null
      : { branchId: timeline.current.branchId, head: timeline.current.head };
    const summary = this.journal.computeSummary();
    const conversations = this.buildConversations(summary?.conversationMessageCounts);
    let pendingInteractionCount = 0;
    const metaView = getBranchMetaView(this.activeBranchRecords);
    if (metaView !== undefined) {
      for (const slot of metaView.lifecycleByKind('interaction')) {
        if (slot.meta.status === 'pending') pendingInteractionCount += 1;
      }
    } else {
      for (const key of this.activeBranchRecords.keys()) {
        if (!key.startsWith('interaction:')) continue;
        const raw = this.activeBranchRecords.get(key);
        if (isJsonObject(raw) && raw.status === 'pending') pendingInteractionCount += 1;
      }
    }
    const rootProfileId = summary?.rootProfileId
      ?? conversations.find(c => c.conversationId === this.meta.rootConversationId)?.profileKey
      ?? '';
    return {
      sessionId: this.meta.sessionId,
      schemaVersion: this.meta.schemaVersion,
      rootProfileId,
      foregroundConversationId: summary?.foregroundConversationId ?? this.meta.foregroundConversationId,
      createdAt: summary?.createdAt ?? this.meta.createdAt,
      updatedAt: summary?.updatedAt ?? this.meta.createdAt,
      commitSeq: this.journal.seq,
      branch,
      ...(this.meta.metadata === undefined ? {} : { metadata: clone(this.meta.metadata) }),
      conversations,
      pendingInteractionCount,
    };
  }

  /** Active-branch conversation summaries sorted deterministically by `conversationId` ASCII order. */
  conversations(): InspectorConversationSummary[] {
    this.requireOpen();
    const summary = this.journal.computeSummary();
    return this.buildConversations(summary?.conversationMessageCounts);
  }

  /** Indexed range pagination (`latest` / `before` / `after` / `around`) with O(page_size) shallow `pread`. */
  messagesPage(options: MessagesPageOptions = {}): MessagesPage {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records, branchId } = this.resolveBranchForQuery(options.branchId);
    return projectMessagesPage({
      records,
      branchId,
      commitSeq: this.journal.seq,
      options,
    });
  }

  /** Lightweight neutral message outline pagination (0 `journal.jsonl` body `pread`s on warm index). */
  messageSummaries(options: MessageSummariesOptions = {}): MessageSummaryPage {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records, branchId } = this.resolveBranchForQuery(options.branchId);
    return projectMessageSummaries({
      records,
      branchId,
      commitSeq: this.journal.seq,
      options,
    });
  }

  /** List tool facts on the target branch (accepts either a `conversationId` string or `InspectorToolFactsOptions`). */
  toolFacts(options?: InspectorToolFactsOptions | string): ToolFactView[] {
    this.requireOpen();
    if (options === undefined) {
      return projectToolFacts(this.activeBranchRecords, this.artifactsDir, undefined, true);
    }
    if (typeof options === 'string') {
      return projectToolFacts(this.activeBranchRecords, this.artifactsDir, options, true);
    }
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    if (options.includeValues !== undefined && typeof options.includeValues !== 'boolean') {
      throw new ServiceError('invalid-arguments', 400, { field: 'includeValues' });
    }
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectToolFacts(records, this.artifactsDir, options.conversationId, options.includeValues ?? true);
  }

  /** Batch O(k) tool facts lookup by `callRefs` (max 256, stable dedup, default metadata-only). */
  toolFactsByRefs(callRefs: readonly string[], options: ToolFactsByRefsOptions = {}): ToolFactsByRefsResult {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectToolFactsByRefs({
      records,
      artifactsDir: this.artifactsDir,
      commitSeq: this.journal.seq,
      callRefs,
      includeValues: options.includeValues,
    });
  }

  /** Read one tool call's full evidence value on the target branch (`503 artifact-unavailable` on missing/tampered artifact). */
  toolValue(callRef: string, options: InspectorToolValueOptions = {}): unknown {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectToolValue(records, this.artifactsDir, callRef);
  }

  /** Aggregate token usage across ALL physical branches (zero `journal.jsonl` body `pread`s). */
  usage(query?: UsageQuery): UsageView {
    this.requireOpen();
    return projectUsageView(this.activeBranchRecords, this.journal.seq, query);
  }

  /** Paginated list of quiescent safe points on the target branch (`404 branch-not-found` on unknown `branchId`). */
  listSafePoints(options: { readonly branchId?: string; readonly limit?: number; readonly cursor?: number } = {}): SafePointsPage {
    this.requireOpen();
    return listSessionSafePoints(this.journal, options);
  }

  /** Idempotently release the pinned read-only `Journal` handle. Subsequent reads throw `503 session-closed`. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    try {
      this.journal.close();
    } catch {
      // Best-effort close on read-only inspector handle.
    }
  }

  private requireOpen(): void {
    if (this.closed) throw new ServiceError('session-closed', 503);
  }

  private buildConversations(
    messageCounts?: Readonly<Record<string, number>>,
  ): InspectorConversationSummary[] {
    const out: InspectorConversationSummary[] = [];
    for (const key of this.activeBranchRecords.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      const rec = parseConversationRecord(cid, this.activeBranchRecords.get(key));
      out.push({
        conversationId: rec.conversationId,
        parentId: rec.parentId,
        depth: rec.depth,
        profileKey: rec.profileKey,
        lifecycle: rec.lifecycle,
        ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
        ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
        activeTurnId: rec.activeTurnId,
        messageCount: messageCounts?.[cid] ?? rec.messageCount,
        createdAt: rec.createdAt,
        ...(rec.closedAt === undefined ? {} : { closedAt: rec.closedAt }),
        ...(rec.metadata === undefined ? {} : { metadata: clone(rec.metadata) }),
      });
    }
    out.sort((a, b) => asciiCompare(a.conversationId, b.conversationId));
    return out;
  }

  private resolveBranchForQuery(
    requestedBranchId?: string,
  ): { readonly records: ReadonlyMap<string, unknown>; readonly branchId: string | null } {
    const timeline = checkedTimeline(this.journal.records);
    if (requestedBranchId === undefined) {
      return { records: this.activeBranchRecords, branchId: timeline.current?.branchId ?? null };
    }
    if (typeof requestedBranchId !== 'string') {
      throw new ServiceError('invalid-arguments', 400, { field: 'branchId' });
    }
    if (!timeline.branches.has(requestedBranchId)) {
      throw new ServiceError('branch-not-found', 404, { branchId: requestedBranchId });
    }
    if (timeline.current !== null && requestedBranchId === timeline.current.branchId) {
      return { records: this.activeBranchRecords, branchId: requestedBranchId };
    }
    const range = visible(timeline, requestedBranchId);
    if (range === null) {
      throw new ServiceError('branch-not-found', 404, { branchId: requestedBranchId });
    }
    return { records: this.journal.branchView(range.seqs), branchId: requestedBranchId };
  }
}
