/** Unified in-memory `SecondaryMetaIndex` and `LazyBranchView` backed by `Journal`.
 *
 *  Populated identically across warm prefix load, tail replay, cold dense replay,
 *  live `append`, and `rewind`. Never drops historical versions on overwrite/rewind so
 *  both active and arbitrary frozen branches resolve deterministically via `visible(timeline, branchId).seqs`. */
import { messageKey } from '../records/conversation.js';
import {
  attachBranchMetaView,
  CALL_PREFIX,
  REQUEST_PREFIX,
  type BranchMetaView,
  type CalibrationSampleSlot,
  type IndexedAttemptSlot,
  type IndexedCallSlot,
  type IndexedLifecycleSlot,
  type IndexedMessageSlot,
  type IndexedRequestSlot,
  type LifecycleMetaKind,
  type RequestMeta,
  type RowMeta,
  type ShallowRequestResponse,
} from '../records/metaIndex.js';

export type LazyBranchHost = {
  readonly secondaryIndex: SecondaryMetaIndex;
  readRecordAtSeq(id: string, seq: number): unknown;
  readRequestAnnouncedToolPool(requestRef: string): unknown | null;
  readRequestResponse(requestRef: string): ShallowRequestResponse | null;
  firstCommitSeq(id: string): number | undefined;
};

/** Unified per-journal secondary metadata index across all committed seqs (1..seq). */
export class SecondaryMetaIndex {
  readonly versionSeqs = new Map<string, number[]>();
  readonly latestSeqByKey = new Map<string, number>();
  readonly keyOrder: string[] = [];
  readonly keyset = new Set<string>();

  private readonly messageSlotsByKey = new Map<string, IndexedMessageSlot[]>();
  private readonly messageIndicesByCid = new Map<string, Set<number>>();
  private readonly callSlotsByRef = new Map<string, IndexedCallSlot[]>();
  private readonly callRefsByCid = new Map<string, Set<string>>();
  private readonly attemptSlotsByKey = new Map<string, IndexedAttemptSlot[]>();
  private readonly attemptsBySeq = new Map<number, IndexedAttemptSlot[]>();
  private readonly requestSlotsByRef = new Map<string, IndexedRequestSlot[]>();
  private readonly requestRefsByCid = new Map<string, Set<string>>();
  private readonly lifecycleSlotsById = new Map<string, IndexedLifecycleSlot[]>();
  private readonly lifecycleIdsByKind = new Map<LifecycleMetaKind, Set<string>>();
  private readonly delegationIdsByTurn = new Map<string, Set<string>>();

  /** Cached sorted message slots per conversation for one pinned branch seq set (e.g. active branch). */
  private cachedBranchKey: ReadonlySet<number> | null | undefined = undefined;
  private cachedBranchVersion = -1;
  private cachedMessagesByCid = new Map<string, IndexedMessageSlot[]>();
  private revision = 0;

  clear(): void {
    this.versionSeqs.clear();
    this.latestSeqByKey.clear();
    this.keyOrder.length = 0;
    this.keyset.clear();
    this.messageSlotsByKey.clear();
    this.messageIndicesByCid.clear();
    this.callSlotsByRef.clear();
    this.callRefsByCid.clear();
    this.attemptSlotsByKey.clear();
    this.attemptsBySeq.clear();
    this.requestSlotsByRef.clear();
    this.requestRefsByCid.clear();
    this.lifecycleSlotsById.clear();
    this.lifecycleIdsByKind.clear();
    this.delegationIdsByTurn.clear();
    this.invalidateBranchCache();
  }

  invalidateBranchCache(): void {
    this.cachedBranchKey = undefined;
    this.cachedBranchVersion = -1;
    this.cachedMessagesByCid.clear();
  }

  /** Ingest one committed row `(seq, orderedIds, meta)` into all secondary tables. */
  ingestRow(
    seq: number,
    orderedIds: ReadonlyArray<readonly [string, string]>,
    meta: RowMeta | undefined,
  ): void {
    this.revision += 1;
    const digestById = new Map<string, string>();
    for (const [id, digest] of orderedIds) {
      digestById.set(id, digest);
      let versions = this.versionSeqs.get(id);
      if (versions === undefined) {
        versions = [];
        this.versionSeqs.set(id, versions);
        this.keyOrder.push(id);
        this.keyset.add(id);
      }
      versions.push(seq);
      this.latestSeqByKey.set(id, seq);
    }

    if (meta === undefined) return;

    if (meta.requests !== undefined) {
      for (const req of meta.requests) {
        let slots = this.requestSlotsByRef.get(req.requestRef);
        if (slots === undefined) {
          slots = [];
          this.requestSlotsByRef.set(req.requestRef, slots);
        }
        slots.push({ seq, meta: req });
        if (req.conversationId !== null) {
          let refs = this.requestRefsByCid.get(req.conversationId);
          if (refs === undefined) {
            refs = new Set();
            this.requestRefsByCid.set(req.conversationId, refs);
          }
          refs.add(req.requestRef);
        }
      }
    }

    if (meta.messages !== undefined) {
      for (const msg of meta.messages) {
        const key = messageKey(msg.cid, msg.index);
        let slots = this.messageSlotsByKey.get(key);
        if (slots === undefined) {
          slots = [];
          this.messageSlotsByKey.set(key, slots);
        }
        const slot: IndexedMessageSlot = { seq, meta: msg };
        slots.push(slot);
        let indices = this.messageIndicesByCid.get(msg.cid);
        if (indices === undefined) {
          indices = new Set();
          this.messageIndicesByCid.set(msg.cid, indices);
        }
        indices.add(msg.index);
      }
    }

    if (meta.calls !== undefined) {
      for (const call of meta.calls) {
        let slots = this.callSlotsByRef.get(call.callRef);
        if (slots === undefined) {
          slots = [];
          this.callSlotsByRef.set(call.callRef, slots);
        }
        slots.push({ seq, meta: call });
        let refs = this.callRefsByCid.get(call.conversationId);
        if (refs === undefined) {
          refs = new Set();
          this.callRefsByCid.set(call.conversationId, refs);
        }
        refs.add(call.callRef);
      }
    }

    if (meta.attempts !== undefined) {
      const rowAttemptSlots: IndexedAttemptSlot[] = [];
      for (const att of meta.attempts) {
        let slots = this.attemptSlotsByKey.get(att.key);
        if (slots === undefined) {
          slots = [];
          this.attemptSlotsByKey.set(att.key, slots);
        }
        const indexedSlot: IndexedAttemptSlot = { seq, digest: digestById.get(att.key) ?? '', meta: att };
        slots.push(indexedSlot);
        rowAttemptSlots.push(indexedSlot);
      }
      if (rowAttemptSlots.length > 0) {
        this.attemptsBySeq.set(seq, rowAttemptSlots);
      }
    }

    if (meta.lifecycle !== undefined) {
      for (const lc of meta.lifecycle) {
        let slots = this.lifecycleSlotsById.get(lc.id);
        if (slots === undefined) {
          slots = [];
          this.lifecycleSlotsById.set(lc.id, slots);
        }
        slots.push({ seq, meta: lc });
        let ids = this.lifecycleIdsByKind.get(lc.kind);
        if (ids === undefined) {
          ids = new Set();
          this.lifecycleIdsByKind.set(lc.kind, ids);
        }
        ids.add(lc.id);
        if (lc.kind === 'delegation' && lc.delegatorCid !== undefined && lc.delegatorTurnId !== undefined) {
          const turnBucketKey = `${lc.delegatorCid}\0${lc.delegatorTurnId}`;
          let turnIds = this.delegationIdsByTurn.get(turnBucketKey);
          if (turnIds === undefined) {
            turnIds = new Set();
            this.delegationIdsByTurn.set(turnBucketKey, turnIds);
          }
          turnIds.add(lc.id);
        }
      }
    }
  }

  /** Resolve the latest committed `seq` for `id` visible in `branchSeqs` (`null` = physical latest). */
  resolveSeq(id: string, branchSeqs: ReadonlySet<number> | null): number | undefined {
    if (branchSeqs === null) return this.latestSeqByKey.get(id);
    const seqs = this.versionSeqs.get(id);
    if (seqs === undefined) return undefined;
    for (let i = seqs.length - 1; i >= 0; i -= 1) {
      const s = seqs[i]!;
      if (branchSeqs.has(s)) return s;
    }
    return undefined;
  }

  /** Earliest commit seq of `id` at or before `untilSeq`. */
  firstCommitSeq(id: string, untilSeq: number): number | undefined {
    const first = this.versionSeqs.get(id)?.[0];
    if (first === undefined || !(first <= untilSeq)) return undefined;
    return first;
  }

  /** Earliest commit seq of `id` visible on `branchSeqs` (`O(1)` for unique-birth records like `request:<ref>`). */
  firstVisibleSeq(id: string, branchSeqs: ReadonlySet<number> | null): number | undefined {
    const seqs = this.versionSeqs.get(id);
    if (seqs === undefined || seqs.length === 0) return undefined;
    if (branchSeqs === null) return seqs[0];
    for (let i = 0; i < seqs.length; i += 1) {
      if (branchSeqs.has(seqs[i]!)) return seqs[i]!;
    }
    return undefined;
  }

  /** Attempt metadata slots committed in exact row `seq` (`O(1)` for incremental calibration slot updates). */
  attemptsAtSeq(seq: number): readonly IndexedAttemptSlot[] | undefined {
    return this.attemptsBySeq.get(seq);
  }

  get currentRevision(): number {
    return this.revision;
  }

  /** Latest physical `RequestMeta` for `requestRef` across all branches (immutable UUID). */
  latestPhysicalRequestMeta(requestRef: string): RequestMeta | undefined {
    const slots = this.requestSlotsByRef.get(requestRef);
    if (slots === undefined || slots.length === 0) return undefined;
    return slots[slots.length - 1]!.meta;
  }

  /** Global latest physical commit `seq` containing non-null `request:<requestRef>` (prefers one with `hasResult`). */
  latestPhysicalRequestSeq(requestRef: string): number | undefined {
    const slots = this.requestSlotsByRef.get(requestRef);
    if (slots !== undefined && slots.length > 0) {
      for (let i = slots.length - 1; i >= 0; i -= 1) {
        if (slots[i]!.meta.hasResult) return slots[i]!.seq;
      }
      return slots[slots.length - 1]!.seq;
    }
    return this.latestSeqByKey.get(`${REQUEST_PREFIX}${requestRef}`);
  }

  /** Ordered numeric message metadata for one conversation on the given branch (`branchSeqs = null` for physical latest). */
  messagesForConversation(cid: string, branchSeqs: ReadonlySet<number> | null): readonly IndexedMessageSlot[] {
    if (this.cachedBranchKey === branchSeqs && this.cachedBranchVersion === this.revision) {
      const hit = this.cachedMessagesByCid.get(cid);
      if (hit !== undefined) return hit;
    }
    const indices = this.messageIndicesByCid.get(cid);
    if (indices === undefined || indices.size === 0) return [];
    const out: IndexedMessageSlot[] = [];
    for (const idx of indices) {
      const key = messageKey(cid, idx);
      const targetSeq = this.resolveSeq(key, branchSeqs);
      if (targetSeq === undefined) continue;
      const slots = this.messageSlotsByKey.get(key);
      if (slots === undefined) continue;
      for (let i = slots.length - 1; i >= 0; i -= 1) {
        if (slots[i]!.seq === targetSeq) {
          out.push(slots[i]!);
          break;
        }
      }
    }
    out.sort((a, b) => a.meta.index - b.meta.index);
    if (this.cachedBranchKey !== branchSeqs || this.cachedBranchVersion !== this.revision) {
      this.cachedBranchKey = branchSeqs;
      this.cachedBranchVersion = this.revision;
      this.cachedMessagesByCid.clear();
    }
    this.cachedMessagesByCid.set(cid, out);
    return out;
  }

  /** All visible message metadata across all conversations on the given branch. */
  allMessages(branchSeqs: ReadonlySet<number> | null): IndexedMessageSlot[] {
    const out: IndexedMessageSlot[] = [];
    for (const cid of this.messageIndicesByCid.keys()) {
      for (const slot of this.messagesForConversation(cid, branchSeqs)) {
        out.push(slot);
      }
    }
    return out;
  }

  /** Visible tool call metadata on the given branch (optionally filtered by `cid`). */
  calls(branchSeqs: ReadonlySet<number> | null, cid?: string): IndexedCallSlot[] {
    const refs = cid === undefined ? this.callSlotsByRef.keys() : (this.callRefsByCid.get(cid) ?? []);
    const out: IndexedCallSlot[] = [];
    for (const callRef of refs) {
      const slot = this.callByRef(callRef, branchSeqs);
      if (slot !== undefined && (cid === undefined || slot.meta.conversationId === cid)) {
        out.push(slot);
      }
    }
    return out;
  }

  /** Single visible tool call metadata on the given branch. */
  callByRef(callRef: string, branchSeqs: ReadonlySet<number> | null): IndexedCallSlot | undefined {
    const key = `${CALL_PREFIX}${callRef}`;
    const targetSeq = this.resolveSeq(key, branchSeqs);
    if (targetSeq === undefined) return undefined;
    const slots = this.callSlotsByRef.get(callRef);
    if (slots === undefined) return undefined;
    for (let i = slots.length - 1; i >= 0; i -= 1) {
      if (slots[i]!.seq === targetSeq) return slots[i]!;
    }
    return undefined;
  }

  /** Earliest committed `changeIndex` of `call:<callRef>` (from its initial BatchAdmit row). */
  firstCallChangeIndex(callRef: string): number | undefined {
    return this.callSlotsByRef.get(callRef)?.[0]?.meta.changeIndex;
  }

  /** Visible attempts on one branch (`branchSeqs`). */
  attempts(branchSeqs: ReadonlySet<number> | null): IndexedAttemptSlot[] {
    const out: IndexedAttemptSlot[] = [];
    for (const [key, slots] of this.attemptSlotsByKey) {
      const targetSeq = this.resolveSeq(key, branchSeqs);
      if (targetSeq === undefined) continue;
      for (let i = slots.length - 1; i >= 0; i -= 1) {
        if (slots[i]!.seq === targetSeq) {
          out.push(slots[i]!);
          break;
        }
      }
    }
    return out;
  }

  /** Single visible attempt metadata on one branch (`O(1)` in-memory lookup, zero disk I/O). */
  attemptByKey(key: string, branchSeqs: ReadonlySet<number> | null): IndexedAttemptSlot | undefined {
    const targetSeq = this.resolveSeq(key, branchSeqs);
    if (targetSeq === undefined) return undefined;
    const slots = this.attemptSlotsByKey.get(key);
    if (slots === undefined) return undefined;
    for (let i = slots.length - 1; i >= 0; i -= 1) {
      if (slots[i]!.seq === targetSeq) return slots[i]!;
    }
    return undefined;
  }

  /** ALL physical attempts across every branch (latest physical version of each attempt key, per `usage-statistics/spec.md`). */
  allPhysicalAttempts(): IndexedAttemptSlot[] {
    return this.attempts(null);
  }

  /** Visible requests on one branch (optionally filtered by `cid`). */
  requests(branchSeqs: ReadonlySet<number> | null, cid?: string): IndexedRequestSlot[] {
    const refs = cid === undefined ? this.requestSlotsByRef.keys() : (this.requestRefsByCid.get(cid) ?? []);
    const out: IndexedRequestSlot[] = [];
    for (const ref of refs) {
      const slot = this.requestByRef(ref, branchSeqs);
      if (slot !== undefined && (cid === undefined || slot.meta.conversationId === cid)) {
        out.push(slot);
      }
    }
    return out;
  }

  /** ALL physical request versions across every committed seq (for branch-scoped accounting `resultBodyArtifactRef` checks). */
  allPhysicalRequests(): IndexedRequestSlot[] {
    const out: IndexedRequestSlot[] = [];
    for (const slots of this.requestSlotsByRef.values()) {
      for (const s of slots) out.push(s);
    }
    return out;
  }

  /** Single visible request metadata on one branch. */
  requestByRef(requestRef: string, branchSeqs: ReadonlySet<number> | null): IndexedRequestSlot | undefined {
    const key = `${REQUEST_PREFIX}${requestRef}`;
    const targetSeq = this.resolveSeq(key, branchSeqs);
    if (targetSeq === undefined) return undefined;
    const slots = this.requestSlotsByRef.get(requestRef);
    if (slots === undefined) return undefined;
    for (let i = slots.length - 1; i >= 0; i -= 1) {
      if (slots[i]!.seq === targetSeq) return slots[i]!;
    }
    return undefined;
  }

  /** ALL physical `conversation:*` versions across every branch (for zero-pread `updateSurface` scans). */
  allPhysicalConversationRefs(): IndexedLifecycleSlot[] {
    const ids = this.lifecycleIdsByKind.get('conversation');
    if (ids === undefined || ids.size === 0) return [];
    const out: IndexedLifecycleSlot[] = [];
    for (const id of ids) {
      const slots = this.lifecycleSlotsById.get(id);
      if (slots === undefined) continue;
      for (const s of slots) out.push(s);
    }
    return out;
  }

  /** Visible control-plane lifecycle metadata (`turn` / `sideband` / `interaction` / `inbox` / `pending-directive` / `conversation`). */
  lifecycleByKind(
    kind: LifecycleMetaKind,
    branchSeqs: ReadonlySet<number> | null,
    cid?: string,
  ): IndexedLifecycleSlot[] {
    const ids = this.lifecycleIdsByKind.get(kind);
    if (ids === undefined || ids.size === 0) return [];
    const out: IndexedLifecycleSlot[] = [];
    for (const id of ids) {
      const targetSeq = this.resolveSeq(id, branchSeqs);
      if (targetSeq === undefined) continue;
      const slots = this.lifecycleSlotsById.get(id);
      if (slots === undefined) continue;
      for (let i = slots.length - 1; i >= 0; i -= 1) {
        const s = slots[i]!;
        if (s.seq === targetSeq) {
          if (cid === undefined || s.meta.cid === cid) out.push(s);
          break;
        }
      }
    }
    return out;
  }

  /** O(turn delegations) lookup of branch-visible `delegation:*` slots owned by `(delegatorCid, delegatorTurnId)`. */
  delegationsForTurn(
    delegatorCid: string,
    delegatorTurnId: string,
    branchSeqs: ReadonlySet<number> | null,
  ): IndexedLifecycleSlot[] {
    const ids = this.delegationIdsByTurn.get(`${delegatorCid}\0${delegatorTurnId}`);
    if (ids === undefined || ids.size === 0) return [];
    const out: IndexedLifecycleSlot[] = [];
    for (const id of ids) {
      const targetSeq = this.resolveSeq(id, branchSeqs);
      if (targetSeq === undefined) continue;
      const slots = this.lifecycleSlotsById.get(id);
      if (slots === undefined) continue;
      for (let i = slots.length - 1; i >= 0; i -= 1) {
        const s = slots[i]!;
        if (s.seq === targetSeq) {
          if (s.meta.delegatorCid === delegatorCid && s.meta.delegatorTurnId === delegatorTurnId) {
            out.push(s);
          }
          break;
        }
      }
    }
    return out;
  }
}

/** Lazy branch-scoped `ReadonlyMap<string, unknown>` view over a `Journal` without materializing history.
 *  Automatically attaches a `BranchMetaView` so hot paths hit `SecondaryMetaIndex` with zero `pread`s. */
export class LazyBranchView implements ReadonlyMap<string, unknown> {
  private branchSeqs: Set<number> | null;
  private calibrationByCid: Map<string, CalibrationSampleSlot> | null = null;
  private calibrationLinearRevision = -1;

  constructor(
    private readonly host: LazyBranchHost,
    initialSeqs: ReadonlySet<number> | null,
  ) {
    this.branchSeqs = initialSeqs === null ? null : new Set(initialSeqs);
    const self = this;
    const metaView: BranchMetaView = {
      messagesForConversation: cid => self.host.secondaryIndex.messagesForConversation(cid, self.branchSeqs),
      allMessages: () => self.host.secondaryIndex.allMessages(self.branchSeqs),
      calls: cid => self.host.secondaryIndex.calls(self.branchSeqs, cid),
      callByRef: callRef => self.host.secondaryIndex.callByRef(callRef, self.branchSeqs),
      firstCallChangeIndex: callRef => self.host.secondaryIndex.firstCallChangeIndex(callRef),
      attempts: () => self.host.secondaryIndex.attempts(self.branchSeqs),
      attemptByKey: key => self.host.secondaryIndex.attemptByKey(key, self.branchSeqs),
      latestCalibrationSample: cid => self.latestCalibrationSample(cid),
      allPhysicalAttempts: () => self.host.secondaryIndex.allPhysicalAttempts(),
      requests: cid => self.host.secondaryIndex.requests(self.branchSeqs, cid),
      allPhysicalRequests: () => self.host.secondaryIndex.allPhysicalRequests(),
      requestByRef: ref => self.host.secondaryIndex.requestByRef(ref, self.branchSeqs),
      lifecycleByKind: (kind, cid) => self.host.secondaryIndex.lifecycleByKind(kind, self.branchSeqs, cid),
      delegationsForTurn: (delegatorCid, delegatorTurnId) =>
        self.host.secondaryIndex.delegationsForTurn(delegatorCid, delegatorTurnId, self.branchSeqs),
      firstCommitSeq: id => self.host.firstCommitSeq(id),
      readRequestAnnouncedToolPool: ref => self.host.readRequestAnnouncedToolPool(ref),
      readRequestResponse: ref => self.host.readRequestResponse(ref),
    };
    attachBranchMetaView(this, metaView);
  }

  private considerCalibrationSlot(
    map: Map<string, CalibrationSampleSlot>,
    slot: IndexedAttemptSlot,
  ): void {
    const m = slot.meta;
    if (m.conversationId === null || m.purpose !== 'turn' || m.status === 'pending') return;
    if (!m.finalFields?.includes('input')) return;
    const input = m.usage?.input;
    if (typeof input !== 'number' || !Number.isSafeInteger(input) || input <= 0) return;
    const reqCommitSeq = this.host.secondaryIndex.firstVisibleSeq(`${REQUEST_PREFIX}${m.ref}`, this.branchSeqs);
    if (reqCommitSeq === undefined) return;
    const existing = map.get(m.conversationId);
    if (
      existing === undefined
      || reqCommitSeq > existing.requestCommitSeq
      || (reqCommitSeq === existing.requestCommitSeq && m.number > existing.attemptNumber)
    ) {
      map.set(m.conversationId, {
        requestCommitSeq: reqCommitSeq,
        attemptNumber: m.number,
        requestRef: m.ref,
        model: m.model,
        input,
      });
    }
  }

  private latestCalibrationSample(cid: string): CalibrationSampleSlot | undefined {
    if (this.branchSeqs === null) {
      if (this.calibrationByCid === null || this.calibrationLinearRevision !== this.host.secondaryIndex.currentRevision) {
        const rebuilt = new Map<string, CalibrationSampleSlot>();
        for (const slot of this.host.secondaryIndex.attempts(null)) {
          this.considerCalibrationSlot(rebuilt, slot);
        }
        this.calibrationByCid = rebuilt;
        this.calibrationLinearRevision = this.host.secondaryIndex.currentRevision;
      }
      return this.calibrationByCid.get(cid);
    }
    if (this.calibrationByCid === null) {
      const rebuilt = new Map<string, CalibrationSampleSlot>();
      for (const slot of this.host.secondaryIndex.attempts(this.branchSeqs)) {
        this.considerCalibrationSlot(rebuilt, slot);
      }
      this.calibrationByCid = rebuilt;
    }
    return this.calibrationByCid.get(cid);
  }

  /** Replace the visible commit-seq set in place (used on `Session.rewind` / branch switch). */
  setBranchSeqs(seqs: ReadonlySet<number> | null): void {
    this.branchSeqs = seqs === null ? null : new Set(seqs);
    this.calibrationByCid = null;
    this.calibrationLinearRevision = -1;
    this.host.secondaryIndex.invalidateBranchCache();
  }

  /** Advance the active branch's visible commit-seq set by one newly appended commit seq (`O(1)` calibration update). */
  addCommitSeq(seq: number): void {
    if (this.branchSeqs !== null) {
      this.branchSeqs.add(seq);
    }
    if (this.calibrationByCid !== null) {
      const rowAttempts = this.host.secondaryIndex.attemptsAtSeq(seq);
      if (rowAttempts !== undefined) {
        for (const slot of rowAttempts) {
          this.considerCalibrationSlot(this.calibrationByCid, slot);
        }
      }
      if (this.branchSeqs === null) {
        this.calibrationLinearRevision = this.host.secondaryIndex.currentRevision;
      }
    }
    this.host.secondaryIndex.invalidateBranchCache();
  }

  get currentSeqs(): ReadonlySet<number> | null {
    return this.branchSeqs;
  }

  has(key: string): boolean {
    return this.host.secondaryIndex.resolveSeq(key, this.branchSeqs) !== undefined;
  }

  get(key: string): unknown {
    const seq = this.host.secondaryIndex.resolveSeq(key, this.branchSeqs);
    if (seq === undefined) return undefined;
    return this.host.readRecordAtSeq(key, seq);
  }

  get size(): number {
    if (this.branchSeqs === null) return this.host.secondaryIndex.keyset.size;
    let count = 0;
    for (const id of this.host.secondaryIndex.keyOrder) {
      if (this.host.secondaryIndex.resolveSeq(id, this.branchSeqs) !== undefined) count += 1;
    }
    return count;
  }

  *keys(): MapIterator<string> {
    const idx = this.host.secondaryIndex;
    if (this.branchSeqs === null) {
      yield* idx.keyOrder;
      return;
    }
    for (const id of idx.keyOrder) {
      if (idx.resolveSeq(id, this.branchSeqs) !== undefined) yield id;
    }
  }

  *entries(): MapIterator<[string, unknown]> {
    const idx = this.host.secondaryIndex;
    for (const id of idx.keyOrder) {
      const seq = idx.resolveSeq(id, this.branchSeqs);
      if (seq !== undefined) {
        yield [id, this.host.readRecordAtSeq(id, seq)];
      }
    }
  }

  *values(): MapIterator<unknown> {
    for (const [, value] of this.entries()) yield value;
  }

  [Symbol.iterator](): MapIterator<[string, unknown]> {
    return this.entries();
  }

  forEach(callback: (value: unknown, key: string, map: ReadonlyMap<string, unknown>) => void, thisArg?: unknown): void {
    for (const [k, v] of this.entries()) {
      callback.call(thisArg, v, k, this);
    }
  }
}
