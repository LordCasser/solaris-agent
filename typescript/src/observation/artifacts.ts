/** Controlled, branch-scoped, SHA-256-verified read-only artifact slicing (`readArtifact`) and zero-disk-I/O provenance (`artifactSource`, L5). */
import { join } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import {
  getBranchMetaView,
  type BranchMetaView,
  type IndexedCallSlot,
  type IndexedMessageSlot,
  type IndexedRequestSlot,
} from '../records/branchMetaView.js';
import { parseMessageKey } from '../records/conversation.js';
import { checkedTimeline, type TimelineBranch, type TimelineIndex } from '../records/timeline.js';
import { inspectPreparedArtifactRef, inspectRawArguments } from '../runtime/tools/arguments.js';
import { ARTIFACT_REF, CONTINUATION_REF, readVerifiedRegularArtifact } from '../runtime/tools/evidence.js';
import { isJsonObject } from '../util/json.js';

export const DEFAULT_READ_ARTIFACT_LIMIT = 1_048_576;
export const MAX_READ_ARTIFACT_LIMIT = 20_971_520;

export type ArtifactKind = 'json' | 'text' | 'binary';

export type ReadArtifactOptions = {
  readonly branchId?: string;
  readonly offset?: number;
  readonly limit?: number;
};

export type ArtifactSourceOptions = {
  readonly branchId?: string;
};

export type ArtifactSource =
  | {
      readonly artifactRef: string;
      readonly sha256: string;
      readonly contentKind: 'text';
      readonly kind: 'tool_continuation';
      readonly callRef: string;
      readonly toolName: string;
      readonly conversationId: string;
      readonly turnId?: string;
    }
  | {
      readonly artifactRef: string;
      readonly sha256: string;
      readonly contentKind: 'json';
      readonly kind: 'tool_evidence' | 'tool_arguments' | 'tool_prepared';
      readonly callRef: string;
      readonly toolName: string;
      readonly conversationId: string;
      readonly turnId?: string;
    }
  | {
      readonly artifactRef: string;
      readonly sha256: string;
      readonly contentKind: 'json';
      readonly kind: 'response_body';
      readonly requestRef: string;
      readonly conversationId: string;
      readonly turnId?: string;
      readonly model: string;
      readonly purpose: string;
    }
  | {
      readonly artifactRef: string;
      readonly sha256: string;
      readonly contentKind: 'binary';
      readonly kind: 'tool_image';
      readonly callRef: string;
      readonly toolName: string;
      readonly conversationId: string;
      readonly turnId?: string;
    }
  | {
      readonly artifactRef: string;
      readonly sha256: string;
      readonly contentKind: 'binary';
      readonly kind: 'message_image';
      readonly conversationId: string;
      readonly turnId?: string;
      readonly messageIndex: number;
      readonly role: 'system' | 'user' | 'assistant' | 'tool' | 'event';
      readonly callRef?: string;
      readonly toolName?: string;
    };

export type ArtifactSlice = {
  readonly artifactRef: string;
  readonly sha256: string;
  readonly kind: ArtifactKind;
  readonly bytes: Uint8Array;
  readonly offset: number;
  readonly totalBytes: number;
  readonly done: boolean;
  readonly source: ArtifactSource;
};

export type ValidatedArtifactSourceInput = {
  readonly artifactRef: string;
  readonly isContinuation: boolean;
  readonly branchId?: string;
};

export type ValidatedReadArtifactInput = ValidatedArtifactSourceInput & {
  readonly offset: number;
  readonly limit: number;
};

type ResolvedArtifactTarget = {
  readonly filePath: string;
  readonly expectedSha256: string;
  readonly kind: ArtifactKind;
  readonly source: ArtifactSource;
};

const ALLOWED_READ_OPTION_KEYS: ReadonlySet<string> = new Set(['branchId', 'offset', 'limit']);
const ALLOWED_SOURCE_OPTION_KEYS: ReadonlySet<string> = new Set(['branchId']);

function invalidArg(field?: string): ServiceError {
  return new ServiceError('invalid-arguments', 400, field === undefined ? undefined : { field });
}

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Validate `artifactRef` and `options` for `artifactSource` before touching branch state. */
export function validateArtifactSourceInput(
  artifactRef: unknown,
  options?: unknown,
): ValidatedArtifactSourceInput {
  if (typeof artifactRef !== 'string') throw invalidArg('artifactRef');
  const isContinuation = CONTINUATION_REF.test(artifactRef);
  if (!isContinuation && !ARTIFACT_REF.test(artifactRef)) {
    throw invalidArg('artifactRef');
  }

  let branchId: string | undefined;
  if (options !== undefined) {
    if (!isJsonObject(options)) throw invalidArg();
    for (const key of Object.keys(options)) {
      if (!ALLOWED_SOURCE_OPTION_KEYS.has(key)) throw invalidArg(key);
    }
    if (options.branchId !== undefined) {
      if (typeof options.branchId !== 'string') throw invalidArg('branchId');
      branchId = options.branchId;
    }
  }

  return { artifactRef, isContinuation, branchId };
}

/** Validate `artifactRef` and `options` for `readArtifact` before touching branch state or disk. */
export function validateReadArtifactInput(
  artifactRef: unknown,
  options?: unknown,
): ValidatedReadArtifactInput {
  if (typeof artifactRef !== 'string') throw invalidArg('artifactRef');
  const isContinuation = CONTINUATION_REF.test(artifactRef);
  if (!isContinuation && !ARTIFACT_REF.test(artifactRef)) {
    throw invalidArg('artifactRef');
  }

  let branchId: string | undefined;
  let offset = 0;
  let limit = DEFAULT_READ_ARTIFACT_LIMIT;

  if (options !== undefined) {
    if (!isJsonObject(options)) throw invalidArg();
    for (const key of Object.keys(options)) {
      if (!ALLOWED_READ_OPTION_KEYS.has(key)) throw invalidArg(key);
    }
    if (options.branchId !== undefined) {
      if (typeof options.branchId !== 'string') throw invalidArg('branchId');
      branchId = options.branchId;
    }
    if (options.offset !== undefined) {
      if (typeof options.offset !== 'number' || !Number.isSafeInteger(options.offset) || options.offset < 0) {
        throw invalidArg('offset');
      }
      offset = options.offset;
    }
    if (options.limit !== undefined) {
      if (
        typeof options.limit !== 'number'
        || !Number.isSafeInteger(options.limit)
        || options.limit < 1
        || options.limit > MAX_READ_ARTIFACT_LIMIT
      ) {
        throw invalidArg('limit');
      }
      limit = options.limit;
    }
  }

  return { artifactRef, isContinuation, branchId, offset, limit };
}

/** Build timeline-interval visibility predicate for non-timeline accounting commits (design §4.3). */
function buildAccountingSeqVisibility(
  timeline: TimelineIndex,
  targetBranchId: string,
): { readonly nodeSeqs: ReadonlySet<number>; readonly isAccountingSeqVisible: (seq: number) => boolean } {
  const nodeSeqs = new Set<number>();
  for (const node of timeline.nodes.values()) {
    nodeSeqs.add(node.seq);
  }
  const sortedBranches = [...timeline.branches.values()].sort((a, b) => {
    if (a.createdSeq !== b.createdSeq) return a.createdSeq - b.createdSeq;
    return asciiCompare(a.branchId, b.branchId);
  });

  const writeBranchOf = (seq: number): TimelineBranch | null => {
    let best: TimelineBranch | null = null;
    for (const b of sortedBranches) {
      if (b.createdSeq <= seq) best = b;
      else break;
    }
    return best;
  };

  const ancestorCutSeq = new Map<string, number>();
  const visited = new Set<string>();
  let curr = timeline.branches.get(targetBranchId);
  while (curr !== undefined && !visited.has(curr.branchId)) {
    visited.add(curr.branchId);
    const baseNode = timeline.nodes.get(curr.baseHead);
    if (baseNode === undefined) break;
    const baseSeq = baseNode.seq;
    const anc = writeBranchOf(baseSeq);
    if (anc === null || anc.branchId === curr.branchId) break;
    ancestorCutSeq.set(anc.branchId, baseSeq);
    curr = anc;
  }

  return {
    nodeSeqs,
    isAccountingSeqVisible(seq: number): boolean {
      const wb = writeBranchOf(seq);
      if (wb === null) return false;
      if (wb.branchId === targetBranchId) return true;
      const cut = ancestorCutSeq.get(wb.branchId);
      return cut !== undefined && seq <= cut;
    },
  };
}

function compareCallSlots(a: IndexedCallSlot, b: IndexedCallSlot, metaView: BranchMetaView): number {
  const aSeq = metaView.firstCommitSeq(`call:${a.meta.callRef}`) ?? a.seq;
  const bSeq = metaView.firstCommitSeq(`call:${b.meta.callRef}`) ?? b.seq;
  if (aSeq !== bSeq) return aSeq - bSeq;
  const aIdx = metaView.firstCallChangeIndex?.(a.meta.callRef) ?? a.meta.changeIndex;
  const bIdx = metaView.firstCallChangeIndex?.(b.meta.callRef) ?? b.meta.changeIndex;
  if (aIdx !== bIdx) return aIdx - bIdx;
  return asciiCompare(a.meta.callRef, b.meta.callRef);
}

function pickEarliestCall(
  calls: readonly IndexedCallSlot[],
  metaView: BranchMetaView,
  predicate: (slot: IndexedCallSlot) => boolean,
): IndexedCallSlot | null {
  let best: IndexedCallSlot | null = null;
  for (const slot of calls) {
    if (!predicate(slot)) continue;
    if (best === null || compareCallSlots(slot, best, metaView) < 0) {
      best = slot;
    }
  }
  return best;
}

function compareRequestSlots(a: IndexedRequestSlot, b: IndexedRequestSlot): number {
  if (a.seq !== b.seq) return a.seq - b.seq;
  return asciiCompare(a.meta.requestRef, b.meta.requestRef);
}

function compareMessageSlots(a: IndexedMessageSlot, b: IndexedMessageSlot): number {
  const cmpCid = asciiCompare(a.meta.cid, b.meta.cid);
  if (cmpCid !== 0) return cmpCid;
  return a.meta.index - b.meta.index;
}

function buildToolCallSource(
  slot: IndexedCallSlot,
  artifactRef: string,
  sha256: string,
  kind: 'tool_continuation' | 'tool_evidence' | 'tool_arguments' | 'tool_prepared' | 'tool_image',
): ArtifactSource {
  const turnId = slot.meta.turnId.length > 0 ? slot.meta.turnId : undefined;
  const base = {
    artifactRef,
    sha256,
    callRef: slot.meta.callRef,
    toolName: slot.meta.name,
    conversationId: slot.meta.conversationId,
    ...(turnId === undefined ? {} : { turnId }),
  };
  if (kind === 'tool_continuation') {
    return { ...base, contentKind: 'text', kind };
  }
  if (kind === 'tool_image') {
    return { ...base, contentKind: 'binary', kind };
  }
  return { ...base, contentKind: 'json', kind };
}

function buildRequestSource(slot: IndexedRequestSlot, artifactRef: string): ArtifactSource {
  const turnId = typeof slot.meta.turnId === 'string' && slot.meta.turnId.length > 0
    ? slot.meta.turnId
    : undefined;
  return {
    artifactRef,
    sha256: artifactRef,
    contentKind: 'json',
    kind: 'response_body',
    requestRef: slot.meta.requestRef,
    conversationId: slot.meta.conversationId ?? '',
    ...(turnId === undefined ? {} : { turnId }),
    model: slot.meta.model,
    purpose: slot.meta.purpose,
  };
}

function buildMessageImageSource(slot: IndexedMessageSlot, artifactRef: string): ArtifactSource {
  const turnId = typeof slot.meta.turnId === 'string' && slot.meta.turnId.length > 0
    ? slot.meta.turnId
    : undefined;
  const callRef = typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0
    ? slot.meta.callRef
    : undefined;
  const toolName = typeof slot.meta.name === 'string' && slot.meta.name.length > 0
    ? slot.meta.name
    : undefined;
  return {
    artifactRef,
    sha256: artifactRef,
    contentKind: 'binary',
    kind: 'message_image',
    conversationId: slot.meta.cid,
    ...(turnId === undefined ? {} : { turnId }),
    messageIndex: slot.meta.index,
    role: slot.meta.role,
    ...(callRef === undefined ? {} : { callRef }),
    ...(toolName === undefined ? {} : { toolName }),
  };
}

/** Resolve committed branch-scoped artifact ownership and provenance following the strict deterministic
 *  cross-language tier order & tie-breaking rules (design §4.1):
 *  - Tier 0 (`p1.<64-hex>`): `CallMeta.p1`, earliest `(firstCommitSeq ASC, changeIndex ASC)`
 *  - Tier (a1) `evidenceArtifactRef` -> (a2) `argsArtifactRef` -> (a3) `preparedArtifactRef`
 *  - Tier (b) merged visible timeline + accounting `RequestMeta.resultBodyArtifactRef`, earliest `(commitSeq ASC, requestRef ASCII ASC)`
 *  - Tier (c) `CallMeta.continuationDigest`, earliest `(firstCommitSeq ASC, changeIndex ASC)`
 *  - Tier (d1) `CallMeta.receiptImageRefs` BEFORE Tier (d2) `MessageMeta.imageArtifactRefs` `(conversationId ASCII ASC, messageIndex ASC)`.
 *  Performs ZERO `artifacts/` disk reads and ZERO `journal.jsonl` body `pread`s when `BranchMetaView` is attached. */
function resolveOwnedArtifactTarget(params: {
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly journalRecords: ReadonlyMap<string, unknown>;
  readonly targetBranchId: string | null;
  readonly artifactRef: string;
  readonly isContinuation: boolean;
  readonly artifactsDir: string;
  readonly responseArtifactsDir: string;
}): ResolvedArtifactTarget | null {
  const {
    branchRecords,
    journalRecords,
    targetBranchId,
    artifactRef,
    isContinuation,
    artifactsDir,
    responseArtifactsDir,
  } = params;
  const metaView = getBranchMetaView(branchRecords);

  if (metaView !== undefined) {
    const calls = metaView.calls();

    // Tier 0: Continuation locator `p1.<64-hex>`: literal match on visible `CallMeta.p1`.
    if (isContinuation) {
      const winner = pickEarliestCall(
        calls,
        metaView,
        slot =>
          slot.meta.p1 === artifactRef
          && slot.meta.continuationDigest !== undefined
          && ARTIFACT_REF.test(slot.meta.continuationDigest),
      );
      if (winner === null) return null;
      const digest = winner.meta.continuationDigest!;
      return {
        filePath: join(artifactsDir, `${digest}.json`),
        expectedSha256: digest,
        kind: 'text',
        source: buildToolCallSource(winner, artifactRef, digest, 'tool_continuation'),
      };
    }

    // Tier (a1): CallMeta.evidenceArtifactRef (`tool_evidence`)
    const evidenceWinner = pickEarliestCall(calls, metaView, slot => slot.meta.evidenceArtifactRef === artifactRef);
    if (evidenceWinner !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: buildToolCallSource(evidenceWinner, artifactRef, artifactRef, 'tool_evidence'),
      };
    }

    // Tier (a2): CallMeta.argsArtifactRef (`tool_arguments`)
    const argsWinner = pickEarliestCall(calls, metaView, slot => slot.meta.argsArtifactRef === artifactRef);
    if (argsWinner !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: buildToolCallSource(argsWinner, artifactRef, artifactRef, 'tool_arguments'),
      };
    }

    // Tier (a3): CallMeta.preparedArtifactRef (`tool_prepared`)
    const preparedWinner = pickEarliestCall(calls, metaView, slot => slot.meta.preparedArtifactRef === artifactRef);
    if (preparedWinner !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: buildToolCallSource(preparedWinner, artifactRef, artifactRef, 'tool_prepared'),
      };
    }

    // Tier (b): Merged visible timeline + visible accounting `RequestMeta.resultBodyArtifactRef` (`response_body`)
    const mergedRequestByRef = new Map<string, IndexedRequestSlot>();
    for (const slot of metaView.requests()) {
      if (slot.meta.resultBodyArtifactRef === artifactRef) {
        mergedRequestByRef.set(slot.meta.requestRef, slot);
      }
    }
    if (targetBranchId !== null && metaView.allPhysicalRequests !== undefined) {
      let accountingVisibility: ReturnType<typeof buildAccountingSeqVisibility> | null = null;
      for (const slot of metaView.allPhysicalRequests()) {
        if (slot.meta.resultBodyArtifactRef !== artifactRef) continue;
        if (mergedRequestByRef.has(slot.meta.requestRef)) continue;
        if (accountingVisibility === null) {
          accountingVisibility = buildAccountingSeqVisibility(checkedTimeline(journalRecords), targetBranchId);
        }
        if (!accountingVisibility.nodeSeqs.has(slot.seq) && accountingVisibility.isAccountingSeqVisible(slot.seq)) {
          const prev = mergedRequestByRef.get(slot.meta.requestRef);
          if (prev === undefined || slot.seq > prev.seq) {
            mergedRequestByRef.set(slot.meta.requestRef, slot);
          }
        }
      }
    }
    let bestRequest: IndexedRequestSlot | null = null;
    for (const slot of mergedRequestByRef.values()) {
      if (bestRequest === null || compareRequestSlots(slot, bestRequest) < 0) {
        bestRequest = slot;
      }
    }
    if (bestRequest !== null) {
      return {
        filePath: join(responseArtifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: buildRequestSource(bestRequest, artifactRef),
      };
    }

    // Tier (c): CallMeta.continuationDigest (`tool_continuation`)
    const contWinner = pickEarliestCall(calls, metaView, slot => slot.meta.continuationDigest === artifactRef);
    if (contWinner !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'text',
        source: buildToolCallSource(contWinner, artifactRef, artifactRef, 'tool_continuation'),
      };
    }

    // Tier (d1): CallMeta.receiptImageRefs (`tool_image`) — strictly BEFORE Tier (d2)!
    const toolImageWinner = pickEarliestCall(
      calls,
      metaView,
      slot => slot.meta.receiptImageRefs?.includes(artifactRef) === true,
    );
    if (toolImageWinner !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.bin`),
        expectedSha256: artifactRef,
        kind: 'binary',
        source: buildToolCallSource(toolImageWinner, artifactRef, artifactRef, 'tool_image'),
      };
    }

    // Tier (d2): MessageMeta.imageArtifactRefs (`message_image`), earliest `(conversationId ASCII ASC, messageIndex ASC)`
    let bestMessage: IndexedMessageSlot | null = null;
    for (const slot of metaView.allMessages()) {
      if (slot.meta.imageArtifactRefs?.includes(artifactRef) !== true) continue;
      if (bestMessage === null || compareMessageSlots(slot, bestMessage) < 0) {
        bestMessage = slot;
      }
    }
    if (bestMessage !== null) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.bin`),
        expectedSha256: artifactRef,
        kind: 'binary',
        source: buildMessageImageSource(bestMessage, artifactRef),
      };
    }

    return null;
  }

  // Fallback for plain Map without attached BranchMetaView (maintains identical tier precedence & deterministic sorting).
  const callEntries: Array<{ readonly callRef: string; readonly val: Record<string, unknown> }> = [];
  const reqEntries: Array<{ readonly requestRef: string; readonly val: Record<string, unknown> }> = [];
  const msgEntries: Array<{ readonly cid: string; readonly index: number; readonly val: Record<string, unknown> }> = [];
  for (const key of branchRecords.keys()) {
    const val = branchRecords.get(key);
    if (!isJsonObject(val)) continue;
    if (key.startsWith('call:')) {
      callEntries.push({ callRef: key.slice('call:'.length), val });
    } else if (key.startsWith('request:')) {
      reqEntries.push({ requestRef: key.slice('request:'.length), val });
    } else {
      const parsed = parseMessageKey(key);
      if (parsed !== null) msgEntries.push({ cid: parsed.conversationId, index: parsed.index, val });
    }
  }
  callEntries.sort((a, b) => asciiCompare(a.callRef, b.callRef));
  reqEntries.sort((a, b) => asciiCompare(a.requestRef, b.requestRef));
  msgEntries.sort((a, b) => asciiCompare(a.cid, b.cid) || (a.index - b.index));

  const fallbackCallSource = (
    entry: { readonly callRef: string; readonly val: Record<string, unknown> },
    sha256: string,
    kind: 'tool_continuation' | 'tool_evidence' | 'tool_arguments' | 'tool_prepared' | 'tool_image',
  ): ArtifactSource => {
    const turnId = typeof entry.val.turnId === 'string' && entry.val.turnId.length > 0 ? entry.val.turnId : undefined;
    const base = {
      artifactRef,
      sha256,
      callRef: entry.callRef,
      toolName: typeof entry.val.name === 'string' ? entry.val.name : '',
      conversationId: typeof entry.val.conversationId === 'string' ? entry.val.conversationId : '',
      ...(turnId === undefined ? {} : { turnId }),
    };
    if (kind === 'tool_continuation') return { ...base, contentKind: 'text', kind };
    if (kind === 'tool_image') return { ...base, contentKind: 'binary', kind };
    return { ...base, contentKind: 'json', kind };
  };

  if (isContinuation) {
    for (const entry of callEntries) {
      const cont = entry.val.continuation;
      if (isJsonObject(cont) && cont.p1 === artifactRef && typeof cont.digest === 'string' && ARTIFACT_REF.test(cont.digest)) {
        return {
          filePath: join(artifactsDir, `${cont.digest}.json`),
          expectedSha256: cont.digest,
          kind: 'text',
          source: fallbackCallSource(entry, cont.digest, 'tool_continuation'),
        };
      }
    }
    return null;
  }

  // (a1)
  for (const entry of callEntries) {
    if (isJsonObject(entry.val.evidence) && entry.val.evidence.artifactRef === artifactRef) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: fallbackCallSource(entry, artifactRef, 'tool_evidence'),
      };
    }
  }
  // (a2)
  for (const entry of callEntries) {
    const inspected = typeof entry.val.rawArguments === 'string'
      ? inspectRawArguments(entry.val.rawArguments)
      : null;
    if (inspected?.kind === 'offloaded' && inspected.argumentsArtifactRef === artifactRef) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: fallbackCallSource(entry, artifactRef, 'tool_arguments'),
      };
    }
  }
  // (a3)
  for (const entry of callEntries) {
    if (inspectPreparedArtifactRef(entry.val.prepared)?.preparedArtifactRef === artifactRef) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: fallbackCallSource(entry, artifactRef, 'tool_prepared'),
      };
    }
  }
  // (b)
  for (const entry of reqEntries) {
    if (isJsonObject(entry.val.resultBody) && entry.val.resultBody.artifactRef === artifactRef) {
      const owner = isJsonObject(entry.val.owner) ? entry.val.owner : null;
      const turnId = owner !== null && typeof owner.turnId === 'string' && owner.turnId.length > 0 ? owner.turnId : undefined;
      return {
        filePath: join(responseArtifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'json',
        source: {
          artifactRef,
          sha256: artifactRef,
          contentKind: 'json',
          kind: 'response_body',
          requestRef: entry.requestRef,
          conversationId: owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : '',
          ...(turnId === undefined ? {} : { turnId }),
          model: typeof entry.val.model === 'string' ? entry.val.model : '',
          purpose: typeof entry.val.purpose === 'string' ? entry.val.purpose : '',
        },
      };
    }
  }
  // (c)
  for (const entry of callEntries) {
    if (isJsonObject(entry.val.continuation) && entry.val.continuation.digest === artifactRef) {
      return {
        filePath: join(artifactsDir, `${artifactRef}.json`),
        expectedSha256: artifactRef,
        kind: 'text',
        source: fallbackCallSource(entry, artifactRef, 'tool_continuation'),
      };
    }
  }
  // (d1)
  for (const entry of callEntries) {
    if (!Array.isArray(entry.val.receiptParts)) continue;
    for (const part of entry.val.receiptParts) {
      if (isJsonObject(part) && part.type === 'image' && part.artifactRef === artifactRef) {
        return {
          filePath: join(artifactsDir, `${artifactRef}.bin`),
          expectedSha256: artifactRef,
          kind: 'binary',
          source: fallbackCallSource(entry, artifactRef, 'tool_image'),
        };
      }
    }
  }
  // (d2)
  for (const entry of msgEntries) {
    if (!Array.isArray(entry.val.parts)) continue;
    for (const part of entry.val.parts) {
      if (isJsonObject(part) && part.type === 'image' && part.artifactRef === artifactRef) {
        const role = entry.val.role;
        const safeRole = role === 'system' || role === 'user' || role === 'assistant' || role === 'tool' || role === 'event' ? role : 'user';
        const turnId = typeof entry.val.turnId === 'string' && entry.val.turnId.length > 0 ? entry.val.turnId : undefined;
        const callRef = typeof entry.val.callRef === 'string' && entry.val.callRef.length > 0 ? entry.val.callRef : undefined;
        const toolName = typeof entry.val.name === 'string' && entry.val.name.length > 0 ? entry.val.name : undefined;
        return {
          filePath: join(artifactsDir, `${artifactRef}.bin`),
          expectedSha256: artifactRef,
          kind: 'binary',
          source: {
            artifactRef,
            sha256: artifactRef,
            contentKind: 'binary',
            kind: 'message_image',
            conversationId: entry.cid,
            ...(turnId === undefined ? {} : { turnId }),
            messageIndex: entry.index,
            role: safeRole,
            ...(callRef === undefined ? {} : { callRef }),
            ...(toolName === undefined ? {} : { toolName }),
          },
        };
      }
    }
  }
  return null;
}

/** Resolve zero-disk-I/O branch-scoped artifact provenance (`null` if unowned on target branch).
 *  Never touches `artifacts/` files and performs zero `journal.jsonl` body `pread`s on indexed sessions. */
export function resolveBranchArtifactSource(params: {
  readonly input: ValidatedArtifactSourceInput;
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly journalRecords: ReadonlyMap<string, unknown>;
  readonly targetBranchId: string | null;
  readonly artifactsDir: string;
  readonly responseArtifactsDir: string;
}): ArtifactSource | null {
  const { input, branchRecords, journalRecords, targetBranchId, artifactsDir, responseArtifactsDir } = params;
  const target = resolveOwnedArtifactTarget({
    branchRecords,
    journalRecords,
    targetBranchId,
    artifactRef: input.artifactRef,
    isContinuation: input.isContinuation,
    artifactsDir,
    responseArtifactsDir,
  });
  return target?.source ?? null;
}

/** Execute branch-scoped, anti-symlink, full-file SHA-256 verified bounded artifact slicing. */
export function readBranchArtifact(params: {
  readonly input: ValidatedReadArtifactInput;
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly journalRecords: ReadonlyMap<string, unknown>;
  readonly targetBranchId: string | null;
  readonly artifactsDir: string;
  readonly responseArtifactsDir: string;
}): ArtifactSlice {
  const { input, branchRecords, journalRecords, targetBranchId, artifactsDir, responseArtifactsDir } = params;
  const target = resolveOwnedArtifactTarget({
    branchRecords,
    journalRecords,
    targetBranchId,
    artifactRef: input.artifactRef,
    isContinuation: input.isContinuation,
    artifactsDir,
    responseArtifactsDir,
  });
  if (target === null) {
    throw new ServiceError('artifact-not-found', 404, { artifactRef: input.artifactRef });
  }

  // Always check non-symlink regular file + full-file SHA-256 BEFORE applying offset/limit slicing.
  const raw = readVerifiedRegularArtifact(target.filePath, target.expectedSha256);
  const totalBytes = raw.byteLength;

  if (input.offset >= totalBytes) {
    return {
      artifactRef: input.artifactRef,
      sha256: target.expectedSha256,
      kind: target.kind,
      bytes: new Uint8Array(0),
      offset: input.offset,
      totalBytes,
      done: true,
      source: target.source,
    };
  }

  const end = Math.min(input.offset + input.limit, totalBytes);
  const slice = new Uint8Array(end - input.offset);
  slice.set(raw.subarray(input.offset, end));
  return {
    artifactRef: input.artifactRef,
    sha256: target.expectedSha256,
    kind: target.kind,
    bytes: slice,
    offset: input.offset,
    totalBytes,
    done: end >= totalBytes,
    source: target.source,
  };
}
