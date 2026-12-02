/** Controlled, branch-scoped, SHA-256-verified read-only artifact slicing (`readArtifact`, L5). */
import { createHash } from 'node:crypto';
import { closeSync, constants, fstatSync, lstatSync, openSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import { parseMessageKey } from '../records/conversation.js';
import { checkedTimeline, type TimelineBranch, type TimelineIndex } from '../records/timeline.js';
import { ARTIFACT_REF, CONTINUATION_REF } from '../runtime/tools/evidence.js';
import { isJsonObject } from '../util/json.js';

export const DEFAULT_READ_ARTIFACT_LIMIT = 1_048_576;
export const MAX_READ_ARTIFACT_LIMIT = 20_971_520;

export type ArtifactKind = 'json' | 'text' | 'binary';

export type ReadArtifactOptions = {
  readonly branchId?: string;
  readonly offset?: number;
  readonly limit?: number;
};

export type ArtifactSlice = {
  readonly artifactRef: string;
  readonly sha256: string;
  readonly kind: ArtifactKind;
  readonly bytes: Uint8Array;
  readonly offset: number;
  readonly totalBytes: number;
  readonly done: boolean;
};

export type ValidatedReadArtifactInput = {
  readonly artifactRef: string;
  readonly isContinuation: boolean;
  readonly branchId?: string;
  readonly offset: number;
  readonly limit: number;
};

type ResolvedArtifactTarget = {
  readonly filePath: string;
  readonly expectedSha256: string;
  readonly kind: ArtifactKind;
};

const ALLOWED_OPTION_KEYS: ReadonlySet<string> = new Set(['branchId', 'offset', 'limit']);

function invalidArg(field?: string): ServiceError {
  return new ServiceError('invalid-arguments', 400, field === undefined ? undefined : { field });
}

/** Validate `artifactRef` and `options` before touching branch state or disk. */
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
      if (!ALLOWED_OPTION_KEYS.has(key)) throw invalidArg(key);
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
    return a.branchId < b.branchId ? -1 : a.branchId > b.branchId ? 1 : 0;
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

function extractRawArgsRef(raw: unknown): string | undefined {
  if (typeof raw !== 'string' || !raw.startsWith('{"argumentsRef":"') || !raw.endsWith('}')) return undefined;
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    if (isJsonObject(parsed) && typeof parsed.argumentsRef === 'string' && ARTIFACT_REF.test(parsed.argumentsRef)) {
      return parsed.argumentsRef;
    }
  } catch {
    // Ignore non-marker arguments text.
  }
  return undefined;
}

/** Resolve committed branch-scoped artifact ownership following the strict deterministic precedence in design §4.3. */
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

  // 1. Continuation locator `p1.<64-hex>`: literal match on visible `CallMeta.p1`.
  if (isContinuation) {
    if (metaView !== undefined) {
      for (const slot of metaView.calls()) {
        if (
          slot.meta.p1 === artifactRef
          && slot.meta.continuationDigest !== undefined
          && ARTIFACT_REF.test(slot.meta.continuationDigest)
        ) {
          return {
            filePath: join(artifactsDir, `${slot.meta.continuationDigest}.json`),
            expectedSha256: slot.meta.continuationDigest,
            kind: 'text',
          };
        }
      }
      return null;
    }
    for (const key of branchRecords.keys()) {
      if (!key.startsWith('call:')) continue;
      const val = branchRecords.get(key);
      if (
        isJsonObject(val)
        && isJsonObject(val.continuation)
        && val.continuation.p1 === artifactRef
        && typeof val.continuation.digest === 'string'
        && ARTIFACT_REF.test(val.continuation.digest)
      ) {
        return {
          filePath: join(artifactsDir, `${val.continuation.digest}.json`),
          expectedSha256: val.continuation.digest,
          kind: 'text',
        };
      }
    }
    return null;
  }

  // 2. Bare `<64-hex>` in strict precedence: (a) -> (b) -> (c) -> (d).
  if (metaView !== undefined) {
    const calls = metaView.calls();
    // (a) CallMeta.{evidenceArtifactRef, argsArtifactRef, preparedArtifactRef} -> artifactsDir/<ref>.json ('json')
    for (const slot of calls) {
      if (
        slot.meta.evidenceArtifactRef === artifactRef
        || slot.meta.argsArtifactRef === artifactRef
        || slot.meta.preparedArtifactRef === artifactRef
      ) {
        return {
          filePath: join(artifactsDir, `${artifactRef}.json`),
          expectedSha256: artifactRef,
          kind: 'json',
        };
      }
    }

    // (b) Branch-visible RequestMeta.resultBodyArtifactRef -> responseArtifactsDir/<ref>.json ('json')
    for (const slot of metaView.requests()) {
      if (slot.meta.resultBodyArtifactRef === artifactRef) {
        return {
          filePath: join(responseArtifactsDir, `${artifactRef}.json`),
          expectedSha256: artifactRef,
          kind: 'json',
        };
      }
    }
    if (targetBranchId !== null && metaView.allPhysicalRequests !== undefined) {
      let accountingVisibility: ReturnType<typeof buildAccountingSeqVisibility> | null = null;
      for (const slot of metaView.allPhysicalRequests()) {
        if (slot.meta.resultBodyArtifactRef !== artifactRef) continue;
        if (accountingVisibility === null) {
          accountingVisibility = buildAccountingSeqVisibility(checkedTimeline(journalRecords), targetBranchId);
        }
        if (!accountingVisibility.nodeSeqs.has(slot.seq) && accountingVisibility.isAccountingSeqVisible(slot.seq)) {
          return {
            filePath: join(responseArtifactsDir, `${artifactRef}.json`),
            expectedSha256: artifactRef,
            kind: 'json',
          };
        }
      }
    }

    // (c) CallMeta.continuationDigest -> artifactsDir/<ref>.json ('text')
    for (const slot of calls) {
      if (slot.meta.continuationDigest === artifactRef) {
        return {
          filePath: join(artifactsDir, `${artifactRef}.json`),
          expectedSha256: artifactRef,
          kind: 'text',
        };
      }
    }

    // (d) MessageMeta.imageArtifactRefs / CallMeta.receiptImageRefs (external only) -> artifactsDir/<ref>.bin ('binary')
    for (const slot of metaView.allMessages()) {
      if (slot.meta.imageArtifactRefs?.includes(artifactRef)) {
        return {
          filePath: join(artifactsDir, `${artifactRef}.bin`),
          expectedSha256: artifactRef,
          kind: 'binary',
        };
      }
    }
    for (const slot of calls) {
      if (slot.meta.receiptImageRefs?.includes(artifactRef)) {
        return {
          filePath: join(artifactsDir, `${artifactRef}.bin`),
          expectedSha256: artifactRef,
          kind: 'binary',
        };
      }
    }
    return null;
  }

  // Fallback for plain Map without attached BranchMetaView.
  const callVals: Record<string, unknown>[] = [];
  const reqVals: Record<string, unknown>[] = [];
  const msgVals: Record<string, unknown>[] = [];
  for (const key of branchRecords.keys()) {
    const val = branchRecords.get(key);
    if (!isJsonObject(val)) continue;
    if (key.startsWith('call:')) callVals.push(val);
    else if (key.startsWith('request:')) reqVals.push(val);
    else if (parseMessageKey(key) !== null) msgVals.push(val);
  }

  // (a)
  for (const val of callVals) {
    const evRef = isJsonObject(val.evidence) && typeof val.evidence.artifactRef === 'string' ? val.evidence.artifactRef : undefined;
    const argsRef = extractRawArgsRef(val.rawArguments);
    const prepRef = isJsonObject(val.prepared) && typeof val.prepared.preparedRef === 'string' ? val.prepared.preparedRef : undefined;
    if (evRef === artifactRef || argsRef === artifactRef || prepRef === artifactRef) {
      return { filePath: join(artifactsDir, `${artifactRef}.json`), expectedSha256: artifactRef, kind: 'json' };
    }
  }
  // (b)
  for (const val of reqVals) {
    if (isJsonObject(val.resultBody) && val.resultBody.artifactRef === artifactRef) {
      return { filePath: join(responseArtifactsDir, `${artifactRef}.json`), expectedSha256: artifactRef, kind: 'json' };
    }
  }
  // (c)
  for (const val of callVals) {
    if (isJsonObject(val.continuation) && val.continuation.digest === artifactRef) {
      return { filePath: join(artifactsDir, `${artifactRef}.json`), expectedSha256: artifactRef, kind: 'text' };
    }
  }
  // (d)
  for (const val of msgVals) {
    if (!Array.isArray(val.parts)) continue;
    for (const part of val.parts) {
      if (isJsonObject(part) && part.type === 'image' && part.artifactRef === artifactRef) {
        return { filePath: join(artifactsDir, `${artifactRef}.bin`), expectedSha256: artifactRef, kind: 'binary' };
      }
    }
  }
  for (const val of callVals) {
    if (!Array.isArray(val.receiptParts)) continue;
    for (const part of val.receiptParts) {
      if (isJsonObject(part) && part.type === 'image' && part.artifactRef === artifactRef) {
        return { filePath: join(artifactsDir, `${artifactRef}.bin`), expectedSha256: artifactRef, kind: 'binary' };
      }
    }
  }
  return null;
}

/** Verify regular non-symlink file and full-file SHA-256 BEFORE any slicing (`503 artifact-unavailable` on failure). */
function readAndVerifyRegularArtifact(filePath: string, expectedSha256: string): Buffer {
  let fd: number | null = null;
  try {
    const lst = lstatSync(filePath);
    if (!lst.isFile()) {
      throw new ServiceError('artifact-unavailable', 503);
    }
    const noFollow = typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0;
    fd = openSync(filePath, constants.O_RDONLY | noFollow);
    const fst = fstatSync(fd);
    if (!fst.isFile()) {
      throw new ServiceError('artifact-unavailable', 503);
    }
    const raw = readFileSync(fd);
    const actualSha256 = createHash('sha256').update(raw).digest('hex');
    if (actualSha256 !== expectedSha256) {
      throw new ServiceError('artifact-unavailable', 503);
    }
    return raw;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('artifact-unavailable', 503);
  } finally {
    if (fd !== null) {
      try {
        closeSync(fd);
      } catch {
        // Ignore fd close error after read.
      }
    }
  }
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
  const raw = readAndVerifyRegularArtifact(target.filePath, target.expectedSha256);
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
  };
}
