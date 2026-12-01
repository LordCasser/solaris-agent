/** Storage-level session fork engine, bounded zero-side-effect first-line meta/schema pre-check, and async artifact hardlink/copy. */
import {
  closeSync,
  copyFileSync,
  existsSync,
  fsyncSync,
  linkSync,
  mkdirSync,
  openSync,
  read,
  readdirSync,
  readSync,
  renameSync,
  writeSync,
} from 'node:fs';
import { copyFile, link, mkdir, open as openAsync, readdir, rename, stat } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import {
  assertSupportedSessionSchema,
  CONV_PREFIX,
  CONVERSATION_PREFIX,
  parseMessageKey,
  parseTurnKey,
  ROOT_CONVERSATION_ID,
  SESSION_META_KEY,
  SESSION_SCHEMA_VERSION,
  SIDEBAND_PREFIX,
} from '../records/conversation.js';
import { INTERACTION_PREFIX } from '../records/interaction.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  NODE_PREFIX,
  POINT_PREFIX,
  pointReady,
  REWIND_PREFIX,
  visible,
  type VisibleRange,
} from '../records/timeline.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject, persistableReplacer } from '../util/json.js';
import { Journal, MAX_RECORD_BYTES } from './journal.js';
import { readRegionFromFd, STREAM_CHUNK_BYTES } from './journalCodec.js';
import type { SessionPaths } from './layout.js';

const SHA256_HEX = /^[0-9a-f]{64}$/;
const FIRST_LINE_BOUND = MAX_RECORD_BYTES + 1;

function preadAsync(fd: number, buf: Buffer, offset: number, len: number, pos: number): Promise<number> {
  return new Promise((resolve, reject) => {
    read(fd, buf, offset, len, pos, (err, bytesRead) => (err ? reject(err) : resolve(bytesRead)));
  });
}

function readBoundedHeadSync(journalPath: string): Buffer {
  const fd = openSync(journalPath, 'r');
  try {
    const buf = Buffer.alloc(FIRST_LINE_BOUND);
    let total = 0;
    while (total < FIRST_LINE_BOUND) {
      const n = readSync(fd, buf, total, FIRST_LINE_BOUND - total, total);
      if (n === 0) break;
      const nl = buf.indexOf(0x0a, total);
      total += n;
      if (nl >= 0 && nl < total) break;
    }
    return buf.subarray(0, total);
  } finally {
    closeSync(fd);
  }
}

async function readBoundedHeadFromFdAsync(fd: number): Promise<Buffer> {
  const buf = Buffer.alloc(Math.min(STREAM_CHUNK_BYTES, FIRST_LINE_BOUND));
  const chunks: Buffer[] = [];
  let total = 0;
  while (total < FIRST_LINE_BOUND) {
    const want = Math.min(buf.length, FIRST_LINE_BOUND - total);
    const n = await preadAsync(fd, buf, 0, want, total);
    if (n === 0) break;
    const slice = Buffer.from(buf.subarray(0, n));
    chunks.push(slice);
    total += n;
    if (slice.indexOf(0x0a) >= 0) break;
  }
  return chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, total);
}

async function readBoundedHeadPathAsync(journalPath: string): Promise<Buffer> {
  const fh = await openAsync(journalPath, 'r');
  try {
    const buf = Buffer.alloc(Math.min(STREAM_CHUNK_BYTES, FIRST_LINE_BOUND));
    const chunks: Buffer[] = [];
    let total = 0;
    while (total < FIRST_LINE_BOUND) {
      const want = Math.min(buf.length, FIRST_LINE_BOUND - total);
      const { bytesRead } = await fh.read(buf, 0, want, total);
      if (bytesRead === 0) break;
      const slice = Buffer.from(buf.subarray(0, bytesRead));
      chunks.push(slice);
      total += bytesRead;
      if (slice.indexOf(0x0a) >= 0) break;
    }
    return chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks, total);
  } finally {
    await fh.close();
  }
}

/** Extract the authoritative persisted `session:meta.sessionId` if present in loaded records. */
export function persistedSessionIdOf(records: ReadonlyMap<string, unknown>): string | null {
  const meta = records.get(SESSION_META_KEY);
  return isJsonObject(meta) && typeof meta.sessionId === 'string' ? meta.sessionId : null;
}

function checkFirstLineBuffer(raw: Buffer, expectedSessionId: string): void {
  const nl = raw.indexOf(0x0a);
  const firstLine = nl >= 0 ? raw.subarray(0, nl) : raw;
  if (firstLine.length === 0) return;
  try {
    const row = JSON.parse(firstLine.toString('utf8')) as { changes?: Array<{ id?: unknown; value?: unknown }> };
    if (!Array.isArray(row?.changes)) return;
    for (const ch of row.changes) {
      if (ch?.id === SESSION_META_KEY && isJsonObject(ch.value)) {
        if (typeof ch.value.sessionId === 'string' && ch.value.sessionId !== expectedSessionId) {
          throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
        }
        if (
          typeof ch.value.schemaVersion === 'number'
          && Number.isSafeInteger(ch.value.schemaVersion)
          && ch.value.schemaVersion >= 1
          && ch.value.schemaVersion !== SESSION_SCHEMA_VERSION
        ) {
          throw new ServiceError('session-schema-unsupported', 409, {
            found: ch.value.schemaVersion,
            supported: SESSION_SCHEMA_VERSION,
          });
        }
        return;
      }
    }
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    // Defer corrupt-line handling to Journal replay.
  }
}

/** Bounded zero-side-effect first-line pre-check (NEVER reads the full file): rejects case-alias mismatches
 *  (`404 session-not-found`) and unsupported `schemaVersion !== SESSION_SCHEMA_VERSION` (`409 session-schema-unsupported`). */
export function verifyFirstLineSessionMeta(journalPathOrBuf: string | Buffer, expectedSessionId: string): void {
  let raw: Buffer;
  if (typeof journalPathOrBuf === 'string') {
    try {
      raw = readBoundedHeadSync(journalPathOrBuf);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
      }
      return;
    }
  } else {
    raw = journalPathOrBuf.subarray(0, Math.min(journalPathOrBuf.length, FIRST_LINE_BOUND));
  }
  checkFirstLineBuffer(raw, expectedSessionId);
}

/** Non-blocking bounded first-line pre-check using `fs/promises`. */
export async function verifyFirstLineSessionMetaAsync(journalPath: string, expectedSessionId: string): Promise<void> {
  let raw: Buffer;
  try {
    raw = await readBoundedHeadPathAsync(journalPath);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
    }
    return;
  }
  checkFirstLineBuffer(raw, expectedSessionId);
}

/** Non-blocking bounded first-line pre-check over an ALREADY-OPEN pinned numeric `fd`. */
export async function verifyFirstLineSessionMetaFromFdAsync(fd: number, expectedSessionId: string): Promise<void> {
  const raw = await readBoundedHeadFromFdAsync(fd);
  checkFirstLineBuffer(raw, expectedSessionId);
}

export type FirstLineMetaInspection =
  | {
      readonly status: 'ok';
      readonly sessionId: string;
      readonly schemaVersion: number;
      readonly rootConversationId: string;
      readonly rootProfileId: string;
      readonly createdAt: string;
      readonly firstLineLength: number;
    }
  | {
      readonly status: 'unsupported_schema';
      readonly sessionId: string;
      readonly schemaVersion: number;
    }
  | {
      readonly status: 'corrupt';
    };

/** Bounded non-blocking first-line inspection for `listSessionSummaries()` (never reads beyond line 1). */
export async function inspectFirstLineMetaFromFdAsync(
  fd: number,
  expectedSessionId: string,
): Promise<FirstLineMetaInspection> {
  let raw: Buffer;
  try {
    raw = await readBoundedHeadFromFdAsync(fd);
  } catch {
    return { status: 'corrupt' };
  }
  const nl = raw.indexOf(0x0a);
  if (nl < 0) return { status: 'corrupt' };
  const firstLine = raw.subarray(0, nl);
  if (firstLine.length === 0 || firstLine.length > MAX_RECORD_BYTES) return { status: 'corrupt' };
  try {
    const decoded = new TextDecoder('utf-8', { fatal: true }).decode(firstLine);
    const row = JSON.parse(decoded) as { version?: unknown; seq?: unknown; changes?: unknown };
    if (!isJsonObject(row) || row.version !== 1 || row.seq !== 1 || !Array.isArray(row.changes)) {
      return { status: 'corrupt' };
    }
    let metaObj: Record<string, unknown> | null = null;
    const convProfileByCid = new Map<string, string>();
    for (const ch of row.changes) {
      if (!isJsonObject(ch) || typeof ch.id !== 'string' || !isJsonObject(ch.value)) continue;
      if (ch.id === SESSION_META_KEY) metaObj = ch.value;
      else if (ch.id.startsWith(CONVERSATION_PREFIX) && typeof ch.value.profileKey === 'string') {
        convProfileByCid.set(ch.id.slice(CONVERSATION_PREFIX.length), ch.value.profileKey);
      }
    }
    if (metaObj === null) return { status: 'corrupt' };
    if (typeof metaObj.sessionId !== 'string' || metaObj.sessionId !== expectedSessionId) {
      return { status: 'corrupt' };
    }
    const sv = metaObj.schemaVersion;
    if (typeof sv !== 'number' || !Number.isSafeInteger(sv) || sv < 1) {
      return { status: 'corrupt' };
    }
    if (sv !== SESSION_SCHEMA_VERSION) {
      return { status: 'unsupported_schema', sessionId: metaObj.sessionId, schemaVersion: sv };
    }
    if (typeof metaObj.createdAt !== 'string' || metaObj.createdAt.length === 0) {
      return { status: 'corrupt' };
    }
    const rootConvId = typeof metaObj.rootConversationId === 'string' && metaObj.rootConversationId.length > 0
      ? metaObj.rootConversationId
      : ROOT_CONVERSATION_ID;
    const rootProfileId = typeof metaObj.rootProfileId === 'string' && metaObj.rootProfileId.length > 0
      ? metaObj.rootProfileId
      : (convProfileByCid.get(rootConvId) ?? '');
    return {
      status: 'ok',
      sessionId: metaObj.sessionId,
      schemaVersion: sv,
      rootConversationId: rootConvId,
      rootProfileId,
      createdAt: metaObj.createdAt,
      firstLineLength: nl + 1,
    };
  } catch {
    return { status: 'corrupt' };
  }
}

/** Extract exact on-disk artifact filenames required by storage-owned schema slots of rewritten forked journal changes. */
export function collectRequiredArtifacts(
  changes: ReadonlyArray<{ readonly id: string; readonly value: unknown }>,
): { readonly mainFiles: Set<string>; readonly responseFiles: Set<string> } {
  const mainFiles = new Set<string>();
  const responseFiles = new Set<string>();

  const checkArgsMarkerString = (raw: unknown): void => {
    if (typeof raw !== 'string' || !raw.startsWith('{"argumentsRef":"') || !raw.endsWith('}')) return;
    try {
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      if (
        isJsonObject(parsed)
        && Object.keys(parsed).length === 2
        && typeof parsed.argumentsRef === 'string'
        && SHA256_HEX.test(parsed.argumentsRef)
        && typeof parsed.bytes === 'number'
      ) {
        mainFiles.add(`${parsed.argumentsRef}.json`);
      }
    } catch {
      // Not a valid argumentsRef marker string.
    }
  };

  const checkImageParts = (parts: unknown): void => {
    if (!Array.isArray(parts)) return;
    for (const part of parts) {
      if (isJsonObject(part) && part.type === 'image' && typeof part.artifactRef === 'string' && SHA256_HEX.test(part.artifactRef)) {
        mainFiles.add(`${part.artifactRef}.bin`);
      }
    }
  };

  const checkToolCallArgs = (toolCalls: unknown): void => {
    if (!Array.isArray(toolCalls)) return;
    for (const tc of toolCalls) {
      if (isJsonObject(tc)) checkArgsMarkerString(tc.arguments);
    }
  };

  for (const ch of changes) {
    const val = ch.value;
    if (!isJsonObject(val)) continue;

    if (ch.id.startsWith('request:')) {
      if (
        isJsonObject(val.resultBody)
        && Object.keys(val.resultBody).length === 2
        && typeof val.resultBody.artifactRef === 'string'
        && SHA256_HEX.test(val.resultBody.artifactRef)
        && typeof val.resultBody.bytes === 'number'
      ) {
        responseFiles.add(`${val.resultBody.artifactRef}.json`);
      }
      if (Array.isArray(val.messages)) {
        for (const msg of val.messages) {
          if (!isJsonObject(msg)) continue;
          checkImageParts(msg.parts);
          checkToolCallArgs(msg.toolCalls);
        }
      }
      continue;
    }

    if (ch.id.startsWith('call:')) {
      if (
        isJsonObject(val.evidence)
        && Object.keys(val.evidence).length === 2
        && typeof val.evidence.artifactRef === 'string'
        && SHA256_HEX.test(val.evidence.artifactRef)
        && typeof val.evidence.bytes === 'number'
      ) {
        mainFiles.add(`${val.evidence.artifactRef}.json`);
      }
      if (
        isJsonObject(val.prepared)
        && Object.keys(val.prepared).length === 2
        && typeof val.prepared.preparedRef === 'string'
        && SHA256_HEX.test(val.prepared.preparedRef)
        && typeof val.prepared.bytes === 'number'
      ) {
        mainFiles.add(`${val.prepared.preparedRef}.json`);
      }
      checkArgsMarkerString(val.rawArguments);
      if (
        isJsonObject(val.continuation)
        && typeof val.continuation.digest === 'string'
        && SHA256_HEX.test(val.continuation.digest)
        && (val.continuation.kind === 'evidence' || val.continuation.kind === 'projection')
      ) {
        mainFiles.add(`${val.continuation.digest}.json`);
      }
      checkImageParts(val.receiptParts);
      continue;
    }

    if (parseMessageKey(ch.id) !== null) {
      checkImageParts(val.parts);
      checkToolCallArgs(val.toolCalls);
      continue;
    }

    if (ch.id.includes(':pending-directive:')) {
      if (isJsonObject(val.reduced)) {
        checkImageParts(val.reduced.messageParts);
      }
      continue;
    }

    if (ch.id.startsWith('attempt:')) {
      checkToolCallArgs(val.toolCalls);
    }
  }
  return { mainFiles, responseFiles };
}

function resolveVisibleForNode(
  timeline: ReturnType<typeof checkedTimeline>,
  nodeId: string,
): ReturnType<typeof visible> {
  const cur = timeline.current === null ? null : visible(timeline, timeline.current.branchId, nodeId);
  if (cur !== null) return cur;
  for (const br of timeline.branches.values()) {
    const found = visible(timeline, br.branchId, nodeId);
    if (found !== null) return found;
  }
  return null;
}

export type ForkCut = {
  readonly targetSeq: number;
  readonly cutRange: VisibleRange | null;
  readonly snapshotOffset: number;
};

/** Resolve lazy fork cut metadata from an open or read-only `Journal` (ZERO `journal.snapshot` full materialization). */
export function resolveForkCutFromJournal(params: {
  readonly journal: Journal;
  readonly sourceSessionId: string;
  readonly pointId?: string;
  readonly hasActiveWork?: () => boolean;
}): ForkCut {
  const { journal, sourceSessionId, pointId, hasActiveWork } = params;
  const timeline = checkedTimeline(journal.records);
  let targetSeq: number;
  let cutRange: VisibleRange | null;
  if (pointId === undefined) {
    const range = visible(timeline);
    const branchView = journal.branchView(range?.seqs ?? null);
    if ((hasActiveWork !== undefined && hasActiveWork()) || !pointReady(branchView)) {
      throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
    }
    targetSeq = range?.untilSeq ?? journal.seq;
    cutRange = range;
  } else {
    const point = timeline.points.get(pointId);
    if (point === undefined) {
      throw new ServiceError('safe-point-not-found', 404, { pointId });
    }
    const targetNode = timeline.nodes.get(point.nodeId);
    if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
    const resolved = resolveVisibleForNode(timeline, point.nodeId);
    if (resolved === null) {
      throw new ServiceError('safe-point-not-found', 404, { pointId });
    }
    targetSeq = targetNode.seq;
    cutRange = resolved;
  }

  if (!Number.isSafeInteger(targetSeq) || targetSeq < 1) {
    throw new ServiceError('corrupt-session', 503);
  }
  const snapshotOffset = journal.rowEndOffset(targetSeq);
  if (snapshotOffset === undefined || snapshotOffset < 1) {
    throw new ServiceError('corrupt-session', 503);
  }
  return { targetSeq, cutRange, snapshotOffset };
}

export type PreparedForkPayload = {
  readonly fullPayloadText: string;
  readonly referencedDigests: ReadonlySet<string>;
  readonly required: { readonly mainFiles: ReadonlySet<string>; readonly responseFiles: ReadonlySet<string> };
};

function buildForkPayloadFromSlice(params: {
  readonly rawPrefix: Buffer;
  readonly targetSeq: number;
  readonly cutRange: VisibleRange | null;
  readonly newSessionId: string;
  readonly cleanMetadata?: Record<string, unknown>;
}): PreparedForkPayload {
  const { rawPrefix, targetSeq, cutRange, newSessionId, cleanMetadata } = params;
  const visibleSeqs = cutRange?.seqs ?? null;
  const completeBytes = rawPrefix.lastIndexOf(0x0a) + 1;
  const rawText = completeBytes > 0 ? rawPrefix.subarray(0, completeBytes).toString('utf8') : '';
  const rawLines = rawText.split('\n').filter(line => line.length > 0);
  if (rawLines.length < targetSeq) {
    throw new ServiceError('corrupt-session', 503);
  }
  const prefixRows = rawLines.slice(0, targetSeq).map((line, index) => {
    let parsed: unknown;
    try {
      parsed = JSON.parse(line);
    } catch {
      throw new ServiceError('corrupt-session', 503);
    }
    if (!isJsonObject(parsed)) {
      throw new ServiceError('corrupt-session', 503);
    }
    const row = parsed as { version: number; seq: number; changes: Array<{ id: string; value: unknown }> };
    if (row.seq !== index + 1 || !Array.isArray(row.changes)) {
      throw new ServiceError('corrupt-session', 503);
    }
    return row;
  });

  const filteredRows = visibleSeqs === null
    ? prefixRows
    : prefixRows.filter(row => visibleSeqs.has(row.seq));
  if (filteredRows.length === 0) {
    throw new ServiceError('corrupt-session', 503);
  }

  const oldSeqList = filteredRows.map(r => r.seq);
  const seqMap = new Map<number, number>();
  for (let i = 0; i < filteredRows.length; i += 1) {
    seqMap.set(filteredRows[i]!.seq, i + 1);
  }
  const remapSeq = (s: number): number => {
    if (!Number.isSafeInteger(s) || s <= 0) return 0;
    const hit = seqMap.get(s);
    if (hit !== undefined) return hit;
    let mapped = 1;
    for (let i = 0; i < oldSeqList.length; i += 1) {
      if (oldSeqList[i]! <= s) mapped = i + 1;
      else break;
    }
    return mapped;
  };

  const forkBranchId = cutRange?.branchId ?? newRef();
  const visibleNodeSet = cutRange !== null && cutRange.nodes.length > 0 ? new Set(cutRange.nodes) : null;
  const rootNodeId = cutRange?.nodes[0];

  let rootConversationId = ROOT_CONVERSATION_ID;
  for (const ch of filteredRows[0]!.changes) {
    if (ch.id === SESSION_META_KEY && isJsonObject(ch.value) && typeof ch.value.rootConversationId === 'string') {
      rootConversationId = ch.value.rootConversationId;
    }
  }
  const rootConvKey = `${CONVERSATION_PREFIX}${rootConversationId}`;

  let lastVisibleMetaNewSeq = 1;
  let lastVisibleRootConvNewSeq = 1;
  for (let i = 0; i < filteredRows.length; i += 1) {
    const newSeq = i + 1;
    for (const ch of filteredRows[i]!.changes) {
      if (ch.id === SESSION_META_KEY) lastVisibleMetaNewSeq = newSeq;
      if (ch.id === rootConvKey) lastVisibleRootConvNewSeq = newSeq;
    }
  }

  const serializedLines: string[] = [];
  const allRewrittenChanges: Array<{ id: string; value: unknown }> = [];
  for (let i = 0; i < filteredRows.length; i += 1) {
    const row = filteredRows[i]!;
    const newSeq = i + 1;
    let rowNodeId: string | undefined = cutRange?.nodes[i];
    const rewrittenChanges: Array<{ id: string; value: unknown }> = [];

    for (const ch of row.changes) {
      if (
        ch.id.startsWith(BRANCH_PREFIX)
        || ch.id === CURRENT_KEY
        || ch.id.startsWith(REWIND_PREFIX)
        || ch.id.startsWith('rewind-op:')
      ) {
        continue;
      }
      if (ch.id.startsWith(POINT_PREFIX) && isJsonObject(ch.value)) {
        if (visibleNodeSet !== null && typeof ch.value.nodeId === 'string' && !visibleNodeSet.has(ch.value.nodeId)) {
          continue;
        }
        rewrittenChanges.push(ch);
        continue;
      }
      if (ch.id.startsWith(NODE_PREFIX) && isJsonObject(ch.value)) {
        const nid = typeof ch.value.nodeId === 'string' ? ch.value.nodeId : ch.id.slice(NODE_PREFIX.length);
        rowNodeId = nid;
        rewrittenChanges.push({
          id: ch.id,
          value: { ...ch.value, seq: newSeq, depth: newSeq },
        });
        continue;
      }
      if (ch.id === SESSION_META_KEY && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            sessionId: newSessionId,
            ...(cleanMetadata !== undefined && newSeq === lastVisibleMetaNewSeq
              ? { metadata: clone(cleanMetadata) }
              : {}),
          },
        });
        continue;
      }
      if (ch.id.startsWith(CONVERSATION_PREFIX) && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            activeBranchId: forkBranchId,
            ...(ch.id === rootConvKey && cleanMetadata !== undefined && newSeq === lastVisibleRootConvNewSeq
              ? { metadata: clone(cleanMetadata) }
              : {}),
          },
        });
        continue;
      }
      if (ch.id.startsWith(INTERACTION_PREFIX) && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: { ...ch.value, sessionId: newSessionId },
        });
        continue;
      }
      if (ch.id.startsWith(CONV_PREFIX) && ch.id.includes(':compaction:') && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            branchId: forkBranchId,
            coveredThroughSeq: remapSeq(Number(ch.value.coveredThroughSeq ?? 1)),
          },
        });
        continue;
      }
      if (ch.id.startsWith(CONV_PREFIX) && ch.id.endsWith(':board') && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            lastUpdatedCommitSeq: remapSeq(Number(ch.value.lastUpdatedCommitSeq ?? 0)),
          },
        });
        continue;
      }
      if (parseTurnKey(ch.id) !== null && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: { ...ch.value, branchId: forkBranchId },
        });
        continue;
      }
      if (ch.id.startsWith(SIDEBAND_PREFIX) && isJsonObject(ch.value)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            branchId: forkBranchId,
            snapshotSeq: remapSeq(Number(ch.value.snapshotSeq ?? 0)),
          },
        });
        continue;
      }
      if (ch.id.startsWith('request:') && isJsonObject(ch.value) && isJsonObject(ch.value.owner)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            owner: { ...ch.value.owner, branchId: forkBranchId },
          },
        });
        continue;
      }
      if (ch.id.startsWith('directive:') && isJsonObject(ch.value) && isJsonObject(ch.value.result)) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            result: { ...ch.value.result, branchId: forkBranchId },
          },
        });
        continue;
      }
      if (
        ch.id.startsWith('post-event:')
        && isJsonObject(ch.value)
        && isJsonObject(ch.value.result)
        && typeof ch.value.result.commitSeq === 'number'
      ) {
        rewrittenChanges.push({
          id: ch.id,
          value: {
            ...ch.value,
            result: { ...ch.value.result, commitSeq: remapSeq(ch.value.result.commitSeq) },
          },
        });
        continue;
      }
      rewrittenChanges.push(ch);
    }

    if (rootNodeId !== undefined && rowNodeId !== undefined) {
      rewrittenChanges.push({
        id: `${BRANCH_PREFIX}${forkBranchId}`,
        value: { branchId: forkBranchId, head: rowNodeId, baseHead: rootNodeId, createdSeq: 1 },
      });
      rewrittenChanges.push({
        id: CURRENT_KEY,
        value: { branchId: forkBranchId, head: rowNodeId },
      });
    }

    for (const ch of rewrittenChanges) allRewrittenChanges.push(ch);
    const encoded = `${JSON.stringify({ version: row.version, seq: newSeq, changes: rewrittenChanges }, persistableReplacer)}\n`;
    if (Buffer.byteLength(encoded, 'utf8') > MAX_RECORD_BYTES) {
      throw new ServiceError('record-too-large', 413);
    }
    serializedLines.push(encoded);
  }

  const fullPayloadText = serializedLines.join('');
  const referencedDigests = new Set<string>(fullPayloadText.match(/[0-9a-f]{64}/g) ?? []);
  const required = collectRequiredArtifacts(allRewrittenChanges);
  return { fullPayloadText, referencedDigests, required };
}

async function readPrefixSliceAsync(journalPath: string, snapshotOffset: number, sourceSessionId: string): Promise<Buffer> {
  let fh;
  try {
    fh = await openAsync(journalPath, 'r');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
    }
    throw new ServiceError('storage-failed', 503);
  }
  try {
    const out = Buffer.alloc(snapshotOffset);
    let pos = 0;
    while (pos < snapshotOffset) {
      const want = Math.min(STREAM_CHUNK_BYTES, snapshotOffset - pos);
      const { bytesRead } = await fh.read(out, pos, want, pos);
      if (bytesRead === 0) break;
      pos += bytesRead;
    }
    if (pos !== snapshotOffset) throw new ServiceError('corrupt-session', 503);
    return out;
  } finally {
    await fh.close();
  }
}

/** Non-blocking fork payload preparation: reads ONLY `[0 .. snapshotOffset]` in bounded async chunks. */
export async function prepareForkPayloadAsync(params: {
  readonly sourceSessionId: string;
  readonly newSessionId: string;
  readonly sourcePaths: SessionPaths;
  readonly pointId?: string;
  readonly cleanMetadata?: Record<string, unknown>;
  readonly preResolvedCut?: ForkCut;
}): Promise<PreparedForkPayload> {
  const { sourceSessionId, newSessionId, sourcePaths, pointId, cleanMetadata, preResolvedCut } = params;

  let cut: ForkCut;
  if (preResolvedCut !== undefined) {
    cut = preResolvedCut;
  } else {
    let tempJournal: Journal | null = null;
    try {
      await verifyFirstLineSessionMetaAsync(sourcePaths.journalPath, sourceSessionId);
      tempJournal = await Journal.openAsync(sourcePaths.journalPath, {
        sessionId: sourceSessionId,
        responseArtifactsDir: sourcePaths.responseArtifactsDir,
        indexDir: sourcePaths.indexDir,
        readOnly: true,
      });
      const persistedSourceSid = persistedSessionIdOf(tempJournal.records);
      if (persistedSourceSid !== null && persistedSourceSid !== sourceSessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      assertSupportedSessionSchema(tempJournal.records);
      cut = resolveForkCutFromJournal({
        journal: tempJournal,
        sourceSessionId,
        pointId,
      });
    } finally {
      tempJournal?.close();
    }
  }

  const rawPrefix = await readPrefixSliceAsync(sourcePaths.journalPath, cut.snapshotOffset, sourceSessionId);
  return buildForkPayloadFromSlice({
    rawPrefix,
    targetSeq: cut.targetSeq,
    cutRange: cut.cutRange,
    newSessionId,
    cleanMetadata,
  });
}

/** Synchronous fork payload preparation (bounded prefix read `[0 .. snapshotOffset]`, zero `journal.snapshot`). */
export function prepareForkPayload(params: {
  readonly sourceSessionId: string;
  readonly newSessionId: string;
  readonly sourcePaths: SessionPaths;
  readonly pointId?: string;
  readonly cleanMetadata?: Record<string, unknown>;
  readonly openSource?: {
    readonly journal: Journal;
    readonly hasActiveWork: () => boolean;
  };
}): PreparedForkPayload {
  const { sourceSessionId, newSessionId, sourcePaths, pointId, cleanMetadata, openSource } = params;

  let cut: ForkCut;
  if (openSource !== undefined) {
    cut = resolveForkCutFromJournal({
      journal: openSource.journal,
      sourceSessionId,
      pointId,
      hasActiveWork: openSource.hasActiveWork,
    });
  } else {
    let tempJournal: Journal | null = null;
    try {
      verifyFirstLineSessionMeta(sourcePaths.journalPath, sourceSessionId);
      tempJournal = new Journal(sourcePaths.journalPath, {
        sessionId: sourceSessionId,
        responseArtifactsDir: sourcePaths.responseArtifactsDir,
        indexDir: sourcePaths.indexDir,
        readOnly: true,
      });
      const persistedSourceSid = persistedSessionIdOf(tempJournal.records);
      if (persistedSourceSid !== null && persistedSourceSid !== sourceSessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      assertSupportedSessionSchema(tempJournal.records);
      cut = resolveForkCutFromJournal({
        journal: tempJournal,
        sourceSessionId,
        pointId,
      });
    } finally {
      tempJournal?.close();
    }
  }

  let fd: number;
  try {
    fd = openSync(sourcePaths.journalPath, 'r');
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
    }
    throw new ServiceError('storage-failed', 503);
  }
  let rawPrefix: Buffer | null;
  try {
    rawPrefix = readRegionFromFd(fd, 0, cut.snapshotOffset);
  } finally {
    closeSync(fd);
  }
  if (rawPrefix === null) throw new ServiceError('corrupt-session', 503);
  return buildForkPayloadFromSlice({
    rawPrefix,
    targetSeq: cut.targetSeq,
    cutRange: cut.cutRange,
    newSessionId,
    cleanMetadata,
  });
}

async function existsAsync(p: string): Promise<boolean> {
  try {
    await stat(p);
    return true;
  } catch {
    return false;
  }
}

/** Non-blocking materialization of forked artifacts, skills snapshot, and destination journal file. */
export async function writeForkedSessionFilesAsync(params: {
  readonly sourceSessionId: string;
  readonly sourcePaths: SessionPaths;
  readonly destPaths: SessionPaths;
  readonly tempPath: string;
  readonly payload: PreparedForkPayload;
}): Promise<void> {
  const { sourceSessionId, sourcePaths, destPaths, tempPath, payload } = params;
  const { fullPayloadText, referencedDigests, required } = payload;

  const copyReferencedArtifacts = async (
    srcDir: string,
    dstDir: string,
    requiredFiles: ReadonlySet<string>,
  ): Promise<void> => {
    if (referencedDigests.size === 0 && requiredFiles.size === 0) return;
    if (!(await existsAsync(srcDir))) {
      if (requiredFiles.size > 0) {
        if (!(await existsAsync(sourcePaths.journalPath))) {
          throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
        }
        throw new ServiceError('artifact-unavailable', 503);
      }
      return;
    }
    let createdDir = false;
    const copied = new Set<string>();
    let entries;
    try {
      entries = await readdir(srcDir, { withFileTypes: true });
    } catch {
      if (!(await existsAsync(sourcePaths.journalPath))) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      throw new ServiceError('storage-failed', 503);
    }
    for (const entry of entries) {
      if (!entry.isFile() || entry.name.startsWith('.')) continue;
      const dotIdx = entry.name.indexOf('.');
      const stem = dotIdx > 0 ? entry.name.slice(0, dotIdx) : entry.name;
      if (!referencedDigests.has(stem) && !requiredFiles.has(entry.name)) continue;
      if (!createdDir) {
        await mkdir(dstDir, { recursive: true });
        createdDir = true;
      }
      const srcFile = join(srcDir, entry.name);
      const dstFile = join(dstDir, entry.name);
      if (!(await existsAsync(dstFile))) {
        try {
          await link(srcFile, dstFile);
        } catch {
          try {
            await copyFile(srcFile, dstFile);
          } catch {
            if (!(await existsAsync(sourcePaths.journalPath))) {
              throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
            }
            throw new ServiceError('storage-failed', 503);
          }
        }
      }
      copied.add(entry.name);
    }
    for (const reqFile of requiredFiles) {
      if (!copied.has(reqFile)) {
        if (!(await existsAsync(sourcePaths.journalPath))) {
          throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
        }
        throw new ServiceError('artifact-unavailable', 503, { artifact: reqFile });
      }
    }
  };

  await mkdir(dirname(destPaths.journalPath), { recursive: true });
  if (sourcePaths.responseArtifactsDir === sourcePaths.artifactsDir) {
    const unifiedRequired = new Set<string>([...required.mainFiles, ...required.responseFiles]);
    await copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, unifiedRequired);
  } else {
    await copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, required.mainFiles);
    await copyReferencedArtifacts(sourcePaths.responseArtifactsDir, destPaths.responseArtifactsDir, required.responseFiles);
  }
  if (await existsAsync(sourcePaths.skillsPath)) {
    try {
      await copyFile(sourcePaths.skillsPath, destPaths.skillsPath);
    } catch {
      if (!(await existsAsync(sourcePaths.journalPath))) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      throw new ServiceError('storage-failed', 503);
    }
  }

  const buf = Buffer.from(fullPayloadText, 'utf8');
  const fh = await openAsync(tempPath, 'wx');
  try {
    let offset = 0;
    while (offset < buf.length) {
      const { bytesWritten } = await fh.write(buf, offset, buf.length - offset);
      offset += bytesWritten;
    }
    await fh.sync();
  } finally {
    await fh.close();
  }
  await rename(tempPath, destPaths.journalPath);
}

/** Synchronous fork materialization helper (retained for direct unit callers). */
export function writeForkedSessionFiles(params: {
  readonly sourceSessionId: string;
  readonly sourcePaths: SessionPaths;
  readonly destPaths: SessionPaths;
  readonly tempPath: string;
  readonly payload: PreparedForkPayload;
}): void {
  const { sourceSessionId, sourcePaths, destPaths, tempPath, payload } = params;
  const { fullPayloadText, referencedDigests, required } = payload;

  const copyReferencedArtifacts = (
    srcDir: string,
    dstDir: string,
    requiredFiles: ReadonlySet<string>,
  ): void => {
    if (referencedDigests.size === 0 && requiredFiles.size === 0) return;
    if (!existsSync(srcDir)) {
      if (requiredFiles.size > 0) {
        if (!existsSync(sourcePaths.journalPath)) {
          throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
        }
        throw new ServiceError('artifact-unavailable', 503);
      }
      return;
    }
    let createdDir = false;
    const copied = new Set<string>();
    let entries;
    try {
      entries = readdirSync(srcDir, { withFileTypes: true });
    } catch {
      if (!existsSync(sourcePaths.journalPath)) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      throw new ServiceError('storage-failed', 503);
    }
    for (const entry of entries) {
      if (!entry.isFile() || entry.name.startsWith('.')) continue;
      const dotIdx = entry.name.indexOf('.');
      const stem = dotIdx > 0 ? entry.name.slice(0, dotIdx) : entry.name;
      if (!referencedDigests.has(stem) && !requiredFiles.has(entry.name)) continue;
      if (!createdDir) {
        mkdirSync(dstDir, { recursive: true });
        createdDir = true;
      }
      const srcFile = join(srcDir, entry.name);
      const dstFile = join(dstDir, entry.name);
      if (!existsSync(dstFile)) {
        try {
          linkSync(srcFile, dstFile);
        } catch {
          try {
            copyFileSync(srcFile, dstFile);
          } catch {
            if (!existsSync(sourcePaths.journalPath)) {
              throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
            }
            throw new ServiceError('storage-failed', 503);
          }
        }
      }
      copied.add(entry.name);
    }
    for (const reqFile of requiredFiles) {
      if (!copied.has(reqFile)) {
        if (!existsSync(sourcePaths.journalPath)) {
          throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
        }
        throw new ServiceError('artifact-unavailable', 503, { artifact: reqFile });
      }
    }
  };

  mkdirSync(dirname(destPaths.journalPath), { recursive: true });
  if (sourcePaths.responseArtifactsDir === sourcePaths.artifactsDir) {
    const unifiedRequired = new Set<string>([...required.mainFiles, ...required.responseFiles]);
    copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, unifiedRequired);
  } else {
    copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, required.mainFiles);
    copyReferencedArtifacts(sourcePaths.responseArtifactsDir, destPaths.responseArtifactsDir, required.responseFiles);
  }
  if (existsSync(sourcePaths.skillsPath)) {
    try {
      copyFileSync(sourcePaths.skillsPath, destPaths.skillsPath);
    } catch {
      if (!existsSync(sourcePaths.journalPath)) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      throw new ServiceError('storage-failed', 503);
    }
  }

  const buf = Buffer.from(fullPayloadText, 'utf8');
  const fd = openSync(tempPath, 'wx');
  try {
    let offset = 0;
    while (offset < buf.length) {
      offset += writeSync(fd, buf, offset);
    }
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  renameSync(tempPath, destPaths.journalPath);
}
