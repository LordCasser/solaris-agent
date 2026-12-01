/** Storage-level session fork engine, zero-side-effect first-line meta/schema pre-check, and artifact hardlink/copy. */
import {
  closeSync,
  copyFileSync,
  existsSync,
  fsyncSync,
  linkSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  writeSync,
} from 'node:fs';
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
import type { SessionPaths } from './layout.js';

const SHA256_HEX = /^[0-9a-f]{64}$/;

/** Extract the authoritative persisted `session:meta.sessionId` if present in loaded records. */
export function persistedSessionIdOf(records: ReadonlyMap<string, unknown>): string | null {
  const meta = records.get(SESSION_META_KEY);
  return isJsonObject(meta) && typeof meta.sessionId === 'string' ? meta.sessionId : null;
}

/** Zero-side-effect first-line pre-check: rejects case-alias mismatches (`404 session-not-found`)
 *  AND unsupported `schemaVersion !== SESSION_SCHEMA_VERSION` (`409 session-schema-unsupported`)
 *  strictly BEFORE `new Journal(...)` can touch `index/manifest.json`, truncate a tail, or reject
 *  future schema record shapes as `503 corrupt-session`. */
export function verifyFirstLineSessionMeta(journalPathOrBuf: string | Buffer, expectedSessionId: string): void {
  let raw: Buffer;
  if (typeof journalPathOrBuf === 'string') {
    try {
      raw = readFileSync(journalPathOrBuf);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
      }
      return;
    }
  } else {
    raw = journalPathOrBuf;
  }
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
    // Defer corrupt-line handling to Journal cold replay.
  }
}

/** Extract exact on-disk artifact filenames required by storage-owned schema slots of rewritten forked journal changes.
 *  Never descends into opaque user/business payloads (`metadata`, inline `evidence.value`, inline `prepared`, `turn.output`, `content`). */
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

export type PreparedForkPayload = {
  readonly fullPayloadText: string;
  readonly referencedDigests: ReadonlySet<string>;
  readonly required: { readonly mainFiles: ReadonlySet<string>; readonly responseFiles: ReadonlySet<string> };
};

/** Resolve source cut (live open journal or cold read-only journal) and rewrite all visible batches
 *  for `newSessionId`, producing a self-contained single-branch JSONL payload and required artifact sets. */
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

  let targetSeq: number;
  let cutRange: VisibleRange | null;
  let rawBuf: Buffer;

  if (openSource !== undefined) {
    const timeline = checkedTimeline(openSource.journal.records);
    if (pointId === undefined) {
      const range = visible(timeline);
      const snap = range?.seqs === null || range === null
        ? openSource.journal.records
        : openSource.journal.snapshot({ seqs: range.seqs });
      if (openSource.hasActiveWork() || !pointReady(snap)) {
        throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
      }
      targetSeq = range?.untilSeq ?? openSource.journal.seq;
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
    rawBuf = readFileSync(sourcePaths.journalPath);
  } else {
    let tempJournal: Journal | null = null;
    try {
      try {
        rawBuf = readFileSync(sourcePaths.journalPath);
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
          throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
        }
        throw new ServiceError('storage-failed', 503);
      }
      verifyFirstLineSessionMeta(rawBuf, sourceSessionId);
      tempJournal = new Journal(sourcePaths.journalPath, {
        sessionId: sourceSessionId,
        responseArtifactsDir: sourcePaths.responseArtifactsDir,
        indexDir: sourcePaths.indexDir,
        readOnly: true,
        initialData: rawBuf,
      });
      const persistedSourceSid = persistedSessionIdOf(tempJournal.records);
      if (persistedSourceSid !== null && persistedSourceSid !== sourceSessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      assertSupportedSessionSchema(tempJournal.records);
      const timeline = checkedTimeline(tempJournal.records);
      if (pointId === undefined) {
        const range = visible(timeline);
        const snap = range?.seqs === null || range === null
          ? tempJournal.records
          : tempJournal.snapshot({ seqs: range.seqs });
        if (!pointReady(snap)) {
          throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
        }
        targetSeq = range?.untilSeq ?? tempJournal.seq;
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
    } finally {
      tempJournal?.close();
    }
  }

  if (!Number.isSafeInteger(targetSeq) || targetSeq < 1) {
    throw new ServiceError('corrupt-session', 503);
  }

  const visibleSeqs = cutRange?.seqs ?? null;
  const completeBytes = rawBuf.lastIndexOf(0x0a) + 1;
  const rawText = completeBytes > 0 ? rawBuf.subarray(0, completeBytes).toString('utf8') : '';
  const rawLines = rawText.split('\n').filter(line => line.length > 0);
  if (rawLines.length < targetSeq) {
    throw new ServiceError('corrupt-session', 503);
  }
  const prefixRows = rawLines.slice(0, targetSeq).map((line, index) => {
    const row = JSON.parse(line) as { version: number; seq: number; changes: Array<{ id: string; value: unknown }> };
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

/** Materialize forked artifacts, skills snapshot, and atomically write the destination journal file via `tempPath`. */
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
