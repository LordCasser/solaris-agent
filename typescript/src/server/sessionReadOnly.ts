/** Non-blocking lock-free read-only `inspectSession` and fault-tolerant `listSessionSummaries` helpers. */
import { closeSync, fstat, open, read } from 'node:fs';
import { ServiceError } from '../errors/serviceError.js';
import type { SessionSummary } from '../observation/views.js';
import {
  assertSupportedSessionSchema,
  CONVERSATION_PREFIX,
  parseMessageKey,
  parseTurnKey,
  SESSION_META_KEY,
  SESSION_SCHEMA_VERSION,
} from '../records/conversation.js';
import { maxIsoTimestamp } from '../records/metaIndex.js';
import { BRANCH_PREFIX, CURRENT_KEY, REWIND_PREFIX } from '../records/timeline.js';
import { SessionInspector } from '../session/inspector.js';
import {
  inspectFirstLineMetaFromFdAsync,
  persistedSessionIdOf,
  verifyFirstLineSessionMetaFromFdAsync,
} from '../storage/fork.js';
import { Journal, MAX_RECORD_BYTES } from '../storage/journal.js';
import {
  classifySourceAsync,
  RejectReason,
  type SourceObservation,
} from '../storage/journalIndex.js';
import type { SessionPaths } from '../storage/layout.js';
import { clone, isJsonObject } from '../util/json.js';

const STREAM_CHUNK_BYTES = 64 * 1024;

function isErrno(error: unknown, code: string): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && (error as NodeJS.ErrnoException).code === code;
}

function openFdAsync(path: string, flags: string): Promise<number> {
  return new Promise((resolve, reject) => {
    open(path, flags, (err, fd) => {
      if (err !== null) reject(err);
      else resolve(fd);
    });
  });
}

function fstatBigIntAsync(fd: number): Promise<SourceObservation> {
  return new Promise((resolve, reject) => {
    fstat(fd, { bigint: true }, (err, st) => {
      if (err !== null) reject(err);
      else resolve({ size: Number(st.size), mtimeNs: st.mtimeNs, ctimeNs: st.ctimeNs });
    });
  });
}

function readFdAtAsync(fd: number, buf: Buffer, offset: number, length: number, position: number): Promise<number> {
  return new Promise((resolve, reject) => {
    read(fd, buf, offset, length, position, (err, bytesRead) => {
      if (err !== null) reject(err);
      else resolve(bytesRead);
    });
  });
}

async function readRegionFromFdAsync(
  fd: number,
  start: number,
  end: number,
  limitOffset?: number,
): Promise<Buffer | null> {
  const effectiveEnd = limitOffset === undefined ? end : Math.min(end, limitOffset);
  if (start < 0 || end < start || end > effectiveEnd) return null;
  const len = end - start;
  if (len === 0) return Buffer.alloc(0);
  const out = Buffer.alloc(len);
  let pos = 0;
  while (pos < len) {
    const want = Math.min(STREAM_CHUNK_BYTES, len - pos);
    const n = await readFdAtAsync(fd, out, pos, want, start + pos);
    if (n === 0) return null;
    pos += n;
  }
  return out;
}

async function findLastNewlineFromFdAsync(fd: number, fileSize: number): Promise<number> {
  if (fileSize <= 0) return 0;
  const buf = Buffer.allocUnsafe(Math.min(STREAM_CHUNK_BYTES, fileSize));
  let cursor = fileSize;
  while (cursor > 0) {
    const start = Math.max(0, cursor - buf.length);
    const len = cursor - start;
    let total = 0;
    while (total < len) {
      const n = await readFdAtAsync(fd, buf, total, len - total, start + total);
      if (n === 0) break;
      total += n;
    }
    const idx = buf.subarray(0, total).lastIndexOf(0x0a);
    if (idx >= 0) return start + idx + 1;
    cursor = start;
  }
  return 0;
}

function safeCloseFd(fd: number | null): void {
  if (fd === null) return;
  try {
    closeSync(fd);
  } catch {
    // Best-effort cleanup.
  }
}

/** Open one 100% lock-free, single-fd pinned `SessionInspector` at the current committed newline boundary.
 *  Zero locks, zero tail truncation, zero `index/` writes/deletes; tolerates live concurrent writers & torn tails. */
export async function openPinnedInspectorAsync(
  sessionId: string,
  paths: SessionPaths,
): Promise<SessionInspector> {
  let fd: number | null = null;
  try {
    try {
      fd = await openFdAsync(paths.journalPath, 'r');
    } catch (error) {
      if (isErrno(error, 'ENOENT')) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      throw new ServiceError('storage-failed', 503);
    }

    const stat = await fstatBigIntAsync(fd);
    const complete = await findLastNewlineFromFdAsync(fd, stat.size);
    if (complete === 0) {
      throw new ServiceError('corrupt-session', 503);
    }

    // Bounded line-1 pre-check over the SAME pinned fd (APFS case-alias 404 + schema v6 409).
    await verifyFirstLineSessionMetaFromFdAsync(fd, sessionId);

    // Transfer fd ownership into Journal.openFromPinnedFdAsync (which closes fd on error).
    const ownedFd = fd;
    fd = null;
    const journal = await Journal.openFromPinnedFdAsync({
      fd: ownedFd,
      path: paths.journalPath,
      snapshotLimitOffset: complete,
      stat,
      sessionId,
      responseArtifactsDir: paths.responseArtifactsDir,
      indexDir: paths.indexDir,
    });

    try {
      const persistedSid = persistedSessionIdOf(journal.records);
      if (persistedSid !== null && persistedSid !== sessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      return new SessionInspector({
        sessionId,
        journal,
        artifactsDir: paths.artifactsDir,
        responseArtifactsDir: paths.responseArtifactsDir,
      });
    } catch (error) {
      try {
        journal.close();
      } catch {
        // Preserve original error.
      }
      throw error;
    }
  } finally {
    safeCloseFd(fd);
  }
}

type TailAdvanceResult =
  | { readonly kind: 'ok'; readonly summary: SessionSummary }
  | { readonly kind: 'need_journal' };

async function tryAdvanceSummaryOverTailAsync(params: {
  readonly fd: number;
  readonly sessionId: string;
  readonly startOffset: number;
  readonly endOffset: number;
  readonly startSeq: number;
  readonly rootConvId: string;
  readonly base: {
    readonly createdAt: string;
    readonly updatedAt: string;
    readonly rootProfileId: string;
    readonly foregroundConversationId: string;
    readonly conversationMessageCounts: Readonly<Record<string, number>>;
    readonly activeBranchId?: string | null;
    readonly metadata?: Readonly<Record<string, unknown>>;
  };
}): Promise<TailAdvanceResult> {
  const { fd, sessionId, startOffset, endOffset, startSeq, rootConvId, base } = params;
  const counts: Record<string, number> = { ...base.conversationMessageCounts };
  const initialCounts: Readonly<Record<string, number>> = { ...base.conversationMessageCounts };
  const tailAddedMsgKeys = new Set<string>();
  let updatedAt = base.updatedAt;
  let rootProfileId = base.rootProfileId;
  let foregroundConversationId = base.foregroundConversationId;
  let metadata: Record<string, unknown> | undefined = base.metadata === undefined
    ? undefined
    : (clone(base.metadata) as Record<string, unknown>);
  let expectedSeq = startSeq;

  const decoder = new TextDecoder('utf-8', { fatal: true });
  const chunkBuf = Buffer.allocUnsafe(STREAM_CHUNK_BYTES);
  let carry = Buffer.alloc(0);
  let pos = startOffset;

  while (pos < endOffset) {
    const want = Math.min(STREAM_CHUNK_BYTES, endOffset - pos);
    let total = 0;
    while (total < want) {
      const n = await readFdAtAsync(fd, chunkBuf, total, want - total, pos + total);
      if (n === 0) return { kind: 'need_journal' };
      total += n;
    }
    const slice = chunkBuf.subarray(0, total);
    const data = carry.length > 0 ? Buffer.concat([carry, slice]) : slice;
    let cursor = 0;
    while (cursor < data.length) {
      const nl = data.indexOf(0x0a, cursor);
      if (nl < 0) break;
      const lineBuf = data.subarray(cursor, nl);
      if (lineBuf.length === 0 || lineBuf.length > MAX_RECORD_BYTES) return { kind: 'need_journal' };
      let row: unknown;
      try {
        row = JSON.parse(decoder.decode(lineBuf));
      } catch {
        return { kind: 'need_journal' };
      }
      if (!isJsonObject(row) || row.version !== 1 || row.seq !== expectedSeq || !Array.isArray(row.changes)) {
        return { kind: 'need_journal' };
      }
      expectedSeq += 1;

      for (const ch of row.changes) {
        if (!isJsonObject(ch) || typeof ch.id !== 'string') return { kind: 'need_journal' };
        const id = ch.id;
        const val = ch.value;

        // Rewind or branch switch in tail -> fall back to warm read-only Journal (still 0 prefix body preads!).
        if (id.startsWith(REWIND_PREFIX)) {
          return { kind: 'need_journal' };
        }
        if (id.startsWith(BRANCH_PREFIX)) {
          if (isJsonObject(val) && val.frozen === true) return { kind: 'need_journal' };
          if (isJsonObject(val)) {
            const bid = id.slice(BRANCH_PREFIX.length);
            if (base.activeBranchId !== undefined && base.activeBranchId !== null && bid !== base.activeBranchId) {
              return { kind: 'need_journal' };
            }
            updatedAt = maxIsoTimestamp(updatedAt, val.createdAt) ?? updatedAt;
          }
          continue;
        }
        if (id === CURRENT_KEY) {
          if (!isJsonObject(val) || typeof val.branchId !== 'string') return { kind: 'need_journal' };
          if (base.activeBranchId === undefined || base.activeBranchId === null || val.branchId !== base.activeBranchId) {
            return { kind: 'need_journal' };
          }
          continue;
        }

        if (!isJsonObject(val)) continue;

        if (id === SESSION_META_KEY) {
          if (typeof val.sessionId === 'string' && val.sessionId !== sessionId) return { kind: 'need_journal' };
          if (typeof val.schemaVersion === 'number' && val.schemaVersion !== SESSION_SCHEMA_VERSION) {
            return { kind: 'need_journal' };
          }
          if (typeof val.foregroundConversationId === 'string' && val.foregroundConversationId.length > 0) {
            foregroundConversationId = val.foregroundConversationId;
          }
          if (typeof val.rootProfileId === 'string' && val.rootProfileId.length > 0) {
            rootProfileId = val.rootProfileId;
          }
          if (val.metadata === undefined || val.metadata === null) {
            metadata = undefined;
          } else if (isJsonObject(val.metadata)) {
            metadata = clone(val.metadata);
          }
          updatedAt = maxIsoTimestamp(updatedAt, val.createdAt) ?? updatedAt;
          updatedAt = maxIsoTimestamp(updatedAt, val.updatedAt) ?? updatedAt;
          continue;
        }

        if (id === 'session:binding') {
          updatedAt = maxIsoTimestamp(updatedAt, val.boundAt) ?? updatedAt;
          continue;
        }

        if (id.startsWith(CONVERSATION_PREFIX)) {
          const cid = id.slice(CONVERSATION_PREFIX.length);
          if (!Object.hasOwn(counts, cid)) counts[cid] = 0;
          if (cid === rootConvId && rootProfileId.length === 0 && typeof val.profileKey === 'string') {
            rootProfileId = val.profileKey;
          }
          updatedAt = maxIsoTimestamp(updatedAt, val.createdAt) ?? updatedAt;
          continue;
        }

        const mk = parseMessageKey(id);
        if (mk !== null) {
          updatedAt = maxIsoTimestamp(updatedAt, val.createdAt) ?? updatedAt;
          if (!(val.role === 'system' && val.kind !== 'interrupt')) {
            const baseCount = initialCounts[mk.conversationId] ?? 0;
            if (mk.index >= baseCount && !tailAddedMsgKeys.has(id)) {
              tailAddedMsgKeys.add(id);
              counts[mk.conversationId] = (counts[mk.conversationId] ?? 0) + 1;
            }
          }
          continue;
        }

        const tk = parseTurnKey(id);
        if (tk !== null) {
          updatedAt = maxIsoTimestamp(updatedAt, val.startedAt) ?? updatedAt;
          updatedAt = maxIsoTimestamp(updatedAt, val.finishedAt) ?? updatedAt;
          updatedAt = maxIsoTimestamp(updatedAt, val.createdAt) ?? updatedAt;
          updatedAt = maxIsoTimestamp(updatedAt, val.completedAt) ?? updatedAt;
        }
      }

      cursor = nl + 1;
    }
    if (cursor < data.length) {
      const rem = data.subarray(cursor);
      if (rem.length > MAX_RECORD_BYTES + 1) return { kind: 'need_journal' };
      carry = Buffer.from(rem);
    } else {
      carry = Buffer.alloc(0);
    }
    pos += total;
  }

  if (carry.length > 0) return { kind: 'need_journal' };

  return {
    kind: 'ok',
    summary: {
      sessionId,
      status: 'ok',
      isOpen: false,
      schemaVersion: SESSION_SCHEMA_VERSION,
      createdAt: base.createdAt,
      updatedAt,
      rootProfileId,
      foregroundConversationId,
      messageCount: counts[foregroundConversationId] ?? 0,
      conversationCount: Object.keys(counts).length,
      ...(metadata === undefined ? {} : { metadata }),
    },
  };
}

/** Per-item fault-tolerant, 100% lock-free read-only summary scan for one closed session on disk.
 *  Returns `null` if the session vanished concurrently (`ENOENT`); never throws for per-session corruption or schema mismatch. */
export async function scanClosedSessionSummaryAsync(
  sessionId: string,
  paths: SessionPaths,
): Promise<SessionSummary | null> {
  const corruptSummary: SessionSummary = {
    sessionId,
    status: 'corrupt',
    isOpen: false,
    errorCode: 'corrupt-session',
  };

  let fd: number | null = null;
  try {
    try {
      fd = await openFdAsync(paths.journalPath, 'r');
    } catch (error) {
      if (isErrno(error, 'ENOENT')) return null;
      return corruptSummary;
    }

    let stat: SourceObservation;
    let complete: number;
    try {
      stat = await fstatBigIntAsync(fd);
      complete = await findLastNewlineFromFdAsync(fd, stat.size);
    } catch {
      return corruptSummary;
    }
    if (complete === 0) return corruptSummary;

    const firstLine = await inspectFirstLineMetaFromFdAsync(fd, sessionId);
    if (firstLine.status === 'corrupt') return corruptSummary;
    if (firstLine.status === 'unsupported_schema') {
      return {
        sessionId,
        status: 'unsupported_schema',
        isOpen: false,
        schemaVersion: firstLine.schemaVersion,
        errorCode: 'session-schema-unsupported',
      };
    }

    // Attempt O(1) verified `manifest.summary` read (with 1 bounded retry on concurrent generation rotation).
    const pinnedFd = fd;
    const classifyOpts = {
      indexDir: paths.indexDir,
      sessionId,
      limitOffset: complete,
      statSignals: true,
      verifyIndex: false,
      readWindowAsync: (offset: number, length: number) =>
        readRegionFromFdAsync(pinnedFd, offset, offset + length, complete),
    };
    let verdict = await classifySourceAsync(paths.journalPath, stat, classifyOpts);
    if (verdict.kind === 'reject' && verdict.reason === RejectReason.generationMissing) {
      verdict = await classifySourceAsync(paths.journalPath, stat, classifyOpts);
    }

    if (verdict.kind === 'accept' && verdict.manifest.summary !== undefined) {
      const base = verdict.manifest.summary;
      const effectiveRootProfile = base.rootProfileId.length > 0 ? base.rootProfileId : firstLine.rootProfileId;
      if (complete === verdict.frontierOffset) {
        return {
          sessionId,
          status: 'ok',
          isOpen: false,
          schemaVersion: SESSION_SCHEMA_VERSION,
          createdAt: base.createdAt,
          updatedAt: base.updatedAt,
          rootProfileId: effectiveRootProfile,
          foregroundConversationId: base.foregroundConversationId,
          messageCount: base.conversationMessageCounts[base.foregroundConversationId] ?? 0,
          conversationCount: Object.keys(base.conversationMessageCounts).length,
          ...(base.metadata === undefined ? {} : { metadata: clone(base.metadata) as Record<string, unknown> }),
        };
      }
      if (complete > verdict.frontierOffset) {
        const tailRes = await tryAdvanceSummaryOverTailAsync({
          fd: pinnedFd,
          sessionId,
          startOffset: verdict.frontierOffset,
          endOffset: complete,
          startSeq: verdict.frontierSeq + 1,
          rootConvId: firstLine.rootConversationId,
          base: { ...base, rootProfileId: effectiveRootProfile },
        });
        if (tailRes.kind === 'ok') return tailRes.summary;
        // tailRes.kind === 'need_journal' -> fall through to warm read-only Journal below.
      }
    }

    // Fallback: warm read-only Journal (uses g/<gen>.idx if valid, or streams [0..complete] without mutating disk).
    const ownedFd = fd;
    fd = null;
    let journal: Journal | null = null;
    try {
      journal = await Journal.openFromPinnedFdAsync({
        fd: ownedFd,
        path: paths.journalPath,
        snapshotLimitOffset: complete,
        stat,
        sessionId,
        responseArtifactsDir: paths.responseArtifactsDir,
        indexDir: paths.indexDir,
      });
      const persistedSid = persistedSessionIdOf(journal.records);
      if (persistedSid !== null && persistedSid !== sessionId) {
        return corruptSummary;
      }
      assertSupportedSessionSchema(journal.records);
      const summary = journal.computeSummary();
      if (summary === null) return corruptSummary;
      return {
        sessionId,
        status: 'ok',
        isOpen: false,
        schemaVersion: SESSION_SCHEMA_VERSION,
        createdAt: summary.createdAt,
        updatedAt: summary.updatedAt,
        rootProfileId: summary.rootProfileId.length > 0 ? summary.rootProfileId : firstLine.rootProfileId,
        foregroundConversationId: summary.foregroundConversationId,
        messageCount: summary.conversationMessageCounts[summary.foregroundConversationId] ?? 0,
        conversationCount: Object.keys(summary.conversationMessageCounts).length,
        ...(summary.metadata === undefined ? {} : { metadata: clone(summary.metadata) as Record<string, unknown> }),
      };
    } catch (error) {
      if (error instanceof ServiceError && error.code === 'session-schema-unsupported') {
        const found = typeof error.details?.found === 'number' ? error.details.found : undefined;
        return {
          sessionId,
          status: 'unsupported_schema',
          isOpen: false,
          ...(found === undefined ? {} : { schemaVersion: found }),
          errorCode: 'session-schema-unsupported',
        };
      }
      return corruptSummary;
    } finally {
      try {
        journal?.close();
      } catch {
        // Ignore close error on read-only scan.
      }
    }
  } finally {
    safeCloseFd(fd);
  }
}
