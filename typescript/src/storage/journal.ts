/** Append-only JSONL journal with O(working_set) lazy prefix open, unified SecondaryMetaIndex,
 *  shallow `readRequestResult` hydration, persistent pinned read-only fd, and non-blocking async open. */
import {
  closeSync,
  fstat,
  fstatSync,
  fsyncSync,
  ftruncateSync,
  mkdirSync,
  open,
  openSync,
  read,
  writeSync,
} from 'node:fs';
import { createHash } from 'node:crypto';
import { dirname } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, persistableReplacer } from '../util/json.js';
import { parseMessageKey, parseTurnKey, SESSION_META_KEY } from '../records/conversation.js';
import {
  attachBranchMetaView,
  computeBranchSummary,
  extractPhysicalResultBodyRefs,
  extractRowMeta,
  REQUEST_PREFIX,
  type BranchMetaView,
  type RowMeta,
  type ShallowRequestResponse,
} from '../records/metaIndex.js';
import { BRANCH_PREFIX, checkedTimeline, REWIND_PREFIX, visible } from '../records/timeline.js';
import {
  decodeResponses,
  decodeShallowRequestResult,
  encodeResponses,
  hydrateAttemptShallow,
  hydrateMessageShallow,
  hydrateTurnShallow,
  readRequestBody,
} from './response.js';
import {
  buildManifest,
  classifySource,
  classifySourceAsync,
  cleanupGenerations,
  indexDirectoryFor,
  observeSource,
  publishManifestFile,
  RejectReason,
  serializeRows,
  valueDigestOf,
  writeGenerationFile,
  PUBLISH_PENDING_BATCHES,
  PUBLISH_PENDING_BYTES,
} from './journalIndex.js';
import type { IndexRow, JournalManifest, SourceObservation, SourceVerdict } from './journalIndex.js';
import {
  collectCodecRefs,
  corrupt,
  decodeRow,
  DigestDrift,
  findLastNewlineOffsetSync,
  isErrno,
  isolate,
  LazyRecords,
  MAX_RECORD_BYTES,
  readRegionFromFd,
  storageFailure,
  STREAM_CHUNK_BYTES,
  streamLinesSyncFromFd,
  validChange,
  type Change,
  type FastPrefix,
  type JournalInternals,
  type JournalRow,
  type StoredVersion,
} from './journalCodec.js';
import { LazyBranchView, SecondaryMetaIndex, type LazyBranchHost } from './secondaryIndex.js';

export { MAX_RECORD_BYTES, type Change, LazyBranchView, SecondaryMetaIndex };

type Publication = { manifest: JournalManifest; generationBytes: Buffer };

type DerivedState = {
  published: { manifest: JournalManifest; frontierSeq: number; frontierOffset: number } | null;
  pendingBytes: number;
  pendingBatches: number;
  forcePublish: boolean;
  previousGeneration: string | undefined;
};

export type JournalOptions = {
  /** Explicit session identifier used in derived index manifests instead of basename(path). */
  readonly sessionId?: string;
  /** Explicit response-body artifacts directory (defaults to `<stem>.artifacts` beside journal). */
  readonly responseArtifactsDir?: string;
  /** Explicit derived read-index directory (defaults to `<stem>.index` beside journal). */
  readonly indexDir?: string;
  /** Strictly read-only snapshot mode: never creates dirs, never opens writer, never repairs tail, never writes index. */
  readonly readOnly?: boolean;
  /** Optional pre-read journal bytes for single-read testing. */
  readonly initialData?: Buffer;
  /** Optional cancellation signal for `Journal.openAsync`. */
  readonly signal?: AbortSignal;
};

export type JournalReadStats = {
  readonly preadCount: number;
  readonly preadBytes: number;
  readonly warmIndexUsed: boolean;
};

// Low-level callback-based fs wrappers over raw numeric `fd` for non-blocking libuv I/O + instant synchronous close.
function openFdAsync(path: string, flags: string): Promise<number> {
  return new Promise((resolve, reject) => {
    open(path, flags, (err, fd) => (err ? reject(err) : resolve(fd)));
  });
}

function fstatBigIntAsync(fd: number): Promise<{ size: bigint; mtimeNs: bigint; ctimeNs: bigint }> {
  return new Promise((resolve, reject) => {
    fstat(fd, { bigint: true }, (err, st) => (err ? reject(err) : resolve(st)));
  });
}

function preadFdAsync(fd: number, buffer: Buffer, offset: number, length: number, position: number): Promise<number> {
  return new Promise((resolve, reject) => {
    read(fd, buffer, offset, length, position, (err, bytesRead) => (err ? reject(err) : resolve(bytesRead)));
  });
}

async function readRegionAsyncFromFd(
  fd: number,
  start: number,
  end: number,
  limitOffset?: number,
): Promise<Buffer | null> {
  if (start < 0 || end < start) return null;
  if (limitOffset !== undefined && end > limitOffset) return null;
  const length = end - start;
  if (length === 0) return Buffer.alloc(0);
  const buf = Buffer.alloc(length);
  try {
    let total = 0;
    while (total < length) {
      const n = await preadFdAsync(fd, buf, total, length - total, start + total);
      if (n === 0) break;
      total += n;
    }
    return total === length ? buf : null;
  } catch {
    return null;
  }
}

async function findLastNewlineAsyncFromFd(fd: number, fileSize: number, signal?: AbortSignal): Promise<number> {
  if (fileSize <= 0) return 0;
  let pos = fileSize;
  const chunkSize = Math.min(STREAM_CHUNK_BYTES, fileSize);
  const buf = Buffer.alloc(chunkSize);
  while (pos > 0) {
    if (signal?.aborted) throw new ServiceError('cancelled');
    const start = Math.max(0, pos - chunkSize);
    const len = pos - start;
    let total = 0;
    while (total < len) {
      const n = await preadFdAsync(fd, buf, total, len - total, start + total);
      if (n === 0) break;
      total += n;
    }
    const idx = buf.subarray(0, total).lastIndexOf(0x0a);
    if (idx >= 0) return start + idx + 1;
    pos = start;
  }
  return 0;
}

async function streamLinesAsyncFromFd(
  fd: number,
  startOffset: number,
  endOffset: number,
  onLine: (lineText: string, lineOffset: number, rawLineWithLf: Buffer) => boolean | void,
  signal?: AbortSignal,
): Promise<void> {
  if (endOffset <= startOffset) return;
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const chunk = Buffer.alloc(Math.min(STREAM_CHUNK_BYTES, endOffset - startOffset));
  let filePos = startOffset;
  let carry = Buffer.alloc(0);
  let carryStart = startOffset;

  while (filePos < endOffset) {
    if (signal?.aborted) throw new ServiceError('cancelled');
    const want = Math.min(chunk.length, endOffset - filePos);
    let total = 0;
    while (total < want) {
      const n = await preadFdAsync(fd, chunk, total, want - total, filePos + total);
      if (n === 0) break;
      total += n;
    }
    if (total === 0) throw corrupt();
    const slice = chunk.subarray(0, total);
    const data = carry.length > 0 ? Buffer.concat([carry, slice]) : slice;
    const baseOffset = carry.length > 0 ? carryStart : filePos;
    let cursor = 0;
    while (cursor < data.length) {
      const nl = data.indexOf(0x0a, cursor);
      if (nl < 0) break;
      const rawLine = Buffer.from(data.subarray(cursor, nl + 1));
      if (rawLine.length > MAX_RECORD_BYTES + 1) throw corrupt();
      let text: string;
      try {
        text = decoder.decode(rawLine.subarray(0, rawLine.length - 1));
      } catch {
        throw corrupt();
      }
      if (onLine(text, baseOffset + cursor, rawLine) === false) return;
      cursor = nl + 1;
    }
    if (cursor < data.length) {
      const rem = data.subarray(cursor);
      if (rem.length > MAX_RECORD_BYTES + 1) throw corrupt();
      carry = Buffer.from(rem);
      carryStart = baseOffset + cursor;
    } else {
      carry = Buffer.alloc(0);
      carryStart = filePos + total;
    }
    filePos += total;
  }
  if (carry.length > 0) throw corrupt();
}

function streamLinesFromBuffer(
  data: Buffer,
  startOffset: number,
  endOffset: number,
  onLine: (lineText: string, lineOffset: number, rawLineWithLf: Buffer) => boolean | void,
): void {
  if (endOffset <= startOffset) return;
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let cursor = startOffset;
  while (cursor < endOffset) {
    const nl = data.indexOf(0x0a, cursor);
    if (nl < 0 || nl >= endOffset) throw corrupt();
    const rawLine = data.subarray(cursor, nl + 1);
    if (rawLine.length > MAX_RECORD_BYTES + 1) throw corrupt();
    let text: string;
    try {
      text = decoder.decode(rawLine.subarray(0, rawLine.length - 1));
    } catch {
      throw corrupt();
    }
    if (onLine(text, cursor, Buffer.from(rawLine)) === false) return;
    cursor = nl + 1;
  }
}

export class Journal implements LazyBranchHost {
  readonly path: string;
  private readonly sessionIdOption: string | undefined;
  private readonly responseArtifactsDirOption: string | undefined;
  private readonly indexDirOption: string | undefined;
  private readonly readOnly: boolean;
  seq = 0;

  /** Unified in-memory secondary index populated identically across warm prefix, tail, dense replay, and append. */
  readonly secondaryIndex = new SecondaryMetaIndex();
  /** Full row offset/digest/meta table 1..seq kept in writer/reader memory (no full journal rescan on publish). */
  private readonly rowIndex: IndexRow[] = [];

  private readonly denseRecords = new Map<string, unknown>();
  private recordsView: LazyRecords | null = null;
  get records(): Map<string, unknown> {
    return this.recordsView ?? this.denseRecords;
  }

  private readonly batches: Change[][] = [];
  private readonly versionsById = new Map<string, StoredVersion[]>();
  private readonly shallowRequestResults = new Map<string, ShallowRequestResponse>();
  private traced: { births: string[]; versions: string[]; ids: number; slots: number; batches: number; clones: number } | null = null;
  private handle: number | null = null;
  private readFd: number | null = null;
  private initialBuffer: Buffer | null = null;
  private snapshotLimitOffset: number | undefined = undefined;
  private faulted = false;
  private isClosedFlag = false;
  private derivedPublicationSuppressed = false;
  private size = 0;
  private fast: FastPrefix | null = null;
  private warmIndexUsed = false;
  private openWindow = false;
  private inMaterialization = false;
  private preadCount = 0;
  private preadBytes = 0;
  private readonly derived: DerivedState = {
    published: null,
    pendingBytes: 0,
    pendingBatches: 0,
    forcePublish: false,
    previousGeneration: undefined,
  };

  constructor(path: string, options: JournalOptions = {}, deferLoad = false) {
    this.path = path;
    this.sessionIdOption = options.sessionId;
    this.responseArtifactsDirOption = options.responseArtifactsDir;
    this.indexDirOption = options.indexDir;
    this.readOnly = options.readOnly === true;
    this.attachMetaViewTo(this.denseRecords);
    if (!deferLoad) {
      if (!this.readOnly) {
        try {
          mkdirSync(dirname(path), { recursive: true });
        } catch {
          throw storageFailure();
        }
      }
      this.loadSync(options.initialData);
    }
  }

  /** Non-blocking async Journal open using bounded chunked `fs.read` I/O over a single pinned read fd. */
  static async openAsync(path: string, options: JournalOptions = {}): Promise<Journal> {
    if (options.signal?.aborted) throw new ServiceError('cancelled');
    const journal = new Journal(path, options, true);
    if (!journal.readOnly) {
      try {
        mkdirSync(dirname(path), { recursive: true });
      } catch {
        throw storageFailure();
      }
    }
    await journal.loadAsync(options.initialData, undefined, undefined, undefined, options.signal);
    return journal;
  }

  /** Non-blocking async read-only Journal open over an ALREADY-OPEN pinned numeric `fd` (zero reopen TOCTOU).
   *  Takes ownership of `fd` (closes it on error or when `journal.close()` is called). */
  static async openFromPinnedFdAsync(params: {
    readonly fd: number;
    readonly path: string;
    readonly snapshotLimitOffset: number;
    readonly stat: SourceObservation;
    readonly sessionId?: string;
    readonly responseArtifactsDir?: string;
    readonly indexDir?: string;
    readonly signal?: AbortSignal;
  }): Promise<Journal> {
    const journal = new Journal(
      params.path,
      {
        sessionId: params.sessionId,
        responseArtifactsDir: params.responseArtifactsDir,
        indexDir: params.indexDir,
        readOnly: true,
        signal: params.signal,
      },
      true,
    );
    await journal.loadAsync(undefined, params.fd, params.stat, params.snapshotLimitOffset, params.signal);
    return journal;
  }

  private attachMetaViewTo(target: ReadonlyMap<string, unknown>): void {
    const self = this;
    const view: BranchMetaView = {
      messagesForConversation: cid => self.secondaryIndex.messagesForConversation(cid, null),
      allMessages: () => self.secondaryIndex.allMessages(null),
      calls: cid => self.secondaryIndex.calls(null, cid),
      callByRef: ref => self.secondaryIndex.callByRef(ref, null),
      attempts: () => self.secondaryIndex.attempts(null),
      allPhysicalAttempts: () => self.secondaryIndex.allPhysicalAttempts(),
      requests: cid => self.secondaryIndex.requests(null, cid),
      allPhysicalRequests: () => self.secondaryIndex.allPhysicalRequests(),
      requestByRef: ref => self.secondaryIndex.requestByRef(ref, null),
      lifecycleByKind: (kind, cid) => self.secondaryIndex.lifecycleByKind(kind, null, cid),
      firstCommitSeq: id => self.firstCommitSeq(id),
      readRequestAnnouncedToolPool: ref => self.readRequestAnnouncedToolPool(ref),
      readRequestResponse: ref => self.readRequestResponse(ref),
    };
    attachBranchMetaView(target, view);
  }

  /** Create a zero-copy lazy branch-scoped view (`LazyBranchView`) backed by `SecondaryMetaIndex`. */
  branchView(seqs: ReadonlySet<number> | null): LazyBranchView {
    return new LazyBranchView(this, seqs);
  }

  /** Exact physical byte offset right after committed batch `seq` (for bounded `forkSession` slicing). */
  rowEndOffset(seq: number): number | undefined {
    const row = this.rowIndex[seq - 1];
    return row === undefined ? undefined : row.offset + row.length;
  }

  /** Internal diagnostic counters for pread instrumentation tests (not exported from package root). */
  getReadStats(): JournalReadStats {
    return {
      preadCount: this.preadCount,
      preadBytes: this.preadBytes,
      warmIndexUsed: this.warmIndexUsed,
    };
  }

  /** Reset pread instrumentation counters (tests only). */
  resetReadStats(): void {
    this.preadCount = 0;
    this.preadBytes = 0;
  }

  // ==================== Synchronous Load (never full-file readFileSync) ====================

  private loadSync(initialData?: Buffer): void {
    if (initialData !== undefined) {
      this.initialBuffer = initialData;
      const complete = initialData.lastIndexOf(0x0a) + 1;
      const stat: SourceObservation = { size: initialData.length, mtimeNs: null, ctimeNs: null };
      if (this.readOnly) {
        this.snapshotLimitOffset = complete;
        this.size = complete;
        const verdict = this.observeIndexSync(stat, complete, initialData);
        const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
        const hydratePath = accepted !== null && this.fastPathEligibleFromBuffer(accepted, initialData);
        if (hydratePath) {
          this.installFastPath(accepted);
          this.replayRegionFromBuffer(initialData, accepted.frontierOffset, complete);
        } else {
          this.replayRegionFromBuffer(initialData, 0, complete);
        }
        return;
      }
      const torn = complete !== initialData.length;
      const verdict = this.observeIndexSync(stat, complete, initialData);
      const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
      const hydratePath = accepted !== null && this.fastPathEligibleFromBuffer(accepted, initialData);
      if (hydratePath) this.installFastPath(accepted);
      const handle = this.openWriter();
      try {
        if (hydratePath && accepted !== null) this.replayRegionFromBuffer(initialData, accepted.frontierOffset, complete);
        else this.replayRegionFromBuffer(initialData, 0, complete);
        if (torn) this.repairTail(initialData.subarray(complete), complete, handle);
      } catch (error) {
        this.closeHandlesOnLoadError();
        throw error;
      }
      this.settleDerivedAccounting(accepted);
      return;
    }

    let fileSize = 0;
    let stat: SourceObservation = { size: 0, mtimeNs: null, ctimeNs: null };
    try {
      this.readFd = openSync(this.path, 'r');
      const st = fstatSync(this.readFd, { bigint: true });
      fileSize = Number(st.size);
      stat = { size: fileSize, mtimeNs: st.mtimeNs, ctimeNs: st.ctimeNs };
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) throw storageFailure();
      this.readFd = null;
      fileSize = 0;
    }

    try {
      const complete = this.readFd === null ? 0 : findLastNewlineOffsetSync(this.readFd, fileSize);
      if (this.readOnly) {
        this.snapshotLimitOffset = complete;
        this.size = complete;
        if (this.readFd === null || complete === 0) return;
        const verdict = this.observeIndexSync(stat, complete);
        const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
        const hydratePath = accepted !== null && this.fastPathEligibleFromFd(accepted, this.readFd, complete);
        if (hydratePath) {
          this.installFastPath(accepted);
          this.replayRegionSync(this.readFd, accepted.frontierOffset, complete);
        } else {
          this.replayRegionSync(this.readFd, 0, complete);
        }
        return;
      }

      const torn = complete !== fileSize;
      const verdict = this.readFd !== null && complete > 0 ? this.observeIndexSync(stat, complete) : null;
      const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
      const hydratePath = accepted !== null && this.readFd !== null && this.fastPathEligibleFromFd(accepted, this.readFd, complete);
      if (hydratePath) this.installFastPath(accepted);

      const handle = this.openWriter();
      if (this.readFd === null) {
        try {
          this.readFd = openSync(this.path, 'r');
        } catch {
          throw storageFailure();
        }
      }

      if (hydratePath && accepted !== null) {
        this.replayRegionSync(this.readFd, accepted.frontierOffset, complete);
      } else if (complete > 0) {
        this.replayRegionSync(this.readFd, 0, complete);
      }
      if (torn) {
        const tornLen = fileSize - complete;
        if (tornLen > MAX_RECORD_BYTES) {
          this.truncateTail(complete);
        } else {
          const tailBytes = readRegionFromFd(this.readFd, complete, fileSize);
          if (tailBytes === null) throw storageFailure();
          this.repairTail(tailBytes, complete, handle);
        }
      }
      this.settleDerivedAccounting(accepted);
    } catch (error) {
      this.closeHandlesOnLoadError();
      throw error;
    }
  }

  // ==================== Non-Blocking Async Load ====================

  private async loadAsync(
    initialData?: Buffer,
    pinnedFd?: number,
    pinnedStat?: SourceObservation,
    pinnedLimitOffset?: number,
    signal?: AbortSignal,
  ): Promise<void> {
    if (initialData !== undefined) {
      this.loadSync(initialData);
      return;
    }

    let fileSize = 0;
    let stat: SourceObservation = { size: 0, mtimeNs: null, ctimeNs: null };
    if (pinnedFd !== undefined) {
      this.readFd = pinnedFd;
      if (pinnedStat !== undefined) {
        stat = pinnedStat;
        fileSize = pinnedStat.size;
      } else {
        const st = await fstatBigIntAsync(pinnedFd);
        fileSize = Number(st.size);
        stat = { size: fileSize, mtimeNs: st.mtimeNs, ctimeNs: st.ctimeNs };
      }
    } else {
      try {
        this.readFd = await openFdAsync(this.path, 'r');
        const st = await fstatBigIntAsync(this.readFd);
        fileSize = Number(st.size);
        stat = { size: fileSize, mtimeNs: st.mtimeNs, ctimeNs: st.ctimeNs };
      } catch (error) {
        if (!isErrno(error, 'ENOENT')) throw storageFailure();
        this.readFd = null;
        fileSize = 0;
      }
    }

    try {
      if (signal?.aborted) throw new ServiceError('cancelled');
      const complete = pinnedLimitOffset !== undefined
        ? pinnedLimitOffset
        : this.readFd === null
          ? 0
          : await findLastNewlineAsyncFromFd(this.readFd, fileSize, signal);

      if (this.readOnly) {
        this.snapshotLimitOffset = complete;
        this.size = complete;
        if (this.readFd === null || complete === 0) return;
        const verdict = await this.observeIndexAsync(stat, complete);
        if (signal?.aborted) throw new ServiceError('cancelled');
        const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
        const hydratePath = accepted !== null && await this.fastPathEligibleFromFdAsync(accepted, this.readFd, complete);
        if (hydratePath) {
          this.installFastPath(accepted);
          await this.replayRegionAsync(this.readFd, accepted.frontierOffset, complete, signal);
        } else {
          await this.replayRegionAsync(this.readFd, 0, complete, signal);
        }
        return;
      }

      const torn = complete !== fileSize;
      const verdict = this.readFd !== null && complete > 0 ? await this.observeIndexAsync(stat, complete) : null;
      if (signal?.aborted) throw new ServiceError('cancelled');
      const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
      const hydratePath = accepted !== null && this.readFd !== null
        && await this.fastPathEligibleFromFdAsync(accepted, this.readFd, complete);
      if (hydratePath) this.installFastPath(accepted);

      const handle = this.openWriter();
      if (this.readFd === null) {
        this.readFd = await openFdAsync(this.path, 'r');
      }

      if (hydratePath && accepted !== null) {
        await this.replayRegionAsync(this.readFd, accepted.frontierOffset, complete, signal);
      } else if (complete > 0) {
        await this.replayRegionAsync(this.readFd, 0, complete, signal);
      }
      if (signal?.aborted) throw new ServiceError('cancelled');
      if (torn) {
        const tornLen = fileSize - complete;
        if (tornLen > MAX_RECORD_BYTES) {
          this.truncateTail(complete);
        } else {
          const tailBytes = await readRegionAsyncFromFd(this.readFd, complete, fileSize);
          if (tailBytes === null) throw storageFailure();
          this.repairTail(tailBytes, complete, handle);
        }
      }
      this.settleDerivedAccounting(accepted);
    } catch (error) {
      this.closeHandlesOnLoadError();
      throw error;
    }
  }

  private closeHandlesOnLoadError(): void {
    const h = this.handle;
    this.handle = null;
    if (h !== null) {
      try { closeSync(h); } catch { /* preserve error */ }
    }
    const r = this.readFd;
    this.readFd = null;
    if (r !== null) {
      try { closeSync(r); } catch { /* preserve error */ }
    }
  }

  // ==================== Streaming Replay Helpers ====================

  private replayOneLine(lineText: string, lineOffset: number, rawLineWithLf: Buffer): boolean {
    const hadFast = this.fast !== null;
    const physicalRow = decodeRow(lineText, this.seq + 1);
    const resultBodyRefs = extractPhysicalResultBodyRefs(physicalRow.changes);
    const logicalRow = this.hydrate(physicalRow);
    if (hadFast && this.fast === null) {
      // `hydrate()` hit `DigestDrift` and `fallbackToDense()` already replayed `[0 .. complete]`.
      return false;
    }
    this.publishReplayed(logicalRow, lineOffset, rawLineWithLf, resultBodyRefs);
    return true;
  }

  private replayRegionSync(fd: number, startOffset: number, endOffset: number): void {
    streamLinesSyncFromFd(fd, startOffset, endOffset, (text, offset, raw) =>
      this.replayOneLine(text, offset, raw),
    );
  }

  private async replayRegionAsync(fd: number, startOffset: number, endOffset: number, signal?: AbortSignal): Promise<void> {
    await streamLinesAsyncFromFd(
      fd,
      startOffset,
      endOffset,
      (text, offset, raw) => this.replayOneLine(text, offset, raw),
      signal,
    );
  }

  private replayRegionFromBuffer(data: Buffer, startOffset: number, endOffset: number): void {
    streamLinesFromBuffer(data, startOffset, endOffset, (text, offset, raw) =>
      this.replayOneLine(text, offset, raw),
    );
  }

  private truncateTail(size: number): void {
    try {
      const fd = openSync(this.path, 'r+');
      try {
        ftruncateSync(fd, size);
        fsyncSync(fd);
      } finally {
        closeSync(fd);
      }
    } catch {
      throw storageFailure();
    }
    this.size = size;
  }

  private repairTail(tail: Buffer, size: number, handle: number): void {
    let parsed: JournalRow;
    try {
      parsed = decodeRow(new TextDecoder('utf-8', { fatal: true }).decode(tail), this.seq + 1);
    } catch {
      this.truncateTail(size);
      return;
    }
    const resultBodyRefs = extractPhysicalResultBodyRefs(parsed.changes);
    const logical = this.hydrate(parsed);
    const terminated = Buffer.concat([tail, Buffer.from('\n', 'utf8')]);
    try {
      this.writeAll(handle, Buffer.from('\n', 'utf8'));
      fsyncSync(handle);
    } catch {
      throw storageFailure();
    }
    this.publishReplayed(logical, size, terminated, resultBodyRefs);
    this.size = size + terminated.length;
  }

  private hydrate(row: JournalRow): JournalRow {
    const candidate = this.fast === null ? this.records : this.afterDrift(() => this.candidateFor(row.changes, this.seq + 1));
    return {
      ...row,
      changes: decodeResponses(
        row.changes,
        candidate,
        this.path,
        this.responseArtifactsDirOption,
      ),
    };
  }

  private publishReplayed(
    row: JournalRow,
    offset: number,
    rawLineWithLf: Buffer,
    resultBodyRefs?: ReadonlyMap<string, string>,
  ): void {
    const canonical = JSON.parse(JSON.stringify(row)) as JournalRow;
    for (const change of row.changes) this.records.set(change.id, change.value);
    this.remember(canonical.changes);
    this.recordRowAndMeta(offset, rawLineWithLf, canonical.changes, resultBodyRefs);
  }

  private remember(changes: readonly Change[]): void {
    const seq = this.seq + 1;
    const stored: Change[] = [];
    for (const change of changes) {
      stored.push({ id: change.id, value: change.value });
      let versions = this.versionsById.get(change.id);
      if (versions === undefined) {
        versions = [];
        this.versionsById.set(change.id, versions);
      }
      versions.push({ commitSeq: seq, value: change.value });
      if (change.id.startsWith(REQUEST_PREFIX) && isJsonObject(change.value) && isJsonObject(change.value.result)) {
        this.cacheShallowFromLogicalRequest(change.id, change.value);
      }
    }
    this.batches[seq - 1] = stored;
    this.seq = seq;
  }

  private cacheShallowFromLogicalRequest(id: string, value: Record<string, unknown>): void {
    const ref = id.slice(REQUEST_PREFIX.length);
    const res = value.result;
    if (!isJsonObject(res) || typeof res.text !== 'string' || !Array.isArray(res.blocks)) return;
    const stop = res.stop;
    if (stop !== 'stop' && stop !== 'tools' && stop !== 'length') return;
    const owner = isJsonObject(value.owner) ? value.owner : null;
    this.shallowRequestResults.set(ref, {
      requestRef: ref,
      model: typeof value.model === 'string' ? value.model : '',
      purpose: typeof value.purpose === 'string' ? value.purpose : 'turn',
      conversationId: owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : null,
      turnId: owner !== null && typeof owner.turnId === 'string' ? owner.turnId : null,
      result: {
        text: res.text,
        blocks: (res.blocks as Array<Record<string, unknown>>).map(b => ({ ...b })) as ShallowRequestResponse['result']['blocks'],
        stop,
      },
    });
  }

  private recordRowAndMeta(
    offset: number,
    rawLineWithLf: Buffer,
    logicalChanges: readonly Change[],
    resultBodyRefs?: ReadonlyMap<string, string>,
  ): void {
    const orderedIds: Array<readonly [string, string]> = logicalChanges.map(ch => [ch.id, valueDigestOf(ch.value)]);
    const meta: RowMeta | undefined = extractRowMeta(
      logicalChanges,
      ref => this.secondaryIndex.latestPhysicalRequestMeta(ref),
      resultBodyRefs,
    );
    const indexRow: IndexRow = {
      seq: this.seq,
      offset,
      length: rawLineWithLf.length,
      digest: createHash('sha256').update(rawLineWithLf).digest('hex'),
      ids: orderedIds,
      ...(meta === undefined ? {} : { meta }),
    };
    this.rowIndex[this.seq - 1] = indexRow;
    this.secondaryIndex.ingestRow(this.seq, orderedIds, meta);
  }

  private openWriter(): number {
    try {
      this.handle = openSync(this.path, 'a');
      this.size = Number(fstatSync(this.handle).size);
    } catch {
      throw storageFailure();
    }
    return this.handle;
  }

  private writeAll(handle: number, buffer: Buffer): void {
    let offset = 0;
    while (offset < buffer.length) offset += writeSync(handle, buffer, offset);
  }

  // ==================== Public & Internal Read Methods ====================

  snapshot(options: { seqs?: ReadonlySet<number>; untilSeq?: number } = {}): Map<string, unknown> {
    if (!this.inMaterialization) this.openWindow = false;
    return this.afterDrift(() => {
      const snapshot = new Map<string, unknown>();
      const untilSeq = options.untilSeq ?? this.seq;
      const traced = this.traced;
      for (let seq = 1; seq <= this.seq && seq <= untilSeq; seq += 1) {
        if (traced !== null) traced.batches += 1;
        if (options.seqs !== undefined && !options.seqs.has(seq)) continue;
        for (const change of this.batchAt(seq)) snapshot.set(change.id, change.value);
      }
      for (const [id, value] of snapshot) {
        if (traced !== null) traced.clones += 1;
        snapshot.set(id, isolate(value));
      }
      return snapshot;
    });
  }

  versions(identifier: string, options: { untilSeq?: number } = {}): readonly { commitSeq: number; value: unknown }[] {
    if (!this.inMaterialization) this.openWindow = false;
    return this.afterDrift(() => {
      const traced = this.traced;
      if (traced !== null) {
        traced.versions.push(identifier);
        traced.ids += 1;
      }
      const untilSeq = options.untilSeq ?? this.seq;
      const versions: { commitSeq: number; value: unknown }[] = [];
      const prefixVersions = this.fast?.versionSeqs.get(identifier);
      if (prefixVersions !== undefined) {
        for (const seq of prefixVersions) {
          if (!(seq <= untilSeq)) break;
          if (traced !== null) traced.slots += 1;
          const val = this.materializeRecord(identifier, seq);
          if (traced !== null) traced.clones += 1;
          versions.push({ commitSeq: seq, value: isolate(val) });
        }
      }
      const stored = this.versionsById.get(identifier);
      if (stored === undefined) return versions;
      for (const version of stored) {
        if (traced !== null) traced.slots += 1;
        if (!(version.commitSeq <= untilSeq)) break;
        if (traced !== null) traced.clones += 1;
        versions.push({ commitSeq: version.commitSeq, value: isolate(version.value) });
      }
      return versions;
    });
  }

  firstCommitSeq(identifier: string, options: { untilSeq?: number } = {}): number | undefined {
    if (!this.inMaterialization) this.openWindow = false;
    const traced = this.traced;
    if (traced !== null) {
      traced.births.push(identifier);
      traced.ids += 1;
    }
    const untilSeq = options.untilSeq ?? this.seq;
    const first = this.secondaryIndex.firstCommitSeq(identifier, untilSeq);
    if (first === undefined) return undefined;
    if (traced !== null) traced.slots += 1;
    return first;
  }

  /** Read ONE record's logical value at an exact commit `seq` (shallow, zero full-branch materialization). */
  readRecordAtSeq(id: string, seq: number): unknown {
    if (!this.inMaterialization) this.openWindow = false;
    return this.afterDrift(() => {
      const storedBatch = this.batches[seq - 1];
      if (storedBatch !== undefined) {
        const hit = storedBatch.find(c => c.id === id);
        if (hit !== undefined) return hit.value;
      }
      if (this.fast !== null && seq >= 1 && seq <= this.fast.frontierSeq) {
        return this.materializeRecord(id, seq);
      }
      const stored = this.versionsById.get(id);
      if (stored !== undefined) {
        for (let i = stored.length - 1; i >= 0; i -= 1) {
          if (stored[i]!.commitSeq === seq) return stored[i]!.value;
        }
      }
      return undefined;
    });
  }

  /** Shallow result hydration for `request:<requestRef>` (<= 1 journal line pread + <= 1 artifact file; NEVER recurses into `request.messages`). */
  readRequestResult(requestRef: string): ShallowRequestResponse {
    const cached = this.shallowRequestResults.get(requestRef);
    if (cached !== undefined) return cached;

    const id = `${REQUEST_PREFIX}${requestRef}`;
    const reqSeq = this.secondaryIndex.latestPhysicalRequestSeq(requestRef);
    if (reqSeq === undefined) throw corrupt();

    const storedBatch = this.batches[reqSeq - 1];
    if (storedBatch !== undefined) {
      const hit = storedBatch.find(c => c.id === id);
      if (hit !== undefined && isJsonObject(hit.value) && isJsonObject(hit.value.result)) {
        this.cacheShallowFromLogicalRequest(id, hit.value);
        const after = this.shallowRequestResults.get(requestRef);
        if (after !== undefined) return after;
      }
    }

    if (this.fast !== null && reqSeq <= this.fast.frontierSeq) {
      const parsed = this.readVerifiedPrefixRow(reqSeq);
      const change = parsed.changes.find(c => c.id === id);
      if (change === undefined) throw corrupt();
      const shallow = decodeShallowRequestResult(id, change.value, this.path, this.responseArtifactsDirOption);
      this.shallowRequestResults.set(requestRef, shallow);
      return shallow;
    }

    const stored = this.versionsById.get(id);
    if (stored !== undefined && stored.length > 0) {
      const last = stored[stored.length - 1]!.value;
      if (isJsonObject(last) && isJsonObject(last.result)) {
        this.cacheShallowFromLogicalRequest(id, last);
        const after = this.shallowRequestResults.get(requestRef);
        if (after !== undefined) return after;
      }
    }
    throw corrupt();
  }

  /** Shallow response lookup returning `null` if `request:<requestRef>` does not exist or has no committed `result`. */
  readRequestResponse(requestRef: string): ShallowRequestResponse | null {
    const meta = this.secondaryIndex.latestPhysicalRequestMeta(requestRef);
    if (meta === undefined || !meta.hasResult) return null;
    return this.readRequestResult(requestRef);
  }

  /** Shallow read of ONLY `request:<requestRef>.announcedToolPool` (<= 1 journal line pread; NEVER hydrates `request.messages` or `resultBody`). */
  readRequestAnnouncedToolPool(requestRef: string): unknown | null {
    const id = `${REQUEST_PREFIX}${requestRef}`;
    const reqSeq = this.secondaryIndex.latestPhysicalRequestSeq(requestRef);
    if (reqSeq === undefined) return null;

    const storedBatch = this.batches[reqSeq - 1];
    if (storedBatch !== undefined) {
      const hit = storedBatch.find(c => c.id === id);
      if (hit !== undefined && isJsonObject(hit.value) && isJsonObject(hit.value.announcedToolPool)) {
        return clone(hit.value.announcedToolPool);
      }
      return null;
    }

    if (this.fast !== null && reqSeq <= this.fast.frontierSeq) {
      const parsed = this.readVerifiedPrefixRow(reqSeq);
      const change = parsed.changes.find(c => c.id === id);
      if (change === undefined || !isJsonObject(change.value) || !isJsonObject(change.value.announcedToolPool)) {
        return null;
      }
      return clone(change.value.announcedToolPool);
    }

    return null;
  }

  /** All physical `conversation:*` lifecycle slots across every branch (zero `pread`s for `updateSurface`). */
  allPhysicalConversationRefs() {
    return this.secondaryIndex.allPhysicalConversationRefs();
  }

  traceReads(): void {
    this.traced = { births: [], versions: [], ids: 0, slots: 0, batches: 0, clones: 0 };
  }

  takeTracedReads(): { births: readonly string[]; versions: readonly string[]; ids: number; slots: number; batches: number; clones: number } {
    const traced = this.traced;
    if (traced === null) return { births: [], versions: [], ids: 0, slots: 0, batches: 0, clones: 0 };
    const snapshot = {
      births: [...traced.births],
      versions: [...traced.versions],
      ids: traced.ids,
      slots: traced.slots,
      batches: traced.batches,
      clones: traced.clones,
    };
    traced.births.length = 0;
    traced.versions.length = 0;
    traced.ids = 0;
    traced.slots = 0;
    traced.batches = 0;
    traced.clones = 0;
    return snapshot;
  }

  stopTrace(): void {
    this.traced = null;
  }

  // ==================== Append & Close ====================

  append(changes: readonly Change[]): number {
    if (this.handle === null) throw new ServiceError('session-closed', 503);
    if (this.faulted) throw storageFailure();
    if (!this.inMaterialization) this.openWindow = false;
    if (!Array.isArray(changes) || changes.length === 0) throw new ServiceError('invalid-change');
    const ids = new Set<string>();
    for (const change of changes) {
      if (!validChange(change)) throw new ServiceError('invalid-change');
      if (ids.has(change.id)) throw new ServiceError('invalid-change');
      ids.add(change.id);
    }
    let logical: string;
    try {
      logical = JSON.stringify({ version: 1, seq: this.seq + 1, changes }, persistableReplacer);
    } catch {
      throw new ServiceError('invalid-json');
    }
    const row = JSON.parse(logical) as JournalRow;
    const candidate = this.fast === null ? this.records : this.afterDrift(() => this.candidateFor(row.changes, this.seq + 1));
    const physical = {
      ...row,
      changes: encodeResponses(
        row.changes,
        candidate,
        this.path,
        this.responseArtifactsDirOption,
      ),
    };
    const text = `${JSON.stringify(physical)}\n`;
    if (Buffer.byteLength(text, 'utf8') > MAX_RECORD_BYTES) throw new ServiceError('record-too-large', 413);
    const line = Buffer.from(text, 'utf8');
    const offset = this.size;
    try {
      this.writeAll(this.handle, line);
      fsyncSync(this.handle);
    } catch {
      this.faulted = true;
      throw storageFailure();
    }
    for (const change of changes) this.records.set(change.id, change.value);
    this.remember(row.changes);
    this.recordRowAndMeta(offset, line, row.changes, extractPhysicalResultBodyRefs(physical.changes));
    this.advanceDerivedPublication(line.length, 1);
    return this.seq;
  }

  get closed(): boolean {
    return this.isClosedFlag || (!this.readOnly && this.handle === null);
  }

  close(): void {
    if (this.isClosedFlag) return;
    this.isClosedFlag = true;
    const handle = this.handle;
    const readFd = this.readFd;
    if (handle !== null) {
      try {
        this.publishDerived();
      } catch { /* Derived state stays behind; the canonical journal is the authority. */ }
      this.handle = null;
    }
    this.readFd = null;
    let closeError = false;
    if (handle !== null) {
      try {
        closeSync(handle);
      } catch {
        closeError = true;
      }
    }
    if (readFd !== null) {
      try {
        closeSync(readFd);
      } catch {
        closeError = true;
      }
    }
    if (closeError) throw storageFailure();
  }

  requestForcedPublication(): void {
    this.derived.forcePublish = true;
  }

  /** Suppress derived index publication during close (used when deleting an open session). */
  suppressDerivedPublication(): void {
    this.derivedPublicationSuppressed = true;
  }

  private advanceDerivedPublication(bytes: number, batches: number): void {
    this.size += bytes;
    this.derived.pendingBytes += bytes;
    this.derived.pendingBatches += batches;
    if (!this.derived.forcePublish && this.derived.pendingBytes < PUBLISH_PENDING_BYTES && this.derived.pendingBatches < PUBLISH_PENDING_BATCHES) return;
    try {
      this.publishDerived();
    } catch { /* Derived state stays behind; the canonical journal is the authority. */ }
  }

  // ==================== Index Observation & Fast Prefix ====================

  private observeIndexSync(stat: SourceObservation, limitOffset: number, fromData?: Buffer): SourceVerdict | null {
    const attempt = (): SourceVerdict =>
      classifySource(this.path, stat, {
        verifyIndex: true,
        statSignals: true,
        ...(fromData === undefined ? {} : { from: { data: fromData } }),
        ...(this.readFd === null ? {} : { fd: this.readFd }),
        limitOffset,
        indexDir: this.indexDirOption,
        sessionId: this.sessionIdOption,
      });
    try {
      const verdict = attempt();
      if (this.readOnly && verdict.kind === 'reject' && verdict.reason === RejectReason.generationMissing) {
        return attempt();
      }
      return verdict;
    } catch {
      return null;
    }
  }

  private async observeIndexAsync(stat: SourceObservation, limitOffset: number): Promise<SourceVerdict | null> {
    const readFd = this.readFd;
    const readWindowAsync = readFd === null
      ? undefined
      : (start: number, length: number): Promise<Buffer | null> =>
          readRegionAsyncFromFd(readFd, start, start + length, limitOffset);
    const attempt = async (): Promise<SourceVerdict> =>
      classifySourceAsync(this.path, stat, {
        verifyIndex: true,
        statSignals: true,
        ...(readFd === null ? {} : { fd: readFd, readWindowAsync }),
        limitOffset,
        indexDir: this.indexDirOption,
        sessionId: this.sessionIdOption,
      });
    try {
      const verdict = await attempt();
      if (this.readOnly && verdict.kind === 'reject' && verdict.reason === RejectReason.generationMissing) {
        return await attempt();
      }
      return verdict;
    } catch {
      return null;
    }
  }

  private settleDerivedAccounting(verdict: SourceVerdict | null): void {
    if (verdict?.kind === 'accept' && this.warmIndexUsed) {
      this.derived.published = {
        manifest: verdict.manifest,
        frontierSeq: verdict.frontierSeq,
        frontierOffset: verdict.frontierOffset,
      };
      this.derived.previousGeneration = verdict.manifest.index.generation;
    }
    const published = this.derived.published;
    this.derived.pendingBytes = Math.max(0, this.size - (published?.frontierOffset ?? 0));
    this.derived.pendingBatches = Math.max(0, this.seq - (published?.frontierSeq ?? 0));
  }

  private checkFirstLineSessionMeta(firstLineBuf: Buffer): boolean {
    const end = firstLineBuf.indexOf(0x0a);
    if (end < 0) return false;
    try {
      const row: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(firstLineBuf.subarray(0, end)));
      if (!isJsonObject(row) || !Array.isArray(row.changes)) return false;
      return row.changes.some(change => isJsonObject(change) && change.id === SESSION_META_KEY && isJsonObject(change.value));
    } catch {
      return false;
    }
  }

  private fastPathEligibleFromBuffer(accepted: Extract<SourceVerdict, { kind: 'accept' }>, data: Buffer): boolean {
    if (accepted.rows === undefined) return false;
    return this.checkFirstLineSessionMeta(data.subarray(0, Math.min(data.length, MAX_RECORD_BYTES + 1)));
  }

  private fastPathEligibleFromFd(accepted: Extract<SourceVerdict, { kind: 'accept' }>, fd: number, complete: number): boolean {
    if (accepted.rows === undefined) return false;
    const head = readRegionFromFd(fd, 0, Math.min(complete, MAX_RECORD_BYTES + 1));
    return head !== null && this.checkFirstLineSessionMeta(head);
  }

  private async fastPathEligibleFromFdAsync(
    accepted: Extract<SourceVerdict, { kind: 'accept' }>,
    fd: number,
    complete: number,
  ): Promise<boolean> {
    if (accepted.rows === undefined) return false;
    const head = await readRegionAsyncFromFd(fd, 0, Math.min(complete, MAX_RECORD_BYTES + 1));
    return head !== null && this.checkFirstLineSessionMeta(head);
  }

  private installFastPath(accepted: Extract<SourceVerdict, { kind: 'accept' }>): void {
    const frontierSeq = accepted.frontierSeq;
    const journal = this;
    const rows = (accepted.rows ?? []).filter(row => row.seq <= frontierSeq);
    const keyOrder: string[] = [];
    const keyset = new Set<string>();
    const versionSeqs = new Map<string, number[]>();
    const latest = new Map<string, number>();
    const rowDigests: ReadonlyMap<string, string>[] = [];
    const recordValues = new Map<string, unknown>();

    for (const row of rows) {
      this.rowIndex[row.seq - 1] = row;
      this.secondaryIndex.ingestRow(row.seq, row.ids, row.meta);
      const digestMap = new Map<string, string>();
      for (const [id, digest] of row.ids) {
        digestMap.set(id, digest);
        let versions = versionSeqs.get(id);
        if (versions === undefined) {
          versions = [];
          versionSeqs.set(id, versions);
          keyOrder.push(id);
          keyset.add(id);
        }
        versions.push(row.seq);
        latest.set(id, row.seq);
      }
      rowDigests[row.seq - 1] = digestMap;
      const tl = row.meta?.timeline;
      if (tl !== undefined) {
        for (const item of tl.nodes ?? []) {
          if (digestMap.get(item.id) === valueDigestOf(item.value)) {
            recordValues.set(`${item.id}@${row.seq}`, item.value);
          }
        }
        for (const item of tl.branches ?? []) {
          if (digestMap.get(item.id) === valueDigestOf(item.value)) {
            recordValues.set(`${item.id}@${row.seq}`, item.value);
          }
        }
        for (const item of tl.points ?? []) {
          if (digestMap.get(item.id) === valueDigestOf(item.value)) {
            recordValues.set(`${item.id}@${row.seq}`, item.value);
          }
        }
        if (tl.current !== undefined && digestMap.get('current') === valueDigestOf(tl.current)) {
          recordValues.set(`current@${row.seq}`, tl.current);
        }
      }
    }

    this.seq = frontierSeq;
    this.warmIndexUsed = true;
    const fast: FastPrefix = {
      frontierSeq,
      frontierOffset: accepted.frontierOffset,
      rows,
      rowDigests,
      keyOrder,
      keyset,
      versionSeqs,
      latest,
      lines: new Map(),
      recordValues,
    };
    this.fast = fast;
    this.openWindow = true;
    const owner: JournalInternals = {
      get fast() { return journal.fast; },
      recordValue: id => journal.recordValue(id),
      journalEntries: () => journal.journalEntries(),
      afterDrift: read => journal.afterDrift(read),
    };
    this.recordsView = new LazyRecords(owner);
    this.attachMetaViewTo(this.recordsView);
  }

  // ==================== Shallow & Sparse On-Demand Materialization ====================

  private candidateFor(changes: readonly Change[], beforeSeq: number): ReadonlyMap<string, unknown> {
    const fast = this.fast;
    if (fast === null) return this.records;
    const ids = collectCodecRefs(changes, descriptor =>
      readRequestBody(this.path, descriptor, this.responseArtifactsDirOption),
    );
    const candidate = new Map<string, unknown>();
    for (const id of ids) {
      if (id.startsWith(REQUEST_PREFIX)) {
        // Only supply shallow request result unless the batch itself is decoding a full request.
        const ref = id.slice(REQUEST_PREFIX.length);
        const shallow = this.tryReadRequestForCandidate(ref, beforeSeq);
        if (shallow !== undefined) {
          candidate.set(id, shallow);
          continue;
        }
      }
      const value = this.valueOfAsOf(id, beforeSeq);
      if (value !== undefined) candidate.set(id, value);
    }
    return candidate;
  }

  private tryReadRequestForCandidate(ref: string, beforeSeq: number): Record<string, unknown> | undefined {
    const id = `${REQUEST_PREFIX}${ref}`;
    const stored = this.versionsById.get(id);
    if (stored !== undefined && stored.length > 0) {
      for (let i = stored.length - 1; i >= 0; i -= 1) {
        const ver = stored[i]!;
        if (ver.commitSeq < beforeSeq && isJsonObject(ver.value)) return ver.value;
      }
    }
    const prefixVersions = this.fast?.versionSeqs.get(id);
    if (prefixVersions !== undefined) {
      for (let i = prefixVersions.length - 1; i >= 0; i -= 1) {
        const s = prefixVersions[i]!;
        if (s < beforeSeq) {
          try {
            const shallow = this.readRequestResult(ref);
            return {
              requestRef: shallow.requestRef,
              model: shallow.model,
              purpose: shallow.purpose,
              owner: {
                ...(shallow.conversationId === null ? {} : { conversationId: shallow.conversationId }),
                ...(shallow.turnId === null ? {} : { turnId: shallow.turnId }),
              },
              result: shallow.result,
            };
          } catch {
            return undefined;
          }
        }
      }
    }
    return undefined;
  }

  private valueOfAsOf(id: string, beforeSeq: number): unknown {
    const stored = this.versionsById.get(id);
    if (stored !== undefined && stored.length > 0) {
      for (let i = stored.length - 1; i >= 0; i -= 1) {
        if (stored[i]!.commitSeq < beforeSeq) return stored[i]!.value;
      }
    }
    const prefixVersions = this.fast?.versionSeqs.get(id);
    if (prefixVersions !== undefined) {
      for (let index = prefixVersions.length - 1; index >= 0; index -= 1) {
        const seq = prefixVersions[index]!;
        if (seq < beforeSeq) return this.materializeRecord(id, seq);
      }
    }
    return undefined;
  }

  private materializeRecord(id: string, seq: number): unknown {
    const fast = this.fast;
    if (fast === null) return undefined;
    const cacheKey = `${id}@${seq}`;
    if (fast.recordValues.has(cacheKey)) return fast.recordValues.get(cacheKey);
    const previous = this.inMaterialization;
    this.inMaterialization = true;
    try {
      return this.materializeRecordUncached(id, seq);
    } finally {
      this.inMaterialization = previous;
    }
  }

  private materializeRecordUncached(id: string, seq: number): unknown {
    const fast = this.fast;
    if (fast === null) return undefined;
    const row = fast.rows[seq - 1];
    const digestMap = fast.rowDigests[seq - 1];
    if (row === undefined || digestMap === undefined || row.seq !== seq) throw corrupt();
    const expectedDigest = digestMap.get(id);
    if (expectedDigest === undefined) throw corrupt();

    const parsed = this.readVerifiedPrefixRow(seq);
    const byId = new Map(parsed.changes.map(change => [change.id, change]));
    const target = byId.get(id);
    if (target === undefined) throw corrupt();

    // Shallow fast path for non-request records: zero recursion into `request.messages`!
    if (!id.startsWith(REQUEST_PREFIX)) {
      const val = target.value;
      let logicalVal: unknown = val;
      if (isJsonObject(val) && typeof val.responseRef === 'string' && val.responseRef !== '') {
        const isMsg = parseMessageKey(id) !== null;
        const isAtt = id.startsWith('attempt:');
        const isReplyTurn = parseTurnKey(id) !== null && val.outputKind === 'reply';
        if (isMsg || isAtt || isReplyTurn) {
          const reqId = `${REQUEST_PREFIX}${val.responseRef}`;
          const sameLineReq = byId.get(reqId);
          const shallow = sameLineReq !== undefined
            ? decodeShallowRequestResult(reqId, sameLineReq.value, this.path, this.responseArtifactsDirOption)
            : this.readRequestResult(val.responseRef);
          if (isMsg) logicalVal = hydrateMessageShallow(id, val, shallow);
          else if (isAtt) logicalVal = hydrateAttemptShallow(id, val, shallow);
          else logicalVal = hydrateTurnShallow(id, val, shallow);
        }
      }
      if (valueDigestOf(logicalVal) !== expectedDigest) {
        throw new DigestDrift('published value digest mismatch');
      }
      fast.recordValues.set(`${id}@${seq}`, logicalVal);
      return logicalVal;
    }

    // Full decode path when caller explicitly reads a complete `request:<ref>` record.
    const closure = new Set<string>([id]);
    let grew = true;
    while (grew) {
      grew = false;
      for (const change of parsed.changes) {
        if (!closure.has(change.id)) continue;
        for (const ref of collectCodecRefs([change], descriptor =>
          readRequestBody(this.path, descriptor, this.responseArtifactsDirOption),
        )) {
          if (byId.has(ref) && !closure.has(ref)) {
            closure.add(ref);
            grew = true;
          }
        }
      }
    }
    const subset = parsed.changes.filter(change => closure.has(change.id));
    const logical = decodeResponses(
      subset,
      this.candidateFor(subset, seq),
      this.path,
      this.responseArtifactsDirOption,
    );
    for (const hydrated of logical) {
      if (valueDigestOf(hydrated.value) !== digestMap.get(hydrated.id)) {
        throw new DigestDrift('published value digest mismatch');
      }
      fast.recordValues.set(`${hydrated.id}@${seq}`, hydrated.value);
    }
    const value = fast.recordValues.get(`${id}@${seq}`);
    if (value === undefined && !fast.recordValues.has(`${id}@${seq}`)) throw corrupt();
    return value;
  }

  private materializeLine(seq: number): void {
    const fast = this.fast;
    if (fast === null || fast.lines.has(seq)) return;
    const previous = this.inMaterialization;
    this.inMaterialization = true;
    try {
      this.materializeLineUncached(seq);
    } finally {
      this.inMaterialization = previous;
    }
  }

  private materializeLineUncached(seq: number): void {
    const fast = this.fast;
    if (fast === null || fast.lines.has(seq)) return;
    const row = fast.rows[seq - 1];
    const digestMap = fast.rowDigests[seq - 1];
    if (row === undefined || digestMap === undefined || row.seq !== seq) throw corrupt();
    const parsed = this.readVerifiedPrefixRow(seq);
    const logical = decodeResponses(
      parsed.changes,
      this.candidateFor(parsed.changes, seq),
      this.path,
      this.responseArtifactsDirOption,
    );
    const values = new Map<string, unknown>();
    const stored: Change[] = [];
    for (const change of logical) {
      if (valueDigestOf(change.value) !== digestMap.get(change.id)) {
        throw new DigestDrift('published value digest mismatch');
      }
      values.set(change.id, change.value);
      stored.push({ id: change.id, value: clone(change.value) });
    }
    this.batches[seq - 1] = stored;
    fast.lines.set(seq, { values, changes: stored });
  }

  private recordValue(id: string): unknown {
    const view = this.recordsView;
    const live = view === null ? undefined : view.peek(id);
    if (live !== undefined) return live;
    const fast = this.fast;
    if (fast === null) return view !== null ? view.peek(id) : this.denseRecords.get(id);
    const seq = fast.latest.get(id);
    if (seq === undefined) return undefined;
    const value = this.materializeRecord(id, seq);
    if (value === undefined) return undefined;
    this.records.set(id, value);
    return value;
  }

  private *journalEntries(): Generator<[string, unknown], void, undefined> {
    const fast = this.fast;
    const view = this.recordsView;
    if (fast === null) {
      if (view !== null) yield* view.wrappedEntries();
      else yield* this.denseRecords.entries();
      return;
    }
    if (this.openWindow) {
      const parsed = new Map<number, JournalRow>();
      for (const id of fast.keyOrder) {
        if (this.fast === null) {
          yield [id, this.recordValue(id)];
          continue;
        }
        const live = view === null ? undefined : view.peek(id);
        if (live !== undefined) { yield [id, live]; continue; }
        const seq = fast.latest.get(id);
        if (seq === undefined) { yield [id, undefined]; continue; }
        let row = parsed.get(seq);
        if (row === undefined) {
          row = this.readVerifiedPrefixRow(seq);
          parsed.set(seq, row);
        }
        const change = row.changes.find(candidate => candidate.id === id);
        if (change === undefined) throw corrupt();
        if (id.startsWith(REQUEST_PREFIX) && isJsonObject(change.value) && 'requestBody' in change.value) {
          yield [id, this.afterDrift(() => this.recordValue(id))];
          continue;
        }
        yield [id, change.value];
      }
      return;
    }
    for (const id of fast.keyOrder) yield [id, this.recordValue(id)];
  }

  /** Read and SHA-256 verify ONE published-prefix line via the pinned reusable `readFd` (enforcing `snapshotLimitOffset`). */
  private readVerifiedPrefixRow(seq: number): JournalRow {
    const fast = this.fast;
    const row = fast?.rows[seq - 1];
    if (fast === null || row === undefined || row.seq !== seq) throw corrupt();
    let bytes: Buffer | null;
    if (this.initialBuffer !== null) {
      const end = row.offset + row.length;
      if (this.snapshotLimitOffset !== undefined && end > this.snapshotLimitOffset) throw corrupt();
      bytes = end <= this.initialBuffer.length ? this.initialBuffer.subarray(row.offset, end) : null;
    } else if (this.readFd !== null) {
      bytes = readRegionFromFd(this.readFd, row.offset, row.offset + row.length, this.snapshotLimitOffset);
    } else {
      throw corrupt();
    }
    if (bytes === null) throw corrupt();
    this.preadCount += 1;
    this.preadBytes += bytes.length;
    if (createHash('sha256').update(bytes).digest('hex') !== row.digest) throw corrupt();
    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    } catch {
      throw corrupt();
    }
    return decodeRow(text, seq);
  }

  private batchAt(seq: number): Change[] {
    const stored = this.batches[seq - 1];
    if (stored !== undefined) return stored;
    if (this.fast !== null && seq >= 1 && seq <= this.fast.frontierSeq) {
      this.materializeLine(seq);
      return this.batches[seq - 1]!;
    }
    throw corrupt();
  }

  private fallbackToDense(): void {
    if (this.fast === null) return;
    this.fast = null;
    this.warmIndexUsed = false;
    this.batches.length = 0;
    this.versionsById.clear();
    this.rowIndex.length = 0;
    this.secondaryIndex.clear();
    this.shallowRequestResults.clear();
    this.denseRecords.clear();
    if (this.recordsView !== null) {
      Map.prototype.clear.call(this.recordsView);
    }
    this.seq = 0;

    if (this.initialBuffer !== null) {
      const complete = this.snapshotLimitOffset ?? (this.initialBuffer.lastIndexOf(0x0a) + 1);
      this.replayRegionFromBuffer(this.initialBuffer, 0, complete);
    } else if (this.readFd !== null) {
      const st = fstatSync(this.readFd, { bigint: true });
      const complete = this.snapshotLimitOffset ?? findLastNewlineOffsetSync(this.readFd, Number(st.size));
      this.replayRegionSync(this.readFd, 0, complete);
    }
    this.derived.published = null;
    this.derived.forcePublish = !this.readOnly;
    this.derived.pendingBatches = this.seq;
    this.derived.pendingBytes = this.size;
  }

  private afterDrift<T>(read: () => T): T {
    try {
      return read();
    } catch (error) {
      if (!(error instanceof DigestDrift)) throw error;
      this.fallbackToDense();
      return read();
    }
  }

  // ==================== Derived Index Publication ====================

  private publishDerived(): void {
    if (this.faulted || this.handle === null || this.readOnly || this.derivedPublicationSuppressed) return;
    if (this.seq === 0) return;
    if (!this.derived.forcePublish && this.derived.pendingBatches === 0) return;
    this.derived.forcePublish = false;
    const publication = this.buildPublication();
    this.writeGenerationArtifact(publication);
    this.publishManifest(publication);
  }

  /** Compute the deterministic active-branch manifest summary (zero historical message/turn preads). */
  computeSummary(): ReturnType<typeof computeBranchSummary> {
    if (!this.records.has(SESSION_META_KEY)) return null;
    try {
      const timeline = checkedTimeline(this.records);
      const range = visible(timeline);
      const activeBranchId = range?.branchId ?? null;
      const activeBranchRecord = activeBranchId !== null
        ? (this.records.get(`${BRANCH_PREFIX}${activeBranchId}`) as Record<string, unknown> | undefined) ?? null
        : null;
      const rewinds: Record<string, unknown>[] = [];
      if (activeBranchId !== null) {
        for (const key of this.records.keys()) {
          if (!key.startsWith(REWIND_PREFIX)) continue;
          const rw = this.records.get(key);
          if (isJsonObject(rw) && rw.toBranchId === activeBranchId) {
            rewinds.push(rw);
          }
        }
      }
      const view = this.branchView(range?.seqs ?? null);
      return computeBranchSummary({
        branchRecords: view,
        activeBranchId,
        activeBranchRecord,
        rewindRecordsToActiveBranch: rewinds,
      });
    } catch {
      return null;
    }
  }

  private buildPublication(): Publication {
    const stat = observeSource(this.path, undefined, this.readFd ?? undefined).stat;
    const rows = this.rowIndex.slice(0, this.seq);
    const generationBytes = serializeRows(rows);
    const summary = this.computeSummary() ?? undefined;
    return {
      manifest: buildManifest({
        journalPath: this.path,
        sessionId: this.sessionIdOption,
        rows,
        generationBytes,
        stat,
        summary,
      }),
      generationBytes,
    };
  }

  private writeGenerationArtifact(publication: Publication): void {
    writeGenerationFile(
      indexDirectoryFor(this.path, this.indexDirOption),
      publication.manifest.index.generation,
      publication.generationBytes,
    );
  }

  private publishManifest(publication: Publication): void {
    const indexDir = indexDirectoryFor(this.path, this.indexDirOption);
    publishManifestFile(indexDir, publication.manifest);
    cleanupGenerations(indexDir, publication.manifest.index.generation, this.derived.previousGeneration);
    this.derived.previousGeneration = publication.manifest.index.generation;
    this.derived.published = {
      manifest: publication.manifest,
      frontierSeq: publication.manifest.frontier.seq,
      frontierOffset: publication.manifest.frontier.offset,
    };
    this.derived.pendingBytes = 0;
    this.derived.pendingBatches = 0;
  }
}
