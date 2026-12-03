/** Low-level JSONL row validation, reference closure helpers, positioned/chunked fd I/O, and lazy hydrate record map for `Journal`. */
import { closeSync, openSync, readSync } from 'node:fs';
import type { FileHandle } from 'node:fs/promises';
import { ServiceError } from '../errors/serviceError.js';
import type { Change } from '../records/change.js';
import { messageKey, parseMessageKey, parseTurnKey } from '../records/conversation.js';
import { clone, isJsonObject } from '../util/json.js';
import type { IndexRow } from './journalIndex.js';

export type { Change };

export const MAX_RECORD_BYTES = 1024 * 1024;
export const STREAM_CHUNK_BYTES = 64 * 1024;

const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]*$/;

export type JournalRow = { version: number; seq: number; changes: Change[] };

export type StoredVersion = { commitSeq: number; value: unknown };

/** Sentinel: a materialized prefix value contradicts the value digest published
    for it — the running codec derives a different logical value from the same
    committed bytes than the codec that published the cut. The whole candidate
    is discarded and the dense replay re-derives every value, which is exactly
    what a dense open of the same journal would have served. */
export class DigestDrift extends Error {}

/** One materialized published-prefix line: the records-layer logical values
    (the objects `records` serves) and the batch-layer stored changes (the
    cloned values `batches`/versions serve), the same two layers dense replay
    keeps. */
export type MaterializedLine = { values: Map<string, unknown>; changes: Change[] };

/** Verified state of one accepted publication, kept as the on-demand decoding
    structure for the published prefix: the offset rows are the residency
    ("偏移表"); values materialize per line with digest verification and are
    cached after they reconcile. */
export type FastPrefix = {
  readonly frontierSeq: number;
  readonly frontierOffset: number;
  /** Generation rows 1..frontierSeq; rows past the verified cut were dropped. */
  readonly rows: readonly IndexRow[];
  /** Quick per-row digest lookup (`row.seq` -> `Map<id, digest>`). */
  readonly rowDigests: readonly ReadonlyMap<string, string>[];
  /** Whole keyspace in first-seen (seq, change) order — prefix first, live ids appended. */
  readonly keyOrder: string[];
  readonly keyset: Set<string>;
  /** id → ascending prefix commit seqs; values resolve through `lines`. */
  readonly versionSeqs: Map<string, readonly number[]>;
  /** id → its latest prefix commit seq. */
  readonly latest: Map<string, number>;
  /** seq → materialized line, populated on demand. */
  readonly lines: Map<number, MaterializedLine>;
  /** `id@seq` → the records-layer logical value of one change, populated by
      the sparse per-record materialization of the candidate and lookup paths. */
  readonly recordValues: Map<string, unknown>;
};

export function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function storageFailure(): ServiceError {
  return new ServiceError('storage-failed', 503);
}

/** JSON copy of one returned value. Primitives share no mutable state. */
export function isolate(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  return clone(value);
}

export function isErrno(error: unknown, code: string): boolean {
  return (error as NodeJS.ErrnoException).code === code;
}

export function validChange(change: unknown): change is Change {
  if (!isJsonObject(change) || !('value' in change)) return false;
  if (typeof change.id !== 'string' || change.id === '.' || change.id === '..') return false;
  return VALID_ID.test(change.id);
}

/** Parse one replayed line; any deviation from the batch shape is corruption. */
export function decodeRow(line: string, expectedSeq: number): JournalRow {
  let row: unknown;
  try {
    row = JSON.parse(line);
  } catch {
    throw corrupt();
  }
  if (!isJsonObject(row)) throw corrupt();
  if (!Number.isInteger(row.version) || row.version !== 1) throw corrupt();
  if (!Number.isInteger(row.seq) || row.seq !== expectedSeq) throw corrupt();
  if (!Array.isArray(row.changes)) throw corrupt();
  for (const change of row.changes) {
    if (!isJsonObject(change) || typeof change.id !== 'string' || !('value' in change)) throw corrupt();
  }
  return row as JournalRow;
}

function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

/** The record ids a batch's codec validation may look up.

    Mirror of the lookups in decodeResponses/encodeResponses: request results,
    their frozen-message originals, and attempt/message/turn responseRefs.
    Collecting more is harmless — the codec only reads these ids — while a
    missing one would fake a corruption dense replay would not report. */
export function collectCodecRefs(
  changes: readonly Change[],
  readExternalRequestBody?: (descriptor: unknown) => Record<string, unknown>,
): Set<string> {
  const ids = new Set<string>();
  for (const { id, value } of changes) {
    if (!isJsonObject(value)) continue;
    if (id.startsWith('request:')) {
      let messages: unknown = value.messages;
      if (!Array.isArray(messages) && 'requestBody' in value && readExternalRequestBody !== undefined) {
        messages = readExternalRequestBody(value.requestBody).messages;
      }
      if (!Array.isArray(messages)) continue;
      const owner = isJsonObject(value.owner) && nonempty(value.owner.conversationId) ? value.owner.conversationId : null;
      for (const message of messages) {
        if (!isJsonObject(message) || !nonempty(message.responseRef)) continue;
        if (owner !== null && typeof message.index === 'number') {
          ids.add(messageKey(owner, message.index));
        }
        ids.add(`request:${message.responseRef}`);
      }
    } else if (id.startsWith('attempt:') && 'responseRef' in value) {
      const rest = id.slice('attempt:'.length);
      const colon = rest.lastIndexOf(':');
      ids.add(`request:${colon < 0 ? rest : rest.slice(0, colon)}`);
    } else if (parseMessageKey(id) !== null && 'responseRef' in value) {
      if (nonempty(value.responseRef)) ids.add(`request:${value.responseRef}`);
    } else if (parseTurnKey(id) !== null && Object.hasOwn(value, 'responseRef')) {
      if (nonempty(value.responseRef)) ids.add(`request:${value.responseRef}`);
    }
  }
  return ids;
}

/** The Journal surface LazyRecords resolves through. */
export type JournalInternals = {
  readonly fast: FastPrefix | null;
  recordValue(id: string): unknown;
  journalEntries(): IterableIterator<[string, unknown]>;
  afterDrift<T>(read: () => T): T;
};

/** The record map of a hydrate-path journal: keys and membership are pure structure
    and never materialize; `get` materializes one id on demand; iteration is lazy. */
export class LazyRecords extends Map<string, unknown> {
  constructor(private readonly owner: JournalInternals) {
    super();
  }

  private orderedKeys(): Iterable<string> {
    const fast = this.owner.fast;
    return fast === null ? super.keys() : fast.keyOrder;
  }

  /** The stored value of one id without resolving anything. */
  peek(id: string): unknown {
    return super.get(id);
  }

  /** The backing entries verbatim — the post-fallback dense shape. */
  *wrappedEntries(): Generator<[string, unknown], void, undefined> {
    yield* super.entries();
  }

  override has(id: string): boolean {
    return super.has(id) || (this.owner.fast?.keyset.has(id) ?? false);
  }

  override get(id: string): unknown {
    if (super.has(id)) return super.get(id);
    if (this.owner.fast === null) return undefined;
    return this.owner.afterDrift(() => this.owner.recordValue(id));
  }

  override set(id: string, value: unknown): this {
    const fast = this.owner.fast;
    if (fast !== null && !super.has(id) && !fast.keyset.has(id)) {
      fast.keyset.add(id);
      fast.keyOrder.push(id);
    }
    return super.set(id, value);
  }

  override get size(): number {
    const fast = this.owner.fast;
    return fast === null ? super.size : fast.keyset.size;
  }

  override keys(): MapIterator<string> {
    const keys = this.orderedKeys();
    return (function* () { yield* keys; })() as unknown as MapIterator<string>;
  }

  override values(): MapIterator<unknown> {
    const owner = this.owner;
    return (function* () {
      for (const [, value] of owner.journalEntries()) yield value;
    })() as unknown as MapIterator<unknown>;
  }

  override entries(): MapIterator<[string, unknown]> {
    const owner = this.owner;
    return (function* () {
      yield* owner.journalEntries();
    })() as unknown as MapIterator<[string, unknown]>;
  }

  override [Symbol.iterator](): MapIterator<[string, unknown]> {
    return this.entries();
  }

  override forEach(callback: (value: unknown, key: string, map: Map<string, unknown>) => void, thisArg?: unknown): void {
    for (const [key, value] of this.owner.journalEntries()) callback.call(thisArg, value, key, this);
  }
}

/** Positioned read of one byte range from an open read-only fd, enforcing optional `limitOffset`. */
export function readRegionFromFd(
  fd: number,
  start: number,
  end: number,
  limitOffset?: number,
): Buffer | null {
  if (start < 0 || end < start) return null;
  if (limitOffset !== undefined && end > limitOffset) return null;
  const length = end - start;
  if (length === 0) return Buffer.alloc(0);
  const region = Buffer.alloc(length);
  try {
    let read = 0;
    while (read < length) {
      const bytes = readSync(fd, region, read, length - read, start + read);
      if (bytes === 0) break;
      read += bytes;
    }
    return read === length ? region : null;
  } catch {
    return null;
  }
}

/** Positioned read of one byte range of the journal (opening a short-lived fd when none is pinned). */
export function readRegion(path: string, start: number, end: number): Buffer | null {
  const length = end - start;
  if (length <= 0) return Buffer.alloc(0);
  let fd: number;
  try {
    fd = openSync(path, 'r');
  } catch {
    return null;
  }
  try {
    return readRegionFromFd(fd, start, end);
  } finally {
    closeSync(fd);
  }
}

/** Scan backward in bounded chunks from `fileSize` to locate the byte offset immediately after the last `\n` (`0` if none). */
export function findLastNewlineOffsetSync(fd: number, fileSize: number): number {
  if (fileSize <= 0) return 0;
  let pos = fileSize;
  const chunkSize = Math.min(STREAM_CHUNK_BYTES, fileSize);
  const buf = Buffer.alloc(chunkSize);
  while (pos > 0) {
    const start = Math.max(0, pos - chunkSize);
    const len = pos - start;
    let read = 0;
    while (read < len) {
      const n = readSync(fd, buf, read, len - read, start + read);
      if (n === 0) break;
      read += n;
    }
    const idx = buf.subarray(0, read).lastIndexOf(0x0a);
    if (idx >= 0) return start + idx + 1;
    pos = start;
  }
  return 0;
}

/** Async version of `findLastNewlineOffsetSync` using `FileHandle.read`. */
export async function findLastNewlineOffsetAsync(handle: FileHandle, fileSize: number): Promise<number> {
  if (fileSize <= 0) return 0;
  let pos = fileSize;
  const chunkSize = Math.min(STREAM_CHUNK_BYTES, fileSize);
  const buf = Buffer.alloc(chunkSize);
  while (pos > 0) {
    const start = Math.max(0, pos - chunkSize);
    const len = pos - start;
    let read = 0;
    while (read < len) {
      const { bytesRead } = await handle.read(buf, read, len - read, start + read);
      if (bytesRead === 0) break;
      read += bytesRead;
    }
    const idx = buf.subarray(0, read).lastIndexOf(0x0a);
    if (idx >= 0) return start + idx + 1;
    pos = start;
  }
  return 0;
}

/** Stream complete `\n`-terminated lines in `[startOffset .. endOffset)` synchronously via bounded chunks.
 *  Return `false` from `onLine` to stop early (e.g. after `fallbackToDense` already replayed `[0..complete]`). */
export function streamLinesSyncFromFd(
  fd: number,
  startOffset: number,
  endOffset: number,
  onLine: (lineText: string, lineOffset: number, rawLineWithLf: Buffer) => boolean | void,
): void {
  if (endOffset <= startOffset) return;
  const decoder = new TextDecoder('utf-8', { fatal: true });
  const chunk = Buffer.alloc(Math.min(STREAM_CHUNK_BYTES, endOffset - startOffset));
  let filePos = startOffset;
  let carry = Buffer.alloc(0);
  let carryStart = startOffset;

  while (filePos < endOffset) {
    const want = Math.min(chunk.length, endOffset - filePos);
    let read = 0;
    while (read < want) {
      const n = readSync(fd, chunk, read, want - read, filePos + read);
      if (n === 0) break;
      read += n;
    }
    if (read === 0) throw corrupt();
    const slice = chunk.subarray(0, read);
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
      carryStart = filePos + read;
    }
    filePos += read;
  }
  if (carry.length > 0) throw corrupt();
}

/** Stream complete `\n`-terminated lines in `[startOffset .. endOffset)` asynchronously via bounded `FileHandle.read` chunks.
 *  Return `false` from `onLine` to stop early. */
export async function streamLinesAsyncFromHandle(
  handle: FileHandle,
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
    let read = 0;
    while (read < want) {
      const { bytesRead } = await handle.read(chunk, read, want - read, filePos + read);
      if (bytesRead === 0) break;
      read += bytesRead;
    }
    if (read === 0) throw corrupt();
    const slice = chunk.subarray(0, read);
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
      carryStart = filePos + read;
    }
    filePos += read;
  }
  if (carry.length > 0) throw corrupt();
}
