/** Append-only JSONL journal: cold replay, tail repair, fsynced batches, and physical snapshots. */
import { closeSync, fsyncSync, ftruncateSync, mkdirSync, openSync, readFileSync, writeSync } from 'node:fs';
import { dirname } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

export const MAX_RECORD_BYTES = 1024 * 1024;

const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

export type Change = { id: string; value: unknown };

type JournalRow = { version: number; seq: number; changes: Change[] };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function storageFailure(): ServiceError {
  return new ServiceError('storage-failed', 503);
}

function isErrno(error: unknown, code: string): boolean {
  return (error as NodeJS.ErrnoException).code === code;
}

function validChange(change: unknown): change is Change {
  if (!isJsonObject(change) || !('value' in change)) return false;
  if (typeof change.id !== 'string' || change.id === '.' || change.id === '..') return false;
  return VALID_ID.test(change.id);
}

/** Parse one replayed line; any deviation from the batch shape is corruption. */
function decodeRow(line: string, expectedSeq: number): JournalRow {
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

/** Append-only session log: replayed on open, fsynced on every append.

    Single process, single writer. `records` is the state rebuilt from the log
    at open time and kept current by every committed append, so readers see
    one record per id with its latest committed value. A private serialized-line
    index retains physical versions for bounded snapshots. Once a write or fsync
    fails the journal is faulted: every later append is rejected with
    `storage-failed`, never retried or continued. */
export class Journal {
  readonly path: string;
  seq = 0;
  readonly records = new Map<string, unknown>();
  private readonly batches: string[] = [];
  private handle: number | null = null;
  private faulted = false;

  constructor(path: string) {
    this.path = path;
    mkdirSync(dirname(path), { recursive: true });
    this.load();
  }

  /** Replay complete lines, then repair or drop one unterminated tail. */
  private load(): void {
    let data: Buffer;
    try {
      data = readFileSync(this.path);
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) throw storageFailure();
      data = Buffer.alloc(0);
    }
    const complete = data.lastIndexOf(0x0a) + 1;
    this.replay(data.subarray(0, complete));
    const handle = this.openWriter();
    if (complete !== data.length) this.repairTail(data.subarray(complete), complete, handle);
  }

  /** Rebuild records from complete lines; seq must be contiguous from 1. */
  private replay(data: Buffer): void {
    if (data.length === 0) return;
    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(data);
    } catch {
      throw corrupt();
    }
    for (const line of text.slice(0, -1).split('\n')) {
      const parsed = decodeRow(line, this.seq + 1);
      for (const change of parsed.changes) this.records.set(change.id, change.value);
      this.batches.push(line);
      this.seq += 1;
    }
  }

  /** Tail repair: rewrite the file without the torn last line. */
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
  }

  /** Keep one content-complete tail batch; drop a torn one.

      A tail is content-complete when it parses as the next well-formed
      batch (JSON.parse plus the version/seq/changes shape checks): the write
      finished and only the newline is missing, so the terminator is
      persisted and the batch is kept. Anything else is a torn write and is
      truncated. */
  private repairTail(tail: Buffer, size: number, handle: number): void {
    try {
      decodeRow(new TextDecoder('utf-8', { fatal: true }).decode(tail), this.seq + 1);
    } catch {
      this.truncateTail(size);
      return;
    }
    try {
      this.writeAll(handle, Buffer.from('\n', 'utf8'));
      fsyncSync(handle);
    } catch {
      throw storageFailure();
    }
    this.replay(Buffer.concat([tail, Buffer.from('\n', 'utf8')]));
  }

  /** Open the append handle after the complete prefix replays cleanly. */
  private openWriter(): number {
    try {
      this.handle = openSync(this.path, 'a');
    } catch {
      throw storageFailure();
    }
    return this.handle;
  }

  /** Write the whole buffer to the append handle. */
  private writeAll(handle: number, buffer: Buffer): void {
    let offset = 0;
    while (offset < buffer.length) offset += writeSync(handle, buffer, offset);
  }

  /** Rebuild an isolated view from selected physical commit versions. */
  snapshot(options: { seqs?: ReadonlySet<number>; untilSeq?: number } = {}): Map<string, unknown> {
    const snapshot = new Map<string, unknown>();
    const untilSeq = options.untilSeq ?? this.seq;
    for (let seq = 1; seq <= this.seq && seq <= untilSeq; seq += 1) {
      if (options.seqs !== undefined && !options.seqs.has(seq)) continue;
      const row = JSON.parse(this.batches[seq - 1]) as JournalRow;
      for (const change of row.changes) snapshot.set(change.id, change.value);
    }
    return snapshot;
  }

  /** Validate one batch and append it as a single fsynced JSONL line. */
  append(changes: readonly Change[]): number {
    if (this.handle === null) throw new ServiceError('session-closed', 503);
    if (this.faulted) throw storageFailure();
    if (!Array.isArray(changes) || changes.length === 0) throw new ServiceError('invalid-change');
    const ids = new Set<string>();
    for (const change of changes) {
      if (!validChange(change)) throw new ServiceError('invalid-change');
      if (ids.has(change.id)) throw new ServiceError('invalid-change');
      ids.add(change.id);
    }
    let text: string;
    try {
      text = `${JSON.stringify({ version: 1, seq: this.seq + 1, changes }, (_key, value) => {
        if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('non-finite number');
        return value;
      })}\n`;
    } catch {
      throw new ServiceError('invalid-json');
    }
    if (Buffer.byteLength(text, 'utf8') > MAX_RECORD_BYTES) throw new ServiceError('record-too-large', 413);
    const line = text.slice(0, -1);
    try {
      this.writeAll(this.handle, Buffer.from(text, 'utf8'));
      fsyncSync(this.handle);
    } catch {
      this.faulted = true;
      throw storageFailure();
    }
    for (const change of changes) this.records.set(change.id, change.value);
    this.batches.push(line);
    this.seq += 1;
    return this.seq;
  }

  /** Close the append handle; later appends are rejected. */
  close(): void {
    const handle = this.handle;
    this.handle = null;
    if (handle === null) return;
    try {
      closeSync(handle);
    } catch {
      throw storageFailure();
    }
  }
}
