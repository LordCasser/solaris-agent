/** Append-only JSONL journal: cold replay, tail repair, fsynced batches, and physical snapshots. */
import { closeSync, fsyncSync, ftruncateSync, mkdirSync, openSync, readFileSync, writeSync } from 'node:fs';
import { dirname } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject } from '../util/json.js';
import { decodeResponses, encodeResponses } from './newresponse.js';

export const MAX_RECORD_BYTES = 1024 * 1024;

const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]*$/;

export type Change = { id: string; value: unknown };

type JournalRow = { version: number; seq: number; changes: Change[] };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function storageFailure(): ServiceError {
  return new ServiceError('storage-failed', 503);
}

/** JSON copy of one returned value. Primitives share no mutable state. */
function isolate(value: unknown): unknown {
  if (value === null || typeof value !== 'object') return value;
  return clone(value);
}

/** Highest integer seq `snapshot` would walk for this bound. `seq <= untilSeq` on the journal's own 1..committed sequence. */
function coveredPrefix(untilSeq: number, committed: number): number {
  if (committed < 1 || !(untilSeq >= 1)) return 0;
  if (untilSeq >= committed) return committed;
  return Math.floor(untilSeq);
}

function isErrno(error: unknown, code: string): boolean {
  return (error as NodeJS.ErrnoException).code === code;
}

function validChange(change: unknown): change is Change {
  if (!isJsonObject(change) || !('value' in change)) return false;
  if (typeof change.id !== 'string' || change.id === '.' || change.id === '..') return false;
  return VALID_ID.test(change.id);
}

/** Unpaired surrogates have no UTF-8 form. `JSON.stringify` would still escape them as `\uDXXX`. */
function unpairedSurrogate(text: string): boolean {
  for (let index = 0; index < text.length; index += 1) {
    const unit = text.charCodeAt(index);
    if (unit < 0xD800 || unit > 0xDFFF) continue;
    const next = text.charCodeAt(index + 1);
    if (unit <= 0xDBFF && next >= 0xDC00 && next <= 0xDFFF) {
      index += 1;
      continue;
    }
    return true;
  }
  return false;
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

type StoredVersion = { commitSeq: number; value: unknown };

/** Append-only session log: replayed on open, fsynced on every append.

    Single process, single writer. `records` is the state rebuilt from the log
    at open time and kept current by every committed append, so readers see
    one record per id with its latest committed value. A committed batch never
    changes, so it is parsed once into `batches` and `versionsById` (the index
    points at the same parsed values; the JSON text is not kept). `snapshot`
    and `versions` clone from that index instead of reparsing.
    `sharedSnapshot` is an internal unfiltered prefix: its map is new, but its
    values alias the published batch objects. `firstCommitSeq` returns only the
    earliest commit seq and does not clone. Once a write or fsync fails the
    journal is faulted: every later append is rejected with `storage-failed`,
    never retried or continued. */
export class Journal {
  readonly path: string;
  seq = 0;
  readonly records = new Map<string, unknown>();
  /** Logical changes per committed seq, immutable after `remember`. */
  private readonly batches: Change[][] = [];
  /** Retained unfiltered prefix for a later, larger `sharedSnapshot`. Not returned. */
  private sharedBase: { untilSeq: number; entries: Map<string, unknown> } | null = null;
  /** Versions of one id in ascending commit order. Values alias `batches`. */
  private readonly versionsById = new Map<string, StoredVersion[]>();
  /** Test observation of which ids, slots, batches and clones a read touched. Production leaves this unset. */
  private traced: { births: string[]; versions: string[]; ids: number; slots: number; batches: number; clones: number } | null = null;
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
    try {
      if (complete !== data.length) this.repairTail(data.subarray(complete), complete, handle);
    } catch (error) {
      this.handle = null;
      try { closeSync(handle); } catch { /* Preserve the original recovery error. */ }
      throw error;
    }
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
      this.publish(this.hydrate(decodeRow(line, this.seq + 1)));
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
      persisted and the batch is kept. An invalid outer batch is truncated;
      a complete batch with a damaged mandatory response body is rejected. */
  private repairTail(tail: Buffer, size: number, handle: number): void {
    let parsed: JournalRow;
    try {
      parsed = decodeRow(new TextDecoder('utf-8', { fatal: true }).decode(tail), this.seq + 1);
    } catch {
      this.truncateTail(size);
      return;
    }
    const logical = this.hydrate(parsed);
    try {
      this.writeAll(handle, Buffer.from('\n', 'utf8'));
      fsyncSync(handle);
    } catch {
      throw storageFailure();
    }
    this.publish(logical);
  }

  /** Resolve mandatory bodies for the whole batch before publishing any member. */
  private hydrate(row: JournalRow): JournalRow {
    return { ...row, changes: decodeResponses(row.changes, this.records, this.path, options => this.snapshot(options)) };
  }

  private publish(row: JournalRow): void {
    // Same canonical JSON the old string index stored, parsed once.
    const canonical = JSON.parse(JSON.stringify(row)) as JournalRow;
    for (const change of row.changes) this.records.set(change.id, change.value);
    this.remember(canonical.changes);
  }

  /** Publish one already-canonical batch. Call only after the bytes are durable. */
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
    }
    this.batches.push(stored);
    this.seq = seq;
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

  /** Rebuild an isolated view from selected physical commit versions.

      Walks the parsed batches (no JSON.parse). First-seen key order among the
      selected commits matches a full replay. Returned values are clones. */
  snapshot(options: { seqs?: ReadonlySet<number>; untilSeq?: number } = {}): Map<string, unknown> {
    const snapshot = new Map<string, unknown>();
    const untilSeq = options.untilSeq ?? this.seq;
    const traced = this.traced;
    for (let seq = 1; seq <= this.seq && seq <= untilSeq; seq += 1) {
      if (traced !== null) traced.batches += 1;
      if (options.seqs !== undefined && !options.seqs.has(seq)) continue;
      for (const change of this.batches[seq - 1]) snapshot.set(change.id, change.value);
    }
    for (const [id, value] of snapshot) {
      if (traced !== null) traced.clones += 1;
      snapshot.set(id, isolate(value));
    }
    return snapshot;
  }

  /** Caller-owned prefix of every committed batch through `untilSeq`. Not a package export.

      No `seqs` filter: a selected set is not a prefix of the retained base, so
      those reads stay on `snapshot`. A bound at or above the base applies only
      the batches after it; a shorter bound is replayed on its own and does not
      shrink the base. Values are the objects `remember` stored. Nothing writes
      them after that — `records` keeps a different object — so sharing them
      does not alias the live map. The returned Map is still new: mutating it
      does not change the base, a previously returned map, or `batches`. The
      base belongs to this instance. It is dropped when `seq` falls below it,
      which a new journal after tail repair never inherits. */
  sharedSnapshot(options: { untilSeq?: number } = {}): Map<string, unknown> {
    const untilSeq = options.untilSeq ?? this.seq;
    const target = coveredPrefix(untilSeq, this.seq);
    const traced = this.traced;
    let base = this.sharedBase;
    if (base !== null && base.untilSeq > this.seq) {
      base = null;
      this.sharedBase = null;
    }
    if (base !== null && base.untilSeq <= target) {
      for (let seq = base.untilSeq + 1; seq <= target; seq += 1) {
        if (traced !== null) traced.batches += 1;
        for (const change of this.batches[seq - 1]) base.entries.set(change.id, change.value);
      }
      base.untilSeq = target;
      return new Map(base.entries);
    }
    const rebuilt = new Map<string, unknown>();
    for (let seq = 1; seq <= target; seq += 1) {
      if (traced !== null) traced.batches += 1;
      for (const change of this.batches[seq - 1]) rebuilt.set(change.id, change.value);
    }
    if (base === null || target > base.untilSeq) {
      this.sharedBase = { untilSeq: target, entries: rebuilt };
      return new Map(rebuilt);
    }
    return rebuilt;
  }

  /** Read isolated versions of one record through a fixed physical commit.

      Cost follows this id's version count, not the batch count. The array and
      each value are new; the index itself is not shared. */
  versions(identifier: string, options: { untilSeq?: number } = {}): readonly { commitSeq: number; value: unknown }[] {
    const traced = this.traced;
    if (traced !== null) {
      traced.versions.push(identifier);
      traced.ids += 1;
    }
    const stored = this.versionsById.get(identifier);
    if (stored === undefined) return [];
    const untilSeq = options.untilSeq ?? this.seq;
    const versions: { commitSeq: number; value: unknown }[] = [];
    for (const version of stored) {
      if (traced !== null) traced.slots += 1;
      // `<=` so NaN and other non-ordered bounds exclude every seq, as a scan would.
      if (!(version.commitSeq <= untilSeq)) break;
      if (traced !== null) traced.clones += 1;
      versions.push({ commitSeq: version.commitSeq, value: isolate(version.value) });
    }
    return versions;
  }

  /** First committed seq of one id at or before `untilSeq`, without its value.

      One lookup of the earliest indexed version. Unknown ids, and births after
      the bound, return undefined — a non-ordered bound such as NaN excludes
      every seq, matching `versions`. This knows nothing about inputs, rounds
      or checkpoints. It is not a value read and is not exported from the
      package root; callers that need the value use `versions`. */
  firstCommitSeq(identifier: string, options: { untilSeq?: number } = {}): number | undefined {
    const traced = this.traced;
    if (traced !== null) {
      traced.births.push(identifier);
      traced.ids += 1;
    }
    const first = this.versionsById.get(identifier)?.[0];
    if (first === undefined) return undefined;
    if (traced !== null) traced.slots += 1;
    const untilSeq = options.untilSeq ?? this.seq;
    if (!(first.commitSeq <= untilSeq)) return undefined;
    return first.commitSeq;
  }

  /** Record ids and read counts until `stopTrace`. Test observation only.

      Left unset, reads allocate no trace and do not count. Not a storage
      contract and not a package export. */
  traceReads(): void {
    this.traced = { births: [], versions: [], ids: 0, slots: 0, batches: 0, clones: 0 };
  }

  /** Copy and clear the trace started by `traceReads`. An idle trace is empty. */
  takeTracedReads(): { births: readonly string[]; versions: readonly string[]; ids: number; slots: number; batches: number; clones: number } {
    const traced = this.traced;
    if (traced === null) return { births: [], versions: [], ids: 0, slots: 0, batches: 0, clones: 0 };
    const snapshot = {
      births: [...traced.births], versions: [...traced.versions],
      ids: traced.ids, slots: traced.slots, batches: traced.batches, clones: traced.clones,
    };
    traced.births.length = 0;
    traced.versions.length = 0;
    traced.ids = 0;
    traced.slots = 0;
    traced.batches = 0;
    traced.clones = 0;
    return snapshot;
  }

  /** Drop the id trace so later reads allocate nothing. */
  stopTrace(): void {
    this.traced = null;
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
    let logical: string;
    try {
      logical = JSON.stringify({ version: 1, seq: this.seq + 1, changes }, (key, value) => {
        if (typeof value === 'number' && !Number.isFinite(value)) throw new TypeError('non-finite number');
        if (unpairedSurrogate(key) || (typeof value === 'string' && unpairedSurrogate(value))) {
          throw new TypeError('unpaired surrogate');
        }
        return value;
      });
    } catch {
      throw new ServiceError('invalid-json');
    }
    const row = JSON.parse(logical) as JournalRow;
    const physical = { ...row, changes: encodeResponses(row.changes, this.records, this.path, options => this.snapshot(options)) };
    const text = `${JSON.stringify(physical)}\n`;
    if (Buffer.byteLength(text, 'utf8') > MAX_RECORD_BYTES) throw new ServiceError('record-too-large', 413);
    try {
      this.writeAll(this.handle, Buffer.from(text, 'utf8'));
      fsyncSync(this.handle);
    } catch {
      this.faulted = true;
      throw storageFailure();
    }
    for (const change of changes) this.records.set(change.id, change.value);
    this.remember(row.changes);
    return this.seq;
  }

  /** Whether the append handle has been closed; reads never reopen it. */
  get closed(): boolean {
    return this.handle === null;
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
