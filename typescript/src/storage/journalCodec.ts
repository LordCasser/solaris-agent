/** Low-level JSONL row validation, reference closure helpers, positioned region I/O, and lazy hydrate record map for `Journal`. */
import { closeSync, openSync, readSync } from 'node:fs';
import { ServiceError } from '../errors/serviceError.js';
import type { Change } from '../records/change.js';
import { messageKey, parseMessageKey, parseTurnKey } from '../records/conversation.js';
import { clone, isJsonObject } from '../util/json.js';
import type { IndexRow } from './journalIndex.js';

export type { Change };

export const MAX_RECORD_BYTES = 1024 * 1024;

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
  /** Whole keyspace in first-seen (seq, change) order — prefix first, live ids appended. */
  readonly keyOrder: string[];
  readonly keyset: Set<string>;
  /** id → ascending prefix commit seqs; values resolve through `lines`. */
  readonly versionSeqs: Map<string, readonly number[]>;
  /** id → its latest prefix commit seq. */
  readonly latest: Map<string, number>;
  /** Timeline-family ids: the codec's workflow-cache check walks the candidate
      with `checkedTimeline`, so a candidate must carry the complete set. */
  readonly timelineIds: readonly string[];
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

/** Highest integer seq `snapshot` would walk for this bound. `seq <= untilSeq` on the journal's own 1..committed sequence. */
export function coveredPrefix(untilSeq: number, committed: number): number {
  if (committed < 1 || !(untilSeq >= 1)) return 0;
  if (untilSeq >= committed) return committed;
  return Math.floor(untilSeq);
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

    Mirror of the lookups in decodeResponses/encodeResponses: request results
    and their frozen-message originals, attempt/message/turn responseRefs, and
    the workflow cache's input/session/request members. Collecting more is
    harmless — the codec only reads these ids — while a missing one would fake
    a corruption dense replay would not report. */
export function collectCodecRefs(changes: readonly Change[]): { ids: Set<string>; timeline: boolean } {
  const ids = new Set<string>();
  const timeline = false;
  for (const { id, value } of changes) {
    if (!isJsonObject(value)) continue;
    if (id.startsWith('request:')) {
      if (!Array.isArray(value.messages)) continue;
      const owner = isJsonObject(value.owner) && nonempty(value.owner.conversationId) ? value.owner.conversationId : null;
      for (const message of value.messages) {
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
  return { ids, timeline };
}

/** The Journal surface LazyRecords resolves through. Journal keeps these
    members private; the view receives one module-private owner object built
    inside the class, so the exported class surface never changes. */
export type JournalInternals = {
  /** The hydrate-path state; null once a fallback discarded the candidate. */
  readonly fast: FastPrefix | null;
  /** The value one record id resolves to right now (materializing on demand
      in steady state, the parsed physical value during the restore window). */
  recordValue(id: string): unknown;
  /** Whole-map iteration: physical values during the restore window, the
      materializing `get` semantics in steady state. */
  journalEntries(): IterableIterator<[string, unknown]>;
  afterDrift<T>(read: () => T): T;
};

/** The record map of a hydrate-path journal: the live and materialized values
    sit in the backing Map, the rest of the published keyspace resolves through
    the owner. Keys and membership are pure structure and never materialize;
    `get` materializes one id's logical value on demand; whole-map iteration
    follows the owner's window semantics (restore window: parsed physical
    values, no codec, no closed bodies; steady state: `get` per id). */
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
    const values = [...this.owner.journalEntries()].map(([, value]) => value);
    return (function* () { yield* values; })() as unknown as MapIterator<unknown>;
  }

  override entries(): MapIterator<[string, unknown]> {
    const entries = [...this.owner.journalEntries()];
    return (function* () { yield* entries; })() as unknown as MapIterator<[string, unknown]>;
  }

  override [Symbol.iterator](): MapIterator<[string, unknown]> {
    return this.entries();
  }

  override forEach(callback: (value: unknown, key: string, map: Map<string, unknown>) => void, thisArg?: unknown): void {
    for (const [key, value] of this.owner.journalEntries()) callback.call(thisArg, value, key, this);
  }
}

/** Positioned read of one byte range of the journal. */
export function readRegion(path: string, start: number, end: number): Buffer | null {
  const length = end - start;
  if (length <= 0) return Buffer.alloc(0);
  const region = Buffer.alloc(length);
  let fd: number;
  try {
    fd = openSync(path, 'r');
  } catch {
    return null;
  }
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
  } finally {
    closeSync(fd);
  }
}
