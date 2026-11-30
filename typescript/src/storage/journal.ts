/** Append-only JSONL journal: cold replay, tail repair, fsynced batches, physical snapshots,
    the derived publication (offset rows + manifest), and the slice 4 hydrate path: with a
    verified manifest, open materializes the published prefix on demand — per line,
    digest-verified, decoded through the existing codec against a sparse reference
    candidate — and replays only the unpublished tail through the dense decode. Any
    mismatch or damage discards the whole candidate and replays dense; no partial
    authority is ever served. */
import { closeSync, fsyncSync, fstatSync, ftruncateSync, mkdirSync, openSync, readFileSync, readSync, writeSync } from 'node:fs';
import { createHash } from 'node:crypto';
import { dirname, join } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, persistableReplacer } from '../util/json.js';
import { messageKey, parseMessageKey, parseTurnKey, SESSION_META_KEY } from '../records/conversation.js';
import { CURRENT_KEY, BRANCH_PREFIX, NODE_PREFIX, POINT_PREFIX } from '../records/timeline.js';
import { decodeResponses, encodeResponses } from './newresponse.js';
import {
  buildManifest, classifySource, cleanupGenerations, indexDirectoryFor, observeSource,
  publishManifestFile, serializeRows, valueDigestOf, writeGenerationFile,
  PUBLISH_PENDING_BYTES, PUBLISH_PENDING_BATCHES,
} from './journalIndex.js';
import type { IndexRow, JournalManifest, SourceObservation, SourceVerdict } from './journalIndex.js';

export const MAX_RECORD_BYTES = 1024 * 1024;

const VALID_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]*$/;

export type Change = { id: string; value: unknown };

type JournalRow = { version: number; seq: number; changes: Change[] };

type Publication = { manifest: JournalManifest; generationBytes: Buffer };

/** A publication that failed is recorded by the pending counters alone: they
    keep their values, so the next threshold crossing or close retries once. */
type DerivedState = {
  /** The loaded sidecar's verified frontier, or null without a trusted one. */
  published: { manifest: JournalManifest; frontierSeq: number; frontierOffset: number } | null;
  /** Rows recorded by this writer (appends and a kept repaired tail). */
  readonly pendingRows: IndexRow[];
  /** Unpublished bytes and batches counted from the loaded frontier. */
  pendingBytes: number;
  pendingBatches: number;
  /** 片 5 钩子：timeline.fork 在 rewind 批次提交前置位，该批无视阈值发布。 */
  forcePublish: boolean;
};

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

/** Sentinel: a materialized prefix value contradicts the value digest published
    for it — the running codec derives a different logical value from the same
    committed bytes than the codec that published the cut. The whole candidate
    is discarded and the dense replay re-derives every value, which is exactly
    what a dense open of the same journal would have served. */
class DigestDrift extends Error {}

/** One materialized published-prefix line: the records-layer logical values
    (the objects `records` serves) and the batch-layer stored changes (the
    cloned values `batches`/versions serve), the same two layers dense replay
    keeps. */
type MaterializedLine = { values: Map<string, unknown>; changes: Change[] };

/** Verified state of one accepted publication, kept as the on-demand decoding
    structure for the published prefix: the offset rows are the residency
    ("偏移表"); values materialize per line with digest verification and are
    cached after they reconcile. */
type FastPrefix = {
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

function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

/** The record ids a batch's codec validation may look up.

    Mirror of the lookups in decodeResponses/encodeResponses: request results
    and their frozen-message originals, attempt/message/turn responseRefs, and
    the workflow cache's input/session/request members. The workflow cache's
    continuation check runs `checkedTimeline` over the candidate, so its caller
    adds the complete timeline set. Collecting more is harmless — the codec
    only reads these ids — while a missing one would fake a corruption dense
    replay would not report. */
function collectCodecRefs(changes: readonly Change[]): { ids: Set<string>; timeline: boolean } {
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
type JournalInternals = {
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
    values, no codec, no closed bodies; steady state: `get` per id).

    The iteration overrides cast their generators to the declared MapIterator
    shape: only the iterator-helper methods of that type are unavailable at
    runtime, and no consumer of this map uses them. */
class LazyRecords extends Map<string, unknown> {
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
    never retried or continued.

    Hydrate path (T6 片 4): with a verified manifest over a loop or generation
    session, the published prefix is not replayed at open. Its values
    materialize on demand — per line, from digest-verified journal bytes,
    decoded by the existing codec and reconciled against the published per-id
    value digests before caching — and only the unpublished tail replays
    densely. Dense replay remains the whole-candidate fallback for every
    mismatch, for damaged sidecars, and for the session shapes whose open
    reads whole histories (interactive, workflow). A rewind batch is still
    published into that frontier (片 5); the frontier is not the authority
    for current or branch ownership. */
export type JournalOptions = {
  /** Explicit session identifier used in derived index manifests instead of basename(path). */
  readonly sessionId?: string;
  /** Explicit response-body artifacts directory (defaults to `<stem>.artifacts` beside journal). */
  readonly responseArtifactsDir?: string;
  /** Explicit derived read-index directory (defaults to `<stem>.index` beside journal). */
  readonly indexDir?: string;
  /** Strictly read-only snapshot mode: never creates dirs, never opens writer, never repairs tail, never writes index. */
  readonly readOnly?: boolean;
  /** Optional pre-read journal bytes for single-read TOCTOU-free read-only loading. */
  readonly initialData?: Buffer;
};

export class Journal {
  readonly path: string;
  private readonly sessionIdOption: string | undefined;
  private readonly responseArtifactsDirOption: string | undefined;
  private readonly indexDirOption: string | undefined;
  private readonly readOnly: boolean;
  seq = 0;
  /** Latest value per id on the dense path; on the hydrate path this stays
      empty and the lazy view below serves the same contract. */
  private readonly denseRecords = new Map<string, unknown>();
  /** The lazy record view of the hydrate path; installed with the fast prefix. */
  private recordsView: LazyRecords | null = null;
  /** `records` is one record per id with its latest committed value — the map
      dense replay rebuilds at open, or (hydrate path) the view that resolves
      published-prefix ids on demand. */
  get records(): Map<string, unknown> {
    return this.recordsView ?? this.denseRecords;
  }
  /** Logical changes per committed seq, immutable after `remember`. Prefix
      entries of the hydrate path fill in as their lines materialize. */
  private readonly batches: Change[][] = [];
  /** Retained unfiltered prefix for a later, larger `sharedSnapshot`. Not returned. */
  private sharedBase: { untilSeq: number; entries: Map<string, unknown> } | null = null;
  /** Versions of one id in ascending commit order. Values alias `batches`. */
  private readonly versionsById = new Map<string, StoredVersion[]>();
  /** Test observation of which ids, slots, batches and clones a read touched. Production leaves this unset. */
  private traced: { births: string[]; versions: string[]; ids: number; slots: number; batches: number; clones: number } | null = null;
  private handle: number | null = null;
  private faulted = false;
  /** Physical journal length, maintained from open across appends and tail repair. */
  private size = 0;
  /** Verified published prefix of the hydrate path; null on the dense path. */
  private fast: FastPrefix | null = null;
  /** Restore window: from the hydrate install until the first public read or
      append. Inside it, whole-map iteration yields parsed physical values —
      the only consumer is the restore path's input adoption (input records
      carry no codec bodies, so physical = logical there) — and no closed
      history body is read. Any public read flips to steady state, where
      iteration materializes each id exactly as `records.get` would. Reads that
      the restore path itself triggers (the codec's continuation checks call
      the snapshot callback while an essential record materializes) do not
      flip: the window only ends for the session's own first public read. */
  private openWindow = false;
  private inMaterialization = false;
  /** Slice 3 write-side publication state. Feeds the next generation; feeds
      the read path only through the verified frontier of the hydrate path. */
  private readonly derived: DerivedState = { published: null, pendingRows: [], pendingBytes: 0, pendingBatches: 0, forcePublish: false };

  constructor(path: string, options: JournalOptions = {}) {
    this.path = path;
    this.sessionIdOption = options.sessionId;
    this.responseArtifactsDirOption = options.responseArtifactsDir;
    this.indexDirOption = options.indexDir;
    this.readOnly = options.readOnly === true;
    if (!this.readOnly) {
      try {
        mkdirSync(dirname(path), { recursive: true });
      } catch {
        throw storageFailure();
      }
    }
    this.load(options.initialData);
  }

  /** Replay, repair or hydrate the journal's committed bytes.

      尾修先于 manifest 判定之外的一次完整分类（grok §5.4 残尾规则：残尾按现规则
      处理后，前沿判定所依据的字节不再含未完成尾；截断不会越过前沿，保留批落在
      前沿之后）。分类一次；接受且会话形状在快速路径范围内时，frontier 内的行按
      需物化（不读已闭合历史正文），frontier 之后的完整尾行走现有 dense 解码，
      残尾交给 repairTail；其余一切形状整体回退 dense 重放。 */
  private load(initialData?: Buffer): void {
    let data: Buffer;
    if (initialData !== undefined) {
      data = initialData;
    } else {
      try {
        data = readFileSync(this.path);
      } catch (error) {
        if (!isErrno(error, 'ENOENT')) throw storageFailure();
        data = Buffer.alloc(0);
      }
    }
    const complete = data.lastIndexOf(0x0a) + 1;
    if (this.readOnly) {
      this.size = complete;
      this.replay(data.subarray(0, complete));
      return;
    }
    const torn = complete !== data.length;
    const verdict = this.observeIndex(data);
    const accepted = verdict !== null && verdict.kind === 'accept' ? verdict : null;
    const hydratePath = accepted !== null && this.fastPathEligible(accepted, data);
    if (hydratePath) this.installFastPath(accepted);
    const handle = this.openWriter();
    try {
      if (hydratePath && accepted !== null) this.replayTail(data, accepted.frontierOffset, complete);
      else this.replay(data.subarray(0, complete));
      if (torn) this.repairTail(data.subarray(complete), complete, handle);
    } catch (error) {
      this.handle = null;
      try { closeSync(handle); } catch { /* Preserve the original recovery error. */ }
      throw error;
    }
    this.settleDerivedAccounting(accepted);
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
    this.size = size;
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
    const terminated = Buffer.concat([tail, Buffer.from('\n', 'utf8')]);
    try {
      this.writeAll(handle, Buffer.from('\n', 'utf8'));
      fsyncSync(handle);
    } catch {
      throw storageFailure();
    }
    this.publish(logical);
    this.size = size + terminated.length;
    this.recordPendingRow(size, terminated, logical.changes);
  }

  /** Resolve mandatory bodies for the whole batch before publishing any member.

      Dense replay resolves against the full record map. On the hydrate path
      the candidate is the sparse reference closure of this batch — the codec
      only ever looks up what `collectCodecRefs` collects — with prefix values
      materialized as-of this batch, the same versions a dense replay would
      have had in its map at this line. */
  private hydrate(row: JournalRow): JournalRow {
    const candidate = this.fast === null ? this.records : this.afterDrift(() => this.candidateFor(row.changes, this.seq + 1));
    return {
      ...row,
      changes: decodeResponses(
        row.changes,
        candidate,
        this.path,
        options => this.snapshot(options),
        this.responseArtifactsDirOption,
      ),
    };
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
    // Indexed, not pushed: on the hydrate path the prefix entries before the
    // frontier are holes until their lines materialize, so a tail batch must
    // land at its own seq (identical to push on the dense path).
    this.batches[seq - 1] = stored;
    this.seq = seq;
  }

  /** Open the append handle after the complete prefix replays cleanly. */
  private openWriter(): number {
    try {
      this.handle = openSync(this.path, 'a');
      this.size = Number(fstatSync(this.handle).size);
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
    if (!this.inMaterialization) this.openWindow = false;
    return this.afterDrift(() => {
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
          for (const change of this.batchAt(seq)) base.entries.set(change.id, change.value);
        }
        base.untilSeq = target;
        return new Map(base.entries);
      }
      const rebuilt = new Map<string, unknown>();
      for (let seq = 1; seq <= target; seq += 1) {
        if (traced !== null) traced.batches += 1;
        for (const change of this.batchAt(seq)) rebuilt.set(change.id, change.value);
      }
      if (base === null || target > base.untilSeq) {
        this.sharedBase = { untilSeq: target, entries: rebuilt };
        return new Map(rebuilt);
      }
      return rebuilt;
    });
  }

  /** Read isolated versions of one record through a fixed physical commit.

      Cost follows this id's version count, not the batch count. The array and
      each value are new; the index itself is not shared. Hydrate-path versions
      materialize their lines first; the dense stored list only ever holds the
      tail and live versions (prefix versions resolve through the index rows). */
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
          this.materializeLine(seq);
          const change = this.batchAt(seq).find(candidate => candidate.id === identifier);
          if (change === undefined) throw corrupt();
          if (traced !== null) traced.clones += 1;
          versions.push({ commitSeq: seq, value: isolate(change.value) });
        }
      }
      const stored = this.versionsById.get(identifier);
      if (stored === undefined) return versions;
      for (const version of stored) {
        if (traced !== null) traced.slots += 1;
        // `<=` so NaN and other non-ordered bounds exclude every seq, as a scan would.
        if (!(version.commitSeq <= untilSeq)) break;
        if (traced !== null) traced.clones += 1;
        versions.push({ commitSeq: version.commitSeq, value: isolate(version.value) });
      }
      return versions;
    });
  }

  /** First committed seq of one id at or before `untilSeq`, without its value.

      One lookup of the earliest indexed version. Unknown ids, and births after
      the bound, return undefined — a non-ordered bound such as NaN excludes
      every seq, matching `versions`. This knows nothing about inputs, rounds
      or checkpoints. It is not a value read and is not exported from the
      package root; callers that need the value use `versions`. */
  firstCommitSeq(identifier: string, options: { untilSeq?: number } = {}): number | undefined {
    if (!this.inMaterialization) this.openWindow = false;
    const traced = this.traced;
    if (traced !== null) {
      traced.births.push(identifier);
      traced.ids += 1;
    }
    const prefixFirst = this.fast?.versionSeqs.get(identifier)?.[0];
    const storedFirst = this.versionsById.get(identifier)?.[0];
    let first: number | undefined;
    if (prefixFirst !== undefined && storedFirst !== undefined) first = Math.min(prefixFirst, storedFirst.commitSeq);
    else if (prefixFirst !== undefined) first = prefixFirst;
    else if (storedFirst !== undefined) first = storedFirst.commitSeq;
    if (first === undefined) return undefined;
    if (traced !== null) traced.slots += 1;
    const untilSeq = options.untilSeq ?? this.seq;
    if (!(first <= untilSeq)) return undefined;
    return first;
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
        options => this.snapshot(options),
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
    this.recordPendingRow(offset, line, row.changes);
    this.advanceDerivedPublication(line.length, 1);
    return this.seq;
  }

  /** Whether the append handle has been closed; reads never reopen it. */
  get closed(): boolean {
    return this.handle === null;
  }

  /** Close the append handle; later appends are rejected.

      A non-empty unpublished tail is published once while the volume lock is
      still held (every open journal implies its server's lock). A publication
      failure keeps the old manifest for the next open's tail replay and never
      upgrades into a new close error. */
  close(): void {
    const handle = this.handle;
    if (handle === null) return;
    try {
      this.publishDerived();
    } catch { /* Derived state stays behind; the canonical journal is the authority. */ }
    this.handle = null;
    try {
      closeSync(handle);
    } catch {
      throw storageFailure();
    }
  }

  /** 片 5 钩子（rewind 同代发布）：转换提交（rewind 的冻结旧分支、新分支起点、
      当前标记与回执是同一次原子批次）无视 1MiB/128 批阈值强制发布新代。

      `timeline.fork` 在该批次 commit 前调用。置位本身不写盘；随后那次 append
      返回时新代已尝试发布。发布失败只留下待发布尾部，不改变 append 的成功语义。
      幂等 `replay` 不调用本方法。调用本身不改变任何公开读语义。 */
  requestForcedPublication(): void {
    this.derived.forcePublish = true;
  }

  /** Record one durable batch's physical facts for the next generation.

      Called after the line's bytes are fsynced and the batch is remembered:
      the canonical journal is already the authority, this only leaves the
      offset, line digest and per-id logical value digests in writer memory
      (process-local state, not a second authority). */
  private recordPendingRow(offset: number, line: Buffer, changes: readonly Change[]): void {
    const ids: Record<string, string> = {};
    for (const change of changes) ids[change.id] = valueDigestOf(change.value);
    this.derived.pendingRows.push({ seq: this.seq, offset, length: line.length, digest: createHash('sha256').update(line).digest('hex'), ids });
  }

  /** Account the batch and publish when a threshold (or the 片 5 hook) fires.

      推进条件：未发布字节 ≥1MiB 或未发布批数 ≥128，先到为准；rewind 钩子置位
      时无视阈值。canonical 字节此刻已提交、append 必须成功返回：发布失败只留
      下待发布状态（下次推进或 close 重试），绝不改变 append 的成功语义。 */
  private advanceDerivedPublication(bytes: number, batches: number): void {
    this.size += bytes;
    this.derived.pendingBytes += bytes;
    this.derived.pendingBatches += batches;
    if (!this.derived.forcePublish && this.derived.pendingBytes < PUBLISH_PENDING_BYTES && this.derived.pendingBatches < PUBLISH_PENDING_BATCHES) return;
    try {
      this.publishDerived();
    } catch { /* Derived state stays behind; the canonical journal is the authority. */ }
  }

  /** Classify the sidecar once per open — the single index-source observation
      of a load, and the hydrate path's decision entry.

      Full verification (generation digest, cut alignment, state fold, stat
      signals, source identity): any mismatch or damage discards the manifest
      as a whole and the load stays dense. The verdict also seeds the write
      side's unpublished accounting through `settleDerivedAccounting`. */
  private observeIndex(data: Buffer): SourceVerdict | null {
    try {
      const observation = observeSource(this.path, { data });
      return classifySource(this.path, observation.stat, {
        verifyIndex: true,
        statSignals: true,
        from: { data },
        indexDir: this.indexDirOption,
        sessionId: this.sessionIdOption,
      });
    } catch { /* Sidecar trouble never fails open. */ }
    return null;
  }

  /** Write-side accounting after the load settled (replay, tail repair). */
  private settleDerivedAccounting(verdict: SourceVerdict | null): void {
    if (verdict?.kind === 'accept') {
      this.derived.published = { manifest: verdict.manifest, frontierSeq: verdict.frontierSeq, frontierOffset: verdict.frontierOffset };
    }
    const published = this.derived.published;
    this.derived.pendingBytes = Math.max(0, this.size - (published?.frontierOffset ?? 0));
    this.derived.pendingBatches = Math.max(0, this.seq - (published?.frontierSeq ?? 0));
  }

  /** Whether the accepted publication may drive the hydrate path.

      The fast path serves the sessions whose open and public reads reach the
      published prefix through value lookups and keyspace walks only. Interactive
      reopen walks whole conversation histories and workflow restore walks the
      full record map at open — those consumer paths need the historical bodies
      during open, which the hydrate path deliberately does not read, so those
      shapes keep the dense replay (保守正确：消费路径回退 dense). */
  private fastPathEligible(accepted: Extract<SourceVerdict, { kind: 'accept' }>, data: Buffer): boolean {
    if (accepted.rows === undefined) return false;
    const end = data.indexOf(0x0a);
    if (end < 0) return false;
    try {
      const row: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(data.subarray(0, end)));
      if (!isJsonObject(row) || !Array.isArray(row.changes)) return false;
      return row.changes.some(change => isJsonObject(change) && change.id === SESSION_META_KEY && isJsonObject(change.value));
    } catch {
      return false;
    }
  }

  /** Install the verified publication as the on-demand decoding structure for
      the published prefix. Nothing is parsed here beyond the row list: values
      materialize per line on first touch, so open residency holds the offset
      table plus whatever the essential set pulls in — never the whole prefix. */
  private installFastPath(accepted: Extract<SourceVerdict, { kind: 'accept' }>): void {
    const frontierSeq = accepted.frontierSeq;
    const journal = this;
    const rows = (accepted.rows ?? []).filter(row => row.seq <= frontierSeq);
    const keyOrder: string[] = [];
    const keyset = new Set<string>();
    const versionSeqs = new Map<string, number[]>();
    const latest = new Map<string, number>();
    for (const row of rows) {
      // Object key order of a row's ids is the batch's change order, so the
      // first-seen walk below matches a dense replay's key order exactly.
      for (const id of Object.keys(row.ids)) {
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
    }
    const timelineIds = keyOrder.filter(id =>
      id.startsWith(NODE_PREFIX) || id.startsWith(BRANCH_PREFIX) || id.startsWith(POINT_PREFIX) || id === CURRENT_KEY);
    this.seq = frontierSeq;
    const fast: FastPrefix = { frontierSeq, frontierOffset: accepted.frontierOffset, rows, keyOrder, keyset, versionSeqs, latest, timelineIds, lines: new Map(), recordValues: new Map() };
    this.fast = fast;
    this.openWindow = true;
    const owner: JournalInternals = {
      get fast() { return journal.fast; },
      recordValue: id => journal.recordValue(id),
      journalEntries: () => journal.journalEntries(),
      afterDrift: read => journal.afterDrift(read),
    };
    this.recordsView = new LazyRecords(owner);
  }

  /** Decode the complete unpublished tail batches after a verified frontier.

      The tail is unpublished — it has no "already verified" standing — so every
      batch goes through the existing decodeRow + codec resolution exactly as a
      dense replay of the same line would, and every reference the tail names,
      including historical bodies it cites, is read and validated now. */
  private replayTail(data: Buffer, frontierOffset: number, complete: number): void {
    if (complete <= frontierOffset) return;
    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(data.subarray(frontierOffset, complete));
    } catch {
      throw corrupt();
    }
    for (const line of text.slice(0, -1).split('\n')) {
      this.publish(this.hydrate(decodeRow(line, this.seq + 1)));
    }
  }

  /** Sparse codec candidate: every record this batch's validation may look up,
      with its logical value as of `beforeSeq` (latest version strictly before
      it, the same versions a dense replay would hold in its map at that line). */
  private candidateFor(changes: readonly Change[], beforeSeq: number): ReadonlyMap<string, unknown> {
    const fast = this.fast;
    if (fast === null) return this.records;
    const { ids, timeline } = collectCodecRefs(changes);
    if (timeline) for (const id of fast.timelineIds) ids.add(id);
    const candidate = new Map<string, unknown>();
    for (const id of ids) {
      const value = this.valueOfAsOf(id, beforeSeq);
      if (value !== undefined) candidate.set(id, value);
    }
    return candidate;
  }

  /** One id's logical value at its latest committed version strictly before
      `beforeSeq`; absent from the candidate when it has none, matching a dense
      lookup. Stored (tail/live) versions sort after every prefix version. */
  private valueOfAsOf(id: string, beforeSeq: number): unknown {
    const stored = this.versionsById.get(id);
    if (stored !== undefined && stored.length > 0) {
      const last = stored[stored.length - 1]!;
      if (last.commitSeq < beforeSeq) return last.value;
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

  /** The records-layer logical value of ONE change, decoded sparsely.

      解码粒度是单条 change 加上同行内它可达的引用闭包（按行内原序），而不是
      整行：codec 对该闭包的校验只依赖 collectCodecRefs 的跨行引用与同行累积，
      与 dense 的整行解码逐值一致，且不把同行里无关变更（及其已闭合正文）拉进
      本条记录的读取。行字节仍经摘要核对，解码值与发布 valueDigest 对账后才
      缓存。 */
  private materializeRecord(id: string, seq: number): unknown {
    const fast = this.fast;
    if (fast === null) return undefined;
    const cacheKey = `${id}@${seq}`;
    const cached = fast.recordValues.get(cacheKey);
    if (cached !== undefined) return cached;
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
    if (row === undefined || row.seq !== seq) throw corrupt();
    const parsed = this.readVerifiedPrefixRow(seq);
    // Same-line reference closure: the codec validates a change against the
    // records its own batch already hydrated, so the sparse decode decodes the
    // subset of the line the target reaches, in the line's original order.
    const byId = new Map(parsed.changes.map(change => [change.id, change]));
    if (!byId.has(id)) throw corrupt();
    const closure = new Set<string>([id]);
    let grew = true;
    while (grew) {
      grew = false;
      for (const change of parsed.changes) {
        if (!closure.has(change.id)) continue;
        for (const ref of collectCodecRefs([change]).ids) {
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
      options => this.snapshot(options),
      this.responseArtifactsDirOption,
    );
    for (const hydrated of logical) {
      if (valueDigestOf(hydrated.value) !== row.ids[hydrated.id]) throw new DigestDrift('published value digest mismatch');
      fast.recordValues.set(`${hydrated.id}@${seq}`, hydrated.value);
    }
    const value = fast.recordValues.get(`${id}@${seq}`);
    if (value === undefined) throw corrupt();
    return value;
  }

  /** Materialize one published-prefix line and cache it.

      位置读取 + 行摘要核对 + 现有 codec 还原 + 每 id 值摘要对账，之后才缓存：
      值来自 journal 原文的解码，与发布时的 valueDigest 逐 id 核对。行摘要不符
      是损坏（前缀被原地改写，快速路径按约定在读取该行时发现）；值摘要不符说明
      打开侧 codec 与发布侧对同一已提交字节推导出不同逻辑值（DigestDrift）——
      整体丢弃候选回退 dense，绝不把半物化对象混入结果。 */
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
    if (row === undefined || row.seq !== seq) throw corrupt();
    const parsed = this.readVerifiedPrefixRow(seq);
    const logical = decodeResponses(
      parsed.changes,
      this.candidateFor(parsed.changes, seq),
      this.path,
      options => this.snapshot(options),
      this.responseArtifactsDirOption,
    );
    const values = new Map<string, unknown>();
    const stored: Change[] = [];
    for (const change of logical) {
      if (valueDigestOf(change.value) !== row.ids[change.id]) throw new DigestDrift('published value digest mismatch');
      values.set(change.id, change.value);
      stored.push({ id: change.id, value: clone(change.value) });
    }
    this.batches[seq - 1] = stored;
    fast.lines.set(seq, { values, changes: stored });
  }

  /** The value one record id resolves to right now: the latest committed
      logical value, materializing its line on first touch and caching it into
      the record view. Tail and live values sit in the view's backing already;
      unknown ids read as absent, matching a dense map. */
  private recordValue(id: string): unknown {
    const fast = this.fast;
    if (fast === null) return undefined;
    const view = this.recordsView;
    const live = view === null ? undefined : view.peek(id);
    if (live !== undefined) return live;
    const seq = fast.latest.get(id);
    if (seq === undefined) return undefined;
    const value = this.materializeRecord(id, seq);
    if (value === undefined) return undefined;
    this.records.set(id, value);
    return value;
  }

  /** Whole-map iteration of the record view.

      恢复窗口内：逐 id 给出其最新版本的物理值——行字节经摘要核对后按行解析
      （不走 codec、不读任何已闭合历史正文），只在本次迭代内缓存行解析结果，
      不写入记录视图。Session.restore 认领 input 时只走 keys() 再按 id 取值，
      不会为了跳过非 input 记录把整表解析出来。翻转后的稳态：逐 id 走
      `recordValue`，与 dense 的 records 逐值一致。 */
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
        yield [id, change.value];
      }
      return;
    }
    for (const id of fast.keyOrder) yield [id, this.recordValue(id)];
  }

  /** Read and digest-verify one published-prefix line, parsed to its physical
      batch shape. The line digest pins the bytes to the verified cut; the
      codec and any body I/O happen only in `materializeLine`. */
  private readVerifiedPrefixRow(seq: number): JournalRow {
    const fast = this.fast;
    const row = fast?.rows[seq - 1];
    if (fast === null || row === undefined || row.seq !== seq) throw corrupt();
    const bytes = readRegion(this.path, row.offset, row.offset + row.length);
    if (bytes === null) throw corrupt();
    if (createHash('sha256').update(bytes).digest('hex') !== row.digest) throw corrupt();
    let text: string;
    try {
      text = new TextDecoder('utf-8', { fatal: true }).decode(bytes);
    } catch {
      throw corrupt();
    }
    return decodeRow(text, seq);
  }

  /** The parsed logical changes of one committed seq, materializing the
      published-prefix line on first touch. Dense instances keep every batch,
      so only the hydrate path ever materializes here. */
  private batchAt(seq: number): Change[] {
    const stored = this.batches[seq - 1];
    if (stored !== undefined) return stored;
    if (this.fast !== null && seq >= 1 && seq <= this.fast.frontierSeq) {
      this.materializeLine(seq);
      return this.batches[seq - 1]!;
    }
    throw corrupt();
  }

  /** Discard the whole fast candidate and re-derive every value with the dense
      replay when a materialized value contradicts its published digest.

      The lazy record view stays installed: its keyspace and first-seen order
      are the journal's own, and the replay republishes every value into it, so
      after the fallback the instance is indistinguishable from a dense open. */
  private fallbackToDense(): void {
    if (this.fast === null) return;
    this.fast = null;
    this.batches.length = 0;
    this.versionsById.clear();
    this.seq = 0;
    this.sharedBase = null;
    let data: Buffer;
    try {
      data = readFileSync(this.path);
    } catch (error) {
      if (!isErrno(error, 'ENOENT')) throw storageFailure();
      data = Buffer.alloc(0);
    }
    const complete = data.lastIndexOf(0x0a) + 1;
    this.replay(data.subarray(0, complete));
    this.derived.pendingBatches = Math.max(0, this.seq - (this.derived.published?.frontierSeq ?? 0));
  }

  /** Run one hydrate-path read; a digest-drift failure falls back to dense and
      retries once against the re-derived state. Any other error is the read's
      own (corruption classifies at its endpoint, exactly as dense reports it). */
  private afterDrift<T>(read: () => T): T {
    try {
      return read();
    } catch (error) {
      if (!(error instanceof DigestDrift)) throw error;
      this.fallbackToDense();
      return read();
    }
  }

  /** Publish the derived generation and manifest after canonical durability.

      顺序固定 canonical → index → manifest：生成文件写到新路径（内容寻址，不
      覆盖被引用旧代）→ fsync 文件 → fsync 目录 → `manifest.json.tmp` → fsync →
      同目录原子 rename → fsync 目录。rename 前崩溃旧 manifest 仍有效；rename 后
      新前沿成立。失败保持旧 manifest，不升级错误；faulted 之后不发布。公开读
      取不消费本派生物（片 3 恒为 dense）。 */
  private publishDerived(): void {
    if (this.faulted || this.handle === null) return;
    if (!this.derived.forcePublish && this.derived.pendingBatches === 0) return;
    this.derived.forcePublish = false;
    const publication = this.buildPublication();
    this.writeGenerationArtifact(publication);
    this.publishManifest(publication);
  }

  /** Assemble the full row list 1..seq and its manifest.

      Prefix rows come from the previous verified generation; the region a
      restart inherited (its lines are durable but their offsets were never in
      this writer's memory) is scanned from the journal bytes; this process's
      recorded rows finish the list. Without a trusted sidecar the scan starts
      from zero — the once-per-process cost that re-derives everything. */
  private buildPublication(): Publication {
    const stat = observeSource(this.path).stat;
    let prefix: IndexRow[] = [];
    let startSeq = 0;
    let startOffset = 0;
    if (this.derived.published !== null) {
      const verdict = classifySource(this.path, stat, {
        verifyIndex: true,
        statSignals: true,
        indexDir: this.indexDirOption,
        sessionId: this.sessionIdOption,
      });
      if (verdict.kind === 'accept') {
        prefix = (verdict.rows ?? []).filter(row => row.seq <= verdict.frontierSeq);
        startSeq = verdict.frontierSeq;
        startOffset = verdict.frontierOffset;
      }
    }
    const rows = [...prefix, ...this.scanRegionRows(startSeq, startOffset), ...this.derived.pendingRows];
    const generationBytes = serializeRows(rows);
    return {
      manifest: buildManifest({
        journalPath: this.path,
        sessionId: this.sessionIdOption,
        rows,
        generationBytes,
        stat,
      }),
      generationBytes,
    };
  }

  /** Line facts of the durable-but-unrecorded region between `startOffset`
      and this writer's first recorded row. Value digests come from the
      replayed logical batches in memory, never from the physical line. */
  private scanRegionRows(startSeq: number, startOffset: number): IndexRow[] {
    const firstPending = this.derived.pendingRows[0];
    const endOffset = firstPending === undefined ? this.size : firstPending.offset;
    if (endOffset <= startOffset) return [];
    const region = readRegion(this.path, startOffset, endOffset);
    if (region === null) throw new Error('journal region unreadable');
    const rows: IndexRow[] = [];
    let lineStart = 0;
    while (lineStart < region.length) {
      const lineEnd = region.indexOf(0x0a, lineStart);
      if (lineEnd < 0) break;
      const line = region.subarray(lineStart, lineEnd + 1);
      const seq = startSeq + rows.length + 1;
      const batch = this.batchAt(seq);
      if (batch === undefined) throw new Error('journal region outpaces the replayed state');
      const ids: Record<string, string> = {};
      for (const change of batch) ids[change.id] = valueDigestOf(change.value);
      rows.push({ seq, offset: startOffset + lineStart, length: line.length, digest: createHash('sha256').update(line).digest('hex'), ids });
      lineStart = lineEnd + 1;
    }
    return rows;
  }

  /** Publication step 2: the immutable generation file. A seam for the crash
      windows the adversarial tests exercise (generation written, manifest not
      renamed). */
  private writeGenerationArtifact(publication: Publication): void {
    writeGenerationFile(
      indexDirectoryFor(this.path, this.indexDirOption),
      publication.manifest.index.generation,
      publication.generationBytes,
    );
  }

  /** Publication step 3: rename the manifest, fsync the directory, retire the
      orphans, and commit the writer's derived state. */
  private publishManifest(publication: Publication): void {
    const indexDir = indexDirectoryFor(this.path, this.indexDirOption);
    publishManifestFile(indexDir, publication.manifest);
    cleanupGenerations(indexDir, publication.manifest.index.generation);
    this.derived.published = {
      manifest: publication.manifest,
      frontierSeq: publication.manifest.frontier.seq,
      frontierOffset: publication.manifest.frontier.offset,
    };
    this.derived.pendingRows.length = 0;
    this.derived.pendingBytes = 0;
    this.derived.pendingBatches = 0;
  }
}

/** Positioned read of one byte range of the journal. */
function readRegion(path: string, start: number, end: number): Buffer | null {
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
