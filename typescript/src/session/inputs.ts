/** Find one input at its original native versions with current material authority. */
import { inputView } from '../core/surface/inputs.js';
import type { InputView } from '../core/surface/inputs.js';
import { selectFactCalls } from '../core/surface/factScope.js';
import { publicDiagnostics } from '../core/model/attempt.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedRecord } from '../records/checkpoint.js';
import { chain, checkedTimeline } from '../records/timeline.js';
import type { TimelineIndex } from '../records/timeline.js';
import type { Journal } from '../storage/journal.js';
import { clone, isJsonObject, sameJson } from '../util/json.js';
import { captureInvestigation, materializeRequestPath } from './facts.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import type { HistorySnapshot } from './history.js';
import { validateInput } from './input.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

const TERMINAL = new Set(['completed', 'failed', 'cancelled', 'discarded']);
const INPUT_PREFIX = 'input:';
/** Page upper bounds that keep their fixed projections.

    Polling used to key one 256-entry LRU by `(requestId, untilSeq)`. Each new
    commit left the previous bound's history map and its producer map resident.
    On a 22MB loop page those two copies of every request were about 1GB, and
    the next read kept another. A bound now owns every request captured at that
    upper, and only the newest bounds stay: the page being polled, plus the
    previous one so a cursor issued just before a commit still hits. History
    and a producer snapshot of the same selection share one map, so a bound
    keeps a single copy of that page. Evicting a bound drops its maps. A repeat
    at a retained bound does not rebuild. */
export const INPUT_PROJECTION_BOUND_CAPACITY = 2;
/** How many request projections one upper bound keeps. Eviction only recomputes. */
export const INPUT_PROJECTION_CAPACITY = 256;
/** How many distinct record selections (untilSeq + seq set) stay memoized. */
export const INPUT_SNAPSHOT_CAPACITY = 8;
/** How many distinct admission prefixes one journal keeps. */
export const INPUT_LIST_CAPACITY = 32;
/** Published upper bounds that keep a derived input-birth seq list.

    A poll only needs the page being read and the cursor issued before the
    last commit. A hit moves that bound to newest. Dropping an older bound
    only makes the next read there derive the same list again. */
export const INPUT_BIRTH_CAPACITY = 2;
const TIMELINE_CAPACITY = 8;
const corrupt = () => new ServiceError('corrupt-session', 503);
type CapturedInput = { snapshot: HistorySnapshot; workflow?: unknown; historyHead?: string };
type Driving = ReturnType<typeof drivingRuntime>;

/** Fixed capture for one request at one page upper bound.

    The two views are the only runtime split: resting is "this id is not
    driving", driven is "it is". Delivery clones one of them. Grants are not
    stored. `producers` is the material closure when either view has material,
    and is applied only for the view actually delivered. `history.records` and
    every producer snapshot of the same selection alias one map owned by the
    bound; they are not private copies. */
type StoredProjection = {
  resting: InputView;
  driven: InputView;
  fixed: boolean;
  canonicalId: string;
  producers: readonly FactProducer[];
  history: HistorySnapshot;
};

/** One records map kept alive by the projections at a single page upper bound. */
type HeldSelection = { records: ReadonlyMap<string, unknown>; uses: number };

/** Projections and the selection maps they share, for one page upper bound. */
type BoundCapture = {
  projections: Lru<string, StoredProjection>;
  selections: Map<string, HeldSelection>;
};

/** First-seen input ids. `births` is non-decreasing; same-batch births tie. */
type Admission = {
  ids: string[];
  births: number[];
  known: Set<string>;
  seen: number;
  /** Full key walks. A hot page does not increment this. */
  scans: number;
  lists: Lru<number, readonly string[]>;
  hooked: boolean;
};

class Lru<K, V> {
  private readonly items = new Map<K, V>();
  constructor(private readonly cap: number, private readonly onEvict?: (key: K, value: V) => void) {}
  get size(): number { return this.items.size; }
  values(): IterableIterator<V> { return this.items.values(); }
  get(key: K): V | undefined {
    const value = this.items.get(key);
    if (value === undefined) return undefined;
    this.items.delete(key);
    this.items.set(key, value);
    return value;
  }
  set(key: K, value: V): void {
    const previous = this.items.get(key);
    if (previous !== undefined) {
      this.items.delete(key);
      if (previous !== value) this.onEvict?.(key, previous);
    }
    this.items.set(key, value);
    while (this.items.size > this.cap) {
      const oldest = this.items.keys().next().value;
      if (oldest === undefined) break;
      const evicted = this.items.get(oldest);
      this.items.delete(oldest);
      if (evicted !== undefined) this.onEvict?.(oldest, evicted);
    }
  }
  deleteFrom(match: (key: K) => boolean): void {
    for (const key of [...this.items.keys()]) {
      if (!match(key)) continue;
      const evicted = this.items.get(key);
      this.items.delete(key);
      if (evicted !== undefined) this.onEvict?.(key, evicted);
    }
  }
  /** Oldest first. A hit has already moved its key to the end. */
  entries(): IterableIterator<[K, V]> { return this.items.entries(); }
}

const bounds = new WeakMap<Journal, Lru<number, BoundCapture>>();
const snapshots = new WeakMap<Journal, Lru<string, ReadonlyMap<string, unknown>>>();
const timelines = new WeakMap<Journal, Lru<number, TimelineIndex>>();
const carriers = new WeakMap<Journal, Lru<number, ReadonlyMap<string, unknown>>>();
const admissions = new WeakMap<Journal, Admission>();
/** Derived input-birth seqs at one published upper bound, oldest first. Distinct from admission order. */
const inputBirths = new WeakMap<Journal, Lru<number, readonly number[]>>();

function bucket<K, V>(store: WeakMap<Journal, Lru<K, V>>, journal: Journal, cap: number): Lru<K, V> {
  let lru = store.get(journal);
  if (lru === undefined) {
    lru = new Lru(cap);
    store.set(journal, lru);
  }
  return lru;
}

/** Content of a seq set, not the Set object. Null is the unfiltered prefix. */
function selectionKey(untilSeq: number, seqs: ReadonlySet<number> | null): string {
  if (seqs === null) return `${untilSeq}*`;
  return `${untilSeq}:${[...seqs].sort((left, right) => left - right).join(',')}`;
}

/** Test observation: retained entries, not a package API. Eviction lowers these. */
export function inputProjectionRetained(journal: Journal): { projections: number; bounds: number; snapshots: number; lists: number } {
  const captured = bounds.get(journal);
  let projections = 0;
  if (captured !== undefined) for (const bound of captured.values()) projections += bound.projections.size;
  return {
    projections,
    bounds: captured?.size ?? 0,
    snapshots: snapshots.get(journal)?.size ?? 0,
    lists: admissions.get(journal)?.lists.size ?? 0,
  };
}

/** How many times this journal rebuilt input admission from `records` keys. */
export function inputIndexScans(journal: Journal): number {
  return admissions.get(journal)?.scans ?? 0;
}

/** Retained input-birth bounds, oldest first. Test observation, not a package API. */
export function inputBirthRetained(journal: Journal): { bounds: number; scalars: number; uppers: readonly number[] } {
  const cached = inputBirths.get(journal);
  if (cached === undefined) return { bounds: 0, scalars: 0, uppers: [] };
  const uppers: number[] = [];
  let scalars = 0;
  for (const [upper, seqs] of cached.entries()) {
    uppers.push(upper);
    scalars += seqs.length;
  }
  return { bounds: uppers.length, scalars, uppers };
}

/** Drop fixed input captures so the next read materializes them again. Test observation only. */
export function clearInputCaptures(journal: Journal): void {
  bounds.delete(journal);
  snapshots.delete(journal);
  timelines.delete(journal);
  carriers.delete(journal);
}

export function hasInputProjection(journal: Journal, requestId: string, commitSeq: number): boolean {
  return bounds.get(journal)?.get(commitSeq)?.projections.get(requestId) !== undefined;
}

/** Remember one selection map and point this snapshot at it.

    The first holder keeps the map it already built. A later history or
    producer snapshot of the same `(untilSeq, seq set)` drops its private
    copy. `uses` falls when the projection that held it is evicted. */
function holdSelection(bound: BoundCapture, snapshot: HistorySnapshot): HistorySnapshot {
  const key = selectionKey(snapshot.untilCommit, snapshot.seqs);
  let held = bound.selections.get(key);
  if (held === undefined) {
    held = { records: snapshot.records, uses: 0 };
    bound.selections.set(key, held);
  }
  held.uses += 1;
  if (held.records === snapshot.records) return snapshot;
  return {
    branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit,
    seqs: snapshot.seqs, records: held.records,
  };
}

function releaseSelection(selections: Map<string, HeldSelection>, snapshot: HistorySnapshot): void {
  const key = selectionKey(snapshot.untilCommit, snapshot.seqs);
  const held = selections.get(key);
  if (held === undefined) return;
  held.uses -= 1;
  if (held.uses <= 0) selections.delete(key);
}

function releaseProjection(selections: Map<string, HeldSelection>, stored: StoredProjection): void {
  releaseSelection(selections, stored.history);
  for (const producer of stored.producers) releaseSelection(selections, producer.snapshot);
}

function freshBound(): BoundCapture {
  const selections = new Map<string, HeldSelection>();
  return {
    selections,
    projections: new Lru(INPUT_PROJECTION_CAPACITY, (_requestId, stored) => releaseProjection(selections, stored)),
  };
}

/** The bound for this page upper, creating it and evicting the oldest bound if needed. */
function boundAt(journal: Journal, commitSeq: number): BoundCapture {
  const cache = bucket(bounds, journal, INPUT_PROJECTION_BOUND_CAPACITY);
  const found = cache.get(commitSeq);
  if (found !== undefined) return found;
  const fresh = freshBound();
  cache.set(commitSeq, fresh);
  return fresh;
}

/** One memoized selection. A hit does not walk batches.

    A null seq set is an unfiltered prefix. `sharedSnapshot` returns a new Map
    and only replays batches after its retained base when the bound moves up.
    The values are the published batch objects, so a caller must not write
    them. A seq set is not a prefix and stays an isolated `snapshot` clone. */
function snapshotAt(journal: Journal, untilSeq: number, seqs: ReadonlySet<number> | null): ReadonlyMap<string, unknown> {
  const key = selectionKey(untilSeq, seqs);
  const lru = bucket(snapshots, journal, INPUT_SNAPSHOT_CAPACITY);
  const hit = lru.get(key);
  if (hit !== undefined) return hit;
  const fresh = seqs === null ? journal.sharedSnapshot({ untilSeq }) : journal.snapshot({ seqs, untilSeq });
  lru.set(key, fresh);
  return fresh;
}

/** Full physical prefix at `untilSeq`, shared with the null-seq path snapshot. */
export function fixedPrefix(journal: Journal, untilSeq: number): ReadonlyMap<string, unknown> {
  return snapshotAt(journal, untilSeq, null);
}

/** The session record at `untilSeq`, without cloning the rest of the prefix. */
export function sessionCarrier(journal: Journal, untilSeq: number): ReadonlyMap<string, unknown> {
  const lru = bucket(carriers, journal, INPUT_LIST_CAPACITY);
  const hit = lru.get(untilSeq);
  if (hit !== undefined) return hit;
  const latest = journal.versions('session', { untilSeq }).at(-1)?.value;
  const map = new Map<string, unknown>([['session', latest]]);
  lru.set(untilSeq, map);
  return map;
}

function timelineAt(journal: Journal, untilSeq: number, records: ReadonlyMap<string, unknown>): TimelineIndex {
  const lru = bucket(timelines, journal, TIMELINE_CAPACITY);
  const hit = lru.get(untilSeq);
  if (hit !== undefined) return hit;
  const index = checkedTimeline(records);
  lru.set(untilSeq, index);
  return index;
}

/** `path` with a memoized selection. The key is the seq numbers, not the Set. */
function fixedPath(session: Session, index: TimelineIndex, branchId: string | null, upper: number, head?: string): HistorySnapshot {
  const journal = session.journal;
  if (branchId === null) {
    if (index.branches.size !== 0 || head !== undefined) throw corrupt();
    // Prefix values alias published batches. The map itself is memoized and not mutated.
    return { branchId: null, head: null, untilCommit: upper, seqs: null, records: snapshotAt(journal, upper, null) };
  }
  const branch = index.branches.get(branchId);
  if (branch === undefined) throw corrupt();
  let nodes = [...chain(index, branch.head)];
  if (head !== undefined) {
    const end = nodes.indexOf(head);
    if (end < 0) throw corrupt();
    nodes = nodes.slice(0, end + 1);
  }
  nodes = nodes.filter(id => index.nodes.get(id)!.seq <= upper);
  if (nodes.length === 0 || (head !== undefined && nodes.at(-1) !== head)) throw new ServiceError('invalid-commit', 400);
  const seqs = new Set(nodes.map(id => index.nodes.get(id)!.seq));
  // A new snapshot object each time: branchId/head stay with this call.
  // The records map is the memoized selection, shared and not mutated.
  return { branchId, head: nodes.at(-1)!, untilCommit: upper, seqs, records: snapshotAt(journal, upper, seqs) };
}

function emptyAdmission(): Admission {
  return {
    ids: [], births: [], known: new Set(), seen: -1, scans: 0, hooked: false,
    lists: new Lru(INPUT_LIST_CAPACITY),
  };
}

/** Rebuild from key order. Used once per journal, and if an append bypassed the hook. */
function scanAdmissions(journal: Journal, index: Admission): void {
  index.scans += 1;
  index.ids = [];
  index.births = [];
  index.known = new Set();
  for (const id of journal.records.keys()) {
    if (!id.startsWith(INPUT_PREFIX)) continue;
    const birth = journal.firstCommitSeq(id);
    if (birth === undefined) continue;
    index.known.add(id);
    index.ids.push(id.slice(INPUT_PREFIX.length));
    index.births.push(birth);
  }
  index.seen = journal.records.size;
  index.lists = new Lru(INPUT_LIST_CAPACITY);
}

function notePublished(index: Admission, changes: readonly { id: string }[], seq: number): void {
  let touched = false;
  for (const change of changes) {
    if (!change.id.startsWith(INPUT_PREFIX) || index.known.has(change.id)) continue;
    index.known.add(change.id);
    index.ids.push(change.id.slice(INPUT_PREFIX.length));
    index.births.push(seq);
    touched = true;
  }
  if (!touched) return;
  index.lists.deleteFrom(until => until >= seq);
}

/** Record later admissions in change order so a new upper does not rescan keys. */
function hookAdmissions(journal: Journal, index: Admission): void {
  if (index.hooked) return;
  const original = journal.append.bind(journal);
  journal.append = changes => {
    const seq = original(changes);
    notePublished(index, changes, seq);
    index.seen = journal.records.size;
    return seq;
  };
  index.hooked = true;
}

function ensureAdmission(journal: Journal): Admission {
  let index = admissions.get(journal);
  if (index === undefined) {
    index = emptyAdmission();
    admissions.set(journal, index);
    scanAdmissions(journal, index);
    hookAdmissions(journal, index);
    return index;
  }
  if (index.seen !== journal.records.size) scanAdmissions(journal, index);
  return index;
}

/** Input request ids at `untilSeq`, first-seen order. A repeat at this bound does not walk keys. */
export function admittedRequestIds(journal: Journal, untilSeq: number): readonly string[] {
  const index = ensureAdmission(journal);
  if (index.births.length === 0 || untilSeq >= index.births[index.births.length - 1]) return index.ids;
  const hit = index.lists.get(untilSeq);
  if (hit !== undefined) return hit;
  const ids: string[] = [];
  for (let i = 0; i < index.ids.length; i += 1) if (index.births[i] <= untilSeq) ids.push(index.ids[i]);
  index.lists.set(untilSeq, ids);
  return ids;
}

function canonicalDriver(records: ReadonlyMap<string, unknown>, requestId: string): string {
  const sessionRecord = records.get('session');
  const input = records.get(`${INPUT_PREFIX}${requestId}`);
  if (!isJsonObject(sessionRecord) || !isJsonObject(input)) return requestId;
  if (sessionRecord.kind === 'interactive' && input.status === 'included' && typeof input.turnId === 'string') {
    const turn = records.get(`turn:${input.turnId}`);
    if (isJsonObject(turn) && typeof turn.requestId === 'string' && turn.requestId !== '') return turn.requestId;
  }
  return requestId;
}

function deliverProjection(stored: StoredProjection, runtime: Driving): PreparedInput {
  const useDriven = !stored.fixed && runtime.drivingInputs.includes(stored.canonicalId);
  const view = clone(useDriven ? stored.driven : stored.resting);
  return { view, producers: hasMaterial(view) ? stored.producers : [], history: stored.history };
}

export function findInput(session: Session, requestId: string): InputView | null {
  validateInput(requestId, 'read');
  requireMetadataOpen(session);
  const commitSeq = session.journal.seq;
  const physical = fixedPrefix(session.journal, commitSeq);
  const runtime = drivingRuntime(session);
  const material = new FactRead(session, physical);
  let view: InputView | null = null;
  let producers: readonly FactProducer[] = [];
  let locationError: unknown;
  try {
    ({ view, producers } = prepareInput(session, physical, commitSeq, requestId, runtime, material));
  } catch (error) { locationError = error; }
  checkMetadataRead(session, physical);
  if (locationError !== undefined) throw locationError;
  qualifyInputDelivery(session, physical, material, producers);
  return view;
}

/** Capture actual canonical tasks once, independently of the committed view. */
export function drivingRuntime(session: Session): { drivingInputs: readonly string[] } {
  // Cold handles have no attached task; pure InputView resolves shared steer.
  return { drivingInputs: [...session.submissions].filter(([, submission]) => submission.settling()).map(([id]) => id) };
}

/** One prepared input: its view, the material its own fields need, and the path.

    The fixed original path travels with the view because a consumer that also
    reports this input's messages (the input observation) must read them from
    the same selected versions instead of capturing a second, independent set
    of path facts. It is a plain private capture, never a saved grant. */
export type PreparedInput = {
  view: InputView | null;
  producers: readonly FactProducer[];
  history: HistorySnapshot | null;
};

/** Prepare a fixed input and its material set without invoking host callbacks.

    A repeat at the same journal and upper bound reuses the fixed capture and
    only applies this call's driver set. The returned view is a new clone. */
export function prepareInput(session: Session, physical: ReadonlyMap<string, unknown>, commitSeq: number, requestId: string,
  runtime: Driving, material: FactRead): PreparedInput {
  const cached = bounds.get(session.journal)?.get(commitSeq)?.projections.get(requestId);
  if (cached !== undefined) return deliverProjection(cached, runtime);
  if (!physical.has(`${INPUT_PREFIX}${requestId}`)) return { view: null, producers: [], history: null };
  const captured = capture(session, physical, commitSeq, requestId);
  const birth = session.journal.versions('session', { untilSeq: commitSeq })[0]?.value;
  if (!isJsonObject(birth) || typeof birth.contentVersion !== 'string' || birth.contentVersion === '') throw corrupt();
  const options = { contentVersion: birth.contentVersion, workflow: captured.workflow, historyHead: captured.historyHead };
  const resting = inputView(captured.snapshot.records, commitSeq, requestId, { ...options, runtime: { drivingInputs: [] } });
  if (resting === null) return { view: null, producers: [], history: captured.snapshot };
  const canonicalId = canonicalDriver(captured.snapshot.records, requestId);
  const driven = inputView(captured.snapshot.records, commitSeq, requestId, { ...options, runtime: { drivingInputs: [canonicalId] } });
  if (driven === null) return { view: null, producers: [], history: captured.snapshot };
  const fixed = sameJson(resting, driven);
  const useDriven = !fixed && runtime.drivingInputs.includes(canonicalId);
  const deliveredHasMaterial = hasMaterial(useDriven ? driven : resting);
  let producers: readonly FactProducer[] = [];
  if (hasMaterial(resting) || hasMaterial(driven)) {
    try {
      producers = inputProducers(session, physical, captured, requestId, material);
    } catch (error) {
      if (deliveredHasMaterial) throw error;
      return { view: clone(useDriven ? driven : resting), producers: [], history: captured.snapshot };
    }
  }
  const bound = boundAt(session.journal, commitSeq);
  const history = holdSelection(bound, captured.snapshot);
  const shared = producers.map(producer => {
    const snapshot = holdSelection(bound, producer.snapshot);
    return snapshot === producer.snapshot ? producer : { ...producer, snapshot };
  });
  const stored: StoredProjection = { resting, driven, fixed, canonicalId, producers: shared, history };
  bound.projections.set(requestId, stored);
  return deliverProjection(stored, runtime);
}

/** Called only after the initial metadata read and any deferred location error. */
export function qualifyInputDelivery(session: Session, physical: ReadonlyMap<string, unknown>, material: FactRead,
  producers: readonly FactProducer[]): void {
  material.authorize(producers);
  checkMetadataRead(session, physical);
  material.authorize(producers);
  material.checkOpenOwner();
}

function hasMaterial(view: InputView): boolean {
  return Object.hasOwn(view, 'output') || Object.hasOwn(view.progress, 'details')
    || (view.error !== undefined && Object.hasOwn(view.error, 'details') && materialDetails(view.error.details));
}

/** Whether saved error details ask about material, not just the upstream token.

    Output and progress details are saved business values, so they always ask.
    Error details ask unless they are exactly the one upstream diagnostic a
    failure may keep: that token is the provider's own classification of a
    failed response — a structure that cannot carry content this session read
    — so it is not material and needs no `read` question. Any other shape,
    including upstream prose beside the token and a value present by key but
    empty, keeps the previous rule. */
function materialDetails(details: unknown): boolean {
  return publicDiagnostics(details) === undefined;
}

/** Select original birth, first terminal node and the checkpoint in this interval. */
function capture(session: Session, physical: ReadonlyMap<string, unknown>, commitSeq: number, requestId: string): CapturedInput {
  const versions = session.journal.versions(`input:${requestId}`, { untilSeq: commitSeq });
  const birth = versions[0];
  const current = physical.get(`input:${requestId}`);
  if (birth === undefined || !isJsonObject(birth.value) || birth.value.requestId !== requestId || !isJsonObject(current)) throw corrupt();
  const branch = birth.value.branchId;
  if (current.branchId !== branch) throw corrupt();
  const kind = session.channel.kind;
  if ((kind === 'interactive' || kind === 'workflow') && (typeof branch !== 'string' || branch === '')) throw corrupt();
  if (branch !== undefined && (typeof branch !== 'string' || branch === '')) throw corrupt();
  const index = timelineAt(session.journal, commitSeq, physical);
  const original = fixedPath(session, index, typeof branch === 'string' ? branch : null, commitSeq);
  if (original.seqs !== null && !original.seqs.has(birth.commitSeq)) throw corrupt();
  const input = original.records.get(`input:${requestId}`);
  if (!isJsonObject(input) || input.requestId !== requestId) throw corrupt();
  let boundary = commitSeq;
  if (kind === 'interactive' && input.status === 'included') {
    if (typeof input.turnId !== 'string' || input.turnId === '') throw corrupt();
    const turn = original.records.get(`turn:${input.turnId}`);
    if (!isJsonObject(turn)) throw corrupt();
    if (TERMINAL.has(String(turn.status))) boundary = firstTerminal(session.journal.versions(`turn:${input.turnId}`, { untilSeq: commitSeq }), original.seqs);
  } else if (TERMINAL.has(String(input.status))) boundary = firstTerminal(versions, original.seqs);
  else if (kind === 'interactive' && input.status === 'queued') boundary = birth.commitSeq;
  const snapshot = fixedPath(session, index, original.branchId, boundary);
  let historyHead: string | undefined;
  if (kind === 'interactive') {
    if (snapshot.head === null) throw corrupt();
    historyHead = snapshot.head;
    if (boundary !== commitSeq) {
      const node = index.nodes.get(historyHead);
      if (node?.seq !== boundary) throw corrupt();
    }
  }
  let workflow: unknown;
  if (kind === 'workflow' || kind === 'loop') {
    // Workflow leaves the upper end open. Loop asks for the next admission's
    // birth instead of scanning sibling bodies here.
    const nextBirth = kind === 'loop'
      ? nextAdmittedBirth(session.journal, commitSeq, birth.commitSeq)
      : Infinity;
    const choices = session.journal.versions('workflow', { untilSeq: boundary }).filter(version => version.commitSeq >= birth.commitSeq
      && version.commitSeq < nextBirth && (snapshot.seqs === null || snapshot.seqs.has(version.commitSeq)));
    if (choices.length === 0) throw corrupt();
    workflow = checkedRecord(choices.at(-1)!.value);
    if (kind === 'loop' && (workflow as { round?: number }).round !== checkedRecord(choices[0].value).round) throw corrupt();
  }
  return { snapshot, workflow, historyHead };
}

/** Smallest input birth strictly after `birthSeq` at this physical upper bound.

    A later loop admission always resets the shared checkpoint, so the cut is
    that birth even when this round never settled (the same bound as Python
    `session/inputs.py`). Admissions in one batch share a seq and do not bound
    each other. The first read at a bound still does one `firstCommitSeq` per
    input id visible there; later reads at that bound only binary-search.
    A cold open is a new journal and rebuilds the list. */
function nextAdmittedBirth(journal: Journal, untilSeq: number, birthSeq: number): number {
  const seqs = birthSeqs(journal, untilSeq);
  let low = 0;
  let high = seqs.length;
  while (low < high) {
    const mid = (low + high) >>> 1;
    if (seqs[mid] <= birthSeq) low = mid + 1;
    else high = mid;
  }
  return low === seqs.length ? Infinity : seqs[low];
}

/** Input birth seqs at `untilSeq`, earliest first, each seq once.

    Ids born after the bound are not looked up, so an older page does not
    trace later admissions. The list is not the admission-order cache: that
    one is for paging, and this one stays a scalar index so the first
    projection at a new bound still records each visible input id. A live
    journal keeps the `INPUT_BIRTH_CAPACITY` most recently used bounds; a hit
    moves that bound to newest and returns the same array. A bound that has
    fallen out is derived again and matches this walk. */
function birthSeqs(journal: Journal, untilSeq: number): readonly number[] {
  const cached = bucket(inputBirths, journal, INPUT_BIRTH_CAPACITY);
  const found = cached.get(untilSeq);
  if (found !== undefined) return found;
  const index = ensureAdmission(journal);
  const seqs: number[] = [];
  for (let i = 0; i < index.ids.length; i += 1) {
    if (index.births[i] > untilSeq) break;
    const seq = journal.firstCommitSeq(`${INPUT_PREFIX}${index.ids[i]}`, { untilSeq });
    if (seq !== undefined) seqs.push(seq);
  }
  seqs.sort((left, right) => left - right);
  const unique: number[] = [];
  for (const seq of seqs) {
    if (unique.length === 0 || unique[unique.length - 1] !== seq) unique.push(seq);
  }
  cached.set(untilSeq, unique);
  return unique;
}

function firstTerminal(versions: readonly { commitSeq: number; value: unknown }[], seqs: ReadonlySet<number> | null): number {
  for (const version of versions) {
    if (seqs !== null && !seqs.has(version.commitSeq)) continue;
    if (!isJsonObject(version.value)) throw corrupt();
    if (TERMINAL.has(String(version.value.status))) return version.commitSeq;
  }
  throw corrupt();
}

/** Material-free metadata never expands tool histories. */
function inputProducers(session: Session, physical: ReadonlyMap<string, unknown>, captured: CapturedInput,
  requestId: string, material: FactRead): readonly FactProducer[] {
  const { snapshot } = captured;
  if (session.channel.kind === 'interactive') {
    const main = snapshot.records.get('conversation');
    if (!isJsonObject(main) || typeof main.conversationId !== 'string') throw corrupt();
    return material.historyProducers(snapshot, main.conversationId);
  }
  if (session.channel.kind !== 'workflow' && session.channel.kind !== 'loop') return [];
  const refs: string[] = [];
  for (const [id, root] of snapshot.records) {
    if (!id.startsWith('conversation:investigation:') || !isJsonObject(root) || root.parent != null) continue;
    refs.push(id);
  }
  // Every root of this request shares branchId and this page upper, so the
  // original path is one snapshot. Ownership is still decided per root.
  if (refs.length === 0) return [];
  let shared;
  try {
    shared = materializeRequestPath(session, physical, snapshot.untilCommit, requestId);
  } catch (error) {
    if (!(error instanceof ServiceError) || error.code !== 'investigation-forbidden') throw error;
    return [];
  }
  const producers = new Map<string, FactProducer>();
  for (const id of refs) {
    try {
      const origin = captureInvestigation(session, physical, snapshot.untilCommit, { requestId, investigationRef: id }, shared);
      for (const entry of selectFactCalls(origin.snapshot.records, origin.scope)) {
        producers.set(entry.call.callRef, { snapshot: origin.snapshot, ...entry });
      }
    } catch (error) {
      if (!(error instanceof ServiceError) || error.code !== 'investigation-forbidden') throw error;
    }
  }
  return [...producers.values()];
}
