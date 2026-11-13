/** Find one input at its original native versions with current material authority. */
import { inputView } from '../core/surface/inputs.js';
import type { InputView } from '../core/surface/inputs.js';
import { selectFactCalls } from '../core/surface/factScope.js';
import { publicDiagnostics } from '../core/model/attempt.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedRecord } from '../records/checkpoint.js';
import { checkedTimeline } from '../records/timeline.js';
import type { Journal } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';
import { captureFactScope, path } from './facts.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import type { HistorySnapshot } from './history.js';
import { validateInput } from './input.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

const TERMINAL = new Set(['completed', 'failed', 'cancelled', 'discarded']);
const corrupt = () => new ServiceError('corrupt-session', 503);
type CapturedInput = { snapshot: HistorySnapshot; workflow?: unknown; historyHead?: string };

export function findInput(session: Session, requestId: string): InputView | null {
  validateInput(requestId, 'read');
  requireMetadataOpen(session);
  const commitSeq = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: commitSeq });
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

/** Prepare a fixed input and its material set without invoking host callbacks. */
export function prepareInput(session: Session, physical: ReadonlyMap<string, unknown>, commitSeq: number, requestId: string,
  runtime: ReturnType<typeof drivingRuntime>, material: FactRead): PreparedInput {
  let view: InputView | null = null;
  let producers: readonly FactProducer[] = [];
  let history: HistorySnapshot | null = null;
  if (physical.has(`input:${requestId}`)) {
    const captured = capture(session, physical, commitSeq, requestId);
    history = captured.snapshot;
    const birth = session.journal.versions('session', { untilSeq: commitSeq })[0]?.value;
    if (!isJsonObject(birth) || typeof birth.contentVersion !== 'string' || birth.contentVersion === '') throw corrupt();
    view = inputView(captured.snapshot.records, commitSeq, requestId, {
      contentVersion: birth.contentVersion, runtime,
      workflow: captured.workflow, historyHead: captured.historyHead,
    });
    if (view !== null && hasMaterial(view)) producers = inputProducers(session, physical, captured, requestId, material);
  }
  return { view, producers, history };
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
  const index = checkedTimeline(physical);
  const original = path(session, index, typeof branch === 'string' ? branch : null, commitSeq);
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
  const snapshot = path(session, index, original.branchId, boundary);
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
      ? nextAdmittedBirth(session.journal, physical, commitSeq, birth.commitSeq)
      : Infinity;
    const choices = session.journal.versions('workflow', { untilSeq: boundary }).filter(version => version.commitSeq >= birth.commitSeq
      && version.commitSeq < nextBirth && (snapshot.seqs === null || snapshot.seqs.has(version.commitSeq)));
    if (choices.length === 0) throw corrupt();
    workflow = checkedRecord(choices.at(-1)!.value);
    if (kind === 'loop' && (workflow as { round?: number }).round !== checkedRecord(choices[0].value).round) throw corrupt();
  }
  return { snapshot, workflow, historyHead };
}

/** Ordered input birth seqs at one published upper bound, rebuilt on a new journal. */
const inputBirths = new WeakMap<Journal, Map<number, readonly number[]>>();

/** Smallest input birth strictly after `birthSeq` at this physical upper bound.

    A later loop admission always resets the shared checkpoint, so the cut is
    that birth even when this round never settled (the same bound as Python
    `session/inputs.py`). Admissions in one batch share a seq and do not bound
    each other. The ordered seqs for one `(journal, untilSeq)` are derived from
    already published commits — one scalar lookup per input id — and reused for
    later reads and pages at that bound. A cold open is a new journal and
    rebuilds the list. Callers pass the full prefix snapshot at `untilSeq`. */
function nextAdmittedBirth(journal: Journal, physical: ReadonlyMap<string, unknown>, untilSeq: number, birthSeq: number): number {
  const seqs = birthSeqs(journal, physical, untilSeq);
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

    The first read at a bound still walks every key of the caller's full prefix
    snapshot — all records, not only inputs — then one scalar lookup per input
    id. Later reads at that bound, including another input and a later page,
    reuse the list. This is not a full split from the record count: that one
    walk is O(records at the bound), and each projection still snapshots its
    own path. */
function birthSeqs(journal: Journal, physical: ReadonlyMap<string, unknown>, untilSeq: number): readonly number[] {
  let cached = inputBirths.get(journal);
  const found = cached?.get(untilSeq);
  if (found !== undefined) return found;
  const seqs: number[] = [];
  for (const id of physical.keys()) {
    if (!id.startsWith('input:')) continue;
    const seq = journal.firstCommitSeq(id, { untilSeq });
    if (seq !== undefined) seqs.push(seq);
  }
  seqs.sort((left, right) => left - right);
  const unique: number[] = [];
  for (const seq of seqs) {
    if (unique.length === 0 || unique[unique.length - 1] !== seq) unique.push(seq);
  }
  if (cached === undefined) {
    cached = new Map();
    inputBirths.set(journal, cached);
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
  const producers = new Map<string, FactProducer>();
  for (const [id, root] of snapshot.records) {
    if (!id.startsWith('conversation:investigation:') || !isJsonObject(root) || root.parent != null) continue;
    try {
      const origin = captureFactScope(session, physical, snapshot.untilCommit, { requestId, investigationRef: id });
      for (const entry of selectFactCalls(origin.snapshot.records, origin.scope)) {
        producers.set(entry.call.callRef, { snapshot: origin.snapshot, ...entry });
      }
    } catch (error) {
      if (!(error instanceof ServiceError) || error.code !== 'investigation-forbidden') throw error;
    }
  }
  return [...producers.values()];
}
