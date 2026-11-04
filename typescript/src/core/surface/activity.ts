/** Session activity: committed input stages, frozen requests and local previews.

    Pure projection over one fixed records snapshot plus the caller's runtime
    summary. The committed facts give every input's stage and every frozen
    request with its attempt state; the summary only separates a live dispatch
    (`running`) from an orphaned one (`unknown`) and carries the previews this
    process still holds. Nothing here starts, resumes, authorizes or writes:
    the session layer fixes the snapshot, checks the current read right and
    wires the watch stream around this function.

    An input's stage is its committed status. An interactive input record only
    carries its delivery (`queued`/`included`/`discarded`), so the turn it
    started supplies the progress: a running turn reads as `accepted`, like the
    admitted inputs of the other channels, and its settled status is the stage.

    A request's purpose and conversation are not projected here yet: the
    frozen request now carries both (see [core/model](../model/README.md)),
    but this projection still publishes only identity and committed status, so
    its shape stays what its callers already read. Adding them is a read-path
    change (F11-2), never something a projection may guess from a neighbouring
    record. */

import { loadTurns } from '../conversation/turn.js';
import type { TurnRecord, TurnStatus } from '../conversation/turn.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import { ServiceError } from '../../errors/serviceError.js';
import { clone, isJsonObject } from '../../util/json.js';

/** Journal id prefix of one committed input record. */
const INPUT_PREFIX = 'input:';
/** Journal id prefix of one frozen request record. */
const REQUEST_PREFIX = 'request:';
/** Journal id of the one session identity record. */
const SESSION_KEY = 'session';

/** Statuses an admitted input record carries on its own; a turn carries the interactive ones. */
const ADMITTED_STAGES: readonly string[] = ['accepted', 'completed', 'failed', 'cancelled', 'blocked'];
/** Attempt statuses a committed attempt may carry. */
const ATTEMPT_STATUSES: readonly string[] = ['pending', 'succeeded', 'failed'];

/** Every stage one input reads as: a dispatched input is `accepted`, not running. */
export type InputStage = 'accepted' | 'queued' | 'blocked' | 'completed' | 'failed' | 'cancelled' | 'discarded';

/** The committed state of one frozen request: settled, in flight, orphaned or not dispatched. */
export type RequestStage = 'pending' | 'running' | 'unknown' | 'completed' | 'failed';

/** One committed input's stage; `turnId` appears only when a turn carries it. */
export type ActivityInput = { requestId: string; status: InputStage; turnId?: string };

/** One frozen request with the committed state of its attempt. */
export type ActivityRequest = { requestRef: string; status: RequestStage };

/** One in-process preview bound to the request and attempt it belongs to. */
export type ActivityPreview = {
  requestRef: string;
  attempt: number;
  conversationId: string | null;
  turnId: string | null;
  blocks: readonly unknown[];
};

/** The live-dispatch slice of one caller's runtime summary.

    A summary is the caller's own live facts object; each projection names the
    slice it reads, so one summary serves several reads. `ready` and `blocked`
    belong to the session summary (`sessionView`) and are not duplicated here. */
export type ActivityRuntime = {
  /** Request refs with a live dispatch; a pending attempt not listed is orphaned. */
  readonly activeRequests?: readonly string[];
  /** Previews this process still holds, each bound to its request and attempt. */
  readonly partials?: readonly unknown[];
};

/** The activity of one fixed commit boundary: inputs, requests, current previews. */
export type SessionActivity = {
  sessionId: string;
  commitSeq: number;
  inputs: ActivityInput[];
  requests: ActivityRequest[];
  partials: ActivityPreview[];
};

/** The stage one turn status projects to; an open turn is admitted work. */
const TURN_STAGES: Readonly<Record<TurnStatus, InputStage>> = {
  running: 'accepted',
  completed: 'completed',
  failed: 'failed',
  cancelled: 'cancelled',
  blocked: 'blocked',
};

/** The attempt state one request status reads; only its identity and outcome matter here. */
type AttemptState = { number: number; status: 'pending' | 'succeeded' | 'failed' };

/** One committed attempt form before its identity's journal-key forms are resolved. */
type AttemptForm = { id: string; requestRef: string; number: number; value: Record<string, unknown>; state: AttemptState };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** A positive safe integer: attempt numbers take exactly this shape. */
function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
}

/** Project the activity of one fixed commit boundary.

    `inputs` is the per-input stage section of the read, `requests` the frozen
    requests with their committed attempt state, and `partials` the previews
    still bound to a pending attempt. The conversation section of the activity
    contract needs turn-level status and call counters this records layer does
    not carry yet, so it is not derived here. */
export function sessionActivity(records: ReadonlyMap<string, unknown>, commitSeq: number, runtime?: ActivityRuntime): SessionActivity {
  const turns = loadTurns(records);
  const attempts = attemptsOf(records);
  return {
    sessionId: sessionIdOf(records),
    commitSeq,
    inputs: inputsOf(records, turns),
    requests: requestsOf(records, attempts, runtime),
    partials: partialsOf(records, attempts, runtime),
  };
}

/** The committed session identity every read echoes; a snapshot without one is damaged. */
function sessionIdOf(records: ReadonlyMap<string, unknown>): string {
  const record = records.get(SESSION_KEY);
  if (!isJsonObject(record) || typeof record.sessionId !== 'string' || typeof record.channel !== 'string') throw corrupt();
  return record.sessionId;
}

/** Every committed input's stage, in journal-key order. */
function inputsOf(records: ReadonlyMap<string, unknown>, turns: ReadonlyMap<string, TurnRecord>): ActivityInput[] {
  const inputs: ActivityInput[] = [];
  for (const key of sortedKeys(records, INPUT_PREFIX)) {
    inputs.push(inputStage(key.slice(INPUT_PREFIX.length), records.get(key), turns));
  }
  return inputs;
}

/** One input stage; a record whose id or status disagrees with itself is damage.

    An `included` input is bound to its turn, so its stage comes from that turn
    record — addressed by the `turnId` the input carries, never by the input's
    own id: one turn may carry several inputs. */
function inputStage(requestId: string, value: unknown, turns: ReadonlyMap<string, TurnRecord>): ActivityInput {
  if (requestId === '' || !isJsonObject(value) || value.requestId !== requestId) throw corrupt();
  const status = value.status;
  if (status === 'queued' || status === 'discarded') return { requestId, status };
  if (status === 'included') return turnStage(requestId, value, turns);
  if (typeof status === 'string' && ADMITTED_STAGES.includes(status)) return { requestId, status: status as InputStage };
  throw corrupt();
}

/** The stage of an interactive input: its turn carries the progress, so a missing turn is damage. */
function turnStage(requestId: string, input: Record<string, unknown>, turns: ReadonlyMap<string, TurnRecord>): ActivityInput {
  const turnId = input.turnId;
  if (typeof turnId !== 'string' || turnId === '') throw corrupt();
  const turn = turns.get(turnId);
  if (turn === undefined) throw corrupt();
  return { requestId, status: TURN_STAGES[turn.status], turnId: turn.turnId };
}

/** One entry per frozen request, in journal-key order. */
function requestsOf(records: ReadonlyMap<string, unknown>, attempts: ReadonlyMap<string, readonly AttemptState[]>, runtime: ActivityRuntime | undefined): ActivityRequest[] {
  const active = activeRequests(runtime);
  const requests: ActivityRequest[] = [];
  for (const key of sortedKeys(records, REQUEST_PREFIX)) {
    const requestRef = key.slice(REQUEST_PREFIX.length);
    if (requestRef === '' || !isJsonObject(records.get(key))) throw corrupt();
    requests.push({ requestRef, status: requestStage(latestOf(attempts.get(requestRef)), active.has(requestRef)) });
  }
  return requests;
}

/** The newest attempt of one request; a retry's higher ordinal is the current one. */
function latestOf(attempts: readonly AttemptState[] | undefined): AttemptState | undefined {
  let latest: AttemptState | undefined;
  for (const attempt of attempts ?? []) if (latest === undefined || attempt.number > latest.number) latest = attempt;
  return latest;
}

/** The committed status of one frozen request.

    A settled attempt is its own outcome. A pending one is `running` only while
    the runtime summary lists its dispatch; an orphaned one reads as `unknown`
    rather than a guessed running or failed. A request without an attempt has
    not been dispatched yet. */
function requestStage(attempt: AttemptState | undefined, active: boolean): RequestStage {
  if (attempt === undefined) return 'pending';
  if (attempt.status === 'succeeded') return 'completed';
  if (attempt.status === 'failed') return 'failed';
  return active ? 'running' : 'unknown';
}

/** Committed attempts by request reference; one naming no frozen request is damage.

    The journal id carries the attempt ordinal, and a retry keeps both records,
    so one request can own several attempts. A legacy id leaves the ordinal to
    the record. When both key forms of one identity are present, the shared
    resolver keeps the authoritative one, so a superseded pending half never
    reaches the request status or a preview binding. */
function attemptsOf(records: ReadonlyMap<string, unknown>): ReadonlyMap<string, readonly AttemptState[]> {
  const forms: AttemptForm[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith(ATTEMPT_PREFIX)) continue;
    const identity = parseAttemptKey(key);
    if (identity === null || !isJsonObject(value)) throw corrupt();
    const number = value.number;
    if (!isCount(number) || !ATTEMPT_STATUSES.includes(value.status as string)) throw corrupt();
    if (identity.number !== null && identity.number !== number) throw corrupt();
    if (!records.has(`${REQUEST_PREFIX}${identity.requestRef}`)) throw corrupt();
    forms.push({ id: key, requestRef: identity.requestRef, number, value, state: { number, status: value.status as AttemptState['status'] } });
  }
  const attempts = new Map<string, AttemptState[]>();
  for (const form of uniqueAttemptForms(forms)) {
    const states = attempts.get(form.requestRef) ?? [];
    states.push(form.state);
    attempts.set(form.requestRef, states);
  }
  return attempts;
}

/** Current in-process previews, bound to their request and attempt.

    A preview is delivered only for an attempt this snapshot still shows as
    pending: retry, cancel, failure and close all drop it, and a fixed snapshot
    never resurrects one. A preview naming a request or attempt outside this
    boundary cannot be delivered against it either. */
function partialsOf(records: ReadonlyMap<string, unknown>, attempts: ReadonlyMap<string, readonly AttemptState[]>, runtime: ActivityRuntime | undefined): ActivityPreview[] {
  const pending = pendingAttempts(attempts);
  const partials: ActivityPreview[] = [];
  for (const entry of section(runtime, 'partials')) {
    const preview = previewOf(entry);
    if (!records.has(`${REQUEST_PREFIX}${preview.requestRef}`)) continue;
    if (pending.get(preview.requestRef)?.has(preview.attempt) !== true) continue;
    partials.push(preview);
  }
  return partials;
}

/** The attempt numbers each request still has pending, by request reference. */
function pendingAttempts(attempts: ReadonlyMap<string, readonly AttemptState[]>): ReadonlyMap<string, ReadonlySet<number>> {
  const pending = new Map<string, Set<number>>();
  for (const [requestRef, states] of attempts) {
    for (const attempt of states) {
      if (attempt.status !== 'pending') continue;
      const numbers = pending.get(requestRef) ?? new Set<number>();
      numbers.add(attempt.number);
      pending.set(requestRef, numbers);
    }
  }
  return pending;
}

/** One runtime preview: its binding is checked, its content copied verbatim.

    `conversationId`/`turnId` stay null when the caller did not name them: this
    projection publishes no per-request conversation to fall back on, and a
    guessed identity would attribute a preview to work it does not belong to. */
function previewOf(value: unknown): ActivityPreview {
  if (!isJsonObject(value)) throw new ServiceError('invalid-input');
  const { requestRef, attempt, blocks } = value;
  if (typeof requestRef !== 'string' || requestRef === '' || !isCount(attempt) || !Array.isArray(blocks)) {
    throw new ServiceError('invalid-input');
  }
  return {
    requestRef,
    attempt,
    conversationId: namedIdentity(value.conversationId),
    turnId: namedIdentity(value.turnId),
    blocks: clone(blocks),
  };
}

/** One identity the caller supplied; absent stays absent instead of being invented. */
function namedIdentity(value: unknown): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== 'string') throw new ServiceError('invalid-input');
  return value;
}

/** One request-reference section of the runtime summary; an absent section is empty. */
function activeRequests(runtime: ActivityRuntime | undefined): ReadonlySet<string> {
  return new Set(section(runtime, 'activeRequests') as readonly string[]);
}

/** One section of the caller's summary; a missing one narrows nothing and is not an error. */
function section(runtime: ActivityRuntime | undefined, name: keyof ActivityRuntime): readonly unknown[] {
  const value = runtime?.[name];
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new ServiceError('invalid-input');
  return value;
}

/** Every journal key of one kind, in code-unit order.

    Record ids are the journal's ASCII id shape, so this order is the byte order
    the other surface sorts by. A `Map` keeps insertion order instead, which a
    snapshot narrowed by its caller would otherwise expose. */
function sortedKeys(records: ReadonlyMap<string, unknown>, prefix: string): readonly string[] {
  const keys: string[] = [];
  for (const key of records.keys()) if (key.startsWith(prefix)) keys.push(key);
  return keys.sort();
}
