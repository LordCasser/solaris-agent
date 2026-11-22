/** Activity over one fixed records snapshot and plain local dispatch identities.
 * No Session dependency, I/O, authorization, clock or execution belongs here.
 */
import { manualOwner } from './usageScope.js';
import { loadTurns } from '../conversation/turn.js';
import type { TurnRecord } from '../conversation/turn.js';
import { parseRecallLink } from '../model/request.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import { INVESTIGATION_PREFIX } from '../../records/checkpoint.js';
import { ServiceError } from '../../errors/serviceError.js';
import { clone, isJsonObject } from '../../util/json.js';

const INPUT_PREFIX = 'input:';
const REQUEST_PREFIX = 'request:';
const SESSION_KEY = 'session';
const CHILD_PREFIX = 'conversation:child:';
const ATTEMPT_STATUSES: readonly string[] = ['pending', 'succeeded', 'failed', 'cancelled'];
const INPUT_STATUSES: readonly string[] = ['accepted', 'completed', 'failed', 'cancelled', 'blocked', 'included', 'queued', 'pending', 'discarded'];
const SETTLED: readonly string[] = ['completed', 'failed', 'cancelled'];

export type RequestStage = 'pending' | 'running' | 'unknown' | 'completed' | 'failed' | 'cancelled';
export type ActivityRequest = { requestRef: string; origin: string; purpose: string; status: RequestStage; conversationId: string | null };
export type ActivityConversation = {
  conversationId: string;
  parentConversationId: string | null;
  turnId: string | null;
  generation: number;
  status: 'idle' | 'working' | 'blocked' | 'completed' | 'failed' | 'cancelled';
  activity: 'idle' | 'model' | 'tool' | 'waiting';
  modelCalls: number;
  toolCalls: number;
  lastEventAt: string | null;
  investigationRef?: string;
};
export type ActivityPreview = {
  requestRef: string;
  attempt: number;
  conversationId: string | null;
  turnId: string | null;
  blocks: readonly unknown[];
};
/** Each section contains actual local identities, never status overrides. */
export type ActivityRuntime = {
  readonly activeRequests?: readonly string[];
  readonly activeToolCalls?: readonly string[];
  readonly activeTurns?: readonly string[];
  readonly partials?: readonly unknown[];
};
export type ActivityView = {
  sessionId: string;
  commitSeq: number;
  conversations: ActivityConversation[];
  requests: ActivityRequest[];
  partials?: ActivityPreview[];
};
type AttemptState = { number: number; status: 'pending' | 'succeeded' | 'failed' | 'cancelled'; value: Record<string, unknown> };
type AttemptForm = { id: string; requestRef: string; number: number; value: Record<string, unknown>; state: AttemptState };
type Owner = { submissionId: string; turnId: string | null; conversationKey: string | null };
type RequestFact = { view: ActivityRequest; owner: Owner | { submissionId: null; turnId: null; conversationKey: string }; ownerFinished: boolean; value: Record<string, unknown> };
type ConversationFact = { key: string; value: Record<string, unknown>; turnId: string | null; inputId: string | null; status: string; generation: number; parent: string | null };

function corrupt(): ServiceError { return new ServiceError('corrupt-session', 503); }
function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || value === '') throw corrupt();
  return value;
}
function object(value: unknown): Record<string, unknown> {
  if (!isJsonObject(value)) throw corrupt();
  return value;
}

/** The caller fixes the branch/path before projecting; scope is an actual id. */
export function sessionActivity(records: ReadonlyMap<string, unknown>, commitSeq: number, runtime?: ActivityRuntime, conversationId?: string): ActivityView {
  if (conversationId !== undefined && (typeof conversationId !== 'string' || conversationId === '')) {
    throw new ServiceError('invalid-activity-scope', 400);
  }
  const sessionId = sessionIdOf(records);
  const turns = loadTurns(records);
  const inputs = inputsOf(records, turns);
  const attempts = attemptsOf(records);
  const active = {
    requests: identities(runtime, 'activeRequests'),
    calls: identities(runtime, 'activeToolCalls'),
    turns: identities(runtime, 'activeTurns'),
  };
  const facts = conversationsOf(records, inputs, turns);
  const requests = requestsOf(records, attempts, active.requests, inputs, turns);
  const loopInput = loopInputOf(records, inputs);
  const visible = facts.filter(fact => loopInput === undefined || fact.inputId === loopInput);
  const conversations = visible.map(fact => conversationView(records, fact, requests, attempts, active));
  if (conversationId !== undefined && !conversations.some(row => row.conversationId === conversationId)) {
    throw new ServiceError('conversation-not-found', 404);
  }
  const selected = requests.filter(fact => (loopInput === undefined || fact.owner.submissionId === loopInput)
    && (conversationId === undefined || fact.view.conversationId === conversationId));
  const view: ActivityView = {
    sessionId, commitSeq,
    conversations: conversations.filter(row => conversationId === undefined || row.conversationId === conversationId),
    requests: selected.map(fact => fact.view),
  };
  const partials = partialsOf(records, attempts, runtime, selected);
  if (partials.length > 0) view.partials = partials;
  return view;
}

/** The committed session identity every read echoes; a snapshot without one is damaged. */
function sessionIdOf(records: ReadonlyMap<string, unknown>): string {
  const record = records.get(SESSION_KEY);
  if (!isJsonObject(record) || typeof record.sessionId !== 'string' || typeof record.channel !== 'string') throw corrupt();
  return record.sessionId;
}

/** Only included inputs identify main turns; child turns never enter this index. */
function inputsOf(records: ReadonlyMap<string, unknown>, turns: ReadonlyMap<string, TurnRecord>): Map<string, Record<string, unknown>> {
  const inputs = new Map<string, Record<string, unknown>>();
  for (const [key, raw] of records) {
    if (!key.startsWith(INPUT_PREFIX)) continue;
    const value = object(raw);
    const id = key.slice(INPUT_PREFIX.length);
    if (id === '' || value.requestId !== id || !INPUT_STATUSES.includes(value.status as string)) throw corrupt();
    if ((value.status === 'included' || value.status === 'pending') && !turns.has(text(value.turnId))) throw corrupt();
    if (value.status === 'discarded' && value.turnId !== undefined) text(value.turnId);
    inputs.set(id, value);
  }
  return inputs;
}

function conversationsOf(records: ReadonlyMap<string, unknown>, inputs: ReadonlyMap<string, Record<string, unknown>>, turns: ReadonlyMap<string, TurnRecord>): ConversationFact[] {
  const facts: ConversationFact[] = [];
  const main = records.get('conversation');
  if (main !== undefined) {
    const value = object(main);
    text(value.conversationId);
    const mainTurns = [...new Set([...inputs.values()].filter(input => input.status === 'included').map(input => text(input.turnId)))];
    const selected = [...mainTurns].reverse().find(id => ['running', 'blocked'].includes(turns.get(id)!.status)) ?? mainTurns.at(-1);
    const turn = selected === undefined ? undefined : turns.get(selected);
    facts.push({ key: 'conversation', value, turnId: turn?.turnId ?? null, inputId: turn?.requestId ?? null,
      status: turn?.status ?? 'idle', generation: 0, parent: null });
  }
  for (const key of sortedKeys(records, 'conversation:')) {
    if (!key.startsWith(INVESTIGATION_PREFIX) && !key.startsWith(CHILD_PREFIX)) throw corrupt();
    const value = object(records.get(key));
    if (value.key !== key) throw corrupt();
    const turnId = text(value.turnId);
    text(value.conversationId);
    if (key.startsWith(CHILD_PREFIX)) {
      const parent = object(value.parent);
      text(parent.conversationKey);
      text(parent.turnId);
      if (!isCount(value.generation) || !['working', 'completed', 'failed', 'cancelled', 'blocked'].includes(value.status as string)) throw corrupt();
      const inputId = text(value.requestId);
      if (!inputs.has(inputId)) throw corrupt();
      facts.push({ key, value, turnId, inputId, status: value.status as string, generation: value.generation,
        parent: text(parent.conversationId) });
    } else {
      if (value.parent !== undefined && value.parent !== null) throw corrupt();
      text(value.configuration);
      const inputId = opening(records, text(value.conversationId), turnId);
      if (!inputs.has(inputId)) throw corrupt();
      const checkpoint = records.get('workflow');
      const entries = isJsonObject(checkpoint) && isJsonObject(checkpoint.investigations) ? Object.values(checkpoint.investigations) : [];
      const entry = entries.find(entry => isJsonObject(entry) && entry.conversationKey === key);
      let status = inputs.get(inputId)!.status as string;
      if (isJsonObject(entry)) {
        if (!['active', 'completed', 'failed'].includes(entry.status as string)) throw corrupt();
        status = entry.status === 'active' ? 'working' : entry.status === 'failed' && entry.code === 'cancelled' ? 'cancelled' : entry.status as string;
      } else if (!SETTLED.includes(status) && status !== 'blocked') throw corrupt();
      // A durable owner stop/checkpoint also settles an investigation still marked active.
      const ownerStatus = inputs.get(inputId)!.status as string;
      if (status === 'working' && (SETTLED.includes(ownerStatus) || ownerStatus === 'blocked')) status = ownerStatus;
      facts.push({ key, value, turnId, inputId, status, generation: 0, parent: null });
    }
  }
  const ids = facts.map(fact => text(fact.value.conversationId));
  if (new Set(ids).size !== ids.length) throw corrupt();
  return facts;
}

/** Physical opening identity proves id/turn, never the logical investigation key. */
function opening(records: ReadonlyMap<string, unknown>, conversationId: string, turnId: string): string {
  const message = object(records.get(`message:${conversationId}:1`));
  if (message.index !== 1 || message.turnId !== turnId) throw corrupt();
  return text(message.requestId);
}

function ownerOf(records: ReadonlyMap<string, unknown>, requestRef: string, value: Record<string, unknown>, inputs: ReadonlyMap<string, Record<string, unknown>>, seen = new Set<string>()): Owner {
  if (seen.has(requestRef)) throw corrupt();
  seen.add(requestRef);
  const owner = object(value.owner);
  const submissionId = text(owner.submissionId);
  if (!inputs.has(submissionId)) throw corrupt();
  if ((owner.turnId === undefined) !== (owner.conversationKey === undefined)) throw corrupt();
  const identity: Owner = { submissionId, turnId: owner.turnId === undefined ? null : text(owner.turnId),
    conversationKey: owner.conversationKey === undefined ? null : text(owner.conversationKey) };
  if (value.purpose === 'summary' || value.summaryFor !== undefined) {
    if (value.purpose !== 'summary') throw corrupt();
    const originalRef = text(value.summaryFor);
    const original = ownerOf(records, originalRef, object(records.get(`${REQUEST_PREFIX}${originalRef}`)), inputs, seen);
    if (identity.submissionId !== original.submissionId || identity.turnId !== original.turnId
      || identity.conversationKey !== original.conversationKey) throw corrupt();
  }
  if (value.purpose === 'recall' || value.recallFor !== undefined) {
    if (value.purpose !== 'recall') throw corrupt();
    const link = parseRecallLink(value.recallFor);
    const source = object(records.get(`${REQUEST_PREFIX}${link.answerRef}`));
    if (source.purpose !== 'answer') throw corrupt();
    const original = ownerOf(records, link.answerRef, source, inputs, seen);
    if (identity.submissionId !== original.submissionId || identity.turnId !== original.turnId
      || identity.conversationKey !== original.conversationKey) throw corrupt();
    const call = object(records.get(`call:${link.callRef}`));
    if (call.callRef !== link.callRef || call.turnId !== identity.turnId || call.requestId !== identity.submissionId) throw corrupt();
  }
  return identity;
}

function requestConversation(records: ReadonlyMap<string, unknown>, owner: Owner, inputs: ReadonlyMap<string, Record<string, unknown>>, turns: ReadonlyMap<string, TurnRecord>): string | null {
  if (owner.conversationKey === null) return null;
  const value = object(records.get(owner.conversationKey));
  if (owner.conversationKey === 'conversation') {
    const input = inputs.get(owner.submissionId)!;
    if (input.status !== 'included' || input.turnId !== owner.turnId || !turns.has(owner.turnId!)) throw corrupt();
    return text(value.conversationId);
  }
  if (value.key !== owner.conversationKey) throw corrupt();
  if (value.turnId === owner.turnId) {
    const id = text(value.conversationId);
    if (owner.conversationKey.startsWith(INVESTIGATION_PREFIX)) {
      if (opening(records, id, owner.turnId!) !== owner.submissionId) throw corrupt();
    } else if (!owner.conversationKey.startsWith(CHILD_PREFIX) || value.requestId !== owner.submissionId) throw corrupt();
    return id;
  }
  if (!owner.conversationKey.startsWith(INVESTIGATION_PREFIX)) throw corrupt();
  // Recovery replaced the root under the same key. Match its old physical
  // opening and any frozen child-parent edge; never rebind to latest id/turn.
  const candidates = new Set<string>();
  for (const [key, message] of records) {
    if (!key.startsWith('message:') || !key.endsWith(':1') || !isJsonObject(message)) continue;
    if (message.index === 1 && message.turnId === owner.turnId && message.requestId === owner.submissionId) {
      candidates.add(key.slice('message:'.length, -2));
    }
  }
  if (candidates.size !== 1) throw corrupt();
  const id = [...candidates][0];
  for (const [key, child] of records) {
    if (!key.startsWith(CHILD_PREFIX) || !isJsonObject(child) || !isJsonObject(child.parent)) continue;
    const parent = child.parent;
    if (parent.conversationKey === owner.conversationKey && parent.turnId === owner.turnId
      && (parent.conversationId !== id || child.requestId !== owner.submissionId)) throw corrupt();
  }
  return id;
}

/** One original turn's canonical input and the real conversation owning it. */
export type TurnBinding = { readonly submissionId: string; readonly conversationId: string };

/** Activity-visible turns with their original ownership, plus this round's ids.

    Tool metadata must select the same round activity shows, and must not read a
    latest root, a key prefix or a scope-filtered empty list as ownership. The
    frozen request owners, opening metadata and child-parent edges are checked
    here, so a later projection only narrows by an already-proven identity. */
export function visibleTurnBindings(records: ReadonlyMap<string, unknown>): {
  sessionId: string;
  bindings: ReadonlyMap<string, TurnBinding>;
  visible: ReadonlySet<string>;
} {
  const sessionId = sessionIdOf(records);
  const turns = loadTurns(records);
  const inputs = inputsOf(records, turns);
  const facts = conversationsOf(records, inputs, turns);
  const loopInput = loopInputOf(records, inputs);
  const visible = new Set(facts.filter(fact => loopInput === undefined || fact.inputId === loopInput)
    .map(fact => text(fact.value.conversationId)));
  const bindings = new Map<string, TurnBinding>();
  for (const key of sortedKeys(records, REQUEST_PREFIX)) {
    const requestRef = text(key.slice(REQUEST_PREFIX.length));
    const value = object(records.get(key));
    if (value.origin === 'manual-compaction') { manualOwner(records, requestRef, value); continue; }
    const owner = ownerOf(records, requestRef, value, inputs);
    const conversationId = requestConversation(records, owner, inputs, turns);
    if (owner.turnId === null) {
      if (conversationId !== null) throw corrupt();
      continue;
    }
    if (conversationId === null) throw corrupt();
    const canonical = openingInput(inputs, turns, owner);
    const prior = bindings.get(owner.turnId);
    if (prior !== undefined && (prior.submissionId !== canonical || prior.conversationId !== conversationId)) throw corrupt();
    bindings.set(owner.turnId, { submissionId: canonical, conversationId });
  }
  return { sessionId, bindings, visible };
}

/** The input that opened one turn: the only input a call there can claim.

    A main turn records it in its own turn record. Program and child
    conversations keep no separate turn record, so the frozen owner that
    `requestConversation` just proved already carries the opening input. */
function openingInput(inputs: ReadonlyMap<string, Record<string, unknown>>, turns: ReadonlyMap<string, TurnRecord>, owner: Owner): string {
  if (owner.turnId === null) throw corrupt();
  if (owner.conversationKey !== 'conversation') return owner.submissionId;
  const turn = turns.get(owner.turnId);
  if (turn === undefined) throw corrupt();
  const canonical = text(turn.requestId);
  const input = inputs.get(canonical);
  if (input === undefined || input.status !== 'included' || input.turnId !== owner.turnId) throw corrupt();
  return canonical;
}

function requestsOf(records: ReadonlyMap<string, unknown>, attempts: ReadonlyMap<string, readonly AttemptState[]>, active: ReadonlySet<string>, inputs: ReadonlyMap<string, Record<string, unknown>>, turns: ReadonlyMap<string, TurnRecord>): RequestFact[] {
  const requests: RequestFact[] = [];
  for (const key of sortedKeys(records, REQUEST_PREFIX)) {
    const requestRef = text(key.slice(REQUEST_PREFIX.length));
    const value = object(records.get(key));
    if (value.origin === 'manual-compaction') {
      const manual = manualOwner(records, requestRef, value);
      const op = object(records.get(`compaction-op:${manual.operationId}`));
      const stopped = op.status === 'cancelled';
      const ownerFinished = op.status !== 'pending' && op.status !== 'blocked';
      requests.push({ value, owner: { submissionId: null, turnId: null, conversationKey: manual.conversationKey }, ownerFinished,
        view: { requestRef, origin: value.origin, purpose: 'summary', conversationId: 'main',
          status: requestStage(attempts.get(requestRef), active.has(requestRef) && !ownerFinished, stopped, value) } });
      continue;
    }
    const owner = ownerOf(records, requestRef, value, inputs);
    const conversationId = requestConversation(records, owner, inputs, turns);
    const input = inputs.get(owner.submissionId)!;
    const turn = owner.turnId === null ? undefined : turns.get(owner.turnId);
    const conversation = owner.conversationKey === null ? undefined : records.get(owner.conversationKey);
    const stop = records.get('stop');
    const stopped = ['cancelled', 'discarded'].includes(input.status as string) || turn?.status === 'cancelled'
      || (isJsonObject(stop) && stop.status === 'cancelled' && stop.requestId === owner.submissionId)
      || (isJsonObject(conversation) && conversation.turnId === owner.turnId && conversation.status === 'cancelled');
    const ownerFinished = stopped || SETTLED.includes(input.status as string) || input.status === 'discarded'
      || (turn !== undefined && SETTLED.includes(turn.status))
      || (isJsonObject(conversation) && conversation.turnId === owner.turnId && SETTLED.includes(conversation.status as string));
    const latest = latestOf(attempts.get(requestRef));
    const invalidated = latest !== undefined && (latest.status === 'cancelled' || records.has(`interrupt:${requestRef}:${latest.number}`));
    requests.push({ owner, ownerFinished, value, view: { requestRef, origin: text(value.origin), purpose: text(value.purpose),
      status: requestStage(attempts.get(requestRef), active.has(requestRef) && !ownerFinished, stopped || invalidated, value), conversationId } });
  }
  return requests;
}

function latestOf(attempts: readonly AttemptState[] | undefined): AttemptState | undefined {
  let latest: AttemptState | undefined;
  for (const attempt of attempts ?? []) if (latest === undefined || attempt.number > latest.number) latest = attempt;
  return latest;
}

function requestStage(attempts: readonly AttemptState[] | undefined, active: boolean, stopped: boolean, request: Record<string, unknown>): RequestStage {
  if (attempts?.some(attempt => attempt.status === 'succeeded') || (isJsonObject(request.result) && request.result.status === 'completed')) return 'completed';
  if (stopped) return 'cancelled';
  const attempt = latestOf(attempts);
  if (attempt === undefined) return 'pending';
  if (attempt.status === 'failed') return 'failed';
  if (attempt.status === 'cancelled') return 'cancelled';
  return active ? 'running' : 'unknown';
}

/** Loop activity is one admitted round, while usage retains all physical rounds. */
function loopInputOf(records: ReadonlyMap<string, unknown>, inputs: ReadonlyMap<string, Record<string, unknown>>): string | undefined {
  if (object(records.get('session')).kind !== 'loop') return undefined;
  const loop = records.get('loop');
  if (loop === undefined && inputs.size === 0) return '';
  const schedule = object(loop);
  if (schedule.active !== null) {
    const id = text(schedule.active);
    if (!inputs.has(id)) throw corrupt();
    return id;
  }
  let selected = '';
  let round = 0;
  for (const [id, input] of inputs) {
    if (!isCount(input.round)) throw corrupt();
    if (input.round > round) { round = input.round; selected = id; }
  }
  return selected;
}

function conversationView(records: ReadonlyMap<string, unknown>, fact: ConversationFact, requests: readonly RequestFact[], attempts: ReadonlyMap<string, readonly AttemptState[]>, active: { requests: ReadonlySet<string>; calls: ReadonlySet<string>; turns: ReadonlySet<string> }): ActivityConversation {
  const owned = requests.filter(request => request.owner.turnId === fact.turnId && request.owner.conversationKey === fact.key);
  const calls: Record<string, unknown>[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith('call:') || !isJsonObject(value) || value.turnId !== fact.turnId) continue;
    if (key !== `call:${text(value.callRef)}`) throw corrupt();
    calls.push(value);
  }
  const settled = SETTLED.includes(fact.status);
  const status: ActivityConversation['status'] = fact.turnId === null ? 'idle'
    : fact.status === 'blocked' ? 'blocked' : settled ? fact.status as ActivityConversation['status'] : active.turns.has(fact.turnId) ? 'working' : 'blocked';
  let activity: ActivityConversation['activity'] = 'idle';
  if (fact.turnId !== null && !settled) {
    activity = owned.some(request => request.view.status === 'running') ? 'model'
      : calls.some(call => active.calls.has(text(call.callRef)) && call.status === 'running'
        && call.dispatchStarted !== false && !coordinationWait(call)) ? 'tool' : 'waiting';
  }
  const events: Record<string, unknown>[] = [...owned.map(request => request.value), ...calls];
  if (fact.key !== 'conversation' && fact.inputId !== null) events.push(object(records.get(`input:${fact.inputId}`)));
  if (fact.turnId !== null) {
    const turn = records.get(`turn:${fact.turnId}`);
    if (isJsonObject(turn)) events.push(turn);
    for (const request of owned) for (const attempt of attempts.get(request.view.requestRef) ?? []) events.push(attempt.value);
    for (const [key, message] of records) {
      if (key.startsWith('message:') && isJsonObject(message) && message.turnId === fact.turnId) events.push(message);
    }
  }
  const view: ActivityConversation = {
    conversationId: text(fact.value.conversationId), parentConversationId: fact.parent, turnId: fact.turnId,
    generation: fact.generation, status, activity,
    modelCalls: owned.reduce((count, request) => count + (attempts.get(request.view.requestRef)?.length ?? 0), 0),
    toolCalls: new Set(calls.map(call => text(call.callRef))).size,
    lastEventAt: lastEventAt(events),
  };
  if (fact.key.startsWith(INVESTIGATION_PREFIX)) view.investigationRef = fact.key;
  return view;
}

/** Only bounded inline coordination markers are inspected, never raw arguments. */
function coordinationWait(call: Record<string, unknown>): boolean {
  if (call.name === 'conversation_observe') return isJsonObject(call.prepared) && call.prepared.wait === true;
  if (call.name === 'conversation_message') return isJsonObject(call.prepared) && call.prepared.mode === 'ask';
  return false;
}

function lastEventAt(events: readonly Record<string, unknown>[]): string | null {
  let latest: string | null = null;
  let instant = -Infinity;
  for (const event of events) for (const field of ['createdAt', 'startedAt', 'finishedAt', 'frozenAt', 'updatedAt', 'completedAt', 'failedAt', 'cancelledAt', 'blockedAt', 'terminalAt']) {
    const value = event[field];
    if (typeof value !== 'string') continue;
    const at = Date.parse(value);
    if (Number.isFinite(at) && at > instant) { instant = at; latest = value; }
  }
  return latest;
}

/** Committed attempts by request reference; one naming no frozen request is damage.

    The journal id carries the attempt ordinal, and a retry keeps both records,
    so one request can own several attempts. A legacy id leaves the ordinal to
    the record. When both key forms of one identity are present, the shared
    resolver keeps the authoritative one, so a superseded pending half never
    reaches the request status or a preview binding. */
export function attemptsOf(records: ReadonlyMap<string, unknown>): ReadonlyMap<string, readonly AttemptState[]> {
  const forms: AttemptForm[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith(ATTEMPT_PREFIX)) continue;
    const identity = parseAttemptKey(key);
    if (identity === null || !isJsonObject(value)) throw corrupt();
    const number = value.number;
    if (!isCount(number) || !ATTEMPT_STATUSES.includes(value.status as string)) throw corrupt();
    if (identity.number !== null && identity.number !== number) throw corrupt();
    if (!records.has(`${REQUEST_PREFIX}${identity.requestRef}`)) throw corrupt();
    forms.push({ id: key, requestRef: identity.requestRef, number, value, state: { number, status: value.status as AttemptState['status'], value } });
  }
  const attempts = new Map<string, AttemptState[]>();
  for (const form of uniqueAttemptForms(forms)) {
    const states = attempts.get(form.requestRef) ?? [];
    states.push(form.state);
    attempts.set(form.requestRef, states);
  }
  return attempts;
}

/** Committed identity bindings of the process-held preview drafts.

    Retention is the holding handle's own qualification — the runtime list
    already names only drafts its process decided to keep — so this projection
    checks the original attempt identity and the committed owner identity, not
    dispatch liveness or request/owner lifecycle: a retained answer's draft
    stays deliverable while its request is no longer running. A preview naming
    a request or attempt outside this boundary cannot be delivered against it
    either, and entries the caller carried for another scope are invisible. */
function partialsOf(records: ReadonlyMap<string, unknown>, attempts: ReadonlyMap<string, readonly AttemptState[]>, runtime: ActivityRuntime | undefined, requests: readonly RequestFact[]): ActivityPreview[] {
  const partials: ActivityPreview[] = [];
  const selected = new Map(requests.map(request => [request.view.requestRef, request]));
  for (const entry of section(runtime, 'partials')) {
    const preview = previewOf(entry);
    const request = selected.get(preview.requestRef);
    if (request === undefined) continue;
    if (records.has(`interrupt:${preview.requestRef}:${preview.attempt}`)) continue;
    const last = attempts.get(preview.requestRef)?.at(-1);
    if (last === undefined || last.number !== preview.attempt || last.status === 'cancelled') continue;
    if ((preview.conversationId !== null && preview.conversationId !== request.view.conversationId)
      || (preview.turnId !== null && preview.turnId !== request.owner.turnId)) continue;
    partials.push({
      requestRef: preview.requestRef,
      attempt: preview.attempt,
      // 绑定提交身份:输出提交的 conversation/turn,而非 runtime 携带值。
      conversationId: request.view.conversationId,
      turnId: request.owner.turnId,
      blocks: preview.blocks,
    });
  }
  return partials;
}

/** One runtime preview: copy the content without deriving or overriding identity.
 * Missing identities become null and must still match the frozen owner exactly.
 */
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

/** A supplied local identity section is ordinary strings, never an override. */
function identities(runtime: ActivityRuntime | undefined, name: 'activeRequests' | 'activeToolCalls' | 'activeTurns'): ReadonlySet<string> {
  const values = section(runtime, name);
  if (values.some(value => typeof value !== 'string' || value === '')) throw new ServiceError('invalid-input');
  return new Set(values as readonly string[]);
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
