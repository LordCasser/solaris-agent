/** Workflow checkpoint records: journal keys, shape, revisions and replay validation.

    The workflow record is the durable anchor of one workflow input: every
    `save`, investigation transition or cached direct request re-appends it
    under the same journal id, so a replay rebuilds the latest checkpoint and
    recovery resumes from it. A loop round uses the same record shape and adds
    its ordinal plus the trusted schedule facts the round may read. */
import { ServiceError } from '../errors/serviceError.js';
import { isUuid } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';

/** Journal id of the one workflow record of a session. */
export const WORKFLOW_KEY = 'workflow';

/** Journal id prefix of one investigation conversation record. */
export const INVESTIGATION_PREFIX = 'conversation:investigation:';

/** Stable workflow keys address journal records, so their shape is fixed. */
const STABLE_KEY = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$/;
const STATUSES: readonly string[] = ['active', 'completed', 'failed'];

/** One investigation of this workflow, addressed by its stable key. */
export type InvestigationEntry = {
  conversationKey: string;
  status: 'active' | 'completed' | 'failed';
  candidate?: unknown;
  code?: string;
};

/** One cached direct request: completed text and its optional original response. */
export type RequestEntry = { status: 'completed'; text: string; responseRef?: string };

/** The trusted schedule facts one loop round may read while advancing. */
export type RoundSchedule = { source: string; scheduledAt: string; deadlineAt?: string };

/** The committed anchor of one workflow input, or of one loop round. */
export type WorkflowRecord = {
  state: unknown;
  saved: Record<string, unknown>;
  investigations: Record<string, InvestigationEntry>;
  requests: Record<string, RequestEntry>;
  revision: number;
  /** The canonical input currently owning this checkpoint, independent of cache origins. */
  inputRef?: string;
  /** Private committed business projection; never part of the public WorkflowProgress callback. */
  progress?: unknown;
  /** A continuation's independent investigation namespace; inherited entries keep theirs. */
  scope?: string;
  /** The ordinal of one loop round; a plain workflow has none. */
  round?: number;
  /** The trusted schedule of one loop round; a plain workflow has none. */
  schedule?: RoundSchedule;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Check one stable workflow key; it addresses journal record ids. */
export function validKey(key: unknown): void {
  if (typeof key !== 'string' || !STABLE_KEY.test(key)) throw new ServiceError('invalid-workflow-call');
}

/** The next revision of one record: every committed change increments it. */
function next(record: WorkflowRecord, changes: Partial<WorkflowRecord>): WorkflowRecord {
  return { ...record, ...changes, revision: record.revision + 1 };
}

/** The first revision: the parsed state with empty progress maps.

    A loop round carries its ordinal and its trusted schedule facts, so an
    advance can read this round's `scheduledAt` and its conversations stay
    addressable beside every other round's. */
export function initialRecord(state: unknown, round?: number, schedule?: RoundSchedule): WorkflowRecord {
  const record: WorkflowRecord = { state: clone(state), saved: {}, investigations: {}, requests: {}, revision: 0 };
  if (round !== undefined) record.round = round;
  if (schedule !== undefined) record.schedule = { ...schedule };
  return record;
}

/** Bind a detached checkpoint without a revision or any host interaction.

    An undefined previous owner selects normal execution: missing ownership is
    stamped and existing ownership must match. Explicit continuation only
    rebinds an existing field after checking the selected source input; legacy
    checkpoints remain absent. */
export function bindInput(record: WorkflowRecord, requestId: string, expectedPrevious?: string): WorkflowRecord {
  const checked = checkedRecord(record);
  if (typeof requestId !== 'string' || requestId === '') throw corrupt();
  if (expectedPrevious !== undefined && (typeof expectedPrevious !== 'string' || expectedPrevious === '')) throw corrupt();
  const bound = clone(checked);
  if (Object.hasOwn(checked, 'inputRef')) {
    if (checked.inputRef !== (expectedPrevious ?? requestId)) throw corrupt();
    bound.inputRef = requestId;
  } else if (expectedPrevious === undefined) bound.inputRef = requestId;
  return bound;
}

/** Detached host checkpoint: retain all ordinary fields except the private projection. */
export function callbackView(record: WorkflowRecord): Omit<WorkflowRecord, 'progress'> {
  const { progress: _progress, ...checkpoint } = record;
  return clone(checkpoint);
}

/** The namespace of new investigations: explicit continuation scope precedes loop round. */
export function scopeOf(record: WorkflowRecord): string {
  return record.scope ?? (record.round === undefined ? '' : `r${record.round}`);
}

/** The journal id of one investigation conversation, scoped to its round. */
export function investigationKey(key: string, scope: string): string {
  return `${INVESTIGATION_PREFIX}${scope === '' ? '' : `${scope}:`}${key}`;
}

/** The stable key one scoped conversation record was created for. */
export function scopedKey(recordKey: string, scope: string): string {
  const prefix = scope === '' ? INVESTIGATION_PREFIX : `${INVESTIGATION_PREFIX}${scope}:`;
  return recordKey.slice(prefix.length);
}

/** One revision holding the next sequentially keyed phase result. */
export function withSaved(record: WorkflowRecord, value: unknown): WorkflowRecord {
  const key = String(Object.keys(record.saved).length + 1);
  return next(record, { saved: { ...record.saved, [key]: clone(value) } });
}

/** One revision registering or updating a single investigation entry. */
export function withInvestigation(record: WorkflowRecord, key: string, entry: InvestigationEntry): WorkflowRecord {
  return next(record, { investigations: { ...record.investigations, [key]: entry } });
}

/** One revision merging several investigation entries at once. */
export function withInvestigations(record: WorkflowRecord, entries: Record<string, InvestigationEntry>): WorkflowRecord {
  return next(record, { investigations: { ...record.investigations, ...entries } });
}

/** One revision caching a completed direct request and its actual frozen ref, if supplied. */
export function withRequest(record: WorkflowRecord, key: string, text: string, responseRef?: string): WorkflowRecord {
  const cached: RequestEntry = { status: 'completed', text };
  if (responseRef !== undefined) {
    if (typeof responseRef !== 'string' || responseRef === '') throw corrupt();
    cached.responseRef = responseRef;
  }
  return next(record, { requests: { ...record.requests, [key]: cached } });
}

/** Check one replayed investigation entry; deviations are corruption. */
function checkedEntry(entry: unknown): void {
  if (!isJsonObject(entry) || !STATUSES.includes(entry.status as string)) throw corrupt();
  if (typeof entry.conversationKey !== 'string') throw corrupt();
  if (entry.status === 'completed' && !('candidate' in entry)) throw corrupt();
}

/** Check one replayed cached request; deviations are corruption. */
function checkedRequest(entry: unknown): void {
  if (!isJsonObject(entry) || entry.status !== 'completed' || typeof entry.text !== 'string') throw corrupt();
  if (Object.hasOwn(entry, 'responseRef') && (typeof entry.responseRef !== 'string' || entry.responseRef === '')) throw corrupt();
}

/** Validate one replayed workflow record; deviations are corruption. */
export function checkedRecord(value: unknown): WorkflowRecord {
  if (!isJsonObject(value)) throw corrupt();
  if (!('state' in value)) throw corrupt();
  if (!isJsonObject(value.saved) || !isJsonObject(value.investigations) || !isJsonObject(value.requests)) throw corrupt();
  if (!Number.isSafeInteger(value.revision) || (value.revision as number) < 0) throw corrupt();
  if (Object.hasOwn(value, 'inputRef') && (typeof value.inputRef !== 'string' || value.inputRef === '')) throw corrupt();
  if (value.scope !== undefined && !isUuid(value.scope)) throw corrupt();
  for (const entry of Object.values(value.investigations)) checkedEntry(entry);
  for (const entry of Object.values(value.requests)) checkedRequest(entry);
  checkedRound(value);
  return value as WorkflowRecord;
}

/** Check the loop round fields of one record; a plain workflow has neither. */
function checkedRound(value: Record<string, unknown>): void {
  const round = value.round;
  if (round !== undefined && (!Number.isSafeInteger(round) || (round as number) < 1)) throw corrupt();
  const schedule = value.schedule;
  if (schedule === undefined) return;
  if (!isJsonObject(schedule) || typeof schedule.scheduledAt !== 'string') throw corrupt();
  if (typeof schedule.source !== 'string') throw corrupt();
  if (schedule.deadlineAt !== undefined && typeof schedule.deadlineAt !== 'string') throw corrupt();
}