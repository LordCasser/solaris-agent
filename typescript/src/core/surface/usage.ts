/** Usage statistics: per-attempt metrics over one fixed records snapshot.

    Every number comes from the original attempts' field-by-field confirmation
    (usage-statistics contract): `observed` sums what was reported,
    `finalAttempts` counts what was finally confirmed, and a field never
    reported stays unknown rather than zero. There is no second ledger, no
    re-sampling and no authorization here — the caller fixes the snapshot and
    checks the current read right around it.

    A committed attempt that violates the confirmation constraints (a final
    component larger than its final total, a final field with no reported
    value, a negative or unsafe integer) is a damaged record. The projection
    rejects the whole read as corrupt-session instead of dropping or flagging
    that attempt: both alternatives silently change the totals a caller reads,
    and one conflict must never leave a smaller total looking complete.

    The read covers the snapshot it is given. Every attempt's frozen request
    carries the execution attribution it was sampled under — `origin` for the
    execution class, `purpose` for the sampling role, `owner` for the business
    input — so the two attribution groupings below partition the same attempts
    by committed facts, never by a guess from a neighbouring record. */

import { usageFields } from '../../llm/usage.js';
import type { UsageField } from '../../llm/types.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';

/** Journal id of the one session identity record. */
const SESSION_KEY = 'session';
/** Journal id prefix of one frozen request record; the attempt addresses it. */
const REQUEST_PREFIX = 'request:';
/** The components that depend on another field of the same attempt. */
const COMPONENTS: readonly (readonly [UsageField, UsageField])[] = [
  ['cacheRead', 'input'],
  ['cacheWrite', 'input'],
  ['reasoning', 'output'],
];
/** Attempt statuses a committed attempt may carry; anything else is damage. */
const ATTEMPT_STATUSES: readonly string[] = ['pending', 'succeeded', 'failed'];
/** The fields a complete total is built from. */
const TOTALS: readonly UsageField[] = ['input', 'output'];
/** The cache sample: a hit rate needs both the full input and its read part. */
const SAMPLE: readonly UsageField[] = ['input', 'cacheRead'];

/** Coverage of one metric: observed sum, how many reported and confirmed it. */
export type UsageMetric = { observed: number | null; reportedAttempts: number; finalAttempts: number };

/** The five metrics plus the complete total they may add up to. */
export type UsageTokens = {
  input: UsageMetric;
  output: UsageMetric;
  cacheRead: UsageMetric;
  cacheWrite: UsageMetric;
  reasoning: UsageMetric;
  total: number | null;
};

/** Cache hit rate and the coverage it is read under. */
export type UsageCache = {
  eligibleAttempts: number;
  eligibleInputTokens: number;
  hitTokens: number;
  hitRate: number | null;
  attemptCoverage: number | null;
  inputCoverage: number | null;
  nonReadInputTokens: number | null;
};

/** The statistical value of one group of attempts. */
export type UsageTotals = { attempts: number; incompleteAttempts: number; tokens: UsageTokens; cache: UsageCache };

/** One partitioning of the same attempts by one frozen request attribute. */
export type UsageModelGroup = { model: string; usage: UsageTotals };

/** The attempts sampled by one execution class, with their totals. */
export type UsageOriginGroup = { origin: string; usage: UsageTotals };

/** The attempts sampled in one role, with their totals. */
export type UsagePurposeGroup = { purpose: string; usage: UsageTotals };

/** One usage read: the scope it covered, its snapshot, totals and grouping. */
export type UsageView = {
  scope: { channel: string; sessionId: string };
  snapshot: { commitSeq: number };
  totals: UsageTotals;
  byModel: UsageModelGroup[];
  byOrigin: UsageOriginGroup[];
  byPurpose: UsagePurposeGroup[];
};

/** One committed attempt with its frozen model and attribution, reported values and confirmations. */
type UsageRow = { model: string; origin: string; purpose: string; values: ReadonlyMap<UsageField, number>; final: ReadonlySet<UsageField> };

/** One validated attempt record before its identity's journal-key forms are resolved. */
type AttemptForm = { id: string; requestRef: string; number: number; value: Record<string, unknown>; values: ReadonlyMap<UsageField, number>; final: ReadonlySet<UsageField> };

/** The checked fields of one attempt record, including the value its key must agree with. */
type AttemptCheck = { number: number; value: Record<string, unknown>; values: ReadonlyMap<UsageField, number>; final: ReadonlySet<UsageField> };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function overflow(): ServiceError {
  return new ServiceError('usage-overflow', 503);
}

/** Project one usage read over the fixed snapshot it is given.

    `byModel`, `byOrigin` and `byPurpose` each partition the same attempts, so
    every grouping sums to the totals and no grouping is added to another; a
    session with no attempt yields an empty range with known zeros, not unknown
    ones. */
export function usageView(records: ReadonlyMap<string, unknown>, commitSeq: number): UsageView {
  const rows = rowsOf(records);
  return {
    scope: identityOf(records),
    snapshot: { commitSeq },
    totals: aggregate(rows),
    byModel: groupsOf(rows, 'model'),
    byOrigin: groupsOf(rows, 'origin'),
    byPurpose: groupsOf(rows, 'purpose'),
  };
}

/** The committed session identity every read echoes: channel and sessionId. */
function identityOf(records: ReadonlyMap<string, unknown>): { channel: string; sessionId: string } {
  const record = records.get(SESSION_KEY);
  if (!isJsonObject(record) || typeof record.channel !== 'string' || typeof record.sessionId !== 'string') throw corrupt();
  return { channel: record.channel, sessionId: record.sessionId };
}

/** Every committed attempt with its frozen request, in journal-key order.

    The journal id carries the attempt ordinal; a legacy id leaves it to the
    record itself. When both key forms of one identity are present, the shared
    resolver keeps that attempt once instead of counting the pending half. */
function rowsOf(records: ReadonlyMap<string, unknown>): UsageRow[] {
  const forms: AttemptForm[] = [];
  for (const key of sortedKeys(records, ATTEMPT_PREFIX)) {
    const identity = parseAttemptKey(key);
    if (identity === null) throw corrupt();
    const checked = checkedAttempt(records.get(key), identity.number);
    forms.push({ id: key, requestRef: identity.requestRef, number: checked.number, value: checked.value, values: checked.values, final: checked.final });
  }
  return uniqueAttemptForms(forms).map(form => rowOf(records, form.requestRef, form.values, form.final));
}

/** One attempt's row: the frozen facts of its request plus what it reported.

    The model and both attribution axes come off the same frozen request, so a
    grouping never mixes facts from two records. A request without them is
    damage: an unattributed attempt cannot be placed in any partition. */
function rowOf(records: ReadonlyMap<string, unknown>, requestRef: string, values: ReadonlyMap<UsageField, number>, final: ReadonlySet<UsageField>): UsageRow {
  const request = requestOf(records, requestRef);
  return { model: required(request, 'model', requestRef), origin: required(request, 'origin', requestRef), purpose: required(request, 'purpose', requestRef), values, final };
}

/** The frozen request one attempt's reference addresses; a missing one is damage. */
function requestOf(records: ReadonlyMap<string, unknown>, requestRef: string): Record<string, unknown> {
  const request = records.get(`${REQUEST_PREFIX}${requestRef}`);
  if (!isJsonObject(request)) throw corrupt();
  return request;
}

/** One non-empty string fact a committed request must carry. */
function required(request: Record<string, unknown>, field: string, requestRef: string): string {
  const value = request[field];
  if (typeof value !== 'string' || value === '') throw corrupt();
  return value;
}

/** One attempt's reported values and finally confirmed fields.

    The attempt's own identity is checked first, so a damaged record fails every
    read that touches it instead of contributing to some totals only. A
    suffixed journal id must agree with the record's own ordinal; a legacy id
    carries none, so the record supplies it. Then only the cross-field
    constraints a committed attempt must already satisfy are checked: a final
    component depends on its final total and never exceeds it, and a
    confirmation cannot exist without the reported value it confirms. */
function checkedAttempt(value: unknown, keyNumber: number | null): AttemptCheck {
  if (!isJsonObject(value)) throw corrupt();
  if (!Number.isSafeInteger(value.number) || (value.number as number) < 1) throw corrupt();
  if (keyNumber !== null && value.number !== keyNumber) throw corrupt();
  if (!ATTEMPT_STATUSES.includes(value.status as string)) throw corrupt();
  const values = valuesOf(value.usage);
  const final = finalOf(value.finalFields, values);
  checkComponents(values, final);
  return { number: value.number as number, value, values, final };
}

/** The reported metrics of one attempt; missing fields stay unknown. */
function valuesOf(usage: unknown): ReadonlyMap<UsageField, number> {
  const values = new Map<UsageField, number>();
  if (usage === undefined) return values;
  if (!isJsonObject(usage) || Object.keys(usage).some(key => !usageFields.includes(key as UsageField))) throw corrupt();
  for (const field of usageFields) {
    const value = usage[field];
    if (value === undefined) continue;
    if (!isMetric(value)) throw corrupt();
    values.set(field, value);
  }
  return values;
}

/** Whether one reported metric is a non-negative safe integer. */
function isMetric(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

/** The finally confirmed fields of one attempt, each with a reported value.

    An attempt record without `finalFields` confirmed nothing: the field is the
    set of confirmations an update carried, and its absence adds none. */
function finalOf(value: unknown, values: ReadonlyMap<UsageField, number>): ReadonlySet<UsageField> {
  const final = new Set<UsageField>();
  if (value === undefined) return final;
  if (!Array.isArray(value)) throw corrupt();
  for (const field of value) {
    if (typeof field !== 'string' || !usageFields.includes(field as UsageField)) throw corrupt();
    if (!values.has(field as UsageField)) throw corrupt();
    final.add(field as UsageField);
  }
  return final;
}

/** Every final component must have its final total and stay inside it. */
function checkComponents(values: ReadonlyMap<UsageField, number>, final: ReadonlySet<UsageField>): void {
  for (const [part, total] of COMPONENTS) {
    if (!final.has(part)) continue;
    const component = values.get(part);
    const whole = values.get(total);
    if (component === undefined || whole === undefined) throw corrupt();
    if (!final.has(total) || component > whole) throw corrupt();
  }
}

/** The statistical value of one group of attempts. */
function aggregate(rows: readonly UsageRow[]): UsageTotals {
  const incomplete = incompleteOf(rows);
  const tokens = tokensOf(rows, incomplete);
  return { attempts: rows.length, incompleteAttempts: incomplete, tokens, cache: cacheOf(rows, tokens) };
}

/** How many attempts finally confirm both total fields. */
function incompleteOf(rows: readonly UsageRow[]): number {
  return rows.filter(row => !confirms(row.final, TOTALS)).length;
}

/** The five metrics and the complete total; a component never enlarges it. */
function tokensOf(rows: readonly UsageRow[], incomplete: number): UsageTokens {
  const input = metricOf(rows, 'input');
  const output = metricOf(rows, 'output');
  // `observed` cannot be null here: an empty range reported a known zero and
  // any attempt without a confirmed total already made the total unknown.
  const total = incomplete === 0 ? add([input.observed ?? 0, output.observed ?? 0]) : null;
  return { input, output, cacheRead: metricOf(rows, 'cacheRead'), cacheWrite: metricOf(rows, 'cacheWrite'), reasoning: metricOf(rows, 'reasoning'), total };
}

/** Coverage of one metric over one group. */
function metricOf(rows: readonly UsageRow[], field: UsageField): UsageMetric {
  const reported: number[] = [];
  let finalAttempts = 0;
  for (const row of rows) {
    const value = row.values.get(field);
    if (value !== undefined) reported.push(value);
    if (row.final.has(field)) finalAttempts += 1;
  }
  const empty = rows.length === 0;
  return { observed: reported.length > 0 || empty ? add(reported) : null, reportedAttempts: reported.length, finalAttempts };
}

/** Cache hit rate and coverage over the attempts that finally confirm both parts. */
function cacheOf(rows: readonly UsageRow[], tokens: UsageTokens): UsageCache {
  const eligible = rows.filter(row => confirms(row.final, SAMPLE));
  const inputs = add(eligible.map(row => valueOf(row, 'input')));
  const hits = add(eligible.map(row => valueOf(row, 'cacheRead')));
  const everyInput = tokens.input.finalAttempts === rows.length;
  const everyRead = tokens.cacheRead.finalAttempts === rows.length;
  const inputTotal = tokens.input.observed;
  return {
    eligibleAttempts: eligible.length,
    eligibleInputTokens: inputs,
    hitTokens: hits,
    hitRate: inputs === 0 ? null : hits / inputs,
    attemptCoverage: rows.length === 0 ? null : eligible.length / rows.length,
    inputCoverage: everyInput && inputTotal !== null && inputTotal > 0 ? inputs / inputTotal : null,
    nonReadInputTokens: everyInput && everyRead ? add(rows.map(row => valueOf(row, 'input') - valueOf(row, 'cacheRead'))) : null,
  };
}

/** Whether one attempt confirms every one of these fields. */
function confirms(final: ReadonlySet<UsageField>, fields: readonly UsageField[]): boolean {
  return fields.every(field => final.has(field));
}

/** One reported metric of one row; a confirmed field without its value is damage. */
function valueOf(row: UsageRow, field: UsageField): number {
  const value = row.values.get(field);
  if (value === undefined) throw corrupt();
  return value;
}

/** The field one partitioning reads; each is a frozen attribute of the request. */
type GroupField = 'model' | 'origin' | 'purpose';

/** Attempts partitioned by one frozen request attribute, in UTF-8 byte order.

    The grouping key is the same string the request froze, so two configurations
    that share a wire model stay apart and an attempt lands in exactly one group
    per dimension. */
function groupsOf<F extends GroupField>(rows: readonly UsageRow[], field: F): ({ usage: UsageTotals } & Record<F, string>)[] {
  const groups = new Map<string, UsageRow[]>();
  for (const row of rows) {
    const group = groups.get(row[field]) ?? [];
    group.push(row);
    groups.set(row[field], group);
  }
  return [...groups.entries()]
    .sort(([left], [right]) => compareUtf8(left, right))
    .map(([key, group]) => ({ [field]: key, usage: aggregate(group) }) as { usage: UsageTotals } & Record<F, string>);
}

/** Sum metrics without leaving the exact safe-integer range. */
function add(values: readonly number[]): number {
  let total = 0;
  for (const value of values) total += value;
  if (!Number.isSafeInteger(total) || total < 0) throw overflow();
  return total;
}

/** Every journal key of one kind, in code-unit order (the journal's ASCII ids). */
function sortedKeys(records: ReadonlyMap<string, unknown>, prefix: string): readonly string[] {
  const keys: string[] = [];
  for (const key of records.keys()) if (key.startsWith(prefix)) keys.push(key);
  return keys.sort();
}

/** Model ids are free-form strings, so the grouping order is the byte order. */
function compareUtf8(left: string, right: string): number {
  return Buffer.compare(Buffer.from(left, 'utf8'), Buffer.from(right, 'utf8'));
}
