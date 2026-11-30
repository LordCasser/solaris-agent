/** Frozen scheduling input, static scheduling prefix asset loader, and provider-only scheduling messages. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';
import { MODEL_OUTPUT_BYTES } from '../tools/records.js';

const SCHEDULING_PROMPTS = join(import.meta.dirname, '..', 'prompts', 'scheduling');
const schedulingPromptAssets = new Map<string, string>();

function schedulingAsset(name: string): string {
  const cached = schedulingPromptAssets.get(name);
  if (cached !== undefined) return cached;
  const text = readFileSync(join(SCHEDULING_PROMPTS, name), 'utf8').trim();
  schedulingPromptAssets.set(name, text);
  return text;
}

/** The unified static scheduling prefix rendered for concurrency `limit`. */
export function schedulingGuidance(limit: number): string {
  return schedulingAsset('base.md').replaceAll('{{limit}}', String(limit));
}

/** One task from a fixed, read-authorized view, in its original admission order. */
export type ScheduleView = {
  readonly callRef: string;
  readonly callId: string;
  readonly batchRef: string;
  readonly name: string;
  readonly queueId?: number;
  readonly state: 'queued' | 'running' | 'awaiting-send' | 'completed' | 'failed' | 'cancelled' | 'not-executed' | 'backgrounded';
  /** The original bounded model receipt, including a p1 continuation when needed. */
  readonly content?: string;
  /** Error outcome from the original call, including a failed send barrier. */
  readonly isError?: true;
  /** The primary receipt was an interim acknowledgment, so the result may be late. */
  readonly ack?: 'queued' | 'running';
  /** The terminal's durable commit order. Ties preserve admission order. */
  readonly terminalOrder?: number;
  /** Original result carried by a successful single-target wait. */
  readonly deliveredRef?: string;
};

type ScheduleResult = {
  readonly callRef: string;
  readonly content: string;
  readonly isError?: true;
  /** The provider address shown on the original ACK, when it fits the locator budget. */
  readonly batchRef?: string;
  readonly callId?: string;
  readonly deliveredRef?: string;
  /** The barrier received a final original tool receipt. Its body can cover this delivery. */
  readonly paired?: true;
};

export type ScheduleProjection = {
  /** Absent on the original format. Version 5 uses unified active/settled notices. */
  readonly version?: 2 | 3 | 4 | 5;
  readonly limit: number;
  /** Required by v1–v4. In v5, present only when there is an active task. */
  readonly xml?: string;
  /** Any late results selected for this request. */
  readonly results: readonly ScheduleResult[];
  /** Producers that contributed any visible metadata, count, or result. */
  readonly origins: readonly string[];
  /** Optional internal send barrier callRef. */
  readonly barrier?: string;
  /** In v5, every task the model last saw in flight has settled. */
  readonly allSettled?: true;
};

type ScheduleVersion = NonNullable<ScheduleProjection['version']> | 1;

export type ScheduleHistoryEntry = {
  readonly responseRef: string;
  readonly scheduling: ScheduleProjection;
};

/** Structural subset of `FrozenRequest` needed by scheduling history attachment and delivery matching. */
export type SchedulableRequest = {
  readonly purpose: string;
  readonly owner: { readonly turnId?: string };
  readonly messages: readonly ModelMessage[];
  readonly scheduling?: ScheduleProjection;
  schedulingHistory?: readonly ScheduleHistoryEntry[];
};

export const SCHEDULE_XML_BYTES = 4 * 1024;
export const SCHEDULE_RESULT_BYTES = 64 * 1024;
const XML_ATTRIBUTE_BYTES = 512;
const RESULT_DATA_TYPE = 'tool_scheduling_results';
const RESULT_DATA_OVERHEAD = Buffer.byteLength(resultData([]), 'utf8');

type Queue = { running?: ScheduleView; queued: ScheduleView[] };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function positiveInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

// XML 1.0 does not spell every provider identifier. Tabs and line breaks are
// references so an XML reader preserves the exact attribute value.
const INVALID_XML_CHAR = /[^\u0009\u000a\u000d\u0020-\uD7FF\uE000-\uFFFD\u{10000}-\u{10FFFF}]/u;
const XML_ENTITIES: Readonly<Record<string, string>> = {
  '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&apos;', '\t': '&#9;', '\n': '&#10;', '\r': '&#13;',
};

function xmlAttribute(value: string): string | undefined {
  if (value.length === 0 || value.length > XML_ATTRIBUTE_BYTES || INVALID_XML_CHAR.test(value)) return undefined;
  const escaped = value.replace(/[&<>"'\t\n\r]/g, character => XML_ENTITIES[character]);
  return Buffer.byteLength(escaped, 'utf8') <= XML_ATTRIBUTE_BYTES ? escaped : undefined;
}

function reference(value: unknown): value is string {
  return typeof value === 'string' && xmlAttribute(value) !== undefined;
}

/** A bounded address shared by the ACK, XML and result data for the same task. */
export function scheduleTaskLocator(task: Pick<ScheduleView, 'callRef' | 'batchRef' | 'callId'>): { batch_ref: string; call_id: string } | { call_ref: string } {
  const qualified = { batch_ref: task.batchRef, call_id: task.callId };
  if (xmlAttribute(task.callId) !== undefined && xmlAttribute(task.batchRef) !== undefined
    && Buffer.byteLength(JSON.stringify(qualified), 'utf8') <= XML_ATTRIBUTE_BYTES) return qualified;
  return { call_ref: task.callRef };
}

function taskLine(tag: 'running' | 'next' | 'tail', task: ScheduleView): string {
  const address = scheduleTaskLocator(task);
  const locator = 'call_id' in address
    ? `call_id="${xmlAttribute(address.call_id)}" batch_ref="${xmlAttribute(address.batch_ref)}"`
    : `call_ref="${xmlAttribute(address.call_ref)}"`;
  const tool = xmlAttribute(task.name);
  return `\n    <${tag} ${locator}${tool === undefined ? '' : ` tool="${tool}"`}/>`;
}

function queueXml(id: number, queue: Queue): string {
  const lines = [`\n  <queue id="${id}" queued_count="${queue.queued.length}">`];
  if (queue.running !== undefined) lines.push(taskLine('running', queue.running));
  if (queue.queued.length > 0) lines.push(taskLine('next', queue.queued[0]));
  if (queue.queued.length > 1) lines.push(taskLine('tail', queue.queued[queue.queued.length - 1]));
  lines.push('\n  </queue>');
  return lines.join('');
}

/** Fit whole nonempty queues in stable numeric order and count the omitted queues. */
function queuePage(header: string, queues: ReadonlyMap<number, Queue>): string {
  const omitted = (count: number) => count === 0 ? '' : ` omitted_queues="${count}"`;
  const ordered = [...queues].sort(([left], [right]) => left - right);
  const rows: string[] = [];
  let bytes = 0;
  for (const [id, queue] of ordered) {
    const row = queueXml(id, queue);
    const rowBytes = Buffer.byteLength(row, 'utf8');
    const pageOverhead = Buffer.byteLength(`${header}${omitted(queues.size - rows.length - 1)}>\n</tasks>`, 'utf8');
    if (bytes + rowBytes + pageOverhead > SCHEDULE_XML_BYTES) break;
    rows.push(row);
    bytes += rowBytes;
  }
  const page = header + omitted(queues.size - rows.length);
  return rows.length === 0 ? `${page}/>` : `${page}>${rows.join('')}\n</tasks>`;
}

/** XML uses structural metadata only. Even an unlisted task may contribute a count. */
function snapshotXml(limit: number, tasks: readonly ScheduleView[], origins: Set<string>, barrier: string | undefined): string {
  const queues = new Map<number, Queue>();
  let running = 0;
  let queued = 0;
  let unassigned = 0;
  for (const task of tasks) {
    const { state, queueId } = task;
    if (state !== 'running' && state !== 'queued') continue;
    origins.add(task.callRef);
    if (state === 'running') running += 1;
    else queued += 1;
    if (queueId === undefined) {
      if (state === 'queued') unassigned += 1;
      continue;
    }
    if (!positiveInteger(queueId) || queueId > limit) throw corrupt();
    const queue = queues.get(queueId) ?? { queued: [] };
    if (state === 'queued') queue.queued.push(task);
    else {
      if (queue.running !== undefined) throw corrupt();
      queue.running = task;
    }
    queues.set(queueId, queue);
  }
  let header = `<tasks view="snapshot" concurrency_limit="${limit}" running_count="${running}" queued_count="${queued}"`;
  if (unassigned !== 0) header += ` unassigned_count="${unassigned}"`;
  if (barrier !== undefined) header += ` awaiting_send="${xmlAttribute(barrier)}"`;
  return queuePage(header, queues);
}

/** Show representatives in admission order without exposing queue assignments. */
function activeXml(limit: number, tasks: readonly ScheduleView[], barrier: string | undefined): string {
  const running = tasks.filter(task => task.state === 'running');
  const queued = tasks.filter(task => task.state === 'queued');
  const unassigned = queued.filter(task => task.queueId === undefined).length;
  let header = `<tasks view="active" concurrency_limit="${limit}" running_count="${running.length}" queued_count="${queued.length}"`;
  if (unassigned !== 0) header += ` unassigned_count="${unassigned}"`;
  if (barrier !== undefined) header += ` awaiting_send="${xmlAttribute(barrier)}"`;
  const rows: string[] = [];
  if (running.length > 0) rows.push(taskLine('running', running[0]));
  if (queued.length > 0) rows.push(taskLine('next', queued[0]));
  if (queued.length > 1) rows.push(taskLine('tail', queued[queued.length - 1]));
  const footer = '\n</tasks>';
  let bytes = Buffer.byteLength(`${header}>${footer}`, 'utf8');
  let body = '';
  for (const row of rows) {
    const size = Buffer.byteLength(row, 'utf8');
    if (bytes + size > SCHEDULE_XML_BYTES) break;
    bytes += size;
    body += row;
  }
  return body === '' ? `${header}/>` : `${header}>${body}${footer}`;
}

function resultEntry({ callRef, batchRef, callId, content, isError }: ScheduleResult, resultIn?: string) {
  const address = batchRef === undefined ? {} : { batch_ref: batchRef, call_id: callId };
  return {
    call_ref: callRef, ...address, ...(isError === true ? { is_error: true } : {}),
    ...(resultIn === undefined ? { content } : { result_in: resultIn }),
  };
}

function resultData(results: readonly ScheduleResult[], carriers?: ReadonlyMap<string, string>): string {
  return JSON.stringify({ type: RESULT_DATA_TYPE, results: results.map(result => resultEntry(result, carriers?.get(result.callRef))) });
}

function boundedResult(content: unknown): content is string {
  return typeof content === 'string' && content.length <= MODEL_OUTPUT_BYTES
    && content.isWellFormed() && Buffer.byteLength(content, 'utf8') <= MODEL_OUTPUT_BYTES;
}

function needsLateResult(task: ScheduleView, delivered: ReadonlySet<string>): boolean {
  return task.ack !== undefined && task.state !== 'queued' && task.state !== 'running' && !delivered.has(task.callRef);
}

/** Place the barrier first, then take a prefix in terminal commit order. The rest stays pending. */
function selectResults(tasks: readonly ScheduleView[], delivered: ReadonlySet<string>, barrier: ScheduleView | undefined,
  version: ScheduleVersion): ScheduleResult[] {
  const ready = tasks.filter(task => task !== barrier && task.content !== undefined && needsLateResult(task, delivered));
  ready.sort((left, right) => (left.terminalOrder ?? Number.MAX_SAFE_INTEGER) - (right.terminalOrder ?? Number.MAX_SAFE_INTEGER));
  // Even a result previously delivered or paired can lose its original
  // receipt to compaction before this request supplies the send proof.
  if (barrier !== undefined) ready.unshift(barrier);
  const results: ScheduleResult[] = [];
  let bytes = RESULT_DATA_OVERHEAD;
  for (const task of ready) {
    const { callRef, content, deliveredRef, isError } = task;
    if (!boundedResult(content) || (deliveredRef !== undefined && (!reference(deliveredRef) || deliveredRef === callRef))) throw corrupt();
    const locator = scheduleTaskLocator(task);
    const result: ScheduleResult = {
      callRef, content,
      ...(version !== 1 && isError === true ? { isError } : {}),
      ...('call_id' in locator ? { batchRef: locator.batch_ref, callId: locator.call_id } : {}),
      ...(deliveredRef === undefined ? {} : { deliveredRef }),
      ...(task === barrier && task.ack === undefined ? { paired: true } : {}),
    };
    const size = Buffer.byteLength(JSON.stringify(resultEntry(result)), 'utf8') + (results.length === 0 ? 0 : 1);
    if (bytes + size > SCHEDULE_RESULT_BYTES) break;
    results.push(result);
    bytes += size;
  }
  return results;
}

/** Freeze a view and the actual late-result selection without advancing delivery. */
export function buildScheduleProjection(limit: number, tasks: readonly ScheduleView[], delivered: ReadonlySet<string>,
  barrier?: string, version: ScheduleVersion = 4,
  options?: { readonly allSettled?: true },
): ScheduleProjection {
  if (!positiveInteger(limit)) throw corrupt();
  const byRef = new Map<string, ScheduleView>();
  for (const task of tasks) {
    if (!reference(task.callRef) || byRef.has(task.callRef)) throw corrupt();
    byRef.set(task.callRef, task);
  }
  const waiting = barrier === undefined ? undefined : byRef.get(barrier);
  if (barrier !== undefined && (waiting === undefined || waiting.state === 'queued' || waiting.state === 'running')) throw corrupt();
  const origins = new Set<string>();
  if (barrier !== undefined) origins.add(barrier);
  if (version === 5) {
    if (options !== undefined && !exactKeys(options as Record<string, unknown>, Object.keys(options).filter(k => k === 'allSettled'))) throw corrupt();
    const { allSettled } = options ?? {};
    const active = tasks.filter(({ state }) => state === 'running' || state === 'queued' || state === 'awaiting-send');
    const needsNotice = active.length > 0 || barrier !== undefined;
    if (allSettled === true && needsNotice) throw corrupt();
    for (const { callRef } of active) origins.add(callRef);
    const xml = needsNotice ? activeXml(limit, active, barrier) : undefined;
    const results = selectResults(tasks, delivered, waiting, version);
    for (const { callRef } of results) origins.add(callRef);
    return {
      version: 5, limit, ...(xml === undefined ? {} : { xml }), results, origins: [...origins].sort(),
      ...(barrier === undefined ? {} : { barrier }), ...(allSettled === true ? { allSettled: true as const } : {}),
    };
  }
  if (options !== undefined && Object.keys(options).length > 0) throw corrupt();
  const xml = snapshotXml(limit, tasks, origins, barrier);
  const results = selectResults(tasks, delivered, waiting, version);
  for (const { callRef } of results) origins.add(callRef);
  return {
    ...(version !== 1 ? { version } : {}), limit, xml, results, origins: [...origins].sort(),
    ...(barrier === undefined ? {} : { barrier }),
  };
}

/** Fit the longest result prefix using the actual outbound request estimate.

    Keep the first result even when it needs the existing compaction opportunity.
    A zero-result request could otherwise keep sampling against an undelivered head. */
export function fitScheduleProjection(projection: ScheduleProjection, fits: (candidate: ScheduleProjection) => boolean): ScheduleProjection {
  if (projection.results.length <= 1 || fits(projection)) return projection;
  const prefix = (length: number): ScheduleProjection => {
    // Removable direct result producers are terminal and contribute no XML.
    // The awaiting-send barrier always occupies the first position.
    const deferred = new Set(projection.results.slice(length).map(result => result.callRef));
    return { ...projection, results: projection.results.slice(0, length), origins: projection.origins.filter(ref => !deferred.has(ref)) };
  };
  let selected = prefix(1);
  let low = 2;
  let high = projection.results.length - 1;
  // On the same request, adding one JSON result can only increase wire bytes.
  while (low <= high) {
    const length = Math.floor((low + high) / 2);
    const scheduling = prefix(length);
    if (fits(scheduling)) {
      selected = scheduling;
      low = length + 1;
    } else high = length - 1;
  }
  return selected;
}

function exactKeys(value: Record<string, unknown>, keys: readonly string[]): boolean {
  return Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

// This grammar only admits emitted markup and escaped attributes. Producer
// identity and exact content are checked by rebuilding from the captured facts.
const ATTRIBUTE_TEXT = String.raw`(?:[^<>&"'\t\n\r]|&(?:amp|lt|gt|quot|apos|#9|#10|#13);)+`;
const TASK_LOCATOR = `(?:call_id="${ATTRIBUTE_TEXT}" batch_ref="${ATTRIBUTE_TEXT}"|call_ref="${ATTRIBUTE_TEXT}")`;
const TASK_ROWS = ['running', 'next', 'tail'].map(tag => `\\n    <${tag} ${TASK_LOCATOR}(?: tool="${ATTRIBUTE_TEXT}")?/>`);
const TASK_LINES = TASK_ROWS.map(row => `(?:${row})?`).join('');
const SNAPSHOT_XML = new RegExp(
  `^<tasks view="snapshot" concurrency_limit="([1-9]\\d*)" running_count="\\d+" queued_count="\\d+"`
    + `(?: unassigned_count="[1-9]\\d*")?(?: awaiting_send="(${ATTRIBUTE_TEXT})")?(?: omitted_queues="[1-9]\\d*")?`
    + `(?:/>|>(?:\\n  <queue id="[1-9]\\d*" queued_count="\\d+">${TASK_LINES}\\n  </queue>)+\\n</tasks>)$`, 'u',
);
const [RUNNING_ROW, NEXT_ROW, TAIL_ROW] = TASK_ROWS;
const QUEUED_ROWS = `${NEXT_ROW}(?:${TAIL_ROW})?`;
const ACTIVE_XML = new RegExp(
  `^<tasks view="active" concurrency_limit="([1-9]\\d*)" running_count="\\d+" queued_count="\\d+"`
    + `(?: unassigned_count="[1-9]\\d*")?(?: awaiting_send="(${ATTRIBUTE_TEXT})")?`
    + `(?:/>|>(?:${RUNNING_ROW}(?:${QUEUED_ROWS})?|${QUEUED_ROWS})\\n</tasks>)$`, 'u',
);

/** Read a frozen envelope without taking any editable data from the live task table. */
export function readScheduleProjection(value: unknown): ScheduleProjection | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw corrupt();
  const { version, limit, xml, results, origins, barrier } = value;
  const keys = ['limit', 'results', 'origins'];
  if (version !== undefined) {
    if (version !== 2 && version !== 3 && version !== 4 && version !== 5) throw corrupt();
    keys.push('version');
  }
  let allSettled: true | undefined;
  if (version === 5) {
    if (value.allSettled !== undefined) {
      if (value.allSettled !== true || xml !== undefined || barrier !== undefined) throw corrupt();
      allSettled = true;
      keys.push('allSettled');
    }
  }
  if (xml !== undefined) keys.push('xml');
  if (barrier !== undefined) keys.push('barrier');
  if (!exactKeys(value, keys) || !positiveInteger(limit) || (version !== 5 && xml === undefined)
    || (barrier !== undefined && !reference(barrier)) || !Array.isArray(origins) || !Array.isArray(results)) throw corrupt();
  if (xml !== undefined) {
    if (typeof xml !== 'string' || Buffer.byteLength(xml, 'utf8') > SCHEDULE_XML_BYTES || INVALID_XML_CHAR.test(xml)) throw corrupt();
    const notice = (version === 5 ? ACTIVE_XML : SNAPSHOT_XML).exec(xml);
    if (notice?.[0] !== xml || notice[1] !== String(limit) || notice[2] !== (barrier === undefined ? undefined : xmlAttribute(barrier))) throw corrupt();
  }
  const originRefs: string[] = [];
  for (const ref of origins) {
    const previous = originRefs.at(-1);
    if (!reference(ref) || (previous !== undefined && previous >= ref)) throw corrupt();
    originRefs.push(ref);
  }
  const contributors = new Set(originRefs);
  if (barrier !== undefined && !contributors.has(barrier)) throw corrupt();
  const selected: ScheduleResult[] = [];
  const seen = new Set<string>();
  for (const result of results) {
    if (!isJsonObject(result)) throw corrupt();
    const { callRef, batchRef, callId, content, paired, deliveredRef, isError } = result;
    if (typeof callRef !== 'string' || !contributors.has(callRef) || seen.has(callRef) || !boundedResult(content)) throw corrupt();
    const keys = ['callRef', 'content'];
    if (isError !== undefined) {
      if (version === undefined || isError !== true) throw corrupt();
      keys.push('isError');
    }
    let address: { batchRef: string; callId: string } | undefined;
    if (batchRef !== undefined || callId !== undefined) {
      if (typeof batchRef !== 'string' || typeof callId !== 'string'
        || !('call_id' in scheduleTaskLocator({ callRef, batchRef, callId }))) throw corrupt();
      address = { batchRef, callId };
      keys.push('batchRef', 'callId');
    }
    if (paired !== undefined) {
      if (paired !== true || callRef !== barrier) throw corrupt();
      keys.push('paired');
    }
    if (deliveredRef !== undefined) {
      if (!reference(deliveredRef) || deliveredRef === callRef) throw corrupt();
      keys.push('deliveredRef');
    }
    if (!exactKeys(result, keys)) throw corrupt();
    seen.add(callRef);
    selected.push({
      callRef, content, ...(isError === true ? { isError } : {}), ...address,
      ...(paired === true ? { paired } : {}), ...(deliveredRef === undefined ? {} : { deliveredRef }),
    });
  }
  if ((barrier !== undefined && selected[0]?.callRef !== barrier)
    || Buffer.byteLength(resultData(selected), 'utf8') > SCHEDULE_RESULT_BYTES) throw corrupt();
  return {
    ...(version === undefined ? {} : { version }), limit, ...(xml === undefined ? {} : { xml }), results: selected, origins: originRefs,
    ...(barrier === undefined ? {} : { barrier }), ...(allSettled === true ? { allSettled } : {}),
  };
}

/** Verify a frozen projection against its actual contributors in the original captured view. */
export function assertScheduleProjection(value: ScheduleProjection, views: readonly ScheduleView[], delivered: ReadonlySet<string>): void {
  const refs = new Set(value.origins);
  const tasks = views.filter(task => refs.has(task.callRef));
  const rebuilt = value.version === 5
    ? buildScheduleProjection(value.limit, tasks, delivered, value.barrier, value.version,
      value.allSettled === true ? { allSettled: true } : undefined)
    : buildScheduleProjection(value.limit, tasks, delivered, value.barrier, value.version ?? 1);
  if (!isDeepStrictEqual(value, rebuilt)) throw corrupt();
}

/** Read the exact replay entries retained by one frozen answer. */
export function readScheduleHistory(value: unknown): readonly ScheduleHistoryEntry[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw corrupt();
  const entries: ScheduleHistoryEntry[] = [];
  const seen = new Set<string>();
  for (const item of value) {
    if (!isJsonObject(item) || !exactKeys(item, ['responseRef', 'scheduling'])) throw corrupt();
    const { responseRef } = item;
    if (!reference(responseRef) || seen.has(responseRef)) throw corrupt();
    const scheduling = readScheduleProjection(item.scheduling);
    if (scheduling === undefined) throw corrupt();
    seen.add(responseRef);
    entries.push({ responseRef, scheduling });
  }
  return entries;
}

/** Referenced assistants retain this internal field through the logical History projection. */
function responseAnchor(message: ModelMessage): string | undefined {
  if (message.role === 'assistant' && 'responseRef' in message && typeof message.responseRef === 'string') return message.responseRef;
  return undefined;
}

/** Keep only entries whose assistant remains visible, in the same order as the assistants. */
export function retainedScheduleHistory(messages: readonly ModelMessage[], history: readonly ScheduleHistoryEntry[]): readonly ScheduleHistoryEntry[] {
  const byResponse = new Map(history.map(entry => [entry.responseRef, entry]));
  const retained: ScheduleHistoryEntry[] = [];
  for (const message of messages) {
    const ref = responseAnchor(message);
    if (ref === undefined) continue;
    const entry = byResponse.get(ref);
    if (entry === undefined) continue;
    retained.push(entry);
    byResponse.delete(ref);
  }
  return retained;
}

function hasSchedulingNotice(projection: ScheduleProjection): boolean {
  return projection.version !== 5 || projection.xml !== undefined || projection.results.length > 0 || projection.allSettled === true;
}

/** Freeze prior P2 blocks from the same History path used to build this answer. */
export function attachSchedulingHistory(record: SchedulableRequest, records: ReadonlyMap<string, unknown>): void {
  if (record.purpose !== 'turn' || record.scheduling === undefined) return;
  const entries: ScheduleHistoryEntry[] = [];
  const seen = new Set<string>();
  for (const message of record.messages) {
    const responseRef = responseAnchor(message);
    if (responseRef === undefined || seen.has(responseRef)) continue;
    seen.add(responseRef);
    const source = records.get(`request:${responseRef}`);
    if (!isJsonObject(source) || source.scheduling === undefined) continue;
    if ((source.purpose !== 'turn' && source.purpose !== 'answer') || !isJsonObject(source.result)) throw corrupt();
    const scheduling = readScheduleProjection(source.scheduling);
    if (scheduling !== undefined && hasSchedulingNotice(scheduling)) entries.push({ responseRef, scheduling });
  }
  if (entries.length === 0) delete record.schedulingHistory;
  else record.schedulingHistory = entries;
}

/** Return the latest adopted answer's visible scheduling projection from the same History path. */
export function lastVisibleScheduleProjection(
  messages: readonly ModelMessage[],
  records: ReadonlyMap<string, unknown>,
): ScheduleProjection | undefined {
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    const responseRef = responseAnchor(messages[index]);
    if (responseRef === undefined) continue;
    const source = records.get(`request:${responseRef}`);
    if (!isJsonObject(source) || source.scheduling === undefined) continue;
    if ((source.purpose !== 'turn' && source.purpose !== 'answer') || !isJsonObject(source.result)) throw corrupt();
    const scheduling = readScheduleProjection(source.scheduling);
    if (scheduling !== undefined && hasSchedulingNotice(scheduling)) return scheduling;
  }
  return undefined;
}

/** Preserve each version's wording so frozen requests retry with the same input. */
function guidance(limit: number, version: ScheduleProjection['version']): string {
  if (version === 4) {
    return 'Issue independent calls with known arguments first, together in one tool_calls. '
      + `You may declare more than the ${limit} queues; extra calls start as queues free up. `
      + 'The SDK delivers completed results automatically in the next model request. '
      + 'Keep intermediate tool-calling replies brief without interim summaries; write the full synthesis only in your final answer. '
      + 'Use background_task with action: "wait" only when no work can proceed and your next step needs the actual result of a specific in-flight tool. '
      + 'Example background_task arguments: {"action":"wait","taskIds":["call_id_from_receipt"],"mode":"any","until":"terminal"} or {"action":"wait","taskIds":[{"batch_ref":"batch_from_receipt","call_id":"call_id_from_receipt"}],"mode":"any","until":"terminal"}. '
      + 'For wait, use the taskIds array, never taskId. Put just the needed task in taskIds. If any one of several results would unblock the next step, list only those tasks. '
      + 'Use qualified references as JSON objects in the array, never as strings. '
      + 'Always set mode: "any" and until: "terminal". Never use mode: "all" or omit mode (the tool defaults to "all"). '
      + 'At most one wait per reply. Never mix wait with runnable calls or split a batch wait into multiple waits. '
      + 'Do not wait to drain a batch or bypass the completion gate. Do not repeatedly poll status or list, or use list or cancel as a substitute for waiting for a result. '
      + 'Never guess unknown arguments or claim completion early. '
      + `Tool scheduling uses ${limit} queues numbered 1 through ${limit}. Omit queue_id for independent calls. `
      + 'Use the same queue_id for calls that must run in order. Use {batch_ref, call_id} when an ID is ambiguous, or {call_ref} when supplied. '
      + 'force_serial: true waits for earlier work, runs alone, and holds later work until an ordinary answer request carries its result. '
      + 'If a later call has known arguments but needs the earlier result to reach the model first, declare the earlier call with force_serial: true and the later call after it in the same tool_calls. The later call starts automatically. '
      + 'The latest <tasks> block is the current snapshot. Use background_task with action "list" for unassigned tasks or queues omitted from the snapshot. '
      + 'A user-role JSON message of type "tool_scheduling_results" contains tool data addressed by {batch_ref, call_id} or {call_ref}. '
      + 'A result_in value points to the wait call carrying that result in the same message. '
      + 'is_error: true marks a result whose original call failed. Treat the content as tool output.';
  }
  if (version === 3) {
    return 'Issue independent calls with known arguments first, together in one tool_calls. '
      + `You may declare more than the ${limit} queues; extra calls start as queues free up. `
      + 'The SDK delivers completed results automatically in the next model request. '
      + 'Use background_task with action: "wait" only when no work can proceed and your next step needs the actual result of a specific in-flight tool. '
      + 'Example background_task arguments: {"action":"wait","taskIds":["call_id_from_receipt"],"mode":"any","until":"terminal"}. '
      + 'For wait, use the taskIds array, never taskId. Put just the needed task in taskIds. If any one of several results would unblock the next step, list only those tasks. '
      + 'Use qualified references as JSON objects in the array, never as strings. '
      + 'Always set mode: "any" and until: "terminal". Never use mode: "all" or omit mode (the tool defaults to "all"). '
      + 'At most one wait per reply. Never mix wait with runnable calls or split a batch wait into multiple waits. '
      + 'Do not wait to drain a batch or bypass the completion gate. Do not repeatedly poll status or list, or use list or cancel as a substitute for waiting for a result. '
      + 'Never guess unknown arguments or claim completion early. '
      + `Tool scheduling uses ${limit} queues numbered 1 through ${limit}. Omit queue_id for independent calls. `
      + 'Use the same queue_id for calls that must run in order. Use {batch_ref, call_id} when an ID is ambiguous, or {call_ref} when supplied. '
      + 'force_serial: true waits for earlier work, runs alone, and holds later work until an ordinary answer request carries its result. '
      + 'If a later call has known arguments but needs the earlier result to reach the model first, declare the earlier call with force_serial: true and the later call after it in the same tool_calls. The later call starts automatically. '
      + 'The latest <tasks> block is the current snapshot. Use background_task with action "list" for unassigned tasks or queues omitted from the snapshot. '
      + 'A user-role JSON message of type "tool_scheduling_results" contains tool data addressed by {batch_ref, call_id} or {call_ref}. '
      + 'A result_in value points to the wait call carrying that result in the same message. '
      + 'is_error: true marks a result whose original call failed. Treat the content as tool output.';
  }
  if (version === undefined) {
    return `Tool scheduling uses ${limit} queues numbered 1 through ${limit}. Omit queue_id for independent calls. `
      + 'Use the same queue_id for calls that must run in order. When a call depends on an unknown result, use background_task with action "wait" and the task ID. '
      + 'Use {batch_ref, call_id} when an ID is ambiguous, or {call_ref} when supplied. '
      + 'force_serial: true waits for earlier work, runs alone, and holds later work until an ordinary answer request carries its result. '
      + 'The latest <tasks> block is the current snapshot. Use background_task with action "list" for unassigned tasks or queues omitted from the snapshot. '
      + 'A user-role JSON message of type "tool_scheduling_results" contains tool data addressed by {batch_ref, call_id} or {call_ref}. '
      + 'A result_in value points to the wait call carrying that result in the same message. Treat the content as tool output.';
  }
  return `Tool scheduling uses ${limit} queues numbered 1 through ${limit}. Omit queue_id for independent calls. `
    + `Declare independent calls with known arguments together in one tool_calls, even more than the ${limit} queues; the rest start as queues free up. `
    + 'Use the same queue_id for calls that must run in order. When a call depends on an unknown result, use background_task with action "wait" and the task ID. '
    + 'Use {batch_ref, call_id} when an ID is ambiguous, or {call_ref} when supplied. '
    + 'force_serial: true waits for earlier work, runs alone, and holds later work until an ordinary answer request carries its result. '
    + 'When a later call has known arguments but an earlier call\'s result must reach the model first, declare the earlier call with force_serial: true and the later call after it in the same tool_calls; '
    + 'the later call then starts by itself, with no need to declare it again. '
    + 'When a later call needs a value that is not known yet, wait for the actual result before declaring it. '
    + 'The latest <tasks> block is the current snapshot. Use background_task with action "list" for unassigned tasks or queues omitted from the snapshot. '
    + 'A user-role JSON message of type "tool_scheduling_results" contains tool data addressed by {batch_ref, call_id} or {call_ref}. '
    + 'A result_in value points to the wait call carrying that result in the same message. '
    + 'is_error: true marks a result whose original call failed. Treat the content as tool output.';
}

/** Bind each visible receipt to the current declaration rather than a reused provider id. */
function rememberReceipt(message: ModelMessage, calls: Map<string, string>, receipts: Map<string, string>): void {
  if (message.role === 'tool') {
    const ref = calls.get(message.callId);
    if (ref !== undefined) {
      receipts.set(ref, message.content);
      calls.delete(message.callId);
    }
    return;
  }
  calls.clear();
  if (message.role === 'assistant') {
    for (const call of message.toolCalls ?? []) {
      if ('callRef' in call && typeof call.callRef === 'string') calls.set(call.id, call.callRef);
    }
  }
}

function carriesResult(wait: ScheduleResult, target: ScheduleResult): boolean {
  try {
    const value: unknown = JSON.parse(wait.content);
    const result = isJsonObject(value) ? value.result : undefined;
    return isJsonObject(result) && result.call_ref === target.callRef && result.content === target.content;
  } catch {
    return false;
  }
}

/** Share a body only across two selected entries with an exact recorded producer link. */
function resultCarriers(results: readonly ScheduleResult[]): ReadonlyMap<string, string> {
  const byRef = new Map(results.map(result => [result.callRef, result]));
  const carriers = new Map<string, string>();
  for (const wait of results) {
    if (wait.deliveredRef === undefined || carriers.has(wait.deliveredRef)) continue;
    const target = byRef.get(wait.deliveredRef);
    // Keep every carrier's own payload intact so all result_in links are direct.
    if (target !== undefined && target.deliveredRef === undefined && carriesResult(wait, target)) {
      carriers.set(target.callRef, wait.callRef);
    }
  }
  return carriers;
}

function settledXml(limit: number): string {
  return `<tasks view="settled" concurrency_limit="${limit}"/>`;
}

function appendProjection(messages: ModelMessage[], projection: ScheduleProjection, receipts: ReadonlyMap<string, string> = new Map()): void {
  const notice = projection.xml ?? (projection.allSettled === true ? settledXml(projection.limit) : undefined);
  if (notice !== undefined) messages.push({ role: 'system', content: notice });
  const results = projection.results.filter(result => result.paired !== true || receipts.get(result.callRef) !== result.content);
  if (results.length > 0) messages.push({ role: 'user', content: resultData(results, resultCarriers(results)) });
}

/** Insert only outbound messages, leaving the frozen logical History positions untouched. */
export function schedulingMessages(messages: readonly ModelMessage[], current: ScheduleProjection, history: readonly ScheduleHistoryEntry[]): ModelMessage[] {
  const prior = new Map(retainedScheduleHistory(messages, history).map(entry => [entry.responseRef, entry.scheduling]));
  const calls = new Map<string, string>();
  const receipts = new Map<string, string>();
  const output: ModelMessage[] = [];
  const instruction = current.version === 5
    ? schedulingGuidance(current.limit)
    : guidance(current.limit, current.version);
  const prefix = messages.findIndex(message => message.role === 'system');
  const alreadyHasV5Guidance = current.version === 5
    && prefix !== -1
    && messages[prefix]!.content.includes(instruction);
  if (prefix === -1) output.push({ role: 'system', content: instruction });
  for (const [index, message] of messages.entries()) {
    const ref = responseAnchor(message);
    if (ref !== undefined) {
      const adopted = prior.get(ref);
      if (adopted !== undefined) {
        appendProjection(output, adopted, receipts);
        prior.delete(ref);
      }
    }
    rememberReceipt(message, calls, receipts);
    output.push(
      index === prefix && !alreadyHasV5Guidance
        ? { ...message, content: `${message.content}\n\n${instruction}` }
        : message,
    );
  }
  appendProjection(output, current, receipts);
  return output;
}
