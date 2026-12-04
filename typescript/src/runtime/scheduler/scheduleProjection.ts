/** Frozen scheduling input (version 5), static scheduling prefix asset loader, and provider-only scheduling messages. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
} from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage } from '../../llm/types.js';
import { isJsonObject, serializedInnerJsonBytes } from '../../util/json.js';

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

/** One task from a fixed Turn view, in its original admission order. */
export type ScheduleView = {
  readonly callRef: string;
  readonly callId: string;
  readonly batchRef: string;
  readonly name: string;
  readonly state: 'queued' | 'running' | 'completed' | 'failed' | 'cancelled' | 'not-executed' | 'backgrounded';
  /** The original bounded model receipt, including a p1 continuation when needed. */
  readonly content?: string;
  /** Error outcome from the original call. */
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
};

export type ScheduleProjection = {
  readonly version: 5;
  readonly limit: number;
  /** Present only when there is an active task (`running` or `queued`). */
  readonly xml?: string;
  /** Any late results selected for this request. */
  readonly results: readonly ScheduleResult[];
  /** Producers that contributed any visible metadata, count, or result. */
  readonly origins: readonly string[];
  /** Every task the model last saw in flight has settled. */
  readonly allSettled?: true;
};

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
export const SCHEDULE_RESULT_BYTES = BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES;
const XML_ATTRIBUTE_BYTES = 512;
const RESULT_DATA_TYPE = 'tool_scheduling_results';
const RESULT_DATA_OVERHEAD = Buffer.byteLength(resultData([]), 'utf8');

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
  const escaped = value.replace(/[&<>"'\t\n\r]/g, character => XML_ENTITIES[character]!);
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

/** Show representatives in admission order without exposing internal slots. */
function activeXml(limit: number, tasks: readonly ScheduleView[]): string {
  const running = tasks.filter(task => task.state === 'running');
  const queued = tasks.filter(task => task.state === 'queued');
  const header = `<tasks view="active" concurrency_limit="${limit}" running_count="${running.length}" queued_count="${queued.length}"`;
  const rows: string[] = [];
  if (running.length > 0) rows.push(taskLine('running', running[0]!));
  if (queued.length > 0) rows.push(taskLine('next', queued[0]!));
  if (queued.length > 1) rows.push(taskLine('tail', queued[queued.length - 1]!));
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
  return typeof content === 'string'
    && content.isWellFormed()
    && serializedInnerJsonBytes(content) <= MAX_TOOL_OUTPUT_BYTES;
}

function needsLateResult(task: ScheduleView, delivered: ReadonlySet<string>): boolean {
  return task.ack !== undefined && task.state !== 'queued' && task.state !== 'running' && !delivered.has(task.callRef);
}

/** Take a bounded prefix of late results in terminal commit order (with single-item forward progress). The rest stays pending. */
function selectResults(tasks: readonly ScheduleView[], delivered: ReadonlySet<string>): ScheduleResult[] {
  const ready = tasks.filter(task => task.content !== undefined && needsLateResult(task, delivered));
  ready.sort((left, right) => (left.terminalOrder ?? Number.MAX_SAFE_INTEGER) - (right.terminalOrder ?? Number.MAX_SAFE_INTEGER));
  const results: ScheduleResult[] = [];
  let bytes = RESULT_DATA_OVERHEAD;
  for (const task of ready) {
    const { callRef, content, deliveredRef, isError } = task;
    if (!boundedResult(content) || (deliveredRef !== undefined && (!reference(deliveredRef) || deliveredRef === callRef))) throw corrupt();
    const locator = scheduleTaskLocator(task);
    const result: ScheduleResult = {
      callRef, content,
      ...(isError === true ? { isError } : {}),
      ...('call_id' in locator ? { batchRef: locator.batch_ref, callId: locator.call_id } : {}),
      ...(deliveredRef === undefined ? {} : { deliveredRef }),
    };
    const size = Buffer.byteLength(JSON.stringify(resultEntry(result)), 'utf8') + (results.length === 0 ? 0 : 1);
    if (results.length > 0 && bytes + size > SCHEDULE_RESULT_BYTES) break;
    results.push(result);
    bytes += size;
  }
  return results;
}

function exactKeys(value: Record<string, unknown>, keys: readonly string[]): boolean {
  return Object.keys(value).length === keys.length && keys.every(key => Object.hasOwn(value, key));
}

/** Freeze a version-5 view and the actual late-result selection without advancing delivery. */
export function buildScheduleProjection(
  limit: number,
  tasks: readonly ScheduleView[],
  delivered: ReadonlySet<string>,
  options?: { readonly allSettled?: true },
): ScheduleProjection {
  if (!positiveInteger(limit)) throw corrupt();
  const byRef = new Map<string, ScheduleView>();
  for (const task of tasks) {
    if (!reference(task.callRef) || byRef.has(task.callRef)) throw corrupt();
    byRef.set(task.callRef, task);
  }
  if (options !== undefined && !exactKeys(options as Record<string, unknown>, Object.keys(options).filter(k => k === 'allSettled'))) throw corrupt();
  const { allSettled } = options ?? {};
  const active = tasks.filter(({ state }) => state === 'running' || state === 'queued');
  const needsNotice = active.length > 0;
  if (allSettled === true && needsNotice) throw corrupt();
  const origins = new Set<string>();
  for (const { callRef } of active) origins.add(callRef);
  const xml = needsNotice ? activeXml(limit, active) : undefined;
  const results = selectResults(tasks, delivered);
  for (const { callRef } of results) origins.add(callRef);
  return {
    version: 5,
    limit,
    ...(xml === undefined ? {} : { xml }),
    results,
    origins: [...origins].sort(),
    ...(allSettled === true ? { allSettled: true as const } : {}),
  };
}

// This grammar only admits emitted markup and escaped attributes.
const ATTRIBUTE_TEXT = String.raw`(?:[^<>&"'\t\n\r]|&(?:amp|lt|gt|quot|apos|#9|#10|#13);)+`;
const TASK_LOCATOR = `(?:call_id="${ATTRIBUTE_TEXT}" batch_ref="${ATTRIBUTE_TEXT}"|call_ref="${ATTRIBUTE_TEXT}")`;
const TASK_ROWS = ['running', 'next', 'tail'].map(tag => `\\n    <${tag} ${TASK_LOCATOR}(?: tool="${ATTRIBUTE_TEXT}")?/>`);
const [RUNNING_ROW, NEXT_ROW, TAIL_ROW] = TASK_ROWS;
const QUEUED_ROWS = `${NEXT_ROW}(?:${TAIL_ROW})?`;
const ACTIVE_XML = new RegExp(
  `^<tasks view="active" concurrency_limit="([1-9]\\d*)" running_count="\\d+" queued_count="\\d+"`
    + `(?:/>|>(?:${RUNNING_ROW}(?:${QUEUED_ROWS})?|${QUEUED_ROWS})\\n</tasks>)$`, 'u',
);

/** Read a frozen version-5 envelope without taking any editable data from the live task table. */
export function readScheduleProjection(value: unknown): ScheduleProjection | undefined {
  if (value === undefined) return undefined;
  if (!isJsonObject(value)) throw corrupt();
  const { version, limit, xml, results, origins } = value;
  if (version !== 5) throw corrupt();
  const keys = ['version', 'limit', 'results', 'origins'];
  let allSettled: true | undefined;
  if (value.allSettled !== undefined) {
    if (value.allSettled !== true || xml !== undefined) throw corrupt();
    allSettled = true;
    keys.push('allSettled');
  }
  if (xml !== undefined) keys.push('xml');
  if (!exactKeys(value, keys) || !positiveInteger(limit) || !Array.isArray(origins) || !Array.isArray(results)) throw corrupt();
  if (xml !== undefined) {
    if (typeof xml !== 'string' || Buffer.byteLength(xml, 'utf8') > SCHEDULE_XML_BYTES || INVALID_XML_CHAR.test(xml)) throw corrupt();
    const notice = ACTIVE_XML.exec(xml);
    if (notice?.[0] !== xml || notice[1] !== String(limit)) throw corrupt();
  }
  const originRefs: string[] = [];
  for (const ref of origins) {
    const previous = originRefs.at(-1);
    if (!reference(ref) || (previous !== undefined && previous >= ref)) throw corrupt();
    originRefs.push(ref);
  }
  const contributors = new Set(originRefs);
  const selected: ScheduleResult[] = [];
  const seen = new Set<string>();
  for (const result of results) {
    if (!isJsonObject(result)) throw corrupt();
    const { callRef, batchRef, callId, content, deliveredRef, isError } = result;
    if (typeof callRef !== 'string' || !contributors.has(callRef) || seen.has(callRef) || !boundedResult(content)) throw corrupt();
    const resultKeys = ['callRef', 'content'];
    if (isError !== undefined) {
      if (isError !== true) throw corrupt();
      resultKeys.push('isError');
    }
    let address: { batchRef: string; callId: string } | undefined;
    if (batchRef !== undefined || callId !== undefined) {
      if (typeof batchRef !== 'string' || typeof callId !== 'string'
        || !('call_id' in scheduleTaskLocator({ callRef, batchRef, callId }))) throw corrupt();
      address = { batchRef, callId };
      resultKeys.push('batchRef', 'callId');
    }
    if (deliveredRef !== undefined) {
      if (!reference(deliveredRef) || deliveredRef === callRef) throw corrupt();
      resultKeys.push('deliveredRef');
    }
    if (!exactKeys(result, resultKeys)) throw corrupt();
    seen.add(callRef);
    selected.push({
      callRef, content, ...(isError === true ? { isError } : {}), ...address,
      ...(deliveredRef === undefined ? {} : { deliveredRef }),
    });
  }
  if (Buffer.byteLength(resultData(selected), 'utf8') > SCHEDULE_RESULT_BYTES) throw corrupt();
  return {
    version: 5,
    limit,
    ...(xml === undefined ? {} : { xml }),
    results: selected,
    origins: originRefs,
    ...(allSettled === true ? { allSettled } : {}),
  };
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
  return projection.xml !== undefined || projection.results.length > 0 || projection.allSettled === true;
}

/** Freeze prior P2 blocks from the same History path used to build this Turn request. */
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
    if (source.purpose !== 'turn' || !isJsonObject(source.result)) throw corrupt();
    const scheduling = readScheduleProjection(source.scheduling);
    if (scheduling !== undefined && hasSchedulingNotice(scheduling)) entries.push({ responseRef, scheduling });
  }
  if (entries.length === 0) delete record.schedulingHistory;
  else record.schedulingHistory = entries;
}

/** Return the latest adopted Turn request's visible scheduling projection from the same History path. */
export function lastVisibleScheduleProjection(
  messages: readonly ModelMessage[],
  records: ReadonlyMap<string, unknown>,
): ScheduleProjection | undefined {
  for (let index = messages.length - 1; index >= 0; index -= 1) {
    const responseRef = responseAnchor(messages[index]!);
    if (responseRef === undefined) continue;
    const source = records.get(`request:${responseRef}`);
    if (!isJsonObject(source) || source.scheduling === undefined) continue;
    if (source.purpose !== 'turn' || !isJsonObject(source.result)) throw corrupt();
    const scheduling = readScheduleProjection(source.scheduling);
    if (scheduling !== undefined && hasSchedulingNotice(scheduling)) return scheduling;
  }
  return undefined;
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

/** Format selected late scheduling results into the canonical JSON payload string. */
export function formatScheduleResultsContent(results: readonly ScheduleResult[]): string {
  return resultData(results, resultCarriers(results));
}

function settledXml(limit: number): string {
  return `<tasks view="settled" concurrency_limit="${limit}"/>`;
}

function appendProjection(messages: ModelMessage[], projection: ScheduleProjection): void {
  const notice = projection.xml ?? (projection.allSettled === true ? settledXml(projection.limit) : undefined);
  if (notice !== undefined) {
    messages.push({ role: 'event', event: RESULT_DATA_TYPE, content: notice });
  }
  if (projection.results.length > 0) {
    messages.push({
      role: 'event',
      event: RESULT_DATA_TYPE,
      content: resultData(projection.results, resultCarriers(projection.results)),
    });
  }
}

/** Insert only outbound messages, leaving the frozen logical History positions untouched. */
export function schedulingMessages(messages: readonly ModelMessage[], current: ScheduleProjection, history: readonly ScheduleHistoryEntry[]): ModelMessage[] {
  const prior = new Map(retainedScheduleHistory(messages, history).map(entry => [entry.responseRef, entry.scheduling]));
  const output: ModelMessage[] = [];
  const instruction = schedulingGuidance(current.limit);
  const prefix = messages.findIndex(message => message.role === 'system');
  const alreadyHasGuidance = prefix !== -1 && messages[prefix]!.content.includes(instruction);
  if (prefix === -1) output.push({ role: 'system', content: instruction });
  for (const [index, message] of messages.entries()) {
    const ref = responseAnchor(message);
    if (ref !== undefined) {
      const adopted = prior.get(ref);
      if (adopted !== undefined) {
        appendProjection(output, adopted);
        prior.delete(ref);
      }
    }
    output.push(
      index === prefix && !alreadyHasGuidance
        ? { ...message, content: `${message.content}\n\n${instruction}` }
        : message,
    );
  }
  appendProjection(output, current);
  return output;
}
