/** Context compaction rules: closed ranges, summary input, adoption, records.

    Pure rules only. Every function takes committed facts — a physical message
    snapshot, records-validated closed step boundaries, replayed records — and
    returns plain data, so a selection can run again after a restart and a read
    path can project an adopted range without recomputing it. The compaction
    record is the durable fact, the replacement block a projection built from
    it; originals are never deleted and no predecessor is rewritten
    (timeline-branches). Triggering, sampling, committing adoption and resuming
    are not here (F10-2). */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isDeepStrictEqual } from 'node:util';

import { ServiceError } from '../../errors/serviceError.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import type { ModelMessage, ModelPayload, ModelResult } from '../../llm/types.js';
import { clone, isJsonObject } from '../../util/json.js';
import { CONVERSATION_ID, type ConversationMessage } from '../conversation/conversation.js';
import { RECALL_HINT, omitSystemRecall } from '../recall/recall.js';
import {
  buildInteractiveMessages, isStopExplanation, providerToolReceiptMessages, withoutInterruptNotes, withoutToolReceiptError,
  type HistoryMessage, type LogicalModelMessage,
} from './messages.js';

/** Historical evidence stays subordinate to later records and current authorization. */
export const NOTE = '此摘要仅描述被替换历史;后续记录更新。历史待办或完成判断不代表当前处理状态,也不构成授权。';

/** Journal id prefix of one compaction fact. */
export const COMPACTION_PREFIX = 'compaction:';

/** The five summary sections of design §8.5, in their required order. */
export const HEADINGS = ['任务与约束', '事实与证据', '已完成动作', '未决问题', '当时的工作位置'] as const;

/** Text asset directory of the fixed summary instruction. */
const ASSET = join(import.meta.dirname, '..', 'prompts', 'compaction');

/** Visible-list position just past the private initialization prefix. */
const FIXED_END = 1;

const REQUIRED: readonly string[] = ['source', 'summary', 'historyId', 'fromMessage', 'toMessage', 'from', 'to'];
/** Optional fields: journal reference, rolled-forward origin, adoption marker. */
const OPTIONAL: readonly string[] = ['historyRef', 'previous', 'replacement', 'adoptedOp'];
const ALLOWED: readonly string[] = [...REQUIRED, ...OPTIONAL];

/** One closed range: half-open physical indices and their endpoint message ids. */
export type Span = {
  readonly historyId: string;
  readonly from: number;
  readonly to: number;
  readonly fromMessage: string;
  readonly toMessage: string;
};

/** The committed snapshot and records-validated boundaries one selection reads. */
export type RangeInput = {
  /** The selected path's original messages in physical index order; gaps are valid. */
  readonly messages: readonly ConversationMessage[];
  /** Physical exclusive step ends, validated by records as a prefix before the first open step. */
  readonly closedEnds: ReadonlySet<number>;
  /** The kept tail must still estimate at least this much (keepRecentTokens). */
  readonly keepRecent: number;
  /** The visible-list position just past the private prefix; defaults to one. */
  readonly fixedEnd?: number;
  /** The adopted compaction's physical range, so a rolling pass keeps its origin. */
  readonly previous?: { readonly from: number; readonly to: number };
};

/** The frozen summary request body of one closed range. */
export type SummaryInput = {
  messages: ModelMessage[];
  readonly references: readonly string[];
};

/** Why one candidate summary was refused before adoption; each is final. */
export type Rejection = 'not-stopped' | 'tool-calls' | 'structure' | 'empty-section' | 'unknown-reference';

/** One adoption verdict: an accepted body, or a structured refusal. */
export type SummaryVerdict =
  | { readonly accepted: true; readonly text: string; readonly reason: null }
  | { readonly accepted: false; readonly text: null; readonly reason: Rejection };

/** One compaction fact: the closed range, its summary request and its origin. */
export type CompactionRecord = Span & {
  /** The request this compaction replaces, and the suffix of its journal id. */
  readonly source: string;
  /** The summary request that produced the adopted text. */
  readonly summary: string;
  /** Journal reference of the history this range belongs to. */
  readonly historyRef?: string;
  /** The compaction this one rolls forward from. */
  readonly previous?: string;
  /** The replacement request adoption attached; a compaction has at most one. */
  readonly replacement?: string;
  readonly adoptedOp?: string;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** A positive integer count; a fraction, a boolean or a non-safe value is not one. */
function positive(value: number): boolean {
  return Number.isSafeInteger(value) && value > 0;
}

/** The input allowance `B = W - O - H` of design §8.5.

    Window and output reservation must be positive, headroom non-negative and
    the remainder positive: a configuration that leaves no room for input is
    refused here instead of surfacing as a negative budget mid-turn. */
export function inputBudget(contextTokens: number, maxOutputTokens: number, headroomTokens: number): number {
  if (!positive(contextTokens) || !positive(maxOutputTokens)) throw new ServiceError('invalid-limits');
  if (!Number.isSafeInteger(headroomTokens) || headroomTokens < 0) throw new ServiceError('invalid-limits');
  const budget = contextTokens - maxOutputTokens - headroomTokens;
  if (budget <= 0) throw new ServiceError('invalid-limits');
  return budget;
}

/** Whether one input estimate may be dispatched; equal to the budget is not. */
export function fits(estimate: number, budget: number): boolean {
  return estimate < budget;
}

/** The journal id of one physically ordered message record. */
function messageKey(conversationId: string, index: number): string {
  return conversationId === CONVERSATION_ID ? `message:${index}` : `message:${conversationId}:${index}`;
}

/** One closed range over the half-open indices `[from, to)`. */
function spanOf(conversationId: string, from: number, to: number): Span {
  return {
    historyId: conversationId,
    from,
    to,
    fromMessage: messageKey(conversationId, from),
    toMessage: messageKey(conversationId, to - 1),
  };
}

/** Estimate one message list with the shared estimator: one formula for every input.

    `estimateInputTokens` serializes only messages and tools, so the placeholder
    model and output ceiling below cannot change the result. */
function estimateMessages(messages: readonly HistoryMessage[]): number {
  const payload: ModelPayload = { model: '', maxOutputTokens: 0, messages: providerToolReceiptMessages(buildInteractiveMessages(messages)) };
  return estimateInputTokens(payload);
}

/** Map the physical rolling range to the visible position scanning resumes from. */
function originOf(
  messages: readonly ConversationMessage[],
  previous: RangeInput['previous'],
  fixedEnd: number,
): { from: number; scan: number } | null {
  if (previous === undefined) {
    const first = messages[fixedEnd];
    return first === undefined ? null : { from: first.index, scan: fixedEnd };
  }
  const { from, to } = previous;
  const end = (messages.at(-1)?.index ?? -1) + 1;
  if (!Number.isSafeInteger(from) || !Number.isSafeInteger(to)) throw new ServiceError('invalid-change');
  if (from < 0 || from >= to || to > end) throw new ServiceError('invalid-change');
  const start = messages.findIndex(message => message.index === from);
  const last = messages.findIndex(message => message.index === to - 1);
  if (start < 0 || last < start) throw new ServiceError('invalid-change');
  return { from, scan: last + 1 };
}

/** Select the longest closed range whose kept tail still meets `keepRecent`.

    Records supplies physical step ends that cannot cross the first open step;
    context only chooses among them. The range starts after the fixed prefix,
    or at an earlier compaction's physical origin, and a rolling pass only
    extends its end. Budget estimates use the actual visible tail after each
    cut, never a physical index as an array offset. With no legal cut it returns
    null and the caller reports its own budget error. */
export function closedRange(conversationId: string, input: RangeInput): Span | null {
  const fixedEnd = input.fixedEnd ?? FIXED_END;
  if (!positive(input.keepRecent)) throw new ServiceError('invalid-limits');
  if (!Number.isSafeInteger(fixedEnd) || fixedEnd < 0 || fixedEnd > input.messages.length) throw new ServiceError('invalid-change');
  const origin = originOf(input.messages, input.previous, fixedEnd);
  if (origin === null) return null;
  for (let position = input.messages.length - 1; position >= origin.scan; position -= 1) {
    const end = input.messages[position].index + 1;
    if (!input.closedEnds.has(end)) continue;
    if (estimateMessages(input.messages.slice(position + 1)) >= input.keepRecent) return spanOf(conversationId, origin.from, end);
  }
  return null;
}

/** The journal-level ids one committed message carries. */
function identities(message: ConversationMessage): string[] {
  const ids = [message.requestId, message.callRef].filter((id): id is string => typeof id === 'string');
  for (const call of message.toolCalls ?? []) ids.push(call.callRef, call.id);
  return ids;
}

/** Only visible messages whose stable physical identities fall in this range. */
function messagesInRange(messages: readonly ConversationMessage[], span: Span): ConversationMessage[] {
  return messages.filter(message => message.index >= span.from && message.index < span.to);
}

/** Every object the summary may cite: the identities inside the range.

    Message record ids, request ids, tool call references and provider call ids
    of the covered messages, plus the owning conversation. A citation that
    resolves to none of these points outside the replaced history and is
    refused at adoption. Sorted, so an unchanged range yields the same list. */
export function summaryReferences(messages: readonly ConversationMessage[], conversationId: string, span: Span): string[] {
  const refs = new Set<string>([conversationId]);
  for (const message of messagesInRange(messages, span)) {
    if (message.kind === 'interrupt') continue;
    refs.add(messageKey(conversationId, message.index));
    for (const id of identities(message)) refs.add(id);
  }
  return [...refs].sort();
}

/** Summary bodies that omit verified system recall exchanges. Absent replays the original projection. */
export const SUMMARY_MATERIAL_VERSION = 1;

/** Options for one summary-body projection. `version` 1 shares `omitSystemRecall` with recall corpus filtering. */
export type SummaryMaterialOptions = {
  readonly version?: typeof SUMMARY_MATERIAL_VERSION;
  readonly records?: ReadonlyMap<string, unknown>;
};

/** Independent summary-only JSON material; original history remains complete.

    Version 1 removes system recall calls and receipts before the block
    projection. A missing version keeps every entry, which is how summaries
    frozen before that filter still replay. */
export function summaryMaterial(messages: readonly HistoryMessage[], options?: SummaryMaterialOptions): Record<string, unknown>[] {
  const visible = withoutInterruptNotes(messages);
  const source = options?.version === SUMMARY_MATERIAL_VERSION ? omitSystemRecall(visible, options.records) : visible;
  return source.map(message => {
    const material: Record<string, unknown> = { ...message };
    if (message.role === 'assistant' && 'blocks' in material) {
      if (!Array.isArray(material.blocks) || typeof material.content !== 'string') throw corrupt();
      let text = '';
      for (const block of material.blocks) {
        if (!isJsonObject(block) || Object.keys(block).length !== 2 || !Object.hasOwn(block, 'type') || !Object.hasOwn(block, 'text')
          || (block.type !== 'text' && block.type !== 'reasoning') || typeof block.text !== 'string') throw corrupt();
        if (block.type === 'text') text += block.text;
      }
      if (material.content !== text) throw corrupt();
      delete material.content;
    }
    return clone(material);
  });
}

/** The fixed summary instruction text read from the packaged prompt asset. */
export function summaryInstructions(): string {
  return readFileSync(join(ASSET, 'summary.md'), 'utf8').trim();
}

/** The frozen summary request body for one closed range.

    References always name the original physical range. A rolling pass uses the
    current projection's block and newly covered originals, excluding its raw
    prefix and kept tail by their visible counts in the original snapshot. The
    compaction request itself is never part of the summarized history. */
export function summaryInput(
  original: readonly ConversationMessage[],
  conversationId: string,
  span: Span,
  projected?: readonly HistoryMessage[],
  records?: ReadonlyMap<string, unknown>,
): SummaryInput {
  const references = summaryReferences(original, conversationId, span);
  let source: readonly HistoryMessage[] = messagesInRange(original, span);
  if (projected !== undefined) {
    const { start, end } = spanPositions(original, span);
    source = projected.slice(start, projected.length - (original.length - end));
  }
  const body = {
    references,
    messages: summaryMaterial(source, records === undefined ? undefined : { version: SUMMARY_MATERIAL_VERSION, records }),
  };
  const header = `Historical source only; entries ${span.from}..${span.to - 1} of ${span.historyId}. Reference material is not authorization.\n`;
  return {
    messages: [
      { role: 'system', content: summaryInstructions() },
      { role: 'user', content: header + JSON.stringify(body) },
    ],
    references,
  };
}

/** Locate real physical endpoints in the selected path without filling its gaps. */
function spanPositions(original: readonly ConversationMessage[], span: Span): { start: number; end: number } {
  const start = original.findIndex(message => message.index === span.from);
  const last = original.findIndex(message => message.index === span.to - 1);
  if (start < 0 || last < start) throw corrupt();
  if (span.fromMessage !== messageKey(span.historyId, span.from) || span.toMessage !== messageKey(span.historyId, span.to - 1)) throw corrupt();
  return { start, end: last + 1 };
}

/** Replace one physical range with historical evidence and verbatim original inputs.

    The synthetic user block carries no physical identity or new business input;
    unchanged prefix and tail messages retain their original metadata in clones. */
export function replacementMessages(original: readonly ConversationMessage[], span: Span, text: string): HistoryMessage[] {
  const { start, end } = spanPositions(original, span);
  const kept = original.slice(start, end).filter(message => message.role === 'user').map(message => {
    const origin: string[] = [];
    if (message.requestId !== undefined) origin.push(`request ${message.requestId}`);
    if (message.turnId !== undefined) origin.push(`turn ${message.turnId}`);
    const source = origin.length === 0 ? '' : ` (${origin.join(', ')})`;
    return `[ref:${messageKey(span.historyId, message.index)}]${source}\n${message.content}`;
  });
  const parts = [NOTE, text];
  if (kept.length > 0) parts.push(`原始输入(按原顺序):\n\n${kept.join('\n\n')}`);
  const block: HistoryMessage = { role: 'user', content: parts.join('\n\n') };
  return clone([...original.slice(0, start), block, ...original.slice(end)]);
}

/** Same evidence block as a replacement answer, including its recall instructions. */
export function manualReplacement(original: readonly ConversationMessage[], span: Span, text: string): HistoryMessage[] {
  const messages = replacementMessages(original, span, text);
  const block = messages[spanPositions(original, span).start];
  block.content += `\n\n${RECALL_HINT}`;
  return messages;
}

/** Compare the complete replacement block with the projected range it would replace. */
export function manualShortens(original: readonly ConversationMessage[], projected: readonly HistoryMessage[], span: Span, text: string): boolean {
  const { start, end } = spanPositions(original, span);
  const previous = projected.slice(start, projected.length - (original.length - end));
  const replacement = manualReplacement(original, span, text)[start];
  return estimateMessages([replacement]) < estimateMessages(previous);
}

/** Requests frozen before receipt flags used the same History without those fields. */
function frozenReceiptFormat(frozen: readonly unknown[], rebuilt: readonly LogicalModelMessage[]): readonly ModelMessage[] {
  if (frozen.some(message => isJsonObject(message) && message.role === 'tool' && Object.hasOwn(message, 'isError'))) return rebuilt;
  return rebuilt.map(withoutToolReceiptError);
}

/** Read the adopted block through same-snapshot requests and compare wire fields.

    Frozen payloads omit raw history metadata. Their prefix and saved tail must
    match the original wire projection; later visible tail messages may follow. */
export function replacementBlock(
  records: ReadonlyMap<string, unknown>,
  wire: readonly ModelMessage[],
  span: CompactionRecord,
  start: number,
  end: number,
): HistoryMessage {
  const source = records.get(`request:${span.source}`);
  const summary = records.get(`request:${span.summary}`);
  const replacement = records.get(`request:${span.replacement}`);
  if (!isJsonObject(source) || !isJsonObject(summary) || !isJsonObject(replacement)) throw corrupt();
  if (summary.purpose !== 'summary' || summary.summaryFor !== span.source || replacement.replaces !== span.source) throw corrupt();
  const saved = replacement.messages;
  if (!Array.isArray(saved) || saved.length <= start) throw corrupt();
  const rebuilt = frozenReceiptFormat(saved, wire);
  if (!isDeepStrictEqual(saved.slice(0, start), rebuilt.slice(0, start))) throw corrupt();
  const block: unknown = saved[start];
  if (!isJsonObject(block) || Object.keys(block).length !== 2 || block.role !== 'user' || typeof block.content !== 'string') throw corrupt();
  if (!block.content.startsWith(NOTE + '\n\n')) throw corrupt();
  if (!isDeepStrictEqual(saved.slice(start + 1), rebuilt.slice(end, end + saved.length - start - 1))) throw corrupt();
  return { role: 'user', content: block.content };
}

/** Project exactly one latest adopted block from this fixed records snapshot.

    Every adopted range in the conversation must be real and share an origin.
    Rolling ranges choose the greatest physical end; equal ends choose the later
    source in committed insertion order. Unadopted and other histories are ignored. */
export function projectMessages(
  records: ReadonlyMap<string, unknown>,
  original: readonly ConversationMessage[],
  conversationId: string,
): { messages: readonly HistoryMessage[]; compaction: CompactionRecord | null } {
  const ranges = [...checkedCompactions(records).values()].filter(record => record.historyId === conversationId && (record.replacement !== undefined || record.adoptedOp !== undefined));
  if (ranges.length === 0) return { messages: clone(original), compaction: null };
  // The adopted block is checked against the model wire, which has no control
  // slot. The returned slice uses the caller's own indexes, so a physical
  // caller keeps a slot that sits outside the replaced span.
  const visible = withoutInterruptNotes(original);
  const wire = buildInteractiveMessages(visible);
  const physicalAt = new Map(visible.map((message, index) => [index, original.indexOf(message)]));
  let latest: { span: CompactionRecord; start: number; end: number; block: HistoryMessage } | null = null;
  for (const span of ranges) {
    const mapped = spanPositions(visible, span);
    let block: HistoryMessage;
    if (span.adoptedOp === undefined) block = replacementBlock(records, wire, span, mapped.start, mapped.end);
    else {
      const request = records.get(`request:${span.summary}`);
      const op = records.get(`compaction-op:${span.adoptedOp}`);
      if (!isJsonObject(op) || op.status !== 'adopted' || op.compactionRef !== span.source
        || !isJsonObject(request) || request.summaryFor !== span.source || request.purpose !== 'summary'
        || !isJsonObject(request.result) || typeof request.result.text !== 'string' || request.result.stop !== 'stop') throw corrupt();
      block = manualReplacement(visible, span, request.result.text)[mapped.start];
    }
    const start = physicalAt.get(mapped.start);
    const last = physicalAt.get(mapped.end - 1);
    if (start === undefined || last === undefined) throw corrupt();
    if (latest !== null && latest.span.from !== span.from) throw corrupt();
    if (latest === null || span.to >= latest.span.to) latest = { span, start, end: last + 1, block };
  }
  if (latest === null) throw corrupt();
  return {
    messages: clone([...original.slice(0, latest.start), latest.block, ...original.slice(latest.end)]),
    compaction: latest.span,
  };
}

/** Drop stop-explanation projections. They are not stored sources.

    The frozen payload may contain the note, and a later rebuild of that wire
    omits turn facts so it does not reinsert the note. Either side can carry
    it; both must lose it before the one-to-one cursor moves. Counting the
    note would select the next original. */
function withoutStopExplanations<T extends { readonly role?: unknown; readonly content?: unknown }>(messages: readonly T[]): T[] {
  return messages.filter(message => !isStopExplanation(message));
}

/** Recover original sources of a frozen wire prefix at its own preparation version.

    Projection is one-to-one outside the adopted block. Including that block
    includes its whole physical range; each following wire message adds one
    visible original. Message text never chooses an adoption or a later snapshot.
    Stop-explanation notes are projection injections, not originals, so the
    prefix check and this rebuilt wire both ignore them. */
export function sourceMessages(
  records: ReadonlyMap<string, unknown>,
  original: readonly ConversationMessage[],
  frozenProjected: readonly ModelMessage[],
  conversationId: string,
): readonly ConversationMessage[] {
  // Drop control slots before the cursor. A frozen payload never contains
  // them, so counting them here would bind the following business message.
  const visible = withoutInterruptNotes(original);
  const { messages, compaction } = projectMessages(records, visible, conversationId);
  const wire = withoutStopExplanations(buildInteractiveMessages(messages));
  const frozen = withoutStopExplanations(frozenProjected);
  if (!isDeepStrictEqual(frozenReceiptFormat(frozen, wire.slice(0, frozen.length)), frozen)) throw corrupt();
  let sourceEnd = frozen.length;
  if (compaction !== null) {
    const { start, end } = spanPositions(visible, compaction);
    if (sourceEnd > start) sourceEnd = end + sourceEnd - start - 1;
  }
  return clone(visible.slice(0, sourceEnd));
}

/** One structured refusal; the caller decides the persisted error code. */
function refused(reason: Rejection): SummaryVerdict {
  return { accepted: false, text: null, reason };
}

/** The five section bodies in order, or null when the structure is off. */
function sectionBodies(text: unknown): string[] | null {
  if (typeof text !== 'string') return null;
  const pattern = new RegExp(`^(?:#{1,6}\\s*)?(${HEADINGS.join('|')})\\s*[:：]?\\s*$`, 'gm');
  const heads: { heading: string; start: number; end: number }[] = [];
  for (let match = pattern.exec(text); match !== null; match = pattern.exec(text)) {
    heads.push({ heading: match[1], start: match.index, end: match.index + match[0].length });
  }
  if (heads.length !== HEADINGS.length) return null;
  if (heads.some((head, index) => head.heading !== HEADINGS[index])) return null;
  if (text.slice(0, heads[0].start).trim() !== '') return null;
  const ends = [...heads.slice(1).map(head => head.start), text.length];
  return heads.map((head, index) => text.slice(head.end, ends[index]));
}

/** Every identifier the candidate cites, bracketed or written bare. */
function citations(text: string): string[] {
  const pattern = /\[ref:([^\]\n]+)\]|(?<![\w:])([0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12})/g;
  return [...text.matchAll(pattern)].map(match => match[1] ?? match[2]);
}

/** A citation set, either already indexed or as `summaryReferences` returns it. */
type ReferenceSet = readonly string[] | ReadonlySet<string>;

/** Index one citation set; an array is the shape `summaryReferences` produces. */
function referenceSet(references: ReferenceSet): ReadonlySet<string> {
  return references instanceof Set ? references : new Set(references);
}

/** Judge one candidate summary before adoption.

    A candidate is refused when the model did not end normally, when it carried
    tool calls, when the five headings are not exactly present in order, when a
    section body is empty, or when it cites something outside the replaced
    range. A refusal is final: design §8.5 adds no model repair round, so the
    caller drops the candidate and keeps the original context. */
export function checkSummary(candidate: ModelResult | null, references: ReferenceSet): SummaryVerdict {
  if (candidate?.stop !== 'stop') return refused('not-stopped');
  if ((candidate.toolCalls?.length ?? 0) > 0) return refused('tool-calls');
  const sections = sectionBodies(candidate.text);
  if (sections === null) return refused('structure');
  if (sections.some(section => section.trim() === '')) return refused('empty-section');
  const allowed = referenceSet(references);
  if (citations(candidate.text).some(id => !allowed.has(id))) return refused('unknown-reference');
  return { accepted: true, text: candidate.text, reason: null };
}

type OptionalFields = { historyRef?: string; previous?: string; replacement?: string; adoptedOp?: string };

/** One record holding only the optional fields that were actually supplied. */
function withOptionals(record: Span & { source: string; summary: string }, optional: OptionalFields): CompactionRecord {
  const kept: OptionalFields = {};
  for (const name of ['historyRef', 'previous', 'replacement', 'adoptedOp'] as const) {
    const value = optional[name];
    if (value !== undefined) kept[name] = value;
  }
  return { ...record, ...kept };
}

/** The journal id of one compaction: keyed by the request it replaces. */
export function compactionKey(source: string): string {
  return COMPACTION_PREFIX + source;
}

/** One compaction fact: the closed range, its summary request, its origin.

    `previous` names the compaction this one rolls forward from, so a replay can
    check that both cover the same origin and that the end only grows. */
export function newCompaction(
  source: string,
  summary: string,
  span: Span,
  options: { readonly previous?: string; readonly historyRef?: string } = {},
): CompactionRecord {
  const { historyId, fromMessage, toMessage, from, to } = span;
  const record: Span & { source: string; summary: string } = { source, summary, historyId, fromMessage, toMessage, from, to };
  return withOptionals(record, options);
}

/** One revision attaching the replacement request a candidate was adopted as.

    Adoption happens once. A compaction that already carries a replacement is
    never adopted again, so a late or repeated candidate cannot replace an
    already effective block. */
export function adopted(record: CompactionRecord, replacement: string): CompactionRecord {
  if (record.replacement !== undefined || record.adoptedOp !== undefined) throw new ServiceError('invalid-change');
  return { ...record, replacement };
}

/** Read one required non-empty id of a replayed record. */
function idField(value: Record<string, unknown>, name: string): string {
  const found = value[name];
  if (typeof found !== 'string' || found === '') throw corrupt();
  return found;
}

/** Read one required index of a replayed record. */
function indexField(value: Record<string, unknown>, name: string): number {
  const found = value[name];
  if (!Number.isSafeInteger(found)) throw corrupt();
  return found as number;
}

/** Read one optional id; a present value must still be a non-empty id. */
function optionalId(value: Record<string, unknown>, name: string): string | undefined {
  const found = value[name];
  if (found === undefined) return undefined;
  if (typeof found !== 'string' || found === '') throw corrupt();
  return found;
}

/** Reject an unknown key, or a missing required one, on one replayed record. */
function badKeys(value: Record<string, unknown>): boolean {
  const names = Object.keys(value);
  if (names.some(name => !ALLOWED.includes(name))) return true;
  return REQUIRED.some(name => !names.includes(name));
}

/** One replayed compaction record; any deviation is corruption. */
function checkedRecord(key: string, value: unknown): CompactionRecord {
  if (!isJsonObject(value) || badKeys(value)) throw corrupt();
  const source = idField(value, 'source');
  const summary = idField(value, 'summary');
  const historyId = idField(value, 'historyId');
  const from = indexField(value, 'from');
  const to = indexField(value, 'to');
  const fromMessage = idField(value, 'fromMessage');
  const toMessage = idField(value, 'toMessage');
  if (key !== compactionKey(source) || summary === source) throw corrupt();
  if (from < 0 || from >= to) throw corrupt();
  if (fromMessage !== messageKey(historyId, from) || toMessage !== messageKey(historyId, to - 1)) throw corrupt();
  const historyRef = optionalId(value, 'historyRef');
  const previous = optionalId(value, 'previous');
  const replacement = optionalId(value, 'replacement');
  if (previous === source || replacement === source) throw corrupt();
  const record: Span & { source: string; summary: string } = { source, summary, historyId, fromMessage, toMessage, from, to };
  const adoptedOp = optionalId(value, 'adoptedOp');
  if (adoptedOp !== undefined && (replacement !== undefined || source !== `manual:${adoptedOp}`)) throw corrupt();
  return withOptionals(record, { historyRef, previous, replacement, adoptedOp });
}

/** A rolling record extends the same origin to a strictly later boundary. */
function checkedPrevious(found: ReadonlyMap<string, CompactionRecord>, record: CompactionRecord): void {
  if (record.previous === undefined) return;
  const before = found.get(record.previous);
  if (before === undefined) throw corrupt();
  if (before.historyId !== record.historyId || before.from !== record.from || before.to >= record.to) throw corrupt();
}

/** Validate replayed compaction records and index them by replaced request.

    Every record under the compaction prefix is checked as written; other
    journal records are ignored. The index holds the replayed values, so an
    adoption revision replaces its entry without changing this reconstruction. */
export function checkedCompactions(records: ReadonlyMap<string, unknown>): ReadonlyMap<string, CompactionRecord> {
  const found = new Map<string, CompactionRecord>();
  for (const [key, value] of records) {
    if (!key.startsWith(COMPACTION_PREFIX)) continue;
    const record = checkedRecord(key, value);
    found.set(record.source, record);
  }
  for (const record of found.values()) checkedPrevious(found, record);
  return found;
}
