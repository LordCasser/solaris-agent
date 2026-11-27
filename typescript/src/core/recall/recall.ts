/** Deterministic compacted-history recall: arguments, refs, paging and lexical search.

    The session supplies one already selected adopted range. This module does
    not read the journal, authorize, or sample. Offsets are UTF-8 byte offsets
    into the original public body; JSON escaping does not move them. */
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { clone, isJsonObject } from '../../util/json.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import { CONVERSATION_ID, checkPairing } from '../conversation/conversation.js';
import { parseRecallLink } from '../model/request.js';
import { READ_ARTIFACT_TOOL, RECALL_TOOL } from '../tool/registry.js';
import type { CompactionRecord } from '../context/compaction.js';
import { isInterruptNote } from '../context/messages.js';

/** Successful recall receipts stay at or under this many UTF-8 bytes. */
export const RECALL_RECEIPT_BYTES = 4096;

/** One query page inspects at most this many closed exchanges. */
export const RECALL_PAGE_UNITS = 128;

/** One query page returns at most this many excerpts. */
export const RECALL_EVIDENCE_LIMIT = 4;

/** Fixed usage note copied onto a newly adopted replacement block. */
export const RECALL_HINT = '查询已压缩掉的事实，按返回坐标读原文，附件走 read_artifact。';

const REF_VERSION = 'recall-ref-v1';
const CURSOR_VERSION = 'recall-cursor-v1';
const NOT_FOUND_HINT = '按问题检索已压缩历史';

const QUERY_KEYS = ['query', 'cursor'];
const READ_KEYS = ['ref', 'offset', 'limit'];

export type RecallToolSchema = ModelTool;

/** The model-visible schema of the system recall tool. */
export function recallSchema(tool: { name: string; description: string; parameters: unknown }): ModelTool {
  return { name: tool.name, description: tool.description, parameters: tool.parameters };
}

/** Whether this frozen tool list carries the system recall schema, not a historical namesake. */
export function declaresSystemRecall(tools: readonly ModelTool[] | undefined, schema: ModelTool): boolean {
  const declared = tools?.find(tool => tool.name === schema.name);
  return declared !== undefined && isDeepStrictEqual(declared, schema);
}

/** Append system recall and read_artifact when those names are not already frozen.

    An existing name is kept verbatim, so a historical business tool that used
    the same name stays that tool. */
export function withRecallTools(tools: readonly ModelTool[] | undefined, recall: ModelTool, artifact: ModelTool = recallSchema(READ_ARTIFACT_TOOL)): ModelTool[] {
  const next = [...(tools ?? [])];
  for (const tool of [recall, artifact]) {
    if (!next.some(item => item.name === tool.name)) next.push(tool);
  }
  return next;
}

/** Conversation answers whose history already adopted a block carry recall.

    A request that has not adopted anything keeps its original tool list,
    including an empty one. Generation, summary and ask never call this. */
export function adoptedAnswerTools(tools: readonly ModelTool[] | undefined, adopted: boolean): readonly ModelTool[] | undefined {
  if (!adopted) return tools;
  return withRecallTools(tools, recallSchema(RECALL_TOOL));
}

export type RecallQuery = { readonly kind: 'query'; readonly query: string; readonly cursor?: string };
export type RecallRead = { readonly kind: 'read'; readonly ref: string; readonly offset: number; readonly limit: number };
export type RecallArguments = RecallQuery | RecallRead;

function invalidArguments(): ServiceError {
  return new ServiceError('invalid-arguments');
}

function notFound(): ServiceError {
  return new ServiceError('recall-not-found', 404, { hint: NOT_FOUND_HINT });
}

function scalarCount(value: string): number {
  return [...value].length;
}

function ownKeys(value: Record<string, unknown>): string[] {
  return Reflect.ownKeys(value).filter((key): key is string => typeof key === 'string');
}

/** Accept only the two exclusive object shapes. */
export function recallArguments(value: unknown): RecallArguments {
  if (!isJsonObject(value)) throw invalidArguments();
  const keys = ownKeys(value);
  if (keys.length === 0) throw invalidArguments();
  const queryShape = keys.every(key => QUERY_KEYS.includes(key)) && keys.includes('query');
  const readShape = keys.every(key => READ_KEYS.includes(key)) && keys.includes('ref');
  if (queryShape === readShape) throw invalidArguments();
  if (queryShape) {
    if (typeof value.query !== 'string') throw invalidArguments();
    const query = value.query.trim();
    const count = scalarCount(query);
    if (count < 1 || count > 256) throw invalidArguments();
    if (value.cursor !== undefined) {
      if (typeof value.cursor !== 'string') throw invalidArguments();
      const bytes = Buffer.byteLength(value.cursor, 'utf8');
      if (bytes < 1 || bytes > 512) throw invalidArguments();
    }
    return { kind: 'query', query, ...(value.cursor === undefined ? {} : { cursor: value.cursor }) };
  }
  if (typeof value.ref !== 'string') throw invalidArguments();
  const refBytes = Buffer.byteLength(value.ref, 'utf8');
  if (refBytes < 1 || refBytes > 512) throw invalidArguments();
  const offset = value.offset === undefined ? 0 : value.offset;
  const limit = value.limit === undefined ? 2048 : value.limit;
  if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || offset < 0) throw invalidArguments();
  if (typeof limit !== 'number' || !Number.isInteger(limit) || limit < 1 || limit > RECALL_RECEIPT_BYTES) throw invalidArguments();
  return { kind: 'read', ref: value.ref, offset, limit };
}

/** Domain-separated digest of one message inside one adopted range. The digest does not authorize. */
export function recallRef(instance: string, branch: string, conversation: string, adoption: string, messageId: string): string {
  return createHash('sha256').update([REF_VERSION, instance, branch, conversation, adoption, messageId].join('\0')).digest('hex').slice(0, 20);
}

export type RecallItem = {
  readonly ref: string;
  readonly messageId: string;
  readonly role: 'assistant' | 'tool';
  readonly index: number;
  readonly text: string;
  readonly providerIds: readonly string[];
  readonly message: ConversationMessage;
};

export type RecallUnit = { readonly items: readonly RecallItem[] };

function messageId(conversationId: string, index: number): string {
  return conversationId === CONVERSATION_ID ? `message:${index}` : `message:${conversationId}:${index}`;
}

/** Whether one assistant call is the system recall tool of the request that produced it.

    A historical business tool that reused the name does not deep-equal the
    frozen system schema, and a call whose producing request cannot be read
    is left in place. Neither is treated as system recall. */
export function isSystemRecallCall(
  message: { readonly responseRef?: string },
  call: { readonly name: string },
  records: ReadonlyMap<string, unknown> | undefined,
): boolean {
  if (records === undefined || call.name !== RECALL_TOOL.name) return false;
  if (message.responseRef === undefined || message.responseRef === '') return false;
  const request = records.get(`request:${message.responseRef}`);
  if (!isJsonObject(request) || !Array.isArray(request.tools)) return false;
  return declaresSystemRecall(request.tools as ModelTool[], recallSchema(RECALL_TOOL));
}

type ExchangeMessage = {
  role: string;
  content?: string;
  responseRef?: string;
  toolCalls?: { callRef: string; id: string; name: string; arguments: string }[];
  callRef?: string;
};

/** Drop verified system recall calls and their receipts from one closed exchange list.

    Ordinary calls in the same assistant decision stay, in order, with their
    receipts. An assistant decision that declared only system recall and has
    no independent text is removed entirely. Pairing is checked on the
    original callRefs both before and after the deletion. The caller keeps
    the physical span; this does not move `from` or `to`. */
export function omitSystemRecall<T extends ExchangeMessage>(messages: readonly T[], records: ReadonlyMap<string, unknown> | undefined): T[] {
  checkPairing(messages as unknown as ConversationMessage[]);
  const dropped = new Set<string>();
  const kept: T[] = [];
  for (const message of messages) {
    if (message.role === 'assistant' && message.toolCalls !== undefined && message.toolCalls.length > 0) {
      const system = message.toolCalls.filter(call => isSystemRecallCall(message, call, records));
      if (system.length === 0) {
        kept.push(message);
        continue;
      }
      for (const call of system) dropped.add(call.callRef);
      const rest = message.toolCalls.filter(call => !dropped.has(call.callRef));
      if (rest.length === 0 && (message.content ?? '') === '') continue;
      const copy = clone(message);
      if (rest.length === 0) delete copy.toolCalls;
      else copy.toolCalls = rest;
      kept.push(copy);
      continue;
    }
    if (message.role === 'tool' && message.callRef !== undefined && dropped.has(message.callRef)) continue;
    kept.push(message);
  }
  checkPairing(kept as unknown as ConversationMessage[]);
  return kept;
}

/** The messages named by one successful recall receipt's saved candidate closure.

    Locators are matched on the supplied history. They do not authorize, and
    they do not include a recall page as its own evidence. */
export function recallCandidateMessages(
  records: ReadonlyMap<string, unknown>,
  messages: readonly ConversationMessage[],
  callRef: string,
  recallRequestRef: string,
): ConversationMessage[] {
  const request = records.get(`request:${recallRequestRef}`);
  if (!isJsonObject(request) || request.purpose !== 'recall') throw new ServiceError('corrupt-session', 503);
  const link = parseRecallLink(request.recallFor);
  if (link.callRef !== callRef) throw new ServiceError('corrupt-session', 503);
  const byIndex = new Map(messages.map(message => [message.index, message]));
  const picked: ConversationMessage[] = [];
  for (const candidate of link.candidates) {
    const message = byIndex.get(candidate.index);
    if (message === undefined || message.role !== candidate.role) throw new ServiceError('corrupt-session', 503);
    if (candidate.callRef !== undefined && message.callRef !== candidate.callRef) throw new ServiceError('corrupt-session', 503);
    if (candidate.responseRef !== undefined && message.responseRef !== candidate.responseRef) throw new ServiceError('corrupt-session', 503);
    if (isInterruptNote(message)) throw new ServiceError('corrupt-session', 503);
    picked.push(message);
  }
  return picked;
}

/** Public bodies hidden by one adopted range, grouped into closed exchanges.

    Verbatim user inputs, system text, private reasoning, arguments, successful
    read_artifact pages, system recall pages and unpaired receipts are not
    items. `records` is what proves a recall call is the system tool; without
    it the corpus stays unfiltered so an unverifiable namesake is kept. */
export function recallUnits(messages: readonly ConversationMessage[], span: CompactionRecord, identity: {
  readonly instance: string;
  readonly branch: string;
  readonly conversation: string;
  readonly adoption: string;
}, records?: ReadonlyMap<string, unknown>): RecallUnit[] {
  const covered = messages.filter(message => message.index >= span.from && message.index < span.to && !isInterruptNote(message));
  const range = records === undefined ? covered : omitSystemRecall(covered, records);
  const units: { items: RecallItem[] }[] = [];
  const open = new Map<string, { items: RecallItem[] }>();
  const providerOf = new Map<string, string>();
  for (const message of range) {
    if (message.role === 'assistant') {
      const unit = { items: [] as RecallItem[] };
      if (message.content !== '') {
        const id = messageId(span.historyId, message.index);
        unit.items.push({
          ref: recallRef(identity.instance, identity.branch, identity.conversation, identity.adoption, id),
          messageId: id,
          role: 'assistant',
          index: message.index,
          text: message.content,
          providerIds: [],
          message,
        });
      }
      for (const call of message.toolCalls ?? []) {
        open.set(call.callRef, unit);
        providerOf.set(call.callRef, call.id);
      }
      units.push(unit);
      continue;
    }
    if (message.role !== 'tool' || message.callRef === undefined) continue;
    if (message.name === 'read_artifact' && message.isError !== true) continue;
    const unit = open.get(message.callRef);
    if (unit === undefined || message.content === '') continue;
    const id = messageId(span.historyId, message.index);
    const providerId = providerOf.get(message.callRef);
    unit.items.push({
      ref: recallRef(identity.instance, identity.branch, identity.conversation, identity.adoption, id),
      messageId: id,
      role: 'tool',
      index: message.index,
      text: message.content,
      providerIds: providerId === undefined ? [] : [providerId],
      message,
    });
    open.delete(message.callRef);
  }
  return units.filter(unit => unit.items.length > 0);
}

export type RecallPage = { ref: string; role: 'assistant' | 'tool'; offset: number; text: string; nextOffset: number; done: boolean };

/** One precise page. A start inside a code point, past EOF, or too small for the next code point fails. */
export function recallPage(item: RecallItem, offset: number, limit: number, maxJsonBytes: number): { page: RecallPage; content: string } {
  const data = Buffer.from(item.text, 'utf8');
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > data.length) throw invalidArguments();
  if (offset < data.length && (data[offset] & 0xc0) === 0x80) throw invalidArguments();
  if (offset === data.length) {
    const empty = encodePage(item, data, offset, offset);
    if (empty.bytes > maxJsonBytes) throw new ServiceError('context-budget');
    return { page: empty.page, content: empty.content };
  }
  const next = codePointEnd(data, offset);
  if (next - offset > limit) throw invalidArguments();
  let end = Math.min(data.length, offset + limit);
  while (end > offset && end < data.length && (data[end] & 0xc0) === 0x80) end -= 1;
  if (end === offset) throw invalidArguments();
  const full = encodePage(item, data, offset, end);
  if (full.bytes <= maxJsonBytes) return { page: full.page, content: full.content };
  const boundaries: number[] = [];
  for (let pos = offset + 1; pos <= end; pos += 1) {
    if (pos === data.length || (data[pos] & 0xc0) !== 0x80) boundaries.push(pos);
  }
  let lo = 0;
  let hi = boundaries.length - 1;
  let best: { page: RecallPage; content: string; bytes: number } | null = null;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const candidate = encodePage(item, data, offset, boundaries[mid]);
    if (candidate.bytes <= maxJsonBytes && boundaries[mid] > offset) {
      best = candidate;
      lo = mid + 1;
    } else hi = mid - 1;
  }
  if (best === null) throw new ServiceError('context-budget');
  return { page: best.page, content: best.content };
}

function codePointEnd(data: Buffer, offset: number): number {
  const lead = data[offset];
  const width = (lead & 0x80) === 0 ? 1 : (lead & 0xe0) === 0xc0 ? 2 : (lead & 0xf0) === 0xe0 ? 3 : 4;
  return Math.min(data.length, offset + width);
}

function encodePage(item: RecallItem, data: Buffer, start: number, end: number): { page: RecallPage; content: string; bytes: number } {
  const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data.subarray(start, end));
  const page: RecallPage = { ref: item.ref, role: item.role, offset: start, text, nextOffset: end, done: end >= data.length };
  const content = JSON.stringify(page);
  return { page, content, bytes: Buffer.byteLength(content, 'utf8') };
}

export type RecallEvidence = RecallPage;

export type RecallSynthesisStatus = 'off' | 'skipped' | 'answered' | 'ambiguous' | 'unavailable';

export type RecallQueryResult = {
  status: 'matches' | 'no-match' | 'partial';
  evidence: RecallEvidence[];
  synthesis: RecallSynthesisStatus;
  answer: string | null;
  citations: string[];
  next: { query: string; cursor: string } | null;
};

export type RecallSearchMatch = {
  readonly status: 'matches' | 'no-match' | 'partial';
  readonly selected: readonly RecallItem[];
  readonly phrase: string;
  readonly next: { query: string; cursor: string } | null;
};

type Alias = RecallItem | 'many';

function aliases(items: readonly RecallItem[]): Map<string, Alias> {
  const found = new Map<string, Alias>();
  const add = (key: string, item: RecallItem): void => {
    const current = found.get(key);
    if (current === undefined) found.set(key, item);
    else if (current !== item) found.set(key, 'many');
  };
  for (const item of items) {
    add(item.ref, item);
    add(item.messageId, item);
    for (const id of item.providerIds) add(id, item);
  }
  return found;
}

/** Resolve one ref only when it names exactly one deliverable body in this range. */
export function recallItem(units: readonly RecallUnit[], ref: string): RecallItem {
  const found = aliases(units.flatMap(unit => unit.items)).get(ref);
  if (found === undefined || found === 'many') throw notFound();
  return found;
}

function cursorToken(scope: string, query: string, nextIndex: number): string {
  const mac = createHash('sha256').update([CURSOR_VERSION, scope, query, String(nextIndex)].join('\0')).digest('base64url').slice(0, 22);
  return `${mac}.${nextIndex.toString(36)}`;
}

function cursorIndex(scope: string, query: string, cursor: string, limit: number): number {
  const split = cursor.lastIndexOf('.');
  if (split <= 0) throw notFound();
  const index = Number.parseInt(cursor.slice(split + 1), 36);
  if (!Number.isSafeInteger(index) || index < 0 || index > limit) throw notFound();
  if (cursorToken(scope, query, index) !== cursor) throw notFound();
  return index;
}

function queryTerms(query: string): { phrase: string; terms: string[] } {
  const terms = new Set<string>();
  for (const part of query.toLowerCase().split(/[^\p{L}\p{N}]+/u)) {
    if (part === '') continue;
    terms.add(part);
  }
  for (const run of query.match(/\p{Script=Han}+/gu) ?? []) {
    const chars = [...run];
    if (chars.length === 1) terms.add(chars[0]);
    for (let at = 0; at < chars.length - 1; at += 1) terms.add(chars[at] + chars[at + 1]);
  }
  return { phrase: query, terms: [...terms] };
}

function countOf(text: string, term: string): number {
  if (term === '') return 0;
  let count = 0;
  let from = 0;
  const haystack = text.toLowerCase();
  const needle = term.toLowerCase();
  while (from <= haystack.length) {
    const at = haystack.indexOf(needle, from);
    if (at < 0) return count;
    count += 1;
    from = at + needle.length;
  }
  return count;
}

/** Restore the bounded lexical window before scoring or selecting excerpts. */
export function scanRecallQuery(units: readonly RecallUnit[], query: string, scope: string, cursor: string | undefined): {
  scanned: readonly RecallUnit[]; next: RecallSearchMatch['next'];
} {
  if (units.length === 0) {
    if (cursor !== undefined) throw notFound();
    return { scanned: [], next: null };
  }
  const start = cursor === undefined ? 0 : cursorIndex(scope, query, cursor, units.length);
  if (start >= units.length) throw notFound();
  const end = Math.min(units.length, start + RECALL_PAGE_UNITS);
  const scanned = units.slice(units.length - end, units.length - start).reverse();
  const next = end === units.length ? null : { query, cursor: cursorToken(scope, query, end) };
  return { scanned, next };
}

/** Deterministic newest-to-oldest lexical selection before excerpt/synthesis formatting. */
export function searchRecallQuery(
  units: readonly RecallUnit[],
  query: string,
  scope: string,
  cursor: string | undefined,
  authorize: (items: readonly RecallItem[]) => void,
): RecallSearchMatch {
  const { scanned, next } = scanRecallQuery(units, query, scope, cursor);
  const documents = scanned.flatMap(unit => unit.items);
  authorize(documents);
  const terms = queryTerms(query);
  const ranked = documents.flatMap(item => {
    const score = lexicalScore(item.text, terms, documents);
    return score > 0 ? [{ item, score }] : [];
  }).sort((left, right) => right.score - left.score || left.item.index - right.item.index);
  const selected: RecallItem[] = [];
  for (const hit of ranked) {
    if (selected.length === RECALL_EVIDENCE_LIMIT) break;
    selected.push(hit.item);
  }
  if (selected.length > 0) {
    for (const unit of scanned) {
      if (!unit.items.some(item => selected.includes(item))) continue;
      for (const item of unit.items) {
        if (selected.length === RECALL_EVIDENCE_LIMIT) break;
        if (!selected.includes(item)) selected.push(item);
      }
    }
  }
  selected.sort((left, right) => left.index - right.index);
  const status = next !== null ? 'partial' : selected.length === 0 ? 'no-match' : 'matches';
  return { status, selected, phrase: terms.phrase, next };
}

/** Newest-to-oldest lexical page. Scores stay internal; the receipt has no floats.

    `authorize` runs after the page is selected and before any text affects a
    score, a neighbor, or a returned excerpt. */
export function recallQuery(
  units: readonly RecallUnit[],
  query: string,
  scope: string,
  cursor: string | undefined,
  maxJsonBytes: number,
  authorize: (items: readonly RecallItem[]) => void,
): { result: RecallQueryResult; content: string } {
  const search = searchRecallQuery(units, query, scope, cursor, authorize);
  const evidence = recallEvidenceExcerpts(search.selected, search.phrase, maxJsonBytes, search.next, 'off');
  const result: RecallQueryResult = { status: search.status, evidence, synthesis: 'off', answer: null, citations: [], next: search.next };
  const content = JSON.stringify(result);
  if (Buffer.byteLength(content, 'utf8') > maxJsonBytes) throw new ServiceError('context-budget');
  return { result, content };
}

function lexicalScore(text: string, terms: { phrase: string; terms: string[] }, documents: readonly RecallItem[]): number {
  let score = 0;
  if (terms.phrase !== '' && text.toLowerCase().includes(terms.phrase.toLowerCase())) score += 10_000 + terms.phrase.length;
  const total = documents.length;
  for (const term of terms.terms) {
    const tf = countOf(text, term);
    if (tf === 0) continue;
    const df = documents.reduce((count, item) => count + (countOf(item.text, term) > 0 ? 1 : 0), 0);
    const idf = Math.round(1000 * Math.log(1 + (total + 1) / (df + 1)));
    score += tf * (idf + term.length);
  }
  return score;
}

export function hitOffset(text: string, phrase: string): number {
  const at = text.toLowerCase().indexOf(phrase.toLowerCase());
  if (at < 0) return 0;
  return Buffer.byteLength(text.slice(0, at), 'utf8');
}

export function recallEvidenceExcerpts(
  items: readonly RecallItem[],
  phrase: string,
  maxJsonBytes: number,
  next: { query: string; cursor: string } | null,
  synthesis: RecallSynthesisStatus = 'off',
): RecallEvidence[] {
  const status = next !== null ? 'partial' : items.length === 0 ? 'no-match' : 'matches';
  const encoded = (evidence: RecallEvidence[]): number => Buffer.byteLength(JSON.stringify({
    status, evidence, synthesis, answer: null, citations: [], next,
  }), 'utf8');
  if (encoded([]) > maxJsonBytes) throw new ServiceError('context-budget');
  const pages: RecallEvidence[] = [];
  for (const item of items) {
    const bytes = Buffer.byteLength(item.text, 'utf8');
    const offset = hitOffset(item.text, phrase);
    const room = maxJsonBytes - encoded(pages);
    if (room < 48) break;
    const limit = Math.min(RECALL_RECEIPT_BYTES, Math.max(1, bytes - offset));
    try {
      const page = recallPage(item, offset, limit, room).page;
      if (encoded([...pages, page]) <= maxJsonBytes) pages.push(page);
    } catch (error) {
      if (!(error instanceof ServiceError) || (error.code !== 'context-budget' && error.code !== 'invalid-arguments')) throw error;
      if (offset === 0) continue;
      try {
        const page = recallPage(item, 0, Math.min(limit, 256), room).page;
        if (encoded([...pages, page]) <= maxJsonBytes) pages.push(page);
      } catch (again) {
        if (!(again instanceof ServiceError) || again.code !== 'context-budget') throw again;
      }
    }
  }
  if (items.length > 0 && pages.length === 0) throw new ServiceError('context-budget');
  return pages;
}
