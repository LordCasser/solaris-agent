/** Compacted-history recall (`recall_context`): lexical search, exact ContextUnit range read, and byte paging (Layer 4). */
import { createHash } from 'node:crypto';
import { ServiceError } from '../../errors/serviceError.js';
import type { CompactionViewRecord, StoredMessage } from '../../records/conversation.js';
import { isJsonObject } from '../../util/json.js';

export const RECALL_RECEIPT_BYTES = 4096;
export const RECALL_PAGE_UNITS = 128;
export const RECALL_EVIDENCE_LIMIT = 4;

const REF_VERSION = 'recall-ref-v2';
const CURSOR_VERSION = 'recall-cursor-v2';

export type RecallQueryArgs = { readonly kind: 'query'; readonly query: string; readonly cursor?: string };
export type RecallReadRefArgs = { readonly kind: 'read_ref'; readonly ref: string; readonly offset: number; readonly limit: number };
export type RecallUnitRangeArgs = {
  readonly kind: 'read_units';
  readonly startUnitId?: string;
  readonly endUnitId?: string;
  readonly unitIds?: readonly string[];
  readonly offset: number;
  readonly limit: number;
};

export type RecallArguments = RecallQueryArgs | RecallReadRefArgs | RecallUnitRangeArgs;

export type RecallItem = {
  readonly ref: string;
  readonly unitRange: string;
  readonly role: 'user' | 'assistant' | 'tool' | 'event';
  readonly event?: string;
  readonly index: number;
  readonly text: string;
  readonly message: StoredMessage;
};

export type RecallPage = {
  readonly ref: string;
  readonly role: 'user' | 'assistant' | 'tool' | 'event';
  readonly event?: string;
  readonly offset: number;
  readonly text: string;
  readonly nextOffset: number;
  readonly done: boolean;
};

export type RecallSynthesisStatus = 'off' | 'skipped' | 'answered' | 'ambiguous' | 'unavailable';

export type RecallQueryResult = {
  readonly status: 'matches' | 'no-match' | 'partial';
  readonly evidence: RecallPage[];
  readonly synthesis: RecallSynthesisStatus;
  readonly answer: string | null;
  readonly citations: string[];
  readonly next: { query: string; cursor: string } | null;
};

function invalidArguments(): ServiceError {
  return new ServiceError('invalid-arguments');
}

function notFound(): ServiceError {
  return new ServiceError('recall-not-found', 404);
}

/** Parse and validate `recall_context` arguments (query | unit-coordinate read | ref byte-paged read). */
export function parseRecallArguments(value: unknown): RecallArguments {
  if (!isJsonObject(value)) throw invalidArguments();
  const keys = Object.keys(value);
  if (keys.length === 0) throw invalidArguments();

  const hasQuery = 'query' in value;
  const hasRef = 'ref' in value;
  const hasUnits = 'startUnitId' in value || 'endUnitId' in value || 'unitIds' in value;
  const modes = [hasQuery, hasRef, hasUnits].filter(Boolean).length;
  if (modes !== 1) throw invalidArguments();

  if (hasQuery) {
    if (typeof value.query !== 'string' || value.query.trim().length === 0 || [...value.query.trim()].length > 256) {
      throw invalidArguments();
    }
    if (value.cursor !== undefined && (typeof value.cursor !== 'string' || value.cursor.length === 0 || value.cursor.length > 512)) {
      throw invalidArguments();
    }
    return {
      kind: 'query',
      query: value.query.trim(),
      ...(value.cursor === undefined ? {} : { cursor: value.cursor }),
    };
  }

  const offset = value.offset === undefined ? 0 : value.offset;
  const limit = value.limit === undefined ? 2048 : value.limit;
  if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || offset < 0) throw invalidArguments();
  if (typeof limit !== 'number' || !Number.isInteger(limit) || limit < 1 || limit > RECALL_RECEIPT_BYTES) throw invalidArguments();

  if (hasRef) {
    if (typeof value.ref !== 'string' || value.ref.length === 0 || value.ref.length > 512) throw invalidArguments();
    return { kind: 'read_ref', ref: value.ref, offset, limit };
  }

  const VALID_UNIT_ID = /^[uc]_[1-9][0-9]*$/;
  if (value.unitIds !== undefined) {
    if (!Array.isArray(value.unitIds) || value.unitIds.length === 0 || value.unitIds.some(u => typeof u !== 'string' || !VALID_UNIT_ID.test(u))) {
      throw invalidArguments();
    }
    return { kind: 'read_units', unitIds: [...value.unitIds], offset, limit };
  }
  if (typeof value.startUnitId !== 'string' || !VALID_UNIT_ID.test(value.startUnitId)) throw invalidArguments();
  const endUnitId = value.endUnitId === undefined ? value.startUnitId : value.endUnitId;
  if (typeof endUnitId !== 'string' || !VALID_UNIT_ID.test(endUnitId)) throw invalidArguments();
  return { kind: 'read_units', startUnitId: value.startUnitId, endUnitId, offset, limit };
}

function makeRef(conversationId: string, viewId: string, msgIndex: number): string {
  return createHash('sha256').update([REF_VERSION, conversationId, viewId, String(msgIndex)].join('\0')).digest('hex').slice(0, 20);
}

/** Collect all original stored messages currently hidden behind `compact` spans of `activeView`. */
export function collectCompactedRecallItems(
  conversationId: string,
  rawMessages: readonly StoredMessage[],
  activeView: CompactionViewRecord | null,
): RecallItem[] {
  if (activeView === null) return [];
  const visible = rawMessages.filter(m => m.role !== 'system');
  const items: RecallItem[] = [];
  for (const entry of activeView.entries) {
    if (entry.action !== 'compact') continue;
    const unitRange = `${entry.fromUnitId}..${entry.toUnitId}`;
    for (const msg of visible) {
      if (msg.index < entry.startMsgIndex || msg.index > entry.endMsgIndex) continue;
      if (msg.role === 'tool' && msg.name === 'read_artifact' && msg.isError !== true) continue;
      if (msg.role === 'tool' && msg.name === 'recall_context') continue;
      const text = msg.content || (msg.toolCalls ? JSON.stringify(msg.toolCalls) : '');
      if (text === '') continue;
      items.push({
        ref: makeRef(conversationId, activeView.viewId, msg.index),
        unitRange,
        role: msg.role as 'user' | 'assistant' | 'tool' | 'event',
        ...(msg.role === 'event' && msg.event !== undefined ? { event: msg.event } : {}),
        index: msg.index,
        text,
        message: msg,
      });
    }
  }
  return items;
}

/** Read verbatim underlying messages for a compacted `[startUnitId, endUnitId]` or `unitIds` coordinate request.
 *  Always zero-model-sampling (even if `recall.synthesis === true`).
 *  Uses exact per-unit `unitRanges` when present so multi-generation and sub-unit recalls never bleed across spans. */
export function readCompactedUnitRange(params: {
  readonly rawMessages: readonly StoredMessage[];
  readonly activeView: CompactionViewRecord | null;
  readonly allViews?: readonly CompactionViewRecord[];
  readonly startUnitId?: string;
  readonly endUnitId?: string;
  readonly unitIds?: readonly string[];
  readonly maxJsonBytes?: number;
}): { readonly messages: readonly { index: number; role: string; content: string; name?: string; event?: string }[]; readonly content: string } {
  const { rawMessages, activeView, allViews, startUnitId, endUnitId, unitIds } = params;
  if (activeView === null) throw notFound();

  const parseAtomicOrd = (id: string): number | null => (/^u_[1-9][0-9]*$/.test(id) ? Number.parseInt(id.slice(2), 10) : null);
  const viewsToSearch = [activeView, ...(allViews ?? []).filter(v => v.viewId !== activeView.viewId)];

  // Build exact physical message-range lookup for every compacted summary anchor (`c_<N>`)
  // and every compacted atomic unit (`u_<N>`) across active + ancestor views.
  const compactedUnitRangeById = new Map<string, { startMsgIndex: number; endMsgIndex: number }>();
  const compactedSpans: { startMsgIndex: number; endMsgIndex: number }[] = [];
  for (const view of viewsToSearch) {
    for (const entry of view.entries) {
      if (entry.action !== 'compact') continue;
      if (view.viewId === activeView.viewId) {
        compactedSpans.push({ startMsgIndex: entry.startMsgIndex, endMsgIndex: entry.endMsgIndex });
      }
      if (entry.summaryUnitId !== undefined && !compactedUnitRangeById.has(entry.summaryUnitId)) {
        compactedUnitRangeById.set(entry.summaryUnitId, {
          startMsgIndex: entry.startMsgIndex,
          endMsgIndex: entry.endMsgIndex,
        });
      }
      for (const ur of entry.unitRanges ?? []) {
        if (!compactedUnitRangeById.has(ur.unitId)) {
          compactedUnitRangeById.set(ur.unitId, {
            startMsgIndex: ur.startMsgIndex,
            endMsgIndex: ur.endMsgIndex,
          });
        }
      }
    }
  }

  const matchedRanges: { startMsgIndex: number; endMsgIndex: number }[] = [];
  if (unitIds !== undefined && unitIds.length > 0) {
    for (const id of unitIds) {
      const exact = compactedUnitRangeById.get(id);
      if (exact !== undefined) {
        matchedRanges.push(exact);
        continue;
      }
      // Fallback for legacy views without per-unit ranges (atomic u_* only).
      const ord = parseAtomicOrd(id);
      if (ord === null) continue;
      for (const view of viewsToSearch) {
        for (const entry of view.entries) {
          if (entry.action !== 'compact' || (entry.unitRanges && entry.unitRanges.length > 0)) continue;
          const fromOrd = parseAtomicOrd(entry.fromUnitId);
          const toOrd = parseAtomicOrd(entry.toUnitId);
          if (fromOrd !== null && toOrd !== null && ord >= fromOrd && ord <= toOrd) {
            matchedRanges.push({ startMsgIndex: entry.startMsgIndex, endMsgIndex: entry.endMsgIndex });
          }
        }
      }
    }
  } else if (startUnitId !== undefined && endUnitId !== undefined) {
    const startRange = compactedUnitRangeById.get(startUnitId);
    const endRange = compactedUnitRangeById.get(endUnitId);
    if (startRange !== undefined && endRange !== undefined) {
      // Strictly validate physical message order (handles mixed c_* / u_* ranges accurately!).
      if (endRange.endMsgIndex < startRange.startMsgIndex) {
        throw invalidArguments();
      }
      const winStart = startRange.startMsgIndex;
      const winEnd = endRange.endMsgIndex;
      for (const span of compactedSpans) {
        const lo = Math.max(winStart, span.startMsgIndex);
        const hi = Math.min(winEnd, span.endMsgIndex);
        if (lo <= hi) matchedRanges.push({ startMsgIndex: lo, endMsgIndex: hi });
      }
      if (matchedRanges.length === 0) {
        matchedRanges.push({ startMsgIndex: winStart, endMsgIndex: winEnd });
      }
    } else {
      // Fallback when caller specifies an atomic u_* range spanning across partially compacted / legacy views.
      const reqStart = parseAtomicOrd(startUnitId);
      const reqEnd = parseAtomicOrd(endUnitId);
      if (reqStart === null || reqEnd === null) throw notFound();
      if (reqEnd < reqStart) throw invalidArguments();
      for (const view of viewsToSearch) {
        for (const entry of view.entries) {
          if (entry.action !== 'compact') continue;
          if (entry.unitRanges !== undefined && entry.unitRanges.length > 0) {
            for (const ur of entry.unitRanges) {
              const uOrd = parseAtomicOrd(ur.unitId);
              if (uOrd !== null && uOrd >= reqStart && uOrd <= reqEnd) {
                matchedRanges.push({ startMsgIndex: ur.startMsgIndex, endMsgIndex: ur.endMsgIndex });
              }
            }
            continue;
          }
          const fromOrd = parseAtomicOrd(entry.fromUnitId);
          const toOrd = parseAtomicOrd(entry.toUnitId);
          if (fromOrd !== null && toOrd !== null && fromOrd <= reqEnd && toOrd >= reqStart) {
            matchedRanges.push({ startMsgIndex: entry.startMsgIndex, endMsgIndex: entry.endMsgIndex });
          }
        }
        if (matchedRanges.length > 0) break;
      }
    }
  }

  if (matchedRanges.length === 0) throw notFound();

  const visible = rawMessages.filter(m => m.role !== 'system');
  const seen = new Set<number>();
  const picked: { index: number; role: string; content: string; name?: string; event?: string }[] = [];
  for (const msg of visible) {
    if (seen.has(msg.index)) continue;
    if (matchedRanges.some(r => msg.index >= r.startMsgIndex && msg.index <= r.endMsgIndex)) {
      seen.add(msg.index);
      picked.push({
        index: msg.index,
        role: msg.role,
        content: msg.content,
        ...(msg.name === undefined ? {} : { name: msg.name }),
        ...(msg.role === 'event' && msg.event !== undefined ? { event: msg.event } : {}),
      });
    }
  }
  picked.sort((a, b) => a.index - b.index);
  const content = JSON.stringify({ status: 'ok', messages: picked });
  const cap = params.maxJsonBytes ?? RECALL_RECEIPT_BYTES;
  if (Buffer.byteLength(content, 'utf8') <= cap) {
    return { messages: picked, content };
  }
  // Bounded truncation keeping full messages within cap.
  const bounded: typeof picked = [];
  for (const item of picked) {
    const candidate = JSON.stringify({ status: 'partial', messages: [...bounded, item], truncated: true });
    if (Buffer.byteLength(candidate, 'utf8') > cap) break;
    bounded.push(item);
  }
  return {
    messages: bounded,
    content: JSON.stringify({ status: 'partial', messages: bounded, truncated: true }),
  };
}

export function recallPage(item: RecallItem, offset: number, limit: number, maxJsonBytes = RECALL_RECEIPT_BYTES): { page: RecallPage; content: string } {
  const data = Buffer.from(item.text, 'utf8');
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > data.length) throw invalidArguments();
  if (offset < data.length && (data[offset]! & 0xc0) === 0x80) throw invalidArguments();
  if (offset === data.length) {
    const page: RecallPage = {
      ref: item.ref,
      role: item.role,
      ...(item.event === undefined ? {} : { event: item.event }),
      offset,
      text: '',
      nextOffset: offset,
      done: true,
    };
    const content = JSON.stringify(page);
    if (Buffer.byteLength(content, 'utf8') > maxJsonBytes) throw new ServiceError('context-budget');
    return { page, content };
  }
  let end = Math.min(data.length, offset + limit);
  while (end > offset && end < data.length && (data[end]! & 0xc0) === 0x80) end -= 1;
  if (end === offset) throw invalidArguments();
  const build = (to: number) => {
    const text = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data.subarray(offset, to));
    const page: RecallPage = {
      ref: item.ref,
      role: item.role,
      ...(item.event === undefined ? {} : { event: item.event }),
      offset,
      text,
      nextOffset: to,
      done: to >= data.length,
    };
    const content = JSON.stringify(page);
    return { page, content, bytes: Buffer.byteLength(content, 'utf8') };
  };
  const full = build(end);
  if (full.bytes <= maxJsonBytes) return { page: full.page, content: full.content };
  const boundaries: number[] = [];
  for (let pos = offset + 1; pos <= end; pos += 1) {
    if (pos === data.length || (data[pos]! & 0xc0) !== 0x80) boundaries.push(pos);
  }
  let lo = 0;
  let hi = boundaries.length - 1;
  let best: ReturnType<typeof build> | null = null;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const candidate = build(boundaries[mid]!);
    if (candidate.bytes <= maxJsonBytes) {
      best = candidate;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  if (best === null) throw new ServiceError('context-budget');
  return { page: best.page, content: best.content };
}

function queryTerms(query: string): { phrase: string; terms: string[] } {
  const terms = new Set<string>();
  for (const part of query.toLowerCase().split(/[^\p{L}\p{N}]+/u)) {
    if (part !== '') terms.add(part);
  }
  for (const run of query.match(/\p{Script=Han}+/gu) ?? []) {
    const chars = [...run];
    if (chars.length === 1) terms.add(chars[0]!);
    for (let at = 0; at < chars.length - 1; at += 1) terms.add(chars[at]! + chars[at + 1]!);
  }
  return { phrase: query, terms: [...terms] };
}

function countOccurrences(text: string, needle: string): number {
  if (needle === '') return 0;
  let count = 0;
  let from = 0;
  const hay = text.toLowerCase();
  const n = needle.toLowerCase();
  while (from <= hay.length) {
    const at = hay.indexOf(n, from);
    if (at < 0) return count;
    count += 1;
    from = at + n.length;
  }
  return count;
}

export function hitOffset(text: string, phrase: string): number {
  const at = text.toLowerCase().indexOf(phrase.toLowerCase());
  return at < 0 ? 0 : Buffer.byteLength(text.slice(0, at), 'utf8');
}

function cursorToken(scope: string, query: string, nextIndex: number): string {
  const mac = createHash('sha256').update([CURSOR_VERSION, scope, query, String(nextIndex)].join('\0')).digest('base64url').slice(0, 22);
  return `${mac}.${nextIndex.toString(36)}`;
}

function parseCursor(scope: string, query: string, cursor: string, limit: number): number {
  const split = cursor.lastIndexOf('.');
  if (split <= 0) throw notFound();
  const idx = Number.parseInt(cursor.slice(split + 1), 36);
  if (!Number.isSafeInteger(idx) || idx < 0 || idx > limit) throw notFound();
  if (cursorToken(scope, query, idx) !== cursor) throw notFound();
  return idx;
}

/** Deterministic lexical query over compacted recall items (zero authorization hooks). */
export function searchCompactedRecall(
  items: readonly RecallItem[],
  query: string,
  scope: string,
  cursor: string | undefined,
): {
  readonly status: 'matches' | 'no-match' | 'partial';
  readonly selected: readonly RecallItem[];
  readonly phrase: string;
  readonly next: { query: string; cursor: string } | null;
} {
  if (items.length === 0) {
    if (cursor !== undefined) throw notFound();
    return { status: 'no-match', selected: [], phrase: query, next: null };
  }
  const start = cursor === undefined ? 0 : parseCursor(scope, query, cursor, items.length);
  if (start >= items.length) throw notFound();
  const end = Math.min(items.length, start + RECALL_PAGE_UNITS);
  const windowItems = items.slice(items.length - end, items.length - start).reverse();
  const next = end === items.length ? null : { query, cursor: cursorToken(scope, query, end) };

  const { phrase, terms } = queryTerms(query);
  const ranked = windowItems
    .map(item => {
      let score = 0;
      if (phrase !== '' && item.text.toLowerCase().includes(phrase.toLowerCase())) score += 10_000 + phrase.length;
      for (const term of terms) {
        const tf = countOccurrences(item.text, term);
        if (tf > 0) score += tf * (100 + term.length);
      }
      return { item, score };
    })
    .filter(r => r.score > 0)
    .sort((a, b) => b.score - a.score || a.item.index - b.item.index);

  const selected = ranked.slice(0, RECALL_EVIDENCE_LIMIT).map(r => r.item).sort((a, b) => a.index - b.index);
  const status = next !== null ? 'partial' : selected.length === 0 ? 'no-match' : 'matches';
  return { status, selected, phrase, next };
}

export function formatRecallEvidence(
  selected: readonly RecallItem[],
  phrase: string,
  maxJsonBytes = RECALL_RECEIPT_BYTES,
  next: { query: string; cursor: string } | null = null,
  synthesis: RecallSynthesisStatus = 'off',
  answer: string | null = null,
  citations: string[] = [],
): { result: RecallQueryResult; content: string } {
  const status = next !== null ? 'partial' : selected.length === 0 ? 'no-match' : 'matches';
  const evidence: RecallPage[] = [];
  for (const item of selected) {
    const currentSize = Buffer.byteLength(JSON.stringify({ status, evidence, synthesis, answer, citations, next }), 'utf8');
    const room = maxJsonBytes - currentSize - 32;
    if (room < 64) break;
    const offset = hitOffset(item.text, phrase);
    const bytes = Buffer.byteLength(item.text, 'utf8');
    const limit = Math.min(RECALL_RECEIPT_BYTES, Math.max(1, bytes - offset));
    try {
      const page = recallPage(item, offset, limit, room).page;
      evidence.push(page);
    } catch {
      try {
        evidence.push(recallPage(item, 0, Math.min(256, Math.max(1, bytes)), room).page);
      } catch { /* skip tight item */ }
    }
  }
  const result: RecallQueryResult = { status, evidence, synthesis, answer, citations, next };
  return { result, content: JSON.stringify(result) };
}
