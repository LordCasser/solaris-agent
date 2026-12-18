/** 100% local, deterministic, zero-LLM 3-mode compacted-history recall engine (`recall_context`, Layer 4).
 *
 *  Modes (mutually exclusive):
 *  1. Search (`{ query, cursor?, limit? }`): pure-codepoint zero-regex tokenizer + 64-bit integer BM25F
 *     + recency + message/toolCall-level anti-echo + 5-part lineage watermark cursor (`rc1.<mac22>.<wmTag11>.<wm_b36>.<rank_b36>`).
 *  2. Range (`{ startUnitId, endUnitId?, detail?, limit? }`): resolves `u_<N>`, `c_<N>`, and multi-gen
 *     `summaryRanges`, emits lightweight `in_active_context` stubs for `keep`/`RawTail` units, preserves full
 *     tool call/receipt fidelity, folds large payloads with exact unified UTF-8 `resumeOffset`, and enforces
 *     a 4-rung budget escalation ladder (including ultra-wide single-step Rung 4 safety valve).
 *  3. MessageSlice (`{ messageIndex, callId?, offset?, limit? }`): unified raw UTF-8 byte coordinate space
 *     over uncompacted/compacted messages, `call.continuation` verified artifacts, and `call:<callRef>`
 *     authoritative `rawArguments` (inline, offloaded, or oversized) via binary-search UTF-8 page encoding. */
import { createHash, timingSafeEqual } from 'node:crypto';
import { join } from 'node:path';
import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  DEFAULT_RECALL_MAX_PAGE_BYTES,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
  MIN_RECALL_MAX_PAGE_BYTES,
} from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import {
  messageKey,
  parseStoredMessage,
  type CompactionUnitRange,
  type CompactionViewRecord,
  type StoredMessage,
  type StoredToolCallEntry,
} from '../../records/conversation.js';
import {
  alignUtf8Down,
  isJsonObject,
  nextUtf8CodepointEnd,
  sanitizeUtf8String,
  serializedInnerJsonBytes,
} from '../../util/json.js';
import { inspectRawArguments, loadOffloadedRawArguments } from '../tools/arguments.js';
import { ARTIFACT_REF, readVerifiedRegularArtifact } from '../tools/evidence.js';
import { parseContinuation, type CallContinuation } from '../tools/records.js';
import {
  collapseAsciiWhitespace,
  groupRawMessages,
  parseUnitOrdinal,
  truncateUtf8WithEllipsis,
  type ContextUnitKind,
} from './units.js';

export const DEFAULT_RECALL_SEARCH_LIMIT = 8;
export const DEFAULT_RECALL_RANGE_LIMIT = 8;
export const MAX_RECALL_PAGE_ITEMS = 20;

const COMPACT_TOOL_THRESHOLD_BYTES = 1_152;
const COMPACT_TOOL_HEAD_BYTES = 896;
const COMPACT_TOOL_TAIL_BYTES = 256;

const COMPACT_DIALOGUE_THRESHOLD_BYTES = 4_224;
const COMPACT_DIALOGUE_HEAD_BYTES = 3_072;
const COMPACT_DIALOGUE_TAIL_BYTES = 1_152;

const RUNG1_MAX_BYTES = 512;
const RUNG1_HEAD_BYTES = 384;
const RUNG1_TAIL_BYTES = 128;

const RUNG2_MAX_BYTES = 128;
const RUNG2_HEAD_BYTES = 96;
const RUNG2_TAIL_BYTES = 32;

const SNIPPET_MAX_BYTES = 240;
const MAX_QUERY_SERIALIZED_BYTES = 512;
const MAX_UNIT_ID_UTF8_BYTES = 128;

const ALLOWED_RECALL_KEYS: readonly string[] = [
  'query',
  'cursor',
  'startUnitId',
  'endUnitId',
  'detail',
  'messageIndex',
  'callId',
  'offset',
  'limit',
];
const ALLOWED_RECALL_KEY_SET: ReadonlySet<string> = new Set(ALLOWED_RECALL_KEYS);
const SEARCH_MODE_KEYS: ReadonlySet<string> = new Set(['query', 'cursor', 'limit']);
const RANGE_MODE_KEYS: ReadonlySet<string> = new Set(['startUnitId', 'endUnitId', 'detail', 'limit']);
const SLICE_MODE_KEYS: ReadonlySet<string> = new Set(['messageIndex', 'callId', 'offset', 'limit']);
const ALLOWED_MODES: readonly string[] = ['search', 'range', 'message_slice'];
const ECHO_TOOL_NAMES: ReadonlySet<string> = new Set(['recall_context', 'read_artifact']);
const CURSOR_PREFIX = 'rc1';
const BASE64URL_22 = /^[A-Za-z0-9_-]{22}$/;
const BASE64URL_11 = /^[A-Za-z0-9_-]{11}$/;
const BASE36_CANONICAL = /^(?:0|[1-9a-z][0-9a-z]*)$/;
const UTF8_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

// ==================== Public Argument & Result Types ====================

export type RecallUnitKind = 'user' | 'tool_step' | 'assistant' | 'event';

export type RecallSearchArgs = {
  readonly mode: 'search';
  readonly query: string;
  readonly cursor?: string;
  readonly limit: number;
};

export type RecallRangeDetail = 'compact' | 'full';

export type RecallRangeArgs = {
  readonly mode: 'range';
  readonly startUnitId: string;
  readonly endUnitId: string;
  readonly detail: RecallRangeDetail;
  readonly limit: number;
};

export type RecallMessageSliceArgs = {
  readonly mode: 'message_slice';
  readonly messageIndex: number;
  readonly callId?: string;
  readonly offset: number;
  readonly limit?: number;
};

export type RecallArguments = RecallSearchArgs | RecallRangeArgs | RecallMessageSliceArgs;

export type RecallSearchField = 'user' | 'sig' | 'assistant' | 'tool';

export type RecallSearchMatchedMessage = {
  readonly messageIndex: number;
  readonly role: string;
  readonly name?: string;
  readonly callId?: string;
  readonly hitOffset: number;
};

export type RecallSearchHit = {
  readonly unitId: string;
  readonly summaryId: string;
  readonly kind: RecallUnitKind;
  readonly startMsgIndex: number;
  readonly endMsgIndex: number;
  readonly score: number;
  readonly matchedFields: readonly RecallSearchField[];
  readonly snippet: string;
  readonly matchedMessages: readonly RecallSearchMatchedMessage[];
  readonly neighbors: { readonly prev?: string; readonly next?: string };
};

export type RecallSearchResult = {
  readonly mode: 'search';
  readonly status: 'ok' | 'no_matches' | 'no_compacted_history';
  readonly query: string;
  readonly totalMatched: number;
  readonly hits: readonly RecallSearchHit[];
  readonly hasMore: boolean;
  readonly nextCursor?: string;
};

export type RecallRangeToolCall = {
  readonly id: string;
  readonly callRef: string;
  readonly name: string;
  readonly arguments: string;
  readonly argumentsBytes: number;
  readonly argumentsArtifactRef?: string;
  readonly argumentsOversized?: true;
  readonly truncated?: true;
  readonly resumeOffset?: number;
};

export type RecallRangeMessage = {
  readonly index: number;
  readonly role: string;
  readonly event?: string;
  readonly name?: string;
  readonly callId?: string;
  readonly callRef?: string;
  readonly isError?: true;
  readonly artifactRef?: string;
  readonly content: string;
  readonly truncated?: true;
  readonly totalBytes?: number;
  readonly resumeOffset?: number;
  readonly toolCalls?: readonly RecallRangeToolCall[];
  readonly omittedToolCallsCount?: number;
};

export type RecallRangeUnit =
  | {
      readonly unitId: string;
      readonly kind: RecallUnitKind;
      readonly status: 'in_active_context';
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
    }
  | {
      readonly unitId: string;
      readonly summaryId: string;
      readonly kind: RecallUnitKind;
      readonly status: 'compacted';
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
      readonly messages: readonly RecallRangeMessage[];
      readonly unitPartial?: true;
      readonly omittedMessageRange?: { readonly startMsgIndex: number; readonly endMsgIndex: number };
    };

export type RecallRangeResult = {
  readonly mode: 'range';
  readonly detail: RecallRangeDetail;
  readonly units: readonly RecallRangeUnit[];
  readonly hasMore: boolean;
  readonly nextStartUnitId?: string;
  readonly remainingUnits: number;
};

export type RecallMessageSliceResult = {
  readonly mode: 'message_slice';
  readonly messageIndex: number;
  readonly role: string;
  readonly event?: string;
  readonly name?: string;
  readonly callId?: string;
  readonly callRef?: string;
  readonly isError?: true;
  readonly artifactRef?: string;
  readonly oversized?: true;
  readonly offset: number;
  readonly nextOffset: number;
  readonly totalBytes: number;
  readonly done: boolean;
  readonly text: string;
};

export type RecallResult = RecallSearchResult | RecallRangeResult | RecallMessageSliceResult;

export type RecallExecutionOutcome = {
  readonly result: RecallResult;
  readonly content: string;
};

// ==================== Budget Formula ====================

/** Batch-aware terminal recall page budget (strictly bounds `serializedInnerJsonBytes(content)`). */
export function computeEffectiveRecallBudget(params: {
  readonly configuredMaxPageBytes?: number;
  readonly effectiveToolLimit: number;
  readonly batchSize?: number;
  readonly recallBatchCount?: number;
  readonly remainingInputTokens: number;
}): number {
  const configuredMax = params.configuredMaxPageBytes ?? DEFAULT_RECALL_MAX_PAGE_BYTES;
  const safeBatchSize = Math.max(1, params.batchSize ?? 1);
  const safeRecallCount = Math.max(1, params.recallBatchCount ?? 1);
  const batchCapPerCall = Math.max(
    MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    Math.floor(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES / safeBatchSize),
  );
  const hardCeiling = Math.min(configuredMax, params.effectiveToolLimit, batchCapPerCall);
  const floorBytes = Math.min(MIN_RECALL_MAX_PAGE_BYTES, hardCeiling);
  const windowShare = Math.floor((Math.max(0, params.remainingInputTokens) * 3) / (4 * safeRecallCount));
  return Math.max(floorBytes, Math.min(hardCeiling, windowShare));
}

// ==================== Argument Parsing & Self-Correction Errors ====================

function invalidArgs(details: Record<string, unknown>): ServiceError {
  return new ServiceError('invalid-arguments', 400, details);
}

function notFound(details?: Record<string, unknown>): ServiceError {
  return new ServiceError('recall-not-found', 404, details);
}

/** Strict mutually exclusive argument validator for 3-mode `recall_context`. */
export function parseRecallArguments(value: unknown): RecallArguments {
  if (!isJsonObject(value)) {
    throw invalidArgs({ reason: 'missing-mode-key', allowedModes: ALLOWED_MODES });
  }
  const presentKeys = Object.keys(value).filter(k => value[k] !== undefined);
  const unexpectedKeys = presentKeys.filter(k => !ALLOWED_RECALL_KEY_SET.has(k));
  if (unexpectedKeys.length > 0) {
    throw invalidArgs({
      reason: 'unexpected-keys',
      unexpectedKeys,
      allowedModes: ALLOWED_MODES,
    });
  }

  const hasQuery = presentKeys.includes('query');
  const hasStartUnit = presentKeys.includes('startUnitId');
  const hasMessageIndex = presentKeys.includes('messageIndex');
  const modeKeys: string[] = [];
  if (hasQuery) modeKeys.push('query');
  if (hasStartUnit) modeKeys.push('startUnitId');
  if (hasMessageIndex) modeKeys.push('messageIndex');

  if (modeKeys.length === 0) {
    throw invalidArgs({
      reason: 'missing-mode-key',
      ...(presentKeys.length > 0 ? { conflictingFields: presentKeys } : {}),
      allowedModes: ALLOWED_MODES,
    });
  }
  if (modeKeys.length > 1) {
    throw invalidArgs({
      reason: 'mutually-exclusive-modes',
      conflictingFields: modeKeys,
      allowedModes: ALLOWED_MODES,
    });
  }

  if (hasQuery) {
    const conflictingFields = presentKeys.filter(k => !SEARCH_MODE_KEYS.has(k));
    if (conflictingFields.length > 0) {
      throw invalidArgs({
        reason: 'invalid-field-for-mode',
        mode: 'search',
        conflictingFields,
        allowedModes: ALLOWED_MODES,
      });
    }
    if (typeof value.query !== 'string') {
      throw invalidArgs({ field: 'query', reason: 'invalid-query' });
    }
    const trimmed = value.query.trim();
    if (trimmed.length === 0 || serializedInnerJsonBytes(trimmed) > MAX_QUERY_SERIALIZED_BYTES) {
      throw invalidArgs({ field: 'query', reason: 'invalid-query' });
    }
    let cursor: string | undefined;
    if (value.cursor !== undefined) {
      if (typeof value.cursor !== 'string' || value.cursor.length === 0 || value.cursor.length > 512) {
        throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
      }
      cursor = value.cursor;
    }
    let limit = DEFAULT_RECALL_SEARCH_LIMIT;
    if (value.limit !== undefined) {
      if (typeof value.limit !== 'number' || !Number.isSafeInteger(value.limit) || value.limit < 1) {
        throw invalidArgs({ field: 'limit' });
      }
      limit = Math.min(MAX_RECALL_PAGE_ITEMS, value.limit);
    }
    return {
      mode: 'search',
      query: trimmed,
      ...(cursor === undefined ? {} : { cursor }),
      limit,
    };
  }

  if (hasStartUnit) {
    const conflictingFields = presentKeys.filter(k => !RANGE_MODE_KEYS.has(k));
    if (conflictingFields.length > 0) {
      throw invalidArgs({
        reason: 'invalid-field-for-mode',
        mode: 'range',
        conflictingFields,
        allowedModes: ALLOWED_MODES,
      });
    }
    if (typeof value.startUnitId !== 'string') {
      throw invalidArgs({ field: 'startUnitId' });
    }
    const startTrimmed = value.startUnitId.trim();
    if (startTrimmed.length === 0 || Buffer.byteLength(startTrimmed, 'utf8') > MAX_UNIT_ID_UTF8_BYTES) {
      throw invalidArgs({ field: 'startUnitId' });
    }
    let endTrimmed = startTrimmed;
    if (value.endUnitId !== undefined) {
      if (typeof value.endUnitId !== 'string') {
        throw invalidArgs({ field: 'endUnitId' });
      }
      endTrimmed = value.endUnitId.trim();
      if (endTrimmed.length === 0 || Buffer.byteLength(endTrimmed, 'utf8') > MAX_UNIT_ID_UTF8_BYTES) {
        throw invalidArgs({ field: 'endUnitId' });
      }
    }
    let detail: RecallRangeDetail = 'compact';
    if (value.detail !== undefined) {
      if (value.detail !== 'compact' && value.detail !== 'full') {
        throw invalidArgs({ field: 'detail' });
      }
      detail = value.detail;
    }
    let limit = DEFAULT_RECALL_RANGE_LIMIT;
    if (value.limit !== undefined) {
      if (typeof value.limit !== 'number' || !Number.isSafeInteger(value.limit) || value.limit < 1) {
        throw invalidArgs({ field: 'limit' });
      }
      limit = Math.min(MAX_RECALL_PAGE_ITEMS, value.limit);
    }
    return {
      mode: 'range',
      startUnitId: startTrimmed,
      endUnitId: endTrimmed,
      detail,
      limit,
    };
  }

  // MessageSlice mode
  const conflictingFields = presentKeys.filter(k => !SLICE_MODE_KEYS.has(k));
  if (conflictingFields.length > 0) {
    throw invalidArgs({
      reason: 'invalid-field-for-mode',
      mode: 'message_slice',
      conflictingFields,
      allowedModes: ALLOWED_MODES,
    });
  }
  if (typeof value.messageIndex !== 'number' || !Number.isSafeInteger(value.messageIndex) || value.messageIndex < 0) {
    throw invalidArgs({ field: 'messageIndex' });
  }
  let callId: string | undefined;
  if (value.callId !== undefined) {
    if (typeof value.callId !== 'string' || value.callId.length === 0 || value.callId.length > 256) {
      throw invalidArgs({ field: 'callId' });
    }
    callId = value.callId;
  }
  const offset = value.offset === undefined ? 0 : value.offset;
  if (typeof offset !== 'number' || !Number.isSafeInteger(offset) || offset < 0) {
    throw invalidArgs({ field: 'offset' });
  }
  let limit: number | undefined;
  if (value.limit !== undefined) {
    if (typeof value.limit !== 'number' || !Number.isSafeInteger(value.limit) || value.limit < 1) {
      throw invalidArgs({ field: 'limit' });
    }
    limit = value.limit;
  }
  return {
    mode: 'message_slice',
    messageIndex: value.messageIndex,
    ...(callId === undefined ? {} : { callId }),
    offset,
    ...(limit === undefined ? {} : { limit }),
  };
}

// ==================== Pure-Codepoint Zero-Regex Tokenizer ====================

/** Pure-codepoint CJK / Kana / Hangul scalar range table (Class A, zero regex, bit-exact across 4 languages). */
export function isCjkScalar(cp: number): boolean {
  return (
    (cp >= 0x3040 && cp <= 0x30ff)
    || (cp >= 0x31f0 && cp <= 0x31ff)
    || (cp >= 0x3400 && cp <= 0x4dbf)
    || (cp >= 0x4e00 && cp <= 0x9fff)
    || (cp >= 0xac00 && cp <= 0xd7af)
    || (cp >= 0xf900 && cp <= 0xfaff)
    || (cp >= 0x20000 && cp <= 0x323af)
  );
}

function isAsciiUpper(cp: number): boolean {
  return cp >= 0x41 && cp <= 0x5a;
}

function isAsciiLower(cp: number): boolean {
  return cp >= 0x61 && cp <= 0x7a;
}

function isAsciiAlpha(cp: number): boolean {
  return isAsciiUpper(cp) || isAsciiLower(cp);
}

function isAsciiDigit(cp: number): boolean {
  return cp >= 0x30 && cp <= 0x39;
}

/** Pure-codepoint Word scalar range table (Class B, excluding Class A CJK; zero stdlib Unicode version dependence). */
export function isWordScalar(cp: number): boolean {
  if (isCjkScalar(cp)) return false;
  if (cp < 0x80) {
    return isAsciiAlpha(cp) || isAsciiDigit(cp) || cp === 0x5f;
  }
  return (
    (cp >= 0x00c0 && cp <= 0x02af && cp !== 0x00d7 && cp !== 0x00f7)
    || (cp >= 0x0370 && cp <= 0x052f)
    || (cp >= 0x0590 && cp <= 0x06ff)
    || (cp >= 0x0900 && cp <= 0x0dff)
    || (cp >= 0x0e00 && cp <= 0x0fff)
    || (cp >= 0x1e00 && cp <= 0x1fff)
  );
}

/** ASCII-only lowercase (`A-Z -> a-z`); leaves all non-ASCII scalars completely unchanged. */
export function lowerAscii(text: string): string {
  let out = '';
  let last = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code >= 0x41 && code <= 0x5a) {
      out += text.slice(last, i) + String.fromCharCode(code + 32);
      last = i + 1;
    }
  }
  return last === 0 ? text : `${out}${text.slice(last)}`;
}

export type WeightedToken = readonly [term: string, weightMilli: bigint];

const TOKEN_FULL_WEIGHT = 1000n;
const TOKEN_CJK_UNIGRAM_WEIGHT = 350n;

function splitAsciiIdentifierParts(segment: string): string[] {
  const parts: string[] = [];
  let start = 0;
  const len = segment.length;
  for (let i = 1; i < len; i += 1) {
    const prev = segment.charCodeAt(i - 1);
    const curr = segment.charCodeAt(i);
    const next = i + 1 < len ? segment.charCodeAt(i + 1) : -1;
    const isBoundary =
      (isAsciiLower(prev) && isAsciiUpper(curr))
      || (isAsciiUpper(prev) && isAsciiUpper(curr) && next !== -1 && isAsciiLower(next))
      || (isAsciiAlpha(prev) && isAsciiDigit(curr))
      || (isAsciiDigit(prev) && isAsciiAlpha(curr));
    if (isBoundary) {
      parts.push(lowerAscii(segment.slice(start, i)));
      start = i;
    }
  }
  if (start < len) {
    parts.push(lowerAscii(segment.slice(start)));
  }
  return parts;
}

function flushWordRun(run: string, out: WeightedToken[]): void {
  if (run.length === 0) return;
  let allUnderscore = true;
  for (let i = 0; i < run.length; i += 1) {
    if (run.charCodeAt(i) !== 0x5f) {
      allUnderscore = false;
      break;
    }
  }
  if (allUnderscore) return;

  const fullLower = lowerAscii(run);
  out.push([fullLower, TOKEN_FULL_WEIGHT]);

  // Split on '_' into non-empty segments, then split each segment on ASCII camelCase / digit transitions.
  // Never emit intermediate unsplit '_' segments and never deduplicate across segments.
  let segStart = 0;
  for (let i = 0; i <= run.length; i += 1) {
    if (i === run.length || run.charCodeAt(i) === 0x5f) {
      if (i > segStart) {
        const subParts = splitAsciiIdentifierParts(run.slice(segStart, i));
        for (const p of subParts) {
          if (p.length > 0 && p !== fullLower) {
            out.push([p, TOKEN_FULL_WEIGHT]);
          }
        }
      }
      segStart = i + 1;
    }
  }
}

function flushCjkRun(chars: string[], out: WeightedToken[]): void {
  const m = chars.length;
  if (m === 0) return;
  if (m === 1) {
    out.push([chars[0]!, TOKEN_FULL_WEIGHT]);
    return;
  }
  for (let i = 0; i < m - 1; i += 1) {
    out.push([`${chars[i]!}${chars[i + 1]!}`, TOKEN_FULL_WEIGHT]);
  }
  for (let i = 0; i < m; i += 1) {
    out.push([chars[i]!, TOKEN_CJK_UNIGRAM_WEIGHT]);
  }
}

/** Pure-codepoint zero-regex, zero-stdlib-Unicode tokenizer returning weighted `(term, weightMilli)` pairs. */
export function tokenizeRecallText(text: string): WeightedToken[] {
  const out: WeightedToken[] = [];
  let wordRun = '';
  let cjkRun: string[] = [];

  const flushAll = (): void => {
    if (wordRun.length > 0) {
      flushWordRun(wordRun, out);
      wordRun = '';
    }
    if (cjkRun.length > 0) {
      flushCjkRun(cjkRun, out);
      cjkRun = [];
    }
  };

  for (let i = 0; i < text.length; ) {
    const cp = text.codePointAt(i)!;
    const step = cp > 0xffff ? 2 : 1;
    if (isCjkScalar(cp)) {
      if (wordRun.length > 0) {
        flushWordRun(wordRun, out);
        wordRun = '';
      }
      cjkRun.push(text.slice(i, i + step));
    } else if (isWordScalar(cp)) {
      if (cjkRun.length > 0) {
        flushCjkRun(cjkRun, out);
        cjkRun = [];
      }
      wordRun += text.slice(i, i + step);
    } else {
      flushAll();
    }
    i += step;
  }
  flushAll();
  return out;
}

// ==================== Pure 64-Bit Integer Fixed-Point BM25F ====================

export const LOG2_FRAC_1E4: readonly bigint[] = [
  0n, 875n, 1699n, 2479n, 3219n, 3923n, 4594n, 5236n, 5850n,
  6439n, 7004n, 7549n, 8074n, 8580n, 9069n, 9542n, 10000n,
];

function bitLenBigInt(n: bigint): bigint {
  if (n <= 0n) return 0n;
  let bits = 0n;
  let v = n;
  while (v > 0n) {
    v >>= 1n;
    bits += 1n;
  }
  return bits;
}

/** Pure `bigint` 16-segment piecewise linear `floor(ln(num / den) * 10_000)` (zero IEEE-754 libm drift). */
export function lnScaled1e4(num: bigint, den: bigint): bigint {
  if (num <= den || den <= 0n) return 0n;
  const q = num / den;
  const k = bitLenBigInt(q) - 1n;
  let mant = (num << 16n) / (den << k);
  if (mant < 65536n) mant = 65536n;
  if (mant > 131071n) mant = 131071n;
  const frac = mant - 65536n;
  const idx = Number(frac >> 12n);
  const rem = frac & 4095n;
  const log2Frac = LOG2_FRAC_1E4[idx]! + ((LOG2_FRAC_1E4[idx + 1]! - LOG2_FRAC_1E4[idx]!) * rem) / 4096n;
  const log2_1e4 = k * 10000n + log2Frac;
  const out = (log2_1e4 * 693147n) / 1000000n;
  return out < 1n ? 1n : out;
}

/** Pure `bigint` BM25 IDF `ln(1 + (N - df + 0.5) / (df + 0.5)) * 10_000 = lnScaled1e4(2N + 2, 2df + 1)`. */
export function bm25IdfScaled1e4(nDocs: bigint, df: bigint): bigint {
  return lnScaled1e4(2n * nDocs + 2n, 2n * df + 1n);
}

const BM25_K1_M = 1200n;
const BM25_B_M = 750n;
const FIELD_WEIGHTS: Readonly<Record<RecallSearchField, bigint>> = {
  user: 30n,
  sig: 22n,
  assistant: 18n,
  tool: 10n,
};
const ORDERED_FIELDS: readonly RecallSearchField[] = ['user', 'sig', 'assistant', 'tool'];

// ==================== Unified Continuation Preview & CallMeta Lookup ====================

type ResolvedCallMetaInfo = {
  readonly continuation?: {
    readonly p1: string;
    readonly kind: 'evidence' | 'projection';
    readonly bytes: number;
    readonly digest?: string;
  };
  readonly evidenceArtifactRef?: string;
  readonly argumentsArtifactRef?: string;
  readonly argumentsBytes?: number;
  readonly argumentsOversized?: true;
};

/** Zero-disk-I/O extraction of the unescaped raw UTF-8 prefix from a continuation truncation envelope. */
export function extractContinuationPreview(
  content: string,
  continuation: { readonly p1: string; readonly kind: 'evidence' | 'projection' },
): string {
  // Format 1: JSON preview envelope (e.g. oversized `load_skill` receipt)
  if (content.startsWith('{') && content.endsWith('}')) {
    try {
      const parsed: unknown = JSON.parse(content);
      if (isJsonObject(parsed) && parsed.truncated === true && typeof parsed.preview === 'string') {
        return parsed.preview;
      }
    } catch {
      // Fall through to marker extraction.
    }
  }
  // Format 2: standard `projectedToolReceipt` / `continuedText` marker
  const exactMarker = `\n[truncated model text; source=${continuation.kind}]\nread_artifact({"artifactRef":"${continuation.p1}",`;
  const idx = content.lastIndexOf(exactMarker);
  if (idx >= 0) {
    return content.slice(0, idx);
  }
  const fallbackIdx = content.lastIndexOf('\n[truncated model text; source=');
  if (fallbackIdx >= 0) {
    return content.slice(0, fallbackIdx);
  }
  return content;
}

function lookupCallMetaInfo(
  records: ReadonlyMap<string, unknown> | undefined,
  callRef: string | undefined,
): ResolvedCallMetaInfo | null {
  if (records === undefined || callRef === undefined || callRef.length === 0) return null;
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const slot = metaView.callByRef(callRef);
    if (slot !== undefined) {
      const m = slot.meta;
      const hasCont = m.p1 !== undefined && m.continuationKind !== undefined && m.continuationBytes !== undefined;
      return {
        ...(hasCont
          ? {
              continuation: {
                p1: m.p1!,
                kind: m.continuationKind!,
                bytes: m.continuationBytes!,
                ...(m.continuationDigest === undefined ? {} : { digest: m.continuationDigest }),
              },
            }
          : {}),
        ...(m.evidenceArtifactRef === undefined ? {} : { evidenceArtifactRef: m.evidenceArtifactRef }),
        ...(m.argsArtifactRef === undefined ? {} : { argumentsArtifactRef: m.argsArtifactRef }),
        ...(m.argumentsBytes === undefined ? {} : { argumentsBytes: m.argumentsBytes }),
        ...(m.argumentsOversized === true ? { argumentsOversized: true as const } : {}),
      };
    }
  }
  const raw = records.get(`call:${callRef}`);
  if (!isJsonObject(raw)) return null;
  const cont = isJsonObject(raw.continuation) ? raw.continuation : null;
  const hasCont = cont !== null
    && typeof cont.p1 === 'string'
    && (cont.kind === 'evidence' || cont.kind === 'projection')
    && typeof cont.bytes === 'number'
    && Number.isSafeInteger(cont.bytes)
    && cont.bytes >= 0;
  const evidenceArtifactRef = isJsonObject(raw.evidence) && typeof raw.evidence.artifactRef === 'string'
    ? raw.evidence.artifactRef
    : undefined;
  let argumentsArtifactRef: string | undefined;
  let argumentsBytes: number | undefined;
  let argumentsOversized: true | undefined;
  if (typeof raw.rawArguments === 'string') {
    const inspected = inspectRawArguments(raw.rawArguments);
    argumentsBytes = inspected.argumentsBytes;
    if (inspected.kind === 'offloaded') argumentsArtifactRef = inspected.argumentsArtifactRef;
    else if (inspected.kind === 'oversized') argumentsOversized = true;
  }
  return {
    ...(hasCont
      ? {
          continuation: {
            p1: cont.p1 as string,
            kind: cont.kind as 'evidence' | 'projection',
            bytes: cont.bytes as number,
            ...(typeof cont.digest === 'string' ? { digest: cont.digest } : {}),
          },
        }
      : {}),
    ...(evidenceArtifactRef === undefined ? {} : { evidenceArtifactRef }),
    ...(argumentsArtifactRef === undefined ? {} : { argumentsArtifactRef }),
    ...(argumentsBytes === undefined ? {} : { argumentsBytes }),
    ...(argumentsOversized === true ? { argumentsOversized: true as const } : {}),
  };
}

/** Detect whether `msg.toolCalls[].arguments` is a Tier-1/Tier-2 persisted summary rather than verbatim rawArguments. */
function isPersistedArgumentSummary(text: string): { readonly isSummary: boolean; readonly totalBytes?: number } {
  if (!text.startsWith('{') || !text.endsWith('}')) return { isSummary: false };
  try {
    const parsed: unknown = JSON.parse(text);
    if (!isJsonObject(parsed)) return { isSummary: false };
    if (parsed._argumentsTruncated === true || parsed._argumentsOversized === true || parsed._invalidJsonArguments === true) {
      const tb = typeof parsed._totalBytes === 'number' && Number.isSafeInteger(parsed._totalBytes) && parsed._totalBytes >= 0
        ? parsed._totalBytes
        : undefined;
      return { isSummary: true, ...(tb === undefined ? {} : { totalBytes: tb }) };
    }
  } catch {
    // Not JSON.
  }
  return { isSummary: false };
}

// ==================== Logical Leaf Unit Timeline ====================

type BranchLeafUnit = {
  readonly unitId: string;
  readonly startMsgIndex: number;
  readonly endMsgIndex: number;
  readonly status: 'compacted' | 'in_active_context';
  readonly summaryId?: string;
  readonly kind: RecallUnitKind;
  readonly messages: readonly StoredMessage[];
};

function toRecallUnitKind(kind: Exclude<ContextUnitKind, 'compacted_summary'>): RecallUnitKind {
  if (kind === 'user_input') return 'user';
  if (kind === 'assistant_reply') return 'assistant';
  return kind;
}

function inferUnitKind(msgs: readonly StoredMessage[]): RecallUnitKind {
  const first = msgs[0];
  if (first === undefined || first.role === 'user') return 'user';
  if (first.role === 'event') return 'event';
  if (first.role === 'assistant' && first.toolCalls !== undefined && first.toolCalls.length > 0) return 'tool_step';
  return 'assistant';
}

function extractIndexedText(msg: StoredMessage): string {
  if (msg.content.length > 0) return msg.content;
  if (msg.parts !== undefined && msg.parts.length > 0) {
    const textParts: string[] = [];
    for (const part of msg.parts) {
      if (part.type === 'text' && part.text.length > 0) {
        textParts.push(part.text);
      }
    }
    if (textParts.length > 0) return textParts.join('\n');
  }
  return '';
}

function buildBranchLeafTimeline(params: {
  readonly rawMessages: readonly StoredMessage[];
  readonly activeView: CompactionViewRecord | null;
  readonly allViews?: readonly CompactionViewRecord[];
}): {
  readonly leaves: readonly BranchLeafUnit[];
  readonly rangeById: ReadonlyMap<string, { readonly startMsgIndex: number; readonly endMsgIndex: number }>;
  readonly maxCompactEndMsgIndex: number;
  readonly msgByIndex: ReadonlyMap<number, StoredMessage>;
} {
  const { rawMessages, activeView, allViews } = params;
  const visible = rawMessages.filter(m => m.role !== 'system').sort((a, b) => a.index - b.index);
  const msgByIndex = new Map<number, StoredMessage>();
  for (const m of visible) msgByIndex.set(m.index, m);

  const byRange = (startIdx: number, endIdx: number): StoredMessage[] => {
    // Binary search first msg with index >= startIdx
    let lo = 0;
    let hi = visible.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (visible[mid]!.index < startIdx) lo = mid + 1;
      else hi = mid;
    }
    const out: StoredMessage[] = [];
    for (let i = lo; i < visible.length; i += 1) {
      const m = visible[i]!;
      if (m.index > endIdx) break;
      out.push(m);
    }
    return out;
  };

  const leaves: BranchLeafUnit[] = [];
  const rangeById = new Map<string, { readonly startMsgIndex: number; readonly endMsgIndex: number }>();
  let maxCompactEndMsgIndex = -1;

  if (activeView !== null) {
    let maxOrd = activeView.nextUnitOrdinal !== undefined ? activeView.nextUnitOrdinal - 1 : 0;
    for (const entry of activeView.entries) {
      const sOrd = parseUnitOrdinal(entry.startUnitId);
      const eOrd = parseUnitOrdinal(entry.endUnitId);
      if (sOrd !== null) maxOrd = Math.max(maxOrd, sOrd);
      if (eOrd !== null) maxOrd = Math.max(maxOrd, eOrd);
      if (entry.kind === 'compact') {
        maxCompactEndMsgIndex = Math.max(maxCompactEndMsgIndex, entry.endMsgIndex);
        rangeById.set(entry.summaryId, { startMsgIndex: entry.startMsgIndex, endMsgIndex: entry.endMsgIndex });
        for (const sr of entry.summaryRanges ?? []) {
          if (!rangeById.has(sr.unitId)) {
            rangeById.set(sr.unitId, { startMsgIndex: sr.startMsgIndex, endMsgIndex: sr.endMsgIndex });
          }
        }
        for (const ur of entry.unitRanges) {
          const uo = parseUnitOrdinal(ur.unitId);
          if (uo !== null) maxOrd = Math.max(maxOrd, uo);
          const msgs = byRange(ur.startMsgIndex, ur.endMsgIndex);
          leaves.push({
            unitId: ur.unitId,
            startMsgIndex: ur.startMsgIndex,
            endMsgIndex: ur.endMsgIndex,
            status: 'compacted',
            summaryId: entry.summaryId,
            kind: inferUnitKind(msgs),
            messages: msgs,
          });
          rangeById.set(ur.unitId, { startMsgIndex: ur.startMsgIndex, endMsgIndex: ur.endMsgIndex });
        }
      } else {
        for (const ur of entry.unitRanges) {
          const uo = parseUnitOrdinal(ur.unitId);
          if (uo !== null) maxOrd = Math.max(maxOrd, uo);
          const msgs = byRange(ur.startMsgIndex, ur.endMsgIndex);
          leaves.push({
            unitId: ur.unitId,
            startMsgIndex: ur.startMsgIndex,
            endMsgIndex: ur.endMsgIndex,
            status: 'in_active_context',
            kind: inferUnitKind(msgs),
            messages: msgs,
          });
          rangeById.set(ur.unitId, { startMsgIndex: ur.startMsgIndex, endMsgIndex: ur.endMsgIndex });
        }
      }
    }

    // Also register any ancestor view summary IDs that remain within the active branch's compacted window.
    for (const view of allViews ?? []) {
      if (view.viewId === activeView.viewId) continue;
      for (const entry of view.entries) {
        if (entry.kind !== 'compact') continue;
        if (entry.endMsgIndex > maxCompactEndMsgIndex) continue;
        if (!rangeById.has(entry.summaryId)) {
          rangeById.set(entry.summaryId, { startMsgIndex: entry.startMsgIndex, endMsgIndex: entry.endMsgIndex });
        }
        for (const sr of entry.summaryRanges ?? []) {
          if (!rangeById.has(sr.unitId)) {
            rangeById.set(sr.unitId, { startMsgIndex: sr.startMsgIndex, endMsgIndex: sr.endMsgIndex });
          }
        }
      }
    }

    // Append closed RawTail leaf units (> coveredThroughMsgIndex) as `in_active_context`.
    let nextOrd = maxOrd + 1;
    const tailRaw = visible.filter(m => m.index > activeView.coveredThroughMsgIndex);
    const tailUnits = groupRawMessages(
      tailRaw,
      idx => idx + 1,
      () => {
        const ordinal = nextOrd;
        nextOrd += 1;
        return { unitId: `u_${ordinal}`, ordinal };
      },
    );
    for (const u of tailUnits) {
      leaves.push({
        unitId: u.unitId,
        startMsgIndex: u.startMsgIndex,
        endMsgIndex: u.endMsgIndex,
        status: 'in_active_context',
        kind: toRecallUnitKind(u.kind as Exclude<ContextUnitKind, 'compacted_summary'>),
        messages: u.messages,
      });
      rangeById.set(u.unitId, { startMsgIndex: u.startMsgIndex, endMsgIndex: u.endMsgIndex });
    }
  } else {
    // Pre-compaction branch: derive closed active-context leaf units (`u_1..`) so Range can emit `in_active_context`.
    let nextOrd = 1;
    const activeUnits = groupRawMessages(
      visible,
      idx => idx + 1,
      () => {
        const ordinal = nextOrd;
        nextOrd += 1;
        return { unitId: `u_${ordinal}`, ordinal };
      },
    );
    for (const u of activeUnits) {
      leaves.push({
        unitId: u.unitId,
        startMsgIndex: u.startMsgIndex,
        endMsgIndex: u.endMsgIndex,
        status: 'in_active_context',
        kind: toRecallUnitKind(u.kind as Exclude<ContextUnitKind, 'compacted_summary'>),
        messages: u.messages,
      });
      rangeById.set(u.unitId, { startMsgIndex: u.startMsgIndex, endMsgIndex: u.endMsgIndex });
    }
  }

  leaves.sort((a, b) => (a.startMsgIndex - b.startMsgIndex) || (a.endMsgIndex - b.endMsgIndex));
  return { leaves, rangeById, maxCompactEndMsgIndex, msgByIndex };
}

// ==================== Watermark Snapshot Cursor (`rc1`) ====================

/** Compute 64-bit (11-char base64url) branch-lineage tag for the watermark message. */
export function computeWatermarkTag(msg: {
  readonly role: string;
  readonly createdAt?: string;
  readonly turnId?: string;
  readonly content: string;
}): string {
  const wmPayload = `wm1\u0000${msg.role}\u0000${msg.createdAt ?? ''}\u0000${msg.turnId ?? ''}\u0000${msg.content}`;
  return createHash('sha256').update(wmPayload, 'utf8').digest().subarray(0, 8).toString('base64url');
}

/** Encode 5-part 128-bit watermark cursor `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`. */
export function encodeRecallCursor(
  conversationId: string,
  wmTag11: string,
  query: string,
  watermarkMsgIndex: number,
  nextRank: number,
): string {
  const payload = `${CURSOR_PREFIX}\u0000${conversationId}\u0000${wmTag11}\u0000${query}\u0000${watermarkMsgIndex}\u0000${nextRank}`;
  const mac22 = createHash('sha256').update(payload, 'utf8').digest().subarray(0, 16).toString('base64url');
  return `${CURSOR_PREFIX}.${mac22}.${wmTag11}.${watermarkMsgIndex.toString(36)}.${nextRank.toString(36)}`;
}

/** Phase 1 cursor verification: syntax, canonical lowercase base36, and constant-time 128-bit MAC check. */
export function decodeRecallCursor(
  conversationId: string,
  query: string,
  cursor: string,
): { readonly wmTag11: string; readonly watermarkMsgIndex: number; readonly nextRank: number } {
  const parts = cursor.split('.');
  if (parts.length !== 5 || parts[0] !== CURSOR_PREFIX) {
    throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
  }
  const mac = parts[1]!;
  const wmTag11 = parts[2]!;
  const wmStr = parts[3]!;
  const rankStr = parts[4]!;
  if (
    !BASE64URL_22.test(mac)
    || !BASE64URL_11.test(wmTag11)
    || !BASE36_CANONICAL.test(wmStr)
    || !BASE36_CANONICAL.test(rankStr)
  ) {
    throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
  }
  const watermarkMsgIndex = Number.parseInt(wmStr, 36);
  const nextRank = Number.parseInt(rankStr, 36);
  if (
    !Number.isSafeInteger(watermarkMsgIndex)
    || watermarkMsgIndex < 0
    || !Number.isSafeInteger(nextRank)
    || nextRank < 0
    || watermarkMsgIndex.toString(36) !== wmStr
    || nextRank.toString(36) !== rankStr
  ) {
    throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
  }
  const payload = `${CURSOR_PREFIX}\u0000${conversationId}\u0000${wmTag11}\u0000${query}\u0000${watermarkMsgIndex}\u0000${nextRank}`;
  const expectedMac = createHash('sha256').update(payload, 'utf8').digest().subarray(0, 16).toString('base64url');
  const expectedBuf = Buffer.from(expectedMac, 'utf8');
  const actualBuf = Buffer.from(mac, 'utf8');
  if (expectedBuf.length !== actualBuf.length || !timingSafeEqual(expectedBuf, actualBuf)) {
    throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
  }
  return { wmTag11, watermarkMsgIndex, nextRank };
}

// ==================== Mode 1: Search ====================

type IndexedMessageText = {
  readonly messageIndex: number;
  readonly role: string;
  readonly name?: string;
  readonly callId?: string;
  readonly text: string;
  readonly field: RecallSearchField;
};

type IndexedSearchDoc = {
  readonly leaf: BranchLeafUnit;
  readonly pos: number;
  readonly prevUnitId?: string;
  readonly nextUnitId?: string;
  readonly fieldTf: Readonly<Record<RecallSearchField, ReadonlyMap<string, bigint>>>;
  readonly fieldLen: Readonly<Record<RecallSearchField, bigint>>;
  readonly allTerms: ReadonlySet<string>;
  readonly searchableMessages: readonly IndexedMessageText[];
};

function buildSearchDocs(params: {
  readonly leaves: readonly BranchLeafUnit[];
  readonly watermarkMsgIndex: number;
  readonly records?: ReadonlyMap<string, unknown>;
}): IndexedSearchDoc[] {
  const { leaves, watermarkMsgIndex, records } = params;
  const docs: IndexedSearchDoc[] = [];

  for (let i = 0; i < leaves.length; i += 1) {
    const leaf = leaves[i]!;
    if (leaf.status !== 'compacted') continue;
    if (leaf.endMsgIndex > watermarkMsgIndex) continue;

    const fieldTf: Record<RecallSearchField, Map<string, bigint>> = {
      user: new Map(),
      sig: new Map(),
      assistant: new Map(),
      tool: new Map(),
    };
    const fieldLen: Record<RecallSearchField, bigint> = {
      user: 0n,
      sig: 0n,
      assistant: 0n,
      tool: 0n,
    };
    const allTerms = new Set<string>();
    const searchableMessages: IndexedMessageText[] = [];

    const ingest = (field: RecallSearchField, text: string): void => {
      if (text.length === 0) return;
      const tokens = tokenizeRecallText(text);
      for (const [term, w] of tokens) {
        fieldTf[field].set(term, (fieldTf[field].get(term) ?? 0n) + w);
        fieldLen[field] += w;
        allTerms.add(term);
      }
    };

    const ingestLiteralId = (field: RecallSearchField, id: string): void => {
      if (id.length === 0) return;
      const term = lowerAscii(id);
      fieldTf[field].set(term, (fieldTf[field].get(term) ?? 0n) + TOKEN_FULL_WEIGHT);
      fieldLen[field] += TOKEN_FULL_WEIGHT;
      allTerms.add(term);
    };

    // Identify echo tool calls (`recall_context` / `read_artifact`) at message/call level.
    const echoCallRefs = new Set<string>();
    const echoCallIds = new Set<string>();
    let hasAssistantInLeaf = false;
    for (const msg of leaf.messages) {
      if (msg.role === 'assistant') {
        hasAssistantInLeaf = true;
        if (msg.toolCalls !== undefined) {
          for (const tc of msg.toolCalls) {
            if (ECHO_TOOL_NAMES.has(tc.name)) {
              echoCallRefs.add(tc.callRef);
              echoCallIds.add(tc.id);
            }
          }
        }
      }
    }

    let hasNonEchoContent = false;

    for (const msg of leaf.messages) {
      if (msg.role === 'user') {
        const userText = extractIndexedText(msg);
        if (userText.length > 0) {
          hasNonEchoContent = true;
          ingest('user', userText);
          searchableMessages.push({
            messageIndex: msg.index,
            role: 'user',
            text: userText,
            field: 'user',
          });
        }
      } else if (msg.role === 'event') {
        const evName = msg.event ?? '';
        if (evName.length > 0 || msg.content.length > 0) {
          hasNonEchoContent = true;
          if (evName.length > 0) ingest('sig', evName);
          if (msg.content.length > 0) ingest('assistant', msg.content);
          searchableMessages.push({
            messageIndex: msg.index,
            role: 'event',
            ...(evName.length > 0 ? { name: evName } : {}),
            text: msg.content.length > 0 ? msg.content : evName,
            field: msg.content.length > 0 ? 'assistant' : 'sig',
          });
        }
      } else if (msg.role === 'assistant') {
        // Never discard non-empty assistant prose even if all toolCalls in the batch are echo tools.
        const asstText = extractIndexedText(msg);
        if (asstText.length > 0) {
          hasNonEchoContent = true;
          ingest('assistant', asstText);
          searchableMessages.push({
            messageIndex: msg.index,
            role: 'assistant',
            text: asstText,
            field: 'assistant',
          });
        }
        const allToolCalls = msg.toolCalls ?? [];
        const keptToolCalls = allToolCalls.filter(tc => !ECHO_TOOL_NAMES.has(tc.name));
        for (const tc of keptToolCalls) {
          hasNonEchoContent = true;
          ingest('sig', tc.name);
          ingestLiteralId('sig', tc.id);
          ingestLiteralId('sig', tc.callRef);
          ingest('tool', tc.arguments);
          searchableMessages.push({
            messageIndex: msg.index,
            role: 'assistant',
            name: tc.name,
            callId: tc.id,
            text: tc.arguments,
            field: 'tool',
          });
        }
      } else if (msg.role === 'tool') {
        const isEcho =
          (msg.name !== undefined && ECHO_TOOL_NAMES.has(msg.name))
          || (msg.callRef !== undefined && echoCallRefs.has(msg.callRef))
          || (msg.callId !== undefined && echoCallIds.has(msg.callId));
        if (isEcho) continue;

        const callMeta = lookupCallMetaInfo(records, msg.callRef);
        const bodyText = callMeta?.continuation !== undefined
          ? extractContinuationPreview(msg.content, callMeta.continuation)
          : msg.content;

        hasNonEchoContent = true;
        // Avoid double-ingesting sig tokens when paired with an assistant message in the same leaf unit.
        if (!hasAssistantInLeaf) {
          if (msg.name !== undefined && msg.name.length > 0) ingest('sig', msg.name);
          if (msg.callId !== undefined && msg.callId.length > 0) ingestLiteralId('sig', msg.callId);
          if (msg.callRef !== undefined && msg.callRef.length > 0) ingestLiteralId('sig', msg.callRef);
        }
        if (bodyText.length > 0) ingest('tool', bodyText);
        searchableMessages.push({
          messageIndex: msg.index,
          role: 'tool',
          ...(msg.name !== undefined && msg.name.length > 0 ? { name: msg.name } : {}),
          ...(msg.callId !== undefined && msg.callId.length > 0 ? { callId: msg.callId } : {}),
          text: bodyText,
          field: 'tool',
        });
      }
    }

    // Anti-echo: skip unit completely when all non-echo content is absent (e.g. pure recall/read_artifact step).
    if (!hasNonEchoContent) {
      continue;
    }

    // Include literal unitId in `sig` (no splitting) only for non-echo units.
    ingestLiteralId('sig', leaf.unitId);

    const prevLeaf = i > 0 ? leaves[i - 1] : undefined;
    const nextLeaf = i + 1 < leaves.length ? leaves[i + 1] : undefined;
    docs.push({
      leaf,
      pos: docs.length,
      ...(prevLeaf === undefined ? {} : { prevUnitId: prevLeaf.unitId }),
      ...(nextLeaf === undefined ? {} : { nextUnitId: nextLeaf.unitId }),
      fieldTf,
      fieldLen,
      allTerms,
      searchableMessages,
    });
  }

  return docs;
}

function findRawHitOffset(text: string, rawQuery: string, orderedTerms: readonly string[]): { readonly matched: boolean; readonly offset: number } {
  if (text.length === 0) return { matched: false, offset: 0 };
  const hay = lowerAscii(text);
  const qLower = lowerAscii(rawQuery);
  const phraseIdx = hay.indexOf(qLower);
  if (phraseIdx >= 0) {
    return { matched: true, offset: Buffer.byteLength(text.slice(0, phraseIdx), 'utf8') };
  }
  for (const term of orderedTerms) {
    if (term.length === 0) continue;
    const at = hay.indexOf(term);
    if (at >= 0) {
      return { matched: true, offset: Buffer.byteLength(text.slice(0, at), 'utf8') };
    }
  }
  return { matched: false, offset: 0 };
}

function buildExcerptAroundOffset(text: string, hitOffsetBytes: number, maxBytes: number): string {
  if (maxBytes <= 0 || text.length === 0) return '';
  const buf = Buffer.from(sanitizeUtf8String(text), 'utf8');
  if (buf.length <= maxBytes) {
    return truncateUtf8WithEllipsis(collapseAsciiWhitespace(text), maxBytes);
  }
  const leadWindow = Math.min(hitOffsetBytes, Math.floor(maxBytes / 3));
  const rawStart = Math.max(0, hitOffsetBytes - leadWindow);
  let start = rawStart;
  while (start < buf.length && (buf[start]! & 0xc0) === 0x80) start += 1;
  const rawEnd = Math.min(buf.length, start + maxBytes + 64);
  const end = alignUtf8Down(buf, rawEnd);
  const slice = buf.subarray(start, end).toString('utf8');
  const collapsed = collapseAsciiWhitespace(slice);
  const prefix = start > 0 ? '...' : '';
  const available = Math.max(0, maxBytes - prefix.length);
  return `${prefix}${truncateUtf8WithEllipsis(collapsed, available)}`;
}

function executeRecallSearch(params: {
  readonly conversationId: string;
  readonly args: RecallSearchArgs;
  readonly leaves: readonly BranchLeafUnit[];
  readonly activeView: CompactionViewRecord | null;
  readonly maxCompactEndMsgIndex: number;
  readonly msgByIndex: ReadonlyMap<number, StoredMessage>;
  readonly records?: ReadonlyMap<string, unknown>;
  readonly effectiveRecallBudget: number;
}): RecallExecutionOutcome {
  const { conversationId, args, leaves, activeView, maxCompactEndMsgIndex, msgByIndex, records, effectiveRecallBudget } = params;

  const isCompactedMsgIndex = (idx: number): boolean =>
    leaves.some(leaf => leaf.status === 'compacted' && idx >= leaf.startMsgIndex && idx <= leaf.endMsgIndex);

  let watermarkMsgIndex: number;
  let wmTag11: string;
  let startRank = 0;

  if (args.cursor !== undefined) {
    // Phase 1: syntax, canonical base36, and 128-bit MAC check (-> invalid-cursor on failure)
    const decoded = decodeRecallCursor(conversationId, args.query, args.cursor);
    // Phase 2: branch lineage & activeView compact coverage check (-> stale-cursor on failure)
    if (activeView === null || !isCompactedMsgIndex(decoded.watermarkMsgIndex)) {
      throw invalidArgs({ field: 'cursor', reason: 'stale-cursor' });
    }
    const wmMsg = msgByIndex.get(decoded.watermarkMsgIndex);
    if (wmMsg === undefined || computeWatermarkTag(wmMsg) !== decoded.wmTag11) {
      throw invalidArgs({ field: 'cursor', reason: 'stale-cursor' });
    }
    watermarkMsgIndex = decoded.watermarkMsgIndex;
    wmTag11 = decoded.wmTag11;
    startRank = decoded.nextRank;
  } else {
    if (activeView === null || maxCompactEndMsgIndex < 0) {
      const empty: RecallSearchResult = {
        mode: 'search',
        status: 'no_compacted_history',
        query: args.query,
        totalMatched: 0,
        hits: [],
        hasMore: false,
      };
      const content = JSON.stringify(empty);
      if (serializedInnerJsonBytes(content) > effectiveRecallBudget) {
        throw invalidArgs({ reason: 'budget-too-small' });
      }
      return { result: empty, content };
    }
    watermarkMsgIndex = maxCompactEndMsgIndex;
    const wmMsg = msgByIndex.get(watermarkMsgIndex);
    wmTag11 = wmMsg !== undefined
      ? computeWatermarkTag(wmMsg)
      : computeWatermarkTag({ role: '', content: '' });
  }

  const docs = buildSearchDocs({ leaves, watermarkMsgIndex, records });
  const nDocs = BigInt(docs.length);

  type ScoredDoc = {
    readonly doc: IndexedSearchDoc;
    readonly score: bigint;
    readonly matchedFields: readonly RecallSearchField[];
    readonly orderedMatchTerms: readonly string[];
  };

  let ranked: ScoredDoc[] = [];

  if (args.query === '*') {
    ranked = docs
      .map(doc => ({
        doc,
        score: 0n,
        matchedFields: ORDERED_FIELDS.filter(f => doc.fieldLen[f] > 0n),
        orderedMatchTerms: [] as string[],
      }))
      .sort((a, b) =>
        (b.doc.leaf.endMsgIndex - a.doc.leaf.endMsgIndex)
        || (a.doc.leaf.unitId < b.doc.leaf.unitId ? -1 : a.doc.leaf.unitId > b.doc.leaf.unitId ? 1 : 0),
      );
  } else if (docs.length > 0) {
    const queryTokens = tokenizeRecallText(args.query);
    const queryWeights = new Map<string, bigint>();
    for (const [term, w] of queryTokens) {
      const existing = queryWeights.get(term);
      if (existing === undefined || w > existing) {
        queryWeights.set(term, w);
      }
    }

    if (queryWeights.size > 0) {
      // Compute DF per query term and average field length across corpus (divided by N = docs.length).
      const dfMap = new Map<string, bigint>();
      const totalFieldLen: Record<RecallSearchField, bigint> = {
        user: 0n,
        sig: 0n,
        assistant: 0n,
        tool: 0n,
      };
      for (const doc of docs) {
        for (const f of ORDERED_FIELDS) totalFieldLen[f] += doc.fieldLen[f];
        for (const term of queryWeights.keys()) {
          if (doc.allTerms.has(term)) {
            dfMap.set(term, (dfMap.get(term) ?? 0n) + 1n);
          }
        }
      }
      const avgFieldLen: Record<RecallSearchField, bigint> = {
        user: totalFieldLen.user / nDocs > 0n ? totalFieldLen.user / nDocs : 1n,
        sig: totalFieldLen.sig / nDocs > 0n ? totalFieldLen.sig / nDocs : 1n,
        assistant: totalFieldLen.assistant / nDocs > 0n ? totalFieldLen.assistant / nDocs : 1n,
        tool: totalFieldLen.tool / nDocs > 0n ? totalFieldLen.tool / nDocs : 1n,
      };

      // Precompute IDF for query terms present in corpus, sorted by (qWeight * idf DESC, term ASC) for hitOffset priority.
      const idfMap = new Map<string, bigint>();
      for (const [term] of queryWeights) {
        const df = dfMap.get(term) ?? 0n;
        if (df > 0n) {
          idfMap.set(term, bm25IdfScaled1e4(nDocs, df));
        }
      }
      const orderedTerms = [...idfMap.keys()].sort((a, b) => {
        const wa = idfMap.get(a)! * queryWeights.get(a)!;
        const wb = idfMap.get(b)! * queryWeights.get(b)!;
        if (wa !== wb) return wa > wb ? -1 : 1;
        return a < b ? -1 : a > b ? 1 : 0;
      });

      const denomRecency = BigInt(Math.max(1, docs.length - 1));
      for (const doc of docs) {
        let rawScore = 0n;
        const matchedFieldSet = new Set<RecallSearchField>();
        for (const [term, qWeight] of queryWeights) {
          const idf = idfMap.get(term);
          if (idf === undefined) continue;
          let pseudoTf = 0n;
          for (const f of ORDERED_FIELDS) {
            const tf = doc.fieldTf[f].get(term) ?? 0n;
            if (tf <= 0n) continue;
            matchedFieldSet.add(f);
            let norm = (1000n - BM25_B_M) + (BM25_B_M * doc.fieldLen[f]) / avgFieldLen[f];
            if (norm < 1n) norm = 1n;
            pseudoTf += (FIELD_WEIGHTS[f] * tf * 100n) / norm;
          }
          if (pseudoTf <= 0n) continue;
          const tfSat = (pseudoTf * (BM25_K1_M + 1000n)) / (pseudoTf + BM25_K1_M);
          const termScoreRaw = (idf * tfSat * qWeight) / 1_000_000n;
          rawScore += termScoreRaw > 1n ? termScoreRaw : 1n;
        }
        if (rawScore <= 0n) continue;
        const recency = 1000n + (150n * BigInt(doc.pos)) / denomRecency;
        const finalScoreRaw = (rawScore * recency) / 1000n;
        const finalScore = finalScoreRaw > 1n ? finalScoreRaw : 1n;
        const matchedFields = ORDERED_FIELDS.filter(f => matchedFieldSet.has(f));
        ranked.push({
          doc,
          score: finalScore,
          matchedFields,
          orderedMatchTerms: orderedTerms,
        });
      }

      // Deterministic tie-break: (score DESC, endMsgIndex DESC, unitId ASC)
      ranked.sort((a, b) => {
        if (a.score !== b.score) return a.score > b.score ? -1 : 1;
        if (a.doc.leaf.endMsgIndex !== b.doc.leaf.endMsgIndex) {
          return b.doc.leaf.endMsgIndex - a.doc.leaf.endMsgIndex;
        }
        return a.doc.leaf.unitId < b.doc.leaf.unitId ? -1 : a.doc.leaf.unitId > b.doc.leaf.unitId ? 1 : 0;
      });
    }
  }

  // Phase 3: cursor rank bounds check against frozen corpus
  if (args.cursor !== undefined && startRank > ranked.length) {
    throw invalidArgs({ field: 'cursor', reason: 'invalid-cursor' });
  }

  const buildHit = (
    item: ScoredDoc,
    snippetBudget: number,
    maxMatchedMsgs: number,
  ): RecallSearchHit => {
    const matchedMessages: RecallSearchMatchedMessage[] = [];
    let bestSnippetText = '';
    let bestSnippetOffset = 0;

    if (args.query === '*') {
      const first = item.doc.searchableMessages[0];
      if (first !== undefined) {
        matchedMessages.push({
          messageIndex: first.messageIndex,
          role: first.role,
          ...(first.name === undefined ? {} : { name: first.name }),
          ...(first.callId === undefined ? {} : { callId: first.callId }),
          hitOffset: 0,
        });
        bestSnippetText = first.text;
        bestSnippetOffset = 0;
      }
    } else {
      for (const sm of item.doc.searchableMessages) {
        const found = findRawHitOffset(sm.text, args.query, item.orderedMatchTerms);
        const nameOrCallMatch =
          !found.matched
          && ((sm.name !== undefined && findRawHitOffset(sm.name, args.query, item.orderedMatchTerms).matched)
            || (sm.callId !== undefined && findRawHitOffset(sm.callId, args.query, item.orderedMatchTerms).matched));
        if (!found.matched && !nameOrCallMatch) continue;
        if (bestSnippetText === '') {
          bestSnippetText = sm.text.length > 0 ? sm.text : (sm.name ?? '');
          bestSnippetOffset = found.matched ? found.offset : 0;
        }
        if (matchedMessages.length < maxMatchedMsgs) {
          matchedMessages.push({
            messageIndex: sm.messageIndex,
            role: sm.role,
            ...(sm.name === undefined ? {} : { name: sm.name }),
            ...(sm.callId === undefined ? {} : { callId: sm.callId }),
            hitOffset: found.matched ? found.offset : 0,
          });
        }
      }
      if (maxMatchedMsgs > 0 && matchedMessages.length === 0 && item.doc.searchableMessages[0] !== undefined) {
        const first = item.doc.searchableMessages[0]!;
        matchedMessages.push({
          messageIndex: first.messageIndex,
          role: first.role,
          ...(first.name === undefined ? {} : { name: first.name }),
          ...(first.callId === undefined ? {} : { callId: first.callId }),
          hitOffset: 0,
        });
        bestSnippetText = first.text;
        bestSnippetOffset = 0;
      }
    }

    const snippet = buildExcerptAroundOffset(bestSnippetText, bestSnippetOffset, snippetBudget);
    const neighbors: { prev?: string; next?: string } = {};
    if (item.doc.prevUnitId !== undefined) neighbors.prev = item.doc.prevUnitId;
    if (item.doc.nextUnitId !== undefined) neighbors.next = item.doc.nextUnitId;

    return {
      unitId: item.doc.leaf.unitId,
      summaryId: item.doc.leaf.summaryId!,
      kind: item.doc.leaf.kind,
      startMsgIndex: item.doc.leaf.startMsgIndex,
      endMsgIndex: item.doc.leaf.endMsgIndex,
      score: Number(item.score),
      matchedFields: item.matchedFields,
      snippet,
      matchedMessages,
      neighbors,
    };
  };

  const makeResponse = (hits: readonly RecallSearchHit[]): { readonly result: RecallSearchResult; readonly content: string } => {
    const nextRank = startRank + hits.length;
    const hasMore = nextRank < ranked.length;
    const result: RecallSearchResult = {
      mode: 'search',
      status: hits.length > 0 ? 'ok' : 'no_matches',
      query: args.query,
      totalMatched: ranked.length,
      hits,
      hasMore,
      ...(hasMore
        ? { nextCursor: encodeRecallCursor(conversationId, wmTag11, args.query, watermarkMsgIndex, nextRank) }
        : {}),
    };
    return { result, content: JSON.stringify(result) };
  };

  const hits: RecallSearchHit[] = [];
  const endRank = Math.min(ranked.length, startRank + args.limit);
  for (let r = startRank; r < endRank; r += 1) {
    const item = ranked[r]!;
    const candHit = buildHit(item, SNIPPET_MAX_BYTES, 3);
    const candResp = makeResponse([...hits, candHit]);
    if (serializedInnerJsonBytes(candResp.content) <= effectiveRecallBudget) {
      hits.push(candHit);
      continue;
    }
    if (hits.length > 0) break;
    // Guarantee at least 1 hit advances when page starts at `r`, strictly enforcing effectiveRecallBudget.
    const fallbackSpecs: readonly (readonly [number, number])[] = [
      [128, 2],
      [48, 1],
      [0, 1],
      [0, 0],
    ];
    let fitted: RecallSearchHit | null = null;
    for (const [sb, mm] of fallbackSpecs) {
      const shrunk = buildHit(item, sb, mm);
      const test = makeResponse([shrunk]);
      if (serializedInnerJsonBytes(test.content) <= effectiveRecallBudget) {
        fitted = shrunk;
        break;
      }
    }
    if (fitted === null) {
      throw invalidArgs({ reason: 'budget-too-small' });
    }
    hits.push(fitted);
    break;
  }

  const finalResp = makeResponse(hits);
  if (serializedInnerJsonBytes(finalResp.content) > effectiveRecallBudget) {
    throw invalidArgs({ reason: 'budget-too-small' });
  }
  return finalResp;
}

// ==================== Mode 2: Range (with 4-Rung Escalation Ladder) ====================

type FoldResult = {
  readonly text: string;
  readonly truncated: boolean;
  readonly totalBytes: number;
  readonly resumeOffset?: number;
};

function foldUtf8HeadTail(params: {
  readonly text: string;
  readonly thresholdBytes: number;
  readonly headMaxBytes: number;
  readonly tailMaxBytes: number;
  readonly continuationTotalBytes?: number;
  readonly messageIndex: number;
  readonly callId?: string;
}): FoldResult {
  const { text, thresholdBytes, headMaxBytes, tailMaxBytes, continuationTotalBytes, messageIndex, callId } = params;
  const safe = sanitizeUtf8String(text);
  const buf = Buffer.from(safe, 'utf8');
  const rawBytes = buf.length;
  const totalBytes = continuationTotalBytes ?? rawBytes;
  const isPartialPreview = continuationTotalBytes !== undefined && rawBytes < continuationTotalBytes;

  if (rawBytes <= thresholdBytes) {
    if (isPartialPreview) {
      return {
        text: safe,
        truncated: true,
        totalBytes,
        resumeOffset: rawBytes,
      };
    }
    return {
      text: safe,
      truncated: false,
      totalBytes,
    };
  }

  if (headMaxBytes <= 0 && tailMaxBytes <= 0) {
    return {
      text: '',
      truncated: true,
      totalBytes,
      resumeOffset: 0,
    };
  }

  const sliceHint = callId === undefined
    ? `recall_context({ messageIndex: ${messageIndex}, offset: `
    : `recall_context({ messageIndex: ${messageIndex}, callId: ${JSON.stringify(callId)}, offset: `;

  // For continuation previews (where `buf` is already a prefix of a larger backing file), keep head only
  // so we never falsely present the end of the preview as the tail of the full artifact.
  if (isPartialPreview) {
    const headEnd = alignUtf8Down(buf, Math.min(rawBytes, thresholdBytes));
    const headText = buf.subarray(0, headEnd).toString('utf8');
    const remaining = Math.max(0, totalBytes - headEnd);
    return {
      text: `${headText}\n... [${remaining} bytes remaining; use ${sliceHint}${headEnd} }) to read] ...`,
      truncated: true,
      totalBytes,
      resumeOffset: headEnd,
    };
  }

  const headEnd = alignUtf8Down(buf, Math.min(rawBytes, headMaxBytes));
  let tailStart = Math.max(headEnd, rawBytes - tailMaxBytes);
  while (tailStart < rawBytes && (buf[tailStart]! & 0xc0) === 0x80) tailStart += 1;
  const headText = buf.subarray(0, headEnd).toString('utf8');
  const tailText = buf.subarray(tailStart).toString('utf8');
  const omittedBytes = Math.max(0, tailStart - headEnd);
  return {
    text: `${headText}\n... [${omittedBytes} bytes omitted; use ${sliceHint}${headEnd} }) to read] ...\n${tailText}`,
    truncated: true,
    totalBytes,
    resumeOffset: headEnd,
  };
}

type RangeRung = 0 | 1 | 2 | 3;

function formatRangeMessage(
  msg: StoredMessage,
  detail: RecallRangeDetail,
  rung: RangeRung,
  records?: ReadonlyMap<string, unknown>,
): RecallRangeMessage {
  const callMeta = msg.role === 'tool' ? lookupCallMetaInfo(records, msg.callRef) : null;
  const cont = callMeta?.continuation;
  const rawBody = cont !== undefined ? extractContinuationPreview(msg.content, cont) : msg.content;
  const artifactRef = cont?.p1 ?? callMeta?.evidenceArtifactRef;

  let foldedBody: FoldResult;
  if (rung === 3) {
    const rawBytes = Buffer.byteLength(sanitizeUtf8String(rawBody), 'utf8');
    const totalBytes = cont?.bytes ?? rawBytes;
    foldedBody = {
      text: '',
      truncated: totalBytes > 0,
      totalBytes,
      ...(totalBytes > 0 ? { resumeOffset: 0 } : {}),
    };
  } else if (rung === 2) {
    foldedBody = foldUtf8HeadTail({
      text: rawBody,
      thresholdBytes: RUNG2_MAX_BYTES,
      headMaxBytes: RUNG2_HEAD_BYTES,
      tailMaxBytes: RUNG2_TAIL_BYTES,
      ...(cont === undefined ? {} : { continuationTotalBytes: cont.bytes }),
      messageIndex: msg.index,
    });
  } else if (rung === 1) {
    foldedBody = foldUtf8HeadTail({
      text: rawBody,
      thresholdBytes: RUNG1_MAX_BYTES,
      headMaxBytes: RUNG1_HEAD_BYTES,
      tailMaxBytes: RUNG1_TAIL_BYTES,
      ...(cont === undefined ? {} : { continuationTotalBytes: cont.bytes }),
      messageIndex: msg.index,
    });
  } else if (detail === 'compact') {
    const isTool = msg.role === 'tool';
    foldedBody = foldUtf8HeadTail({
      text: rawBody,
      thresholdBytes: isTool ? COMPACT_TOOL_THRESHOLD_BYTES : COMPACT_DIALOGUE_THRESHOLD_BYTES,
      headMaxBytes: isTool ? COMPACT_TOOL_HEAD_BYTES : COMPACT_DIALOGUE_HEAD_BYTES,
      tailMaxBytes: isTool ? COMPACT_TOOL_TAIL_BYTES : COMPACT_DIALOGUE_TAIL_BYTES,
      ...(cont === undefined ? {} : { continuationTotalBytes: cont.bytes }),
      messageIndex: msg.index,
    });
  } else {
    // Rung 0 + `detail === 'full'`: keep full rawBody, still reporting continuation truncation accurately.
    const safe = sanitizeUtf8String(rawBody);
    const rawBytes = Buffer.byteLength(safe, 'utf8');
    const totalBytes = cont?.bytes ?? rawBytes;
    const isPartial = cont !== undefined && rawBytes < cont.bytes;
    foldedBody = {
      text: safe,
      truncated: isPartial,
      totalBytes,
      ...(isPartial ? { resumeOffset: rawBytes } : {}),
    };
  }

  let toolCalls: RecallRangeToolCall[] | undefined;
  if (msg.role === 'assistant' && msg.toolCalls !== undefined && msg.toolCalls.length > 0) {
    toolCalls = msg.toolCalls.map((tc: StoredToolCallEntry): RecallRangeToolCall => {
      const tcMeta = lookupCallMetaInfo(records, tc.callRef);
      const summaryCheck = isPersistedArgumentSummary(tc.arguments);
      const isOversized = tcMeta?.argumentsOversized === true;
      const storedArgBytes = Buffer.byteLength(sanitizeUtf8String(tc.arguments), 'utf8');
      const authArgBytes = summaryCheck.isSummary
        ? (summaryCheck.totalBytes ?? tcMeta?.argumentsBytes ?? storedArgBytes)
        : (tcMeta?.argumentsBytes !== undefined && tcMeta.argumentsArtifactRef === undefined
            ? tcMeta.argumentsBytes
            : storedArgBytes);

      if (isOversized) {
        return {
          id: tc.id,
          callRef: tc.callRef,
          name: tc.name,
          arguments: rung === 3 ? '' : tc.arguments,
          argumentsBytes: tcMeta?.argumentsBytes ?? authArgBytes,
          argumentsOversized: true,
          truncated: true,
        };
      }

      if (summaryCheck.isSummary) {
        const argText = rung === 3
          ? ''
          : rung === 2
            ? truncateUtf8WithEllipsis(tc.arguments, RUNG2_MAX_BYTES)
            : rung === 1
              ? truncateUtf8WithEllipsis(tc.arguments, RUNG1_MAX_BYTES)
              : tc.arguments;
        return {
          id: tc.id,
          callRef: tc.callRef,
          name: tc.name,
          arguments: argText,
          argumentsBytes: authArgBytes,
          ...(tcMeta?.argumentsArtifactRef === undefined ? {} : { argumentsArtifactRef: tcMeta.argumentsArtifactRef }),
          truncated: true,
          resumeOffset: 0,
        };
      }

      let foldedArgs: FoldResult;
      if (rung === 3) {
        foldedArgs = {
          text: '',
          truncated: storedArgBytes > 0,
          totalBytes: storedArgBytes,
          ...(storedArgBytes > 0 ? { resumeOffset: 0 } : {}),
        };
      } else if (rung === 2) {
        foldedArgs = foldUtf8HeadTail({
          text: tc.arguments,
          thresholdBytes: RUNG2_MAX_BYTES,
          headMaxBytes: RUNG2_HEAD_BYTES,
          tailMaxBytes: RUNG2_TAIL_BYTES,
          messageIndex: msg.index,
          callId: tc.id,
        });
      } else if (rung === 1) {
        foldedArgs = foldUtf8HeadTail({
          text: tc.arguments,
          thresholdBytes: RUNG1_MAX_BYTES,
          headMaxBytes: RUNG1_HEAD_BYTES,
          tailMaxBytes: RUNG1_TAIL_BYTES,
          messageIndex: msg.index,
          callId: tc.id,
        });
      } else if (detail === 'compact') {
        foldedArgs = foldUtf8HeadTail({
          text: tc.arguments,
          thresholdBytes: COMPACT_TOOL_THRESHOLD_BYTES,
          headMaxBytes: COMPACT_TOOL_HEAD_BYTES,
          tailMaxBytes: COMPACT_TOOL_TAIL_BYTES,
          messageIndex: msg.index,
          callId: tc.id,
        });
      } else {
        foldedArgs = {
          text: sanitizeUtf8String(tc.arguments),
          truncated: false,
          totalBytes: storedArgBytes,
        };
      }

      return {
        id: tc.id,
        callRef: tc.callRef,
        name: tc.name,
        arguments: foldedArgs.text,
        argumentsBytes: storedArgBytes,
        ...(tcMeta?.argumentsArtifactRef === undefined ? {} : { argumentsArtifactRef: tcMeta.argumentsArtifactRef }),
        ...(foldedArgs.truncated ? { truncated: true as const } : {}),
        ...(foldedArgs.resumeOffset === undefined ? {} : { resumeOffset: foldedArgs.resumeOffset }),
      };
    });
  }

  return {
    index: msg.index,
    role: msg.role,
    ...(msg.role === 'event' && msg.event !== undefined ? { event: msg.event } : {}),
    ...(msg.role === 'tool' && msg.name !== undefined && msg.name !== '' ? { name: msg.name } : {}),
    ...(msg.role === 'tool' && msg.callId !== undefined && msg.callId !== '' ? { callId: msg.callId } : {}),
    ...(msg.role === 'tool' && msg.callRef !== undefined && msg.callRef !== '' ? { callRef: msg.callRef } : {}),
    ...(msg.role === 'tool' && msg.isError === true ? { isError: true as const } : {}),
    ...(artifactRef === undefined ? {} : { artifactRef }),
    content: foldedBody.text,
    ...(foldedBody.truncated ? { truncated: true as const } : {}),
    ...(foldedBody.truncated || cont !== undefined ? { totalBytes: foldedBody.totalBytes } : {}),
    ...(foldedBody.resumeOffset === undefined ? {} : { resumeOffset: foldedBody.resumeOffset }),
    ...(toolCalls === undefined ? {} : { toolCalls }),
  };
}

function formatRangeUnit(
  leaf: BranchLeafUnit,
  detail: RecallRangeDetail,
  rung: RangeRung,
  records?: ReadonlyMap<string, unknown>,
): RecallRangeUnit {
  if (leaf.status === 'in_active_context') {
    return {
      unitId: leaf.unitId,
      kind: leaf.kind,
      status: 'in_active_context',
      startMsgIndex: leaf.startMsgIndex,
      endMsgIndex: leaf.endMsgIndex,
    };
  }
  return {
    unitId: leaf.unitId,
    summaryId: leaf.summaryId!,
    kind: leaf.kind,
    status: 'compacted',
    startMsgIndex: leaf.startMsgIndex,
    endMsgIndex: leaf.endMsgIndex,
    messages: leaf.messages.map(m => formatRangeMessage(m, detail, rung, records)),
  };
}

/** Rung 4 ultra-wide single-step safety valve: guarantees even a 60+ parallel tool call unit fits inside
 *  `effectiveRecallBudget` by windowing skeleton messages/toolCalls with `unitPartial: true` and `omittedMessageRange`. */
function buildRung4PartialUnit(params: {
  readonly leaf: BranchLeafUnit;
  readonly detail: RecallRangeDetail;
  readonly records?: ReadonlyMap<string, unknown>;
  readonly makeCandidateResponse: (unit: RecallRangeUnit) => string;
  readonly effectiveRecallBudget: number;
}): RecallRangeUnit {
  const { leaf, detail, records, makeCandidateResponse, effectiveRecallBudget } = params;
  const skelUnit = formatRangeUnit(leaf, detail, 3, records);
  if (skelUnit.status === 'in_active_context') return skelUnit;
  const skelMsgs = skelUnit.messages;
  if (skelMsgs.length === 0) return skelUnit;

  const fits = (unit: RecallRangeUnit): boolean =>
    serializedInnerJsonBytes(makeCandidateResponse(unit)) <= effectiveRecallBudget;

  // Binary search maximum prefix `k` (`1 <= k < skelMsgs.length`) of skeleton messages that fits.
  const buildPrefixUnit = (k: number): RecallRangeUnit => {
    const kept = skelMsgs.slice(0, k);
    const omittedFirst = skelMsgs[k];
    const omittedLast = skelMsgs[skelMsgs.length - 1]!;
    return {
      unitId: leaf.unitId,
      summaryId: leaf.summaryId!,
      kind: leaf.kind,
      status: 'compacted',
      startMsgIndex: leaf.startMsgIndex,
      endMsgIndex: leaf.endMsgIndex,
      messages: kept,
      unitPartial: true,
      omittedMessageRange: {
        startMsgIndex: omittedFirst !== undefined ? omittedFirst.index : leaf.startMsgIndex,
        endMsgIndex: omittedLast.index,
      },
    };
  };

  if (skelMsgs.length > 1 && fits(buildPrefixUnit(1))) {
    let lo = 1;
    let hi = skelMsgs.length - 1;
    let bestK = 1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      if (fits(buildPrefixUnit(mid))) {
        bestK = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    return buildPrefixUnit(bestK);
  }

  // Even message 0 alone exceeded budget (e.g. 60+ parallel toolCalls on the assistant message):
  // binary search maximum prefix `m` of `msg0.toolCalls` that fits inside `effectiveRecallBudget`.
  const msg0 = skelMsgs[0]!;
  const allTcs = msg0.toolCalls ?? [];
  const omittedStart = skelMsgs.length > 1 ? skelMsgs[1]!.index : msg0.index;
  const omittedEnd = skelMsgs[skelMsgs.length - 1]!.index;

  const buildTrimmedMsg0Unit = (m: number): RecallRangeUnit => {
    const omittedTcs = allTcs.length - m;
    const trimmedMsg0: RecallRangeMessage = {
      ...msg0,
      ...(allTcs.length > 0 ? { toolCalls: allTcs.slice(0, m) } : {}),
      ...(omittedTcs > 0 ? { omittedToolCallsCount: omittedTcs } : {}),
    };
    return {
      unitId: leaf.unitId,
      summaryId: leaf.summaryId!,
      kind: leaf.kind,
      status: 'compacted',
      startMsgIndex: leaf.startMsgIndex,
      endMsgIndex: leaf.endMsgIndex,
      messages: [trimmedMsg0],
      unitPartial: true,
      omittedMessageRange: {
        startMsgIndex: omittedStart,
        endMsgIndex: omittedEnd,
      },
    };
  };

  let lo = 0;
  let hi = allTcs.length;
  let bestM = 0;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    if (fits(buildTrimmedMsg0Unit(mid))) {
      bestM = mid;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  const bestUnit = buildTrimmedMsg0Unit(bestM);
  if (fits(bestUnit)) return bestUnit;

  // Ultimate floor: empty messages array with `unitPartial: true` and full `omittedMessageRange`.
  return {
    unitId: leaf.unitId,
    summaryId: leaf.summaryId!,
    kind: leaf.kind,
    status: 'compacted',
    startMsgIndex: leaf.startMsgIndex,
    endMsgIndex: leaf.endMsgIndex,
    messages: [],
    unitPartial: true,
    omittedMessageRange: {
      startMsgIndex: leaf.startMsgIndex,
      endMsgIndex: leaf.endMsgIndex,
    },
  };
}

function executeRecallRange(params: {
  readonly args: RecallRangeArgs;
  readonly leaves: readonly BranchLeafUnit[];
  readonly rangeById: ReadonlyMap<string, { readonly startMsgIndex: number; readonly endMsgIndex: number }>;
  readonly records?: ReadonlyMap<string, unknown>;
  readonly effectiveRecallBudget: number;
}): RecallExecutionOutcome {
  const { args, leaves, rangeById, records, effectiveRecallBudget } = params;
  const startRange = rangeById.get(args.startUnitId);
  const endRange = rangeById.get(args.endUnitId);
  if (startRange === undefined || endRange === undefined) {
    throw notFound({ startUnitId: args.startUnitId, endUnitId: args.endUnitId });
  }
  if (endRange.endMsgIndex < startRange.startMsgIndex) {
    throw invalidArgs({
      reason: 'inverted-unit-range',
      startUnitId: args.startUnitId,
      endUnitId: args.endUnitId,
    });
  }

  const winStart = startRange.startMsgIndex;
  const winEnd = endRange.endMsgIndex;
  const targetLeaves = leaves.filter(u => u.startMsgIndex >= winStart && u.endMsgIndex <= winEnd);
  if (targetLeaves.length === 0) {
    throw notFound({ startUnitId: args.startUnitId, endUnitId: args.endUnitId });
  }

  const makeResponse = (
    packed: readonly RecallRangeUnit[],
    nextIdx: number,
  ): { readonly result: RecallRangeResult; readonly content: string } => {
    const remainingUnits = Math.max(0, targetLeaves.length - nextIdx);
    const hasMore = remainingUnits > 0;
    const result: RecallRangeResult = {
      mode: 'range',
      detail: args.detail,
      units: packed,
      hasMore,
      ...(hasMore ? { nextStartUnitId: targetLeaves[nextIdx]!.unitId } : {}),
      remainingUnits,
    };
    return { result, content: JSON.stringify(result) };
  };

  const packed: RecallRangeUnit[] = [];
  const capCount = Math.min(targetLeaves.length, args.limit);

  for (let i = 0; i < capCount; i += 1) {
    const leaf = targetLeaves[i]!;
    const formatted = formatRangeUnit(leaf, args.detail, 0, records);
    const cand = makeResponse([...packed, formatted], i + 1);
    if (serializedInnerJsonBytes(cand.content) <= effectiveRecallBudget) {
      packed.push(formatted);
      continue;
    }
    if (packed.length > 0) {
      break;
    }
    // First unit on the page exceeded `effectiveRecallBudget`: apply 4-rung escalation ladder.
    let escalated: RecallRangeUnit | null = null;
    for (const rung of [1, 2, 3] as const) {
      const attempt = formatRangeUnit(leaf, args.detail, rung, records);
      const attemptResp = makeResponse([attempt], 1);
      if (serializedInnerJsonBytes(attemptResp.content) <= effectiveRecallBudget) {
        escalated = attempt;
        break;
      }
    }
    if (escalated === null) {
      escalated = buildRung4PartialUnit({
        leaf,
        detail: args.detail,
        records,
        makeCandidateResponse: unit => makeResponse([unit], 1).content,
        effectiveRecallBudget,
      });
    }
    packed.push(escalated);
    break;
  }

  const finalResp = makeResponse(packed, packed.length);
  if (serializedInnerJsonBytes(finalResp.content) > effectiveRecallBudget) {
    throw invalidArgs({ reason: 'budget-too-small' });
  }
  return finalResp;
}

// ==================== Mode 3: MessageSlice ====================

function loadVerifiedContinuationBytes(
  artifactsDir: string,
  continuation: CallContinuation,
): Buffer {
  if (!ARTIFACT_REF.test(continuation.digest)) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  const data = readVerifiedRegularArtifact(
    join(artifactsDir, `${continuation.digest}.json`),
    continuation.digest,
  );
  if (data.byteLength !== continuation.bytes) {
    throw new ServiceError('artifact-unavailable', 503);
  }
  return data;
}

function alignSliceStartForward(data: Buffer, offset: number): number {
  if (offset > data.length) {
    throw invalidArgs({ field: 'offset', offset, totalBytes: data.length });
  }
  let start = offset;
  while (start < data.length && (data[start]! & 0xc0) === 0x80) start += 1;
  return start;
}

function alignSliceEndBackward(data: Buffer, start: number, limit: number): number {
  let end = Math.min(data.length, start + limit);
  while (end > start && end < data.length && (data[end]! & 0xc0) === 0x80) end -= 1;
  return end;
}

function executeRecallMessageSlice(params: {
  readonly conversationId: string;
  readonly args: RecallMessageSliceArgs;
  readonly rawMessages?: readonly StoredMessage[];
  readonly records?: ReadonlyMap<string, unknown>;
  readonly artifactsDir?: string;
  readonly effectiveRecallBudget: number;
}): RecallExecutionOutcome {
  const { conversationId, args, rawMessages, records, artifactsDir, effectiveRecallBudget } = params;

  // Direct O(1) lookup on `records` when available, else scan `rawMessages`.
  let msg: StoredMessage | undefined;
  if (records !== undefined) {
    const key = messageKey(conversationId, args.messageIndex);
    const raw = records.get(key);
    if (raw !== undefined) {
      msg = parseStoredMessage(key, conversationId, raw);
    }
  } else if (rawMessages !== undefined) {
    msg = rawMessages.find(m => m.index === args.messageIndex);
  }

  if (msg === undefined || msg.role === 'system') {
    throw notFound({ messageIndex: args.messageIndex });
  }

  let data: Buffer;
  let artifactRef: string | undefined;
  let targetToolCall: StoredToolCallEntry | undefined;

  if (args.callId !== undefined) {
    if (msg.role !== 'assistant' || msg.toolCalls === undefined) {
      throw notFound({ messageIndex: args.messageIndex, callId: args.callId });
    }
    targetToolCall = msg.toolCalls.find(tc => tc.id === args.callId);
    if (targetToolCall === undefined) {
      throw notFound({ messageIndex: args.messageIndex, callId: args.callId });
    }
    const rawCall = records?.get(`call:${targetToolCall.callRef}`);
    if (isJsonObject(rawCall) && typeof rawCall.rawArguments === 'string') {
      const inspected = inspectRawArguments(rawCall.rawArguments);
      if (inspected.kind === 'oversized') {
        if (args.offset > inspected.argumentsBytes) {
          throw invalidArgs({ field: 'offset', offset: args.offset, totalBytes: inspected.argumentsBytes });
        }
        const result: RecallMessageSliceResult = {
          mode: 'message_slice',
          messageIndex: args.messageIndex,
          role: msg.role,
          callId: targetToolCall.id,
          callRef: targetToolCall.callRef,
          name: targetToolCall.name,
          oversized: true,
          offset: args.offset,
          nextOffset: args.offset,
          totalBytes: inspected.argumentsBytes,
          done: true,
          text: '',
        };
        const content = JSON.stringify(result);
        if (serializedInnerJsonBytes(content) > effectiveRecallBudget) {
          throw invalidArgs({ reason: 'budget-too-small' });
        }
        return { result, content };
      }
      if (inspected.kind === 'offloaded') {
        if (artifactsDir === undefined) {
          throw new ServiceError('artifact-unavailable', 503);
        }
        const hydrated = loadOffloadedRawArguments(
          artifactsDir,
          inspected.argumentsArtifactRef,
          inspected.argumentsBytes,
        );
        artifactRef = inspected.argumentsArtifactRef;
        data = Buffer.from(sanitizeUtf8String(hydrated), 'utf8');
      } else {
        data = Buffer.from(sanitizeUtf8String(inspected.rawArguments), 'utf8');
      }
    } else {
      data = Buffer.from(sanitizeUtf8String(targetToolCall.arguments), 'utf8');
    }
  } else if (msg.role === 'tool' && msg.callRef !== undefined && records !== undefined) {
    const rawCall = records.get(`call:${msg.callRef}`);
    if (isJsonObject(rawCall) && rawCall.continuation !== undefined) {
      const continuation = parseContinuation(rawCall.continuation);
      if (artifactsDir === undefined) {
        throw new ServiceError('artifact-unavailable', 503);
      }
      data = loadVerifiedContinuationBytes(artifactsDir, continuation);
      artifactRef = continuation.p1;
    } else {
      data = Buffer.from(sanitizeUtf8String(msg.content), 'utf8');
    }
  } else {
    data = Buffer.from(sanitizeUtf8String(msg.content), 'utf8');
  }

  const buildPage = (
    start: number,
    end: number,
  ): { readonly result: RecallMessageSliceResult; readonly content: string; readonly serializedBytes: number } => {
    const text = UTF8_DECODER.decode(data.subarray(start, end));
    const result: RecallMessageSliceResult = {
      mode: 'message_slice',
      messageIndex: args.messageIndex,
      role: msg.role,
      ...(msg.role === 'event' && msg.event !== undefined ? { event: msg.event } : {}),
      ...(targetToolCall !== undefined
        ? { name: targetToolCall.name, callId: targetToolCall.id, callRef: targetToolCall.callRef }
        : {
            ...(msg.role === 'tool' && msg.name !== undefined && msg.name !== '' ? { name: msg.name } : {}),
            ...(msg.role === 'tool' && msg.callId !== undefined && msg.callId !== '' ? { callId: msg.callId } : {}),
            ...(msg.role === 'tool' && msg.callRef !== undefined && msg.callRef !== '' ? { callRef: msg.callRef } : {}),
            ...(msg.role === 'tool' && msg.isError === true ? { isError: true as const } : {}),
          }),
      ...(artifactRef === undefined ? {} : { artifactRef }),
      offset: start,
      nextOffset: end,
      totalBytes: data.length,
      done: end >= data.length,
      text,
    };
    const content = JSON.stringify(result);
    return { result, content, serializedBytes: serializedInnerJsonBytes(content) };
  };

  const start = alignSliceStartForward(data, args.offset);
  if (start === data.length) {
    const empty = buildPage(start, start);
    if (empty.serializedBytes > effectiveRecallBudget) {
      throw invalidArgs({ reason: 'budget-too-small' });
    }
    return { result: empty.result, content: empty.content };
  }

  const clampedLimit = args.limit === undefined
    ? effectiveRecallBudget
    : Math.min(effectiveRecallBudget, args.limit);
  let maxEnd = alignSliceEndBackward(data, start, clampedLimit);
  if (maxEnd === start) {
    // Guarantee non-EOF calls with small `limit` (e.g. `1..3` on a multi-byte UTF-8 char) advance >= 1 codepoint.
    maxEnd = nextUtf8CodepointEnd(data, start);
  }

  const full = buildPage(start, maxEnd);
  if (full.serializedBytes <= effectiveRecallBudget) {
    return { result: full.result, content: full.content };
  }

  const firstEnd = nextUtf8CodepointEnd(data, start);
  const first = buildPage(start, firstEnd);
  if (first.serializedBytes > effectiveRecallBudget) {
    throw invalidArgs({ reason: 'budget-too-small' });
  }
  if (firstEnd >= maxEnd) {
    return { result: first.result, content: first.content };
  }

  let lo = firstEnd;
  let hi = alignUtf8Down(data, maxEnd - 1);
  let best = first;
  while (lo < hi) {
    const midRaw = Math.floor((lo + hi + 1) / 2);
    let mid = alignUtf8Down(data, midRaw);
    if (mid <= lo) mid = nextUtf8CodepointEnd(data, lo);
    if (mid > maxEnd) break;
    const candidate = buildPage(start, mid);
    if (candidate.serializedBytes <= effectiveRecallBudget) {
      best = candidate;
      lo = mid;
    } else {
      hi = alignUtf8Down(data, mid - 1);
    }
  }
  return { result: best.result, content: best.content };
}

// ==================== Top-Level Dispatcher ====================

/** Execute any of the 3 local deterministic `recall_context` modes with strict terminal page budget enforcement. */
export function executeRecallContext(params: {
  readonly conversationId: string;
  readonly args: RecallArguments;
  readonly rawMessages: readonly StoredMessage[];
  readonly activeView: CompactionViewRecord | null;
  readonly allViews?: readonly CompactionViewRecord[];
  readonly records?: ReadonlyMap<string, unknown>;
  readonly artifactsDir?: string;
  readonly effectiveRecallBudget?: number;
}): RecallExecutionOutcome {
  const {
    conversationId,
    args,
    rawMessages,
    activeView,
    allViews,
    records,
    artifactsDir,
    effectiveRecallBudget = DEFAULT_RECALL_MAX_PAGE_BYTES,
  } = params;

  if (args.mode === 'message_slice') {
    return executeRecallMessageSlice({
      conversationId,
      args,
      rawMessages,
      records,
      artifactsDir,
      effectiveRecallBudget,
    });
  }

  const { leaves, rangeById, maxCompactEndMsgIndex, msgByIndex } = buildBranchLeafTimeline({
    rawMessages,
    activeView,
    allViews,
  });

  if (args.mode === 'search') {
    return executeRecallSearch({
      conversationId,
      args,
      leaves,
      activeView,
      maxCompactEndMsgIndex,
      msgByIndex,
      records,
      effectiveRecallBudget,
    });
  }

  return executeRecallRange({
    args,
    leaves,
    rangeById,
    records,
    effectiveRecallBudget,
  });
}

// Re-export unit range type for callers importing from `recall.ts`.
export type { CompactionUnitRange };
