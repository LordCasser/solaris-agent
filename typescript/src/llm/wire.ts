/** Shared L2 wire layer: HTTP SSE opener, non-2xx / 2xx non-SSE / stream error envelope classification,
 *  dual byte ceilings, strict JSON frame parsing, idempotent tool identity merging, and generic SSE stream driver. */
import type { Provider, ProviderModel } from '../definitions/provider.js';
import {
  ModelError,
  type ModelErrorDetails,
  type UpstreamDiagnostic,
  type UpstreamRawError,
} from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject, parseStrictFiniteJson } from '../util/json.js';
import { postSseRequest } from './httpTransport.js';
import type { NormalizedProxyConfig } from './proxy.js';
import { FRAME_LIMIT, SseError, SseParser, type SseEvent } from './sse.js';
import {
  formatRawCause,
  MAX_RAW_BODY_BYTES,
  MAX_RAW_HEADER_BYTES,
  MAX_UPSTREAM_MESSAGE_BYTES,
  incompleteStreamDetails,
  invalidStreamError,
  parseRetryAfterMs,
  transportError,
  truncateRawUtf8Bytes,
  truncateUtf8Bytes,
  truncateUtf8BytesWithFlag,
} from './transportDiagnostics.js';
import type { ModelEvent, ModelPayload } from './types.js';

export { FRAME_LIMIT };

/** Sub-chunk size fed incrementally into `SseParser` so early events precede trailing overflows. */
export const STREAM_CHUNK = 8192;
/** Maximum distinct tool calls accepted in a single model response across all protocols. */
export const MAX_TOOL_CALLS = 64;
/** A 2xx body that is not SSE is classified from at most this many bytes. */
export const NON_SSE_LIMIT = 64 * 1024;
/** Non-2xx error bodies are sampled up to 64 KiB to inspect structured error envelopes safely. */
const NON_OK_ERROR_BODY_LIMIT = 64 * 1024;

const MIB = 1024 * 1024;
/** Semantic output is sized from the declaration and stays within 1–8 MiB. */
const SEMANTIC_FLOOR = MIB;
const SEMANTIC_CAP = 8 * MIB;
/** The transport carries framing overhead and stays within 4–64 MiB. */
const TRANSPORT_FLOOR = 4 * MIB;
const TRANSPORT_CAP = 64 * MIB;

/** Wire error tokens, consulted in `responseError` priority order (`context-overflow` -> `model-auth` ->
 *  `rate-limit` -> `transport` -> `model-error`). Shared across non-2xx, 2xx non-SSE, and SSE error frames. */
export const TOKEN_CLASSES: readonly (readonly [readonly string[], string, boolean])[] = [
  [['context_length_exceeded', 'context_overflow', 'model_context_window_exceeded'], 'context-overflow', false],
  [['authentication_error', 'permission_error', 'invalid_api_key', 'invalid_authentication', 'permission_denied', 'access_denied'], 'model-auth', false],
  [['rate_limit_exceeded', 'rate_limit_error', 'rate_limit', 'too_many_requests', 'insufficient_quota',
    'concurrency_limit', 'concurrency_limit_exceeded', 'concurrency_exceeded', 'too_many_concurrent_requests', 'concurrent_requests', 'request_concurrency_exceeded'], 'rate-limit', true],
  [['server_error', 'internal_error', 'internal_server_error', 'bad_gateway', 'service_unavailable', 'gateway_timeout', 'upstream_error', 'overloaded', 'overloaded_error', 'engine_overloaded'], 'transport', true],
  // Upstream uses `api_error` for a transient server fault and for a deterministic
  // content failure alike, so it stays out of the retryable transport bucket.
  [['api_error'], 'model-error', false],
];

/** A retained diagnostic token: a code shape, never prose, at most 64 chars (excludes `/`). */
const TOKEN_SHAPE = /^[A-Za-z0-9_.:-]{1,64}$/;

export function isRecord(value: unknown): value is Record<string, unknown> {
  return isJsonObject(value);
}

/** Accept finite non-negative safe integers (`0..=Number.MAX_SAFE_INTEGER`, incl. integer-valued `0.0`). */
export function safeNonNegInt(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) return undefined;
  return value === 0 ? 0 : value;
}

/** The one catalog entry that sends `wire`, when a direct call has no frozen id.
 *  Zero matches leave the output-cap fallback; two matches fail fast as `400 invalid-model`. */
export function uniqueWireEntry(provider: Provider, wire: string): ProviderModel | undefined {
  if (!Array.isArray(provider.models)) return undefined;
  let matched: ProviderModel | undefined;
  for (const entry of provider.models) {
    if ((entry.wireModelId ?? entry.id) !== wire) continue;
    if (matched !== undefined) throw new ServiceError('invalid-model', 400);
    matched = entry;
  }
  return matched;
}

export function ceilings(model: ProviderModel | undefined, payload: ModelPayload): { semantic: number; transport: number } {
  const tokens = model === undefined ? payload.maxOutputTokens : Math.min(model.maxOutputTokens, model.contextTokens);
  const semantic = Math.min(SEMANTIC_CAP, Math.max(SEMANTIC_FLOOR, tokens * 4));
  const transport = model?.streamByteLimit ?? Math.min(TRANSPORT_CAP, Math.max(TRANSPORT_FLOOR, semantic * 8));
  return { semantic, transport };
}

export const streamLimits = ceilings;

/** Count one decoded text fragment against the semantic ceiling, or refuse it. */
export function countSemantic(total: number, value: string, limit: number): number {
  const next = total + Buffer.byteLength(value, 'utf8');
  if (next > limit) throw new ModelError('model-output-too-large');
  return next;
}

/** Idempotently merge a tool call identity field (`id`, `itemId`, `callId`, or `name`):
 *  empty/null incoming is ignored; empty existing adopts incoming; equal values no-op;
 *  conflicting non-empty values reject with `invalid-stream` (`conflicting-tool-identity`). */
export function mergeToolIdentity(existing: string, incoming: string | null | undefined): string {
  if (incoming === undefined || incoming === null || incoming === '') return existing;
  if (existing === '') return incoming;
  if (existing === incoming) return existing;
  throw invalidStreamError('conflicting-tool-identity');
}

/** Parse one SSE `data` payload as a strict finite RFC 8259 JSON object. */
export function parseJsonObjectFrame(data: string): Record<string, unknown> {
  const parsed = parseStrictFiniteJson(data);
  if (!parsed.ok) {
    const bounded = truncateRawUtf8Bytes(data, MAX_RAW_BODY_BYTES);
    const raw: UpstreamRawError | undefined = bounded === undefined
      ? undefined
      : { body: bounded.text, truncated: bounded.truncated };
    throw invalidStreamError('malformed-json', raw);
  }
  if (!isRecord(parsed.value)) {
    const bounded = truncateRawUtf8Bytes(data, MAX_RAW_BODY_BYTES);
    const raw: UpstreamRawError | undefined = bounded === undefined
      ? undefined
      : {
          body: bounded.text,
          truncated: bounded.truncated,
          ...(!bounded.truncated ? { json: parsed.value } : {}),
        };
    throw invalidStreamError('non-object-frame', raw);
  }
  return parsed.value;
}

export type ExtractedErrorObject = {
  readonly obj: Record<string, unknown>;
  readonly isFlatEnvelope: boolean;
};

/** Extract the structured error object from a JSON object envelope:
 *  1. `body.error` object -> `{ obj: body.error, isFlatEnvelope: false }`
 *  2. `body.error` non-empty array with object `[0]` -> `{ obj: body.error[0], isFlatEnvelope: false }`
 *  3. `body.errors` non-empty array with object `[0]` (Cloudflare/aggregator) -> `{ obj: body.errors[0], isFlatEnvelope: false }`
 *  4. `body.type === 'error'` -> `{ obj: body, isFlatEnvelope: true }`
 *  5. Only when `allowFlatFallback` (non-2xx HTTP status): `{ obj: body, isFlatEnvelope: false }`
 *  Top-level arrays (e.g. Gemini `[{"error":...}]`) are intentionally NOT matched. */
export function extractErrorObject(body: unknown, allowFlatFallback: boolean): ExtractedErrorObject | undefined {
  if (!isRecord(body)) return undefined;
  if (isRecord(body.error)) return { obj: body.error, isFlatEnvelope: false };
  if (Array.isArray(body.error) && body.error.length > 0 && isRecord(body.error[0])) {
    return { obj: body.error[0], isFlatEnvelope: false };
  }
  if (Array.isArray(body.errors) && body.errors.length > 0 && isRecord(body.errors[0])) {
    return { obj: body.errors[0], isFlatEnvelope: false };
  }
  if (body.type === 'error') return { obj: body, isFlatEnvelope: true };
  if (allowFlatFallback) return { obj: body, isFlatEnvelope: false };
  return undefined;
}

/** Detect an SSE in-stream error frame.
 *  - Explicit structured error envelopes match `extractErrorObject(raw, false)`.
 *  - Truthy non-null non-object `raw.error` (e.g. `'text'`, `[]`, `42`, `true`) maps to `'bare'` (`model-error` zero details).
 *  - `raw.error` being `null`/`false`/`0`/`""` or `raw.errors` being `null`/`[]` is ignored unless `forceErrorEvent`. */
export function detectStreamErrorFrame(
  raw: Record<string, unknown>,
  forceErrorEvent = false,
): ExtractedErrorObject | 'bare' | undefined {
  const extracted = extractErrorObject(raw, false);
  if (extracted !== undefined) return extracted;
  if (Boolean(raw.error)) return 'bare';
  if (forceErrorEvent) return { obj: raw, isFlatEnvelope: raw.type === 'error' };
  return undefined;
}

/** An HTTP status carried in `error.code`, not a boolean or a free-form string. */
function statusNumber(value: unknown): number | undefined {
  const number = typeof value === 'number'
    ? value
    : typeof value === 'string' && /^[0-9]+$/.test(value)
      ? Number(value)
      : undefined;
  if (number === undefined || !Number.isInteger(number) || number < 100 || number > 599) return undefined;
  return number;
}

/** Bucket classification reading `[code, error_type, type]` in `TOKEN_CLASSES` priority order,
 *  skipping literal envelope shell `type === 'error'` when `isFlatEnvelope` is true. */
function tokenClass(
  error: Record<string, unknown>,
  isFlatEnvelope = false,
): { code: string; retryable: boolean } | undefined {
  const typeCandidate = isFlatEnvelope && error.type === 'error' ? undefined : error.type;
  const values = [error.code, error.error_type, typeCandidate];
  for (const [tokens, code, retryable] of TOKEN_CLASSES) {
    for (const value of values) {
      if (typeof value === 'string' && tokens.includes(value)) return { code, retryable };
    }
  }
  return undefined;
}

/** A failing status carried in `error.code`: 401/403/429/>=500, else `undefined`. */
function embeddedStatus(error: Record<string, unknown>): number | undefined {
  const embedded = statusNumber(error.code);
  if (embedded === 401 || embedded === 403 || embedded === 429) return embedded;
  return embedded !== undefined && embedded >= 500 ? embedded : undefined;
}

function isSafeUpstreamToken(value: unknown): value is string {
  return typeof value === 'string' && TOKEN_SHAPE.test(value);
}

function isAllAsciiDigits(value: string): boolean {
  return /^[0-9]+$/.test(value);
}

function toAsciiLowerCase(value: string): string {
  let out = '';
  let start = 0;
  for (let i = 0; i < value.length; i += 1) {
    const ch = value.charCodeAt(i);
    if (ch >= 0x41 && ch <= 0x5a) {
      out += value.slice(start, i) + String.fromCharCode(ch + 0x20);
      start = i + 1;
    }
  }
  return start === 0 ? value : out + value.slice(start);
}

function startsWithAsciiIgnoreCase(value: string, prefix: string): boolean {
  if (value.length < prefix.length) return false;
  for (let i = 0; i < prefix.length; i += 1) {
    let ch = value.charCodeAt(i);
    if (ch >= 0x41 && ch <= 0x5a) ch += 0x20;
    if (ch !== prefix.charCodeAt(i)) return false;
  }
  return true;
}

function utf8ValidPrefixLength(bytes: Uint8Array): number {
  let i = 0;
  const len = bytes.length;
  while (i < len) {
    const b0 = bytes[i]!;
    if (b0 <= 0x7f) {
      i += 1;
    } else if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= len) break;
      const b1 = bytes[i + 1]!;
      if ((b1 & 0xc0) !== 0x80) break;
      i += 2;
    } else if (b0 === 0xe0) {
      if (i + 2 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      if (b1 < 0xa0 || b1 > 0xbf || (b2 & 0xc0) !== 0x80) break;
      i += 3;
    } else if ((b0 >= 0xe1 && b0 <= 0xec) || b0 === 0xee || b0 === 0xef) {
      if (i + 2 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80) break;
      i += 3;
    } else if (b0 === 0xed) {
      if (i + 2 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      if (b1 < 0x80 || b1 > 0x9f || (b2 & 0xc0) !== 0x80) break;
      i += 3;
    } else if (b0 === 0xf0) {
      if (i + 3 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      const b3 = bytes[i + 3]!;
      if (b1 < 0x90 || b1 > 0xbf || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) break;
      i += 4;
    } else if (b0 >= 0xf1 && b0 <= 0xf3) {
      if (i + 3 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      const b3 = bytes[i + 3]!;
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) break;
      i += 4;
    } else if (b0 === 0xf4) {
      if (i + 3 >= len) break;
      const b1 = bytes[i + 1]!;
      const b2 = bytes[i + 2]!;
      const b3 = bytes[i + 3]!;
      if (b1 < 0x80 || b1 > 0x8f || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) break;
      i += 4;
    } else {
      break;
    }
  }
  return i;
}

function decodeValidUtf8Prefix(sample: Buffer): { readonly text: string; readonly complete: boolean } {
  try {
    return { text: new TextDecoder('utf-8', { fatal: true }).decode(sample), complete: true };
  } catch {
    const validLen = utf8ValidPrefixLength(sample);
    if (validLen === 0) return { text: '', complete: false };
    return {
      text: new TextDecoder('utf-8', { fatal: true }).decode(sample.subarray(0, validLen)),
      complete: false,
    };
  }
}

function contentTypeEssence(header: string | null): string {
  if (header === null) return '';
  const split = header.indexOf(';');
  return toAsciiLowerCase((split === -1 ? header : header.slice(0, split)).trim());
}

function isJsonLikeNonOkBody(contentType: string | null, decodedText: string): boolean {
  const essence = contentTypeEssence(contentType);
  if (essence === 'application/json' || essence.endsWith('+json')) return true;
  const trimmed = decodedText.trimStart();
  return trimmed.startsWith('{') || trimmed.startsWith('[');
}

function isHtmlNonOkBody(contentType: string | null, trimmedText: string): boolean {
  if (contentTypeEssence(contentType) === 'text/html') return true;
  return startsWithAsciiIgnoreCase(trimmedText, '<!doctype') || startsWithAsciiIgnoreCase(trimmedText, '<html');
}

function plainTextUpstream(decoded: string): UpstreamDiagnostic | undefined {
  const trimmed = decoded.trim();
  if (trimmed.length === 0) return undefined;
  if (startsWithAsciiIgnoreCase(trimmed, '<!doctype') || startsWithAsciiIgnoreCase(trimmed, '<html')) {
    return undefined;
  }
  const bounded = truncateUtf8BytesWithFlag(trimmed, MAX_UPSTREAM_MESSAGE_BYTES);
  if (bounded === undefined) return undefined;
  return {
    message: bounded.message,
    ...(bounded.truncated ? { truncated: true as const } : {}),
  };
}

/** Extract bounded `upstream` attribution from a parsed JSON error object:
 *  - `type`: `!isFlatEnvelope` checks `type` -> `error_type`; `isFlatEnvelope` skips shell `"error"` and checks
 *    `error_type` -> non-all-digits `code`.
 *  - `code`: non-all-digits string `code` matching `TOKEN_SHAPE` when distinct from `type`.
 *  - `message`: trimmed non-empty string `message` else `detail`, truncated at a UTF-8 codepoint boundary
 *    to `<= MAX_UPSTREAM_MESSAGE_BYTES` (4096 bytes) with zero SDK-side redaction. */
function extractUpstream(
  error: Record<string, unknown>,
  isFlatEnvelope = false,
): UpstreamDiagnostic | undefined {
  const upstream: UpstreamDiagnostic = {};
  if (!isFlatEnvelope) {
    if (isSafeUpstreamToken(error.type)) {
      upstream.type = error.type;
    } else if (isSafeUpstreamToken(error.error_type)) {
      upstream.type = error.error_type;
    }
  } else {
    if (isSafeUpstreamToken(error.error_type)) {
      upstream.type = error.error_type;
    } else if (isSafeUpstreamToken(error.code) && !isAllAsciiDigits(error.code)) {
      upstream.type = error.code;
    }
  }
  if (
    isSafeUpstreamToken(error.code)
    && !isAllAsciiDigits(error.code)
    && error.code !== upstream.type
  ) {
    upstream.code = error.code;
  }
  const rawMessage = typeof error.message === 'string' && error.message.trim().length > 0
    ? error.message
    : typeof error.detail === 'string' && error.detail.trim().length > 0
      ? error.detail
      : undefined;
  if (rawMessage !== undefined) {
    const bounded = truncateUtf8BytesWithFlag(rawMessage, MAX_UPSTREAM_MESSAGE_BYTES);
    if (bounded !== undefined) {
      upstream.message = bounded.message;
      if (bounded.truncated) upstream.truncated = true;
    }
  }
  return Object.keys(upstream).length > 0 ? upstream : undefined;
}

function isContextOverflowCode(code: string | undefined): boolean {
  return (
    code === 'context_length_exceeded'
    || code === 'context_overflow'
    || code === 'model_context_window_exceeded'
  );
}

const GENERIC_OVERFLOW_ERROR_TOKENS: ReadonlySet<string> = new Set([
  'invalid_request_error',
  'invalid_request',
  'request_too_large',
  'bad_request',
  'api_error',
]);

const OVERFLOW_HIGH_CONFIDENCE_PHRASES: readonly string[] = [
  'context length exceeded',
  'maximum context length',
  'prompt is too long',
  'exceeds the context window',
  'exceeds context limit',
  'exceed context limit',
  'context window exceeded',
  'input is too long',
];

const OVERFLOW_SIZE_GUARDED_PHRASES: readonly string[] = [
  'request exceeds the maximum size',
  'request size exceeds',
];

const OVERFLOW_GUARDED_PHRASES: readonly string[] = [
  'too many tokens',
  'token limit exceeded',
  'request too large',
];

const OVERFLOW_EXCLUSION_TOKENS: readonly string[] = [
  'per minute',
  'tpm',
  'rpm',
  'daily',
  'quota',
  'max_tokens',
  'max_output_tokens',
  'max_completion_tokens',
];

function matchesContextOverflowPhrase(message: string): boolean {
  const lower = toAsciiLowerCase(message);
  for (const exclusion of OVERFLOW_EXCLUSION_TOKENS) {
    if (lower.includes(exclusion)) return false;
  }
  for (const phrase of OVERFLOW_HIGH_CONFIDENCE_PHRASES) {
    if (lower.includes(phrase)) return true;
  }
  if (lower.includes(' tokens >') && (lower.includes('maximum') || lower.includes('limit'))) {
    return true;
  }
  for (const phrase of OVERFLOW_SIZE_GUARDED_PHRASES) {
    if (
      lower.includes(phrase)
      && (lower.includes('token') || lower.includes('context') || lower.includes('prompt'))
    ) {
      return true;
    }
  }
  for (const phrase of OVERFLOW_GUARDED_PHRASES) {
    if (lower.includes(phrase)) return true;
  }
  return false;
}

/** In-memory context-overflow message classifier with ASCII case-insensitive token matching
 *  and strict rejection of non-400/413 numeric JSON `code` values. */
function isContextOverflowMessage(error: Record<string, unknown>, isFlatEnvelope: boolean): boolean {
  if (typeof error.message !== 'string' || error.message.length === 0) return false;
  if (embeddedStatus(error) !== undefined) return false;
  if (
    typeof error.code === 'number'
    && (!Number.isInteger(error.code) || (error.code !== 400 && error.code !== 413))
  ) {
    return false;
  }
  const typeCandidate = isFlatEnvelope && error.type === 'error' ? undefined : error.type;
  for (const candidate of [error.code, error.error_type, typeCandidate]) {
    if (typeof candidate !== 'string' || candidate.length === 0) continue;
    if (candidate === '400' || candidate === '413') continue;
    if (!GENERIC_OVERFLOW_ERROR_TOKENS.has(toAsciiLowerCase(candidate))) return false;
  }
  return matchesContextOverflowPhrase(error.message);
}

export function responseError(status: number, code: string | undefined): ModelError {
  if (status === 407) return new ModelError('invalid-request', false, 0);
  if (isContextOverflowCode(code)) return new ModelError('context-overflow', false, 0);
  if (status === 401 || status === 403) return new ModelError('model-auth', false, 0);
  if (status === 429) return new ModelError('rate-limit', true, 0);
  if (status >= 500) return new ModelError('transport', true, 0);
  return new ModelError('invalid-request', false, 0);
}

/** Classify a real non-2xx HTTP response with `Retry-After` (429/503/529) and bounded diagnostics. */
export function httpResponseError(
  status: number,
  code: string | undefined,
  started: number,
  rawRetryAfter: string | null,
  upstream?: UpstreamDiagnostic,
  raw?: UpstreamRawError,
): ModelError {
  if (status === 407) return new ModelError('invalid-request', false, 0, undefined, raw ?? { httpStatus: 407 });
  if (isContextOverflowCode(code)) {
    const details: ModelErrorDetails = {
      ...(status === 400 || status === 413 ? { status } : {}),
      ...(upstream === undefined ? {} : { upstream }),
    };
    return new ModelError('context-overflow', false, 0, Object.keys(details).length > 0 ? details : undefined, raw);
  }
  if (status === 401 || status === 403) {
    const details: ModelErrorDetails = {
      status,
      ...(upstream === undefined ? {} : { upstream }),
    };
    return new ModelError('model-auth', false, 0, details, raw);
  }
  if (status === 429) {
    const retryAfterMs = parseRetryAfterMs(rawRetryAfter);
    const details: ModelErrorDetails = {
      status: 429,
      ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
      ...(upstream === undefined ? {} : { upstream }),
    };
    return new ModelError('rate-limit', true, retryAfterMs ?? 0, details, raw);
  }
  if (status >= 500) {
    const retryAfterMs = status === 503 || status === 529 ? parseRetryAfterMs(rawRetryAfter) : undefined;
    return transportError('http-response-5xx', started, { status, upstream }, retryAfterMs ?? 0, raw);
  }
  const details: ModelErrorDetails = {
    ...(status >= 400 && status <= 499 ? { status } : {}),
    ...(upstream === undefined ? {} : { upstream }),
  };
  return new ModelError('invalid-request', false, 0, Object.keys(details).length > 0 ? details : undefined, raw);
}

/** Build a retryable `incomplete-stream` `ModelError` with bounded `{ elapsedMs, bytes? }`. */
export function incompleteStreamError(started: number, bytes?: number, raw?: UpstreamRawError): ModelError {
  return new ModelError('incomplete-stream', true, 0, incompleteStreamDetails(started, bytes), raw);
}

function fromErrorObject(
  status: number,
  error: Record<string, unknown>,
  isFlatEnvelope: boolean,
  started: number,
  bytes: number,
  raw?: UpstreamRawError,
): ModelError {
  const upstream = extractUpstream(error, isFlatEnvelope);
  const upstreamDetails = upstream !== undefined ? { upstream } : undefined;
  const placed = tokenClass(error, isFlatEnvelope);
  if (placed && placed.code !== 'model-error') {
    if (placed.code === 'transport') {
      return transportError('non-sse-error-token', started, { bytes, upstream }, 0, raw);
    }
    return new ModelError(placed.code, placed.retryable, 0, upstreamDetails, raw);
  }
  if (!placed) {
    const embedded = embeddedStatus(error);
    if (embedded !== undefined) {
      const failure = responseError(embedded, undefined);
      if (failure.code === 'transport') {
        return transportError('non-sse-embedded-status', started, { bytes, status: embedded, upstream }, 0, raw);
      }
      return new ModelError(
        failure.code,
        failure.retryable,
        0,
        { status: embedded, ...(upstream === undefined ? {} : { upstream }) },
        raw,
      );
    }
  }
  if (isContextOverflowMessage(error, isFlatEnvelope)) {
    return new ModelError('context-overflow', false, 0, upstreamDetails, raw);
  }
  if (placed) {
    return new ModelError(placed.code, placed.retryable, 0, upstreamDetails, raw);
  }
  const fallback = responseError(status, undefined);
  return new ModelError(fallback.code, fallback.retryable, 0, upstreamDetails, raw);
}

function isProviderProtocolErrorToken(error: Record<string, unknown>, isFlatEnvelope: boolean): boolean {
  const typeCandidate = isFlatEnvelope && error.type === 'error' ? undefined : error.type;
  return error.code === 'provider_protocol_error'
    || error.error_type === 'provider_protocol_error'
    || typeCandidate === 'provider_protocol_error';
}

/** Classify one stream error object (or bare non-object truthy `error` value). */
export function streamError(
  value: unknown,
  started: number,
  bytes: number,
  isFlatEnvelope = false,
  raw?: UpstreamRawError,
): ModelError {
  if (!isRecord(value)) return new ModelError('model-error', false, 0, undefined, raw);
  const upstream = extractUpstream(value, isFlatEnvelope);
  const upstreamDetails = upstream !== undefined ? { upstream } : undefined;
  const placed = tokenClass(value, isFlatEnvelope);
  if (placed && placed.code !== 'model-error') {
    if (placed.code === 'transport') {
      return transportError('sse-error-token', started, { bytes, upstream }, 0, raw);
    }
    return new ModelError(placed.code, placed.retryable, 0, upstreamDetails, raw);
  }
  if (!placed) {
    const embedded = embeddedStatus(value);
    if (embedded !== undefined) {
      const failure = responseError(embedded, undefined);
      if (failure.code === 'transport') {
        return transportError('sse-embedded-status', started, { bytes, status: embedded, upstream }, 0, raw);
      }
      return new ModelError(
        failure.code,
        failure.retryable,
        0,
        { status: embedded, ...(upstream === undefined ? {} : { upstream }) },
        raw,
      );
    }
  }
  if (isContextOverflowMessage(value, isFlatEnvelope)) {
    return new ModelError('context-overflow', false, 0, upstreamDetails, raw);
  }
  if (placed) {
    return new ModelError(placed.code, placed.retryable, 0, upstreamDetails, raw);
  }
  if (isProviderProtocolErrorToken(value, isFlatEnvelope)) {
    return transportError('sse-error-token', started, { bytes, upstream }, 0, raw);
  }
  return new ModelError('model-error', false, 0, upstreamDetails, raw);
}

function boundedText(sample: Buffer, truncated: boolean): string | undefined {
  const decode = (bytes: Buffer) => new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes);
  try { return decode(sample); }
  catch {
    if (!truncated) return undefined;
    for (const drop of [1, 2, 3]) {
      if (sample.length <= drop) return undefined;
      try { return decode(sample.subarray(0, sample.length - drop)); } catch { /* A cut may be deeper than one character. */ }
    }
    return undefined;
  }
}

/** The first complete JSON object at byte 0 with no leading whitespace (bytes after it ignored). */
function firstJsonObject(text: string | undefined): Record<string, unknown> | undefined {
  if (text === undefined || text[0] !== '{') return undefined;
  let depth = 0;
  let inString = false;
  for (let index = 0; index < text.length; index += 1) {
    const char = text[index];
    if (inString) {
      if (char === '\\') index += 1;
      else if (char === '"') inString = false;
      continue;
    }
    if (char === '"') inString = true;
    else if (char === '{' || char === '[') depth += 1;
    else if (char === '}' || char === ']') {
      depth -= 1;
      if (depth !== 0) continue;
      try {
        const value: unknown = JSON.parse(text.slice(0, index + 1));
        return isRecord(value) ? value : undefined;
      } catch { return undefined; }
    }
  }
  return undefined;
}

/** Strict `Content-Type` essence check before first `;` parameter. */
export function eventStreamType(header: string | null): boolean {
  if (header === null) return false;
  const split = header.indexOf(';');
  const essence = (split === -1 ? header : header.slice(0, split)).trim().toLowerCase();
  return essence === 'text/event-stream';
}

function nonSseDiagnosticCode(parsed: Record<string, unknown> | undefined): string | undefined {
  if (parsed === undefined) return undefined;
  const candidates: unknown[] = [];
  if (typeof parsed.error === 'string') candidates.push(parsed.error);
  candidates.push(parsed.code);
  for (const item of candidates) {
    if (typeof item === 'string' && TOKEN_SHAPE.test(item)) return item;
  }
  return undefined;
}

const RAW_REQUEST_ID_HEADERS = [
  'x-request-id',
  'request-id',
  'openai-request-id',
  'anthropic-request-id',
  'cf-ray',
] as const;

type RawResponseHeaders = {
  readonly contentType?: string;
  readonly retryAfter?: string;
  readonly requestId?: string;
};

function extractRawResponseHeaders(response: Response, includeRetryAfter: boolean): RawResponseHeaders {
  const rawCt = response.headers.get('content-type');
  const contentType = rawCt !== null ? truncateUtf8Bytes(rawCt, MAX_RAW_HEADER_BYTES) : undefined;
  const rawRa = includeRetryAfter ? response.headers.get('retry-after') : null;
  const retryAfter = rawRa !== null ? truncateUtf8Bytes(rawRa, MAX_RAW_HEADER_BYTES) : undefined;
  let requestId: string | undefined;
  for (const name of RAW_REQUEST_ID_HEADERS) {
    const value = response.headers.get(name);
    if (value !== null) {
      const bounded = truncateUtf8Bytes(value, MAX_RAW_HEADER_BYTES);
      if (bounded !== undefined) {
        requestId = bounded;
        break;
      }
    }
  }
  return {
    ...(contentType === undefined ? {} : { contentType }),
    ...(retryAfter === undefined ? {} : { retryAfter }),
    ...(requestId === undefined ? {} : { requestId }),
  };
}

function buildSseFrameRaw(
  httpStatus: number,
  headers: RawResponseHeaders,
  sseData: string | undefined,
  preParsedJson?: unknown,
): UpstreamRawError {
  let body: string | undefined;
  let truncated = false;
  let hasJson = false;
  let jsonVal: unknown;
  if (sseData !== undefined && sseData.length > 0) {
    const bounded = truncateRawUtf8Bytes(sseData, MAX_RAW_BODY_BYTES);
    if (bounded !== undefined) {
      body = bounded.text;
      truncated = bounded.truncated;
      if (!bounded.truncated) {
        if (preParsedJson !== undefined) {
          hasJson = true;
          jsonVal = preParsedJson;
        } else {
          const parsed = parseStrictFiniteJson(sseData);
          if (parsed.ok) {
            hasJson = true;
            jsonVal = parsed.value;
          }
        }
      }
    }
  }
  return {
    httpStatus,
    ...headers,
    ...(body === undefined ? {} : { body, truncated }),
    ...(hasJson ? { json: jsonVal } : {}),
  };
}

/** Classify a 2xx body that is not `text/event-stream` from its bounded error envelope (strict byte-0 `{`,
 *  64 KiB cap, no flat fallback, no non-streaming JSON fallback). */
export function nonSseError(
  status: number,
  sample: Buffer,
  truncated: boolean,
  started: number,
  bytes: number,
  headers?: RawResponseHeaders,
): ModelError {
  const parsed = firstJsonObject(boundedText(sample, truncated));
  const decodedRaw = sample.length > 0 ? decodeValidUtf8Prefix(sample) : { text: '', complete: true };
  let hasRawJson = false;
  let rawJson: unknown;
  if (!truncated && decodedRaw.complete && decodedRaw.text.length > 0) {
    const candidate = decodedRaw.text.charCodeAt(0) === 0xfeff ? decodedRaw.text.slice(1) : decodedRaw.text;
    try {
      rawJson = JSON.parse(candidate);
      hasRawJson = true;
    } catch {
      hasRawJson = false;
    }
  }
  const raw: UpstreamRawError = {
    httpStatus: status,
    ...(headers ?? {}),
    ...(decodedRaw.text.length > 0 ? { body: decodedRaw.text, truncated } : {}),
    ...(hasRawJson ? { json: rawJson } : {}),
  };
  const extracted = extractErrorObject(parsed, false);
  if (extracted !== undefined) {
    return fromErrorObject(status, extracted.obj, extracted.isFlatEnvelope, started, bytes, raw);
  }
  const diagCode = nonSseDiagnosticCode(parsed);
  const details: ModelErrorDetails | undefined = status >= 200 && status <= 299
    ? { status, ...(diagCode === undefined ? {} : { code: diagCode }) }
    : undefined;
  return new ModelError('invalid-stream', false, 0, details, raw);
}

/** Read at most `NON_SSE_LIMIT` (64 KiB) of a 2xx non-SSE body, checking one extra byte for truncation. */
export async function boundedBody(
  response: Response,
): Promise<{ sample: Buffer; truncated: boolean; bytes: number }> {
  const reader = response.body?.getReader();
  if (!reader) return { sample: Buffer.alloc(0), truncated: false, bytes: 0 };
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    while (total <= NON_SSE_LIMIT) {
      const chunk = await reader.read();
      if (chunk.done) break;
      chunks.push(Buffer.from(chunk.value.subarray(0, NON_SSE_LIMIT + 1 - total)));
      total += chunk.value.byteLength;
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  const body = Buffer.concat(chunks);
  return { sample: body.subarray(0, NON_SSE_LIMIT), truncated: body.length > NON_SSE_LIMIT, bytes: total };
}

/** Read up to `limit` bytes of a non-2xx error body in a loop (tolerates multi-chunk TCP splits).
 *  Returns `{ sample, truncated }` when non-empty, or `undefined` when empty. */
async function readBoundedNonOkBody(
  response: Response,
  limit: number,
): Promise<{ readonly sample: Buffer; readonly truncated: boolean } | undefined> {
  const reader = response.body?.getReader();
  if (!reader) return undefined;
  const chunks: Buffer[] = [];
  let total = 0;
  try {
    while (total <= limit) {
      const chunk = await reader.read();
      if (chunk.done) break;
      const take = Math.min(chunk.value.byteLength, limit + 1 - total);
      if (take > 0) chunks.push(Buffer.from(chunk.value.subarray(0, take)));
      total += chunk.value.byteLength;
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
  if (total === 0) return undefined;
  const body = Buffer.concat(chunks);
  return { sample: body.subarray(0, limit), truncated: body.length > limit };
}

function extractNonOkErrorCode(
  obj: Record<string, unknown>,
  isFlatEnvelope: boolean,
  status: number,
): string | undefined {
  const placed = tokenClass(obj, isFlatEnvelope);
  if (placed?.code === 'context-overflow') return 'context_overflow';
  if (
    (status === 400 || status === 413)
    && (placed === undefined || placed.code === 'model-error')
    && isContextOverflowMessage(obj, isFlatEnvelope)
  ) {
    return 'context_overflow';
  }
  const typeCandidate = isFlatEnvelope && obj.type === 'error' ? undefined : obj.type;
  for (const candidate of [obj.code, obj.error_type, typeCandidate]) {
    if (typeof candidate === 'string' && candidate.length > 0) return candidate;
  }
  return undefined;
}

export type OpenSseRequestOptions = {
  readonly url: URL;
  readonly headers: ReadonlyArray<readonly [string, string]>;
  readonly body: string;
  readonly signal: AbortSignal;
  readonly proxyConfig?: NormalizedProxyConfig;
  readonly onTransportConfirmed?: () => void;
};

/** Send one streaming HTTP POST and fail closed on send error, non-2xx (with `407` fast-return and
 *  `429`/`503`/`529` `Retry-After`), 2xx non-SSE, or missing body before confirming transport. */
export async function openSseResponse(
  options: OpenSseRequestOptions,
): Promise<{ readonly response: Response; readonly started: number }> {
  const started = Date.now();
  let response: Response;
  try {
    response = await postSseRequest(options.url, {
      signal: options.signal,
      headers: [...options.headers],
      body: options.body,
    }, options.proxyConfig);
  } catch (err) {
    options.signal.throwIfAborted();
    const cause = formatRawCause(err);
    throw transportError('send-exception', started, undefined, 0, cause === undefined ? undefined : { cause });
  }

  if (!response.ok) {
    if (response.status === 407) {
      await response.body?.cancel().catch(() => undefined);
      throw httpResponseError(407, undefined, started, null, undefined, { httpStatus: 407 });
    }
    const rawHeaders = extractRawResponseHeaders(response, true);
    const rawRetryAfter = response.status === 429 || response.status === 503 || response.status === 529
      ? response.headers.get('retry-after')
      : null;
    let code: string | undefined;
    let upstream: UpstreamDiagnostic | undefined;
    let rawBody: string | undefined;
    let rawTruncated = false;
    let rawJsonParsed = false;
    let rawJsonVal: unknown;
    try {
      const sampled = await readBoundedNonOkBody(response, NON_OK_ERROR_BODY_LIMIT);
      if (sampled !== undefined) {
        const decoded = decodeValidUtf8Prefix(sampled.sample);
        if (decoded.text.length > 0) {
          rawBody = decoded.text;
          rawTruncated = sampled.truncated;
          let parsed: unknown;
          let parsedOk = false;
          if (!sampled.truncated && decoded.complete) {
            try {
              parsed = JSON.parse(decoded.text);
              parsedOk = true;
            } catch {
              parsedOk = false;
            }
          }
          if (parsedOk) {
            rawJsonParsed = true;
            rawJsonVal = parsed;
            const extracted = extractErrorObject(parsed, true);
            if (extracted !== undefined) {
              code = extractNonOkErrorCode(extracted.obj, extracted.isFlatEnvelope, response.status);
              upstream = extractUpstream(extracted.obj, extracted.isFlatEnvelope);
            }
          } else {
            const contentType = response.headers.get('content-type');
            if (!isJsonLikeNonOkBody(contentType, decoded.text)) {
              const trimmed = decoded.text.trim();
              if (trimmed.length > 0 && !isHtmlNonOkBody(contentType, trimmed)) {
                if (
                  (response.status === 400 || response.status === 413)
                  && matchesContextOverflowPhrase(trimmed)
                ) {
                  code = 'context_overflow';
                }
                upstream = plainTextUpstream(trimmed);
              }
            }
          }
        }
      }
    } catch { /* HTTP status determines safe error classification. */ }
    const raw: UpstreamRawError = {
      httpStatus: response.status,
      ...rawHeaders,
      ...(rawBody === undefined ? {} : { body: rawBody, truncated: rawTruncated }),
      ...(rawJsonParsed ? { json: rawJsonVal } : {}),
    };
    throw httpResponseError(response.status, code, started, rawRetryAfter, upstream, raw);
  }

  if (!eventStreamType(response.headers.get('content-type'))) {
    const nonSseHeaders = extractRawResponseHeaders(response, true);
    let bodySample: { sample: Buffer; truncated: boolean; bytes: number };
    try {
      bodySample = await boundedBody(response);
    } catch (err) {
      options.signal.throwIfAborted();
      const cause = formatRawCause(err);
      const raw: UpstreamRawError = {
        httpStatus: response.status,
        ...nonSseHeaders,
        ...(cause === undefined ? {} : { cause }),
      };
      throw transportError('stream-read-exception', started, undefined, 0, raw);
    }
    throw nonSseError(response.status, bodySample.sample, bodySample.truncated, started, bodySample.bytes, nonSseHeaders);
  }

  if (!response.body) {
    const headers = extractRawResponseHeaders(response, false);
    throw invalidStreamError('missing-response-body', { httpStatus: response.status, ...headers });
  }

  try {
    options.signal.throwIfAborted();
    options.onTransportConfirmed?.();
  } catch (error) {
    await response.body.cancel().catch(() => undefined);
    throw error;
  }

  return { response, started };
}

/** Pure decoder error signaling premature termination / missing terminal state (translated with `{ elapsedMs, bytes }` by `runSseStream`). */
export class DecoderIncompleteStreamError extends Error {
  constructor() {
    super('incomplete-stream');
    this.name = 'DecoderIncompleteStreamError';
  }
}

/** Pure decoder error carrying an in-stream error envelope (translated with `{ started, bytes }` by `runSseStream`). */
export class DecoderStreamError extends Error {
  constructor(readonly error: ExtractedErrorObject | 'bare', readonly rawFrame?: unknown) {
    super('stream-error');
    this.name = 'DecoderStreamError';
  }
}

/** Pure decoder error for OpenAI Responses `response.failed` / `status: 'failed'` (falls back to `response_failed`). */
export class DecoderResponseFailedError extends Error {
  constructor(readonly error?: ExtractedErrorObject, readonly rawFrame?: unknown) {
    super('response-failed');
    this.name = 'DecoderResponseFailedError';
  }
}

/** Pure synchronous protocol state-machine decoder contract.
 *  Decoders NEVER emit `{ type: 'result' }` from `push()`; the unique final `result` is emitted exclusively by `finish()`. */
export interface StreamDecoder {
  push(sse: SseEvent): Generator<ModelEvent, void, void>;
  finish(): Extract<ModelEvent, { type: 'result' }>;
}

function translateSseError(
  err: SseError,
  started: number,
  bytes: number,
  httpStatus: number,
  headers: RawResponseHeaders,
): ModelError {
  if (err.kind === 'invalid-utf8') {
    const cause = formatRawCause(err);
    return transportError('stream-read-exception', started, { bytes }, 0, {
      httpStatus,
      ...headers,
      ...(cause === undefined ? {} : { cause }),
    });
  }
  return new ModelError('model-stream-too-large', false, 0, undefined, { httpStatus, ...headers });
}

function translateDecoderStreamError(
  err: DecoderStreamError,
  started: number,
  bytes: number,
  raw: UpstreamRawError,
): ModelError {
  if (err.error === 'bare') {
    return new ModelError('model-error', false, 0, undefined, raw);
  }
  return streamError(err.error.obj, started, bytes, err.error.isFlatEnvelope, raw);
}

function translateDecoderResponseFailedError(
  err: DecoderResponseFailedError,
  started: number,
  bytes: number,
  raw: UpstreamRawError,
): ModelError {
  if (err.error !== undefined) {
    return streamError(err.error.obj, started, bytes, err.error.isFlatEnvelope, raw);
  }
  return new ModelError('model-error', false, 0, { upstream: { type: 'response_failed' } }, raw);
}

/** Drive a confirmed SSE HTTP `Response` through bounded `STREAM_CHUNK` sub-chunks into `SseParser`
 *  and the pure protocol `StreamDecoder`, translating pure errors with `{ elapsedMs, bytes }` and
 *  deferring final `result` emission until EOF `decoder.finish()`. */
export async function* runSseStream(
  response: Response,
  streamLimit: number,
  decoder: StreamDecoder,
  signal: AbortSignal,
  started: number,
): AsyncGenerator<ModelEvent> {
  const reader = response.body!.getReader();
  const parser = new SseParser(streamLimit, FRAME_LIMIT);
  const sseHttpStatus = response.status;
  const sseHeaders = extractRawResponseHeaders(response, false);
  let currentSseData: string | undefined;

  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      const buf = chunk.value;
      for (let offset = 0; offset < buf.byteLength; offset += STREAM_CHUNK) {
        const subChunk = offset === 0 && buf.byteLength <= STREAM_CHUNK
          ? buf
          : buf.subarray(offset, Math.min(offset + STREAM_CHUNK, buf.byteLength));
        let sseEvents: SseEvent[];
        try {
          sseEvents = parser.push(subChunk);
        } catch (err) {
          if (err instanceof SseError) {
            throw translateSseError(err, started, parser.bytes, sseHttpStatus, sseHeaders);
          }
          throw err;
        }
        for (const sse of sseEvents) {
          currentSseData = sse.data;
          for (const event of decoder.push(sse)) {
            yield event;
          }
        }
      }
    }

    let finished;
    try {
      finished = parser.finish();
    } catch (err) {
      if (err instanceof SseError) {
        throw translateSseError(err, started, parser.bytes, sseHttpStatus, sseHeaders);
      }
      throw err;
    }

    if (finished.truncatedTail) {
      throw incompleteStreamError(started, parser.bytes, { httpStatus: sseHttpStatus, ...sseHeaders });
    }
    if (finished.trailingEvent !== undefined) {
      currentSseData = finished.trailingEvent.data;
      for (const event of decoder.push(finished.trailingEvent)) {
        yield event;
      }
    }
    currentSseData = undefined;
    yield decoder.finish();
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof DecoderIncompleteStreamError) {
      throw incompleteStreamError(started, parser.bytes, { httpStatus: sseHttpStatus, ...sseHeaders });
    }
    if (error instanceof DecoderStreamError) {
      const raw = buildSseFrameRaw(sseHttpStatus, sseHeaders, currentSseData, error.rawFrame);
      throw translateDecoderStreamError(error, started, parser.bytes, raw);
    }
    if (error instanceof DecoderResponseFailedError) {
      const raw = buildSseFrameRaw(sseHttpStatus, sseHeaders, currentSseData, error.rawFrame);
      throw translateDecoderResponseFailedError(error, started, parser.bytes, raw);
    }
    if (error instanceof ModelError) {
      if (error.raw !== undefined) {
        if (error.raw.httpStatus === undefined) {
          throw new ModelError(
            error.code,
            error.retryable,
            error.retryAfterMs,
            error.details,
            { httpStatus: sseHttpStatus, ...sseHeaders, ...error.raw },
          );
        }
        throw error;
      }
      const raw = buildSseFrameRaw(sseHttpStatus, sseHeaders, currentSseData);
      throw new ModelError(error.code, error.retryable, error.retryAfterMs, error.details, raw);
    }
    const cause = formatRawCause(error);
    throw transportError('stream-read-exception', started, { bytes: parser.bytes }, 0, {
      httpStatus: sseHttpStatus,
      ...sseHeaders,
      ...(cause === undefined ? {} : { cause }),
    });
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}
