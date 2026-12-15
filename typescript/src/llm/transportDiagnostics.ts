/** In-process bounded attribution, HTTP `Retry-After` parsing, and code-keyed diagnostics allowlist.
 *
 *  The protocol collapses several causes onto one code. Each cause builds a
 *  bounded diagnostic attached onto `ModelError.details`.
 *
 *  The default sink is a no-op (never writes raw bytes to `stderr` / `fd 2` so
 *  full-screen TUI applications and structured host logs remain unpolluted).
 *  `installTransportDiagnostics` installs an optional test sink; `null` restores
 *  the default no-op. Neither helper is exported from the package root. */
import {
  INVALID_STREAM_REASONS,
  INVALID_STREAM_REASON_SET,
  ModelError,
  TRANSPORT_SOURCES,
  type InvalidStreamReason,
  type ModelErrorDetails,
  type TransportDiagnostic,
  type TransportSource,
  type UpstreamDiagnostic,
  type UpstreamRawError,
} from '../errors/modelError.js';
import { isJsonObject } from '../util/json.js';
import { epochMs, now } from '../util/time.js';

export {
  INVALID_STREAM_REASONS,
  INVALID_STREAM_REASON_SET,
  TRANSPORT_SOURCES,
  type InvalidStreamReason,
  type TransportDiagnostic,
  type TransportSource,
  type UpstreamDiagnostic,
};

/** `status` is a real HTTP 5xx or a number embedded in an error object, never both names. */
const STATUS_SOURCES: ReadonlySet<TransportSource> = new Set([
  'http-response-5xx',
  'sse-embedded-status',
  'non-sse-embedded-status',
]);

export type TransportDiagnosticSink = (event: TransportDiagnostic) => void;

export const MAX_DIAGNOSTIC_ELAPSED_MS = 86_400_000;
/** The protocol's own transport ceiling. A runaway counter cannot inflate the event. */
export const MAX_DIAGNOSTIC_BYTES = 64 * 1024 * 1024;
export const MAX_RETRY_AFTER_MS = 300_000;
/** Deterministic UTF-8 byte ceiling for retained `upstream.message` diagnostics (4 KiB, zero SDK redaction). */
export const MAX_UPSTREAM_MESSAGE_BYTES = 4096;
/** Bounded UTF-8 ceiling for retained raw upstream response header values (`contentType`/`retryAfter`/`requestId`). */
export const MAX_RAW_HEADER_BYTES = 256;
/** Bounded UTF-8 ceiling for retained raw upstream error body or SSE frame text (64 KiB, zero SDK redaction). */
export const MAX_RAW_BODY_BYTES = 64 * 1024;
/** Bounded UTF-8 ceiling for scrubbed underlying transport/stream error cause strings (4 KiB). */
export const MAX_RAW_CAUSE_BYTES = 4096;

/** Truncate raw text to at most `maxBytes` UTF-8 bytes on a valid UTF-8 codepoint boundary WITHOUT trimming
 *  whitespace or performing SDK-side content redaction. */
export function truncateRawUtf8Bytes(
  text: string,
  maxBytes = MAX_RAW_BODY_BYTES,
): { readonly text: string; readonly truncated: boolean } | undefined {
  if (text.length === 0 || maxBytes <= 0) return undefined;
  const data = Buffer.from(text, 'utf8');
  if (data.length <= maxBytes) {
    return { text: data.toString('utf8'), truncated: false };
  }
  let end = maxBytes;
  while (end > 0 && (data[end]! & 0xc0) === 0x80) end -= 1;
  if (end === 0) return undefined;
  return { text: data.subarray(0, end).toString('utf8'), truncated: true };
}

function isUrlAuthorityTerminator(ch: string): boolean {
  switch (ch) {
    case '/':
    case '?':
    case '#':
    case '"':
    case "'":
    case ',':
    case ';':
    case ')':
    case '<':
    case '>':
      return true;
    default:
      return /\s/.test(ch);
  }
}

/** Scrub any URL userinfo credentials (`://userinfo@` -> `://***@`) so proxy credentials never leak in `raw.cause`.
 *
 *  Scans each `://` authority segment linearly until the earliest delimiter (`/`, `?`, `#`, `"`, `'`, `,`, `;`, `)`,
 *  `<`, `>`, whitespace, or next `://`) and replaces up to the LAST `@` inside that authority with `***`, so
 *  unencoded `@` in passwords are scrubbed completely while IPv6 literals and `@` in paths/queries/fragments stay intact. */
export function scrubUrlCredentials(text: string): string {
  let schemeIdx = text.indexOf('://');
  if (schemeIdx === -1) return text;

  let out = '';
  let cursor = 0;

  while (schemeIdx !== -1) {
    const authStart = schemeIdx + 3;
    const nextSchemeIdx = text.indexOf('://', authStart);
    const limit = nextSchemeIdx === -1 ? text.length : nextSchemeIdx;
    let authEnd = authStart;
    let lastAt = -1;
    while (authEnd < limit) {
      const ch = text[authEnd]!;
      if (ch === '@') {
        lastAt = authEnd;
      } else if (isUrlAuthorityTerminator(ch)) {
        break;
      }
      authEnd += 1;
    }

    if (lastAt >= authStart) {
      out += text.slice(cursor, authStart);
      out += '***';
      out += text.slice(lastAt, authEnd);
      cursor = authEnd;
    }

    schemeIdx = nextSchemeIdx;
  }

  if (cursor === 0) return text;
  out += text.slice(cursor);
  return out;
}

function describeSingleCause(err: unknown): string {
  if (typeof err === 'string') return err;
  if (err instanceof Error) {
    const rawCode = (err as { code?: unknown }).code;
    const code = typeof rawCode === 'string' ? rawCode : '';
    const msg = typeof err.message === 'string' ? err.message : '';
    const name = typeof err.name === 'string' && err.name.length > 0 ? err.name : 'Error';
    if (msg.length > 0) {
      return code.length > 0 && !msg.includes(code) ? `${name} (${code}): ${msg}` : `${name}: ${msg}`;
    }
    const rawErrors = (err as { errors?: unknown }).errors;
    if (Array.isArray(rawErrors)) {
      const sub = rawErrors
        .slice(0, 4)
        .map(describeSingleCause)
        .filter(s => s.length > 0);
      if (sub.length > 0) {
        return code.length > 0 ? `${name} (${code}): ${sub.join('; ')}` : `${name}: ${sub.join('; ')}`;
      }
    }
    return code.length > 0 ? `${name} (${code})` : name;
  }
  if (err === null || err === undefined) return '';
  try {
    return String(err);
  } catch {
    return '';
  }
}

/** Format an underlying send/stream exception into a bounded (`<= 4096 B`), credential-scrubbed `raw.cause` string. */
export function formatRawCause(err: unknown): string | undefined {
  const parts: string[] = [];
  const seen = new Set<unknown>();
  let current: unknown = err;
  for (let depth = 0; depth < 6 && current !== undefined && current !== null; depth += 1) {
    if (typeof current === 'object') {
      if (seen.has(current)) break;
      seen.add(current);
    }
    const desc = describeSingleCause(current).trim();
    if (desc.length > 0 && !parts.includes(desc)) {
      parts.push(desc);
    }
    if (typeof current === 'object' && 'cause' in current) {
      current = (current as { cause?: unknown }).cause;
    } else {
      break;
    }
  }
  if (parts.length === 0) return undefined;
  const scrubbed = scrubUrlCredentials(parts.join('; caused by: '));
  return truncateUtf8Bytes(scrubbed, MAX_RAW_CAUSE_BYTES);
}

/** Trim whitespace and truncate `text` at a valid UTF-8 codepoint boundary to at most `maxBytes` UTF-8 bytes.
 *  Returns `undefined` when empty after trimming or when `maxBytes` cannot hold a single codepoint.
 *  Performs zero SDK-side content redaction. */
export function truncateUtf8BytesWithFlag(
  text: string,
  maxBytes = MAX_UPSTREAM_MESSAGE_BYTES,
): { readonly message: string; readonly truncated: boolean } | undefined {
  const trimmed = text.trim();
  if (trimmed.length === 0 || maxBytes <= 0) return undefined;
  const data = Buffer.from(trimmed, 'utf8');
  if (data.length <= maxBytes) {
    return { message: data.toString('utf8'), truncated: false };
  }
  let end = maxBytes;
  while (end > 0 && (data[end]! & 0xc0) === 0x80) end -= 1;
  if (end === 0) return undefined;
  return { message: data.subarray(0, end).toString('utf8'), truncated: true };
}

/** Trim whitespace and truncate `text` at a valid UTF-8 codepoint boundary to at most `maxBytes` UTF-8 bytes.
 *  Returns `undefined` when empty after trimming. Performs zero SDK-side content redaction. */
export function truncateUtf8Bytes(
  text: string,
  maxBytes = MAX_UPSTREAM_MESSAGE_BYTES,
): string | undefined {
  return truncateUtf8BytesWithFlag(text, maxBytes)?.message;
}

const SOURCES: ReadonlySet<string> = new Set(TRANSPORT_SOURCES);
const SAFE_ASCII_TOKEN = /^[A-Za-z0-9._:/-]{1,64}$/;

const IMF_WEEKDAYS: ReadonlySet<string> = new Set(['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat']);
const IMF_MONTHS: Readonly<Record<string, number>> = {
  Jan: 0,
  Feb: 1,
  Mar: 2,
  Apr: 3,
  May: 4,
  Jun: 5,
  Jul: 6,
  Aug: 7,
  Sep: 8,
  Oct: 9,
  Nov: 10,
  Dec: 11,
};

let sink: TransportDiagnosticSink | null = null;

/** Install an optional test sink, or pass `null` to restore the default no-op. Not a package export. */
export function installTransportDiagnostics(next: TransportDiagnosticSink | null): void {
  sink = next;
}

export function clampElapsedMs(started: number, nowMs = Date.now()): number {
  const delta = nowMs - started;
  if (!Number.isFinite(delta) || delta <= 0) return 0;
  return Math.min(Math.trunc(delta), MAX_DIAGNOSTIC_ELAPSED_MS);
}

export function clampCountedBytes(bytes: number | undefined): number | undefined {
  if (bytes === undefined) return undefined;
  if (!Number.isSafeInteger(bytes) || bytes < 0) return undefined;
  return Math.min(bytes, MAX_DIAGNOSTIC_BYTES);
}

function countedStatus(source: TransportSource, status: number | undefined): number | undefined {
  if (!STATUS_SOURCES.has(source) || status === undefined) return undefined;
  if (!Number.isInteger(status) || status < 500 || status > 599) return undefined;
  return status;
}

/** One event is only the closed source plus bounded numbers. No body, name, URL, or token can pass. */
export function buildTransportDiagnostic(
  source: string,
  started: number,
  extra?: { readonly bytes?: number; readonly status?: number },
): TransportDiagnostic | undefined {
  if (!SOURCES.has(source)) return undefined;
  const accepted = source as TransportSource;
  const event: TransportDiagnostic = { source: accepted, elapsedMs: clampElapsedMs(started) };
  const bytes = clampCountedBytes(extra?.bytes);
  const status = countedStatus(accepted, extra?.status);
  if (bytes !== undefined) event.bytes = bytes;
  if (status !== undefined) event.status = status;
  return event;
}

/** Build the bounded diagnostic and notify any explicitly installed test sink (no-op by default). */
export function emitTransportDiagnostic(
  source: TransportSource,
  started: number,
  extra?: { readonly bytes?: number; readonly status?: number },
): TransportDiagnostic | undefined {
  const event = buildTransportDiagnostic(source, started, extra);
  if (event === undefined) return undefined;
  const current = sink;
  if (current !== null) {
    try { current(event); }
    catch { /* A diagnostic sink must not change the failure the protocol is raising. */ }
  }
  return event;
}

/** Construct a non-retryable `ModelError('invalid-stream')` carrying a closed prose-free `reason`. */
export function invalidStreamError(reason: InvalidStreamReason, raw?: UpstreamRawError): ModelError {
  return new ModelError('invalid-stream', false, 0, { reason }, raw);
}

/** Construct a retryable `ModelError('transport')` emitting and attaching bounded `TransportDiagnostic`
 *  (plus optional bounded `upstream` attribution and orthogonal `raw` snapshot). */
export function transportError(
  source: TransportSource,
  started: number,
  extra?: { readonly bytes?: number; readonly status?: number; readonly upstream?: UpstreamDiagnostic },
  retryAfterMs = 0,
  raw?: UpstreamRawError,
): ModelError {
  const diag = emitTransportDiagnostic(source, started, extra);
  const upstream = extra?.upstream;
  if (diag === undefined && upstream === undefined) {
    return new ModelError('transport', true, retryAfterMs, undefined, raw);
  }
  const details: ModelErrorDetails = {
    ...(diag === undefined ? {} : { transport: diag }),
    ...(upstream === undefined ? {} : { upstream }),
  };
  return new ModelError('transport', true, retryAfterMs, details, raw);
}

/** Bounded `{ elapsedMs, bytes? }` details for `incomplete-stream`. */
export function incompleteStreamDetails(
  started: number,
  bytes?: number,
): { readonly elapsedMs: number; readonly bytes?: number } {
  const counted = clampCountedBytes(bytes);
  return {
    elapsedMs: clampElapsedMs(started),
    ...(counted === undefined ? {} : { bytes: counted }),
  };
}

/** Bounded `{ limit, elapsedMs }` details for `stream-idle-timeout`. */
export function streamIdleTimeoutDetails(
  limit: number,
  started: number,
  nowMs = epochMs(now()),
): { readonly limit: number; readonly elapsedMs: number } {
  return {
    limit,
    elapsedMs: clampElapsedMs(started, nowMs),
  };
}

function trimAsciiOws(value: string): string {
  let start = 0;
  let end = value.length;
  while (start < end && (value.charCodeAt(start) === 0x20 || value.charCodeAt(start) === 0x09)) start += 1;
  while (end > start && (value.charCodeAt(end - 1) === 0x20 || value.charCodeAt(end - 1) === 0x09)) end -= 1;
  return value.slice(start, end);
}

function isLeapYear(year: number): boolean {
  return (year % 4 === 0 && year % 100 !== 0) || year % 400 === 0;
}

function daysInMonth(year: number, monthIndex: number): number {
  switch (monthIndex) {
    case 1: return isLeapYear(year) ? 29 : 28;
    case 3:
    case 5:
    case 8:
    case 10: return 30;
    default: return 31;
  }
}

/** Parse the first HTTP `Retry-After` value (delta-seconds or strict RFC 7231 IMF-fixdate, GMT-only).
 *  Returns clamped milliseconds in `0..=300_000` when valid (including `0` and valid past dates),
 *  or `undefined` when absent or malformed. */
export function parseRetryAfterMs(header: string | null | undefined, nowMs = epochMs(now())): number | undefined {
  if (typeof header !== 'string') return undefined;
  const trimmed = trimAsciiOws(header);
  if (trimmed.length === 0) return undefined;

  // 1. Delta-seconds (first header value if JS `Headers.get` comma-joined duplicates).
  const deltaMatch = /^([0-9]+)(?:[ \t]*,|$)/.exec(trimmed);
  if (deltaMatch !== null) {
    const digits = deltaMatch[1]!;
    let secs = 0;
    for (let i = 0; i < digits.length; i += 1) {
      secs = secs * 10 + (digits.charCodeAt(i) - 48);
      if (secs >= 300) return MAX_RETRY_AFTER_MS;
    }
    return Math.min(MAX_RETRY_AFTER_MS, secs * 1000);
  }

  // 2. Strict RFC 7231 IMF-fixdate: `Day, DD Mon YYYY HH:MM:SS GMT` (first value if comma-joined).
  const dateMatch = /^([A-Z][a-z]{2}), ([0-9]{2}) ([A-Z][a-z]{2}) ([0-9]{4}) ([0-9]{2}):([0-9]{2}):([0-9]{2}) GMT(?:[ \t]*,|$)/.exec(trimmed);
  if (dateMatch === null) return undefined;
  const weekday = dateMatch[1]!;
  const day = Number(dateMatch[2]!);
  const monthName = dateMatch[3]!;
  const year = Number(dateMatch[4]!);
  const hour = Number(dateMatch[5]!);
  const minute = Number(dateMatch[6]!);
  const second = Number(dateMatch[7]!);

  if (!IMF_WEEKDAYS.has(weekday)) return undefined;
  const monthIndex = IMF_MONTHS[monthName];
  if (monthIndex === undefined) return undefined;
  if (day < 1 || day > daysInMonth(year, monthIndex)) return undefined;
  if (hour > 23 || minute > 59 || second > 59) return undefined;

  const dt = new Date(0);
  dt.setUTCFullYear(year, monthIndex, day);
  dt.setUTCHours(hour, minute, second, 0);
  const parsedMs = dt.getTime();
  if (!Number.isFinite(parsedMs)) return undefined;
  const diff = parsedMs - nowMs;
  if (diff <= 0) return 0;
  return Math.min(MAX_RETRY_AFTER_MS, Math.trunc(diff));
}

export type PublicUpstreamDiagnostic = {
  readonly type?: string;
  readonly code?: string;
  readonly message?: string;
};

export type PublicDiagnostics =
  | { readonly transport: TransportDiagnostic; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly elapsedMs: number; readonly bytes?: number }
  | { readonly limit: number; readonly elapsedMs: number }
  | { readonly status?: 429; readonly retryAfterMs?: number; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly status?: number; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly status?: 401 | 403; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly status?: 400 | 413; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly status: number; readonly code?: string; readonly upstream?: PublicUpstreamDiagnostic }
  | { readonly reason: InvalidStreamReason };

function safeIntInRange(value: unknown, min: number, max: number): number | undefined {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    return undefined;
  }
  return value;
}

function sanitizeUpstream(raw: unknown): PublicUpstreamDiagnostic | undefined {
  if (!isJsonObject(raw)) return undefined;
  const type = typeof raw.type === 'string' && SAFE_ASCII_TOKEN.test(raw.type)
    ? raw.type
    : undefined;
  const code = typeof raw.code === 'string' && SAFE_ASCII_TOKEN.test(raw.code)
    ? raw.code
    : undefined;
  const message = typeof raw.message === 'string'
    ? truncateUtf8Bytes(raw.message, MAX_UPSTREAM_MESSAGE_BYTES)
    : undefined;
  if (type === undefined && code === undefined && message === undefined) return undefined;
  return {
    ...(type === undefined ? {} : { type }),
    ...(code === undefined ? {} : { code }),
    ...(message === undefined ? {} : { message }),
  };
}

/** Code-keyed bounded allowlist sanitizer for persisted `attempt.error.details`, `turn.error.details` (model errors),
 *  and Watch `attempt_retry.details` / `turn_failed.details`. Preserves bounded unredacted `upstream.{type, code, message}`
 *  (<= 4096 UTF-8 bytes) while stripping unknown keys, out-of-range numbers, and mismatched-code fields. */
export function publicDiagnostics(code: string, details: unknown): PublicDiagnostics | undefined {
  if (!isJsonObject(details)) return undefined;

  if (code === 'transport') {
    const raw = details.transport;
    if (!isJsonObject(raw)) return undefined;
    if (typeof raw.source !== 'string' || !SOURCES.has(raw.source)) return undefined;
    const source = raw.source as TransportSource;
    const elapsedMs = safeIntInRange(raw.elapsedMs, 0, MAX_DIAGNOSTIC_ELAPSED_MS);
    if (elapsedMs === undefined) return undefined;
    const bytes = safeIntInRange(raw.bytes, 0, MAX_DIAGNOSTIC_BYTES);
    const status = STATUS_SOURCES.has(source)
      ? safeIntInRange(raw.status, 500, 599)
      : undefined;
    const transport: TransportDiagnostic = {
      source,
      elapsedMs,
      ...(bytes === undefined ? {} : { bytes }),
      ...(status === undefined ? {} : { status }),
    };
    const upstream = sanitizeUpstream(details.upstream);
    return {
      transport,
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'incomplete-stream') {
    const elapsedMs = safeIntInRange(details.elapsedMs, 0, MAX_DIAGNOSTIC_ELAPSED_MS);
    if (elapsedMs === undefined) return undefined;
    const bytes = safeIntInRange(details.bytes, 0, MAX_DIAGNOSTIC_BYTES);
    return {
      elapsedMs,
      ...(bytes === undefined ? {} : { bytes }),
    };
  }

  if (code === 'stream-idle-timeout') {
    const limit = safeIntInRange(details.limit, 1, MAX_DIAGNOSTIC_ELAPSED_MS);
    const elapsedMs = safeIntInRange(details.elapsedMs, 0, MAX_DIAGNOSTIC_ELAPSED_MS);
    if (limit === undefined || elapsedMs === undefined) return undefined;
    return { limit, elapsedMs };
  }

  if (code === 'rate-limit') {
    const status = details.status === 429 ? (429 as const) : undefined;
    const retryAfterMs = safeIntInRange(details.retryAfterMs, 0, MAX_RETRY_AFTER_MS);
    const upstream = sanitizeUpstream(details.upstream);
    if (status === undefined && retryAfterMs === undefined && upstream === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'model-error') {
    const status = safeIntInRange(details.status, 200, 599);
    const upstream = sanitizeUpstream(details.upstream);
    if (status === undefined && upstream === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'invalid-request') {
    const status = safeIntInRange(details.status, 400, 499);
    const upstream = sanitizeUpstream(details.upstream);
    if (status === undefined && upstream === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'model-auth') {
    const status = details.status === 401 || details.status === 403 ? details.status : undefined;
    const upstream = sanitizeUpstream(details.upstream);
    if (status === undefined && upstream === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'context-overflow') {
    const status = details.status === 400 || details.status === 413 ? details.status : undefined;
    const upstream = sanitizeUpstream(details.upstream);
    if (status === undefined && upstream === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(upstream === undefined ? {} : { upstream }),
    };
  }

  if (code === 'invalid-stream') {
    const status = safeIntInRange(details.status, 200, 299);
    if (status !== undefined) {
      const diagCode = typeof details.code === 'string' && SAFE_ASCII_TOKEN.test(details.code)
        ? details.code
        : undefined;
      const upstream = sanitizeUpstream(details.upstream);
      return {
        status,
        ...(diagCode === undefined ? {} : { code: diagCode }),
        ...(upstream === undefined ? {} : { upstream }),
      };
    }
    const reason = details.reason;
    if (typeof reason === 'string' && INVALID_STREAM_REASON_SET.has(reason)) {
      return { reason: reason as InvalidStreamReason };
    }
    return undefined;
  }

  return undefined;
}
