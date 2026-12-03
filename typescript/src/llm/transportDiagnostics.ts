/** In-process bounded attribution, HTTP `Retry-After` parsing, and code-keyed prose-free diagnostics allowlist.
 *
 *  The protocol collapses several causes onto one code. Each cause builds a
 *  bounded prose-free diagnostic attached onto `ModelError.details`.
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
  type TransportDiagnostic,
  type TransportSource,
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
export function invalidStreamError(reason: InvalidStreamReason): ModelError {
  return new ModelError('invalid-stream', false, 0, { reason });
}

/** Construct a retryable `ModelError('transport')` emitting and attaching bounded `TransportDiagnostic`. */
export function transportError(
  source: TransportSource,
  started: number,
  extra?: { readonly bytes?: number; readonly status?: number },
  retryAfterMs = 0,
): ModelError {
  const diag = emitTransportDiagnostic(source, started, extra);
  return new ModelError('transport', true, retryAfterMs, diag !== undefined ? { transport: diag } : undefined);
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

export type PublicDiagnostics =
  | { readonly transport: TransportDiagnostic }
  | { readonly upstream: { readonly type: string } }
  | { readonly elapsedMs: number; readonly bytes?: number }
  | { readonly limit: number; readonly elapsedMs: number }
  | { readonly status?: 429; readonly retryAfterMs?: number }
  | { readonly status: number; readonly code?: string }
  | { readonly reason: InvalidStreamReason };

function safeIntInRange(value: unknown, min: number, max: number): number | undefined {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < min || value > max) {
    return undefined;
  }
  return value;
}

/** Code-keyed prose-free allowlist sanitizer for persisted `attempt.error.details`, `turn.error.details` (model errors),
 *  and Watch `attempt_retry.details` / `turn_failed.details`. Strips all prose, unknown keys, and mismatched-code fields. */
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
    return { transport };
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
    if (status === undefined && retryAfterMs === undefined) return undefined;
    return {
      ...(status === undefined ? {} : { status }),
      ...(retryAfterMs === undefined ? {} : { retryAfterMs }),
    };
  }

  if (code === 'model-error') {
    const upstream = details.upstream;
    if (!isJsonObject(upstream)) return undefined;
    const type = upstream.type;
    if (typeof type !== 'string' || !SAFE_ASCII_TOKEN.test(type)) return undefined;
    return { upstream: { type } };
  }

  if (code === 'invalid-stream') {
    const status = safeIntInRange(details.status, 200, 299);
    if (status !== undefined) {
      const diagCode = typeof details.code === 'string' && SAFE_ASCII_TOKEN.test(details.code)
        ? details.code
        : undefined;
      return {
        status,
        ...(diagCode === undefined ? {} : { code: diagCode }),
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
