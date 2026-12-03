/** In-process bounded attribution for a `transport` failure.
 *
 *  The protocol collapses several causes onto one code. Each cause builds a
 *  bounded prose-free `TransportDiagnostic` attached onto `ModelError.details.transport`.
 *
 *  The default sink is a no-op (never writes raw bytes to `stderr` / `fd 2` so
 *  full-screen TUI applications and structured host logs remain unpolluted).
 *  `installTransportDiagnostics` installs an optional test sink; `null` restores
 *  the default no-op. Neither helper is exported from the package root. */
import {
  TRANSPORT_SOURCES,
  type TransportDiagnostic,
  type TransportSource,
} from '../errors/modelError.js';

export { TRANSPORT_SOURCES, type TransportDiagnostic, type TransportSource };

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

const SOURCES: ReadonlySet<string> = new Set(TRANSPORT_SOURCES);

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
