/** In-process attribution for a `transport` failure.

    The protocol collapses several causes onto one code. Each cause writes one
    bounded line so a host can tell them apart after the fact. Nothing here is
    an attempt record, a journal line, or part of `ModelError`: the public code
    and `retryable` stay exactly what the classifier already decided.

    The default writer prints that line to stderr. `installTransportDiagnostics`
    replaces it for a test; `null` restores stderr. The package root does not
    export either. A writer that throws is swallowed so a diagnostic cannot
    replace the failure being raised. */

export const TRANSPORT_SOURCES = [
  'send-exception',
  'http-response-5xx',
  'sse-error-token',
  'sse-embedded-status',
  'non-sse-error-token',
  'non-sse-embedded-status',
  'stream-read-exception',
] as const;

export type TransportSource = (typeof TRANSPORT_SOURCES)[number];

/** `status` is a real HTTP 5xx or a number embedded in an error object, never both names. */
const STATUS_SOURCES: ReadonlySet<TransportSource> = new Set([
  'http-response-5xx',
  'sse-embedded-status',
  'non-sse-embedded-status',
]);

export type TransportDiagnostic = {
  source: TransportSource;
  /** Milliseconds since this `stream()` began. */
  elapsedMs: number;
  /** Raw bytes the protocol had already counted. Absent when it had no counter. */
  bytes?: number;
  /** Integer 500–599. Only the HTTP 5xx and embedded-status sources carry it. */
  status?: number;
};

export type TransportDiagnosticSink = (event: TransportDiagnostic) => void;

const DAY_MS = 86_400_000;
/** The protocol's own transport ceiling. A runaway counter cannot inflate the event. */
const MAX_COUNTED_BYTES = 64 * 1024 * 1024;

const SOURCES: ReadonlySet<string> = new Set(TRANSPORT_SOURCES);

let sink: TransportDiagnosticSink = writeStderr;
let built = 0;

/** Replace the stderr line, or pass `null` to restore it. Not a package export. */
export function installTransportDiagnostics(next: TransportDiagnosticSink | null): void {
  sink = next ?? writeStderr;
}

/** Events actually handed to the sink. A rejected source does not count. */
export function transportDiagnosticsBuilt(): number {
  return built;
}

function elapsedMs(started: number): number {
  const delta = Date.now() - started;
  if (!Number.isFinite(delta) || delta <= 0) return 0;
  return Math.min(Math.trunc(delta), DAY_MS);
}

function countedBytes(bytes: number | undefined): number | undefined {
  if (bytes === undefined) return undefined;
  if (!Number.isSafeInteger(bytes) || bytes < 0) return undefined;
  return Math.min(bytes, MAX_COUNTED_BYTES);
}

function countedStatus(source: TransportSource, status: number | undefined): number | undefined {
  if (!STATUS_SOURCES.has(source) || status === undefined) return undefined;
  if (!Number.isInteger(status) || status < 500 || status > 599) return undefined;
  return status;
}

/** One event is only the closed source plus numbers. No body, name, URL, or token can pass. */
function bound(
  source: string,
  started: number,
  extra: { readonly bytes?: number; readonly status?: number } | undefined,
): TransportDiagnostic | undefined {
  if (!SOURCES.has(source)) return undefined;
  const accepted = source as TransportSource;
  const event: TransportDiagnostic = { source: accepted, elapsedMs: elapsedMs(started) };
  const bytes = countedBytes(extra?.bytes);
  const status = countedStatus(accepted, extra?.status);
  if (bytes !== undefined) event.bytes = bytes;
  if (status !== undefined) event.status = status;
  return event;
}

function writeStderr(event: TransportDiagnostic): void {
  try {
    process.stderr.write(`${JSON.stringify(event)}\n`);
  } catch { /* Losing a diagnostic must not change the failure being raised. */ }
}

/** Notify the current sink. The source must already be one of the seven labels. */
export function emitTransportDiagnostic(
  source: TransportSource,
  started: number,
  extra?: { readonly bytes?: number; readonly status?: number },
): void {
  const event = bound(source, started, extra);
  if (event === undefined) return;
  built += 1;
  const current = sink;
  try { current(event); }
  catch { /* A diagnostic must not change the failure the protocol is raising. */ }
}
