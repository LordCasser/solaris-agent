/** Single model attempt: one protocol send consumed to its result event. */
import type { Provider } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import type { ModelEvent, ModelPayload, ModelResult, ProviderProtocol, Usage, UsageField } from '../../llm/types.js';
import { expired, millisecondsUntil, now } from '../../util/time.js';
import type { FrozenRequest } from './request.js';

const STOPS: readonly string[] = ['stop', 'tools', 'length'];

/** The persisted record of an attempt that has been registered but not sent. */
export type PendingAttempt = { number: number; status: 'pending'; startedAt: string };

export type AttemptRecord =
  | PendingAttempt
  | { number: number; status: 'succeeded'; startedAt?: string; text: string; stop: ModelResult['stop']; finishedAt: string; usage?: Usage; finalFields?: readonly UsageField[] }
  | { number: number; status: 'failed'; startedAt?: string; error: { code: string }; finishedAt: string; usage?: Usage; finalFields?: readonly UsageField[] };

/** What the protocol events of one attempt reported.

    `usage` is the cumulative snapshot of the observed metrics and
    `finalFields` the names a protocol event confirmed as final. Both come from
    events alone: a result, a stop reason or an HTTP outcome confirms nothing.

    A failed, cancelled or truncated attempt keeps the same observation it had
    when its stream stopped: the metrics it reported stay spend, and the
    confirmations its events already made are facts of those events, which a
    failure terminal neither adds to nor withdraws (usage-statistics, 原 attempt
    是唯一统计事实). */
type Observation = { usage: Usage; finalFields: Set<UsageField> };

/** Observations keyed by the failure that ended their attempt.

    The fold happens inside the dispatch, so an attempt that ends on an error
    loses its accumulator unless it travels with the error the caller still
    holds. The error object is never rewritten — this map is read only by
    `failedAttempt`, through the cause a caller passes back. A failure carries
    the observation frozen at that instant: the abandoned stream cannot extend
    the record it produced. */
const FAILED_OBSERVATIONS = new WeakMap<object, Observation>();

/** Key the observation of one attempt to the terminal the caller ends up holding.

    A dispatch ends either on an error or on the received result, and both are
    what a caller still has when it records the attempt's terminal — including
    the cases where a received result fails a business check afterwards. The
    copy is frozen here, so a stream abandoned by a bound cannot extend a record
    that already committed. Returns its key, so any exit path reads
    `throw remember(error, observed)` or `return remember(result, observed)`. */
function remember<T>(terminal: T, observed: Observation): T {
  if (typeof terminal === 'object' && terminal !== null) {
    FAILED_OBSERVATIONS.set(terminal, { usage: { ...observed.usage }, finalFields: new Set(observed.finalFields) });
  }
  return terminal;
}

/** The observation one attempt's terminal carries; absent when it observed nothing. */
function remembered(cause: unknown): Observation | undefined {
  if (typeof cause !== 'object' || cause === null) return undefined;
  return FAILED_OBSERVATIONS.get(cause);
}

/** The metric facts of one finished attempt; an empty set writes no key.

    An absent key is exactly "nothing observed" or "no confirmation", never a
    cleared one, so an attempt that reported and confirmed nothing stays a plain
    record of its own status. */
function metricKeys(usage: Usage | undefined, finalFields: readonly UsageField[] | undefined): { usage?: Usage; finalFields?: readonly UsageField[] } {
  return {
    ...(usage === undefined || Object.keys(usage).length === 0 ? {} : { usage }),
    ...(finalFields === undefined || finalFields.length === 0 ? {} : { finalFields }),
  };
}

/** The metric facts one failed attempt keeps from its stream. */
function metricsOf(observed: Observation | undefined): { usage?: Usage; finalFields?: readonly UsageField[] } {
  if (observed === undefined) return {};
  return metricKeys(observed.usage, [...observed.finalFields]);
}

/** Bounds of one attempt: the caller's cancel signal and the input's absolute deadline. */
export type AttemptBounds = { signal: AbortSignal; deadlineAt?: string };

/** The attempt ended on one of its bounds instead of a result. */
export class AttemptAborted extends Error {
  constructor(readonly reason: 'deadline' | 'cancelled') {
    super(reason);
    this.name = 'AttemptAborted';
  }
}

/** Report which bound already ended the attempt, deadline first; null means neither. */
function abortReason(bounds: AttemptBounds): 'deadline' | 'cancelled' | null {
  if (expired(bounds.deadlineAt)) return 'deadline';
  if (bounds.signal.aborted) return 'cancelled';
  return null;
}

/** Report the bound that stopped this attempt: the internal abort reason first. */
function stopReason(controller: AbortController, bounds: AttemptBounds): 'deadline' | 'cancelled' | null {
  if (controller.signal.aborted) return controller.signal.reason === 'deadline' ? 'deadline' : 'cancelled';
  return abortReason(bounds);
}

/** Arm the deadline on the internal controller; returns the timer to clear. */
function armDeadline(controller: AbortController, deadlineAt: string | undefined): NodeJS.Timeout | undefined {
  if (deadlineAt === undefined) return undefined;
  return setTimeout(() => controller.abort('deadline'), Math.max(0, millisecondsUntil(deadlineAt)));
}

/** Fold one report into the attempt's cumulative observation.

    A usage report is a snapshot of the whole attempt, not a delta: a metric it
    carries replaces the earlier observation and a metric it omits stays
    observed. Confirmations only add up — a repeated name counts once, and a
    report carrying no `finalFields` withdraws nothing already confirmed. */
function observe(observed: Observation, report: { usage?: Usage; finalFields?: readonly UsageField[] }): void {
  if (report.usage !== undefined) Object.assign(observed.usage, report.usage);
  for (const field of report.finalFields ?? []) observed.finalFields.add(field);
}

/** The result event carrying the attempt's whole observed usage and confirmations.

    Neither key rides along when it would be empty: an absent key is exactly
    "nothing observed" or "no new confirmation", never a cleared one. */
function reported(result: ModelResult, observed: Observation): ModelResult {
  return {
    ...result,
    ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
    ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
  };
}

/** Iterate the protocol stream, keep its last result event and fold every usage report.

    The accumulator belongs to the dispatch, not to this iteration: a stream cut
    short by a bound or a provider failure still leaves everything it reported
    in `observed`, where the failure terminal picks it up. */
async function consume(protocol: ProviderProtocol, provider: Provider, request: FrozenRequest, secret: string, signal: AbortSignal, observed: Observation): Promise<ModelResult | null> {
  const payload: ModelPayload = {
    model: request.wireModel,
    messages: request.messages,
    maxOutputTokens: request.maxOutputTokens,
    ...(request.tools === undefined ? {} : { tools: request.tools }),
  };
  let result: ModelResult | null = null;
  for await (const event of protocol.stream({ provider, payload, secret }, signal)) {
    if (event.type === 'usage') observe(observed, event);
    result = keepResult(event, result);
  }
  if (result === null) return null;
  observe(observed, result);
  return reported(result, observed);
}

/** Keep the latest result event; delta events have no surface here. */
function keepResult(event: ModelEvent, current: ModelResult | null): ModelResult | null {
  return event.type === 'result' ? event : current;
}

/** Reject as soon as the bound controller aborts, even if the provider does not. */
function aborted(controller: AbortController): Promise<'aborted'> {
  if (controller.signal.aborted) return Promise.resolve('aborted');
  const { promise, resolve } = Promise.withResolvers<'aborted'>();
  controller.signal.addEventListener('abort', () => resolve('aborted'), { once: true });
  return promise;
}

/** Check the received result against the protocol contract. */
function validated(result: ModelResult | null): ModelResult {
  if (result === null || typeof result.text !== 'string') throw new ModelError('invalid-stream');
  if (!STOPS.includes(result.stop)) throw new ModelError('invalid-stream');
  return result;
}

/**
 * Send the frozen request exactly once and return the result event.
 *
 * The wait is bounded by the caller's cancel signal and the input's absolute
 * deadline: the bounds abort the stream cooperatively and also end this wait,
 * so a provider that ignores the signal can neither hang the caller nor turn a
 * late result into a success. Intermediate delta events have no surface in the
 * minimal loop; usage events fold into the returned result's observed usage and
 * confirmed fields.
 *
 * Every failure leaves its attempt's observation on the thrown error, so the
 * caller that records the failed attempt can keep what the lost stream already
 * reported. The error itself keeps its type and fields.
 */
export async function runAttempt(protocol: ProviderProtocol, provider: Provider, request: FrozenRequest, secret: string, bounds: AttemptBounds): Promise<ModelResult> {
  const late = abortReason(bounds);
  if (late !== null) throw new AttemptAborted(late);
  const controller = new AbortController();
  const relay = (): void => controller.abort();
  bounds.signal.addEventListener('abort', relay, { once: true });
  const timer = armDeadline(controller, bounds.deadlineAt);
  // The attempt's observation outlives this dispatch's failure, so it is the
  // one accumulator both the stream and the failure terminal read.
  const observed: Observation = { usage: {}, finalFields: new Set<UsageField>() };
  try {
    const pending = consume(protocol, provider, request, secret, controller.signal, observed);
    // The race may abandon this stream; the abort is the terminal, not its failure.
    pending.catch(() => undefined);
    const outcome = await Promise.race([pending, aborted(controller)]);
    if (outcome === 'aborted') throw remember(new AttemptAborted(stopReason(controller, bounds) ?? 'cancelled'), observed);
    const reason = stopReason(controller, bounds);
    if (reason !== null) throw remember(new AttemptAborted(reason), observed);
    // A received result is a terminal too: a business rejection of it still
    // records a failed attempt, which keeps what this send already spent.
    return remember(validated(outcome), observed);
  } catch (error) {
    if (error instanceof AttemptAborted) throw error;
    const reason = stopReason(controller, bounds);
    if (reason !== null) throw remember(new AttemptAborted(reason), observed);
    throw remember(error, observed);
  } finally {
    clearTimeout(timer);
    bounds.signal.removeEventListener('abort', relay);
  }
}

/** Build the persisted record of an attempt registered before its dispatch. */
export function pendingAttempt(): PendingAttempt {
  return { number: 1, status: 'pending', startedAt: now() };
}

/** Build the persisted record for a finished successful attempt.

    The observed metrics and their confirmations commit with the record as one
    batch: `usage` is what the attempt reported, `finalFields` only what a
    protocol event confirmed as final. An empty confirmation set writes no key,
    which the reader reads as "nothing newly confirmed" and never as a cleared
    one. The expressions stay spelled out here rather than shared with
    `metricKeys`: this is the A13 success path, and its records keep exactly the
    shape they had. */
export function succeededAttempt(result: ModelResult, startedAt?: string): AttemptRecord {
  return {
    number: 1,
    status: 'succeeded',
    ...(startedAt === undefined ? {} : { startedAt }),
    text: result.text,
    stop: result.stop,
    finishedAt: now(),
    ...(result.usage === undefined ? {} : { usage: result.usage }),
    ...(result.finalFields === undefined || result.finalFields.length === 0 ? {} : { finalFields: result.finalFields }),
  };
}

/** Build the persisted record for a failed attempt.

    A failed attempt is still spend: the metrics its stream reported stay
    observed, and the fields a protocol event already confirmed stay confirmed,
    because a failure terminal adds no confirmation and may not withdraw one
    (usage-statistics, 原 attempt 是唯一统计事实). `cause` is the error that
    ended the dispatch — passing it is what carries the observation here; an
    attempt that observed nothing, or no cause at all, stays a plain record. */
export function failedAttempt(code: string, startedAt?: string, cause?: unknown): AttemptRecord {
  return {
    number: 1,
    status: 'failed',
    ...(startedAt === undefined ? {} : { startedAt }),
    error: { code },
    finishedAt: now(),
    ...metricsOf(remembered(cause)),
  };
}

/** Complete a pending attempt whose stop outcome never arrived.

    `cancel()`/`close()` stop waiting once their bound expires, so an attempt
    that ignored cooperative cancellation keeps its number and start, and only
    its outcome becomes `stop-unknown`. Anything the attempt already recorded —
    its metrics and their confirmations — survives that new terminal. */
export function stoppedUnknownAttempt(attempt: AttemptRecord): AttemptRecord {
  const base = attempt as { number: number; startedAt?: string; usage?: Usage; finalFields?: readonly UsageField[] };
  return {
    number: base.number,
    status: 'failed',
    ...(base.startedAt === undefined ? {} : { startedAt: base.startedAt }),
    error: { code: 'stop-unknown' },
    finishedAt: now(),
    ...metricKeys(base.usage, base.finalFields),
  };
}