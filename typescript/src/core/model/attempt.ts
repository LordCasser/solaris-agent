/** Single model attempt: one protocol send consumed to its result event. */
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import { anthropicMessages, streamAnthropicMessages } from '../../llm/anthropicMessages.js';
import { defaultProtocol, streamDefaultProtocol } from '../../llm/defaultProtocol.js';
import { openaiResponses, streamOpenaiResponses } from '../../llm/openaiResponses.js';
import { chatCompletions, streamChatCompletions } from '../../llm/protocol.js';
import type { ContentBlock, ModelEvent, ModelPayload, ModelResult, ProviderProtocol, Usage, UsageField } from '../../llm/types.js';
import { expired, millisecondsUntil, now } from '../../util/time.js';
import { createStreamIdleWatchdog } from '../execution/quotas.js';
import { providerRequest, type FrozenRequest } from './request.js';
import { AttemptObservation } from './observation.js';
import type { Observation } from './observation.js';
import { isJsonObject } from '../../util/json.js';

const STOPS: readonly string[] = ['stop', 'tools', 'length'];

/** Whether this result is a reply a scheduling turn may adopt.

    A plain stop has no calls. A tool stop has at least one call, and every
    call has its own non-empty id, a name and an arguments string. `length`
    is truncated, so it is not adoptable. The same rules apply to main and
    child; a request that is not running the experiment never records the mark. */
export function isAdoptableSchedulingReply(result: { readonly stop: unknown; readonly toolCalls?: unknown }): boolean {
  const { stop, toolCalls } = result;
  if (toolCalls !== undefined && !Array.isArray(toolCalls)) return false;
  if (stop === 'stop') return toolCalls === undefined || toolCalls.length === 0;
  if (stop !== 'tools' || toolCalls === undefined || toolCalls.length === 0) return false;
  const ids = new Set<string>();
  for (const call of toolCalls) {
    if (!isJsonObject(call) || typeof call.id !== 'string' || call.id === '' || ids.has(call.id)
      || typeof call.name !== 'string' || call.name === '' || typeof call.arguments !== 'string') return false;
    ids.add(call.id);
  }
  return true;
}

/** The upstream token a failure may keep beside its code: a code shape, never prose. */
const UPSTREAM_TOKEN = /^[0-9A-Za-z_.:-]{1,64}$/;

/** The one diagnostic a failure may persist: the upstream's own controlled type.

    A provider's free text is not part of it. `error.message` can echo the
    request body, and a byte bound is not redaction — so the only field with
    a structure that cannot carry material is the token. */
export type PublicDiagnostics = { upstream: { type: string } };

/** The persisted record of an attempt that has been registered but not sent. */
export type PendingAttempt = { number: number; status: 'pending'; startedAt: string };

export type AttemptRecord =
  | PendingAttempt
  | { number: number; status: 'succeeded'; startedAt?: string; text: string; blocks: ContentBlock[]; stop: ModelResult['stop']; toolCalls?: ModelResult['toolCalls']; finishedAt: string; usage?: Usage; finalFields?: readonly UsageField[]; schedulingAccepted?: true }
  | { number: number; status: 'failed'; startedAt?: string; error: { code: string; details?: PublicDiagnostics }; finishedAt: string; usage?: Usage; finalFields?: readonly UsageField[] };

/** Observations keyed by the failure that ended their attempt.

    Standalone helper callers still recover an accumulator through the error
    or result they hold. Session-owned dispatches additionally retain their
    exact handle independently of this map. The error object is never rewritten;
    `failedAttempt` reads this snapshot through the caller's cause. An abandoned
    stream cannot extend the remembered snapshot. */
const FAILED_OBSERVATIONS = new WeakMap<object, Observation>();

/** Key the observation of one attempt to the terminal the caller ends up holding.

    A dispatch ends either on an error or on the received result, and both are
    what a caller still has when it records the attempt's terminal — including
    the cases where a received result fails a business check afterwards. The
    copy is frozen here, so a stream abandoned by a bound cannot extend a record
    that already committed. Returns its key, so any exit path reads
    `throw remember(error, observed.snapshot())` or `return remember(result, observed.snapshot())`. */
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
export type AttemptBounds = {
  signal: AbortSignal;
  deadlineAt?: string;
  /** Optional Tier 2 stream idle watchdog timeout in milliseconds (reset on every delta/usage chunk). */
  streamIdleTimeoutMs?: number;
  outbound?: (request: FrozenRequest) => FrozenRequest;
  onTransportConfirmed?: () => void;
  schedulingSignal?: AbortSignal;
};

/** The attempt ended on one of its bounds instead of a result. */
export class AttemptAborted extends Error {
  constructor(readonly reason: 'deadline' | 'cancelled') {
    super(reason);
    this.name = 'AttemptAborted';
  }
}

/** One guarded notification for this attempt, or nothing when nobody is listening.

    The flag is the whole once-rule: the protocol hook and the first provider
    event share it. Evidence that arrives after abort or deadline is dropped
    and does not count as the one confirmation. */
function confirmTransport(bounds: AttemptBounds, signal: AbortSignal): (() => void) | undefined {
  if (bounds.onTransportConfirmed === undefined) return undefined;
  let confirmed = false;
  return () => {
    if (confirmed || signal.aborted || expired(bounds.deadlineAt)) return;
    confirmed = true;
    bounds.onTransportConfirmed?.();
  };
}

/** Report which bound already ended the attempt, deadline first; null means neither. */
function abortReason(bounds: AttemptBounds): 'deadline' | 'cancelled' | null {
  if (expired(bounds.deadlineAt)) return 'deadline';
  if (bounds.signal.aborted) return 'cancelled';
  return null;
}

/** The scheduling abort's `ServiceError`, and only when it is that signal's reason. */
function schedulingFailure(bounds: AttemptBounds, reason: unknown): ServiceError | undefined {
  if (!(reason instanceof ServiceError) || bounds.schedulingSignal?.reason !== reason) return undefined;
  return reason;
}

/** Report the bound that stopped this attempt: the internal abort reason first.

    A scheduling `ServiceError` is not the caller's cancel. Deadline and the
    owning signal still outrank it; with neither, this returns null and the
    caller reports the service error itself. */
function stopReason(controller: AbortController, bounds: AttemptBounds): 'deadline' | 'cancelled' | null {
  if (controller.signal.aborted) {
    if (schedulingFailure(bounds, controller.signal.reason) !== undefined) {
      if (expired(bounds.deadlineAt)) return 'deadline';
      if (bounds.signal.aborted) return 'cancelled';
      return null;
    }
    return controller.signal.reason === 'deadline' ? 'deadline' : 'cancelled';
  }
  return abortReason(bounds);
}

/** The bound or scheduling failure that already ended this attempt. */
function boundTerminal(controller: AbortController, bounds: AttemptBounds): AttemptAborted | ServiceError | null {
  const reason = stopReason(controller, bounds);
  if (reason !== null) return new AttemptAborted(reason);
  const scheduled = schedulingFailure(bounds, controller.signal.reason);
  if (controller.signal.aborted && scheduled !== undefined) return scheduled;
  return null;
}

/** Arm the deadline on the internal controller; returns the timer to clear. */
function armDeadline(controller: AbortController, deadlineAt: string | undefined): NodeJS.Timeout | undefined {
  if (deadlineAt === undefined) return undefined;
  return setTimeout(() => controller.abort('deadline'), Math.max(0, millisecondsUntil(deadlineAt)));
}

/** Return the whole observed snapshot; empty metric sets add no keys. */
function reported(result: ModelResult, observed: Observation): ModelResult {
  return {
    ...result,
    ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
    ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
  };
}

/** The one catalog item the frozen `provider/model` key names on this provider.

    The built-in decoder does not send until this resolves. A key for another
    provider, a missing id, or two entries with that id are `invalid-model`.
    None of those is replaced by wire order. */
function selectedEntry(provider: Provider, modelKey: string): ProviderModel {
  const slash = modelKey.indexOf('/');
  if (slash <= 0 || slash === modelKey.length - 1) throw new ServiceError('invalid-model', 400);
  if (modelKey.slice(0, slash) !== provider.id) throw new ServiceError('invalid-model', 400);
  const modelId = modelKey.slice(slash + 1);
  let matched: ProviderModel | undefined;
  for (const entry of provider.models) {
    if (entry.id !== modelId) continue;
    if (matched !== undefined) throw new ServiceError('invalid-model', 400);
    matched = entry;
  }
  if (matched === undefined) throw new ServiceError('invalid-model', 400);
  return matched;
}

/** A provider event that can prove a response, as opposed to local start. */
function providerResponse(event: ModelEvent): boolean {
  return event.type === 'delta' || event.type === 'usage' || event.type === 'result';
}

/** Iterate the protocol stream, keep its last result event and fold every usage report.

    The accumulator belongs to the dispatch, not to this iteration: a stream cut
    short by a bound or a provider failure still leaves everything it reported
    in `observed`, where the failure terminal picks it up. Delta events fold
    into the handle's preview at this actual consumption point; a chunk with
    invalid known fields fails the stream like any protocol failure. The built-in
    decoder is the only caller that receives the selected catalog entry; a host
    protocol keeps `stream(request, signal)`. The optional transport hook is the
    only field added, and only when this attempt is listening. */
async function consume(
  protocol: ProviderProtocol,
  provider: Provider,
  request: FrozenRequest,
  secret: string,
  signal: AbortSignal,
  observed: AttemptObservation,
  confirm: (() => void) | undefined,
  onChunk?: () => void,
): Promise<ModelResult | null> {
  const payload: ModelPayload = {
    model: request.wireModel,
    messages: request.messages,
    maxOutputTokens: request.maxOutputTokens,
    ...(request.effort === undefined ? {} : { effort: request.effort }),
    ...(request.tools === undefined ? {} : { tools: request.tools }),
    ...(request.toolChoice === undefined ? {} : { toolChoice: request.toolChoice }),
    ...(request.responseFormat === undefined ? {} : { responseFormat: request.responseFormat }),
  };
  const sent = { provider, payload, secret, ...(confirm === undefined ? {} : { onTransportConfirmed: confirm }) };
  const events = protocol === defaultProtocol
    ? streamDefaultProtocol(sent, signal, selectedEntry(provider, request.model))
    : protocol === chatCompletions
      ? streamChatCompletions(sent, signal, selectedEntry(provider, request.model))
      : protocol === openaiResponses
        ? streamOpenaiResponses(sent, signal, selectedEntry(provider, request.model))
        : protocol === anthropicMessages
          ? streamAnthropicMessages(sent, signal, selectedEntry(provider, request.model))
          : protocol.stream(sent, signal);
  let result: ModelResult | null = null;
  for await (const event of events) {
    onChunk?.();
    if (confirm !== undefined && providerResponse(event)) confirm();
    if (event.type === 'usage' || (event.type === 'result' && !observed.discarded)) observed.observe(event);
    else if (event.type === 'delta') observed.observeDelta(event);
    result = keepResult(event, result);
  }
  if (result === null) return null;
  return reported(result, observed.snapshot());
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

const REASONING_OPTIONAL_KEYS: readonly string[] = [
  'signature',
  'redactedData',
  'encryptedContent',
  'reasoningId',
];

/** Validate complete blocks without normalizing their boundaries or order. */
function responseBlocks(text: string, value: unknown): ContentBlock[] {
  if (value === undefined) return text === '' ? [] : [{ type: 'text', text }];
  if (!Array.isArray(value)) throw new ModelError('invalid-stream');
  const entries: unknown[] = value;
  const blocks: ContentBlock[] = [];
  const plain: string[] = [];
  for (const entry of entries) {
    if (
      typeof entry !== 'object'
      || entry === null
      || Array.isArray(entry)
      || !Object.hasOwn(entry, 'type')
      || !Object.hasOwn(entry, 'text')
      || !('type' in entry)
      || !('text' in entry)
      || typeof entry.text !== 'string'
    ) {
      throw new ModelError('invalid-stream');
    }
    const ownKeys = Reflect.ownKeys(entry);
    if (entry.type === 'text') {
      if (ownKeys.length !== 2) throw new ModelError('invalid-stream');
      blocks.push({ type: 'text', text: entry.text });
      plain.push(entry.text);
    } else if (entry.type === 'reasoning') {
      const rec = entry as Record<string, unknown>;
      const copied: Extract<ContentBlock, { type: 'reasoning' }> = {
        type: 'reasoning',
        text: entry.text,
      };
      for (const key of ownKeys) {
        if (key === 'type' || key === 'text') continue;
        if (typeof key !== 'string' || !REASONING_OPTIONAL_KEYS.includes(key)) {
          throw new ModelError('invalid-stream');
        }
        const fieldVal = rec[key];
        if (typeof fieldVal !== 'string' || fieldVal === '') {
          throw new ModelError('invalid-stream');
        }
        (copied as Record<string, unknown>)[key] = fieldVal;
      }
      blocks.push(copied);
    } else {
      throw new ModelError('invalid-stream');
    }
  }
  if (plain.join('') !== text) throw new ModelError('invalid-stream');
  return blocks;
}

/** Check the received result and return an independently owned complete body. */
function validated(result: ModelResult | null): ModelResult & { blocks: ContentBlock[] } {
  if (result === null || typeof result.text !== 'string') throw new ModelError('invalid-stream');
  if (!STOPS.includes(result.stop)) throw new ModelError('invalid-stream');
  return { ...result, blocks: responseBlocks(result.text, result.blocks) };
}

/**
 * Send the frozen request exactly once and return the result event.
 *
 * The wait is bounded by the caller's cancel signal and the input's absolute
 * deadline: the bounds abort the stream cooperatively and also end this wait,
 * so a provider that ignores the signal can neither hang the caller nor turn a
 * late result into a success. Delta events fold into the bound handle's
 * preview at this consumption point; usage events fold into the returned
 * result's observed usage and confirmed fields.
 *
 * Every failure leaves its attempt's observation on the thrown error, so the
 * caller that records the failed attempt can keep what the lost stream already
 * reported. The error itself keeps its type and fields.
 */
export async function runAttempt(protocol: ProviderProtocol, provider: Provider, request: FrozenRequest, secret: string, bounds: AttemptBounds, observed = new AttemptObservation()): Promise<ModelResult> {
  const late = abortReason(bounds);
  if (late !== null) throw new AttemptAborted(late);
  // Already decided before this call. Deadline and the owning signal won above.
  const preset = bounds.schedulingSignal?.aborted ? schedulingFailure(bounds, bounds.schedulingSignal.reason) : undefined;
  if (preset !== undefined) throw preset;
  const controller = new AbortController();
  const relay = (): void => controller.abort();
  bounds.signal.addEventListener('abort', relay, { once: true });
  const onScheduling = (): void => {
    const reason = schedulingFailure(bounds, bounds.schedulingSignal?.reason);
    if (reason !== undefined && !controller.signal.aborted) controller.abort(reason);
  };
  bounds.schedulingSignal?.addEventListener('abort', onScheduling, { once: true });
  if (bounds.schedulingSignal?.aborted) onScheduling();
  const idleWatchdog = createStreamIdleWatchdog(bounds.streamIdleTimeoutMs, controller.signal);
  const onIdleAbort = (): void => {
    if (idleWatchdog.timedOut() && !controller.signal.aborted) {
      controller.abort(idleWatchdog.signal.reason);
    }
  };
  idleWatchdog.signal.addEventListener('abort', onIdleAbort, { once: true });
  const timer = armDeadline(controller, bounds.deadlineAt);
  let started = false;
  try {
    const visible = providerRequest(request);
    const sent = bounds.outbound === undefined ? visible : bounds.outbound(visible);
    started = observed.start(controller);
    if (!started) throw new ModelError('invalid-stream');
    const pending = consume(
      protocol,
      provider,
      sent,
      secret,
      idleWatchdog.signal,
      observed,
      confirmTransport(bounds, idleWatchdog.signal),
      () => idleWatchdog.touch(),
    );
    observed.trackStream(pending);
    pending.catch(() => undefined);
    const outcome = await Promise.race([pending, aborted(controller)]);
    if (idleWatchdog.timedOut()) {
      throw remember(new ServiceError('stream-idle-timeout', 408, { limit: bounds.streamIdleTimeoutMs }), observed.snapshot());
    }
    const bound = boundTerminal(controller, bounds);
    if (outcome === 'aborted' || bound !== null) throw remember(bound ?? new AttemptAborted('cancelled'), observed.snapshot());
    return remember(validated(outcome), observed.snapshot());
  } catch (error) {
    if (idleWatchdog.timedOut()) {
      throw remember(new ServiceError('stream-idle-timeout', 408, { limit: bounds.streamIdleTimeoutMs }), observed.snapshot());
    }
    if (error instanceof AttemptAborted) throw error;
    const bound = boundTerminal(controller, bounds);
    if (bound !== null) throw remember(bound, observed.snapshot());
    throw remember(error, observed.snapshot());
  } finally {
    idleWatchdog.signal.removeEventListener('abort', onIdleAbort);
    idleWatchdog.dispose();
    if (started) observed.finish();
    clearTimeout(timer);
    bounds.signal.removeEventListener('abort', relay);
    bounds.schedulingSignal?.removeEventListener('abort', onScheduling);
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
    one. Complete blocks are validated and copied even for standalone builder
    callers, independently of the provider and of the returned result. */
export function succeededAttempt(result: ModelResult, startedAt?: string): AttemptRecord {
  const complete = validated(result);
  return {
    number: 1,
    status: 'succeeded',
    ...(startedAt === undefined ? {} : { startedAt }),
    text: complete.text,
    blocks: complete.blocks,
    stop: complete.stop,
    finishedAt: now(),
    ...(result.usage === undefined ? {} : { usage: result.usage }),
    ...(result.finalFields === undefined || result.finalFields.length === 0 ? {} : { finalFields: result.finalFields }),
  };
}

/** The one shape a failure may keep beside its code, or undefined.

    An error can carry more than one kind of detail. The provider's own
    classification of a failed response is worth keeping — it is what lets a
    host tell two failures of the same code apart — while a transport's probe
    of a non-event-stream body (`status`, wire `code`) is private protocol
    state that only describes how this SDK read one response. Only the
    upstream block, holding only its own token, is accepted: every other
    shape, a block carrying any other field, a token outside the code shape,
    and an empty block all yield undefined, so a record keeps its code-only
    form instead of an empty object. A malformed diagnostic is not one this
    layer may repair field by field, so it is rejected whole.

    Callers use this as the single gate before writing diagnostics, so no
    producer can widen what a persisted record contains. What it returns is a
    fresh object, which is what lets recovery replay it and a projection copy
    it without two surfaces sharing one reference. */
export function publicDiagnostics(details: unknown): PublicDiagnostics | undefined {
  if (!isJsonObject(details)) return undefined;
  const keys = Object.keys(details);
  if (keys.length !== 1 || keys[0] !== 'upstream') return undefined;
  const upstream = details.upstream;
  if (!isJsonObject(upstream)) return undefined;
  const fields = Object.keys(upstream);
  if (fields.length !== 1 || fields[0] !== 'type') return undefined;
  const type = upstream.type;
  if (typeof type !== 'string' || !UPSTREAM_TOKEN.test(type)) return undefined;
  return { upstream: { type } };
}

/** The verdict one committed attempt already reached, or undefined.

    A send registers its attempt before dispatching and replaces that record
    with its terminal, so a process that dies before the position's own
    terminal still leaves the judgment its failure reached. Only a `failed`
    record is such a judgment: `pending` is an interrupted send and `succeeded`
    is an answer. `stop-unknown` is the stop decision's settlement of a pending
    send — its outcome was lost, not judged — so it stays resendable like any
    other interruption, exactly as the round entry reads it.

    The record is read back as data: its `code` and the one diagnostic
    `publicDiagnostics` allows in are returned verbatim, so recovery reports the
    same verdict instead of deriving a cause that no longer exists. */
export function judgedFailure(attempt: unknown): { code: string; details?: PublicDiagnostics } | undefined {
  if (!isJsonObject(attempt) || attempt.status !== 'failed' || !isJsonObject(attempt.error)) return undefined;
  const code = attempt.error.code;
  if (typeof code !== 'string' || code === '' || code === 'stop-unknown') return undefined;
  const details = publicDiagnostics(attempt.error.details);
  return { code, ...(details === undefined ? {} : { details }) };
}

/** The diagnostic one failure carried, whatever its declared shape was. */
function declaredDetails(cause: unknown): unknown {
  if (typeof cause !== 'object' || cause === null) return undefined;
  return (cause as { details?: unknown }).details;
}

/** Build the persisted record for a failed attempt.

    A failed attempt is still spend: the metrics its stream reported stay
    observed, and the fields a protocol event already confirmed stay confirmed,
    because a failure terminal adds no confirmation and may not withdraw one
    (usage-statistics, 原 attempt 是唯一统计事实). `cause` is the error that
    ended the dispatch — passing it is what carries the observation and the
    diagnostic `publicDiagnostics` allows here; an attempt that observed
    nothing and diagnosed nothing, or no cause at all, stays a plain record. */
export function failedAttempt(code: string, startedAt?: string, cause?: unknown): AttemptRecord {
  const diagnostics = publicDiagnostics(declaredDetails(cause));
  return {
    number: 1,
    status: 'failed',
    ...(startedAt === undefined ? {} : { startedAt }),
    error: { code, ...(diagnostics === undefined ? {} : { details: diagnostics }) },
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