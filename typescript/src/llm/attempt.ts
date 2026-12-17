/** Single-attempt model execution, streaming preview observation, idle watchdog, and AttemptRecord builders (L2). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type Provider,
  type ProviderModel,
} from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { callLater, epochMs, expired, millisecondsUntil, now, type Timer } from '../util/time.js';
import { anthropicMessages, streamAnthropicMessages } from './anthropicMessages.js';
import { defaultProtocolProxyOf, streamDefaultProtocol } from './defaultProtocol.js';
import { openaiResponses, streamOpenaiResponses } from './openaiResponses.js';
import { chatCompletions, streamChatCompletions } from './protocol.js';
import {
  clampElapsedMs,
  invalidStreamError,
  publicDiagnostics,
  streamIdleTimeoutDetails,
  type PublicDiagnostics,
} from './transportDiagnostics.js';
import type {
  ContentBlock,
  ModelEvent,
  ModelMessage,
  ModelPayload,
  ModelResult,
  ModelTool,
  ProviderProtocol,
  Usage,
  UsageField,
} from './types.js';

export { publicDiagnostics, type PublicDiagnostics };

export type Observation = { usage: Usage; finalFields: Set<UsageField> };
export type ObservationReport = { usage?: Usage; finalFields?: readonly UsageField[] };

/** The payload one preview wakeup carries; block identity is this attempt's own. */
export type DeltaBody = {
  requestRef: string;
  attempt: number;
  kind: ContentBlock['type'];
  blockIndex: number;
  text: string;
  sequence: number;
};

const DELTA_KINDS: ReadonlySet<string> = new Set(['text', 'reasoning']);

/** Process-local observation of one exact registered model attempt. */
export class AttemptObservation {
  private readonly observed: Observation = { usage: {}, finalFields: new Set() };
  private frozen: Observation | undefined;
  private active = false;
  private controller?: AbortController;
  private stream?: Promise<unknown>;

  trackStream(stream: Promise<unknown>): void {
    this.stream = stream;
    void stream.then(() => { this.stream = undefined; }, () => { this.stream = undefined; });
  }

  /** A stopped turn can end this wait immediately; the sealed stream cannot publish. */
  async drain(signal: AbortSignal, timeoutMs: number): Promise<void> {
    if (this.stream === undefined || signal.aborted) return;
    const { promise, resolve } = Promise.withResolvers<void>();
    const wake = (): void => resolve();
    const timer = setTimeout(wake, timeoutMs);
    signal.addEventListener('abort', wake, { once: true });
    try { await Promise.race([this.stream.catch(() => undefined), promise]); }
    finally { clearTimeout(timer); signal.removeEventListener('abort', wake); this.stream = undefined; }
  }

  private didStart = false;
  get started(): boolean { return this.didStart; }

  private draining = false;
  /** Revoke business output at commit; independent usage reports can still arrive during drain. */
  invalidate(): void {
    this.draining = true;
    this.active = false;
    this.discard();
  }

  interrupt(): void { this.controller?.abort(); }
  private reference: string | null = null;
  private attempt: number | null = null;
  private notify: (() => void) | null = null;
  private deltaRecorder: ((kind: 'text' | 'reasoning', blockIndex: number, text: string) => void) | null = null;
  private blocks: ContentBlock[] | null = null;
  private sequence = 0;
  private last: DeltaBody | null = null;
  retained = false;
  discarded = false;

  get isActive(): boolean { return this.active; }

  start(controller?: AbortController): boolean {
    if (this.didStart || this.frozen !== undefined) return false;
    this.controller = controller;
    this.didStart = true;
    this.active = true;
    return true;
  }

  private deadlineTimer?: NodeJS.Timeout;
  tightenDeadline(deadlineAt: string): void {
    if (!this.active || this.controller === undefined) return;
    clearTimeout(this.deadlineTimer);
    this.deadlineTimer = setTimeout(() => this.controller?.abort('deadline'), Math.max(0, millisecondsUntil(deadlineAt)));
  }

  finish(): void {
    this.active = false;
    this.controller = undefined;
    clearTimeout(this.deadlineTimer);
  }

  observe(report: ObservationReport): void {
    if ((!this.active && !this.draining) || this.frozen !== undefined) return;
    if (report.usage !== undefined) Object.assign(this.observed.usage, report.usage);
    for (const field of report.finalFields ?? []) this.observed.finalFields.add(field);
  }

  snapshot(): Observation {
    const value = this.frozen ?? this.observed;
    return { usage: { ...value.usage }, finalFields: new Set(value.finalFields) };
  }

  seal(): void {
    this.draining = false;
    this.frozen ??= this.snapshot();
    this.active = false;
  }

  bindPreview(requestRef: string, attempt: number, notify: () => void): void {
    this.reference = requestRef;
    this.attempt = attempt;
    this.notify = notify;
  }

  /** Attach an optional real-time delta sink decoupled from `preview`/`discard()` lifecycle. */
  setDeltaRecorder(fn: ((kind: 'text' | 'reasoning', blockIndex: number, text: string) => void) | null): void {
    this.deltaRecorder = fn;
  }

  get preview(): readonly ContentBlock[] | null { return this.blocks; }

  get lastDelta(): DeltaBody | null { return this.last; }

  observeDelta(event: Extract<ModelEvent, { type: 'delta' }>): void {
    if (this.frozen !== undefined || this.discarded) return;
    const kind = event.kind;
    const text = event.text;
    if (typeof kind !== 'string' || !DELTA_KINDS.has(kind) || typeof text !== 'string' || text === '') {
      throw invalidStreamError('invalid-result-shape');
    }
    const blocks = this.blocks ?? [];
    const index = event.blockIndex;
    let at: number;
    if (index === undefined || index === null) {
      at = blocks.length > 0 && blocks[blocks.length - 1].type === kind ? blocks.length - 1 : blocks.length;
    } else if (typeof index !== 'number' || !Number.isInteger(index)) {
      throw invalidStreamError('invalid-content-block');
    } else {
      at = index;
    }
    if (at === blocks.length) {
      blocks.push({ type: kind, text });
    } else if (at === blocks.length - 1 && blocks[at].type === kind) {
      blocks[at] = { type: kind, text: blocks[at].text + text };
    } else {
      throw invalidStreamError('invalid-content-block');
    }
    this.blocks = blocks;
    this.sequence += 1;
    this.last = {
      requestRef: this.reference ?? '',
      attempt: this.attempt ?? 0,
      kind: kind as ContentBlock['type'],
      blockIndex: at,
      text,
      sequence: this.sequence,
    };
    this.deltaRecorder?.(kind as 'text' | 'reasoning', at, text);
    this.notify?.();
  }

  discard(): void {
    this.discarded = true;
    this.retained = false;
    this.blocks = null;
    this.last = null;
  }
}

export type ObservationPort = {
  attemptObservation?(requestRef: string, number: number): AttemptObservation | undefined;
};

export type StreamIdleWatchdog = {
  readonly signal: AbortSignal;
  readonly abortReason: unknown;
  touch(): void;
  timedOut(): boolean;
  dispose(): void;
};

/** Tier 2 watchdog: aborts a streaming model attempt if no valid chunk arrives within `streamIdleTimeoutMs`. */
export function createStreamIdleWatchdog(timeoutMs: number | undefined, parentSignal: AbortSignal): StreamIdleWatchdog {
  const controller = new AbortController();
  const timeoutReason = new ModelError(
    'stream-idle-timeout',
    true,
    0,
    timeoutMs !== undefined ? { limit: timeoutMs } : undefined,
  );
  let timedOutFlag = false;
  let timer: Timer | undefined;
  let disposed = false;

  const onParentAbort = (): void => {
    if (!controller.signal.aborted) controller.abort(parentSignal.reason);
  };
  if (parentSignal.aborted) {
    controller.abort(parentSignal.reason);
  } else {
    parentSignal.addEventListener('abort', onParentAbort, { once: true });
  }

  const arm = (): void => {
    timer?.cancel();
    timer = undefined;
    if (disposed || timeoutMs === undefined || controller.signal.aborted) return;
    timer = callLater(timeoutMs, () => {
      if (disposed || controller.signal.aborted) return;
      timedOutFlag = true;
      controller.abort(timeoutReason);
    });
  };

  arm();

  return {
    signal: controller.signal,
    abortReason: timeoutReason,
    touch: () => arm(),
    timedOut: () => timedOutFlag,
    dispose: () => {
      if (disposed) return;
      disposed = true;
      timer?.cancel();
      timer = undefined;
      parentSignal.removeEventListener('abort', onParentAbort);
    },
  };
}

const STOPS: readonly string[] = ['stop', 'tools', 'length'];

/** Whether this result is a reply a scheduling turn may adopt. */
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

export type PendingAttempt = { number: number; status: 'pending'; startedAt: string };

export type AttemptRecord =
  | PendingAttempt
  | {
      number: number;
      status: 'succeeded';
      startedAt?: string;
      text: string;
      blocks: ContentBlock[];
      stop: ModelResult['stop'];
      toolCalls?: ModelResult['toolCalls'];
      finishedAt: string;
      usage?: Usage;
      finalFields?: readonly UsageField[];
      schedulingAccepted?: true;
    }
  | {
      number: number;
      status: 'failed';
      startedAt?: string;
      error: { code: string; details?: PublicDiagnostics };
      finishedAt: string;
      usage?: Usage;
      finalFields?: readonly UsageField[];
    };

/** Structural wire-sendable request contract satisfied by `FrozenRequest` without L2->L4 coupling. */
export type AttemptRequest = {
  readonly model: string;
  readonly wireModel: string;
  readonly modelBindingHash?: string;
  readonly messages: ModelMessage[];
  readonly maxOutputTokens: number;
  readonly effort?: ReasoningEffort;
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly responseFormat?: ModelPayload['responseFormat'];
};

export type AttemptBounds<TRequest extends AttemptRequest = AttemptRequest> = {
  signal: AbortSignal;
  deadlineAt?: string;
  streamIdleTimeoutMs?: number;
  outbound?: (request: TRequest) => AttemptRequest;
  onTransportConfirmed?: () => void;
  schedulingSignal?: AbortSignal;
};

export class AttemptAborted extends Error {
  constructor(readonly reason: 'deadline' | 'cancelled') {
    super(reason);
    this.name = 'AttemptAborted';
  }
}

const FAILED_OBSERVATIONS = new WeakMap<object, Observation>();

function remember<T>(terminal: T, observed: Observation): T {
  if (typeof terminal === 'object' && terminal !== null) {
    FAILED_OBSERVATIONS.set(terminal, { usage: { ...observed.usage }, finalFields: new Set(observed.finalFields) });
  }
  return terminal;
}

function remembered(cause: unknown): Observation | undefined {
  if (typeof cause !== 'object' || cause === null) return undefined;
  return FAILED_OBSERVATIONS.get(cause);
}

function metricKeys(usage: Usage | undefined, finalFields: readonly UsageField[] | undefined): { usage?: Usage; finalFields?: readonly UsageField[] } {
  return {
    ...(usage === undefined || Object.keys(usage).length === 0 ? {} : { usage }),
    ...(finalFields === undefined || finalFields.length === 0 ? {} : { finalFields }),
  };
}

function metricsOf(observed: Observation | undefined): { usage?: Usage; finalFields?: readonly UsageField[] } {
  if (observed === undefined) return {};
  return metricKeys(observed.usage, [...observed.finalFields]);
}

function confirmTransport<TRequest extends AttemptRequest>(
  bounds: AttemptBounds<TRequest>,
  signal: AbortSignal,
): (() => void) | undefined {
  if (bounds.onTransportConfirmed === undefined) return undefined;
  let confirmed = false;
  return () => {
    if (confirmed || signal.aborted || expired(bounds.deadlineAt)) return;
    confirmed = true;
    bounds.onTransportConfirmed?.();
  };
}

function abortReason<TRequest extends AttemptRequest>(bounds: AttemptBounds<TRequest>): 'deadline' | 'cancelled' | null {
  // Strict preemption precedence: external cancel / interrupt (`bounds.signal`) > `turnDurationMs` (`deadlineAt`).
  if (bounds.signal.aborted) return 'cancelled';
  if (expired(bounds.deadlineAt)) return 'deadline';
  return null;
}

function schedulingFailure<TRequest extends AttemptRequest>(
  bounds: AttemptBounds<TRequest>,
  reason: unknown,
): ServiceError | undefined {
  if (!(reason instanceof ServiceError) || bounds.schedulingSignal?.reason !== reason) return undefined;
  return reason;
}

function stopReason<TRequest extends AttemptRequest>(
  controller: AbortController,
  bounds: AttemptBounds<TRequest>,
  idleAbortReason?: unknown,
): 'deadline' | 'cancelled' | null {
  if (bounds.signal.aborted) return 'cancelled';
  if (expired(bounds.deadlineAt)) return 'deadline';
  if (controller.signal.aborted) {
    if (idleAbortReason !== undefined && controller.signal.reason === idleAbortReason) {
      return null;
    }
    if (schedulingFailure(bounds, controller.signal.reason) !== undefined) {
      return null;
    }
    return controller.signal.reason === 'deadline' ? 'deadline' : 'cancelled';
  }
  return null;
}

function boundTerminal<TRequest extends AttemptRequest>(
  controller: AbortController,
  bounds: AttemptBounds<TRequest>,
  idleAbortReason?: unknown,
): AttemptAborted | ServiceError | null {
  const reason = stopReason(controller, bounds, idleAbortReason);
  if (reason !== null) return new AttemptAborted(reason);
  const scheduled = schedulingFailure(bounds, controller.signal.reason);
  if (controller.signal.aborted && scheduled !== undefined) return scheduled;
  return null;
}

function armDeadline(controller: AbortController, deadlineAt: string | undefined): NodeJS.Timeout | undefined {
  if (deadlineAt === undefined) return undefined;
  return setTimeout(() => controller.abort('deadline'), Math.max(0, millisecondsUntil(deadlineAt)));
}

function reported(result: ModelResult, observed: Observation): ModelResult {
  return {
    ...result,
    ...(Object.keys(observed.usage).length === 0 ? {} : { usage: observed.usage }),
    ...(observed.finalFields.size === 0 ? {} : { finalFields: [...observed.finalFields] }),
  };
}

function trySelectedEntry(provider: Provider, modelKey: string): ProviderModel | undefined {
  if (!Array.isArray(provider.models)) return undefined;
  const slash = modelKey.indexOf('/');
  if (slash <= 0 || slash === modelKey.length - 1) return undefined;
  if (modelKey.slice(0, slash) !== provider.id) return undefined;
  const modelId = modelKey.slice(slash + 1);
  let matched: ProviderModel | undefined;
  for (const entry of provider.models) {
    if (entry.id !== modelId) continue;
    if (matched !== undefined) return undefined;
    matched = entry;
  }
  return matched;
}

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

function providerResponse(event: ModelEvent): boolean {
  return event.type === 'delta' || event.type === 'usage' || event.type === 'result';
}

async function consume(
  protocol: ProviderProtocol,
  provider: Provider,
  request: AttemptRequest,
  secret: string,
  signal: AbortSignal,
  observed: AttemptObservation,
  confirm: (() => void) | undefined,
  onChunk?: () => void,
): Promise<ModelResult | null> {
  const payload: ModelPayload = {
    model: request.wireModel,
    activeModelKey: request.model,
    ...(request.modelBindingHash === undefined ? {} : { activeModelBindingHash: request.modelBindingHash }),
    messages: request.messages,
    maxOutputTokens: request.maxOutputTokens,
    ...(request.effort === undefined ? {} : { effort: request.effort }),
    ...(request.tools === undefined ? {} : { tools: request.tools }),
    ...(request.toolChoice === undefined ? {} : { toolChoice: request.toolChoice }),
    ...(request.responseFormat === undefined ? {} : { responseFormat: request.responseFormat }),
  };
  const defaultProxy = defaultProtocolProxyOf(protocol);
  const isBuiltinProtocol = defaultProxy !== undefined
    || protocol === chatCompletions
    || protocol === openaiResponses
    || protocol === anthropicMessages;
  const rawEntry = isBuiltinProtocol
    ? selectedEntry(provider, request.model)
    : trySelectedEntry(provider, request.model);
  const effectiveProvider = rawEntry !== undefined ? resolveEffectiveProvider(provider, rawEntry) : provider;
  const capabilityEntry = rawEntry !== undefined ? stripModelTransportOverrides(rawEntry) : undefined;
  const sent = {
    provider: effectiveProvider,
    payload,
    secret,
    ...(confirm === undefined ? {} : { onTransportConfirmed: confirm }),
  };
  const events = defaultProxy !== undefined
    ? streamDefaultProtocol(sent, signal, capabilityEntry, defaultProxy)
    : protocol === chatCompletions
      ? streamChatCompletions(sent, signal, capabilityEntry)
      : protocol === openaiResponses
        ? streamOpenaiResponses(sent, signal, capabilityEntry)
        : protocol === anthropicMessages
          ? streamAnthropicMessages(sent, signal, capabilityEntry)
          : protocol.stream(sent, signal);
  let result: ModelResult | null = null;
  for await (const event of events) {
    onChunk?.();
    if (!isJsonObject(event) || typeof (event as { type?: unknown }).type !== 'string') {
      throw invalidStreamError('invalid-result-shape');
    }
    if (confirm !== undefined && providerResponse(event)) confirm();
    if (event.type === 'usage' || (event.type === 'result' && !observed.discarded)) observed.observe(event);
    else if (event.type === 'delta') observed.observeDelta(event);
    result = event.type === 'result' ? event : result;
  }
  if (result === null) return null;
  return reported(result, observed.snapshot());
}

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
  'reasoningFormat',
  'reasoningSummary',
];

function responseBlocks(text: string, value: unknown): ContentBlock[] {
  if (value === undefined) return text === '' ? [] : [{ type: 'text', text }];
  if (!Array.isArray(value)) throw invalidStreamError('invalid-content-block');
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
      throw invalidStreamError('invalid-content-block');
    }
    const ownKeys = Reflect.ownKeys(entry);
    if (entry.type === 'text') {
      if (ownKeys.length !== 2) throw invalidStreamError('invalid-content-block');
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
          throw invalidStreamError('invalid-content-block');
        }
        const fieldVal = rec[key];
        if (typeof fieldVal !== 'string' || fieldVal === '') {
          throw invalidStreamError('invalid-content-block');
        }
        if (key === 'reasoningFormat' && fieldVal !== 'content' && fieldVal !== 'summary') {
          throw invalidStreamError('invalid-content-block');
        }
        (copied as Record<string, unknown>)[key] = fieldVal;
      }
      blocks.push(copied);
    } else {
      throw invalidStreamError('invalid-content-block');
    }
  }
  if (plain.join('') !== text) throw invalidStreamError('invalid-content-block');
  return blocks;
}

function validated(result: ModelResult | null): ModelResult & { blocks: ContentBlock[] } {
  if (result === null || typeof result.text !== 'string') throw invalidStreamError('invalid-result-shape');
  if (!STOPS.includes(result.stop)) throw invalidStreamError('invalid-result-shape');
  if (result.stop === 'tools' && (!Array.isArray(result.toolCalls) || result.toolCalls.length === 0)) {
    throw invalidStreamError('empty-tool-stop');
  }
  return { ...result, blocks: responseBlocks(result.text, result.blocks) };
}

/** Send one prepared model request exactly once and return its validated result event. */
export async function runAttempt<TRequest extends AttemptRequest = AttemptRequest>(
  protocol: ProviderProtocol,
  provider: Provider,
  request: TRequest,
  secret: string,
  bounds: AttemptBounds<TRequest>,
  observed = new AttemptObservation(),
): Promise<ModelResult> {
  const late = abortReason(bounds);
  if (late !== null) throw new AttemptAborted(late);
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
  const attemptStartedMs = epochMs(now());
  const attemptElapsedMs = (): number => clampElapsedMs(attemptStartedMs, epochMs(now()));
  const makeIdleTimeoutError = (): ModelError =>
    new ModelError(
      'stream-idle-timeout',
      true,
      0,
      streamIdleTimeoutDetails(bounds.streamIdleTimeoutMs!, attemptStartedMs, epochMs(now())),
    );
  let started = false;
  try {
    const sent = bounds.outbound === undefined ? request : bounds.outbound(request);
    started = observed.start(controller);
    if (!started) throw invalidStreamError('invalid-result-shape');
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
    // Strict preemption precedence: external cancel / interrupt > turnDurationMs (deadlineAt) > stream-idle-timeout.
    const bound = boundTerminal(controller, bounds, idleWatchdog.abortReason);
    if (bound !== null) throw remember(bound, observed.snapshot());
    if (idleWatchdog.timedOut()) {
      throw remember(makeIdleTimeoutError(), observed.snapshot());
    }
    if (outcome === 'aborted') throw remember(new AttemptAborted('cancelled'), observed.snapshot());
    if (outcome === null) {
      throw remember(
        new ModelError('incomplete-stream', true, 0, { elapsedMs: attemptElapsedMs() }),
        observed.snapshot(),
      );
    }
    return remember(validated(outcome), observed.snapshot());
  } catch (error) {
    const bound = boundTerminal(controller, bounds, idleWatchdog.abortReason);
    if (bound !== null) throw remember(bound, observed.snapshot());
    if (idleWatchdog.timedOut()) {
      const idleErr = error instanceof ModelError
        && error.code === 'stream-idle-timeout'
        && error !== idleWatchdog.abortReason
        && typeof error.details?.elapsedMs === 'number'
        ? error
        : makeIdleTimeoutError();
      throw remember(idleErr, observed.snapshot());
    }
    if (error instanceof AttemptAborted) throw error;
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

export function pendingAttempt(number = 1): PendingAttempt {
  return { number, status: 'pending', startedAt: now() };
}

export function succeededAttempt(result: ModelResult, startedAt?: string, number = 1): AttemptRecord {
  const complete = validated(result);
  return {
    number,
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

function declaredDetails(cause: unknown): unknown {
  if (typeof cause !== 'object' || cause === null) return undefined;
  return (cause as { details?: unknown }).details;
}

export function failedAttempt(code: string, startedAt?: string, cause?: unknown, number = 1): AttemptRecord {
  const diagnostics = publicDiagnostics(code, declaredDetails(cause));
  return {
    number,
    status: 'failed',
    ...(startedAt === undefined ? {} : { startedAt }),
    error: { code, ...(diagnostics === undefined ? {} : { details: diagnostics }) },
    finishedAt: now(),
    ...metricsOf(remembered(cause)),
  };
}

export function stoppedUnknownAttempt(attempt: AttemptRecord): AttemptRecord {
  const base = attempt as { number: number; startedAt?: string; usage?: Usage; finalFields?: readonly UsageField[] };
  return {
    number: base.number,
    status: 'failed',
    ...(base.startedAt === undefined ? {} : { startedAt: base.startedAt }),
    error: { code: 'interrupted-by-crash' },
    finishedAt: now(),
    ...metricKeys(base.usage, base.finalFields),
  };
}
