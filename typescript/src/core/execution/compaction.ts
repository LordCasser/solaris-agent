/** Blocking conversation compaction over one authorized fixed history version. */
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import type { ModelResult, ProviderProtocol } from '../../llm/types.js';
import { closedStepEnds } from '../../records/closure.js';
import type { Change } from '../../storage/journal.js';
import { expired } from '../../util/time.js';
import { adopted, checkSummary, closedRange, compactionKey, fits, inputBudget, newCompaction, replacementMessages, summaryInput } from '../context/compaction.js';
import type { CompactionRecord, Span } from '../context/compaction.js';
import { buildInteractiveMessages } from '../context/messages.js';
import type { HistoryMessage } from '../context/messages.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import { AttemptAborted, failedAttempt, pendingAttempt, runAttempt, succeededAttempt } from '../model/attempt.js';
import type { AttemptRecord } from '../model/attempt.js';
import { buildRequest } from '../model/request.js';
import type { ObservationPort } from '../model/observation.js';
import type { FrozenRequest } from '../model/request.js';
import { cancelledAttempt } from './dispatch.js';

/** Consumer fields only: session History supplies this structural result. */
export type ContextHistory = {
  readonly historySource: { branchId: string | null; head: string | null; untilCommit: number; conversationKey: string; conversationId: string };
  readonly records: ReadonlyMap<string, unknown>;
  readonly original: readonly ConversationMessage[];
  readonly messages: readonly HistoryMessage[];
  readonly compaction: CompactionRecord | null;
  readonly untilCommit: number;
  /** Current read authorization over the same captured original sources. */
  recheck(): void;
};

export type FrozenAnswer = { readonly requestRef: string; readonly record: FrozenRequest };

/** The existing input's concrete dispatch and synchronous commit boundaries. */
export type CompactionPort = ObservationPort & {
  readonly protocol: ProviderProtocol;
  readonly provider: Provider;
  readonly model: ProviderModel;
  readonly signal: AbortSignal;
  readonly deadlineAt: string | undefined;
  settled(): boolean;
  check(): void;
  secret(): string;
  recordAttempt(ref: string, attempt: AttemptRecord): boolean;
  /** Copy one summary request for the provider. The frozen record stays unchanged. */
  outbound?(request: FrozenRequest): FrozenRequest;
  /** False when the original input stopped; the adapter also checks current branch. */
  append(changes: readonly Change[]): boolean;
};

/** Refuse a dispatch that cannot retain the model's reserved output. */
function budgetFor(model: ProviderModel, request: FrozenRequest): number {
  if (model.contextTokens <= request.maxOutputTokens) throw new ServiceError('context-budget');
  return inputBudget(model.contextTokens, request.maxOutputTokens, 0);
}

/** Preserve stop priority before either authorization or any new commit. */
function stopped(port: CompactionPort): boolean {
  return port.settled() || port.signal.aborted;
}

function checkDeadline(port: CompactionPort): void {
  if (expired(port.deadlineAt)) throw new ServiceError('deadline');
}

/** Conversation answers that may spend the one compaction chance, including delegated children. */
const COMPACT_ORIGINS: ReadonlySet<string> = new Set([
  'interactive-turn', 'investigation', 'loop-round', 'child-interactive', 'child-workflow', 'child-loop',
]);

/** A conversation answer that has not already spent its compaction chance. */
function compressible(request: FrozenRequest): boolean {
  return request.purpose === 'answer' && request.compactionAttempted !== true && COMPACT_ORIGINS.has(request.origin);
}

/**
 * Spend one answer preparation's compression opportunity, then require it to fit.
 * Only the original answer or one atomically adopted replacement can be returned;
 * summary errors leave the original payload and its context-budget failure intact.
 *
 * `overflow` is that same opportunity after the endpoint reported `context-overflow`.
 * The local estimate may still fit. A request already marked `compactionAttempted`
 * is not summarized again: the caller keeps the original payload and fails `context-budget`.
 */
export function compactBeforeDispatch(port: CompactionPort, history: ContextHistory, frozen: FrozenAnswer, overflow = false): FrozenAnswer | null | Promise<FrozenAnswer | null> {
  if (stopped(port)) return null;
  checkDeadline(port);
  const budget = budgetFor(port.model, frozen.record);
  const over = !fits(estimateInputTokens(frozen.record), budget);
  if (!over && !overflow) return frozen;
  const request = frozen.record;
  if (!compressible(request)) {
    if (overflow) return frozen;
    throw new ServiceError('context-budget');
  }
  const key = request.owner.conversationKey;
  const conversation = key === undefined ? undefined : history.records.get(key);
  if (key === undefined || typeof conversation !== 'object' || conversation === null || !('conversationId' in conversation) || typeof conversation.conversationId !== 'string') throw new ServiceError('context-budget');
  const closedEnds = new Set(closedStepEnds(history.records, key, history.original));
  const previous = history.compaction;
  const span = closedRange(conversation.conversationId, {
    messages: history.original, closedEnds, keepRecent: Math.max(1, Math.floor(budget / 4)),
    ...(previous === null ? {} : { previous }),
  });
  if (span === null) throw new ServiceError('context-budget');
  const input = summaryInput(history.original, span.historyId, span, previous === null ? undefined : history.messages);
  const summary = buildRequest({ model: request.model, sampling: { maxOutputTokens: request.maxOutputTokens } }, port.model, input.messages, {
    origin: request.origin, purpose: 'summary', owner: request.owner,
  });
  summary.record.summaryFor = frozen.requestRef;
  // The summary serves the same input, so it keeps that input's selected
  // sources; a replacement inherits them from the record it replaces.
  if (request.sources !== undefined && request.sources.length > 0) summary.record.sources = [...request.sources];
  if (request.historySource !== undefined) summary.record.historySource = {
    ...structuredClone(request.historySource), range: { from: span.from, to: span.to },
  };
  // All source attributes, including the wire identity and output ceiling, stay frozen.
  summary.record.wireModel = request.wireModel;
  if (!fits(estimateInputTokens(summary.record), budget)) throw new ServiceError('context-budget');
  const fact = newCompaction(frozen.requestRef, summary.ref, span, previous === null ? {} : { previous: previous.source });
  if (!port.append([
    { id: `request:${frozen.requestRef}`, value: { ...request, compactionAttempted: true } },
    { id: compactionKey(frozen.requestRef), value: fact },
    { id: `request:${summary.ref}`, value: summary.record },
  ])) return null;
  return summarizeAndAdopt(port, history, frozen, fact, span, summary.ref, summary.record, input.references, budget);
}

/** Only the summary path yields; an input that fits keeps the old dispatch timing. */
async function summarizeAndAdopt(port: CompactionPort, history: ContextHistory, frozen: FrozenAnswer, fact: CompactionRecord, span: Span, ref: string, request: FrozenRequest, references: readonly string[], budget: number): Promise<FrozenAnswer | null> {
  const candidate = await sampleSummary(port, history, ref, request);
  if (stopped(port)) return null;
  checkDeadline(port);
  const verdict = checkSummary(candidate, references);
  if (!verdict.accepted) throw new ServiceError('context-budget');
  return adoptSummary(port, history, frozen, fact, span, verdict.text, budget);
}

/** Retry only a failed model dispatch, under the same request and original bounds. */
async function sampleSummary(port: CompactionPort, history: ContextHistory, ref: string, request: FrozenRequest): Promise<ModelResult | null> {
  for (const number of [1, 2]) {
    if (stopped(port)) return null;
    checkDeadline(port);
    port.check();
    const secret = port.secret();
    if (stopped(port)) return null;
    checkDeadline(port);
    // Every summary attempt owns the dispatch window (design-f12 D4): the
    // execute check and credential resolution above may re-enter the business
    // and revoke a source, so the frozen History's current read right is
    // rechecked once after the last of them and before the attempt exists —
    // the refusal follows the same failure path as the adoption recheck and
    // never reaches the provider.
    history.recheck();
    if (stopped(port)) return null;
    checkDeadline(port);
    const pending = { ...pendingAttempt(), number };
    if (!port.recordAttempt(ref, pending)) return null;
    let result: ModelResult;
    try {
      result = await runAttempt(port.protocol, port.provider, request, secret, {
        signal: port.signal,
        deadlineAt: port.deadlineAt,
        ...(port.outbound === undefined ? {} : { outbound: candidate => port.outbound!(candidate) }),
      }, port.attemptObservation?.(ref, number));
    } catch (error) {
      const code = error instanceof AttemptAborted ? error.reason : error instanceof ModelError || error instanceof ServiceError ? error.code : 'internal-error';
      const terminal = error instanceof AttemptAborted && error.reason === 'cancelled'
        ? cancelledAttempt(pending.startedAt, error)
        : failedAttempt(code, pending.startedAt, error);
      port.recordAttempt(ref, { ...terminal, number });
      if (stopped(port)) return null;
      checkDeadline(port);
      if (error instanceof ModelError) continue;
      if (error instanceof AttemptAborted) throw new ServiceError(error.reason);
      throw error;
    }
    if (!port.recordAttempt(ref, { ...succeededAttempt(result, pending.startedAt), number })) return null;
    return result;
  }
  return null;
}

/** Re-authorize the captured original sources and atomically publish the replacement. */
function adoptSummary(port: CompactionPort, history: ContextHistory, frozen: FrozenAnswer, fact: CompactionRecord, span: Span, text: string, budget: number): FrozenAnswer | null {
  if (stopped(port)) return null;
  checkDeadline(port);
  const source = frozen.record;
  const replacement = buildRequest({ model: source.model, sampling: { maxOutputTokens: source.maxOutputTokens } }, port.model,
    buildInteractiveMessages(replacementMessages(history.original, span, text)),
    { origin: source.origin, purpose: source.purpose, owner: source.owner }, source.tools);
  const record: FrozenRequest = { ...source, messages: replacement.record.messages, frozenAt: replacement.record.frozenAt, replaces: frozen.requestRef, compactionAttempted: true };
  if (source.historySource !== undefined) record.historySource = structuredClone(source.historySource);
  // The replacement changes input only: retain the source's original W/O/H,
  // while estimating its actual new messages and original frozen tool schemas.
  if (source.contextBudget !== undefined) record.contextBudget = {
    ...source.contextBudget, estimatedInputTokens: estimateInputTokens(record),
  };
  if (!fits(estimateInputTokens(record), budget)) throw new ServiceError('context-budget');
  if (stopped(port)) return null;
  checkDeadline(port);
  // Freeze and measure before the final read/execute callbacks. Both callbacks
  // may synchronously stop the input, so no authorization result outranks it.
  history.recheck();
  if (stopped(port)) return null;
  checkDeadline(port);
  try {
    port.check();
  } catch (error) {
    if (stopped(port)) return null;
    checkDeadline(port);
    throw error;
  }
  if (stopped(port)) return null;
  checkDeadline(port);
  if (!port.append([
    { id: compactionKey(frozen.requestRef), value: adopted(fact, replacement.ref) },
    { id: `request:${replacement.ref}`, value: record },
  ])) return null;
  return { requestRef: replacement.ref, record };
}

/** Follow the request a dispatch is sending, including an overflow replacement.

    Local budget and endpoint overflow share one chance. Adopting a replacement
    retargets later attempt records; returning the original does not. */
export function followCompaction(port: CompactionPort, history: ContextHistory, answer: FrozenAnswer): {
  current(): FrozenAnswer;
  recheck(): void;
  recoverOverflow(): FrozenAnswer | null | Promise<FrozenAnswer | null>;
} {
  let active = answer;
  return {
    current: () => active,
    recheck: () => history.recheck(),
    recoverOverflow: () => {
      const prepared = compactBeforeDispatch(port, history, active, true);
      const adopt = (next: FrozenAnswer | null): FrozenAnswer | null => {
        if (next !== null && next.requestRef !== active.requestRef) active = next;
        return next;
      };
      return prepared instanceof Promise ? prepared.then(adopt) : adopt(prepared);
    },
  };
}
