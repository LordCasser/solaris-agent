/** Blocking conversation compaction over one authorized fixed history version. */
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelResult, ProviderProtocol } from '../../llm/types.js';
import { closedStepEnds } from '../../records/closure.js';
import { parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';
import { expired } from '../../util/time.js';
import { NOTE, adopted, checkSummary, checkedCompactions, closedRange, compactionKey, fits, newCompaction, replacementMessages, summaryInput, summaryReferences } from '../context/compaction.js';
import type { CompactionRecord, Span } from '../context/compaction.js';
import { buildInteractiveMessages } from '../context/messages.js';
import type { HistoryMessage } from '../context/messages.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import { AttemptAborted, failedAttempt, pendingAttempt, publicDiagnostics, runAttempt, stoppedUnknownAttempt, succeededAttempt } from '../model/attempt.js';
import type { AttemptRecord, PublicDiagnostics } from '../model/attempt.js';
import { buildRequest } from '../model/request.js';
import type { ObservationPort } from '../model/observation.js';
import type { FrozenRequest } from '../model/request.js';
import { retainedScheduleHistory } from '../model/scheduleProjection.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../model/skillText.js';
import { disclosurePrompt } from '../model/skillCatalog.js';
import { discoveryStatusText } from '../tool/discovery.js';
import { RECALL_HINT, declaresSystemRecall, recallSchema, withRecallTools } from '../recall/recall.js';
import { READ_ARTIFACT_TOOL, RECALL_TOOL } from '../tool/registry.js';
import { cancelledAttempt } from './dispatch.js';
import type { DispatchResult } from './dispatch.js';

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
  check(model: string): void;
  secret(): string;
  recordAttempt(ref: string, attempt: AttemptRecord): boolean;
  /** Copy one summary request for the provider. The frozen record stays unchanged. */
  outbound?(request: FrozenRequest): FrozenRequest;
  /** Check the whole source set one summary request is about to send. */
  authorizeSources(request: FrozenRequest): void;
  /** False when the original input stopped; the adapter also checks current branch. */
  append(changes: readonly Change[]): boolean;
  /** Charge one summary send against this conversation's own model ceiling.

      The trigger reads it before the summary request and its marker are
      frozen, and every attempt reads it again before its pending record, so a
      position that cannot be sampled leaves no half-written start and a retry
      is exactly one more call. A refusal throws `model-limit` out of this
      module and the owning carrier settles it; only conversations whose own
      rounds spend a channel ceiling pass this. */
  charge?(): void;
  /** Frozen channel synthesis policy copied onto newly adopted replacement answers. */
  readonly recallSynthesis?: boolean;
};

/** Preserve stop priority before either authorization or any new commit. */
function stopped(port: Pick<CompactionPort, 'settled' | 'signal'>): boolean {
  return port.settled() || port.signal.aborted;
}

function checkDeadline(port: Pick<CompactionPort, 'deadlineAt'>): void {
  if (expired(port.deadlineAt)) throw new ServiceError('deadline');
}

/** Authorize the input only when its budget would change what the caller observes. */
function authorizeBudgetAction(port: CompactionPort, history: ContextHistory, request: FrozenRequest): boolean {
  try {
    port.check(request.model);
    if (stopped(port)) return false;
    checkDeadline(port);
    history.recheck();
    if (stopped(port)) return false;
    checkDeadline(port);
    port.authorizeSources(request);
  } catch (error) {
    if (stopped(port)) return false;
    checkDeadline(port);
    throw error;
  }
  if (stopped(port)) return false;
  checkDeadline(port);
  return true;
}

/** Conversation answers that may spend the one compaction chance, including delegated children. */
const COMPACT_ORIGINS: ReadonlySet<string> = new Set([
  'interactive-turn', 'investigation', 'loop-round', 'child-interactive', 'child-workflow', 'child-loop',
]);

/** The two dispatches one summary request may spend, shared by both directions. */
export const SUMMARY_ATTEMPTS = 2;

/** The verdicts a resumed opportunity reports to recovery: its block was
    adopted, or it ended without one — a refused candidate, both attempts
    spent, or a replacement that still does not fit, which is the same
    `context-budget` the interrupted round would have failed with. `null` means
    nothing was written and the caller's own settlement keeps its verdict. */
export const SUMMARY_ADOPTED = 'adopted';
export const SUMMARY_BUDGET = 'context-budget';
export type SummaryResume = typeof SUMMARY_ADOPTED | typeof SUMMARY_BUDGET | null;

/** A conversation answer that has not already spent its compaction chance. */
function compressible(request: FrozenRequest): boolean {
  return request.purpose === 'answer' && request.compactionAttempted !== true && COMPACT_ORIGINS.has(request.origin);
}

/** Whether this request's own input already owns an open compaction position.

    The round and recovery share one read of that fact: the trigger refuses to
    spend the position again, and recovery resumes exactly it. */
function alreadyOpen(records: ReadonlyMap<string, unknown>, request: FrozenRequest): boolean {
  const owner: unknown = request.owner;
  if (!isJsonObject(owner) || typeof owner.submissionId !== 'string') return false;
  return unfinishedCompactions(records, owner.submissionId).length > 0;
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
  const request = frozen.record;
  const budget = requestInputAllowance(request, port.model.contextTokens);
  const over = !fits(estimateProjectedTokens(request, candidate => port.outbound?.(candidate) ?? candidate), budget);
  if (!over && !overflow) return frozen;
  // Only a decision changed by the skill projection needs an extra early read.
  const skillTriggered = over && fits(estimateProjectedTokens(request), budget);
  if (skillTriggered && !authorizeBudgetAction(port, history, request)) return null;
  if (budget <= 0) throw new ServiceError('context-budget');
  if (!compressible(request)) {
    if (overflow) return frozen;
    throw new ServiceError('context-budget');
  }
  if (alreadyOpen(history.records, request)) {
    // This position's one chance is already committed and still open: the
    // crash left it to recovery, and this round must not open a second
    // summary for the same input. The input lands as a budget failure.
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
  const input = summaryInput(history.original, span.historyId, span, previous === null ? undefined : history.messages, history.records);
  const summary = buildRequest({ model: request.model, sampling: { maxOutputTokens: request.maxOutputTokens } },
    { provider: port.provider, entry: port.model }, input.messages, {
    origin: request.origin, purpose: 'summary', owner: request.owner,
  });
  summary.record.summaryFor = frozen.requestRef;
  summary.record.summaryMaterialVersion = 1;
  // The summary serves the same input, so it keeps that input's selected
  // sources; a replacement inherits them from the record it replaces.
  if (request.sources !== undefined && request.sources.length > 0) summary.record.sources = [...request.sources];
  if (request.historySource !== undefined) summary.record.historySource = {
    ...structuredClone(request.historySource), range: { from: span.from, to: span.to },
  };
  // All source attributes, including the wire identity and output ceiling, stay frozen.
  summary.record.wireModel = request.wireModel;
  summary.record.maxOutputTokens = request.maxOutputTokens;
  if (request.modelBindingHash === undefined) delete summary.record.modelBindingHash;
  else summary.record.modelBindingHash = request.modelBindingHash;
  summary.record.contextBudget = request.contextBudget === undefined ? undefined : { ...request.contextBudget };
  const summaryEstimate = estimateProjectedTokens(summary.record, candidate => port.outbound?.(candidate) ?? candidate);
  setOutboundTokenEstimate(summary.record, summaryEstimate, port.model.contextTokens);
  const summaryBudget = requestInputAllowance(summary.record, port.model.contextTokens);
  if (!fits(summaryEstimate, summaryBudget)) {
    if (!skillTriggered && fits(estimateProjectedTokens(summary.record), summaryBudget) && !authorizeBudgetAction(port, history, summary.record)) return null;
    throw new ServiceError('context-budget');
  }
  const fact = newCompaction(frozen.requestRef, summary.ref, span, previous === null ? {} : { previous: previous.source });
  // The summary attempt is this conversation's own model call, so the
  // remaining channel ceiling is checked before the request and its marker are
  // frozen: a position that cannot be sampled leaves no half-written start.
  port.charge?.();
  if (!port.append([
    { id: `request:${frozen.requestRef}`, value: { ...request, compactionAttempted: true } },
    { id: compactionKey(frozen.requestRef), value: fact },
    { id: `request:${summary.ref}`, value: summary.record },
  ])) return null;
  return summarizeAndAdopt(port, history, frozen, fact, span, summary.ref, summary.record, input.references);
}

/** Only the summary path yields; an input that fits keeps the old dispatch timing. */
async function summarizeAndAdopt(port: CompactionPort, history: ContextHistory, frozen: FrozenAnswer, fact: CompactionRecord, span: Span, ref: string, request: FrozenRequest, references: readonly string[]): Promise<FrozenAnswer | null> {
  const candidate = await sampleSummary(port, history, ref, request);
  if (stopped(port)) return null;
  checkDeadline(port);
  const verdict = checkSummary(candidate, references);
  if (!verdict.accepted) throw new ServiceError('context-budget');
  return adoptSummary(port, history, frozen, fact, span, verdict.text);
}

/** Retry only a failed model dispatch, under the same request and original bounds.

    `first` is the ordinal this call starts at: a round starts at 1, and
    recovery continues at the next number of the same committed request, so the
    two-attempt ceiling covers both directions and no third send exists. Each
    send is charged against the conversation's own channel ceiling first, so a
    retry is one more call and never a second charge for the attempts already
    recorded behind it. */
export async function sampleSummary(port: Omit<CompactionPort, 'append'>, history: Pick<ContextHistory, 'recheck'>, ref: string, request: FrozenRequest, first = 1): Promise<ModelResult | null> {
  for (let number = first; number <= SUMMARY_ATTEMPTS; number += 1) {
    if (stopped(port)) return null;
    checkDeadline(port);
    port.check(request.model);
    const secret = port.secret();
    if (stopped(port)) return null;
    checkDeadline(port);
    // This attempt is the conversation's own model call, whether the trigger
    // opened it or recovery resumed the frozen request: the charge lands
    // before the send window, so a refused attempt leaves no record and never
    // reaches the provider.
    port.charge?.();
    // Every summary attempt owns the dispatch window (design-f12 D4): the
    // execute check and credential resolution above may re-enter the business
    // and revoke a source, so the frozen History's current read right and the
    // summary's own `sources` are rechecked once after the last of them and
    // before the attempt exists — the refusal follows the same failure path as
    // the adoption recheck and never reaches the provider.
    history.recheck();
    port.authorizeSources(request);
    if (stopped(port)) return null;
    checkDeadline(port);
    const estimate = estimateProjectedTokens(request, candidate => port.outbound?.(candidate) ?? candidate);
    if (!fits(estimate, requestInputAllowance(request, port.model.contextTokens))) return null;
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
    const attempt = { ...succeededAttempt(result, pending.startedAt), number,
      ...(request.origin === 'manual-compaction' && result.toolCalls?.length ? { summaryHadToolCalls: true } : {}) };
    if (!port.recordAttempt(ref, attempt)) return null;
    return result;
  }
  return null;
}

/** Re-authorize the captured original sources and atomically publish the replacement. */
function adoptSummary(port: CompactionPort, history: ContextHistory, frozen: FrozenAnswer, fact: CompactionRecord, span: Span, text: string): FrozenAnswer | null {
  if (stopped(port)) return null;
  checkDeadline(port);
  const source = frozen.record;
  const messages = replacementMessages(history.original, span, text);
  const block = messages.find(message => message.content.startsWith(NOTE));
  if (block === undefined) throw new ServiceError('corrupt-session', 503);
  block.content = `${block.content}\n\n${RECALL_HINT}`;
  const tools = withRecallTools(source.tools, recallSchema(RECALL_TOOL), recallSchema(READ_ARTIFACT_TOOL));
  const projected = buildInteractiveMessages(messages);
  const status = discoveryStatusText(source.messages);
  const replacement = buildRequest({ model: source.model, sampling: { maxOutputTokens: source.maxOutputTokens } },
    { provider: port.provider, entry: port.model }, status === undefined ? projected : [...projected, { role: 'system', content: status }],
    { origin: source.origin, purpose: source.purpose, owner: source.owner }, tools);
  const record: FrozenRequest = {
    ...source, messages: replacement.record.messages, tools: replacement.record.tools, frozenAt: replacement.record.frozenAt,
    replaces: frozen.requestRef, compactionAttempted: true,
    ...(port.recallSynthesis === true && declaresSystemRecall(replacement.record.tools, recallSchema(RECALL_TOOL)) ? { recallSynthesis: true } : {}),
  };
  // The freed window does not reopen a large catalog as a full listing.
  // The replacement keeps the source answer's mode, metadata and loadable ids.
  if (source.skillDisclosure !== undefined) {
    record.messages = [...record.messages, { role: 'system', content: disclosurePrompt(source.skillDisclosure) }];
    record.skillDisclosure = source.skillDisclosure;
  }
  if (source.historySource !== undefined) record.historySource = structuredClone(source.historySource);
  if (source.scheduling !== undefined) record.scheduling = structuredClone(source.scheduling);
  if (source.schedulingHistory !== undefined) {
    const retained = retainedScheduleHistory(record.messages, source.schedulingHistory);
    if (retained.length === 0) delete record.schedulingHistory;
    else record.schedulingHistory = structuredClone(retained);
  }
  // The replacement changes input only: retain the source's original W/O/H,
  // while estimating its actual new messages and original frozen tool schemas.
  const estimate = estimateProjectedTokens(record, candidate => port.outbound?.(candidate) ?? candidate);
  setOutboundTokenEstimate(record, estimate, port.model.contextTokens);
  const budget = requestInputAllowance(record, port.model.contextTokens);
  if (!fits(estimate, budget)) {
    if (fits(estimateProjectedTokens(record), budget) && !authorizeBudgetAction(port, history, record)) return null;
    throw new ServiceError('context-budget');
  }
  if (stopped(port)) return null;
  checkDeadline(port);
  // Freeze and measure before the final read/execute callbacks. Both callbacks
  // may synchronously stop the input, so no authorization result outranks it.
  history.recheck();
  if (stopped(port)) return null;
  checkDeadline(port);
  try {
    port.check(source.model);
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

/** One compaction an input left committed but unfinished: its range, its
    summary request and the answer request that frozen summary serves. */
export type UnfinishedCompaction = {
  readonly source: string;
  readonly sourceRequest: FrozenRequest;
  readonly summary: string;
  readonly summaryRequest: FrozenRequest;
  readonly span: CompactionRecord;
};

/** Every compaction this input left committed but unfinished.

    A compaction stays unfinished while its record carries no `replacement`,
    its source request still carries the spent marker and is this input's
    latest answer request, and the summary request it froze is on record. Two
    readers share the fact: the trigger refuses to spend that position again,
    and recovery resumes exactly it. */
export function unfinishedCompactions(records: ReadonlyMap<string, unknown>, requestId: string): UnfinishedCompaction[] {
  const found: UnfinishedCompaction[] = [];
  for (const span of checkedCompactions(records).values()) {
    if (span.replacement !== undefined) continue;
    const source = records.get(`request:${span.source}`);
    if (!ownedAnswer(source, requestId) || source.compactionAttempted !== true) continue;
    const summary = records.get(`request:${span.summary}`);
    if (!isJsonObject(summary) || summary.purpose !== 'summary' || summary.summaryFor !== span.source) {
      throw new ServiceError('corrupt-session', 503);
    }
    // A later answer request of the same input replaced this position; only
    // the current one may still be resumed.
    if (superseded(records, span.source, requestId)) continue;
    found.push({ source: span.source, sourceRequest: source, summary: span.summary, summaryRequest: summary as FrozenRequest, span });
  }
  return found;
}

/** Whether one committed request is this input's conversation answer. */
function ownedAnswer(request: unknown, requestId: string): request is FrozenRequest {
  if (!isJsonObject(request) || request.purpose !== 'answer') return false;
  const owner = request.owner;
  return isJsonObject(owner) && owner.submissionId === requestId;
}

/** The conversation one request answered in, as its owner names it. */
function frozenConversation(request: FrozenRequest): string | undefined {
  const owner: unknown = request.owner;
  const key = isJsonObject(owner) ? owner.conversationKey : undefined;
  return typeof key === 'string' && key !== '' ? key : undefined;
}

/** One adopted compaction a conversation still has to dispatch. */
export type CompactionContinuation = {
  /** The request the compaction replaces; its journal id is the span suffix. */
  readonly source: string;
  /** The adopted request that continues the original conversation and turn. */
  readonly replacement: string;
  readonly replacementRequest: FrozenRequest;
  /** The conversation whose own carrier continues the replacement. */
  readonly conversationKey: string;
};

/** Adopted replacements one input still owes its conversations.

    An adoption is not the input's answer: the replacement request is what
    continues the original conversation and turn. The position stays open while
    the replacement is still the latest answer of its own input, so a later
    answer retires it exactly like an unfinished summary, and the caller decides
    whether that conversation's carrier can still take it. */
export function adoptedContinuations(records: ReadonlyMap<string, unknown>, requestId: string): CompactionContinuation[] {
  const found: CompactionContinuation[] = [];
  for (const span of checkedCompactions(records).values()) {
    const replacementRef = span.replacement;
    if (replacementRef === undefined) continue;
    const source = records.get(`request:${span.source}`);
    if (!ownedAnswer(source, requestId)) continue;
    const conversationKey = frozenConversation(source);
    if (conversationKey === undefined) throw new ServiceError('corrupt-session', 503);
    const replacement = records.get(`request:${replacementRef}`);
    if (!isJsonObject(replacement) || replacement.purpose !== 'answer' || replacement.replaces !== span.source) {
      throw new ServiceError('corrupt-session', 503);
    }
    if (superseded(records, replacementRef, requestId)) continue;
    found.push({ source: span.source, replacement: replacementRef, replacementRequest: replacement as FrozenRequest, conversationKey });
  }
  return found;
}

/** Whether a later answer, committed assistant message, or recall request already consumed `source`.

    Journal records keep first-insertion order, which is commit order, so an
    adopted replacement stays open only until its response commits a message,
    starts a recall synthesis, or is followed by another answer of that input. */
function superseded(records: ReadonlyMap<string, unknown>, source: string, requestId: string): boolean {
  let seen = false;
  for (const [key, value] of records) {
    if (key === `request:${source}`) seen = true;
    else if (seen && key.startsWith('interrupt:') && isJsonObject(value) && value.requestRef === source) return true;
    else if (seen && key.startsWith('request:') && ownedAnswer(value, requestId)) return true;
    else if (seen && key.startsWith('message:') && isJsonObject(value) && value.role === 'assistant' && value.responseRef === source) return true;
    else if (seen && key.startsWith('request:') && isJsonObject(value) && value.purpose === 'recall' && isJsonObject(value.recallFor) && value.recallFor.answerRef === source) return true;
  }
  return false;
}

/** Every committed attempt of one frozen request, oldest first.

    Journal records keep first-insertion order, but the attempt id carries the
    ordinal a resend continues from and the same number can be recorded under
    both its keyed and legacy forms, so the forms are deduplicated and ordered
    by that ordinal here. */
function attemptForms(records: ReadonlyMap<string, unknown>, requestRef: string): { readonly number: number; readonly value: Record<string, unknown> }[] {
  const forms: Array<{ id: string; value: Record<string, unknown>; requestRef: string; number: number }> = [];
  for (const [id, value] of records) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || parsed.requestRef !== requestRef || !isJsonObject(value)) continue;
    const number = parsed.number ?? (typeof value.number === 'number' ? value.number : 0);
    if (!Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value, requestRef, number });
  }
  return uniqueAttemptForms(forms).sort((left, right) => left.number - right.number);
}

/** The candidate one interrupted summary already saved, if its send ended.

    The succeeded attempt keeps the whole answer; a request result written
    beside it lacks only the ordered blocks, so it stands in when no attempt
    record survived. Neither carries the tool calls the original result had,
    so a summary that ended on `tools` is still refused as not stopped. */
export function savedCandidate(records: ReadonlyMap<string, unknown>, summaryRef: string): ModelResult | null {
  const succeeded = attemptForms(records, summaryRef).filter(form => form.value.status === 'succeeded').at(-1);
  if (succeeded !== undefined) {
    // A custom protocol can report tool calls even on a plain stop. Recovery
    // must reject that saved summary exactly as the live validator would.
    const candidate = candidateOf(succeeded.value.text, succeeded.value.summaryHadToolCalls === true ? 'tools' : succeeded.value.stop);
    if (candidate === null) throw new ServiceError('corrupt-session', 503);
    return candidate;
  }
  const stored: unknown = records.get(`request:${summaryRef}`);
  const result = isJsonObject(stored) ? stored.result : undefined;
  return isJsonObject(result) ? candidateOf(result.text, result.stop) : null;
}

/** Whether recovery has to sample this summary before it can judge a candidate. */
export function willResendSummary(records: ReadonlyMap<string, unknown>, summaryRef: string): boolean {
  if (savedCandidate(records, summaryRef) !== null) return false;
  const latest = attemptForms(records, summaryRef).at(-1);
  return (latest?.number ?? 0) < SUMMARY_ATTEMPTS;
}

/** One replayed candidate body as a result the check can judge. */
function candidateOf(text: unknown, stop: unknown): ModelResult | null {
  if (typeof text !== 'string') return null;
  if (stop !== 'stop' && stop !== 'tools' && stop !== 'length') return null;
  return { text, stop };
}

/** The verdict one interrupted round already committed for its send. */
export type ContinuationCause = { readonly code: string; readonly details?: PublicDiagnostics };

/** What continuing one adopted replacement starts from.

    `saved` is the plain answer the crash already committed: it is handed to the
    same result handler instead of being sampled again. `abandoned` is the
    attempt the crash left pending, closed as `stop-unknown` under its own
    identity, so the resend is that request's next ordinal instead of a second
    send of the same one. `cause` is a failure the interrupted round had already
    judged — recovery keeps that verdict, including the diagnostic its attempt
    record kept, and does not call the model again. `number` is the ordinal a
    resend uses. */
export type ContinuationState = {
  readonly saved: DispatchResult | null;
  readonly abandoned: AttemptRecord | null;
  readonly cause: ContinuationCause | null;
  readonly number: number;
};

/** Read what one frozen replacement's committed attempts already fixed.

    Interactive callers can restore the ordered candidates saved with a result.
    Older results and other carriers retain their existing continuation rules. */
export function continuationState(records: ReadonlyMap<string, unknown>, requestRef: string,
  restoreCandidates?: (attempt: Record<string, unknown>) => DispatchResult['toolCalls']): ContinuationState {
  const latest = attemptForms(records, requestRef).at(-1);
  const number = (latest?.number ?? 0) + 1;
  if (latest === undefined) return { saved: null, abandoned: null, cause: null, number };
  const status = latest.value.status;
  if (status === 'pending') {
    return { saved: null, abandoned: stoppedUnknownAttempt(latest.value as unknown as AttemptRecord), cause: null, number };
  }
  if (status === 'failed') {
    const error = latest.value.error;
    const code = isJsonObject(error) && typeof error.code === 'string' ? error.code : 'internal-error';
    // The diagnostic is read back from the record, not derived again from a
    // cause that no longer exists; the same gate that let it in lets it out.
    const details = publicDiagnostics(isJsonObject(error) ? error.details : undefined);
    // A stop-unknown terminal is the crash itself, not a verdict: the resend
    // continues the same request at the next ordinal.
    const cause = code === 'stop-unknown' ? null : { code, ...(details === undefined ? {} : { details }) };
    return { saved: null, abandoned: null, cause, number };
  }
  if (status === 'succeeded') {
    return { saved: savedAnswer(latest.value, requestRef, restoreCandidates), abandoned: null, cause: null, number };
  }
  return { saved: null, abandoned: null, cause: null, number };
}

/** Replay the saved result through its original decision path; older carriers restore plain stops. */
function savedAnswer(attempt: Record<string, unknown>, requestRef: string,
  restoreCandidates?: (attempt: Record<string, unknown>) => DispatchResult['toolCalls']): DispatchResult | null {
  const blocks = attempt.blocks;
  if (typeof attempt.text !== 'string' || !Array.isArray(blocks)) return null;
  const candidates = restoreCandidates?.(attempt);
  const stop = attempt.stop;
  if (stop !== 'stop' && !(restoreCandidates !== undefined && stop === 'length') && !(stop === 'tools' && candidates !== undefined)) return null;
  return {
    text: attempt.text, stop,
    ...(candidates === undefined ? {} : { toolCalls: candidates }),
    blocks: structuredClone(blocks as NonNullable<DispatchResult['blocks']>),
    responseRef: requestRef,
  };
}

/** The private window and output reservation one frozen request carries. */
function frozenLimits(source: FrozenRequest): { contextTokens: number; reservedOutputTokens: number } {
  const limits: unknown = source.contextBudget;
  if (!isJsonObject(limits) || typeof limits.contextTokens !== 'number' || typeof limits.reservedOutputTokens !== 'number') {
    throw new ServiceError('corrupt-session', 503);
  }
  return { contextTokens: limits.contextTokens, reservedOutputTokens: limits.reservedOutputTokens };
}

/**
 * Finish the compaction an interrupted input left in flight.
 *
 * The committed facts already name the position: the same summary request, the
 * range it covers and the source it serves, over the same History the round
 * authorized. Recovery adopts a candidate the crash had saved; otherwise it
 * resends that exact request at `options.number` under the input's original
 * deadline. A second summary request and a second compaction record are never
 * created. The resend and the adoption keep the round's own checks: the same
 * two-attempt ceiling, the same dispatch-window recheck between the last host
 * callback and the send, the same candidate check, source recheck and budget
 * test before the commit — so a basis revoked or a deadline reached here costs
 * no adoption.
 */
export async function resumeCompaction(port: CompactionPort, history: ContextHistory, position: UnfinishedCompaction, options: {
  /** The candidate the crash already saved; null resends the summary request. */
  readonly saved: ModelResult | null;
  /** The ordinal the resend starts at; a saved candidate never sends. */
  readonly number: number;
}): Promise<SummaryResume> {
  if (stopped(port)) return null;
  checkDeadline(port);
  const references = summaryReferences(history.original, position.span.historyId, position.span);
  let candidate = options.saved;
  if (candidate === null) {
    if (options.number > SUMMARY_ATTEMPTS) return SUMMARY_BUDGET;
    port.check(position.summaryRequest.model);
    candidate = await sampleSummary(port, history, position.summary, position.summaryRequest, options.number);
    // A stop, close or abort ends the resume without a verdict: the caller's
    // own settlement keeps the facts already committed.
    if (candidate === null) return stopped(port) ? null : SUMMARY_BUDGET;
  }
  const verdict = checkSummary(candidate, references);
  if (!verdict.accepted) return SUMMARY_BUDGET;
  port.check(position.sourceRequest.model);
  if (stopped(port)) return null;
  checkDeadline(port);
  history.recheck();
  try {
    const replacement = adoptSummary(port, history, { requestRef: position.source, record: position.sourceRequest },
      position.span, position.span, verdict.text);
    return replacement === null || replacement.requestRef === position.source ? SUMMARY_BUDGET : SUMMARY_ADOPTED;
  } catch (error) {
    // A replacement that still does not fit is this opportunity's own budget
    // verdict, the same code the interrupted round would have failed with.
    if (error instanceof ServiceError && error.code === 'context-budget') return SUMMARY_BUDGET;
    throw error;
  }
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
