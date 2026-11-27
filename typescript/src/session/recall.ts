/** Resolve one recall call against the frozen answer's adopted range, with optional auxiliary synthesis.

    History never moves past that answer's bound. A replacement finds its
    same-batch adoption by `replaces` and checks the endpoints on the source
    snapshot. Text is scored only after the page's current read rights pass.
    Optional synthesis freezes at most one `purpose: 'recall'` request and
    dispatches at most one tool-free attempt under the caller's frozen binding,
    owner, deadline, and shared/channel model ceilings. */
import type { Provider } from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelResult } from '../llm/types.js';
import { isJsonObject } from '../util/json.js';
import { expired } from '../util/time.js';
import { checkedCompactions, projectMessages } from '../core/context/compaction.js';
import type { CompactionRecord } from '../core/context/compaction.js';
import { CONVERSATION_KEY } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import { cancelledAttempt } from '../core/execution/dispatch.js';
import { MODEL_CODE, remainingConversationModelCalls, remainingSharedModelCalls, takeModelCall } from '../core/execution/treeQuota.js';
import { AttemptAborted, failedAttempt, pendingAttempt, runAttempt, succeededAttempt } from '../core/model/attempt.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import type { AttemptObservation } from '../core/model/observation.js';
import { buildRequest } from '../core/model/request.js';
import type { FrozenRequest, RecallCandidateLocator, RecallRequestLink } from '../core/model/request.js';
import { frozenBinding } from '../core/model/selection.js';
import { authorizeRequestRead, requestInputAllowance } from '../core/model/skillText.js';
import { parseCall } from '../core/tool/records.js';
import type { RecallExecution, RecallOutcome } from '../core/tool/batch.js';
import { attemptKey } from '../records/attempt.js';
import type { Change } from '../storage/journal.js';
import { valueDigestOf } from '../storage/journalIndex.js';
import {
  recallArguments, recallEvidenceExcerpts, recallItem, recallPage, recallQuery, recallUnits,
  RECALL_RECEIPT_BYTES, scanRecallQuery, searchRecallQuery,
} from '../core/recall/recall.js';
import type { RecallItem } from '../core/recall/recall.js';
import {
  buildRecallReceipt, buildRecallSynthesisMessages, buildSkippedReceipt, hasParentSynthesisRoom,
  recallCandidateLocators, validateSynthesisResult,
} from '../core/recall/synthesis.js';
import { FactRead } from './factRead.js';
import { captureHistory, checkedMessages } from './history.js';
import type { HistorySnapshot } from './history.js';
import type { Session } from './session.js';

const corrupt = (): ServiceError => new ServiceError('corrupt-session', 503);
const unavailable = (): ServiceError => new ServiceError('authorization-unavailable', 503);
const notFound = (): ServiceError => new ServiceError('recall-not-found', 404, { hint: '按问题检索已压缩历史' });

export type BoundHistory = {
  readonly span: CompactionRecord;
  readonly messages: readonly ConversationMessage[];
  readonly records: ReadonlyMap<string, unknown>;
  readonly snapshot: HistorySnapshot;
  readonly branch: string;
};

/** Carrier-specific commit, attempt, ceiling, and liveness adapter for one recall synthesis. */
export type RecallCarrier = {
  readonly provider: Provider;
  readonly ceiling: number | undefined;
  readonly conversationKey: string;
  readonly deadlineAt: string | undefined;
  settled(): boolean;
  commitModel(changes: readonly Change[]): boolean;
  recordAttempt(ref: string, attempt: AttemptRecord): boolean;
  attemptObservation(ref: string, number: number): AttemptObservation | undefined;
};

/** The initialization value digest distinguishes a rebuilt journal with the same session id. */
export function instanceOf(session: Session): string {
  const birth = session.journal.versions('session')[0];
  if (birth === undefined || birth.commitSeq !== 1) throw corrupt();
  return valueDigestOf(birth.value);
}

/** Assistant text uses its producing request and the history that request consumed.

    A tool receipt rechecks the original prepared closure, including artifact
    and delegated material. Either denial fails the whole call. */
export function authorizeRecallItem(session: Session, history: BoundHistory, item: RecallItem): void {
  const message = item.message;
  const reader = new FactRead(session, session.journal.sharedSnapshot({ untilSeq: history.snapshot.untilCommit }));
  if (message.role === 'tool') {
    if (message.callRef === undefined) throw unavailable();
    const saved = history.records.get(`call:${message.callRef}`);
    if (saved === undefined) throw unavailable();
    reader.authorize([{
      snapshot: history.snapshot, call: parseCall(message.callRef, saved), conversationId: history.span.historyId,
    }]);
    return;
  }
  if (message.responseRef === undefined) throw unavailable();
  const request = history.records.get(`request:${message.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  authorizeRequestRead(session, request);
  const consumed = history.messages.filter(entry => entry.index < message.index);
  reader.authorize([
    ...reader.historyProducers(history.snapshot, history.span.historyId, consumed),
    ...reader.historySchedulingProducers(history.snapshot, history.span.historyId, [message]),
  ]);
}

function receiptCap(request: FrozenRequest): number {
  const basis = request.contextBudget;
  if (basis === undefined) return RECALL_RECEIPT_BYTES;
  const remaining = requestInputAllowance(request) - basis.estimatedInputTokens;
  if (!Number.isSafeInteger(remaining) || remaining < 1) throw new ServiceError('context-budget');
  return Math.min(RECALL_RECEIPT_BYTES, remaining * 3);
}

/** The one adopted range this frozen answer may read, at its own history endpoint. */
export function recallHistoryOf(session: Session, request: FrozenRequest, requestRef: string, adoptionRecords: ReadonlyMap<string, unknown> = session.journal.records): BoundHistory {
  const source = request.historySource;
  if (source === undefined) throw unavailable();
  const snapshot = captureHistory(session, {
    ...(source.branchId === null ? {} : { branchId: source.branchId }),
    ...(source.head === null ? {} : { head: source.head }),
    untilCommit: source.untilCommit,
  });
  if (snapshot.branchId !== source.branchId || snapshot.untilCommit !== source.untilCommit) throw corrupt();
  const messages = checkedMessages(session, snapshot, source.conversationKey);
  if (typeof request.replaces === 'string') {
    const span = checkedCompactions(adoptionRecords).get(request.replaces);
    if (span === undefined || span.replacement !== requestRef || span.historyId !== source.conversationId) throw corrupt();
    if (!messages.some(message => message.index === span.from) || !messages.some(message => message.index === span.to - 1)) throw corrupt();
    return { span, messages, records: snapshot.records, snapshot, branch: source.branchId ?? '' };
  }
  const projected = projectMessages(snapshot.records, messages, source.conversationId);
  if (projected.compaction === null) throw notFound();
  return { span: projected.compaction, messages, records: snapshot.records, snapshot, branch: source.branchId ?? '' };
}

/** Resolve persisted candidate locators back to exact `RecallItem`s in the original frozen history. */
export function resolveRecallCandidates(
  session: Session,
  history: BoundHistory,
  candidates: readonly RecallCandidateLocator[],
): RecallItem[] {
  const identity = {
    instance: instanceOf(session),
    branch: history.branch,
    conversation: history.span.historyId,
    adoption: history.span.source,
  };
  const units = recallUnits(history.messages, history.span, identity, history.records);
  const byRef = new Map(units.flatMap(unit => unit.items).map(item => [item.ref, item]));
  const resolved: RecallItem[] = [];
  for (const locator of candidates) {
    const item = byRef.get(locator.ref);
    if (item === undefined || item.messageId !== locator.messageId || item.role !== locator.role || item.index !== locator.index) {
      throw corrupt();
    }
    if (locator.callRef !== undefined && item.message.callRef !== locator.callRef) throw corrupt();
    if (locator.responseRef !== undefined && item.message.responseRef !== locator.responseRef) throw corrupt();
    resolved.push(item);
  }
  return resolved;
}

/** Carrier port for one conversation's recall synthesis (main, investigation, or delegated child). */
export function recallCarrier(
  session: Session,
  conversationKey: string,
  requestId: string,
  deadlineAt?: string,
  qualify?: () => void,
): RecallCarrier {
  const effectiveDeadline = deadlineAt ?? session.deadlineFor(requestId);
  if (conversationKey === CONVERSATION_KEY) {
    const interactive = session.interactive;
    if (interactive === null) throw corrupt();
    return {
      provider: session.provider,
      ceiling: undefined,
      conversationKey,
      deadlineAt: effectiveDeadline,
      settled: () => session.closing || (session.delegation?.closing ?? false) || session.treeSettled(requestId),
      commitModel: changes => interactive.commitRecallRequest(requestId, changes),
      recordAttempt: (ref, attempt) => interactive.recordRecallAttempt(requestId, ref, attempt),
      attemptObservation: (ref, number) => session.attemptObservation(ref, number),
    };
  }
  const investigation = session.workflow?.investigationByHistory(conversationKey);
  if (investigation !== undefined) {
    const workflow = session.workflow!;
    return {
      provider: investigation.binding.provider,
      ceiling: session.channel.kind === 'generation' ? undefined : session.channel.limits.maxModelCalls,
      conversationKey,
      deadlineAt: effectiveDeadline,
      settled: () => session.closing || session.inputSettled(requestId),
      commitModel: changes => {
        qualify?.();
        return workflow.appendContext(changes);
      },
      recordAttempt: (ref, attempt) => workflow.recordSummaryAttempt(ref, attempt),
      attemptObservation: (ref, number) => session.attemptObservation(ref, number),
    };
  }
  const delegation = session.delegation;
  const child = delegation?.children.get(conversationKey);
  if (delegation !== null && child !== undefined) {
    return {
      provider: child.binding.provider,
      ceiling: delegation.port.channel.limits.maxModelCalls,
      conversationKey,
      deadlineAt: effectiveDeadline,
      settled: () => session.closing || delegation.closing || child.record.status !== 'working' || session.inputSettled(requestId),
      commitModel: changes => {
        child.qualify();
        if (child.record.status !== 'working' || delegation.closing || session.inputSettled(requestId) || child.signal.aborted) return false;
        return delegation.port.commitModel(child.record.requestId, changes);
      },
      recordAttempt: (ref, attempt) => {
        if (session.closing || delegation.closing) return false;
        if (attempt.status === 'failed' && attempt.error.code === 'stop-unknown') {
          const id = attemptKey(ref, attempt.number);
          const pending = session.journal.records.get(id);
          if (!isJsonObject(pending) || pending.status !== 'pending') return false;
          delegation.commit([{ id, value: attempt }]);
          return true;
        }
        return child.recordAttempt(ref, attempt);
      },
      attemptObservation: (ref, number) => child.attemptObservation(ref, number),
    };
  }
  throw corrupt();
}

function recallCorpus(session: Session, history: BoundHistory) {
  const identity = {
    instance: instanceOf(session), branch: history.branch,
    conversation: history.span.historyId, adoption: history.span.source,
  };
  const { from, to } = history.span;
  const scope = [identity.instance, identity.branch, identity.conversation, identity.adoption, String(from), String(to)].join('\0');
  return { units: recallUnits(history.messages, history.span, identity, history.records), scope };
}

/** Recover the material a persisted recall used, without scoring or formatting a second receipt. */
export function persistedRecallMaterial(session: Session, request: FrozenRequest, requestRef: string, prepared: unknown, consumer: HistorySnapshot) {
  const history = recallHistoryOf(session, request, requestRef, consumer.records);
  const { units, scope } = recallCorpus(session, history);
  const args = recallArguments(prepared);
  const items = args.kind === 'read' ? [recallItem(units, args.ref)]
    : scanRecallQuery(units, args.query, scope, args.cursor).scanned.flatMap(unit => unit.items);
  return { history, items };
}

/** Run one synchronous deterministic recall call (preserves B1 direct test helper). */
export function executeRecall(session: Session, prepared: unknown, requestRef: string, request: FrozenRequest): string {
  const args = recallArguments(prepared);
  session.check('read');
  const history = recallHistoryOf(session, request, requestRef);
  const { units, scope } = recallCorpus(session, history);
  const cap = receiptCap(request);
  if (args.kind === 'read') {
    const item = recallItem(units, args.ref);
    authorizeRecallItem(session, history, item);
    return recallPage(item, args.offset, args.limit, cap).content;
  }
  return recallQuery(units, args.query, scope, args.cursor, cap, items => {
    for (const item of items) authorizeRecallItem(session, history, item);
  }).content;
}

/** Run one system recall tool call, optionally executing one `purpose: 'recall'` synthesis attempt. */
export async function runRecall(session: Session, execution: RecallExecution): Promise<RecallOutcome> {
  const args = recallArguments(execution.prepared);
  session.check('read');
  const history = recallHistoryOf(session, execution.answer, execution.answerRef);
  const { units, scope } = recallCorpus(session, history);
  const cap = receiptCap(execution.answer);
  if (args.kind === 'read') {
    const item = recallItem(units, args.ref);
    authorizeRecallItem(session, history, item);
    return recallPage(item, args.offset, args.limit, cap).content;
  }
  const search = searchRecallQuery(units, args.query, scope, args.cursor, items => {
    for (const item of items) authorizeRecallItem(session, history, item);
  });
  if (execution.answer.recallSynthesis !== true) {
    const evidence = recallEvidenceExcerpts(search.selected, search.phrase, cap, search.next, 'off');
    const content = JSON.stringify({
      status: search.status, evidence, synthesis: 'off', answer: null, citations: [], next: search.next,
    });
    if (Buffer.byteLength(content, 'utf8') > cap) throw new ServiceError('context-budget');
    return content;
  }
  if (search.selected.length === 0) {
    return buildSkippedReceipt(search.status, [], search.phrase, cap, search.next).content;
  }

  const conversationKey = execution.answer.owner.conversationKey;
  if (typeof conversationKey !== 'string' || conversationKey === '') throw corrupt();
  const carrier = recallCarrier(session, conversationKey, execution.requestId, execution.deadlineAt, execution.qualify);
  const isStopped = (): boolean => execution.signal.aborted || execution.dispatchOpen?.() === false || carrier.settled();

  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');

  // Binding drift must propagate as implementation-incompatible, never degrade to skipped/unavailable.
  const host = session.selectionFor(execution.requestId).host;
  const { provider, entry } = frozenBinding(host, execution.answer, carrier.provider);

  const queryStatus = search.status === 'partial' ? 'partial' : 'matches';
  // Unknown window or insufficient parent room skips synthesis without spending quota.
  if (execution.answer.contextBudget === undefined || entry.contextTokens === undefined
    || !hasParentSynthesisRoom(queryStatus, search.selected, search.phrase, cap, search.next)) {
    return buildSkippedReceipt(queryStatus, search.selected, search.phrase, cap, search.next).content;
  }

  // Policy pre-check: require remaining quota >= 2 (synthesis + next main answer).
  const sharedRemaining = remainingSharedModelCalls(session.journal.records, session.inputRecordOf(execution.requestId), execution.requestId);
  if (sharedRemaining !== undefined && sharedRemaining < 2) {
    return buildSkippedReceipt(queryStatus, search.selected, search.phrase, cap, search.next).content;
  }
  const convRemaining = remainingConversationModelCalls({
    records: session.journal.records,
    ceiling: carrier.ceiling,
    requestId: execution.requestId,
    conversationKey,
  });
  if (convRemaining !== undefined && convRemaining < 2) {
    return buildSkippedReceipt(queryStatus, search.selected, search.phrase, cap, search.next).content;
  }

  const auxMessages = buildRecallSynthesisMessages(args.query, search.selected, search.phrase, {
    model: execution.answer.model,
    maxOutputTokens: execution.answer.maxOutputTokens,
    contextTokens: entry.contextTokens,
  });
  if (auxMessages === null) {
    return buildSkippedReceipt(queryStatus, search.selected, search.phrase, cap, search.next).content;
  }

  // Check current execute authority before freezing a logical model request.
  session.check('execute', execution.answer.model);
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');

  const link: RecallRequestLink = {
    callRef: execution.callRef,
    answerRef: execution.answerRef,
    query: args.query,
    ...(args.cursor === undefined ? {} : { cursor: args.cursor }),
    status: queryStatus,
    next: search.next,
    cap,
    candidates: recallCandidateLocators(search.selected),
  };
  const frozen = buildRequest(
    { model: execution.answer.model, sampling: { maxOutputTokens: execution.answer.maxOutputTokens } },
    { provider, entry },
    auxMessages,
    { origin: execution.answer.origin, purpose: 'recall', owner: structuredClone(execution.answer.owner) },
  );
  // Candidate and directory source tags stay off this request. Skill text is
  // expanded only for an input's preselected skills, never for this auxiliary send.
  frozen.record.wireModel = execution.answer.wireModel;
  frozen.record.maxOutputTokens = execution.answer.maxOutputTokens;
  if (execution.answer.modelBindingHash === undefined) delete frozen.record.modelBindingHash;
  else frozen.record.modelBindingHash = execution.answer.modelBindingHash;
  if (execution.answer.historySource !== undefined) {
    frozen.record.historySource = structuredClone(execution.answer.historySource);
  }
  frozen.record.recallFor = link;

  // Atomic quota check + freeze.
  takeModelCall({
    records: session.journal.records,
    ceiling: carrier.ceiling,
    requestId: execution.requestId,
    conversationKey,
  });
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  if (!carrier.commitModel([{ id: `request:${frozen.ref}`, value: frozen.record }])) {
    if (execution.signal.aborted || session.closing || session.stopAddresses(execution.requestId)) {
      throw new ServiceError('cancelled');
    }
    throw new ServiceError(MODEL_CODE);
  }

  return await executeSynthesisAttempt({
    session,
    carrier,
    recallRef: frozen.ref,
    recallRequest: frozen.record,
    link,
    history,
    selected: search.selected,
    signal: execution.signal,
    requestId: execution.requestId,
    qualify: execution.qualify,
    dispatchOpen: execution.dispatchOpen,
  });
}

/** Dispatch the single attempt for an already frozen `purpose: 'recall'` request (shared by live and Row 2 recovery). */
export async function executeSynthesisAttempt(params: {
  readonly session: Session;
  readonly carrier: RecallCarrier;
  readonly recallRef: string;
  readonly recallRequest: FrozenRequest;
  readonly link: RecallRequestLink;
  readonly history: BoundHistory;
  readonly selected: readonly RecallItem[];
  readonly signal: AbortSignal;
  readonly requestId: string;
  readonly qualify?: () => void;
  readonly dispatchOpen?: () => boolean;
}): Promise<{ readonly content: string; readonly recallRequestRef: string }> {
  const { session, carrier, recallRef, recallRequest, link, history, selected, signal, requestId, qualify, dispatchOpen } = params;
  const isStopped = (): boolean => signal.aborted || dispatchOpen?.() === false || carrier.settled();

  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  qualify?.();

  const host = session.selectionFor(requestId).host;
  const { provider } = frozenBinding(host, recallRequest, carrier.provider);
  session.check('execute', recallRequest.model);
  const secret = session.secretFor(provider);
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  qualify?.();

  // Recheck current read of ALL candidates (including uncited) and execute after host callbacks.
  session.check('read');
  for (const item of selected) authorizeRecallItem(session, history, item);
  session.check('execute', recallRequest.model);
  takeModelCall({
    records: session.journal.records,
    ceiling: carrier.ceiling,
    requestId,
    conversationKey: carrier.conversationKey,
  });
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  qualify?.();

  const pending = pendingAttempt();
  if (!carrier.recordAttempt(recallRef, pending)) throw new ServiceError('cancelled');

  let result: ModelResult;
  try {
    result = await runAttempt(session.protocol, provider, recallRequest, secret, {
      signal,
      deadlineAt: carrier.deadlineAt,
    }, carrier.attemptObservation(recallRef, pending.number));
  } catch (error) {
    const code = error instanceof AttemptAborted ? error.reason
      : error instanceof ModelError || error instanceof ServiceError ? error.code : 'internal-error';
    const terminal = error instanceof AttemptAborted && error.reason === 'cancelled'
      ? cancelledAttempt(pending.startedAt, error)
      : failedAttempt(code, pending.startedAt, error);
    carrier.recordAttempt(recallRef, terminal);
    if (isStopped()) throw new ServiceError('cancelled');
    if ((error instanceof AttemptAborted && error.reason === 'deadline') || expired(carrier.deadlineAt)) {
      throw new ServiceError('deadline');
    }
    if (error instanceof ModelError) {
      // Definite provider failure: recheck current read/execute before delivering evidence + unavailable.
      session.check('read');
      for (const item of selected) authorizeRecallItem(session, history, item);
      session.check('execute', recallRequest.model);
      if (isStopped()) throw new ServiceError('cancelled');
      if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
      qualify?.();
      const built = buildRecallReceipt({
        status: link.status,
        selected,
        phrase: link.query,
        maxJsonBytes: link.cap,
        next: link.next,
        candidate: null,
      });
      return { content: built.content, recallRequestRef: recallRef };
    }
    if (error instanceof AttemptAborted) throw new ServiceError(error.reason);
    throw error;
  }

  // Stop wins over any late provider result.
  if (isStopped()) {
    carrier.recordAttempt(recallRef, cancelledAttempt(pending.startedAt, result));
    throw new ServiceError('cancelled');
  }
  if (!carrier.recordAttempt(recallRef, succeededAttempt(result, pending.startedAt))) {
    throw new ServiceError('cancelled');
  }
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  qualify?.();

  // Re-authorize ALL provided candidates (including uncited items) and execute before delivering any answer or excerpt.
  session.check('read');
  for (const item of selected) authorizeRecallItem(session, history, item);
  session.check('execute', recallRequest.model);
  if (isStopped()) throw new ServiceError('cancelled');
  if (expired(carrier.deadlineAt)) throw new ServiceError('deadline');
  qualify?.();

  const candidate = validateSynthesisResult(result, new Set(selected.map(item => item.ref)));
  const built = buildRecallReceipt({
    status: link.status,
    selected,
    phrase: link.query,
    maxJsonBytes: link.cap,
    next: link.next,
    candidate,
  });
  return { content: built.content, recallRequestRef: recallRef };
}
