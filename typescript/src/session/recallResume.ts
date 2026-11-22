/** Explicit recovery for interrupted recall synthesis calls (design §5 rows 2-5).

    Row 1 (declaration not past tool dispatch point) and Row 3 (attempt
    registered as pending without a reliable terminal/candidate) are NOT
    resumed here: existing settlement closes them conservatively with zero
    extra sampling.

    Row 2 (auxiliary request frozen, zero attempts) completes that single first
    dispatch within the original deadline and remaining quota, then pairs the
    tool call once.

    Row 4 (complete candidate or definite provider failure saved on attempt 1,
    tool call still unpaired) re-authorizes the original frozen scope and
    candidates without re-searching or re-sampling, validates against the
    original receipt cap, and pairs the tool call once.

    Row 5 (pairing already committed) is skipped here so committed receipts are
    re-read without duplicate work or billing. */
import { ServiceError } from '../errors/serviceError.js';
import type { ModelResult } from '../llm/types.js';
import { isJsonObject } from '../util/json.js';
import { expired, now } from '../util/time.js';
import { CONVERSATION_KEY, messageChange } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import { judgedFailure } from '../core/model/attempt.js';
import { parseRecallLink } from '../core/model/request.js';
import type { FrozenRequest, RecallRequestLink } from '../core/model/request.js';
import { buildRecallReceipt, validateSynthesisResult } from '../core/recall/synthesis.js';
import { RECALL_RECEIPT_BYTES } from '../core/recall/recall.js';
import { errorContent } from '../core/tool/projection.js';
import { callChange, parseCall, toolReceiptMessage } from '../core/tool/records.js';
import type { CallRecord } from '../core/tool/records.js';
import { parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import type { Change } from '../storage/journal.js';
import {
  authorizeRecallItem, executeSynthesisAttempt, recallCarrier, recallHistoryOf, resolveRecallCandidates,
} from './recall.js';
import type { Session } from './session.js';
import type { Submission } from './submission.js';
import type { SummarySubject } from './summaryResume.js';

const corrupt = (): ServiceError => new ServiceError('corrupt-session', 503);

export type InterruptedRecallStage = 'frozen' | 'candidate' | 'failed-definite';

export type InterruptedRecall = {
  readonly stage: InterruptedRecallStage;
  readonly recallRef: string;
  readonly recallRequest: FrozenRequest;
  readonly link: RecallRequestLink;
  readonly answerRequest: FrozenRequest;
  readonly call: CallRecord;
  readonly conversationKey: string;
  readonly conversationId: string;
  readonly savedAttempt?: Record<string, unknown>;
};

export type RecallResumeOutcome = 'paired' | 'blocked' | 'stopped' | { readonly failed: string };

/** All resumable recall synthesis positions (Row 2 and Row 4) for one input. */
export function unfinishedRecalls(records: ReadonlyMap<string, unknown>, requestId: string): InterruptedRecall[] {
  const found: InterruptedRecall[] = [];
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isJsonObject(value) || value.purpose !== 'recall') continue;
    if (!isJsonObject(value.owner) || value.owner.submissionId !== requestId) continue;
    const recallRef = id.slice('request:'.length);
    const link = parseRecallLink(value.recallFor);
    const rawCall = records.get(`call:${link.callRef}`);
    if (rawCall === undefined) throw corrupt();
    const call = parseCall(link.callRef, rawCall);
    // Row 5: already paired/closed.
    if (call.status !== 'running') continue;
    // Row 1: never crossed the tool dispatch point.
    if (call.dispatchStarted === false) continue;
    const conversationKey = value.owner.conversationKey;
    if (typeof conversationKey !== 'string' || conversationKey === '') throw corrupt();
    const conversation = records.get(conversationKey);
    if (!isJsonObject(conversation) || typeof conversation.conversationId !== 'string' || conversation.conversationId === '') {
      throw corrupt();
    }
    const conversationId = conversation.conversationId;
    if (hasCommittedReceipt(records, conversationId, call.callRef)) continue;

    const rawAnswer = records.get(`request:${link.answerRef}`);
    if (!isJsonObject(rawAnswer) || rawAnswer.purpose !== 'answer') throw corrupt();

    const attempts = recallAttempts(records, recallRef);
    if (attempts.length > 1) throw corrupt();
    if (attempts.length === 0) {
      found.push({
        stage: 'frozen',
        recallRef,
        recallRequest: value as unknown as FrozenRequest,
        link,
        answerRequest: rawAnswer as unknown as FrozenRequest,
        call,
        conversationKey,
        conversationId,
      });
      continue;
    }
    const [only] = attempts;
    const status = only.value.status;
    // Row 3: pending attempt has unknown outcome — never resample.
    if (status === 'pending') continue;
    if (status === 'succeeded') {
      found.push({
        stage: 'candidate',
        recallRef,
        recallRequest: value as unknown as FrozenRequest,
        link,
        answerRequest: rawAnswer as unknown as FrozenRequest,
        call,
        conversationKey,
        conversationId,
        savedAttempt: only.value,
      });
      continue;
    }
    if (status === 'failed') {
      const judged = judgedFailure(only.value);
      // stop-unknown (judged === undefined), cancelled, and deadline are not resumable as unavailable.
      if (judged === undefined || judged.code === 'deadline' || judged.code === 'cancelled') continue;
      found.push({
        stage: 'failed-definite',
        recallRef,
        recallRequest: value as unknown as FrozenRequest,
        link,
        answerRequest: rawAnswer as unknown as FrozenRequest,
        call,
        conversationKey,
        conversationId,
        savedAttempt: only.value,
      });
    }
  }
  return found;
}

/** The resumable recall positions for an awaiting input, unless stop/deadline already won. */
export function interruptedRecall(
  session: Session,
  subject: SummarySubject | null,
): { readonly subject: SummarySubject; readonly positions: readonly InterruptedRecall[] } | null {
  if (subject === null) return null;
  if (session.stopAddresses(subject.requestId) || expired(subject.deadlineAt)) return null;
  const positions = unfinishedRecalls(session.journal.records, subject.requestId)
    .filter(position => continuable(session, position.conversationKey));
  if (positions.length === 0) return null;
  return { subject, positions };
}

/** Resume every open Row 2 / Row 4 recall position and pair each tool call once. */
export async function resumeInterruptedRecall(
  session: Session,
  submission: Submission,
  pending: { readonly subject: SummarySubject; readonly positions: readonly InterruptedRecall[] },
): Promise<RecallResumeOutcome> {
  const requestId = pending.subject.requestId;
  for (const position of pending.positions) {
    if (session.closing || submission.signal.aborted || session.stopAddresses(requestId)) return 'stopped';
    if (expired(pending.subject.deadlineAt)) return { failed: 'deadline' };
    const latestCall = session.journal.records.get(`call:${position.call.callRef}`);
    if (!isJsonObject(latestCall) || latestCall.status !== 'running'
      || hasCommittedReceipt(session.journal.records, position.conversationId, position.call.callRef)) {
      continue;
    }

    try {
      const history = recallHistoryOf(session, position.answerRequest, position.link.answerRef);
      const selected = resolveRecallCandidates(session, history, position.link.candidates);
      const carrier = recallCarrier(session, position.conversationKey, requestId, pending.subject.deadlineAt);

      let content: string;
      if (position.stage === 'frozen') {
        const outcome = await executeSynthesisAttempt({
          session,
          carrier,
          recallRef: position.recallRef,
          recallRequest: position.recallRequest,
          link: position.link,
          history,
          selected,
          signal: submission.signal,
          requestId,
        });
        content = outcome.content;
      } else {
        // Row 4: zero re-sampling; recheck current read of all candidates (including uncited) and execute.
        session.check('read');
        for (const item of selected) authorizeRecallItem(session, history, item);
        session.check('execute', position.recallRequest.model);
        if (session.closing || submission.signal.aborted || session.stopAddresses(requestId)) return 'stopped';
        if (expired(pending.subject.deadlineAt)) return { failed: 'deadline' };

        const candidate = position.stage === 'candidate'
          ? validateSynthesisResult(savedModelResult(position.savedAttempt!), new Set(selected.map(item => item.ref)))
          : null;
        const built = buildRecallReceipt({
          status: position.link.status,
          selected,
          phrase: position.link.query,
          maxJsonBytes: position.link.cap,
          next: position.link.next,
          candidate,
        });
        content = built.content;
      }

      if (session.closing || submission.signal.aborted || session.stopAddresses(requestId)) return 'stopped';
      if (expired(pending.subject.deadlineAt)) return { failed: 'deadline' };
      pairRecallSuccess(session, position, content);
    } catch (error) {
      if (session.closing || submission.signal.aborted || session.stopAddresses(requestId)) return 'stopped';
      if (error instanceof ServiceError) {
        if (error.code === 'cancelled') return 'stopped';
        if (error.code === 'authorization-unavailable') return 'blocked';
        if (error.code === 'forbidden') {
          pairRecallFailure(session, position, 'forbidden', error.message || 'forbidden');
          return { failed: 'forbidden' };
        }
        return { failed: error.code };
      }
      throw error;
    }
  }
  return 'paired';
}

function pairRecallSuccess(session: Session, position: InterruptedRecall, content: string): void {
  if (Buffer.byteLength(content, 'utf8') > Math.min(RECALL_RECEIPT_BYTES, position.link.cap)) {
    throw new ServiceError('context-budget');
  }
  let value: unknown;
  try { value = JSON.parse(content); } catch { throw new ServiceError('internal-error', 500); }
  const current = session.journal.records.get(`call:${position.call.callRef}`);
  if (!isJsonObject(current) || current.status !== 'running'
    || hasCommittedReceipt(session.journal.records, position.conversationId, position.call.callRef)) {
    return;
  }
  const { dispatchStarted: _dropped, ...base } = position.call;
  const record: CallRecord = {
    ...base,
    status: 'succeeded',
    evidence: { value },
    recallRequestRef: position.recallRef,
  };
  const changes = buildPairingBatch(session, position, record, content, false);
  session.appendRecallPairing(position.conversationKey, position.call.requestId, changes);
}

function pairRecallFailure(session: Session, position: InterruptedRecall, code: string, message: string): void {
  const current = session.journal.records.get(`call:${position.call.callRef}`);
  if (!isJsonObject(current) || current.status !== 'running'
    || hasCommittedReceipt(session.journal.records, position.conversationId, position.call.callRef)) {
    return;
  }
  const { dispatchStarted: _dropped, ...base } = position.call;
  const record: CallRecord = {
    ...base,
    status: 'failed',
    error: { code, message },
  };
  const changes = buildPairingBatch(session, position, record, errorContent(code, message), true);
  session.appendRecallPairing(position.conversationKey, position.call.requestId, changes);
}

function buildPairingBatch(
  session: Session,
  position: InterruptedRecall,
  terminalCall: CallRecord,
  receiptContent: string,
  isError: boolean,
): Change[] {
  const stamp = now();
  const scope = position.conversationKey === CONVERSATION_KEY ? undefined : position.conversationId;
  const history = conversationMessages(session, position.conversationKey);
  let index = history.length;
  const changes: Change[] = [
    callChange(terminalCall),
    messageChange(
      toolReceiptMessage(index, position.call.callRef, position.call.name, receiptContent, isError, stamp, position.call.requestId, position.call.turnId),
      scope,
    ),
  ];
  index += 1;

  // Close any undispatched siblings declared in the same assistant message so pairing stays valid.
  const declaration = history.find(message => message.toolCalls?.some(entry => entry.callRef === position.call.callRef));
  for (const entry of declaration?.toolCalls ?? []) {
    if (entry.callRef === position.call.callRef) continue;
    if (hasCommittedReceipt(session.journal.records, position.conversationId, entry.callRef)) continue;
    const sibling = session.journal.records.get(`call:${entry.callRef}`);
    if (!isJsonObject(sibling) || sibling.status !== 'running' || sibling.dispatchStarted !== false) continue;
    const parsed = parseCall(entry.callRef, sibling);
    const { dispatchStarted: _dropped, ...siblingBase } = parsed;
    const closed: CallRecord = {
      ...siblingBase,
      status: 'not-executed',
      error: { code: 'result-unknown', message: 'the interrupted turn never confirmed this call' },
    };
    changes.push(
      callChange(closed),
      messageChange(
        toolReceiptMessage(index, entry.callRef, entry.name, errorContent('result-unknown', 'the interrupted turn never confirmed this call'), true, stamp, parsed.requestId, parsed.turnId),
        scope,
      ),
    );
    index += 1;
  }
  return changes;
}

function conversationMessages(session: Session, conversationKey: string): readonly ConversationMessage[] {
  if (conversationKey === CONVERSATION_KEY) return session.interactive?.history ?? [];
  const investigation = session.workflow?.investigationByHistory(conversationKey);
  if (investigation !== undefined) return investigation.messages;
  const child = session.delegation?.children.get(conversationKey);
  if (child !== undefined) return child.messages;
  throw corrupt();
}

function continuable(session: Session, key: string): boolean {
  if (key === CONVERSATION_KEY) return session.interactive !== null;
  const child = session.delegation?.children.get(key);
  if (child !== undefined) return child.record.status === 'working';
  return session.workflow?.investigationByHistory(key) !== undefined;
}

function savedModelResult(attempt: Record<string, unknown>): Pick<ModelResult, 'stop' | 'text' | 'toolCalls'> {
  const stop = attempt.stop;
  if (stop !== 'stop' && stop !== 'tools' && stop !== 'length') throw corrupt();
  const text = typeof attempt.text === 'string' ? attempt.text : '';
  return { stop, text, toolCalls: [] };
}

function hasCommittedReceipt(records: ReadonlyMap<string, unknown>, conversationId: string, callRef: string): boolean {
  const prefix = conversationId === 'main' ? 'message:' : `message:${conversationId}:`;
  for (const [id, value] of records) {
    if (!id.startsWith(prefix)) continue;
    if (conversationId === 'main' && !/^\d+$/.test(id.slice('message:'.length))) continue;
    if (isJsonObject(value) && value.role === 'tool' && value.callRef === callRef) return true;
  }
  return false;
}

function recallAttempts(records: ReadonlyMap<string, unknown>, requestRef: string): { readonly number: number; readonly value: Record<string, unknown> }[] {
  const forms: Array<{ id: string; value: Record<string, unknown>; requestRef: string; number: number }> = [];
  for (const [id, value] of records) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || parsed.requestRef !== requestRef || !isJsonObject(value)) continue;
    const number = parsed.number ?? (typeof value.number === 'number' ? value.number : 0);
    if (!Number.isSafeInteger(number) || number < 1) throw corrupt();
    forms.push({ id, value, requestRef, number });
  }
  return uniqueAttemptForms(forms).sort((left, right) => left.number - right.number);
}
