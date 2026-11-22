/** Generation execution: context assembly, one bounded attempt, terminal commit. */
import { buildGenerationMessages, fencePrefix } from '../core/context/messages.js';
import { dispatchAttempt } from '../core/execution/dispatch.js';
import type { Change } from '../storage/journal.js';
import { buildRequest, requestAttribution } from '../core/model/request.js';
import { applySelection, attachSources, frozenBinding } from '../core/model/selection.js';
import type { FrozenRequest } from '../core/model/request.js';
import type { GenerationChannel } from '../definitions/generationChannel.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelResult } from '../llm/types.js';
import { authorizeRequestRead, estimateOutboundTokens, setOutboundTokenEstimate, skillOutbound } from '../core/model/skillText.js';
import { isJsonObject } from '../util/json.js';
import { nextAttemptNumber } from './attempts.js';
import type { InputRecord, Session } from './session.js';
import type { Submission } from './submission.js';

/** Enforce the no-tool completion contract and read the business output. */
function validatedOutput(channel: GenerationChannel, result: ModelResult, content: string): unknown {
  if (result.stop === 'length') throw new ServiceError('truncated-output');
  if (result.stop !== 'stop' || (result.toolCalls?.length ?? 0) > 0) throw new ServiceError('unexpected-tool-call');
  if (channel.readOutput === undefined) return result.text;
  try {
    return channel.readOutput(result.text, content);
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-output');
  }
}

/** Freeze and persist the request; its reference is the attempt identity.

    A generation input runs in no conversation, so its sampling records the
    input alone: this channel's own origin and a main-answer purpose. The
    request copies the input's own selection and never re-reads the layer. */
function freezeRequest(session: Session, channel: GenerationChannel, record: InputRecord): { requestRef: string; record: FrozenRequest } | null {
  const selection = session.selectionFor(record.requestId);
  const selected = applySelection(selection.host, {
    record: selection.record, selector: 'generate', source: channel,
    binding: { provider: session.provider, entry: session.model },
    messages: buildGenerationMessages(channel.instructions, record.content), prefix: fencePrefix,
  });
  const attribution = requestAttribution('generation', 'answer', record.requestId);
  const frozen = buildRequest(selected.source, selected.binding, selected.messages, attribution, selected.specs);
  attachSources(frozen.record, selection.record);
  setOutboundTokenEstimate(frozen.record, estimateOutboundTokens(session, frozen.record));
  const changes: Change[] = [{ id: `request:${frozen.ref}`, value: frozen.record }];
  if (!session.commitOwnedModel(record.requestId, changes, batch => { session.commitChanges(batch); })) return null;
  return { requestRef: frozen.ref, record: frozen.record };
}

/** Decide dispatch: deny fails, unknown blocks, allow proceeds. */
function authorizeDispatch(session: Session, submission: Submission, record: InputRecord, model: string): boolean {
  const decision = session.executeDecision(model);
  if (decision === true) return true;
  if (decision === false) session.failInput(submission, record, 'forbidden');
  else session.blockInput(submission, record, 'authorization-unavailable');
  return false;
}

/** Commit the outcome of one received model result. */
function finishWithResult(session: Session, channel: GenerationChannel, submission: Submission, record: InputRecord, result: ModelResult): void {
  try {
    session.completeInput(submission, record, validatedOutput(channel, result, record.content));
  } catch (error) {
    const code = error instanceof ServiceError ? error.code : 'internal-error';
    session.failInput(submission, record, code);
  }
}

/** Unknown authorization keeps the checkpoint blocked; anything else fails.

    `details` is the cause's own diagnostic; `failInput` applies the same
    narrow gate the attempt record used, so a code-only failure keeps its
    previous shape. */
function failOrBlock(session: Session, submission: Submission, record: InputRecord, code: string, details?: unknown): void {
  if (code === 'authorization-unavailable') session.blockInput(submission, record, code);
  else session.failInput(submission, record, code, details);
}

/** Load one request that was frozen before the input blocked. */
function loadFrozen(session: Session, requestRef: string): { requestRef: string; record: FrozenRequest } {
  const value = session.journal.records.get(`request:${requestRef}`);
  if (!isJsonObject(value) || typeof value.model !== 'string' || !Array.isArray(value.messages)) {
    throw new ServiceError('corrupt-session', 503);
  }
  return { requestRef, record: value as FrozenRequest };
}

/** The generation answer request already frozen for one input, if any.

    A direct generation sample has no conversation. Two such requests for the
    same input cannot be told apart, so that journal is corrupt. */
export function frozenAnswerRef(session: Session, requestId: string): string | null {
  let found: string | null = null;
  for (const [key, value] of session.journal.records) {
    if (!key.startsWith('request:') || !isJsonObject(value)) continue;
    const owner = value.owner;
    if (!isJsonObject(owner) || owner.submissionId !== requestId || owner.conversationKey !== undefined) continue;
    if (value.purpose !== undefined && value.purpose !== 'answer') continue;
    if (found !== null) throw new ServiceError('corrupt-session', 503);
    found = key.slice('request:'.length);
  }
  return found;
}

/** Send the frozen request once; null means the dispatch already closed the input.

    A refusal before the attempt exists keeps the input's own terminal and
    writes no attempt. Once the pending attempt is durable, registration is
    not send permission: the current execute grant and the frozen request's
    whole source set are checked again, and a refusal closes that same attempt
    as failed with no usage. A resume sends the same request at the next
    attempt number. */
async function dispatch(session: Session, submission: Submission, record: InputRecord, frozen: { requestRef: string; record: FrozenRequest }, attemptNumber: number): Promise<ModelResult | null> {
  const { provider, entry } = frozenBinding(session.selectionFor(record.requestId).host, frozen.record, session.provider);
  return await dispatchAttempt({
    requestRef: frozen.requestRef,
    ...(attemptNumber === 1 ? {} : { attemptNumber }),
    attemptObservation: (ref, number) => session.attemptObservation(ref, number),
    request: frozen.record,
    protocol: session.protocol,
    provider,
    contextTokens: entry.contextTokens,
    deadlineAt: session.deadlineAt(),
    signal: submission.signal,
    secret: () => session.secretFor(provider),
    outbound: request => skillOutbound(session, request),
    authorizeSources: request => authorizeRequestRead(session, request),
    record: attempt => session.recordAttempt(frozen.requestRef, attempt),
    reauthorize: () => {
      session.check('execute', frozen.record.model);
      // The execute callback is the last host callback before dispatch and may
      // have revoked a source right while still allowing execution, so the
      // whole frozen set is checked again under the registered attempt. A
      // refusal settles that attempt as failed instead of leaving it pending.
      authorizeRequestRead(session, frozen.record);
    },
  }, {
    // A refusal before registration writes no attempt. The post-registration
    // recheck closes a pending attempt itself, so this stays false.
    recordsUnsent: false,
    // Keep the dispatch cause so failed attempts retain protocol-observed usage
    // and final fields, matching the turn and investigation paths.
    keepsCause: true,
    deadlineFirst: true,
    // An error outside the error contract escapes to the session's drive shell.
    settlesUnknown: false,
    fail: (code, details) => failOrBlock(session, submission, record, code, details),
    cancel: () => session.recordStopUnknown(record.requestId),
  });
}

/** Drive one accepted generation input to a persisted terminal state.

    `resumeRef` resends a request that was already frozen before the input
    blocked. The payload and the request reference stay the same; only the
    attempt number increases. A first send still builds a new request. */
export async function runGeneration(session: Session, channel: GenerationChannel, submission: Submission, record: InputRecord, resumeRef?: string): Promise<void> {
  const frozen = resumeRef === undefined ? freezeRequest(session, channel, record) : loadFrozen(session, resumeRef);
  if (frozen === null) return;
  if (!authorizeDispatch(session, submission, record, frozen.record.model)) return;
  const number = resumeRef === undefined ? 1 : nextAttemptNumber(session.journal.records, frozen.requestRef);
  const result = await dispatch(session, submission, record, frozen, number);
  if (result === null) return;
  finishWithResult(session, channel, submission, record, result);
}