/** Generation execution: context assembly, one bounded attempt, terminal commit. */
import { buildGenerationMessages } from '../core/context/messages.js';
import { dispatchAttempt } from '../core/execution/dispatch.js';
import { buildRequest, requestAttribution } from '../core/model/request.js';
import type { FrozenRequest } from '../core/model/request.js';
import type { GenerationChannel } from '../definitions/generationChannel.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelResult } from '../llm/types.js';
import { resolveSecret } from './credential.js';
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
    input alone: this channel's own origin and a main-answer purpose. */
function freezeRequest(session: Session, channel: GenerationChannel, requestId: string, content: string): { requestRef: string; record: FrozenRequest } {
  const messages = buildGenerationMessages(channel.instructions, content);
  const attribution = requestAttribution('generation', 'answer', requestId);
  const frozen = buildRequest(channel, session.model, messages, attribution);
  session.commitChanges([{ id: `request:${frozen.ref}`, value: frozen.record }]);
  return { requestRef: frozen.ref, record: frozen.record };
}

/** Decide dispatch: deny fails, unknown blocks, allow proceeds. */
function authorizeDispatch(session: Session, submission: Submission, record: InputRecord): boolean {
  const decision = session.executeDecision();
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

/** Unknown authorization keeps the checkpoint blocked; anything else fails. */
function failOrBlock(session: Session, submission: Submission, record: InputRecord, code: string): void {
  if (code === 'authorization-unavailable') session.blockInput(submission, record, code);
  else session.failInput(submission, record, code);
}

/** Send the frozen request once; null means the dispatch already closed the input.

    A generation input authorized once, before this single dispatch, so a refusal
    that never reached a call keeps the input's own terminal instead of an
    attempt record. */
async function dispatch(session: Session, submission: Submission, record: InputRecord, frozen: { requestRef: string; record: FrozenRequest }): Promise<ModelResult | null> {
  return await dispatchAttempt({
    requestRef: frozen.requestRef,
    attemptObservation: (ref, number) => session.attemptObservation(ref, number),
    request: frozen.record,
    protocol: session.protocol,
    provider: session.provider,
    deadlineAt: session.deadlineAt(),
    signal: submission.signal,
    secret: () => resolveSecret(session),
    record: attempt => session.recordAttempt(frozen.requestRef, attempt),
  }, {
    // The input authorized once, before this dispatch, so a refusal that never
    // reached a call keeps the input's own terminal instead of an attempt.
    recordsUnsent: false,
    // Keep the dispatch cause so failed attempts retain protocol-observed usage
    // and final fields, matching the turn and investigation paths.
    keepsCause: true,
    deadlineFirst: true,
    // An error outside the error contract escapes to the session's drive shell.
    settlesUnknown: false,
    fail: code => failOrBlock(session, submission, record, code),
    cancel: () => session.recordStopUnknown(record.requestId),
  });
}

/** Drive one accepted generation input to a persisted terminal state. */
export async function runGeneration(session: Session, channel: GenerationChannel, submission: Submission, record: InputRecord, content: string): Promise<void> {
  const frozen = freezeRequest(session, channel, record.requestId, content);
  if (!authorizeDispatch(session, submission, record)) return;
  const result = await dispatch(session, submission, record, frozen);
  if (result === null) return;
  finishWithResult(session, channel, submission, record, result);
}