/** Generation execution: context assembly, one bounded attempt, terminal commit. */
import { buildGenerationMessages, fencePrefix } from '../core/context/messages.js';
import { dispatchAttempt } from '../core/execution/dispatch.js';
import { buildRequest, requestAttribution } from '../core/model/request.js';
import { applySelection, attachSources } from '../core/model/selection.js';
import type { FrozenRequest } from '../core/model/request.js';
import type { GenerationChannel } from '../definitions/generationChannel.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelResult } from '../llm/types.js';
import { skillOutbound } from '../core/model/skillText.js';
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
    input alone: this channel's own origin and a main-answer purpose. The
    request copies the input's own selection and never re-reads the layer. */
function freezeRequest(session: Session, channel: GenerationChannel, record: InputRecord): { requestRef: string; record: FrozenRequest } {
  const selection = session.selectionFor(record.requestId);
  const selected = applySelection(selection.host, {
    record: selection.record, selector: 'generate', source: channel, entry: session.model,
    messages: buildGenerationMessages(channel.instructions, record.content), prefix: fencePrefix,
  });
  const attribution = requestAttribution('generation', 'answer', record.requestId);
  const frozen = buildRequest(selected.source, selected.entry, selected.messages, attribution, selected.specs);
  attachSources(frozen.record, selection.record);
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

    A refusal before the attempt exists keeps the input's own terminal and
    writes no attempt. Once the pending attempt is durable, registration is
    not send permission: the current execute grant is checked again, and a
    refusal closes that same attempt as failed with no usage. */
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
    outbound: request => skillOutbound(session, request),
    record: attempt => session.recordAttempt(frozen.requestRef, attempt),
    reauthorize: () => { session.check('execute'); },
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
    fail: code => failOrBlock(session, submission, record, code),
    cancel: () => session.recordStopUnknown(record.requestId),
  });
}

/** Drive one accepted generation input to a persisted terminal state. */
export async function runGeneration(session: Session, channel: GenerationChannel, submission: Submission, record: InputRecord): Promise<void> {
  const frozen = freezeRequest(session, channel, record);
  if (!authorizeDispatch(session, submission, record)) return;
  const result = await dispatch(session, submission, record, frozen);
  if (result === null) return;
  finishWithResult(session, channel, submission, record, result);
}