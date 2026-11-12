/** One direct no-tool sample: freeze, authorize, attempt, cache under the key. */
import { ModelError } from '../../../errors/modelError.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelMessage, ModelResult, ModelTool } from '../../../llm/types.js';
import { bindInput, withRequest } from '../../../records/checkpoint.js';
import { buildGenerationMessages, fencePrefix } from '../../context/messages.js';
import { AttemptAborted, failedAttempt, pendingAttempt, publicDiagnostics, runAttempt, succeededAttempt } from '../../model/attempt.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { applySelection, attachSources } from '../../model/selection.js';
import type { FrozenRequest, RequestSource } from '../../model/request.js';
import type { ProviderModel } from '../../../definitions/provider.js';
import { MODEL_CODE } from '../treeQuota.js';
import { cancelledAttempt } from '../dispatch.js';
import type { WorkflowPort } from './port.js';

/** Enforce the no-tool completion contract and return the plain text. */
function stopText(result: ModelResult): string {
  if (result.stop === 'length') throw new ServiceError('truncated-output');
  if (result.stop !== 'stop' || (result.toolCalls?.length ?? 0) > 0) throw new ServiceError('unexpected-tool-call');
  return result.text;
}

/** The stable code of one failed dispatch; a cancelled wait is not a failure code. */
function failedCode(error: unknown): string {
  if (error instanceof AttemptAborted) return error.reason;
  if (error instanceof ServiceError) return error.code;
  return (error as { code?: unknown }).code as string ?? 'internal-error';
}

/** Register the attempt before dispatch; false means the input already settled. */
function registerAttempt(port: WorkflowPort, requestRef: string): string | null {
  const pending = pendingAttempt();
  if (!port.recordAttempt(requestRef, pending)) return null;
  return pending.startedAt;
}

/** Freeze and persist one request; returns its reference and record.

    A direct workflow sample runs in no conversation of its own, so its owner
    is the admitted input alone. */
function persist(port: WorkflowPort, source: RequestSource, entry: ProviderModel, messages: ModelMessage[], tools?: readonly ModelTool[]): { requestRef: string; record: FrozenRequest } {
  const attribution = requestAttribution(port.channel.kind, 'answer', port.requestId);
  const frozen = buildRequest(source, entry, messages, attribution, tools);
  if (port.persistRequest(frozen.ref, frozen.record) === false) throw new ServiceError(MODEL_CODE);
  return { requestRef: frozen.ref, record: frozen.record };
}

/** Dispatch one frozen request once; a failure records its own attempt.

    The successful attempt is *not* committed here: the caller commits it
    together with the fact it produced (a direct request's stable-key cache),
    so a crash between them cannot leave an answered request that the next
    phase re-samples. Registration is not send permission either: a stop,
    deadline or refusal that wins before the stream settles the attempt this
    dispatch already registered, under its own number and start, before the
    cause propagates. A refusal before registration leaves no attempt behind. */
export async function dispatch(port: WorkflowPort, binding: ReturnType<WorkflowPort['binding']>, frozen: { requestRef: string; record: FrozenRequest }): Promise<{ result: ModelResult; startedAt: string }> {
  let startedAt: string | null = null;
  try {
    port.check('execute');
    const secret = port.secretFor(binding);
    // The direct request's own sources are checked after the last host callback
    // and before the attempt exists: a refused sample registers no spend.
    port.authorizeSources(frozen.record);
    startedAt = registerAttempt(port, frozen.requestRef);
    if (startedAt === null) throw new ServiceError('invalid-workflow-call');
    const result = await runAttempt(port.protocol, binding.provider, frozen.record, secret, {
      signal: port.signal,
      ...(port.deadline() === undefined ? {} : { deadlineAt: port.deadline() }),
      outbound: request => port.outbound(request),
    }, port.attemptObservation?.(frozen.requestRef, 1));
    return { result, startedAt };
  } catch (error) {
    const code = failedCode(error);
    if (startedAt !== null) {
      // A stop is recorded as the attempt's unknown outcome, not as a business
      // failure; every other cause keeps its own code and any observation.
      port.recordAttempt(frozen.requestRef, error instanceof AttemptAborted && error.reason === 'cancelled'
        ? cancelledAttempt(startedAt, error)
        : failedAttempt(code, startedAt, error));
    }
    if (error instanceof ServiceError) throw error;
    // A model failure leaves this layer as the service error the workflow
    // maps, so the one diagnostic its cause allowed travels with it instead
    // of being dropped by the layer change.
    if (error instanceof ModelError) throw new ServiceError(error.code, 400, publicDiagnostics(error.details));
    throw new ServiceError(code);
  }
}

/** Run one direct no-tool sample and cache its text under the stable key.

    The successful attempt and the stable-key cache commit in one batch, so a
    crash can never leave an answered request the next phase re-samples. */
export async function sampleDirect(port: WorkflowPort, key: string, configuration: string, material: string | undefined): Promise<string> {
  port.check('execute');
  const binding = port.binding(configuration);
  const selection = port.selection();
  const selected = applySelection(selection.host, {
    record: selection.record, selector: configuration, source: binding.configuration,
    entry: binding.model, messages: buildGenerationMessages(binding.configuration.instructions, material ?? ''),
  });
  const frozen = persist(port, selected.source, selected.entry, selected.messages);
  attachSources(frozen.record, selection.record);
  const { result, startedAt } = await dispatch(port, binding, frozen);
  let text: string;
  try {
    text = stopText(result);
  } catch (error) {
    // Protocol success remains an attempt fact even when its text is unusable.
    port.recordAttempt(frozen.requestRef, succeededAttempt(result, startedAt));
    throw error;
  }
  const attempt = succeededAttempt(result, startedAt);
  const record = withRequest(bindInput(port.record(), port.requestId), key, text, frozen.requestRef);
  port.commitSample(frozen.requestRef, attempt, record);
  return text;
}