/** One direct no-tool sample: replay a judged failure, else freeze, authorize, attempt, cache under the key. */
import { ModelError } from '../../../errors/modelError.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelMessage, ModelResult } from '../../../llm/types.js';
import { bindInput, withRequest } from '../../../records/checkpoint.js';
import { requestAttempts } from '../../../records/attempt.js';
import { buildGenerationMessages, fencePrefix } from '../../context/messages.js';
import { AttemptAborted, failedAttempt, judgedFailure, pendingAttempt, publicDiagnostics, runAttempt, succeededAttempt } from '../../model/attempt.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { applySelection, attachSources, frozenBinding } from '../../model/selection.js';
import type { ModelBinding } from '../../model/selection.js';
import type { FrozenRequest, RequestSource } from '../../model/request.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../../model/skillText.js';
import { canPersist, isJsonObject, sameJson } from '../../../util/json.js';
import { expired } from '../../../util/time.js';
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

/** Freeze one direct request in memory; nothing is registered yet.

    A direct workflow sample runs in no conversation of its own, so its owner
    is the admitted input alone. The freeze stays unregistered until the replay
    below had its say: a judged failure of the same request may not cost a
    request record, a model call or an attempt. */
function freeze(port: WorkflowPort, source: RequestSource, binding: ModelBinding, messages: ModelMessage[]): { requestRef: string; record: FrozenRequest } {
  const attribution = requestAttribution(port.channel.kind, 'answer', port.requestId);
  const frozen = buildRequest(source, binding, messages, attribution);
  return { requestRef: frozen.ref, record: frozen.record };
}

/** Register one frozen request under the input's shared model quota. */
function persist(port: WorkflowPort, frozen: { requestRef: string; record: FrozenRequest }): void {
  if (port.persistRequest(frozen.requestRef, frozen.record) === false) throw new ServiceError(MODEL_CODE);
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
    const { provider, entry } = frozenBinding(port.selection().host, frozen.record, binding.provider);
    port.check('execute', frozen.record.model);
    const secret = port.secretFor(provider);
    // The direct request's own sources are checked after the last host callback
    // and before the attempt exists: a refused sample registers no spend.
    port.authorizeSources(frozen.record);
    const estimate = estimateProjectedTokens(frozen.record, candidate => port.outbound(candidate));
    if (estimate >= requestInputAllowance(frozen.record, entry.contextTokens)) {
      if (port.signal.aborted || port.settled()) throw new ServiceError('cancelled');
      if (expired(port.deadline())) throw new ServiceError('deadline');
      throw new ServiceError('context-budget');
    }
    startedAt = registerAttempt(port, frozen.requestRef);
    if (startedAt === null) throw new ServiceError('invalid-workflow-call');
    const result = await runAttempt(port.protocol, provider, frozen.record, secret, {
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

/** The part of one frozen request that identifies it across a re-drive.

    The logical input includes the model key, wire name, payload, attribution,
    sources and reserved budget. Freeze time, route fingerprint and the derived
    input estimate are excluded so older records still carry their verdicts. */
function identity(request: Record<string, unknown>): Record<string, unknown> {
  const { frozenAt: _time, modelBindingHash: _route, contextBudget, ...kept } = request;
  if (isJsonObject(contextBudget)) {
    const { estimatedInputTokens: _estimate, ...limits } = contextBudget;
    return { ...kept, contextBudget: limits };
  }
  return contextBudget === undefined ? kept : { ...kept, contextBudget };
}

/** Whether one recorded request may be the same logical sample, cheaply first.

    Its attribution, model key and output ceiling tell requests of other
    inputs, rounds and roles apart without serializing a payload, so only a
    candidate that agrees on them is compared in full. The full comparison is
    still the decision; this only keeps an unrelated request from being
    rebuilt for it. */
function candidate(value: Record<string, unknown>, request: FrozenRequest): boolean {
  return value.origin === request.origin && value.purpose === request.purpose
    && value.model === request.model && value.wireModel === request.wireModel
    && value.maxOutputTokens === request.maxOutputTokens
    && sameJson(value.owner, request.owner);
}

/** The judged failure this same direct request already met, if any.

    A stable key's cache entry names its request only once the sample
    completed, and a failure leaves no entry at all: the frozen request and the
    attempt that ended it are then the only durable identity that key has.
    Recovery re-drives `advance` from the checkpoint and rebuilds that same
    request, so the attempt is found back by the request's own semantics — no
    in-memory index and no new clock reading take part. The recorded `code` and
    the diagnostic the attempt already kept become the phase's failure, which
    is what keeps a judged sample from being sent twice: a retry is the host's
    new input, not this re-drive.

    The last matching request that has attempts decides, and its last attempt
    is the verdict. An attempt that succeeded or is still pending is the
    interruption it is, and `stop-unknown` — the stop decision's settlement of
    a pending send — stays resendable, exactly as the round entry reads it. */
function replayedFailure(records: ReadonlyMap<string, unknown>, request: FrozenRequest): ServiceError | null {
  const rebuilt = identity(request as unknown as Record<string, unknown>);
  let judged: ReturnType<typeof judgedFailure> = undefined;
  for (const [key, value] of records) {
    if (!key.startsWith('request:') || !isJsonObject(value) || !candidate(value, request) || !sameJson(identity(value), rebuilt)) continue;
    const attempts = requestAttempts(records, key.slice('request:'.length));
    if (attempts.length === 0) continue;
    judged = judgedFailure(attempts[attempts.length - 1].value);
  }
  return judged === undefined ? null : new ServiceError(judged.code, 400, judged.details);
}

/** Reject anything that is not the declared string slot.

    Omission stays omission. A host that ignores the type and passes a `Map`,
    a `Date`, or a `toJSON` value is `invalid-input` here, before that value
    can be spelled as `{}`, an ISO string, or a user message with no content. */
export function stringMaterial(material: string | undefined): void {
  if (material !== undefined && typeof material !== 'string') throw new ServiceError('invalid-input');
}

/** The user content of one direct sample.

    The caller has already required a string or an omission. Omission is the
    empty content this sample already sends. A string is judged with
    `canPersist` and returned as itself: an unpaired surrogate is
    `invalid-json`, and a legal string is what `clone` later copies. No
    `toJSON` spelling remains, so this cannot return a missing content. */
function directMaterial(material: string | undefined): string {
  if (material === undefined) return '';
  if (!canPersist(material)) throw new ServiceError('invalid-json');
  return material;
}

/** Run one direct no-tool sample and cache its text under the stable key.

    The successful attempt and the stable-key cache commit in one batch, so a
    crash can never leave an answered request the next phase re-samples. This
    phase's own stop and deadline gates have already run (the context's
    `execute` check and the round's out-of-time check), so they keep deciding
    before an already judged failure replaces the freeze and the dispatch.
    Material is judged after those gates and after the configuration binding:
    a bad key, a missing configuration, a cache hit, or a refused `execute`
    still reports its own code. A non-string is `invalid-input` before the
    string's own `canPersist` check, and before the request is frozen. */
export async function sampleDirect(port: WorkflowPort, key: string, configuration: string, material: string | undefined): Promise<string> {
  port.check('execute');
  const binding = port.binding(configuration);
  stringMaterial(material);
  const content = directMaterial(material);
  const selection = port.selection();
  const selected = applySelection(selection.host, {
    record: selection.record, selector: configuration, source: binding.configuration,
    binding: { provider: binding.provider, entry: binding.model },
    messages: buildGenerationMessages(binding.configuration.instructions, content),
  });
  const frozen = freeze(port, selected.source, selected.binding, selected.messages);
  attachSources(frozen.record, selection.record);
  const judged = replayedFailure(port.records, frozen.record);
  if (judged !== null) throw judged;
  setOutboundTokenEstimate(frozen.record, estimateProjectedTokens(frozen.record, candidate => port.outbound(candidate)));
  persist(port, frozen);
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