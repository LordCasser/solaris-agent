/** One direct no-tool sample: replay a judged failure, else freeze, authorize, attempt, cache under the key. */
import { ModelError } from '../../../errors/modelError.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelMessage, ModelResult } from '../../../llm/types.js';
import { bindInput, withRequest } from '../../../records/checkpoint.js';
import { requestAttempts } from '../../../records/attempt.js';
import { buildGenerationMessages, fencePrefix } from '../../context/messages.js';
import { AttemptAborted, failedAttempt, judgedFailure, pendingAttempt, publicDiagnostics, runAttempt, succeededAttempt } from '../../model/attempt.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { applySelection, attachSources } from '../../model/selection.js';
import type { FrozenRequest, RequestSource } from '../../model/request.js';
import type { ProviderModel } from '../../../definitions/provider.js';
import { canPersist, isJsonObject, persistableReplacer, sameJson } from '../../../util/json.js';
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
function freeze(port: WorkflowPort, source: RequestSource, entry: ProviderModel, messages: ModelMessage[]): { requestRef: string; record: FrozenRequest } {
  const attribution = requestAttribution(port.channel.kind, 'answer', port.requestId);
  const frozen = buildRequest(source, entry, messages, attribution);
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

/** The part of one frozen request that identifies it across a re-drive.

    `frozenAt` is the one field a later process cannot reproduce: it is the
    earlier process's clock reading, not a property of what was asked. Every
    other field — model, wire identity, payload, attribution, sources and
    budget — is frozen from the admitted input and its configuration, so the
    same stable key rebuilds the same value. */
function identity(request: Record<string, unknown>): Record<string, unknown> {
  const kept: Record<string, unknown> = {};
  for (const [field, value] of Object.entries(request)) {
    if (field !== 'frozenAt') kept[field] = value;
  }
  return kept;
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

/** Whether `value` or something it contains names `toJSON`.

    `canPersist` does not call `toJSON`. A tree that is persistable until that
    call, or illegal only until that call replaces it, has to be judged by the
    one stringify below. Cycles are not followed: a repeated object has already
    been seen, and `JSON.stringify` reports a real cycle itself. */
function namesToJSON(value: unknown, stack = new Set<object>()): boolean {
  if (typeof value !== 'object' || value === null) return false;
  if (typeof (value as { toJSON?: unknown }).toJSON === 'function') return true;
  if (stack.has(value)) return false;
  stack.add(value);
  try {
    const entries = Array.isArray(value) ? value : Object.values(value as Record<string, unknown>);
    return entries.some(entry => namesToJSON(entry, stack));
  } finally {
    stack.delete(value);
  }
}

/** The user content of one direct sample, or a refusal to spell it as JSON.

    `buildRequest` freezes messages with `clone`, and `clone` writes `NaN` and
    `±Infinity` as `null`. Judge the raw tree with `canPersist` before that
    freeze. A value that becomes illegal only inside `toJSON` — or that
    `toJSON` replaces with a legal tree — is spelled once here, with
    `persistableReplacer`, and that result is what the freeze copies. A tree
    with no `toJSON` is returned as itself, so a legal value still takes the
    old `clone` path. `undefined` stays the empty content this sample already
    sends. The refusal is `invalid-json`: the same code the journal uses when
    an investigation's material cannot be written. */
function directMaterial(material: string | undefined): unknown {
  if (material === undefined) return '';
  if (!namesToJSON(material)) {
    if (!canPersist(material)) throw new ServiceError('invalid-json');
    return material;
  }
  try {
    const spelled = JSON.stringify(material, persistableReplacer);
    if (spelled === undefined) return undefined;
    const parsed: unknown = JSON.parse(spelled);
    if (!canPersist(parsed)) throw new ServiceError('invalid-json');
    return parsed;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-json');
  }
}

/** Run one direct no-tool sample and cache its text under the stable key.

    The successful attempt and the stable-key cache commit in one batch, so a
    crash can never leave an answered request the next phase re-samples. This
    phase's own stop and deadline gates have already run (the context's
    `execute` check and the round's out-of-time check), so they keep deciding
    before an already judged failure replaces the freeze and the dispatch.
    Material is judged after those gates and after the configuration binding:
    a bad key, a missing configuration, a cache hit, or a refused `execute`
    still reports its own code. */
export async function sampleDirect(port: WorkflowPort, key: string, configuration: string, material: string | undefined): Promise<string> {
  port.check('execute');
  const binding = port.binding(configuration);
  const content = directMaterial(material);
  const selection = port.selection();
  const selected = applySelection(selection.host, {
    record: selection.record, selector: configuration, source: binding.configuration,
    // The slot is typed as text. A tree with no toJSON is still the host's
    // object, so clone spells it once; a toJSON result is already plain JSON.
    entry: binding.model, messages: buildGenerationMessages(binding.configuration.instructions, content as string),
  });
  const frozen = freeze(port, selected.source, selected.entry, selected.messages);
  attachSources(frozen.record, selection.record);
  const judged = replayedFailure(port.records, frozen.record);
  if (judged !== null) throw judged;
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