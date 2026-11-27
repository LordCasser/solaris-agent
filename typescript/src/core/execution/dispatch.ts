/** One frozen request's attempt: registration before the call, its terminal after.

    Every execution policy dispatches model requests the same way: the attempt is
    registered as `pending` before the call, so a crash leaves a persisted fact
    instead of an invisible invocation; the call runs under the owning input's
    cancel signal and absolute deadline; and a received result replaces that
    record with `succeeded`. Requests stay with their caller — each policy
    assembles its own messages, attribution and tool schema — while this module
    owns the attempt lifecycle every policy shares.

    What still differs is the status machine a failed dispatch belongs to, so the
    caller passes its own terminal and the rules that decide what a failure
    records. Those rules are facts of the policy, not of this module: a session
    input that authorized before its round records nothing for a refusal, while a
    round that checks its own authority treats one as a failed attempt. */
import type { Provider } from '../../definitions/provider.js';
import { ModelError } from '../../errors/modelError.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelResult, ProviderProtocol } from '../../llm/types.js';
import { expired } from '../../util/time.js';
import { AttemptAborted, failedAttempt, isAdoptableSchedulingReply, pendingAttempt, runAttempt, stoppedUnknownAttempt, succeededAttempt } from '../model/attempt.js';
import type { AttemptRecord } from '../model/attempt.js';
import { AttemptObservation, type ObservationPort } from '../model/observation.js';
import type { FrozenRequest } from '../model/request.js';
import { estimateProjectedTokens, requestInputAllowance } from '../model/skillText.js';

/** Internal handoff of a received result; only its adopted attempt owns a response reference. */
export type DispatchResult = ModelResult & { responseRef?: string };

/** Where one dispatch sends, and what state it registers its attempt against. */
export type AttemptDispatch = ObservationPort & {
  readonly requestRef: string;
  /** The frozen payload; every attempt of one request reuses it unchanged. */
  readonly request: FrozenRequest;
  /** The protocol and provider this request goes over. */
  readonly protocol: ProviderProtocol;
  readonly provider: Provider;
  /** The bound model's window, used when a legacy request lacks a frozen budget. */
  readonly contextTokens?: number;
  /** The absolute deadline of the owning input; `undefined` when its policy sets none. */
  readonly deadlineAt: string | undefined;
  /** Cooperative cancellation of the owning input. */
  readonly signal: AbortSignal;
  /** Scheduler abort of this live send. Not `signal`, and not the input deadline.

      Only an experimental answer sets it. A `ServiceError` reason fails this
      dispatch through the policy's `fail` with that code; it is not a user
      cancel. The owning signal and deadline still win. Any other reason is ignored. */
  readonly schedulingSignal?: AbortSignal;
  /** Recheck an experimental answer's original confirmation window before sending or retrying. */
  readonly checkSchedulingWindow?: () => void;
  /** The credential this dispatch sends with; resolved inside the dispatch's bounds. */
  readonly secret: () => string;
  /** Persist one attempt record; false means the owning input already settled. */
  readonly record: (attempt: AttemptRecord) => boolean;
  /** Authorize this dispatch; a policy that authorizes per turn passes none. */
  readonly check?: () => void;
  /** Ordinal of this send. Absent means the first attempt of the request.

      A generation resume passes the next ordinal. The pending, failed and
      succeeded records of this dispatch all keep it; the frozen request does not. */
  readonly attemptNumber?: number;
  /** A local interrupt supersedes every outcome of this exact dispatch. */
  readonly interrupted?: (requestRef: string, number: number) => boolean;
  readonly qualifyResult?: (request: FrozenRequest) => void;
  /** Recheck the current execute grant after the pending attempt is durable, before send.

      Registration is not send permission. A generation input passes this so a
      grant revoked while resolving the credential cannot reach the provider.
      Stop and close stay ahead of it: a registration they already refused
      never calls it. */
  readonly reauthorize?: () => void;
  /** Copy the frozen request for the provider. The journal record stays unchanged. */
  readonly outbound?: (request: FrozenRequest) => FrozenRequest;
  /** Notify once when this send has transport evidence. Not local `started`.

      `attempt` is the ordinal of this send, the same number as its pending
      record. The built-in adapter reports a 2xx SSE response that has a body,
      before the first token. A custom adapter that never calls the request
      hook is reported on its first provider event. Abort, an expired deadline,
      or a failure before that evidence does not call this, and one attempt
      calls it at most once. The callback runs on the attempt's stack, before
      the first token is read, and must not wait for that attempt to finish. */
  readonly onTransportConfirmed?: (requestRef: string, attempt: number) => void;
  /** Recheck the frozen history's current read right once, before the attempt exists.

      The round's host callbacks after the round-start read authorization (the
      execute check, credential resolution and, when it applies, compaction) may
      re-enter the business and revoke a source; this recheck runs after the last
      of them and before registration, so a refusal costs zero provider calls
      (design-f12 D4). The post-overflow replacement repeats this window. */
  readonly recheck?: () => void;
  /** Check the whole source set this frozen request is about to send.

      The history basis is not the whole request: selected skills and the
      material a consumed internal message relayed are on the frozen request
      itself. This runs in the same window as `recheck` — after the last host
      callback and before the pending attempt exists — so a refused send leaves
      no attempt counting as spend, and the post-overflow replacement repeats
      it. A scheduled answer rechecks the same sources at its final outbound
      boundary, after registration. Refusals use the policy's own terminal. */
  readonly authorizeSources: (request: FrozenRequest) => void;
  /** Spend this request's one compaction chance after endpoint `context-overflow`.

      Omitted by generation and direct requests, which never compact. A conversation
      round passes the same entry as its pre-dispatch budget check. Null means the
      input already settled, so no budget terminal replaces that decision. */
  readonly recoverOverflow?: () => { readonly requestRef: string; readonly record: FrozenRequest } | null | Promise<{ readonly requestRef: string; readonly record: FrozenRequest } | null>;
  /** Charge this send against the owning conversation's own model ceiling.

      Called once per send, before the attempt or the provider exists: a round
      start already charged the fresh answer, but an adopted replacement is a
      further send of the same conversation, so the ceiling is read again at the
      dispatch it precedes. A refusal throws out of this dispatch without
      recording an attempt — nothing was sent, so nothing is spend — and the
      carrier's own terminal policy settles the cause; an owner deadline that
      already passed outranks that refusal. Omitted by policies with no
      per-conversation ceiling (generation and the interactive main turn). */
  readonly charge?: () => void;
};

/** How one execution policy closes the facts and the terminal of a failed dispatch. */
export type FailurePolicy = {
  /** Whether a failure raised before the call still commits a failed attempt. */
  readonly recordsUnsent: boolean;
  /** Whether a failed record keeps the dispatch error — it carries what the send observed. */
  readonly keepsCause: boolean;
  /** Whether the input's own deadline outranks both the call and the reported error. */
  readonly deadlineFirst: boolean;
  /** Whether an error the dispatch cannot classify settles as `internal-error` instead of escaping. */
  readonly settlesUnknown: boolean;
  /** Write the policy's own terminal for a dispatch that ends without a result.

      `details` is the failed cause's declared diagnostic, carried so the
      terminal can apply its own narrow gate; a policy whose failure has none
      passes nothing and keeps its previous shape. */
  readonly fail: (code: string, details?: unknown) => void;
  /** Close the attempt a stop decision abandoned before it confirmed its stop. */
  readonly cancel: (startedAt: string | undefined, error: unknown, requestRef: string, attempt: number) => void;
};

/** The attempt record of a dispatch that a stop decision abandoned.

    The abandoned attempt never confirmed its stop, but what its stream already
    reported stays spend; the policy's own sink decides where that record lands. */
export function cancelledAttempt(startedAt: string | undefined, error: unknown): AttemptRecord {
  return stoppedUnknownAttempt(failedAttempt('stop-unknown', startedAt, error));
}

/** The failed record of one dispatch; only a policy that keeps the cause carries the observation. */
function failedRecord(policy: FailurePolicy, code: string, startedAt: string | undefined, error: unknown): AttemptRecord {
  return failedAttempt(code, startedAt, policy.keepsCause ? error : undefined);
}

/** Record one failed dispatch, then write the policy's terminal.

    A deadline bound reports `deadline` whatever error it surfaced as, and so does
    any failure that a policy's own expired deadline outranks. An error outside
    the error contract escapes unless the policy settles it. A cancelled attempt
    closes through the policy instead and writes no terminal here: its saved stop
    — or the recoverable checkpoint of a close — already decided. */
function failed(dispatch: AttemptDispatch, policy: FailurePolicy, error: unknown, startedAt: string | undefined): void {
  if (error instanceof AttemptAborted) {
    if (error.reason === 'cancelled') {
      policy.cancel(startedAt, error, dispatch.requestRef, dispatch.attemptNumber ?? 1);
      return;
    }
    dispatch.record(failedRecord(policy, 'deadline', startedAt, error));
    policy.fail('deadline');
    return;
  }
  if (policy.deadlineFirst && expired(dispatch.deadlineAt)) {
    dispatch.record(failedRecord(policy, 'deadline', startedAt, error));
    policy.fail('deadline');
    return;
  }
  // The attempt was already registered. Record it even when `recordsUnsent`
  // is false: that flag is only for a failure before the call. This is not a
  // user cancel, so it does not take the cancel path above.
  if (error instanceof ServiceError && error === dispatch.schedulingSignal?.reason) {
    dispatch.record(failedRecord(policy, error.code, startedAt, error));
    policy.fail(error.code);
    return;
  }
  if (error instanceof ModelError) {
    dispatch.record(failedRecord(policy, error.code, startedAt, error));
    policy.fail(error.code, error.details);
    return;
  }
  if (error instanceof ServiceError) {
    if (policy.recordsUnsent) dispatch.record(failedRecord(policy, error.code, startedAt, error));
    policy.fail(error.code);
    return;
  }
  if (policy.settlesUnknown) {
    dispatch.record(failedRecord(policy, 'internal-error', startedAt, error));
    policy.fail('internal-error');
    return;
  }
  throw error;
}

/** Send a frozen request and commit each attempt it produces.

    An experimental ordinary answer carrying a force barrier can retry its
    frozen payload once after a retryable transport failure. The same dispatch
    also retains its existing compaction chance for `context-overflow`: record
    the failed attempt and send only an adopted replacement. An exhausted or
    unavailable replacement closes as `context-budget`. A dispatch without
    `recoverOverflow` still fails with the provider code.

    Null means this dispatch closed without a result: the policy's own terminal
    was written, registration was refused before the call, or a stop won during
    overflow recovery. A received result keeps its fields even if its success
    record is refused, so late tool pairing can still finish. Only an adopted
    success carries this dispatch's requestRef as an internal responseRef; a
    later business refusal does not undo adoption. */
export async function dispatchAttempt(source: AttemptDispatch, policy: FailurePolicy): Promise<DispatchResult | null> {
  let current = source;
  const { interrupted, signal, schedulingSignal } = source;
  const deadlineAt = () => source.deadlineAt;
  let transportRetryRef: string | undefined;
  for (;;) {
    // Every send of the same conversation is charged before it exists. The
    // refusal is that conversation's own terminal, not this call's failure:
    // it leaves no attempt behind and never reaches the provider. A deadline
    // that already passed outranks the ceiling the same send would also hit.
    try {
      current.charge?.();
    } catch (error) {
      if (error instanceof ServiceError && error.code === 'model-limit' && expired(current.deadlineAt)) {
        throw new ServiceError('deadline');
      }
      throw error;
    }
    const carrier = current;
    const number = carrier.attemptNumber ?? 1;
    const retryingTransport = transportRetryRef === carrier.requestRef;
    const dispatch: AttemptDispatch = number === 1 ? carrier : {
      ...carrier,
      get deadlineAt() { return retryingTransport ? deadlineAt() : carrier.deadlineAt; },
      record: attempt => carrier.record({ ...attempt, number }),
    };
    const scheduling = dispatch.request.purpose === 'answer' ? dispatch.request.scheduling : undefined;
    const canRetryTransport = scheduling?.barrier !== undefined && transportRetryRef === undefined && (source.attemptNumber ?? 1) === 1;
    const copyPayload = canRetryTransport || retryingTransport;
    const checkBeforeSend = scheduling !== undefined || dispatch.checkSchedulingWindow !== undefined;
    const requireSendBounds = (): void => {
      const overdue = expired(deadlineAt());
      if (interrupted?.(dispatch.requestRef, number)) throw new AttemptAborted('cancelled');
      if (overdue) throw new AttemptAborted('deadline');
      if (signal.aborted) throw new AttemptAborted('cancelled');
      if (schedulingSignal?.reason instanceof ServiceError) throw schedulingSignal.reason;
    };
    const checkSendWindow = (): void => {
      requireSendBounds();
      try {
        dispatch.checkSchedulingWindow?.();
      } finally {
        requireSendBounds();
      }
    };
    let startedAt: string | undefined;
    let sending: AttemptObservation | undefined;
    let checkingOutboundSources = false;
    try {
      dispatch.check?.();
      const secret = dispatch.secret();
      if (policy.deadlineFirst && expired(dispatch.deadlineAt)) {
        // No model call was made, so no attempt is recorded.
        policy.fail('deadline');
        return null;
      }
      // The dispatch-window recheck keeps stop and deadline ahead of it and runs
      // after the last host callback, so the attempt it precedes does not exist
      // yet and a refusal never reaches the provider (design-f12 D4). The
      // request's own source set is checked in that same window: the history
      // recheck covers the basis, not the skills and relayed material on it.
      dispatch.recheck?.();
      dispatch.authorizeSources(dispatch.request);
      // Re-estimate even on resume, where the historical estimate may omit skills.
      // This gate also covers adopted replacements and direct generation sends.
      if (estimateProjectedTokens(dispatch.request, dispatch.outbound) >= requestInputAllowance(dispatch.request, dispatch.contextTokens)) {
        if (dispatch.signal.aborted) return null;
        policy.fail(expired(dispatch.deadlineAt) ? 'deadline' : 'context-budget');
        return null;
      }
      // The pending record persists before dispatch, so a crash during the call
      // leaves a real fact instead of an invisible invocation.
      const pending = number === 1 ? pendingAttempt() : { ...pendingAttempt(), number };
      if (!dispatch.record(pending)) return null;
      startedAt = pending.startedAt;
      // Registration is not send permission. Credential and deadline callbacks
      // already ran; a stop or close already returned above. Recheck the current
      // execute grant before the provider is called. A refusal closes this same
      // attempt as failed with no usage. A rejected write means the stop or
      // close won inside the recheck, so that decision is left as it stands.
      if (dispatch.reauthorize !== undefined) {
        try {
          dispatch.reauthorize();
        } catch (error) {
          if (!(error instanceof ServiceError)) throw error;
          const code = policy.deadlineFirst && expired(dispatch.deadlineAt) ? 'deadline' : error.code;
          if (dispatch.record(failedAttempt(code, startedAt))) policy.fail(code);
          return null;
        }
      }
      const observed = dispatch.attemptObservation?.(dispatch.requestRef, pending.number)
        ?? (canRetryTransport ? new AttemptObservation() : undefined);
      // The observation starts after outbound preparation and immediately before
      // protocol consumption. Only a failure from that send can use the retry.
      sending = canRetryTransport && observed?.started === false ? observed : undefined;
      const result = await runAttempt(dispatch.protocol, dispatch.provider, dispatch.request, secret, {
        signal: dispatch.signal,
        deadlineAt: dispatch.deadlineAt,
        ...(dispatch.outbound === undefined && !checkBeforeSend && !copyPayload ? {} : { outbound: request => {
          const outbound = dispatch.outbound === undefined ? request : dispatch.outbound(request);
          // A custom protocol receives mutable messages and tools. Isolate its
          // copy so the first stream cannot change the source of the retry.
          const visible = copyPayload ? {
            ...outbound, messages: structuredClone(outbound.messages),
            ...(outbound.tools === undefined ? {} : { tools: structuredClone(outbound.tools) }),
          } : outbound;
          if (checkBeforeSend) checkSendWindow();
          if (scheduling !== undefined) {
            // The frozen request still carries the producer references.
            checkingOutboundSources = true;
            try {
              dispatch.authorizeSources(dispatch.request);
            } finally {
              checkSendWindow();
            }
            checkingOutboundSources = false;
          }
          return visible;
        } }),
        ...(dispatch.onTransportConfirmed === undefined ? {} : {
          onTransportConfirmed: () => {
            try {
              dispatch.onTransportConfirmed!(dispatch.requestRef, pending.number);
            } catch (error) {
              sending = undefined;
              throw error;
            }
          },
        }),
        ...(dispatch.schedulingSignal === undefined ? {} : { schedulingSignal: dispatch.schedulingSignal }),
      }, observed);
      sending = undefined;
      if (dispatch.interrupted?.(dispatch.requestRef, number)) return null;
      dispatch.qualifyResult?.(dispatch.request);
      const success = succeededAttempt(result, startedAt);
      if (success.status === 'succeeded' && dispatch.request.origin === 'interactive-turn'
        && dispatch.request.purpose === 'answer' && result.toolCalls !== undefined) success.toolCalls = structuredClone(result.toolCalls);
      // One proof on this success, and only for an experimental ordinary answer.
      // Absent means not adoptable, or the experiment is off. Main and child
      // share this write; a later refusal does not add the field to a failure.
      if (success.status === 'succeeded' && dispatch.request.purpose === 'answer' && dispatch.request.scheduling !== undefined
        && isAdoptableSchedulingReply(result)) success.schedulingAccepted = true;
      const adopted = dispatch.record(success);
      // runAttempt owns the validated body, but protocol extras cannot claim an
      // internal reference. Return a separate object without rewriting its result.
      if (!adopted && dispatch.interrupted?.(dispatch.requestRef, number)) return null;
      const { responseRef: _untrustedRef, ...response } = result as DispatchResult;
      return adopted ? { ...response, responseRef: dispatch.requestRef } : response;
    } catch (error) {
      if (dispatch.interrupted?.(dispatch.requestRef, number)) return null;
      // An expired deadline still outranks the provider code, including overflow.
      if (policy.deadlineFirst && expired(dispatch.deadlineAt)) {
        failed(dispatch, policy, error, startedAt);
        return null;
      }
      if (checkingOutboundSources && error instanceof ServiceError) {
        // A failure in this window closes the attempt that was already registered.
        if (dispatch.record(failedRecord(policy, error.code, startedAt, error))) policy.fail(error.code);
        return null;
      }
      if (sending?.started === true && error instanceof ModelError && error.code === 'transport' && error.retryable === true) {
        if (!dispatch.record(failedRecord(policy, error.code, startedAt, error))) return null;
        try {
          checkSendWindow();
        } catch (bound) {
          // This failed send owns the transport record and its usage. A bound
          // reached before the next send closes the owner without a new attempt.
          if (dispatch.interrupted?.(dispatch.requestRef, number)) return null;
          if (bound instanceof AttemptAborted) {
            if (bound.reason === 'deadline') policy.fail('deadline');
          } else if (bound instanceof ServiceError) {
            policy.fail(bound.code);
          } else if (policy.settlesUnknown) {
            policy.fail('internal-error');
          } else {
            throw bound;
          }
          return null;
        }
        transportRetryRef = dispatch.requestRef;
        current = { ...current, attemptNumber: number + 1 };
        continue;
      }
      // Local budget and provider overflow share one compaction chance. An
      // overflow can move to an adopted replacement only.
      if (error instanceof ModelError && error.code === 'context-overflow' && current.recoverOverflow !== undefined) {
        if (!dispatch.record(failedRecord(policy, error.code, startedAt, error))) return null;
        if (current.request.compactionAttempted === true) {
          policy.fail('context-budget');
          return null;
        }
        // The provider failure is already recorded. A summary that cannot be
        // adopted ends the input; it does not record a second attempt or send
        // the same payload again.
        let recovered: { readonly requestRef: string; readonly record: FrozenRequest } | null;
        try {
          recovered = await current.recoverOverflow();
        } catch (recovery) {
          if (recovery instanceof ServiceError) {
            policy.fail(recovery.code);
            return null;
          }
          if (policy.settlesUnknown) {
            policy.fail('internal-error');
            return null;
          }
          throw recovery;
        }
        if (recovered === null || recovered.requestRef === current.requestRef || recovered.record.compactionAttempted !== true) {
          if (recovered === null) return null;
          policy.fail('context-budget');
          return null;
        }
        current = { ...current, requestRef: recovered.requestRef, request: recovered.record, attemptNumber: undefined };
        continue;
      }
      failed(dispatch, policy, error, startedAt);
      return null;
    }
  }
}
