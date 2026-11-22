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
import { AttemptAborted, failedAttempt, pendingAttempt, runAttempt, stoppedUnknownAttempt, succeededAttempt } from '../model/attempt.js';
import type { AttemptRecord } from '../model/attempt.js';
import type { ObservationPort } from '../model/observation.js';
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
      it. A refusal maps through the policy's own failed/blocked terminal. */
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
  readonly cancel: (startedAt: string | undefined, error: unknown) => void;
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
      policy.cancel(startedAt, error);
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

/** Send one frozen request and commit the attempt it produced.

    A conversation dispatch that receives `context-overflow` before its compaction
    chance is spent records that failed attempt, then sends only an adopted
    replacement. The same payload is not sent again. A second overflow, or a
    chance that cannot be adopted, closes as `context-budget`. Generation and any
    dispatch without `recoverOverflow` still fail with the provider code.

    Null means this dispatch closed without a result: the policy's own terminal
    was written, registration was refused before the call, or a stop won during
    overflow recovery. A received result keeps its fields even if its success
    record is refused, so late tool pairing can still finish. Only an adopted
    success carries this dispatch's requestRef as an internal responseRef; a
    later business refusal does not undo adoption. */
export async function dispatchAttempt(source: AttemptDispatch, policy: FailurePolicy): Promise<DispatchResult | null> {
  let current = source;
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
    const number = current.attemptNumber ?? 1;
    const dispatch: AttemptDispatch = number === 1 ? current : {
      ...current,
      record: attempt => current.record({ ...attempt, number }),
    };
    let startedAt: string | undefined;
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
      const result = await runAttempt(dispatch.protocol, dispatch.provider, dispatch.request, secret, {
        signal: dispatch.signal,
        deadlineAt: dispatch.deadlineAt,
        ...(dispatch.outbound === undefined ? {} : { outbound: request => dispatch.outbound!(request) }),
      }, dispatch.attemptObservation?.(dispatch.requestRef, pending.number));
      if (dispatch.interrupted?.(dispatch.requestRef, number)) return null;
      dispatch.qualifyResult?.(dispatch.request);
      const success = succeededAttempt(result, startedAt);
      if (success.status === 'succeeded' && dispatch.request.origin === 'interactive-turn'
        && dispatch.request.purpose === 'answer' && result.toolCalls !== undefined) success.toolCalls = structuredClone(result.toolCalls);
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
      // Local budget and this overflow share one chance. The failed attempt keeps
      // the provider code; the input ends as context-budget when that chance is
      // already spent or cannot be adopted. The same payload is not sent again.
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
