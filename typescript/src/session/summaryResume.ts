/** Interrupted-summary recovery: resume the same summary, adopt its candidate.

    A blocking compaction commits the spent marker, the closed range and the
    frozen summary request before it samples, so a process that dies while the
    summary is in flight leaves a real position behind. Recovery finishes that
    position instead of settling the input as a lost answer: the same summary
    request is resent at its next ordinal under the original deadline, or the
    candidate the crash had already saved is checked and adopted without
    sampling. This module owns the session half — the gate, the conversation
    carrier each summary was frozen in, and the abandoned attempt it settles
    first; the compaction rules themselves stay in
    [execution/compaction](../../core/execution/compaction.ts).
*/
import type { Channel } from '../definitions/channel.js';
import { ServiceError } from '../errors/serviceError.js';
import { CONVERSATION_KEY } from '../core/conversation/conversation.js';
import {
  adoptedContinuations, frozenModel, resumeCompaction, savedCandidate, SUMMARY_ADOPTED, SUMMARY_BUDGET, unfinishedCompactions,
} from '../core/execution/compaction.js';
import type { CompactionPort, SummaryResume, UnfinishedCompaction } from '../core/execution/compaction.js';
import { takeModelCall } from '../core/execution/treeQuota.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import type { FrozenRequest } from '../core/model/request.js';
import { authorizeRequestRead, skillOutbound } from '../core/model/skillText.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';
import { expired } from '../util/time.js';
import { nextAttemptNumber, pendingAttemptChanges } from './attempts.js';
import { resolveSecret } from './credential.js';
import { captureHistory, readContext } from './history.js';
import type { Session } from './session.js';
import type { Submission } from './submission.js';

/** The admitted input recovery may hand to the interrupted-summary resume. */
export type SummarySubject = {
  readonly requestId: string;
  readonly deadlineAt?: string;
};

/** The awaiting input whose crash left a committed summary unfinished.

    Recovery resumes that summary instead of settling the input as a lost
    answer, so this answers only while the position can still be resumed: a
    saved stop decision and an already reached deadline keep their own
    settlement, and a position whose replacement is already committed or was
    superseded by a later request is no longer open. */
export function interruptedSummary(session: Session, subject: SummarySubject | null): SummarySubject | null {
  if (subject === null) return null;
  if (session.stopAddresses(subject.requestId) || expired(subject.deadlineAt)) return null;
  return unfinishedCompactions(session.journal.records, subject.requestId).length === 0 ? null : subject;
}

/** The awaiting input whose crash adopted a replacement it never dispatched.

    Adoption is not the input's answer: the replacement request still has to
    continue its own conversation and turn, so a crash between the commit and
    the send leaves the same open position as an unfinished summary and must be
    continued before anything settles the input. Only a position whose
    conversation this session still holds a carrier for counts: a turn, an
    investigation or a child that already reached its terminal keeps that
    terminal, and a stop decision or a reached deadline keeps the settlement it
    already owns. */
export function awaitingContinuation(session: Session, subject: SummarySubject | null): SummarySubject | null {
  if (subject === null) return null;
  if (session.stopAddresses(subject.requestId) || expired(subject.deadlineAt)) return null;
  const positions = adoptedContinuations(session.journal.records, subject.requestId);
  return positions.some(position => continuable(session, position.conversationKey)) ? subject : null;
}

/** Whether this session still holds the carrier one conversation continues in.

    The main turn, an investigation and a delegated child each own a driver
    recovery can restart from a frozen request; a conversation whose carrier is
    gone is not a position this call can continue. */
function continuable(session: Session, key: string): boolean {
  if (key === CONVERSATION_KEY) return session.interactive !== null;
  const child = session.delegation?.children.get(key);
  if (child !== undefined) return child.record.status === 'working';
  return session.workflow?.investigationByHistory(key) !== undefined;
}

/** Finish every compaction this input left in flight and report the one verdict.

    `SUMMARY_BUDGET` wins over an adopted block: the one opportunity ended
    without one for at least this position, which is the failure the
    interrupted round itself would have reached. */
export async function resumeInterruptedSummary(session: Session, submission: Submission, subject: SummarySubject): Promise<SummaryResume> {
  let verdict: SummaryResume = null;
  for (const position of unfinishedCompactions(session.journal.records, subject.requestId)) {
    const outcome = await finish(session, submission, subject, position);
    if (outcome === SUMMARY_BUDGET) verdict = SUMMARY_BUDGET;
    else if (outcome === SUMMARY_ADOPTED && verdict === null) verdict = SUMMARY_ADOPTED;
  }
  return verdict;
}

/** Resume one unfinished compaction, then adopt its block or end the position. */
async function finish(session: Session, submission: Submission, subject: SummarySubject, position: UnfinishedCompaction): Promise<SummaryResume> {
  if (session.closing || session.stopAddresses(subject.requestId) || expired(subject.deadlineAt)) return null;
  const carrier = conversationCarrier(session, submission, subject, position.sourceRequest);
  const history = readContext(session, captureHistory(session), carrier.key);
  const saved = savedCandidate(session.journal.records, position.summary);
  let number = 0;
  if (saved === null) {
    // The dispatch died with the process, so its terminal never arrived.
    // Settling it first is what makes the resumed send the next ordinal
    // instead of a second send under the same identity.
    const abandoned = pendingAttemptChanges(session.journal.records, position.summary);
    if (abandoned.length > 0) session.appendBusiness(abandoned);
    number = nextAttemptNumber(session.journal.records, position.summary);
  }
  return await resumeCompaction(carrier.port, history, position, { saved, number });
}

/** One conversation's own History key and the port its summary is resent in. */
type Carrier = { readonly key: string; readonly port: CompactionPort };

/** The carrier owning the conversation one summary was frozen in.

    The resend needs that conversation's provider and authorization surface: an
    investigation or delegation configuration may use another model binding
    than the session's own channel. */
function conversationCarrier(session: Session, submission: Submission, subject: SummarySubject, source: FrozenRequest): Carrier {
  const key = conversationKey(source);
  const requestId = subject.requestId;
  const shared = {
    protocol: session.protocol,
    // Adoption rebuilds a request under the identity it was frozen with.
    model: frozenModel(source),
    signal: submission.signal,
    deadlineAt: subject.deadlineAt,
    check: (): void => {
      const decision = session.executeDecision();
      if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable');
    },
    outbound: (request: FrozenRequest): FrozenRequest => skillOutbound(session, request),
    // The resumed send keeps the round's whole window: the conversation's own
    // sources are checked after its last host callback and before the attempt.
    authorizeSources: (request: FrozenRequest): void => authorizeRequestRead(session, request),
    // The resumed send is the conversation's own model call, exactly as the
    // attempt the crash interrupted was: a conversation that already spent its
    // channel ceiling leaves this position unsampled instead of buying one
    // more call through recovery.
    charge: (): void => takeModelCall({
      records: session.journal.records,
      ceiling: ceilingOf(session.channel),
      requestId,
      conversationKey: key,
    }),
  };
  if (key === CONVERSATION_KEY) {
    return {
      key,
      port: {
        ...shared,
        provider: session.provider,
        secret: () => resolveSecret(session),
        settled: () => session.closing || session.treeSettled(requestId),
        attemptObservation: (ref: string, number: number) => session.attemptObservation(ref, number),
        recordAttempt: (ref: string, attempt: AttemptRecord) => session.closing || session.inputSettled(requestId)
          ? false : session.commitAttempt(requestId, ref, attempt, [], changes => session.appendBusiness(changes)),
        append: (changes: readonly Change[]) => { session.appendBusiness(changes); return true; },
      },
    };
  }
  const investigation = session.workflow?.investigationByHistory(key);
  if (investigation !== undefined) {
    const provider = investigation.binding.provider;
    return {
      key,
      port: {
        ...shared,
        provider,
        secret: () => session.secretFor(provider),
        settled: () => session.closing || session.inputSettled(requestId),
        attemptObservation: (ref: string, number: number) => session.attemptObservation(ref, number),
        recordAttempt: (ref: string, attempt: AttemptRecord) => session.closing ? false : session.recordWorkflowAttempt(requestId, ref, attempt),
        append: (changes: readonly Change[]) => { session.appendWorkflow(changes); return true; },
      },
    };
  }
  const delegation = session.delegation;
  const child = delegation?.children.get(key);
  if (delegation !== null && child !== undefined) {
    const provider = child.binding.provider;
    return {
      key,
      port: {
        ...shared,
        provider,
        secret: () => { const secret = session.secretFor(provider); child.qualify(); return secret; },
        settled: () => session.closing || delegation.closing || child.record.status !== 'working',
        attemptObservation: (ref: string, number: number) => child.attemptObservation(ref, number),
        recordAttempt: (ref: string, attempt: AttemptRecord) => child.recordAttempt(ref, attempt),
        append: (changes: readonly Change[]) => {
          child.qualify();
          if (child.record.status !== 'working' || delegation.closing || session.inputSettled(requestId) || child.signal.aborted) return false;
          return delegation.port.commitModel(child.record.requestId, changes);
        },
        // A child conversation spends its own rounds, so the resumed summary
        // is charged on the child's identity and channel ceiling, exactly as
        // its live rounds are.
        charge: (): void => takeModelCall({
          records: delegation.port.records,
          ceiling: delegation.port.channel.limits.maxModelCalls,
          requestId: child.record.requestId,
          conversationKey: key,
        }),
      },
    };
  }
  throw new ServiceError('corrupt-session', 503);
}

/** One channel's declared per-conversation model ceiling, if it declares one.

    A generation channel has no conversation rounds to bound, so it declares
    no `maxModelCalls` at all. */
function ceilingOf(channel: Channel): number | undefined {
  return channel.kind === 'generation' ? undefined : channel.limits.maxModelCalls;
}

/** The conversation one compaction's source request answered in. */
function conversationKey(source: FrozenRequest): string {
  const owner: unknown = source.owner;
  const key = isJsonObject(owner) ? owner.conversationKey : undefined;
  if (typeof key !== 'string' || key === '') throw new ServiceError('corrupt-session', 503);
  return key;
}
