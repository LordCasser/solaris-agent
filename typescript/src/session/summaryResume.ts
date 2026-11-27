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
import { branchExplicitId } from '../definitions/configuration.js';
import { manualOwner } from '../core/surface/usageScope.js';
import { modelBindingHash } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedCompactions, checkSummary, closedRange, compactionKey, fits, manualShortens, newCompaction, projectMessages, summaryInput, summaryReferences } from '../core/context/compaction.js';
import { CONVERSATION_KEY } from '../core/conversation/conversation.js';
import { closeChildSchedule } from '../core/conversation/delegation/child.js';
import { withoutInterruptNotes } from '../core/context/messages.js';
import {
  adoptedContinuations, resumeCompaction, sampleSummary, savedCandidate, SUMMARY_ADOPTED, SUMMARY_ATTEMPTS, SUMMARY_BUDGET, unfinishedCompactions, willResendSummary,
} from '../core/execution/compaction.js';
import type { CompactionPort, SummaryResume, UnfinishedCompaction } from '../core/execution/compaction.js';
import { takeModelCall } from '../core/execution/treeQuota.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import { buildRequest, type FrozenRequest } from '../core/model/request.js';
import { applySelection, frozenBinding, relayedSources, skillSources } from '../core/model/selection.js';
import { authorizeRequestRead, authorizeSourceRead, estimateOutboundTokens, requestInputAllowance, setOutboundTokenEstimate, skillOutbound } from '../core/model/skillText.js';
import { closedStepEnds } from '../records/closure.js';
import { chain, checkedTimeline, hasOpenWork } from '../records/timeline.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject, sameJson } from '../util/json.js';
import { deadlineAfter, expired, now } from '../util/time.js';
import { nextAttemptNumber, pendingAttemptChanges } from './attempts.js';
import { requireCurrentBranch } from './branchControl.js';
import { captureHistory, checkedMessages, readContext, readHistory } from './history.js';
import { stopWaitMs, type Session, type SessionStopReceipt } from './session.js';
import { expectedHead, requireOperation, openWork, type BranchRef } from './timeline.js';
import { checkOwner, checkMetadataRead } from './usage.js';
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
  const requestId = subject.requestId;
  const stopped = (deadlineAt = subject.deadlineAt): boolean => session.treeSettled(requestId) || submission.signal.aborted
    || session.stopAddresses(requestId) || expired(deadlineAt);
  if (stopped()) return null;
  const key = conversationKey(position.sourceRequest);
  if (!continuable(session, key)) return null;

  const records = session.journal.records;
  const saved = savedCandidate(records, position.summary);
  const resend = saved === null && willResendSummary(records, position.summary);
  const scheduledResend = resend && session.interactive?.channel.toolScheduling !== undefined;
  const deadlineAt = scheduledResend ? session.deadlineFor(requestId) ?? subject.deadlineAt : subject.deadlineAt;
  const port = conversationCarrier(session, submission, { requestId, deadlineAt }, key, position.sourceRequest,
    resend ? position.summaryRequest : undefined);
  if (port.settled()) return null;
  if (scheduledResend) {
    if (stopped(deadlineAt)) return null;
    // Authorize the frozen model before closing old work. The host decision
    // can synchronously stop the original position.
    port.check(position.summaryRequest.model);
    if (stopped(deadlineAt) || !closeRestoredSchedule(session, requestId, key, position.sourceRequest)) return null;
    if (stopped(deadlineAt) || port.settled()) return null;
  }
  // Exhaustion already decided the budget outcome. Only a resend or a saved
  // candidate needs to read and authorize the conversation material again.
  const history = saved !== null || resend ? readContext(session, captureHistory(session), key) : null;
  if (stopped(deadlineAt) || port.settled()) return null;
  if (saved === null) {
    // The dispatch died with the process. Settle its pending attempt before a
    // resend at the next ordinal or the already decided budget terminal.
    const abandoned = pendingAttemptChanges(session.journal.records, position.summary);
    if (abandoned.length > 0) session.appendBusiness(abandoned);
  }
  if (history === null) return SUMMARY_BUDGET;
  const number = resend ? nextAttemptNumber(session.journal.records, position.summary) : 0;
  return await resumeCompaction(port, history, position, { saved, number });
}

/** Let the original carrier close its restored Turn's scheduled work before a resend. */
function closeRestoredSchedule(session: Session, requestId: string, key: string, source: FrozenRequest): boolean {
  const interactive = session.interactive;
  const turn = interactive?.currentTurn();
  if (interactive === null || turn?.status !== 'running' || turn.requestId !== requestId) return false;
  const branchId = interactive.inputs.get(requestId)?.branchId;
  requireCurrentBranch(session.journal.records, branchId);
  if (source.historySource?.branchId != null && source.historySource.branchId !== branchId) return false;
  if (key === CONVERSATION_KEY) {
    return turn.turnId === source.owner.turnId && interactive.closeRestoredSchedulingWork(requestId);
  }
  const delegation = session.delegation;
  const child = delegation?.children.get(key);
  if (delegation === null || delegation.closing || child === undefined || child.isDriving || child.signal.aborted
    || child.record.status !== 'working' || child.record.requestId !== requestId || child.record.turnId !== source.owner.turnId) return false;
  closeChildSchedule(delegation, child);
  return true;
}

/** Build the compaction port for the conversation that owns the summary.

    A resend checks the selected route against the carrier's original execution
    position. Adoption uses the source's frozen material and budget. The
    original carrier fills the port's provider and model fields in that path. */
function conversationCarrier(session: Session, submission: Submission, subject: SummarySubject, key: string, source: FrozenRequest, summaryToSend?: FrozenRequest): CompactionPort {
  const requestId = subject.requestId;
  const route = ({ provider, model }: Pick<CompactionPort, 'provider' | 'model'>) => {
    if (summaryToSend === undefined) return { provider, model };
    if (summaryToSend.model !== source.model) throw new ServiceError('implementation-incompatible', 409);
    const host = session.selectionFor(requestId).host;
    frozenBinding(host, source, provider);
    const binding = frozenBinding(host, summaryToSend, provider);
    return { provider: binding.provider, model: binding.entry };
  };
  const shared = {
    protocol: session.protocol,
    signal: submission.signal,
    deadlineAt: subject.deadlineAt,
    check: (model: string): void => session.check('execute', model),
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
    ...(session.channel.kind !== 'generation' && session.channel.recall?.synthesis === true ? { recallSynthesis: true } : {}),
  };
  if (key === CONVERSATION_KEY) {
    const binding = route(session);
    return {
      ...shared, ...binding,
      secret: () => session.secretFor(binding.provider),
      settled: () => session.treeSettled(requestId),
      attemptObservation: (ref: string, number: number) => session.attemptObservation(ref, number),
      recordAttempt: (ref: string, attempt: AttemptRecord) => session.closing || session.inputSettled(requestId)
        ? false : session.commitAttempt(requestId, ref, attempt, [], changes => session.appendBusiness(changes)),
      append: (changes: readonly Change[]) => { session.appendBusiness(changes); return true; },
    };
  }
  const investigation = session.workflow?.investigationByHistory(key);
  if (investigation !== undefined) {
    const binding = route(investigation.binding);
    return {
      ...shared, ...binding,
      secret: () => session.secretFor(binding.provider),
      settled: () => session.closing || session.inputSettled(requestId),
      attemptObservation: (ref: string, number: number) => session.attemptObservation(ref, number),
      recordAttempt: (ref: string, attempt: AttemptRecord) => session.closing ? false : session.recordWorkflowAttempt(requestId, ref, attempt),
      append: (changes: readonly Change[]) => { session.appendWorkflow(changes); return true; },
    };
  }
  const delegation = session.delegation;
  const child = delegation?.children.get(key);
  if (delegation !== null && child !== undefined) {
    const binding = route(child.binding);
    return {
      ...shared, ...binding,
      secret: () => { const secret = session.secretFor(binding.provider); child.qualify(); return secret; },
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

export type CompactRequest = { operationId: string; expectedHead: BranchRef };
export type CompactReceipt = {
  operationId: string; branch: BranchRef; commitSeq: number; created: boolean;
  status: 'pending' | 'blocked' | 'noop' | 'adopted' | 'failed' | 'cancelled';
  reason?: string; compactionRef?: string; coveredRange?: { from: number; to: number };
};
export type ManualOperation = Omit<CompactReceipt, 'created'> & {
  expectedHead: BranchRef; untilCommit: number; model: string; maxOutputTokens: number;
  contextTokens: number; timeoutMs?: number; deadlineAt?: string; boundHash: string | null;
  modelBindingHash: string; sources: readonly string[];
};

export function getManual(session: Session, id: string): ManualOperation | undefined {
  const value = session.journal.records.get(`compaction-op:${id}`);
  if (value === undefined) return undefined;
  if (!isJsonObject(value) || value.operationId !== id || !isJsonObject(value.expectedHead) || !isJsonObject(value.branch)
    || value.expectedHead.head !== value.branch.head || value.expectedHead.branchId !== value.branch.branchId
    || !Number.isSafeInteger(value.untilCommit) || !Number.isSafeInteger(value.commitSeq) || typeof value.model !== 'string'
    || !Array.isArray(value.sources) || !['pending', 'blocked', 'noop', 'adopted', 'failed', 'cancelled'].includes(String(value.status))) {
    throw new ServiceError('corrupt-session', 503);
  }
  return value as ManualOperation;
}

export function openManual(session: Session): ManualOperation | undefined {
  for (const key of session.journal.records.keys()) {
    if (!key.startsWith('compaction-op:')) continue;
    const op = getManual(session, key.slice('compaction-op:'.length))!;
    if (op.status === 'pending' || op.status === 'blocked') return op;
  }
  return undefined;
}

function receipt(op: ManualOperation, created: boolean): CompactReceipt {
  const { operationId, branch, status, commitSeq, compactionRef, coveredRange, reason } = op;
  return { operationId, branch: { ...branch }, status, created, commitSeq,
    ...(reason === undefined ? {} : { reason }), ...(compactionRef === undefined ? {} : { compactionRef }),
    ...(coveredRange === undefined ? {} : { coveredRange: { ...coveredRange } }) };
}

/** Each manual batch carries its operation revision so fixed history can include its non-node seq. */
function commitManual(session: Session, op: ManualOperation, changes: readonly Change[] = []): void {
  session.appendManual([...changes, { id: `compaction-op:${op.operationId}`, value: { ...op, commitSeq: session.journal.seq + 1 } }]);
}

function replayManual(session: Session, id: string, branch: BranchRef): CompactReceipt | undefined {
  const op = getManual(session, id);
  if (op === undefined) return undefined;
  if (branch.branchId !== op.branch.branchId || branch.head !== op.branch.head) throw new ServiceError('compaction-id-conflict', 409);
  checkMetadataRead(session, session.journal.records);
  return receipt(getManual(session, id)!, false);
}

/** Select against the original physical version without calling any host callback. */
function manualHistory(session: Session, op: ManualOperation) {
  const snapshot = captureHistory(session, { ...op.branch, untilCommit: op.untilCommit });
  const original = withoutInterruptNotes(checkedMessages(session, snapshot, CONVERSATION_KEY));
  const projected = projectMessages(snapshot.records, original, 'main');
  const span = closedRange('main', { messages: original, closedEnds: new Set(closedStepEnds(snapshot.records, CONVERSATION_KEY, original)),
    keepRecent: Math.max(1, Math.floor((op.contextTokens - op.maxOutputTokens) / 4)), previous: projected.compaction ?? undefined });
  return { snapshot, original, projected, span };
}

export async function admitManual(session: Session, request: CompactRequest): Promise<CompactReceipt> {
  const channel = session.channel;
  const initial = session.journal.records.get('session');
  if (!isJsonObject(initial) || initial.kind !== 'interactive' || channel.kind !== 'interactive') throw new ServiceError('unsupported-capability');
  if (!isJsonObject(request) || !Object.hasOwn(request, 'operationId') || !Object.hasOwn(request, 'expectedHead')
    || Reflect.ownKeys(request).length !== 2) throw new ServiceError('invalid-input');
  const id = request.operationId;
  requireOperation(id);
  const target = request.expectedHead;
  if (!isJsonObject(target) || Reflect.ownKeys(target).length !== 2 || !Object.hasOwn(target, 'branchId') || !Object.hasOwn(target, 'head')) {
    throw new ServiceError('invalid-input');
  }
  const branch = expectedHead(target);
  const existing = replayManual(session, id, branch);
  if (existing !== undefined) return existing;
  checkOwner(session, session.journal.records);
  session.check('configure');
  const selection = session.manualSelection();
  const { source, binding } = applySelection(session.selectionHost(), { record: { selection }, selector: 'main', source: channel,
    binding: { provider: session.provider, entry: session.model }, messages: [] });
  const timeoutMs = selection.limits?.timeoutMs ?? channel.limits.timeoutMs;
  const deadlineAt = timeoutMs === undefined ? undefined : deadlineAfter(timeoutMs);
  session.check('execute', source.model);
  const raced = replayManual(session, id, branch);
  if (raced !== undefined) return raced;
  checkOwner(session, session.journal.records);
  const current = checkedTimeline(session.journal.records).current;
  if (current?.branchId !== branch.branchId || current.head !== branch.head) throw new ServiceError('stale-branch', 409);
  if (session.implementationDrifted()) throw new ServiceError('implementation-incompatible', 409);
  if (hasOpenWork(openWork(session)) || session.activeToolCalls.size > 0) throw new ServiceError('compaction-busy', 409);
  // A synchronous rebind can clear the explicit selection without advancing the head.
  // Re-enter admission to authorize the model actually selected at this boundary.
  if (!sameJson(selection, session.manualSelection())) return admitManual(session, { operationId: id, expectedHead: branch });
  const op: ManualOperation = { operationId: id, branch, expectedHead: branch, untilCommit: session.journal.seq,
    commitSeq: session.journal.seq + 1, status: 'pending', model: source.model,
    modelBindingHash: modelBindingHash(source.model, binding.provider, binding.entry), boundHash: session.boundHash,
    maxOutputTokens: Math.min(source.sampling.maxOutputTokens ?? binding.entry.maxOutputTokens, binding.entry.maxOutputTokens),
    contextTokens: binding.entry.contextTokens, sources: skillSources({ selection }) ?? [],
    ...(deadlineAt === undefined ? {} : { deadlineAt, timeoutMs }) };
  if (manualHistory(session, op).span === null) {
    op.status = 'noop'; op.reason = 'nothing-to-compact';
  }
  commitManual(session, op);
  if (op.status === 'pending') await session.driveManual(op);
  return receipt(getManual(session, id)!, true);
}

export async function cancelManual(session: Session, op: ManualOperation, branchId?: string): Promise<SessionStopReceipt> {
  session.check('cancel');
  const requestedAt = now();
  requireCurrentBranch(session.journal.records, branchId);
  const current = getManual(session, op.operationId)!;
  if (current.status === 'pending' || current.status === 'blocked') {
    const stop = { status: 'cancelled' as const, operationId: op.operationId, requestedAt };
    const span = checkedCompactions(session.journal.records).get(`manual:${op.operationId}`);
    const pending = span === undefined ? [] : pendingAttemptChanges(session.journal.records, span.summary);
    const driver = session.manualDriver;
    commitManual(session, { ...current, status: 'cancelled', reason: 'cancelled' }, [{ id: 'stop', value: stop }, ...pending]);
    session.adoptStop(stop);
    driver?.abort();
    await driver?.join(stopWaitMs(op.deadlineAt));
  }
  return { sessionId: session.sessionId, status: 'stopped', cancelRequested: true };
}

/** Live execution and explicit recovery consume exactly the same frozen position. */
export async function resumeManual(session: Session, op: ManualOperation, signal: AbortSignal): Promise<void> {
  const records = session.journal.records;
  const source = `manual:${op.operationId}`;
  const settled = () => session.closing || signal.aborted || !['pending', 'blocked'].includes(getManual(session, op.operationId)!.status);
  function qualify(): void {
    if (expired(op.deadlineAt)) throw new ServiceError('deadline');
    checkOwner(session, records);
    if (session.implementationDrifted() || op.boundHash !== session.boundHash) throw new ServiceError('implementation-incompatible', 409);
    const current = records.get('current');
    if (!isJsonObject(current) || current.branchId !== op.branch.branchId) throw new ServiceError('stale-branch', 409);
    if (current.head === op.branch.head) return;
    // Configuration PUT can advance the head while the operation holds its frozen model.
    const index = checkedTimeline(records);
    const path = chain(index, index.current!.head);
    const at = path.indexOf(op.branch.head);
    const updates = new Set(session.journal.versions(branchExplicitId(op.branch.branchId)).map(version => version.commitSeq));
    if (at < 0 || path.slice(at + 1).some(id => !updates.has(index.nodes.get(id)!.seq))) throw new ServiceError('stale-branch', 409);
  }
  if (settled()) return;
  try {
    const prior = checkedCompactions(records).get(source);
    const abandoned = prior === undefined ? [] : pendingAttemptChanges(records, prior.summary);
    const stop = records.get('stop');
    if (isJsonObject(stop) && stop.operationId === op.operationId) {
      commitManual(session, { ...op, status: 'cancelled', reason: 'cancelled' }, abandoned);
      return;
    }
    if (abandoned.length > 0) commitManual(session, op, abandoned);
    qualify();
    let candidate = prior === undefined ? null : savedCandidate(records, prior.summary);
    const number = prior === undefined ? 1 : nextAttemptNumber(records, prior.summary);
    if (candidate === null && number > SUMMARY_ATTEMPTS) throw new ServiceError('compaction-rejected');
    const binding = session.selectionHost().bindingFor(op.model);
    if (binding === undefined || modelBindingHash(op.model, binding.provider, binding.entry) !== op.modelBindingHash) throw new ServiceError('implementation-incompatible', 409);
    session.check('execute', op.model);
    if (settled()) return;
    const { snapshot, original, projected, span } = manualHistory(session, op);
    if (span === null) throw new ServiceError('corrupt-session', 503);
    const recheck = () => {
      qualify();
      const covered = readHistory(session, snapshot, CONVERSATION_KEY, span.to - 1);
      authorizeSourceRead(session, relayedSources(covered));
      for (const message of covered) {
        if (message.responseRef !== undefined) authorizeRequestRead(session, snapshot.records.get(`request:${message.responseRef}`));
      }
    };
    const { reason: _previousReason, ...frozenOp } = op;
    const running: ManualOperation = { ...frozenOp, status: 'pending' };
    let fact = prior;
    let request: FrozenRequest;
    if (fact === undefined) {
      const input = summaryInput(original, 'main', span, projected.compaction === null ? undefined : projected.messages, snapshot.records);
      const summary = buildRequest({ model: op.model, sampling: { maxOutputTokens: op.maxOutputTokens } }, binding, input.messages,
        { origin: 'manual-compaction', purpose: 'summary', owner: { conversationKey: CONVERSATION_KEY, operationId: op.operationId } });
      request = summary.record;
      request.summaryFor = source; request.summaryMaterialVersion = 1;
      request.historySource = { ...op.branch, untilCommit: op.untilCommit, conversationKey: CONVERSATION_KEY, conversationId: 'main', range: { from: span.from, to: span.to } };
      if (op.sources.length > 0) request.sources = op.sources;
      const estimate = estimateOutboundTokens(session, request);
      setOutboundTokenEstimate(request, estimate);
      if (!fits(estimate, requestInputAllowance(request))) throw new ServiceError('context-budget');
      fact = newCompaction(source, summary.ref, span, { previous: projected.compaction?.source });
      if (settled()) return;
      commitManual(session, running, [{ id: compactionKey(source), value: fact }, { id: `request:${summary.ref}`, value: request }]);
    } else {
      const frozen = records.get(`request:${fact.summary}`);
      if (!isJsonObject(frozen) || manualOwner(records, fact.summary, frozen).operationId !== op.operationId
        || fact.to !== span.to || fact.from !== span.from || frozen.tools !== undefined) throw new ServiceError('corrupt-session', 503);
      request = frozen as FrozenRequest;
      frozenBinding(session.selectionHost(), request, binding.provider);
    }
    if (candidate === null) {
      const port: Omit<CompactionPort, 'append'> = {
        protocol: session.protocol, provider: binding.provider, model: binding.entry, deadlineAt: op.deadlineAt, signal, settled,
        check: model => { qualify(); session.check('execute', model); }, secret: () => session.secretFor(binding.provider),
        outbound: req => skillOutbound(session, req), authorizeSources: req => authorizeRequestRead(session, req),
        attemptObservation: (ref, number) => session.attemptObservation(ref, number),
        recordAttempt: (ref, attempt) => {
          if (settled()) return false;
          return session.commitAttempt({ operationId: op.operationId }, ref, attempt, [], changes => commitManual(session, running, changes));
        },
      };
      candidate = await sampleSummary(port, { recheck }, fact.summary, request, number);
    }
    if (settled()) return;
    qualify();
    session.check('execute', op.model);
    recheck();
    authorizeRequestRead(session, request);
    const verdict = checkSummary(candidate, summaryReferences(original, 'main', span));
    if (!verdict.accepted) throw new ServiceError('compaction-rejected');
    if (!manualShortens(original, projected.messages, span, verdict.text)) throw new ServiceError('compaction-rejected');
    qualify();
    if (settled()) return;
    const adoptedOp = op.operationId;
    commitManual(session, { ...frozenOp, status: 'adopted', compactionRef: source, coveredRange: { from: span.from, to: span.to } },
      [{ id: compactionKey(source), value: { ...fact, adoptedOp } }]);
  } catch (error) {
    if (settled()) return;
    const reason = expired(op.deadlineAt) ? 'deadline' : error instanceof ServiceError ? error.code : 'internal-error';
    if (settled()) return;
    if (reason === 'storage-failed' || reason === 'corrupt-session') throw error;
    const status = reason === 'authorization-unavailable' || reason === 'implementation-incompatible' ? 'blocked' : 'failed';
    const current = getManual(session, op.operationId)!;
    if (current.status !== status || current.reason !== reason) commitManual(session, { ...op, status, reason });
  }
}
