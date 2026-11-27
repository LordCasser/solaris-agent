/** Interactive turns: fixed history preparation, blocking compaction, attempts and tools. */
import type { Provider, ProviderModel } from '../../../definitions/provider.js';
import type { InteractiveChannel } from '../../../definitions/interactiveChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelResult, ModelTool, ProviderProtocol } from '../../../llm/types.js';
import { buildInteractiveMessages, guardPrefix } from '../../context/messages.js';
import { isJsonObject } from '../../../util/json.js';
import { epochMs, expired, now } from '../../../util/time.js';
import type { Change } from '../../../storage/journal.js';
import { compactBeforeDispatch, continuationState, followCompaction } from '../compaction.js';
import type { ContextHistory, FrozenAnswer } from '../compaction.js';
import { CONVERSATION_KEY } from '../../conversation/conversation.js';
import { countTurnCalls } from '../../tool/records.js';
import { adoptedAnswerTools, declaresSystemRecall, recallSchema } from '../../recall/recall.js';
import { deferredDispatchFace, runToolBatch } from '../../tool/batch.js';
import { applyDeferredAdmission, directorySources, pinAdmission, presentDeferred } from '../../tool/discovery.js';
import { RECALL_TOOL } from '../../tool/registry.js';
import { attachSchedulingHistory, fitScheduleProjection } from '../../model/scheduleProjection.js';
import { isAdoptableSchedulingReply } from '../../tool/schedulingTurn.js';
import type { BatchOutcome, ToolAttribution, ToolChain } from '../../tool/batch.js';
import type { ToolDefinition } from '../../../definitions/tool.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { attachSubmitterInput, confirmedSubmitter } from './submitter.js';
import { applySelection, attachSources, frozenBinding } from '../../model/selection.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../../model/skillText.js';
import { discloseAnswerSkills } from '../../model/skillCatalog.js';
import type { SkillCatalogView } from '../../model/skillCatalog.js';
import type { SelectionSource } from '../../model/selection.js';
import type { AttemptRecord } from '../../model/attempt.js';
import { publicDiagnostics } from '../../model/attempt.js';
import type { ObservationPort } from '../../model/observation.js';
import type { BackgroundNote, FrozenRequest } from '../../model/request.js';
import type { TurnOutcome } from '../../conversation/turn.js';
import { dispatchAttempt } from '../dispatch.js';
import type { DispatchResult } from '../dispatch.js';

/** The commit boundary one turn needs from its session. */
export type TurnContext = ObservationPort & {
  readonly channel: InteractiveChannel;
  readonly model: ProviderModel;
  readonly provider: Provider;
  readonly protocol: ProviderProtocol;
  /** Copy one frozen request for the provider, appending snapshot skill text. */
  outbound?(request: FrozenRequest): FrozenRequest;
  /** Current read of every source one frozen request is about to send. */
  authorizeSources(request: FrozenRequest): void;
  /** Current read of one bare source set. Skill disclosure uses this, not a tool name. */
  readSources(sources: readonly string[]): boolean | null;
  /** Discoverable catalog frozen with the session. Empty means this session has no discovery. */
  readonly skillCatalog: SkillCatalogView;
  /** Capture and authorize original history and model projection once per round. */
  readContext(): ContextHistory;
  backgroundNotes?(history: ContextHistory): readonly BackgroundNote[];
  settled(): boolean;
  appendContext(changes: readonly Change[]): boolean;
  recordSummaryAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  readonly tools: readonly ModelTool[];
  readonly toolChain: ToolChain | null;
  /** The published registry. A refresh replaces it; admission re-reads it. */
  registry?(): ReadonlyMap<string, ToolDefinition>;
  /** A face for a conversation this turn started without tools. Absent keeps the no-tool chain. */
  toolChainFor?(definitions: ReadonlyMap<string, ToolDefinition>): ToolChain | null;
  /** The admitted input this turn drives; it owns every sampling of the turn. */
  readonly requestId: string;
  /** That same input's fixed selection and the host facts it resolves against. */
  readonly selection: SelectionSource;
  readonly turnId: string;
  readonly deadlineAt: string | undefined;
  /** Main boundary hook: resume admitted waits and claim material before freezing. */
  beforeRound?: () => void | Promise<void>;
  /** False defers one plain or end completion candidate to the original loop. */
  readyToFinish?: () => Promise<boolean>;
  executeDecision(model: string): boolean | null;
  resolveSecret(provider: Provider): string;
  recordAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  /** The owner qualifies the transported attempt of this ordinary answer. */
  onTransportConfirmed?(requestRef: string, attempt: number): void;
  restoreCandidates?(attempt: Record<string, unknown>): DispatchResult['toolCalls'];
  qualifyContinuation?(request: FrozenRequest): void;
  stopUnknown(): void;
  interrupted?(requestRef: string, number: number): boolean;
  settleInterrupted?(requestRef: string): boolean | Promise<boolean>;
  /** False means the shared quota refused this logical request and the turn stopped. */
  persistRequest(ref: string, record: FrozenRequest): boolean | void;
  /** Interactive session that owns this turn. Tool identity uses it only with a submitter. */
  readonly sessionId?: string;
  /** Re-read the history snapshot this request froze. Absent calls never carry a submitter. */
  historyRecords?(source: NonNullable<FrozenRequest['historySource']>): ReadonlyMap<string, unknown>;
  /** False means the final synchronous commit claimed material and deferred success. */
  settle(outcome: TurnOutcome): boolean | void;
};

/** Enforce the completion contract and read the turn's answer text. */
function validatedOutput(result: ModelResult): string {
  if (result.stop === 'length') throw new ServiceError('truncated-output');
  if (result.stop !== 'stop' || (result.toolCalls?.length ?? 0) > 0) throw new ServiceError('unexpected-tool-call');
  return result.text;
}

/** What one frozen round hands its dispatch: the payload, its history recheck, the one overflow chance.

    A round continuing an adopted replacement also carries what that request
    already fixed: the ordinal its resend uses and, when the crash had already
    saved the whole answer, the result to hand on instead of sending again. */
type Round = {
  readonly frozen: FrozenAnswer;
  recheck(): void;
  recoverOverflow(): FrozenAnswer | null | Promise<FrozenAnswer | null>;
  readonly attemptNumber?: number;
  readonly saved?: DispatchResult;
};

/** Turn or call records from one History snapshot, keyed by their own id. */
function factTable(records: ReadonlyMap<string, unknown>, prefix: 'turn:' | 'call:', field: 'turnId' | 'callRef'): ReadonlyMap<string, unknown> {
  const found = new Map<string, unknown>();
  for (const [key, value] of records) {
    if (!key.startsWith(prefix) || !isJsonObject(value)) continue;
    const id = value[field];
    if (typeof id !== 'string' || id === '' || key !== `${prefix}${id}`) continue;
    found.set(id, value);
  }
  return found;
}

/** Freeze one fixed History projection, compacting before its bounded dispatch.

    Every round of a turn is the main answer of its admitted input, sampled in
    the main conversation under the turn this input started. The returned
    `recheck` re-authorizes the same frozen History once more right before the
    attempt exists (design-f12 D4). */
function freeze(context: TurnContext, signal: AbortSignal, tools: readonly ModelTool[]): Round | null | Promise<Round | null> {
  const history = context.readContext();
  if (context.settled() || signal.aborted) return null;
  const attribution = requestAttribution('interactive', 'answer', context.requestId, { key: CONVERSATION_KEY, turnId: context.turnId });
  // The turn copies its own input's selection: a later configure is the next
  // turn's, and this one keeps the model, budget, tools and prefix it fixed.
  const selected = applySelection(context.selection.host, {
    record: context.selection.record, selector: 'main', source: context.channel,
    binding: { provider: context.provider, entry: context.model },
    messages: buildInteractiveMessages(
      history.messages,
      factTable(history.records, 'turn:', 'turnId'),
      factTable(history.records, 'call:', 'callRef'),
    ), prefix: guardPrefix,
    specs: adoptedAnswerTools(tools.length > 0 ? tools : undefined, history.compaction !== null), ordinary: context.channel.tools,
  });
  const presented = presentDeferred(selected.specs, context.channel.deferredTools);
  const notes = context.backgroundNotes?.(history);
  if (context.settled() || signal.aborted) return null;
  const frozen = buildRequest(selected.source, selected.binding, selected.messages, attribution, presented.specs);
  if (notes !== undefined && notes.length > 0) frozen.record.backgroundNotes = notes;
  if (presented.discoverable.length > 0) frozen.record.discoverableTools = presented.discoverable;
  const scheduling = context.toolChain?.scheduling;
  if (scheduling !== undefined) {
    frozen.record.scheduling = scheduling.freeze(history.records, frozen.record.messages);
    attachSchedulingHistory(frozen.record, history.records);
  }
  const baseMessages = frozen.record.messages.map(message => ({ ...message }));
  const outbound = (candidate: FrozenRequest) => context.outbound?.(candidate) ?? candidate;
  const registry = context.registry?.() ?? context.toolChain?.registry ?? new Map();
  applyDeferredAdmission(frozen.record, {
    records: history.records, history: history.original, registry,
    read: tool => {
      const chain = context.toolChain;
      if (chain === undefined || chain === null) return false;
      return chain.authorize({ action: 'read', tool: { name: tool.name, arguments: { name: tool.name } }, sources: directorySources(tool) });
    },
    estimate: (tools, note) => estimateProjectedTokens({
      ...frozen.record, tools, messages: note === undefined ? baseMessages : [...baseMessages, { role: 'system', content: note }],
    }, outbound),
    budget: requestInputAllowance(frozen.record),
  });
  pinAdmission(frozen.ref, frozen.record.admittedTools, registry);
  if (history.compaction !== null && context.channel.recall?.synthesis === true
    && declaresSystemRecall(frozen.record.tools, recallSchema(RECALL_TOOL))) {
    frozen.record.recallSynthesis = true;
  }
  attachSources(frozen.record, context.selection.record, history.original);
  discloseAnswerSkills(frozen.record, context.skillCatalog, {
    selection: context.selection.record,
    records: history.records,
    messages: history.original,
    turnId: context.turnId,
    requestId: context.requestId,
    read: id => context.readSources([`skill:${id}`]),
    estimate: (messages, tools) => estimateProjectedTokens(
      { ...frozen.record, messages: [...messages], tools: tools === undefined ? undefined : [...tools] },
      outbound,
    ),
    allowance: requestInputAllowance(frozen.record),
  });
  if (frozen.record.scheduling !== undefined) {
    const allowance = requestInputAllowance(frozen.record);
    frozen.record.scheduling = fitScheduleProjection(frozen.record.scheduling, candidate =>
      estimateProjectedTokens({ ...frozen.record, scheduling: candidate }, outbound) < allowance);
  }
  setOutboundTokenEstimate(frozen.record, estimateProjectedTokens(frozen.record, outbound));
  frozen.record.historySource = structuredClone(history.historySource);
  attachSubmitterInput(frozen.record, history.records, context.turnId, context.requestId);
  if (context.settled() || signal.aborted) return null;
  if (scheduling !== undefined) {
    context.authorizeSources(frozen.record);
    if (context.settled() || signal.aborted) return null;
    if (expired(context.deadlineAt)) throw new ServiceError('deadline');
    scheduling.failureSignal.throwIfAborted();
  }
  if (context.persistRequest(frozen.ref, frozen.record) === false) return null;
  const { provider, entry } = frozenBinding(context.selection.host, frozen.record, context.provider);
  const port = {
    model: entry, provider, protocol: context.protocol, signal, deadlineAt: context.deadlineAt,
    settled: () => context.settled(),
    check: (model: string) => checkExecute(context, model),
    secret: () => context.resolveSecret(provider),
    attemptObservation: (ref: string, number: number) => context.attemptObservation?.(ref, number),
    recordAttempt: (ref: string, attempt: AttemptRecord) => context.recordSummaryAttempt(ref, attempt),
    append: (changes: readonly Change[]) => context.appendContext(changes),
    ...(context.outbound === undefined ? {} : { outbound: (request: FrozenRequest) => context.outbound!(request) }),
    authorizeSources: (request: FrozenRequest) => context.authorizeSources(request),
    ...(context.channel.recall?.synthesis === true ? { recallSynthesis: true } : {}),
  };
  const prepared = compactBeforeDispatch(port, history, { requestRef: frozen.ref, record: frozen.record });
  const round = (answer: FrozenAnswer | null): Round | null => {
    if (answer === null) return null;
    const followed = followCompaction(port, history, answer);
    return { get frozen() { return followed.current(); }, recheck: followed.recheck, recoverOverflow: followed.recoverOverflow };
  };
  return prepared instanceof Promise ? prepared.then(round) : round(prepared);
}

/** One adopted replacement a compaction froze before the interruption.

    The replacement is this turn's next round on the same conversation and turn,
    so it is dispatched as frozen: no request is built and the one compaction
    chance is already spent, which makes an endpoint overflow `context-budget`
    instead of a second summary. A plain answer the crash had already saved is
    handed to the same completion gate rather than sampled twice, and an attempt
    that died with its process closes as `stop-unknown` under its own identity
    before the resend.

    Stop, close and the deadline stay ahead of the read: an input that already
    ended keeps its own settlement instead of capturing a new History version. */
function resumeRound(context: TurnContext, signal: AbortSignal, frozen: FrozenAnswer): Round | null {
  if (context.settled() || signal.aborted) return null;
  if (expired(context.deadlineAt)) {
    context.settle({ status: 'failed', code: 'deadline' });
    return null;
  }
  const history = context.readContext();
  if (context.settled() || signal.aborted) return null;
  const state = continuationState(history.records, frozen.requestRef, context.restoreCandidates);
  // The interrupted round had already judged this send: recovery keeps its
  // cause — and the diagnostic the attempt record kept — instead of calling
  // the model again.
  if (state.cause !== null) {
    context.settle({ status: 'failed', code: state.cause.code, ...(state.cause.details === undefined ? {} : { details: state.cause.details }) });
    return null;
  }
  if (state.saved !== null && context.toolChain?.scheduling !== undefined) {
    context.authorizeSources(frozen.record);
    if (context.settled() || signal.aborted) return null;
  }
  if (state.abandoned !== null && !context.recordAttempt(frozen.requestRef, state.abandoned)) return null;
  return {
    frozen, recheck: history.recheck, recoverOverflow: () => null, attemptNumber: state.number,
    ...(state.saved === null ? {} : { saved: state.saved }),
  };
}

/** Settle the completion of one received answer, or defer it once.

    A delegated conversation first consumes accepted messages and joins its
    children: when that gate returns false the answer text is dropped and
    the next model round — with the messages in history — judges again. */
async function accept(context: TurnContext, signal: AbortSignal, result: DispatchResult): Promise<boolean> {
  let output: string;
  try {
    output = validatedOutput(result);
  } catch (error) {
    const code = error instanceof ServiceError ? error.code : 'internal-error';
    context.settle({ status: 'failed', code });
    return true;
  }
  const scheduling = context.toolChain?.scheduling;
  if (scheduling !== undefined && !(await scheduling.readyToFinish(signal))) return false;
  if (context.readyToFinish !== undefined && !(await context.readyToFinish())) return false;
  return context.settle({ status: 'completed', output, answer: output,
    // runAttempt has validated and copied the complete ordered blocks.
    ...(result.responseRef === undefined ? {} : { response: { responseRef: result.responseRef, blocks: structuredClone(result.blocks!) } }),
  }) !== false;
}

function checkExecute(context: TurnContext, model: string): void {
  const decision = context.executeDecision(model);
  if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable');
}

/** Send the frozen request once; null means the turn already settled.

    Each round authorizes its own `execute` before the call — the refusal is
    this round's own failure, so a turn refused before its first call keeps the
    same failed/blocked terminal with no attempt record — and rechecks the
    frozen History's current read right after the last host callback, before
    the attempt exists (design-f12 D4). */
async function send(context: TurnContext, signal: AbortSignal, round: Round): Promise<DispatchResult | null> {
  const request = round.frozen.record;
  const { provider, entry } = frozenBinding(context.selection.host, request, context.provider);
  const scheduling = context.toolChain?.scheduling;
  let attemptNumber = round.attemptNumber ?? 1;
  return await dispatchAttempt({
    requestRef: round.frozen.requestRef,
    interrupted: context.interrupted,
    qualifyResult: context.qualifyContinuation,
    ...(scheduling === undefined ? {} : {
      onTransportConfirmed: context.onTransportConfirmed,
      schedulingSignal: scheduling.failureSignal,
      checkSchedulingWindow: () => scheduling.checkSendWindow(),
    }),
    ...(round.attemptNumber === undefined ? {} : { attemptNumber: round.attemptNumber }),
    attemptObservation: (ref, number) => context.attemptObservation?.(ref, number),
    request,
    protocol: context.protocol,
    provider,
    contextTokens: entry.contextTokens,
    get deadlineAt() { return context.deadlineAt; },
    signal,
    check: () => checkExecute(context, request.model),
    reauthorize: () => context.qualifyContinuation?.(round.frozen.record),
    secret: () => context.resolveSecret(provider),
    recheck: round.recheck,
    authorizeSources: (request: FrozenRequest) => context.authorizeSources(request),
    recoverOverflow: () => round.recoverOverflow(),
    ...(context.outbound === undefined ? {} : { outbound: (request: FrozenRequest) => context.outbound!(request) }),
    record: attempt => {
      if (attempt.status === 'pending') attemptNumber = attempt.number;
      return context.recordAttempt(round.frozen.requestRef, attempt);
    },
  }, {
    // Each round's dispatch re-checks execute (dispatchAttempt.check) and the
    // frozen-history material window, so a refusal before any call keeps its
    // own terminal.
    recordsUnsent: false,
    keepsCause: true,
    deadlineFirst: true,
    // An error outside the error contract escapes to the session's drive shell.
    settlesUnknown: false,
    fail: (code, details) => {
      if (context.interrupted?.(round.frozen.requestRef, attemptNumber)) return;
      if (code === 'authorization-unavailable') context.settle({ status: 'blocked', code });
      else {
        // The turn terminal keeps only what the narrow gate allows, exactly
        // like a non-interactive failed record.
        const diagnostics = publicDiagnostics(details);
        context.settle({ status: 'failed', code, ...(diagnostics === undefined ? {} : { details: diagnostics }) });
      }
    },
    cancel: () => context.stopUnknown(),
  });
}

/** The submitter the frozen answer may still claim, read from its own history snapshot.

    Absent history, session, or a request that is not this main answer skips
    the snapshot. A later queued input is not in that snapshot, so it cannot
    rebind the call. */
function toolAttribution(context: TurnContext, request: FrozenRequest): ToolAttribution | undefined {
  const inputId = request.submitterInputId;
  const source = request.historySource;
  if (inputId === undefined || source === undefined || context.historyRecords === undefined || context.sessionId === undefined) return undefined;
  if (request.origin !== 'interactive-turn' || request.purpose !== 'answer' || request.owner.conversationKey !== CONVERSATION_KEY) return undefined;
  if (request.owner.turnId !== context.turnId || request.owner.submissionId !== context.requestId) return undefined;
  const submitter = confirmedSubmitter(context.historyRecords(source), context.turnId, context.requestId, inputId);
  if (submitter === undefined) return undefined;
  return { submitter, sessionId: context.sessionId };
}

/** Run one received tool-call batch through the tool chain.

    `face` is the registration map captured at the start of the turn. A
    refresh that replaces the session's definitions must not re-parameterize
    a batch this turn already started. The submitter, when the frozen answer
    still has one, is bound from that answer rather than from the live journal. */
async function runTools(context: TurnContext, signal: AbortSignal, result: DispatchResult, face: ReadonlyMap<string, ToolDefinition> | undefined, answer: FrozenAnswer): Promise<BatchOutcome | null> {
  const chain = context.toolChain ?? (face === undefined ? null : context.toolChainFor?.(face) ?? null);
  const calls = result.toolCalls ?? [];
  if (chain === null) {
    // The send produced a protocol-valid result, so that attempt succeeded and
    // keeps its observation; refusing to dispatch is this turn's own decision.
    context.settle({ status: 'failed', code: 'unexpected-tool-call' });
    return null;
  }
  return await runToolBatch(chain, signal, calls, countTurnCalls(chain.records, chain.turnId), result, face, toolAttribution(context, answer.record), answer);
}



/** Drive one started turn of the main conversation to its persisted outcome.

    Each round authorizes `execute` at its own dispatch, so a refusal that
    never reached a call is the round's dispatch failure with no attempt
    record; there is no separate turn-level authorization ahead of the first
    round's History read (design-f12 D4 mirrors the shared round order).

    Direct tool schemas stay on the face captured before the first round. Each
    ordinary answer admits deferred schemas on its own frozen table. A later
    refresh cannot retarget a call this answer already froze.

    `resume` is the replacement a compaction adopted before the interruption:
    it is this same turn's next round, so it is dispatched as frozen and only
    the rounds after its result build requests. The turn identity, its deadline
    and its bound input are unchanged — the terminal this drive publishes is the
    outcome `wait()` was waiting for. */
export async function runTurn(context: TurnContext, signal: AbortSignal, resume?: FrozenAnswer, claimed = false): Promise<void> {
  const tools = context.tools;
  const face = context.toolChain?.definitions;
  const scheduling = context.toolChain?.scheduling;
  let frozen = resume;
  while (true) {
    if (scheduling !== undefined && (signal.aborted || context.settled())) return;
    const releaseAnswer = scheduling === undefined ? undefined : await scheduling.acquireAnswer(signal);
    let round: Round;
    let result: DispatchResult | null;
    try {
      if (scheduling !== undefined && (signal.aborted || context.settled())) return;
      // Claim after entering the sampling gate so a wait that held it can
      // contribute its result and any newly accepted input before freezing.
      if (!claimed) {
        const boundary = context.beforeRound?.();
        if (boundary instanceof Promise) await boundary;
      }
      claimed = false;
      const position = frozen;
      frozen = undefined;
      const prepared = position === undefined ? freeze(context, signal, tools) : resumeRound(context, signal, position);
      const next = prepared instanceof Promise ? await prepared : prepared;
      if (next === null) return;
      round = next;
      if (round.saved !== undefined) context.qualifyContinuation?.(round.frozen.record);
      const sendStartedAt = round.saved === undefined && scheduling !== undefined ? epochMs(now()) : undefined;
      result = round.saved ?? await send(context, signal, round);
      if (sendStartedAt !== undefined && result !== null) {
        scheduling?.recordModelLatency(Math.max(0, epochMs(now()) - sendStartedAt));
      }
    } finally {
      releaseAnswer?.();
    }
    if (result === null) {
      if (await context.settleInterrupted?.(round.frozen.requestRef) && !signal.aborted && !context.settled()) continue;
      return;
    }
    const answer = round.frozen;
    const hasTools = (result.toolCalls?.length ?? 0) > 0;
    if (scheduling !== undefined) {
      const pastDeadline = expired(context.deadlineAt);
      if (signal.aborted || context.settled()) return;
      if (pastDeadline) throw new ServiceError('deadline');
      // Only the adopted, protocol-valid reply advances delivery. A plain
      // candidate can still wait for work or yield to a newer boundary.
      if (result.responseRef !== answer.requestRef) throw new ServiceError('result-unknown');
      if (isAdoptableSchedulingReply(result)) scheduling.accepted(answer.requestRef, answer.record);
      else if (result.stop !== 'length') throw new ServiceError(hasTools ? 'invalid-tool-response' : 'unexpected-tool-call');
    }
    if (!hasTools || (scheduling !== undefined && result.stop !== 'tools')) {
      if (await accept(context, signal, result)) return;
      continue;
    }
    // A missing captured face is the no-tool contract: an empty map would build
    // a chain and turn a protocol-valid tool stop into a dispatched batch.
    const registry = context.registry?.() ?? context.toolChain?.registry ?? new Map();
    const dispatchFace = face === undefined
      ? (answer.record.skillDisclosure === undefined ? undefined : deferredDispatchFace(new Map(), registry, answer))
      : deferredDispatchFace(face, registry, answer);
    const outcome = await runTools(context, signal, result, dispatchFace, answer);
    if (outcome === null || outcome.done) return;
  }
}
