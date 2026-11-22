/** One frozen model round of an investigation: history, attempt, tool batch.

    The round is the shared tool-loop shape of a program-created investigation:
    it freezes the investigation's own history with its locked tool schemas,
    registers the attempt before dispatch, and either keeps a plain text stop
    with the runtime completion feedback or runs the received tool batch.
    Failures map to the workflow's own terminal policy, so an investigation
    never decides the admitted input's status by itself. */
import type { Change } from '../../../storage/journal.js';
import type { DispatchResult } from '../dispatch.js';
import { expired } from '../../../util/time.js';
import { isJsonObject } from '../../../util/json.js';
import { buildInteractiveMessages } from '../../context/messages.js';
import type { AttemptRecord } from '../../model/attempt.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { applySelection, attachSources, frozenBinding, selectorOf } from '../../model/selection.js';
import type { FrozenRequest } from '../../model/request.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../../model/skillText.js';
import { discloseAnswerSkills } from '../../model/skillCatalog.js';
import { adoptedAnswerTools, declaresSystemRecall, recallSchema } from '../../recall/recall.js';
import { deferredDispatchFace, runToolBatch } from '../../tool/batch.js';
import { applyDeferredAdmission, directorySources, pinAdmission, presentDeferred } from '../../tool/discovery.js';
import type { ToolChain } from '../../tool/batch.js';
import { END_FEEDBACK } from '../../tool/end.js';
import { RECALL_TOOL } from '../../tool/registry.js';
import { cancelledAttempt, dispatchAttempt } from '../dispatch.js';
import type { Investigation } from './investigation.js';
import { appendChange } from './investigation.js';
import { compactBeforeDispatch, continuationState, followCompaction } from '../compaction.js';
import type { FrozenAnswer } from '../compaction.js';
import { takeModelCall } from '../treeQuota.js';
import type { ConversationSpend } from '../treeQuota.js';
import type { WorkflowPort } from './port.js';

/** What one frozen round hands its dispatch: the payload, its history recheck, the one overflow chance. */
type Round = {
  readonly frozen: FrozenAnswer;
  recheck(): void;
  recoverOverflow(): FrozenAnswer | null | Promise<FrozenAnswer | null>;
  readonly attemptNumber?: number;
};

/** Freeze one authorized fixed History projection and compact before dispatch.

    Every round of an investigation is its main answer, sampled in the
    investigation's own conversation and turn but owned by the admitted input
    that started it. The returned `recheck` re-authorizes the same frozen
    History once more right before the attempt exists (design-f12 D4). */
function freeze(port: WorkflowPort, carrier: Investigation): Round | null | Promise<Round | null> {
  const history = port.readContext(carrier.conversation.key);
  if (port.settled() || port.signal.aborted) return null;
  const config = carrier.binding.configuration;
  const attribution = requestAttribution(port.channel.kind, 'answer', port.requestId, carrier.conversation);
  // The investigation's own selector fixes its tools and model; its prefix
  // already carries the completion contract, so no preset replaces it.
  const selection = port.selection();
  const selected = applySelection(selection.host, {
    record: selection.record, selector: selectorOf(carrier.conversation.key, carrier.conversation),
    source: config, binding: { provider: carrier.binding.provider, entry: carrier.binding.model },
    messages: buildInteractiveMessages(history.messages),
    specs: adoptedAnswerTools(carrier.modelTools, history.compaction !== null), ordinary: carrier.binding.tools.map(definition => definition.name),
  });
  const presented = presentDeferred(selected.specs, config.deferredTools);
  const frozen = buildRequest(selected.source, selected.binding, selected.messages, attribution, presented.specs);
  if (presented.discoverable.length > 0) frozen.record.discoverableTools = presented.discoverable;
  const baseMessages = frozen.record.messages.map(message => ({ ...message }));
  applyDeferredAdmission(frozen.record, {
    records: history.records, history: history.original, registry: port.tools,
    read: tool => port.toolDecision('read', { name: tool.name, arguments: { name: tool.name } }, directorySources(tool)),
    estimate: (tools, note) => estimateProjectedTokens({
      ...frozen.record, tools, messages: note === undefined ? baseMessages : [...baseMessages, { role: 'system', content: note }],
    }, candidate => port.outbound(candidate)),
    budget: requestInputAllowance(frozen.record),
  });
  pinAdmission(frozen.ref, frozen.record.admittedTools, port.tools);
  if (history.compaction !== null && port.channel.recall?.synthesis === true
    && declaresSystemRecall(frozen.record.tools, recallSchema(RECALL_TOOL))) {
    frozen.record.recallSynthesis = true;
  }
  attachSources(frozen.record, selection.record, history.original);
  discloseAnswerSkills(frozen.record, port.skillCatalog(), {
    selection: selection.record,
    records: history.records,
    messages: history.original,
    turnId: carrier.conversation.turnId,
    requestId: port.requestId,
    read: id => port.sourceDecision([`skill:${id}`]),
    estimate: (messages, tools) => estimateProjectedTokens(
      { ...frozen.record, messages: [...messages], tools: tools === undefined ? undefined : [...tools] },
      candidate => port.outbound(candidate),
    ),
    allowance: requestInputAllowance(frozen.record),
  });
  setOutboundTokenEstimate(frozen.record, estimateProjectedTokens(frozen.record, candidate => port.outbound(candidate)));
  frozen.record.historySource = structuredClone(history.historySource);
  if (port.settled() || port.signal.aborted) return null;
  // The shared tree quota and this freeze are one synchronous commit. A
  // summary that cannot fit fails later, inside the compaction append.
  if (port.persistRequest(frozen.ref, frozen.record) === false) return null;
  const { provider, entry } = frozenBinding(selection.host, frozen.record, carrier.binding.provider);
  const compaction = {
    model: entry, provider, protocol: port.protocol, signal: port.signal, deadlineAt: port.deadline(),
    settled: () => port.settled(), check: (model: string) => port.check('execute', model), secret: () => port.secretFor(provider),
    attemptObservation: (ref: string, number: number) => port.attemptObservation?.(ref, number),
    recordAttempt: (ref: string, attempt: AttemptRecord) => port.recordSummaryAttempt(ref, attempt),
    append: (changes: readonly Change[]) => port.appendContext(changes),
    outbound: (request: FrozenRequest) => port.outbound(request),
    authorizeSources: (request: FrozenRequest) => port.authorizeSources(request),
    charge: () => takeModelCall(spend(port, carrier)),
    ...(port.channel.recall?.synthesis === true ? { recallSynthesis: true } : {}),
  };
  const prepared = compactBeforeDispatch(compaction, history, { requestRef: frozen.ref, record: frozen.record });
  const round = (answer: FrozenAnswer | null): Round | null => {
    if (answer === null) return null;
    const followed = followCompaction(compaction, history, answer);
    return { get frozen() { return followed.current(); }, recheck: followed.recheck, recoverOverflow: followed.recoverOverflow };
  };
  return prepared instanceof Promise ? prepared.then(round) : round(prepared);
}

/** Send one frozen request once; null means this investigation round is over.

    The round checks its own `execute` authority before the call, so a refusal is
    one dispatch fact among the others; its deadline is checked once for the whole
    round instead, and the frozen History's current read right is rechecked after
    the last host callback, before the attempt exists (design-f12 D4). A cancelled
    attempt closes as stop-unknown. */
async function send(port: WorkflowPort, carrier: Investigation, round: Round): Promise<DispatchResult | null> {
  const request = round.frozen.record;
  const { provider, entry } = frozenBinding(port.selection().host, request, carrier.binding.provider);
  return await dispatchAttempt({
    requestRef: round.frozen.requestRef,
    ...(round.attemptNumber === undefined ? {} : { attemptNumber: round.attemptNumber }),
    attemptObservation: (ref: string, number: number) => port.attemptObservation?.(ref, number),
    request,
    protocol: port.protocol,
    provider,
    contextTokens: entry.contextTokens,
    deadlineAt: port.deadline(),
    signal: port.signal,
    secret: () => port.secretFor(provider),
    recheck: round.recheck,
    authorizeSources: (request: FrozenRequest) => port.authorizeSources(request),
    recoverOverflow: () => round.recoverOverflow(),
    outbound: request => port.outbound(request),
    record: attempt => port.recordAttempt(round.frozen.requestRef, attempt),
    check: () => port.check('execute', request.model),
    charge: () => takeModelCall(spend(port, carrier)),
  }, {
    recordsUnsent: true,
    keepsCause: true,
    deadlineFirst: false,
    settlesUnknown: true,
    fail: (code, details) => {
      if (code === 'authorization-unavailable') port.block(code);
      else port.fail(code, details);
    },
    cancel: (startedAt, error) => port.recordAttempt(round.frozen.requestRef, cancelledAttempt(startedAt, error)),
  });
}

/** Keep one actual model result and append the runtime completion feedback. */
function rememberPlainText(port: WorkflowPort, carrier: Investigation, result: DispatchResult): void {
  const base = carrier.messages.length;
  const conversation = carrier.conversation;
  const message = {
    role: 'assistant' as const,
    content: result.text,
    ...(result.responseRef === undefined ? {} : { blocks: structuredClone(result.blocks), responseRef: result.responseRef }),
  };
  port.append([
    appendChange(conversation, base, message, port.requestId, conversation.turnId),
    appendChange(conversation, base + 1, { role: 'user', content: END_FEEDBACK }, port.requestId, conversation.turnId),
  ]);
}

/** Original answer and summary requests of this input/key, across rebuilt turns.

    Their turns are the turns whose tool calls this conversation already
    committed; the model ceiling those same requests spend is read by the
    shared [treeQuota](../treeQuota.ts) charge. */
function answerRequests(port: WorkflowPort, carrier: Investigation): Map<string, string> {
  const requests = new Map<string, string>();
  const origin = port.channel.kind === 'loop' ? 'loop-round' : 'investigation';
  for (const [id, value] of port.records) {
    if (!id.startsWith('request:') || !isJsonObject(value) || value.origin !== origin || (value.purpose !== 'answer' && value.purpose !== 'summary')) continue;
    const owner = value.owner;
    if (!isJsonObject(owner) || owner.submissionId !== port.requestId || owner.conversationKey !== carrier.conversation.key || typeof owner.turnId !== 'string') continue;
    requests.set(id.slice('request:'.length), owner.turnId);
  }
  return requests;
}

/** The conversation ceiling this investigation's own rounds, summaries and asks spend. */
function spend(port: WorkflowPort, carrier: Investigation): ConversationSpend {
  return {
    records: port.records,
    ceiling: port.channel.limits.maxModelCalls,
    requestId: port.requestId,
    conversationKey: carrier.conversation.key,
  };
}

/** Charge calls on every original answer turn and the current turn of this key. */
function committedCalls(port: WorkflowPort, carrier: Investigation): number {
  const turns = new Set(answerRequests(port, carrier).values());
  turns.add(carrier.conversation.turnId);
  let used = 0;
  for (const [id, value] of port.records) {
    if (!id.startsWith('call:') || !isJsonObject(value)) continue;
    if (turns.has(value.turnId as string) && value.requestId === port.requestId) used += 1;
  }
  return used;
}

/** Run one frozen round; true keeps the investigation loop going.

    A round whose own deadline passed closes the input with `deadline` before
    any request is frozen: the admitted input's deadline bounds the whole
    input, so no model call may start past it. */
export async function runRound(port: WorkflowPort, carrier: Investigation, chain: ToolChain): Promise<boolean> {
  if (expired(port.deadline())) {
    port.fail('deadline');
    return false;
  }
  takeModelCall(spend(port, carrier));
  const prepared = freeze(port, carrier);
  const round = prepared instanceof Promise ? await prepared : prepared;
  if (round === null) return false;
  const result = await send(port, carrier, round);
  if (result === null) return false;
  return await keep(port, carrier, chain, result, round.frozen);
}

/** Dispatch a replacement a compaction adopted before the interruption.

    The replacement belongs to this investigation's own conversation and turn,
    so it is this round on the same carrier: no request is frozen, the locked
    tool face and history stay committed, and `replaces` keeps it the same
    logical answer. `compactionAttempted` spends the one chance, so an endpoint
    overflow is `context-budget` instead of a second summary.

    A plain answer the crash already saved is handed on rather than sampled
    twice; the attempt the crash left pending closes as `stop-unknown` under its
    own identity before the resend; a send the interrupted round had already
    judged keeps that cause. */
export async function runFrozenRound(port: WorkflowPort, carrier: Investigation, chain: ToolChain, position: FrozenAnswer): Promise<boolean> {
  if (expired(port.deadline())) {
    port.fail('deadline');
    return false;
  }
  takeModelCall(spend(port, carrier));
  const history = port.readContext(carrier.conversation.key);
  if (port.settled() || port.signal.aborted) return false;
  const state = continuationState(history.records, position.requestRef);
  if (state.cause !== null) {
    // The cause and the diagnostic its attempt record kept are replayed from
    // the record; the failed send is not dispatched again.
    port.fail(state.cause.code, state.cause.details);
    return false;
  }
  if (state.abandoned !== null && !port.recordAttempt(position.requestRef, state.abandoned)) return false;
  if (state.saved !== null) return await keep(port, carrier, chain, state.saved, position);
  const result = await send(port, carrier, {
    frozen: position, recheck: history.recheck, recoverOverflow: () => null, attemptNumber: state.number,
  });
  if (result === null) return false;
  return await keep(port, carrier, chain, result, position);
}

/** Keep one received result: a plain stop with its feedback, or its tool batch. */
async function keep(port: WorkflowPort, carrier: Investigation, chain: ToolChain, result: DispatchResult, answer: FrozenAnswer): Promise<boolean> {
  if ((result.toolCalls?.length ?? 0) === 0) {
    rememberPlainText(port, carrier, result);
    return true;
  }
  const outcome = await runToolBatch(chain, port.signal, result.toolCalls ?? [], committedCalls(port, carrier), result, deferredDispatchFace(chain.definitions, port.tools, answer), undefined, answer);
  return !outcome.done;
}