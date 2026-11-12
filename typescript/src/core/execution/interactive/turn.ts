/** Interactive turns: fixed history preparation, blocking compaction, attempts and tools. */
import type { Provider, ProviderModel } from '../../../definitions/provider.js';
import type { InteractiveChannel } from '../../../definitions/interactiveChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelResult, ModelTool, ProviderProtocol } from '../../../llm/types.js';
import { buildInteractiveMessages, guardPrefix } from '../../context/messages.js';
import { isJsonObject } from '../../../util/json.js';
import { expired } from '../../../util/time.js';
import type { Change } from '../../../storage/journal.js';
import { compactBeforeDispatch, continuationState, followCompaction } from '../compaction.js';
import type { ContextHistory, FrozenAnswer } from '../compaction.js';
import { CONVERSATION_KEY } from '../../conversation/conversation.js';
import { runToolBatch } from '../../tool/batch.js';
import { countTurnCalls } from '../../tool/records.js';
import type { BatchOutcome, ToolChain } from '../../tool/batch.js';
import type { ToolDefinition } from '../../../definitions/tool.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { applySelection, attachSources } from '../../model/selection.js';
import type { SelectionSource } from '../../model/selection.js';
import type { AttemptRecord } from '../../model/attempt.js';
import { publicDiagnostics } from '../../model/attempt.js';
import type { ObservationPort } from '../../model/observation.js';
import type { FrozenRequest } from '../../model/request.js';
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
  /** Capture and authorize original history and model projection once per round. */
  readContext(): ContextHistory;
  settled(): boolean;
  appendContext(changes: readonly Change[]): boolean;
  recordSummaryAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  readonly tools: readonly ModelTool[];
  readonly toolChain: ToolChain | null;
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
  executeDecision(): boolean | null;
  resolveSecret(): string;
  recordAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  stopUnknown(): void;
  /** False means the shared quota refused this logical request and the turn stopped. */
  persistRequest(ref: string, record: FrozenRequest): boolean | void;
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
    record: context.selection.record, selector: 'main', source: context.channel, entry: context.model,
    messages: buildInteractiveMessages(
      history.messages,
      factTable(history.records, 'turn:', 'turnId'),
      factTable(history.records, 'call:', 'callRef'),
    ), prefix: guardPrefix,
    specs: tools.length > 0 ? tools : undefined, ordinary: context.channel.tools,
  });
  const frozen = buildRequest(selected.source, selected.entry, selected.messages, attribution, selected.specs);
  attachSources(frozen.record, context.selection.record, history.original);
  frozen.record.historySource = structuredClone(history.historySource);
  if (context.settled() || signal.aborted) return null;
  if (context.persistRequest(frozen.ref, frozen.record) === false) return null;
  const port = {
    model: selected.entry, provider: context.provider, protocol: context.protocol, signal, deadlineAt: context.deadlineAt,
    settled: () => context.settled(),
    check: () => {
      const decision = context.executeDecision();
      if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable');
    },
    secret: () => context.resolveSecret(),
    attemptObservation: (ref: string, number: number) => context.attemptObservation?.(ref, number),
    recordAttempt: (ref: string, attempt: AttemptRecord) => context.recordSummaryAttempt(ref, attempt),
    append: (changes: readonly Change[]) => context.appendContext(changes),
    ...(context.outbound === undefined ? {} : { outbound: (request: FrozenRequest) => context.outbound!(request) }),
    authorizeSources: (request: FrozenRequest) => context.authorizeSources(request),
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
  const state = continuationState(history.records, frozen.requestRef);
  // The interrupted round had already judged this send: recovery keeps its
  // cause — and the diagnostic the attempt record kept — instead of calling
  // the model again.
  if (state.cause !== null) {
    context.settle({ status: 'failed', code: state.cause.code, ...(state.cause.details === undefined ? {} : { details: state.cause.details }) });
    return null;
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
async function accept(context: TurnContext, result: DispatchResult): Promise<boolean> {
  let output: string;
  try {
    output = validatedOutput(result);
  } catch (error) {
    const code = error instanceof ServiceError ? error.code : 'internal-error';
    context.settle({ status: 'failed', code });
    return true;
  }
  if (context.readyToFinish !== undefined && !(await context.readyToFinish())) return false;
  return context.settle({ status: 'completed', output, answer: output,
    // runAttempt has validated and copied the complete ordered blocks.
    ...(result.responseRef === undefined ? {} : { response: { responseRef: result.responseRef, blocks: structuredClone(result.blocks!) } }),
  }) !== false;
}

/** Send the frozen request once; null means the turn already settled.

    Each round authorizes its own `execute` before the call — the refusal is
    this round's own failure, so a turn refused before its first call keeps the
    same failed/blocked terminal with no attempt record — and rechecks the
    frozen History's current read right after the last host callback, before
    the attempt exists (design-f12 D4). */
async function send(context: TurnContext, signal: AbortSignal, round: Round): Promise<DispatchResult | null> {
  return await dispatchAttempt({
    requestRef: round.frozen.requestRef,
    ...(round.attemptNumber === undefined ? {} : { attemptNumber: round.attemptNumber }),
    attemptObservation: (ref, number) => context.attemptObservation?.(ref, number),
    request: round.frozen.record,
    protocol: context.protocol,
    provider: context.provider,
    deadlineAt: context.deadlineAt,
    signal,
    check: () => {
      const decision = context.executeDecision();
      if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable');
    },
    secret: () => context.resolveSecret(),
    recheck: round.recheck,
    authorizeSources: (request: FrozenRequest) => context.authorizeSources(request),
    recoverOverflow: () => round.recoverOverflow(),
    ...(context.outbound === undefined ? {} : { outbound: (request: FrozenRequest) => context.outbound!(request) }),
    record: attempt => context.recordAttempt(round.frozen.requestRef, attempt),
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

/** Run one received tool-call batch through the tool chain.

    `face` is the registration map captured at the start of the turn. A
    refresh that replaces the session's definitions must not re-parameterize
    a batch this turn already started. */
async function runTools(context: TurnContext, signal: AbortSignal, result: DispatchResult, face: ReadonlyMap<string, ToolDefinition> | undefined): Promise<BatchOutcome | null> {
  const chain = context.toolChain;
  const calls = result.toolCalls ?? [];
  if (chain === null) {
    // The send produced a protocol-valid result, so that attempt succeeded and
    // keeps its observation; refusing to dispatch is this turn's own decision.
    context.settle({ status: 'failed', code: 'unexpected-tool-call' });
    return null;
  }
  return await runToolBatch(chain, signal, calls, countTurnCalls(chain.records, chain.turnId), result, face);
}

/** Drive one started turn of the main conversation to its persisted outcome.

    Each round authorizes `execute` at its own dispatch, so a refusal that
    never reached a call is the round's dispatch failure with no attempt
    record; there is no separate turn-level authorization ahead of the first
    round's History read (design-f12 D4 mirrors the shared round order).

    Tool schemas and the dispatch face are captured once before the first
    round. A later MCP refresh updates the session for the next turn and
    cannot re-parameterize this turn.

    `resume` is the replacement a compaction adopted before the interruption:
    it is this same turn's next round, so it is dispatched as frozen and only
    the rounds after its result build requests. The turn identity, its deadline
    and its bound input are unchanged — the terminal this drive publishes is the
    outcome `wait()` was waiting for. */
export async function runTurn(context: TurnContext, signal: AbortSignal, resume?: FrozenAnswer): Promise<void> {
  const tools = context.tools;
  const face = context.toolChain?.definitions;
  let frozen = resume;
  while (true) {
    const boundary = context.beforeRound?.();
    if (boundary instanceof Promise) await boundary;
    const position = frozen;
    frozen = undefined;
    const prepared = position === undefined ? freeze(context, signal, tools) : resumeRound(context, signal, position);
    const round = prepared instanceof Promise ? await prepared : prepared;
    if (round === null) return;
    const result = round.saved ?? await send(context, signal, round);
    if (result === null) return;
    if ((result.toolCalls?.length ?? 0) === 0) {
      if (await accept(context, result)) return;
      continue;
    }
    const outcome = await runTools(context, signal, result, face);
    if (outcome === null || outcome.done) return;
  }
}
