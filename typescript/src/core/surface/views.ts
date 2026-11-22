/** Read-only projections of committed session, submission, turn and message facts. */
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import { isPrefix } from '../conversation/conversation.js';
import type { TurnRecord } from '../conversation/turn.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ContentBlock } from '../../llm/types.js';
import type { PublicDiagnostics } from '../model/attempt.js';
import { clone, isJsonObject } from '../../util/json.js';

/** Terminal projection of one input: cancelled, blocked and discarded stay distinct.

    A failed terminal also carries the diagnostic its record kept and, for a
    verdict on the model request, its retry classification. Both sit beside
    `code`; either is absent when the record has nothing to say. */
export type SubmissionResult =
  | { status: 'completed'; output: unknown }
  | { status: 'failed'; code: string; details?: PublicDiagnostics; retryable?: boolean }
  | { status: 'cancelled' }
  | { status: 'blocked'; code: string }
  | { status: 'discarded'; code: string };

/** The terminal fields each status requires beyond its identity. */
const REQUIRED_FIELDS: Readonly<Record<string, readonly string[]>> = {
  completed: ['output'],
  failed: ['code'],
  cancelled: [],
  blocked: ['code'],
  discarded: ['code'],
};

/** The codes one more send of the same request may answer differently. */
const RETRYABLE_FAILURES: ReadonlySet<string> = new Set(['transport', 'rate-limit', 'incomplete-stream']);

/** Every code this SDK reaches by judging the model request or its result.

    One send's protocol classification (llm/README), plus the two size
    verdicts this SDK reaches on the same request: `context-budget` before
    dispatch and `model-output-too-large` after it. Every other code that can
    end an input — a host deadline, an exhausted model/tool quota, an unknown
    recovery outcome, rejected tool arguments, authorization, storage, damaged
    records, a host exception — is not a verdict on the model request. */
const MODEL_FAILURES: ReadonlySet<string> = new Set([
  'transport', 'rate-limit', 'incomplete-stream', 'model-error', 'model-auth',
  'invalid-request', 'invalid-stream', 'invalid-usage', 'context-overflow',
  'context-budget', 'model-output-too-large', 'model-stream-too-large',
  'unsupported-finish-reason', 'protocol-closed',
]);

/** The retry classification of one model failure, or undefined for any other.

    This answers one question: may a host that retries on failure send the
    same request again? True means the failure looks transient (no usable
    answer, or a started stream that ended before its result); false means
    retrying reproduces it. It is **not** a promise that the terminal can be
    resumed in place, that a remote side effect may be performed twice, or
    that this SDK already retried the request.

    This is the table's single owner, and it is read-only: `retryable` never
    enters a record, so a vocabulary change cannot leave old records and
    current classification disagreeing. */
export function modelRetryable(code: string): boolean | undefined {
  if (RETRYABLE_FAILURES.has(code)) return true;
  if (MODEL_FAILURES.has(code)) return false;
  return undefined;
}

/** The session-level operations a caller may ask for, by channel kind.

    Only the on/off facts that follow from the kind appear here, never from
    current state: a session that never forked still declares `rewind` (design-f9
    §六), and `loop` stays off because a round is scheduled rather than chosen. */
export type SessionCapabilities = { rewind: boolean; manualCompact: boolean; interruptInTurn: boolean };

/** The channel kinds that can fork at all: only these declare the four point kinds. */
export const REWIND_KINDS: readonly string[] = ['interactive', 'workflow'];

/** The implementation-binding triple of one bound session. */
export type ImplementationView = { boundHash: string; availableHash: string; compatible: boolean };

export type SessionView = {
  sessionId: string;
  channel: string;
  kind: string;
  status: string;
  createdAt: string;
  capabilities: SessionCapabilities;
  /** Present only for interactive/workflow summaries, from the committed current marker. */
  branch?: { branchId: string; head: string } | null;
  /** Present only for interactive/workflow summaries; derived from current-branch work. */
  active?: boolean;
  loop?: unknown;
  /** The implementation-binding triple; a session whose journal predates bindings carries no key. */
  implementation?: ImplementationView;
  /** Saved create metadata; a session created without one carries no key. */
  metadata?: unknown;
};

/** The schedule facts one loop session projects into its summary.

    Only the persisted schedule appears here: the round count, the next fixed
    point and whether the schedule is stopped or blocked. Round content never
    does, so reading the schedule is not reading a round's material. A stop
    saved before the first round omits the anchor, the interval and the next
    point: there is no schedule to project, only the stop. */
export type LoopSection = {
  status: string;
  active: string | null;
  rounds: number;
  anchorAt?: string;
  intervalMs?: number;
  nextAt?: string;
  stoppedAt?: string;
  blocked?: string;
};

/** One public conversation message; `index` is its physical identity.

    `turnId` is the turn whose processing produced the message, so every page
    entry says which turn it belongs to (session-service §messages). A tool
    receipt's public fields are exactly `{index, role, content, turnId,
    callRef, callId, name, isError}`: `callId` is the provider id of the
    assistant declaration in the same snapshot that committed this `callRef`,
    never the callRef itself and never a value invented at read time. The
    receipt carries neither `createdAt` nor `requestId`. The stored evidence
    value itself never appears here.

    An accepted assistant answer carries its ordered text/reasoning `blocks`,
    the same full body `Session.response()` returns (interactive-channel
    §reasoning-attempt), so history and the accepted response agree. The field
    is present only when the stored message has one: a message saved without
    blocks gains no invented block. An assistant message also passes through
    what it committed: an accepted answer's optional `responseRef` and a tool
    declaration batch's `toolCalls` keep their stored shape, so every language
    publishes the same public fields (session-service §messages). Each is
    copied, and each stays absent when the stored message has none. Private
    fields stay private. */
/** Fixed public text of one in-turn interrupt note. The journal stores the same sentence. */
export const INTERRUPT_NOTE = '本轮回答采样已被打断。';

export type MessageView = {
  index: number;
  role: 'user' | 'assistant' | 'tool' | 'system';
  /** Present only for the one physical interrupt slot. */
  kind?: 'interrupt';
  content: string;
  blocks?: ContentBlock[];
  responseRef?: string;
  /** User and assistant messages always carry it; a tool receipt never does. */
  createdAt?: string;
  requestId?: string;
  turnId?: string;
  toolCalls?: ToolCallEntry[];
  name?: string;
  callRef?: string;
  /** Provider pairing id of a tool receipt; absent on every other role. */
  callId?: string;
  isError?: boolean;
};

/** One bounded page; `cursor` is the physical index where the next page begins. */
export type MessagePage = { items: MessageView[]; cursor?: number };

/** Project one input record into the Submission.wait() result.

    `completed` carries the business output, `cancelled` a saved stop decision,
    `failed`/`blocked`/`discarded` their stable code. Blocked stays distinct from
    failed: unknown authorization is a checkpoint, not a failure. Discarded means
    the input was never included in a turn and therefore has no answer.

    A `failed` terminal also publishes the optional diagnostic the record kept
    and, for a model failure, its retry classification. Only `failed` carries
    them: `blocked` is a checkpoint, `discarded` a cascade the input never ran,
    and `cancelled` a decision.

    This is the single read of a replayed terminal record, so a record without
    its required fields (status, output, code) is a corrupt session and never a
    bare lookup error. */
export function submissionView(record: unknown): SubmissionResult {
  if (!isJsonObject(record)) throw new ServiceError('corrupt-session', 503);
  const required = REQUIRED_FIELDS[record.status as string];
  if (required === undefined) throw new ServiceError('corrupt-session', 503);
  for (const field of required) {
    if (!(field in record)) throw new ServiceError('corrupt-session', 503);
  }
  if (required.includes('code') && typeof record.code !== 'string') throw new ServiceError('corrupt-session', 503);
  if (record.status === 'completed') return { status: 'completed', output: record.output };
  if (record.status === 'cancelled') return { status: 'cancelled' };
  if (record.status === 'failed') {
    const view: SubmissionResult = { status: 'failed', code: record.code as string };
    failureFields(view, record.code as string, record.details);
    return view;
  }
  return { status: record.status as 'blocked' | 'discarded', code: record.code as string };
}

/** Copy one failed record's diagnostic and derive its retry class, if any. */
function failureFields(view: { details?: PublicDiagnostics; retryable?: boolean }, code: string, details: unknown): void {
  if (details !== undefined) view.details = clone(details as PublicDiagnostics);
  const retryable = modelRetryable(code);
  if (retryable !== undefined) view.retryable = retryable;
}

/** Project the minimal Session.view() summary.

    `capabilities` is present for every kind, so the declaration does not depend
    on how far a session has got. `loop` is the caller's schedule projection; it
    is attached only when the session has one, so other channel kinds keep their
    exact shape. `implementation` is the caller's binding projection (`boundHash`,
    `availableHash`, `compatible`); it is attached only for a bound session, so
    journals written before bindings existed keep their exact shape. */
export function sessionView(sessionId: string, channel: string, kind: string, status: string, createdAt: string, loop?: LoopSection | null, implementation?: ImplementationView | null): SessionView {
  const view: SessionView = {
    sessionId,
    channel,
    kind,
    status,
    createdAt,
    capabilities: {
      rewind: REWIND_KINDS.includes(kind),
      manualCompact: kind === 'interactive',
      interruptInTurn: kind === 'interactive',
    },
  };
  if (loop !== undefined && loop !== null) view.loop = loop;
  if (implementation !== undefined && implementation !== null) view.implementation = implementation;
  return view;
}

/** Project one settled turn; a running turn has no result yet.

    The turn owns an interactive input's terminal, so the same failure fields
    the input projection publishes come from this record: `details` is the
    diagnostic the cause was allowed to keep and `retryable` its derived
    classification. */
export function turnView(turn: TurnRecord): SubmissionResult | null {
  if (turn.status === 'running') return null;
  if (turn.status === 'completed') return { status: 'completed', output: turn.output };
  if (turn.status === 'cancelled') return { status: 'cancelled' };
  if (turn.status === 'failed') {
    const code = turn.code ?? 'internal-error';
    const view: SubmissionResult = { status: 'failed', code };
    failureFields(view, code, turn.details);
    return view;
  }
  return { status: 'blocked', code: turn.code ?? 'internal-error' };
}

const NO_PROVIDER_IDS: ReadonlyMap<string, string> = new Map();

/** Project one persisted message; the private initialization prefix has no public view.

    The accepted answer body is copied block by block in its stored order, so a
    reader can never mutate the persisted record through the projection and a
    later read still sees the same body. Only the assistant role has one. The
    committed `responseRef` and a tool declaration batch's `toolCalls` pass
    through with their stored shape, copied the same way.

    `providerIds` is the callRef → provider id map of assistant declarations
    already seen in the same snapshot. A tool receipt reads its `callId` from
    that map and from nowhere else: a missing declaration is damage, not a
    reason to publish `callRef` or any other stand-in. User and assistant
    messages ignore the map. */
export function messageView(message: ConversationMessage, providerIds: ReadonlyMap<string, string> = NO_PROVIDER_IDS): MessageView | null {
  if (message.kind === 'interrupt') return interruptView(message);
  if (isPrefix(message) || message.role === 'system') return null;
  if (message.role === 'tool') return toolReceiptView(message, providerIds);
  const view: MessageView = {
    index: message.index,
    role: message.role,
    content: message.content,
    createdAt: message.createdAt,
  };
  if (message.requestId !== undefined) view.requestId = message.requestId;
  if (message.turnId !== undefined) view.turnId = message.turnId;
  if (message.role === 'assistant' && message.blocks !== undefined) {
    view.blocks = message.blocks.map(block => ({ type: block.type, text: block.text }));
  }
  if (message.role === 'assistant' && message.responseRef !== undefined) view.responseRef = message.responseRef;
  if (message.role === 'assistant' && message.toolCalls !== undefined) view.toolCalls = message.toolCalls.map(call => ({ ...call }));
  return view;
}

/** One interrupt slot, projected once from its physical index. The body is the fixed sentence, not a model instruction. */
function interruptView(message: ConversationMessage): MessageView {
  if (message.role !== 'system' || message.content !== INTERRUPT_NOTE || message.requestId === undefined || message.turnId === undefined) {
    throw new ServiceError('corrupt-session', 503);
  }
  return {
    index: message.index,
    role: 'system',
    kind: 'interrupt',
    content: INTERRUPT_NOTE,
    requestId: message.requestId,
    turnId: message.turnId,
  };
}

/** One tool receipt: the eight public fields, with callId taken from the snapshot map. */
function toolReceiptView(message: ConversationMessage, providerIds: ReadonlyMap<string, string>): MessageView {
  const callRef = message.callRef ?? '';
  const callId = providerIds.get(callRef);
  if (callId === undefined) throw new ServiceError('corrupt-session', 503);
  return {
    index: message.index,
    role: 'tool',
    content: message.content,
    turnId: message.turnId ?? '',
    callRef,
    callId,
    name: message.name ?? '',
    isError: message.isError ?? false,
  };
}

/** Project a snapshot in physical order.

    Each assistant declaration is recorded before the messages that follow it,
    so a receipt's callId is the provider id committed for that callRef earlier
    in this same list. A later declaration of the same callRef cannot rewrite
    an earlier receipt. Null entries stay aligned with the input: the private
    prefix has no public view. */
export function messageViews(messages: readonly ConversationMessage[]): (MessageView | null)[] {
  const providerIds = new Map<string, string>();
  return messages.map(message => {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) providerIds.set(call.callRef, call.id);
    }
    return messageView(message, providerIds);
  });
}

/** Project the bounded page of public messages that starts at the physical index `cursor`. */
export function messagePage(messages: readonly ConversationMessage[], limit: number, cursor: number): MessagePage {
  const visible: MessageView[] = [];
  for (const view of messageViews(messages)) {
    if (view !== null && view.index >= cursor) visible.push(view);
  }
  const items = visible.slice(0, limit);
  if (visible.length <= limit) return { items };
  return { items, cursor: items[items.length - 1].index + 1 };
}
