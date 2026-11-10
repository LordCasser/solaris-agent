/** Read-only projections of committed session, submission, turn and message facts. */
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import { isPrefix } from '../conversation/conversation.js';
import type { TurnRecord } from '../conversation/turn.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ContentBlock } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';

/** Terminal projection of one input: cancelled, blocked and discarded stay distinct. */
export type SubmissionResult =
  | { status: 'completed'; output: unknown }
  | { status: 'failed'; code: string }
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

/** The session-level operations a caller may ask for, by channel kind.

    Only the on/off facts that follow from the kind appear here, never from
    current state: a session that never forked still declares `rewind` (design-f9
    §六), and `loop` stays off because a round is scheduled rather than chosen. */
export type SessionCapabilities = { rewind: boolean };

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
    entry says which turn it belongs to (session-service §messages). Tool
    receipts surface their bounded content plus the tool name, callRef and
    error flag; the stored evidence value itself never appears here.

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
export type MessageView = {
  index: number;
  role: 'user' | 'assistant' | 'tool';
  content: string;
  blocks?: ContentBlock[];
  responseRef?: string;
  createdAt: string;
  requestId?: string;
  turnId?: string;
  toolCalls?: ToolCallEntry[];
  name?: string;
  callRef?: string;
  isError?: boolean;
};

/** One bounded page; `cursor` is the physical index where the next page begins. */
export type MessagePage = { items: MessageView[]; cursor?: number };

/** Project one input record into the Submission.wait() result.

    `completed` carries the business output, `cancelled` a saved stop decision,
    `failed`/`blocked`/`discarded` their stable code. Blocked stays distinct from
    failed: unknown authorization is a checkpoint, not a failure. Discarded means
    the input was never included in a turn and therefore has no answer.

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
  return { status: record.status as 'failed' | 'blocked' | 'discarded', code: record.code as string };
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
    capabilities: { rewind: REWIND_KINDS.includes(kind) },
  };
  if (loop !== undefined && loop !== null) view.loop = loop;
  if (implementation !== undefined && implementation !== null) view.implementation = implementation;
  return view;
}

/** Project one settled turn; a running turn has no result yet. */
export function turnView(turn: TurnRecord): SubmissionResult | null {
  if (turn.status === 'running') return null;
  if (turn.status === 'completed') return { status: 'completed', output: turn.output };
  if (turn.status === 'cancelled') return { status: 'cancelled' };
  return { status: turn.status, code: turn.code ?? 'internal-error' };
}

/** Project one persisted message; the private initialization prefix has no public view.

    The accepted answer body is copied block by block in its stored order, so a
    reader can never mutate the persisted record through the projection and a
    later read still sees the same body. Only the assistant role has one. The
    committed `responseRef` and a tool declaration batch's `toolCalls` pass
    through with their stored shape, copied the same way. */
export function messageView(message: ConversationMessage): MessageView | null {
  if (isPrefix(message) || message.role === 'system') return null;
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
  if (message.role === 'tool') {
    view.name = message.name ?? '';
    view.callRef = message.callRef ?? '';
    view.isError = message.isError ?? false;
  }
  return view;
}

/** Project the bounded page of public messages that starts at the physical index `cursor`. */
export function messagePage(messages: readonly ConversationMessage[], limit: number, cursor: number): MessagePage {
  const visible: MessageView[] = [];
  for (const message of messages) {
    const view = messageView(message);
    if (view !== null && view.index >= cursor) visible.push(view);
  }
  const items = visible.slice(0, limit);
  if (visible.length <= limit) return { items };
  return { items, cursor: items[items.length - 1].index + 1 };
}
