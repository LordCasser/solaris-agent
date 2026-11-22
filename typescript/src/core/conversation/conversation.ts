/** Interactive main conversation: physical message history and its private prefix. */
import type { ContentBlock } from '../../llm/types.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';
import { guardPrefix } from '../context/messages.js';

export const CONVERSATION_ID = 'main';

/** Journal id of the main conversation record; a request owner names it as its conversation. */
export const CONVERSATION_KEY = 'conversation';

/** Physical position of the private initialization prefix; public messages follow it. */
export const PREFIX_INDEX = 0;

/** Journal ids of the main conversation's physical messages: one physical history. */
const MAIN_MESSAGE = /^message:\d+$/;

const ROLES: readonly string[] = ['system', 'user', 'assistant', 'tool'];

/** One assistant-declared tool call; `id` is the provider's call identity. */
export type ToolCallEntry = { callRef: string; id: string; name: string; arguments: string };

/** Identity of an original material-producing call on a selected branch. */
export type MessageProducer = { callRef: string; conversationKey: string; conversationId: string; sources: readonly string[] };
export type ArtifactHandoff = {
  artifactRef: string; producerCallRef: string; conversationKey: string; conversationId: string;
  kind: 'evidence' | 'projection'; bytes: number; digest: string;
};
export type MessageMaterial = { producers?: readonly MessageProducer[]; handoff?: ArtifactHandoff };

/** One persisted message with a stable physical index. Messages created during a turn
    retain its turnId and opening requestId. The private prefix predates every turn. */
export type ConversationMessage = MessageMaterial & {
  /** Sending call identity of a consumed message with producer lineage. */
  inboxId?: string;
  kind?: 'interrupt';
  index: number;
  role: 'system' | 'user' | 'assistant' | 'tool';
  content: string;
  /** Internal adopted answer body; storage owns reference validation and physical encoding. */
  blocks?: ContentBlock[];
  responseRef?: string;
  createdAt: string;
  requestId?: string;
  turnId?: string;
  toolCalls?: ToolCallEntry[];
  callRef?: string;
  name?: string;
  isError?: boolean;
  /** Material sources one consumed internal message relayed; never wire input. */
  sources?: readonly string[];
};

export type ConversationRecord = { conversationId: string; kind: 'interactive'; createdAt: string };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Build the private initialization prefix: guard fence plus declared instructions. */
function prefixMessage(instructions: string, createdAt: string): ConversationMessage {
  return { index: PREFIX_INDEX, role: 'system', content: guardPrefix(instructions), createdAt };
}

/** Build the initialization batch: the main conversation and its physical prefix message. */
export function conversationInit(instructions: string, createdAt: string): Change[] {
  const record: ConversationRecord = { conversationId: CONVERSATION_ID, kind: 'interactive', createdAt };
  return [
    { id: CONVERSATION_KEY, value: record },
    messageChange(prefixMessage(instructions, createdAt)),
  ];
}

/** Build the persisted change for one appended message.

    `scope` is the owning conversation id of a non-main conversation (an
    investigation); the main conversation keeps the plain physical id. */
export function messageChange(message: ConversationMessage, scope?: string): Change {
  const id = scope === undefined ? `message:${message.index}` : `message:${scope}:${message.index}`;
  return { id, value: message };
}

/** Report whether one message is the private initialization prefix. */
export function isPrefix(message: ConversationMessage): boolean {
  return message.index === PREFIX_INDEX;
}

/** Validate the tool-call entries of one assistant message. */
function parseToolCalls(value: unknown): ToolCallEntry[] {
  if (!Array.isArray(value)) throw corrupt();
  return value.map(call => {
    if (!isJsonObject(call)) throw corrupt();
    if (typeof call.callRef !== 'string' || typeof call.id !== 'string') throw corrupt();
    if (typeof call.name !== 'string' || typeof call.arguments !== 'string') throw corrupt();
    return call as ToolCallEntry;
  });
}

/** Validate one relayed source list: non-empty unique strings, in saved order. */
function validateSources(value: unknown): void {
  if (!Array.isArray(value)) throw corrupt();
  const sources: string[] = [];
  for (const item of value) {
    if (typeof item !== 'string' || item === '') throw corrupt();
    if (sources.includes(item)) throw corrupt();
    sources.push(item);
  }
}

/** Parse one persisted message; the record id is checked by the caller. */
export function parseMessage(value: unknown): ConversationMessage {
  if (!isJsonObject(value)) throw corrupt();
  const index = value.index;
  if (!Number.isSafeInteger(index) || (index as number) < 0) throw corrupt();
  if (typeof value.role !== 'string' || !ROLES.includes(value.role)) throw corrupt();
  if (typeof value.content !== 'string' || typeof value.createdAt !== 'string') throw corrupt();
  if (value.requestId !== undefined && typeof value.requestId !== 'string') throw corrupt();
  if (value.turnId !== undefined && typeof value.turnId !== 'string') throw corrupt();
  if (value.toolCalls !== undefined) parseToolCalls(value.toolCalls);
  if (value.callRef !== undefined && typeof value.callRef !== 'string') throw corrupt();
  if (value.name !== undefined && typeof value.name !== 'string') throw corrupt();
  if (value.isError !== undefined && typeof value.isError !== 'boolean') throw corrupt();
  if (value.sources !== undefined) validateSources(value.sources);
  return value as ConversationMessage;
}

/** Rebuild the physical history from replayed records; positions must stay contiguous. */
export function loadMessages(records: ReadonlyMap<string, unknown>): ConversationMessage[] {
  const messages: ConversationMessage[] = [];
  for (const [key, value] of records) {
    if (!MAIN_MESSAGE.test(key)) continue;
    const message = parseMessage(value);
    if (key !== `message:${message.index}`) throw corrupt();
    messages.push(message);
  }
  messages.sort((left, right) => left.index - right.index);
  for (const [position, message] of messages.entries()) {
    if (message.index !== position) throw corrupt();
  }
  checkPairing(messages, admittedCalls(records));
  return messages;
}

/** The call refs whose persisted records are still running waits. */
export function admittedCalls(records: ReadonlyMap<string, unknown>): Set<string> {
  const admitted = new Set<string>();
  for (const [key, value] of records) {
    if (!key.startsWith('call:')) continue;
    if (isJsonObject(value) && value.status === 'running') admitted.add(key.slice('call:'.length));
  }
  return admitted;
}

/** Every assistant tool call must carry exactly one later receipt.

    A trailing unpaired position still must have a running record:
    an admitted coordination wait keeps its record until the wait returns,
    and a replay-unsafe dispatch that died behind its running mark closes
    through recovery as `result-unknown` (the observable triple of
    05-conversations §5.5); any other unpaired call is damage on replay. */
export function checkPairing(messages: readonly ConversationMessage[], admitted: ReadonlySet<string> = new Set()): void {
  const open = new Set<string>();
  for (const message of messages) {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) open.add(call.callRef);
    } else if (message.role === 'tool') {
      if (message.callRef === undefined || !open.delete(message.callRef)) throw corrupt();
    }
  }
  if (open.size > 0 && [...open].some(ref => !admitted.has(ref))) throw corrupt();
}
