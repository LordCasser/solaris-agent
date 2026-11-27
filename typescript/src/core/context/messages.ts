/** Generation model input assembly: packaged fence asset plus declared instructions. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ContentBlock, ModelMessage } from '../../llm/types.js';
import { clone, isJsonObject } from '../../util/json.js';

const FOUNDATION = join(import.meta.dirname, '..', 'prompts', 'foundation');

/** Return the no-tool L0 fence text read from the packaged prompt asset. */
export function loadFence(): string {
  return readFileSync(join(FOUNDATION, 'baseline.md'), 'utf8').trim();
}

/** Return the material-isolation L0 fence used by a persistent conversation. */
export function loadGuard(): string {
  return readFileSync(join(FOUNDATION, 'guard.md'), 'utf8').trim();
}

/** Assemble a one-shot request's prefix: baseline fence plus declared instructions. */
export function fencePrefix(instructions: string): string {
  const fence = loadFence();
  return instructions ? `${fence}\n\n${instructions}` : fence;
}

/** Assemble a persistent conversation's prefix: guard fence plus its instructions. */
export function guardPrefix(instructions: string): string {
  const guard = loadGuard();
  return instructions ? `${guard}\n\n${instructions}` : guard;
}

/** Assemble the frozen message list for one generation request. */
export function buildGenerationMessages(instructions: string, content: string): ModelMessage[] {
  return [
    { role: 'system', content: fencePrefix(instructions) },
    { role: 'user', content },
  ];
}

/** One stored conversation message as far as model input assembly is concerned. */
export type HistoryMessage = {
  role: 'system' | 'user' | 'assistant' | 'tool';
  content: string;
  /** Control slot. Model, summary and recall projections drop it; the physical index stays. */
  kind?: 'interrupt';
  /** Raw historical value; Session/codec own model-content validity. */
  blocks?: unknown;
  responseRef?: string;
  index?: number;
  turnId?: string;
  requestId?: string;
  createdAt?: string;
  toolCalls?: { callRef: string; id: string; name: string; arguments: string }[];
  callRef?: string;
  callId?: string;
  isError?: boolean;
};

/** Persisted turn or call facts keyed by their own id. Absent means no stop note. */
export type FactTable = ReadonlyMap<string, unknown>;

const STOP_NOTE = /^停止说明 turnId=(\S+) code=(.+) stopReceipts=(\d+)$/;

/** The stop note injected into one frozen payload. Not a stored history message. */
function stopNote(turnId: string, code: string, receipts: number): ModelMessage {
  return { role: 'system', content: `停止说明 turnId=${turnId} code=${code} stopReceipts=${receipts}` };
}

/** True for the projection-injected stop note, and not for any stored source message.

    Recognition rebuilds the note from the captured fields, so only the exact
    text this projection emits matches. Source binding uses this to ignore the
    injection instead of treating it as another original. */
export function isStopExplanation(message: { readonly role?: unknown; readonly content?: unknown }): boolean {
  if (message.role !== 'system' || typeof message.content !== 'string') return false;
  const matched = STOP_NOTE.exec(message.content);
  if (matched === null) return false;
  const receipts = Number(matched[3]);
  return Number.isSafeInteger(receipts) && message.content === stopNote(matched[1], matched[2], receipts).content;
}

/** A persisted in-turn interrupt note. It occupies a dense physical slot and is not model input. */
export function isInterruptNote(message: { readonly kind?: unknown }): boolean {
  return message.kind === 'interrupt';
}

/** Drop interrupt notes without renumbering survivors. Callers that pair by array index must use this same list. */
export function withoutInterruptNotes<T extends { readonly kind?: unknown }>(messages: readonly T[]): T[] {
  return messages.filter(message => !isInterruptNote(message));
}

type ToolReceipt = Extract<ModelMessage, { role: 'tool' }> & { isError?: true };

/** History-only receipt metadata, frozen before the provider projection. */
export type LogicalModelMessage = Exclude<ModelMessage, { role: 'tool' }> | ToolReceipt;

/** Preserve referenced assistants' source identity; receipts use provider ids. */
function historyMessage(message: HistoryMessage, providerIds: ReadonlyMap<string, string>): LogicalModelMessage {
  if (message.role === 'assistant') {
    // Session/codec own reference validity. Keep the whole original JSON message
    // for logical freezing; the adapter alone selects fields for endpoint wire.
    if (message.responseRef !== undefined) return clone(message) as ModelMessage;
    const projected: ModelMessage = { role: 'assistant', content: message.content };
    if (message.toolCalls !== undefined) {
      projected.toolCalls = message.toolCalls.map(entry => ({ id: entry.id, name: entry.name, arguments: entry.arguments }));
    }
    if ('blocks' in message) projected.blocks = clone(message.blocks) as ContentBlock[];
    return projected;
  }
  if (message.role === 'tool') {
    const callRef = message.callRef ?? '';
    return {
      role: 'tool', content: message.content, callId: providerIds.get(callRef) ?? callRef,
      ...(message.isError === true ? { isError: true } : {}),
    };
  }
  return { role: message.role, content: message.content };
}

/** The original provider receipt, without its private History flag. */
export function withoutToolReceiptError(message: LogicalModelMessage): ModelMessage {
  if (message.role !== 'tool' || message.isError !== true) return message;
  const { isError: _isError, ...receipt } = message;
  return receipt;
}

/** A confirmed error needs no added explanation when its structured receipt is intact. */
function hasStructuredToolError(content: string): boolean {
  if (!content.startsWith('{"error":')) return false;
  try {
    const body: unknown = JSON.parse(content);
    const error = isJsonObject(body) ? body.error : undefined;
    return isJsonObject(error) && typeof error.code === 'string' && typeof error.message === 'string' && isJsonObject(error.details);
  } catch {
    return false;
  }
}

/** Describe ambiguous errors on the provider prefix without moving any receipt. */
export function providerToolReceiptMessages(messages: LogicalModelMessage[]): ModelMessage[] {
  if (!messages.some(message => message.role === 'tool' && message.isError === true)) return messages;
  let batch = 0;
  let position = 0;
  const failures: [batch: number, receipt: number][] = [];
  const projected = messages.map(message => {
    if (message.role === 'assistant' && message.toolCalls?.length) {
      batch += 1;
      position = 0;
    }
    if (message.role !== 'tool') return message;
    position += 1;
    if (message.isError === true && !hasStructuredToolError(message.content)) failures.push([batch, position]);
    return withoutToolReceiptError(message);
  });
  if (failures.length === 0) return projected;
  const note = `SDK tool receipt errors (one-based [batch, receipt] pairs) ${JSON.stringify(failures)}. Count only assistant messages with tool calls as batches.`;
  const prefix = projected.findIndex(message => message.role === 'system');
  if (prefix === -1) projected.unshift({ role: 'system', content: note });
  else projected[prefix] = { role: 'system', content: `${projected[prefix].content}\n\n${note}` };
  return projected;
}

/**
 * Assemble the model input of one interactive turn.
 *
 * The conversation's physical history already begins with its private
 * initialization prefix (guard fence plus declared instructions), so the
 * linear projection is the whole history: the prefix is never rebuilt or
 * prepended a second time. Explicit assistant response references keep their
 * complete original JSON identity and blocks in independent logical messages.
 * Assistant tool-call messages and their paired receipts keep the provider's
 * own call identity so the wire pairing holds.
 *
 * When `turns` says the turn immediately before the latest one is cancelled
 * and every tool call of that turn already has a receipt, one system note is
 * inserted in that gap. The note is not stored and is not an assistant
 * answer: its text is only that turn id, the stop code, and how many paired
 * calls carry that code on their committed error with an isError receipt.
 * The receipt body is not read, so a JSON details receipt counts the same as
 * the plain sentence. Omitting `turns` keeps the projection unchanged.
 *
 * The note is a projection injected into the frozen payload, not a source
 * message. `isStopExplanation` marks that injection. Source binding drops it
 * from both the payload and the rebuilt wire before the one-to-one prefix
 * check; counting it would bind the next original.
 *
 * Interrupt notes are the opposite shape: they are stored physical slots.
 * They are removed here, before provider pairing and before the stop-note
 * splice, so a later one-to-one cursor that also drops them stays aligned.
 * The public page reads the slot from the journal; this list never reinserts it.
 */
export function buildInteractiveMessages(history: readonly HistoryMessage[], turns?: FactTable, calls?: FactTable): LogicalModelMessage[] {
  const visible = withoutInterruptNotes(history);
  const providerIds = new Map<string, string>();
  const messages: LogicalModelMessage[] = [];
  for (const message of visible) {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) providerIds.set(call.callRef, call.id);
    }
    messages.push(historyMessage(message, providerIds));
  }
  const note = adjacentStopNote(visible, turns, calls);
  if (note === undefined) return messages;
  const current = turnIds(visible).at(-1);
  const index = current === undefined ? -1 : visible.findIndex(message => message.turnId === current);
  if (index < 0) return messages;
  messages.splice(index, 0, note);
  return messages;
}

/** Turn ids in first-seen order, ignoring the unscoped prefix. */
function turnIds(history: readonly HistoryMessage[]): string[] {
  const found: string[] = [];
  for (const message of history) {
    const turnId = message.turnId;
    if (typeof turnId === 'string' && turnId !== '' && found.at(-1) !== turnId) found.push(turnId);
  }
  return found;
}

/** The stop note for the cancelled turn directly before the latest one. */
function adjacentStopNote(history: readonly HistoryMessage[], turns: FactTable | undefined, calls: FactTable | undefined): ModelMessage | undefined {
  if (turns === undefined) return undefined;
  const ids = turnIds(history);
  if (ids.length < 2) return undefined;
  const previous = ids.at(-2);
  if (previous === undefined) return undefined;
  const record = objectOf(turns.get(previous));
  if (record === undefined || record.status !== 'cancelled' || record.turnId !== previous || !callsPaired(history, previous)) return undefined;
  const named = record.code;
  const code = typeof named === 'string' && named !== '' ? named : 'cancelled';
  const count = stopReceipts(history, previous, code, calls);
  return stopNote(previous, code, count);
}

/** Whether every assistant call of this turn already has a tool message. */
function callsPaired(history: readonly HistoryMessage[], turnId: string): boolean {
  const receipts = new Set<string>();
  const calls: string[] = [];
  for (const message of history) {
    if (!isJsonObject(message) || message.turnId !== turnId) continue;
    if (message.role === 'tool') {
      const ref = firstText(message, ['callRef', 'callId']);
      if (ref !== undefined) receipts.add(ref);
    } else if (message.role === 'assistant' && Array.isArray(message.toolCalls)) {
      for (const call of message.toolCalls) {
        if (!isJsonObject(call)) continue;
        const ref = firstText(call, ['callRef', 'id']);
        if (ref !== undefined) calls.push(ref);
      }
    }
  }
  return calls.every(ref => receipts.has(ref));
}

/** The first present string identity of one call or receipt. */
function firstText(record: Record<string, unknown>, keys: readonly string[]): string | undefined {
  for (const key of keys) {
    const value = record[key];
    if (typeof value === 'string' && value !== '') return value;
  }
  return undefined;
}

/** Paired calls whose committed error code is this stop, not the body text.

    A receipt counts only when its tool message is `isError` and that call's
    `error.code` equals the turn's stop code. JSON details and the plain
    sentence are the same fact; a body that merely mentions the code is not.
 */
function stopReceipts(history: readonly HistoryMessage[], turnId: string, code: string, calls: FactTable | undefined): number {
  if (calls === undefined) return 0;
  const counted = new Set<string>();
  for (const message of history) {
    if (message.turnId !== turnId || message.role !== 'tool' || message.isError !== true) continue;
    const ref = message.callRef;
    if (typeof ref !== 'string' || ref === '' || counted.has(ref)) continue;
    const error = objectOf(objectOf(calls.get(ref))?.error);
    if (error?.code === code) counted.add(ref);
  }
  return counted.size;
}

/** A JSON object, or nothing when the persisted value has another shape. */
function objectOf(value: unknown): Record<string, unknown> | undefined {
  return isJsonObject(value) ? value : undefined;
}
