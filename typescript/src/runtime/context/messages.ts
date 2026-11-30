/** Prompt fence assets and logical-to-provider message projection (preserves `synthetic: true`). */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ContentBlock, ModelMessage, StoredMessagePart } from '../../llm/types.js';
import { clone, isJsonObject } from '../../util/json.js';

const FOUNDATION = join(import.meta.dirname, '..', 'prompts', 'foundation');
const RUNTIME_PROMPTS = join(import.meta.dirname, '..', 'prompts', 'runtime');
const INTERACTION_PROMPTS = join(import.meta.dirname, '..', 'prompts', 'interaction');

const assetCache = new Map<string, string>();

function cachedRead(fullPath: string): string {
  const existing = assetCache.get(fullPath);
  if (existing !== undefined) return existing;
  const text = readFileSync(fullPath, 'utf8').trim();
  assetCache.set(fullPath, text);
  return text;
}

export function loadFence(): string {
  return cachedRead(join(FOUNDATION, 'baseline.md'));
}

export function loadGuard(): string {
  return cachedRead(join(FOUNDATION, 'guard.md'));
}

export function loadSubmitOutputGuidance(): string {
  return cachedRead(join(RUNTIME_PROMPTS, 'submit-output.md'));
}

export function loadDelegationGuidance(): string {
  return cachedRead(join(RUNTIME_PROMPTS, 'delegation.md'));
}

export function loadTaskBoardGuidance(): string {
  return cachedRead(join(RUNTIME_PROMPTS, 'task-board.md'));
}

export function loadAskUserGuidance(): string {
  return cachedRead(join(INTERACTION_PROMPTS, 'ask-user.md'));
}

export function fencePrefix(instructions: string): string {
  const fence = loadFence();
  return instructions ? `${fence}\n\n${instructions}` : fence;
}

export function guardPrefix(instructions: string): string {
  const guard = loadGuard();
  return instructions ? `${guard}\n\n${instructions}` : guard;
}

export type HistoryMessage = {
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly content: string;
  readonly model?: string;
  readonly parts?: readonly StoredMessagePart[];
  readonly kind?: 'interrupt';
  readonly blocks?: unknown;
  readonly responseRef?: string;
  readonly index?: number;
  readonly turnId?: string;
  readonly requestId?: string;
  readonly createdAt?: string;
  readonly synthetic?: true;
  readonly toolCalls?: readonly { readonly callRef: string; readonly id: string; readonly name: string; readonly arguments: string }[];
  readonly callRef?: string;
  readonly callId?: string;
  readonly isError?: boolean;
};

export type FactTable = ReadonlyMap<string, unknown>;

const STOP_NOTE = /^停止说明 turnId=(\S+) code=(.+) stopReceipts=(\d+)$/;

function stopNote(turnId: string, code: string, receipts: number): ModelMessage {
  return { role: 'system', content: `停止说明 turnId=${turnId} code=${code} stopReceipts=${receipts}` };
}

export function isStopExplanation(message: { readonly role?: unknown; readonly content?: unknown }): boolean {
  if (message.role !== 'system' || typeof message.content !== 'string') return false;
  const matched = STOP_NOTE.exec(message.content);
  if (matched === null) return false;
  const receipts = Number(matched[3]);
  return Number.isSafeInteger(receipts) && message.content === stopNote(matched[1]!, matched[2]!, receipts).content;
}

export function isInterruptNote(message: { readonly kind?: unknown }): boolean {
  return message.kind === 'interrupt';
}

export function withoutInterruptNotes<T extends { readonly kind?: unknown }>(messages: readonly T[]): T[] {
  return messages.filter(message => !isInterruptNote(message));
}

export type LogicalModelMessage = ModelMessage;

function projectMessage(message: HistoryMessage, providerIds: ReadonlyMap<string, string>): LogicalModelMessage {
  if (message.role === 'assistant') {
    if (message.responseRef !== undefined) return clone(message) as unknown as ModelMessage;
    const projected: Extract<ModelMessage, { role: 'assistant' }> = {
      role: 'assistant',
      content: message.content,
      ...(typeof message.model === 'string' && message.model !== '' ? { model: message.model } : {}),
      ...(message.synthetic === true ? { synthetic: true as const } : {}),
    };
    if (message.toolCalls !== undefined && message.toolCalls.length > 0) {
      projected.toolCalls = message.toolCalls.map(entry => ({
        id: entry.id,
        name: entry.name,
        arguments: entry.arguments,
      }));
    }
    if ('blocks' in message && message.blocks !== undefined) {
      projected.blocks = clone(message.blocks) as ContentBlock[];
    }
    return projected;
  }
  if (message.role === 'tool') {
    const callRef = message.callRef ?? '';
    return {
      role: 'tool',
      content: message.content,
      callId: message.callId ?? providerIds.get(callRef) ?? callRef,
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) }),
      ...(message.synthetic === true ? { synthetic: true as const } : {}),
      ...(message.isError === true ? { isError: true as const } : {}),
    };
  }
  if (message.role === 'user') {
    return {
      role: 'user',
      content: message.content,
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) }),
    };
  }
  return { role: message.role, content: message.content };
}

export function withoutToolReceiptError(message: LogicalModelMessage): ModelMessage {
  if (message.role !== 'tool' || message.isError !== true) return message;
  const { isError: _isError, ...receipt } = message;
  return receipt;
}

function hasStructuredToolError(content: string): boolean {
  if (!content.startsWith('{"error":') && !content.startsWith('{"accepted":false')) return false;
  try {
    const body: unknown = JSON.parse(content);
    if (!isJsonObject(body)) return false;
    if (body.accepted === false) return true;
    const error = body.error;
    return typeof error === 'string' || (isJsonObject(error) && typeof error.code === 'string');
  } catch {
    return false;
  }
}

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
  else projected[prefix] = { role: 'system', content: `${projected[prefix]!.content}\n\n${note}` };
  return projected;
}

/** Project stored conversation history messages into logical model messages (with optional cancelled-turn transition note). */
export function buildConversationMessages(
  history: readonly HistoryMessage[],
  turns?: FactTable,
  calls?: FactTable,
): LogicalModelMessage[] {
  const visible = withoutInterruptNotes(history);
  const providerIds = new Map<string, string>();
  const messages: LogicalModelMessage[] = [];
  for (const message of visible) {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) providerIds.set(call.callRef, call.id);
    }
    messages.push(projectMessage(message, providerIds));
  }
  const note = adjacentStopNote(visible, turns, calls);
  if (note === undefined) return messages;
  const current = turnIds(visible).at(-1);
  const index = current === undefined ? -1 : visible.findIndex(message => message.turnId === current);
  if (index < 0) return messages;
  messages.splice(index, 0, note);
  return messages;
}

function turnIds(history: readonly HistoryMessage[]): string[] {
  const found: string[] = [];
  for (const message of history) {
    const turnId = message.turnId;
    if (typeof turnId === 'string' && turnId !== '' && found.at(-1) !== turnId) found.push(turnId);
  }
  return found;
}

function adjacentStopNote(history: readonly HistoryMessage[], turns: FactTable | undefined, calls: FactTable | undefined): ModelMessage | undefined {
  if (turns === undefined) return undefined;
  const ids = turnIds(history);
  if (ids.length < 2) return undefined;
  const previous = ids.at(-2);
  if (previous === undefined) return undefined;
  const record = isJsonObject(turns.get(previous)) ? turns.get(previous) as Record<string, unknown> : undefined;
  if (record === undefined || record.status !== 'cancelled' || record.turnId !== previous || !callsPaired(history, previous)) return undefined;
  const named = isJsonObject(record.error) ? record.error.code : record.code;
  const code = typeof named === 'string' && named !== '' ? named : 'cancelled';
  const count = stopReceipts(history, previous, code, calls);
  return stopNote(previous, code, count);
}

function callsPaired(history: readonly HistoryMessage[], turnId: string): boolean {
  const receipts = new Set<string>();
  const calls: string[] = [];
  for (const message of history) {
    if (message.turnId !== turnId) continue;
    if (message.role === 'tool') {
      const ref = message.callRef || message.callId;
      if (ref) receipts.add(ref);
    } else if (message.role === 'assistant' && message.toolCalls) {
      for (const call of message.toolCalls) calls.push(call.callRef || call.id);
    }
  }
  return calls.every(ref => receipts.has(ref));
}

function stopReceipts(history: readonly HistoryMessage[], turnId: string, code: string, calls: FactTable | undefined): number {
  if (calls === undefined) return 0;
  const counted = new Set<string>();
  for (const message of history) {
    if (message.turnId !== turnId || message.role !== 'tool' || message.isError !== true) continue;
    const ref = message.callRef;
    if (typeof ref !== 'string' || ref === '' || counted.has(ref)) continue;
    const call = isJsonObject(calls.get(ref)) ? calls.get(ref) as Record<string, unknown> : undefined;
    const error = call !== undefined && isJsonObject(call.error) ? call.error : undefined;
    if (error?.code === code) counted.add(ref);
  }
  return counted.size;
}

/** Deterministically fold historical `toolCalls` and `role: 'tool'` receipts into plain text messages
 *  when `toolsMode === 'disabled'` so Anthropic & OpenAI wire protocols never reject tool blocks without `tools`.
 *  Always strips `responseRef`/`index`/`blocks`/`synthetic` from rewritten assistant messages so Journal response encoding remains sound. */
export function foldToolHistoryToPlainText(messages: readonly ModelMessage[]): ModelMessage[] {
  const callNameById = new Map<string, string>();
  const folded: ModelMessage[] = [];
  for (const message of messages) {
    if (message.role === 'assistant' && message.toolCalls !== undefined && message.toolCalls.length > 0) {
      const segments: string[] = [];
      if (message.content.trim().length > 0) {
        segments.push(message.content);
      }
      for (const tc of message.toolCalls) {
        callNameById.set(tc.id, tc.name);
        segments.push(`[tool_call ${tc.name} id=${tc.id}] ${tc.arguments}`);
      }
      folded.push({
        role: 'assistant',
        content: segments.join('\n'),
      });
      continue;
    }
    if (message.role === 'tool') {
      const toolName = callNameById.get(message.callId);
      const header = toolName !== undefined
        ? `[tool_result ${toolName} id=${message.callId}${message.isError ? ' error=true' : ''}]`
        : `[tool_result id=${message.callId}${message.isError ? ' error=true' : ''}]`;
      const foldedText = message.content.length > 0 ? `${header}\n${message.content}` : header;
      const imageParts = (message.parts ?? []).filter(p => p.type === 'image');
      if (imageParts.length > 0) {
        folded.push({
          role: 'user',
          content: foldedText,
          parts: [{ type: 'text', text: foldedText }, ...imageParts],
        });
      } else {
        folded.push({
          role: 'user',
          content: foldedText,
        });
      }
      continue;
    }
    folded.push(message);
  }
  return folded;
}
