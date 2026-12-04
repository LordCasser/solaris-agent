/** Prompt fence assets and logical-to-provider message projection (preserves `synthetic: true`). */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { isSameOriginModel } from '../../llm/projection.js';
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

export type HistoryMessage = {
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly content: string;
  readonly model?: string;
  readonly modelBindingHash?: string;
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
  readonly name?: string;
  readonly isError?: boolean;
};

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
      ...(typeof message.modelBindingHash === 'string' && message.modelBindingHash !== ''
        ? { modelBindingHash: message.modelBindingHash }
        : {}),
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
      ...(typeof message.name === 'string' && message.name !== '' ? { name: message.name } : {}),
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

function stripForeignReasoningMetadata(
  message: Extract<ModelMessage, { role: 'assistant' }>,
  targetModelKey: string,
  targetModelBindingHash?: string,
): Extract<ModelMessage, { role: 'assistant' }> {
  if (message.blocks === undefined || message.blocks.length === 0) return message;
  if (isSameOriginModel(message, targetModelKey, targetModelBindingHash)) return message;

  let changed = false;
  const sanitized: ContentBlock[] = [];
  for (const block of message.blocks) {
    if (block.type !== 'reasoning') {
      sanitized.push(block);
      continue;
    }
    const hasOriginFields = block.signature !== undefined
      || block.redactedData !== undefined
      || block.encryptedContent !== undefined
      || block.reasoningId !== undefined
      || block.reasoningFormat !== undefined
      || block.reasoningSummary !== undefined;
    if (block.text === '') {
      // Omit pure opaque/redacted/encrypted reasoning blocks with no visible text across models.
      changed = true;
      continue;
    }
    if (hasOriginFields) {
      changed = true;
      sanitized.push({ type: 'reasoning', text: block.text });
    } else {
      sanitized.push(block);
    }
  }
  if (!changed) return message;
  return { ...message, blocks: sanitized };
}

export function providerToolReceiptMessages(
  messages: LogicalModelMessage[],
  targetModelKey?: string,
  targetModelBindingHash?: string,
): ModelMessage[] {
  const hasToolError = messages.some(message => message.role === 'tool' && message.isError === true);
  if (!hasToolError && targetModelKey === undefined) return messages;
  let batch = 0;
  let position = 0;
  const failures: [batch: number, receipt: number][] = [];
  const projected = messages.map(message => {
    if (message.role === 'assistant') {
      if (message.toolCalls?.length) {
        batch += 1;
        position = 0;
      }
      return targetModelKey === undefined
        ? message
        : stripForeignReasoningMetadata(message, targetModelKey, targetModelBindingHash);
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

/** Project stored conversation history messages into logical model messages. */
export function buildConversationMessages(
  history: readonly HistoryMessage[],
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
  return messages;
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
