/** Generation model input assembly: packaged fence asset plus declared instructions. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ContentBlock, ModelMessage } from '../../llm/types.js';
import { clone } from '../../util/json.js';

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
  /** Raw historical value; Session/codec own model-content validity. */
  blocks?: unknown;
  responseRef?: string;
  index?: number;
  turnId?: string;
  requestId?: string;
  createdAt?: string;
  toolCalls?: { callRef: string; id: string; name: string; arguments: string }[];
  callRef?: string;
};

/** Preserve referenced assistants' source identity; receipts use provider ids. */
function historyMessage(message: HistoryMessage, providerIds: ReadonlyMap<string, string>): ModelMessage {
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
    return { role: 'tool', content: message.content, callId: providerIds.get(callRef) ?? callRef };
  }
  return { role: message.role, content: message.content };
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
 */
export function buildInteractiveMessages(history: readonly HistoryMessage[]): ModelMessage[] {
  const providerIds = new Map<string, string>();
  const messages: ModelMessage[] = [];
  for (const message of history) {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) providerIds.set(call.callRef, call.id);
    }
    messages.push(historyMessage(message, providerIds));
  }
  return messages;
}
