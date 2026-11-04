/** Generation model input assembly: packaged fence asset plus declared instructions. */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ModelMessage } from '../../llm/types.js';

const FOUNDATION = join(import.meta.dirname, '..', 'prompts', 'foundation');

/** Return the no-tool L0 fence text read from the packaged prompt asset. */
export function loadFence(): string {
  return readFileSync(join(FOUNDATION, 'baseline.md'), 'utf8').trim();
}

/** Return the material-isolation L0 fence used by a persistent conversation. */
export function loadGuard(): string {
  return readFileSync(join(FOUNDATION, 'guard.md'), 'utf8').trim();
}

/** Assemble the frozen message list for one generation request. */
export function buildGenerationMessages(instructions: string, content: string): ModelMessage[] {
  const fence = loadFence();
  const system = instructions ? `${fence}\n\n${instructions}` : fence;
  return [
    { role: 'system', content: system },
    { role: 'user', content },
  ];
}

/** One stored conversation message as far as model input assembly is concerned. */
export type HistoryMessage = {
  role: 'system' | 'user' | 'assistant' | 'tool';
  content: string;
  toolCalls?: { callRef: string; id: string; name: string; arguments: string }[];
  callRef?: string;
};

/** Project one stored message; a receipt carries its provider call identity. */
function historyMessage(message: HistoryMessage, providerIds: ReadonlyMap<string, string>): ModelMessage {
  if (message.role === 'assistant') {
    if (message.toolCalls === undefined) return { role: 'assistant', content: message.content };
    const toolCalls = message.toolCalls.map(entry => ({ id: entry.id, name: entry.name, arguments: entry.arguments }));
    return { role: 'assistant', content: message.content, toolCalls };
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
 * prepended a second time. Assistant tool-call messages and their paired
 * receipts keep the provider's own call identity so the wire pairing holds.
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
