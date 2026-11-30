/** Unified default protocol router dispatching by `request.provider.type ?? 'chat-completions'`. */
import type { ProviderModel } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import { anthropicMessages, streamAnthropicMessages } from './anthropicMessages.js';
import { openaiResponses, streamOpenaiResponses } from './openaiResponses.js';
import { chatCompletions, streamChatCompletions } from './protocol.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from './types.js';

/** Stream one request with an already-selected `ProviderModel` catalog entry across any built-in protocol. */
export function streamDefaultProtocol(
  request: ModelRequest,
  signal: AbortSignal,
  entry: ProviderModel,
): AsyncGenerator<ModelEvent> {
  const protocolType = request.provider.type ?? 'chat-completions';
  if (protocolType === 'chat-completions') {
    return streamChatCompletions(request, signal, entry);
  }
  if (protocolType === 'openai-responses') {
    return streamOpenaiResponses(request, signal, entry);
  }
  if (protocolType === 'anthropic-messages') {
    return streamAnthropicMessages(request, signal, entry);
  }
  throw new ServiceError('unsupported-provider', 400, { type: protocolType });
}

/** Default multi-provider protocol router (`chat-completions` | `openai-responses` | `anthropic-messages`). */
export const defaultProtocol: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    const protocolType = request.provider.type ?? 'chat-completions';
    if (protocolType === 'chat-completions') {
      return chatCompletions.stream(request, signal);
    }
    if (protocolType === 'openai-responses') {
      return openaiResponses.stream(request, signal);
    }
    if (protocolType === 'anthropic-messages') {
      return anthropicMessages.stream(request, signal);
    }
    throw new ServiceError('unsupported-provider', 400, { type: protocolType });
  },
};
