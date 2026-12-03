/** Unified default protocol router dispatching by `request.provider.type ?? 'chat-completions'` with optional proxy support. */
import type { ProviderModel } from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import { streamAnthropicMessages } from './anthropicMessages.js';
import { streamOpenaiResponses } from './openaiResponses.js';
import { streamChatCompletions, uniqueWireEntry } from './protocol.js';
import {
  normalizeDefaultProtocolOptions,
  type DefaultProtocolOptions,
  type NormalizedProxyConfig,
} from './proxy.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from './types.js';

const DEFAULT_PROTOCOL_PROXIES = new WeakMap<ProviderProtocol, NormalizedProxyConfig>();

/** Return the internal normalized proxy config if `protocol` was created by `defaultProtocol` / `createDefaultProtocol`. */
export function defaultProtocolProxyOf(protocol: ProviderProtocol): NormalizedProxyConfig | undefined {
  return DEFAULT_PROTOCOL_PROXIES.get(protocol);
}

/** Stream one request with an already-selected `ProviderModel` catalog entry across any built-in protocol. */
export function streamDefaultProtocol(
  request: ModelRequest,
  signal: AbortSignal,
  entry: ProviderModel | undefined,
  proxyConfig?: NormalizedProxyConfig,
): AsyncGenerator<ModelEvent> {
  const protocolType = request.provider.type ?? 'chat-completions';
  if (protocolType === 'chat-completions') {
    return streamChatCompletions(request, signal, entry, proxyConfig);
  }
  if (protocolType === 'openai-responses') {
    return streamOpenaiResponses(request, signal, entry, proxyConfig);
  }
  if (protocolType === 'anthropic-messages') {
    return streamAnthropicMessages(request, signal, entry, proxyConfig);
  }
  throw new ServiceError('unsupported-provider', 400, { type: protocolType });
}

/** Construct a multi-provider default protocol router with optional proxy configuration (fail-fast `400 invalid-proxy`). */
export function createDefaultProtocol(options?: DefaultProtocolOptions): ProviderProtocol {
  const proxyConfig = normalizeDefaultProtocolOptions(options);
  const protocol: ProviderProtocol = Object.freeze({
    stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
      const protocolType = request.provider.type ?? 'chat-completions';
      if (
        protocolType !== 'chat-completions'
        && protocolType !== 'openai-responses'
        && protocolType !== 'anthropic-messages'
      ) {
        throw new ServiceError('unsupported-provider', 400, { type: protocolType });
      }
      const entry = uniqueWireEntry(request.provider, request.payload.model);
      return streamDefaultProtocol(request, signal, entry, proxyConfig);
    },
  });
  DEFAULT_PROTOCOL_PROXIES.set(protocol, proxyConfig);
  return protocol;
}

/** Default multi-provider protocol router (`chat-completions` | `openai-responses` | `anthropic-messages`), direct (`none`). */
export const defaultProtocol: ProviderProtocol = createDefaultProtocol();
