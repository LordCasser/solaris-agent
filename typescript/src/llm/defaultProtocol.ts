/** Unified default protocol router resolving per-model overrides and dispatching by effective protocol type with optional proxy support. */
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { ServiceError } from '../errors/serviceError.js';
import { streamAnthropicMessages } from './anthropicMessages.js';
import { streamOpenaiResponses } from './openaiResponses.js';
import { streamChatCompletions } from './protocol.js';
import { uniqueWireEntry } from './wire.js';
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
  const effectiveProvider = entry !== undefined
    ? resolveEffectiveProvider(request.provider, entry)
    : request.provider;
  const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
  const effectiveRequest: ModelRequest = effectiveProvider === request.provider
    ? request
    : { ...request, provider: effectiveProvider };
  const protocolType = effectiveProvider.type ?? 'chat-completions';
  if (protocolType === 'chat-completions') {
    return streamChatCompletions(effectiveRequest, signal, capabilityEntry, proxyConfig);
  }
  if (protocolType === 'openai-responses') {
    return streamOpenaiResponses(effectiveRequest, signal, capabilityEntry, proxyConfig);
  }
  if (protocolType === 'anthropic-messages') {
    return streamAnthropicMessages(effectiveRequest, signal, capabilityEntry, proxyConfig);
  }
  throw new ServiceError('unsupported-provider', 400, { type: protocolType });
}

/** Construct a multi-provider default protocol router with optional proxy configuration (fail-fast `400 invalid-proxy`). */
export function createDefaultProtocol(options?: DefaultProtocolOptions): ProviderProtocol {
  const proxyConfig = normalizeDefaultProtocolOptions(options);
  const protocol: ProviderProtocol = Object.freeze({
    stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
      const entry = uniqueWireEntry(request.provider, request.payload.model);
      const effectiveProvider = entry !== undefined
        ? resolveEffectiveProvider(request.provider, entry)
        : request.provider;
      const protocolType = effectiveProvider.type ?? 'chat-completions';
      if (
        protocolType !== 'chat-completions'
        && protocolType !== 'openai-responses'
        && protocolType !== 'anthropic-messages'
      ) {
        throw new ServiceError('unsupported-provider', 400, { type: protocolType });
      }
      const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
      const effectiveRequest: ModelRequest = effectiveProvider === request.provider
        ? request
        : { ...request, provider: effectiveProvider };
      return streamDefaultProtocol(effectiveRequest, signal, capabilityEntry, proxyConfig);
    },
  });
  DEFAULT_PROTOCOL_PROXIES.set(protocol, proxyConfig);
  return protocol;
}

/** Default multi-provider protocol router (`chat-completions` | `openai-responses` | `anthropic-messages`), direct (`none`). */
export const defaultProtocol: ProviderProtocol = createDefaultProtocol();
