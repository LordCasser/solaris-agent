/** Built-in Anthropic Messages API (`POST /messages`) streaming adapter with <=4 `cache_control` breakpoints and total Usage normalization. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { LAYER7_NOTICE_NAMES } from '../definitions/tool.js';
import { ModelError } from '../errors/modelError.js';
import { hasOnlyFiniteNumbers, parseStrictFiniteJson, utf8CodepointPrefix } from '../util/json.js';
import { postSseRequest } from './httpTransport.js';
import type { NormalizedProxyConfig } from './proxy.js';
import {
  boundedBody,
  ceilings,
  countSemantic,
  eventStreamType,
  foldUsage,
  FRAME_LIMIT,
  httpResponseError,
  incompleteStreamError,
  isRecord,
  nonSseError,
  streamError,
  uniqueWireEntry,
  type UsageTally,
} from './protocol.js';
import { emitTransportDiagnostic } from './transportDiagnostics.js';
import type {
  ContentBlock,
  ModelEvent,
  ModelMessage,
  ModelMessagePart,
  ModelPayload,
  ModelRequest,
  ModelResult,
  ModelToolCall,
  ProviderProtocol,
  Usage,
  UsageField,
} from './types.js';
import { usage } from './usage.js';

const DEFAULT_ANTHROPIC_VERSION = '2023-06-01';
const EPHEMERAL_CACHE = { type: 'ephemeral' } as const;
export const ANTHROPIC_RAW_FALLBACK_BYTES = 8_192;

/** Defensively decode historical `toolCalls[].arguments` into an Anthropic `tool_use.input` JSON object.
 *  Empty/whitespace -> `{}`; valid finite JSON object -> parsed object; valid finite non-object JSON ->
 *  `{"_value": parsed}`; malformed/legacy-truncated/non-finite JSON -> `{"_raw": utf8CodepointPrefix(raw, 8192)}`. */
export function parseToolUseInput(rawArgs: unknown): Record<string, unknown> {
  if (isRecord(rawArgs)) {
    if (hasOnlyFiniteNumbers(rawArgs)) {
      return { ...rawArgs };
    }
    let text: string;
    try {
      text = JSON.stringify(rawArgs);
    } catch {
      text = String(rawArgs);
    }
    return { _raw: utf8CodepointPrefix(text, ANTHROPIC_RAW_FALLBACK_BYTES) };
  }
  if (typeof rawArgs === 'string') {
    if (rawArgs.trim().length === 0) return {};
    const parsed = parseStrictFiniteJson(rawArgs);
    if (parsed.ok) {
      if (isRecord(parsed.value)) return parsed.value;
      return { _value: parsed.value };
    }
    return { _raw: utf8CodepointPrefix(rawArgs, ANTHROPIC_RAW_FALLBACK_BYTES) };
  }
  return {};
}

const DEFAULT_THINKING_BUDGETS: Record<Exclude<ReasoningEffort, 'none'>, number> = {
  minimal: 1024,
  low: 2048,
  medium: 4096,
  high: 8192,
  xhigh: 16384,
  max: 32768,
};

type AnthropicWireMessage = {
  role: 'user' | 'assistant';
  content: Array<Record<string, unknown>>;
};

type ActiveAnthropicBlock =
  | { kind: 'text'; block: Extract<ContentBlock, { type: 'text' }> }
  | { kind: 'thinking'; block: Extract<ContentBlock, { type: 'reasoning' }> }
  | { kind: 'redacted_thinking'; block: Extract<ContentBlock, { type: 'reasoning' }> }
  | { kind: 'tool_use'; id: string; name: string; partialJson: string; sawDelta: boolean };

function hasImagePart(parts: readonly ModelMessagePart[] | undefined): boolean {
  return parts !== undefined && parts.some(p => p.type === 'image' && typeof p.data === 'string' && p.data !== '');
}

function encodeUserBlocks(message: Extract<ModelMessage, { role: 'user' }>): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  if (message.parts !== undefined && message.parts.length > 0) {
    for (const part of message.parts) {
      if (part.type === 'text') {
        if (part.text.length > 0) out.push({ type: 'text', text: part.text });
      } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
        out.push({
          type: 'image',
          source: {
            type: 'base64',
            media_type: part.mediaType,
            data: part.data,
          },
        });
      }
    }
    if (out.length > 0) return out;
  }
  return [{ type: 'text', text: message.content.length > 0 ? message.content : ' ' }];
}

function isErrorToolReceipt(message: Extract<ModelMessage, { role: 'tool' }>): boolean {
  if (message.isError === true) return true;
  if (message.isError === false) return false;
  if (!message.content.startsWith('{"error":') && !message.content.startsWith('{"accepted":false')) return false;
  try {
    const parsed: unknown = JSON.parse(message.content);
    if (!isRecord(parsed)) return false;
    return parsed.accepted === false || isRecord(parsed.error);
  } catch {
    return false;
  }
}

function encodeToolResultBlock(message: Extract<ModelMessage, { role: 'tool' }>): Record<string, unknown> {
  let content: string | Array<Record<string, unknown>> = message.content;
  if (hasImagePart(message.parts)) {
    const blocks: Array<Record<string, unknown>> = [];
    let includedText = false;
    for (const part of message.parts!) {
      if (part.type === 'text') {
        includedText = true;
        if (part.text.length > 0) blocks.push({ type: 'text', text: part.text });
      } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
        blocks.push({
          type: 'image',
          source: {
            type: 'base64',
            media_type: part.mediaType,
            data: part.data,
          },
        });
      }
    }
    if (!includedText && message.content.length > 0) {
      blocks.unshift({ type: 'text', text: message.content });
    }
    content = blocks;
  }
  return {
    type: 'tool_result',
    tool_use_id: message.callId,
    content,
    ...(isErrorToolReceipt(message) ? { is_error: true } : {}),
  };
}

function encodeAssistantBlocks(
  message: Extract<ModelMessage, { role: 'assistant' }>,
  activeModelKey?: string,
): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  let emittedText = false;
  const hasNonEmptyOriginModel = typeof message.model === 'string' && message.model !== '';
  const sameOriginModel = message.synthetic !== true
    && hasNonEmptyOriginModel
    && (activeModelKey === undefined || message.model === activeModelKey);

  for (const block of message.blocks ?? []) {
    if (block.type === 'reasoning') {
      // Cross-model & cross-gateway safety: ONLY replay opaque thinking signatures when the
      // historical assistant message's `<providerId>/<modelId>` matches `activeModelKey`!
      if (!sameOriginModel) continue;
      if (typeof block.signature === 'string' && block.signature !== '') {
        out.push({
          type: 'thinking',
          thinking: block.text,
          signature: block.signature,
        });
      } else if (typeof block.redactedData === 'string' && block.redactedData !== '') {
        out.push({
          type: 'redacted_thinking',
          data: block.redactedData,
        });
      }
    } else if (block.type === 'text' && block.text.length > 0) {
      emittedText = true;
      out.push({ type: 'text', text: block.text });
    }
  }

  if (!emittedText && message.content.length > 0) {
    out.push({ type: 'text', text: message.content });
  }

  for (const call of message.toolCalls ?? []) {
    out.push({
      type: 'tool_use',
      id: call.id,
      name: call.name,
      input: parseToolUseInput(call.arguments),
    });
  }

  return out;
}

function appendUserBlocks(target: Array<Record<string, unknown>>, incoming: readonly Record<string, unknown>[]): void {
  // Keep `tool_result` blocks strictly at the front of the merged `role: 'user'` content array!
  const incomingToolResults = incoming.filter(b => b.type === 'tool_result');
  const incomingOther = incoming.filter(b => b.type !== 'tool_result');
  if (incomingToolResults.length > 0) {
    let insertAt = 0;
    while (insertAt < target.length && target[insertAt]!.type === 'tool_result') {
      insertAt += 1;
    }
    target.splice(insertAt, 0, ...incomingToolResults);
  }
  target.push(...incomingOther);
}

function startsWithSignedThinkingBlock(blocks: readonly Record<string, unknown>[]): boolean {
  return blocks.length > 0
    && (blocks[0]!.type === 'thinking' || blocks[0]!.type === 'redacted_thinking');
}

/** Build the Anthropic Messages JSON payload with <= 4 `cache_control` breakpoints and thinking budget clamping. */
export function wireAnthropicMessagesInput(
  payload: ModelPayload,
  entry?: ProviderModel,
  activeModelKey?: string,
): Record<string, unknown> {
  const systemTexts: string[] = [];
  const wireMessages: AnthropicWireMessage[] = [];

  // Extract ALL trailing transient Layer 7 synthetic pairs (`task_board_notice`, `tool_changes_notice`)
  // BEFORE building durable `wireMessages` so Extended Thinking (`thinking: { type: 'enabled' }`) and
  // Breakpoint 3 (`cache_control`) stay 100% intact!
  let sourceMessages = payload.messages;
  const trailingNotices: string[] = [];
  while (sourceMessages.length >= 2) {
    const prev = sourceMessages[sourceMessages.length - 2]!;
    const tail = sourceMessages[sourceMessages.length - 1]!;
    if (
      prev.role === 'assistant'
      && prev.synthetic === true
      && prev.toolCalls?.length === 1
      && LAYER7_NOTICE_NAMES.has(prev.toolCalls[0]!.name)
      && tail.role === 'tool'
      && tail.callId === prev.toolCalls[0]!.id
    ) {
      sourceMessages = sourceMessages.slice(0, -2);
      if (tail.content.length > 0) {
        trailingNotices.unshift(tail.content);
      }
    } else {
      break;
    }
  }

  let lastPayloadUserIdx = -1;
  for (let i = sourceMessages.length - 1; i >= 0; i -= 1) {
    if (sourceMessages[i]!.role === 'user') {
      lastPayloadUserIdx = i;
      break;
    }
  }
  let hasUnsignedTailAssistant = false;

  const pushMessage = (role: 'user' | 'assistant', blocks: Array<Record<string, unknown>>): void => {
    if (blocks.length === 0) return;
    const prev = wireMessages.at(-1);
    if (prev !== undefined && prev.role === role) {
      if (role === 'user') {
        appendUserBlocks(prev.content, blocks);
      } else {
        prev.content.push(...blocks);
      }
      return;
    }
    wireMessages.push({ role, content: [...blocks] });
  };

  for (let i = 0; i < sourceMessages.length; i += 1) {
    const message = sourceMessages[i]!;
    if (message.role === 'system') {
      if (message.content.length > 0) systemTexts.push(message.content);
      continue;
    }
    if (message.role === 'tool') {
      pushMessage('user', [encodeToolResultBlock(message)]);
      continue;
    }
    if (message.role === 'user') {
      pushMessage('user', encodeUserBlocks(message));
      continue;
    }
    if (message.role === 'assistant') {
      const blocks = encodeAssistantBlocks(message, activeModelKey);
      if (i > lastPayloadUserIdx && !startsWithSignedThinkingBlock(blocks)) {
        hasUnsignedTailAssistant = true;
      }
      pushMessage('assistant', blocks);
    }
  }

  if (wireMessages.length === 0 || wireMessages[0]!.role !== 'user') {
    wireMessages.unshift({
      role: 'user',
      content: [{ type: 'text', text: '[Conversation context]' }],
    });
  }

  // Guard against Anthropic HTTP 400 when `thinking` is enabled:
  // Every durable `assistant` message after the last real `user` message (containing at least one non-`tool_result` block)
  // MUST begin with a signed `thinking` or `redacted_thinking` block; otherwise automatically omit `thinking`.
  let lastRealUserIdx = -1;
  for (let i = 0; i < wireMessages.length; i += 1) {
    const msg = wireMessages[i]!;
    if (msg.role === 'user' && msg.content.some(b => b.type !== 'tool_result')) {
      lastRealUserIdx = i;
    }
  }
  for (let j = lastRealUserIdx + 1; j < wireMessages.length; j += 1) {
    const msg = wireMessages[j]!;
    if (msg.role === 'assistant' && !startsWithSignedThinkingBlock(msg.content)) {
      hasUnsignedTailAssistant = true;
      break;
    }
  }

  // Breakpoint 1: last tool definition (preserving full `tools` under `sideband` with `tool_choice: { type: 'none' }`).
  const tools = payload.tools && payload.tools.length > 0
    ? payload.tools.map((tool, index) => ({
        name: tool.name,
        description: tool.description,
        input_schema: tool.parameters,
        ...(index === payload.tools!.length - 1 ? { cache_control: EPHEMERAL_CACHE } : {}),
      }))
    : undefined;

  // Breakpoint 2: primary static `system[0]` block; `responseFormat` is appended as a 2nd uncached system block
  // so `sideband` / `compaction` / `probe` 100% preserve the `system[0]` cache prefix!
  const systemBlocks: Array<Record<string, unknown>> = [];
  if (systemTexts.length > 0) {
    systemBlocks.push({
      type: 'text',
      text: systemTexts.join('\n\n'),
      cache_control: EPHEMERAL_CACHE,
    });
  }
  if (payload.responseFormat !== undefined) {
    systemBlocks.push({
      type: 'text',
      text:
        `Respond ONLY with a single raw JSON object (no markdown fences, no commentary) `
        + `strictly matching JSON Schema "${payload.responseFormat.name}":\n`
        + JSON.stringify(payload.responseFormat.schema),
    });
  }

  // Breakpoint 3: last cacheable block of the second-to-last durable message (`wireMessages[wireMessages.length - 2]`).
  // Total `cache_control` breakpoints <= 3 <= 4!
  if (wireMessages.length >= 2) {
    const boundaryMsg = wireMessages[wireMessages.length - 2]!;
    for (let i = boundaryMsg.content.length - 1; i >= 0; i -= 1) {
      const block = boundaryMsg.content[i]!;
      if (block.type !== 'thinking' && block.type !== 'redacted_thinking') {
        boundaryMsg.content[i] = { ...block, cache_control: EPHEMERAL_CACHE };
        break;
      }
    }
  }

  // Fold all transient Layer 7 notices in original order onto the tail `user` wire message AFTER Breakpoint 3 & thinking evaluation!
  for (const notice of trailingNotices) {
    pushMessage('user', [{ type: 'text', text: notice }]);
  }

  let thinking: { type: 'enabled'; budget_tokens: number } | undefined;
  if (
    !hasUnsignedTailAssistant
    && payload.effort !== undefined
    && payload.effort !== 'none'
    && payload.maxOutputTokens >= 1025
  ) {
    const desired = entry?.thinkingBudgets?.[payload.effort] ?? DEFAULT_THINKING_BUDGETS[payload.effort];
    const upperBound = payload.maxOutputTokens >= 2048
      ? payload.maxOutputTokens - 1024
      : payload.maxOutputTokens - 1;
    const budgetTokens = Math.max(1024, Math.min(desired, upperBound));
    thinking = { type: 'enabled', budget_tokens: budgetTokens };
  }

  return {
    model: payload.model,
    stream: true,
    max_tokens: payload.maxOutputTokens,
    ...(systemBlocks.length > 0 ? { system: systemBlocks } : {}),
    messages: wireMessages,
    ...(tools !== undefined ? { tools } : {}),
    ...(payload.toolChoice === 'none'
      ? { tool_choice: { type: 'none' } }
      : payload.toolChoice === 'auto'
        ? { tool_choice: { type: 'auto' } }
        : {}),
    ...(thinking !== undefined ? { thinking } : {}),
  };
}

type RawAnthropicCounters = {
  rawInput?: number;
  cacheRead?: number;
  cacheWrite?: number;
  output?: number;
};

function mergeAnthropicUsage(prev: RawAnthropicCounters, raw: unknown): { counters: RawAnthropicCounters; normalized: Usage } {
  if (!isRecord(raw)) throw new ModelError('invalid-usage');
  const checkCount = (v: unknown): number | undefined => {
    if (v === undefined || v === null) return undefined;
    if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) throw new ModelError('invalid-usage');
    return v;
  };
  const next: RawAnthropicCounters = { ...prev };
  const inTok = checkCount(raw.input_tokens);
  const crTok = checkCount(raw.cache_read_input_tokens);
  const cwTok = checkCount(raw.cache_creation_input_tokens);
  const outTok = checkCount(raw.output_tokens);
  if (inTok !== undefined) next.rawInput = inTok;
  if (crTok !== undefined) next.cacheRead = crTok;
  if (cwTok !== undefined) next.cacheWrite = cwTok;
  if (outTok !== undefined) next.output = outTok;

  const hasAnyInput = next.rawInput !== undefined || next.cacheRead !== undefined || next.cacheWrite !== undefined;
  const totalInput = hasAnyInput
    ? (next.rawInput ?? 0) + (next.cacheRead ?? 0) + (next.cacheWrite ?? 0)
    : undefined;
  const normalized = usage({
    ...(totalInput !== undefined ? { input: totalInput } : {}),
    ...(next.output !== undefined ? { output: next.output } : {}),
    ...(next.cacheRead !== undefined ? { cacheRead: next.cacheRead } : {}),
    ...(next.cacheWrite !== undefined ? { cacheWrite: next.cacheWrite } : {}),
  });
  return { counters: next, normalized };
}

/** Decode one Anthropic Messages SSE stream under the selected catalog entry's dual byte ceilings. */
export async function* streamAnthropicMessages(
  request: ModelRequest,
  signal: AbortSignal,
  entry?: ProviderModel,
  proxyConfig?: NormalizedProxyConfig,
): AsyncGenerator<ModelEvent> {
  const { payload, secret } = request;
  const selected = arguments.length >= 3 ? entry : uniqueWireEntry(request.provider, payload.model);
  const provider = selected !== undefined ? resolveEffectiveProvider(request.provider, selected) : request.provider;
  const activeModelKey = `${provider.id}/${selected?.id ?? payload.model}`;
  const { semantic: semanticLimit, transport: transportLimit } = ceilings(selected, payload);
  const started = Date.now();

  const url = provider.baseUrl === undefined
    ? new URL(provider.endpoint.url)
    : new URL('messages', provider.baseUrl.replace(/\/?$/, '/'));
  for (const [name, value] of Object.entries(provider.endpoint?.query ?? {})) {
    url.searchParams.append(name, value);
  }

  const configuredHeaders = Object.entries(provider.endpoint?.headers ?? {});
  const hasAnthropicVersion = configuredHeaders.some(([name]) => name.toLowerCase() === 'anthropic-version');

  let response: Response;
  try {
    response = await postSseRequest(url, {
      signal,
      headers: [
        ...configuredHeaders,
        ...(hasAnthropicVersion ? [] : [['anthropic-version', DEFAULT_ANTHROPIC_VERSION] as [string, string]]),
        ['content-type', 'application/json'],
        ['accept', 'text/event-stream'],
        provider.auth.scheme === 'bearer'
          ? ['authorization', `Bearer ${secret}`]
          : [provider.auth.header ?? 'x-api-key', secret],
      ],
      body: JSON.stringify(wireAnthropicMessagesInput(payload, selected, activeModelKey)),
    }, proxyConfig);
  } catch {
    signal.throwIfAborted();
    const diag = emitTransportDiagnostic('send-exception', started);
    throw new ModelError('transport', true, 0, diag !== undefined ? { transport: diag } : undefined);
  }

  if (!response.ok) {
    const rawRetryAfter = response.status === 429 || response.status === 503
      ? response.headers.get('retry-after')
      : null;
    let code: string | undefined;
    try {
      const reader = response.body?.getReader();
      if (reader) {
        const first = await reader.read();
        await reader.cancel();
        if (first.value && first.value.byteLength <= 8192) {
          const parsed: unknown = JSON.parse(new TextDecoder().decode(first.value));
          if (isRecord(parsed) && isRecord(parsed.error)) {
            code = typeof parsed.error.code === 'string'
              ? parsed.error.code
              : typeof parsed.error.type === 'string'
                ? parsed.error.type
                : undefined;
          }
        }
      }
    } catch { /* HTTP status determines safe error classification. */ }
    throw httpResponseError(response.status, code, started, rawRetryAfter);
  }

  if (!eventStreamType(response.headers.get('content-type'))) {
    let bodySample: { sample: Buffer; truncated: boolean; bytes: number };
    try {
      bodySample = await boundedBody(response);
    } catch {
      signal.throwIfAborted();
      const diag = emitTransportDiagnostic('stream-read-exception', started);
      throw new ModelError('transport', true, 0, diag !== undefined ? { transport: diag } : undefined);
    }
    throw nonSseError(response.status, bodySample.sample, bodySample.truncated, started, bodySample.bytes);
  }
  if (!response.body) throw new ModelError('invalid-stream');

  try {
    signal.throwIfAborted();
    request.onTransportConfirmed?.();
  } catch (error) {
    await response.body.cancel().catch(() => undefined);
    throw error;
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder('utf-8', { fatal: true });
  let buffer = '';
  let bufferBytes = 0;
  let total = 0;
  let semantic = 0;
  let text = '';
  const blocks: ContentBlock[] = [];
  const activeBlocks = new Map<number, ActiveAnthropicBlock>();
  const completedToolCalls = new Map<number, ModelToolCall>();

  let counters: RawAnthropicCounters = {};
  let latestNormalizedUsage: Usage | undefined;
  let tally: UsageTally = { usage: {}, final: new Set() };
  let finalUsage: Usage | undefined;
  let finalFields: UsageField[] = [];
  let finish: ModelResult['stop'] | undefined;
  let messageStopped = false;

  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) {
        const tail = decoder.decode();
        buffer += tail;
        bufferBytes += Buffer.byteLength(tail, 'utf8');
        if (bufferBytes > FRAME_LIMIT) throw new ModelError('model-stream-too-large');
        break;
      }
      total += chunk.value.byteLength;
      if (total > transportLimit) throw new ModelError('model-stream-too-large');
      const decoded = decoder.decode(chunk.value, { stream: true });
      buffer += decoded;
      bufferBytes += Buffer.byteLength(decoded, 'utf8');

      let match: RegExpExecArray | null;
      while ((match = /\r?\n\r?\n/.exec(buffer))) {
        const frame = buffer.slice(0, match.index);
        const separator = match[0];
        buffer = buffer.slice(match.index + separator.length);
        const frameBytes = Buffer.byteLength(frame, 'utf8');
        bufferBytes -= frameBytes + Buffer.byteLength(separator, 'utf8');
        if (frameBytes > FRAME_LIMIT) throw new ModelError('model-stream-too-large');

        let sseEvent: string | undefined;
        const dataLines: string[] = [];
        for (const line of frame.split(/\r?\n/)) {
          if (line.startsWith('event:')) {
            sseEvent = line.slice(6).trim();
          } else if (line.startsWith('data:')) {
            dataLines.push(line.slice(5).replace(/^ /, ''));
          }
        }
        if (dataLines.length === 0) continue;
        const encoded = dataLines.join('\n');
        if (encoded === '[DONE]') continue;
        if (messageStopped) throw new ModelError('invalid-stream');

        let raw: unknown;
        try {
          raw = JSON.parse(encoded);
        } catch {
          throw new ModelError('invalid-stream');
        }
        if (!isRecord(raw)) throw new ModelError('invalid-stream');
        const eventType = typeof raw.type === 'string' ? raw.type : sseEvent;

        if (eventType === 'ping') continue;
        if (eventType === 'error' || raw.error !== undefined) {
          throw streamError(raw.error ?? raw, started, total);
        }

        if (eventType === 'message_start') {
          if (!isRecord(raw.message)) throw new ModelError('invalid-stream');
          if (raw.message.usage !== undefined && raw.message.usage !== null) {
            const merged = mergeAnthropicUsage(counters, raw.message.usage);
            counters = merged.counters;
            latestNormalizedUsage = merged.normalized;
            const folded = foldUsage(tally, latestNormalizedUsage, false);
            tally = folded.tally;
            yield { type: 'usage', usage: tally.usage, finalFields: [] };
          }
          continue;
        }

        if (eventType === 'content_block_start') {
          const idx = raw.index;
          const cb = raw.content_block;
          if (typeof idx !== 'number' || !Number.isInteger(idx) || idx < 0 || !isRecord(cb)) {
            throw new ModelError('invalid-stream');
          }
          if (cb.type === 'text') {
            const initial = typeof cb.text === 'string' ? cb.text : '';
            if (initial) semantic = countSemantic(semantic, initial, semanticLimit);
            const last = blocks.at(-1);
            let targetBlock: Extract<ContentBlock, { type: 'text' }>;
            if (last?.type === 'text') {
              last.text += initial;
              targetBlock = last;
            } else {
              targetBlock = { type: 'text', text: initial };
              blocks.push(targetBlock);
            }
            activeBlocks.set(idx, { kind: 'text', block: targetBlock });
            if (initial.length > 0) {
              text += initial;
              yield { type: 'delta', kind: 'text', text: initial };
            }
          } else if (cb.type === 'thinking') {
            const initial = typeof cb.thinking === 'string' ? cb.thinking : '';
            const initialSig = typeof cb.signature === 'string' && cb.signature !== '' ? cb.signature : undefined;
            if (initial) semantic = countSemantic(semantic, initial, semanticLimit);
            if (initialSig) semantic = countSemantic(semantic, initialSig, semanticLimit);
            const block: Extract<ContentBlock, { type: 'reasoning' }> = {
              type: 'reasoning',
              text: initial,
              ...(initialSig ? { signature: initialSig } : {}),
            };
            blocks.push(block);
            activeBlocks.set(idx, { kind: 'thinking', block });
            if (initial.length > 0) {
              yield { type: 'delta', kind: 'reasoning', text: initial };
            }
          } else if (cb.type === 'redacted_thinking') {
            if (typeof cb.data !== 'string' || cb.data === '') {
              throw new ModelError('invalid-stream');
            }
            semantic = countSemantic(semantic, cb.data, semanticLimit);
            const block: Extract<ContentBlock, { type: 'reasoning' }> = {
              type: 'reasoning',
              text: '',
              redactedData: cb.data,
            };
            blocks.push(block);
            activeBlocks.set(idx, { kind: 'redacted_thinking', block });
          } else if (cb.type === 'tool_use') {
            if (typeof cb.id !== 'string' || cb.id === '' || typeof cb.name !== 'string' || cb.name === '') {
              throw new ModelError('invalid-stream');
            }
            if (activeBlocks.size + completedToolCalls.size >= 64) {
              throw new ModelError('invalid-stream');
            }
            const initialJson = isRecord(cb.input) && Object.keys(cb.input).length > 0
              ? JSON.stringify(cb.input)
              : '';
            if (initialJson) semantic = countSemantic(semantic, initialJson, semanticLimit);
            activeBlocks.set(idx, {
              kind: 'tool_use',
              id: cb.id,
              name: cb.name,
              partialJson: initialJson,
              sawDelta: false,
            });
          }
          continue;
        }

        if (eventType === 'content_block_delta') {
          const idx = raw.index;
          const delta = raw.delta;
          if (typeof idx !== 'number' || !Number.isInteger(idx) || !isRecord(delta)) {
            throw new ModelError('invalid-stream');
          }
          const active = activeBlocks.get(idx);
          if (active === undefined) throw new ModelError('invalid-stream');

          if (delta.type === 'text_delta') {
            if (active.kind !== 'text' || typeof delta.text !== 'string') throw new ModelError('invalid-stream');
            semantic = countSemantic(semantic, delta.text, semanticLimit);
            active.block.text += delta.text;
            text += delta.text;
            if (delta.text.length > 0) {
              yield { type: 'delta', kind: 'text', text: delta.text };
            }
          } else if (delta.type === 'thinking_delta') {
            if (active.kind !== 'thinking' || typeof delta.thinking !== 'string') throw new ModelError('invalid-stream');
            semantic = countSemantic(semantic, delta.thinking, semanticLimit);
            active.block.text += delta.thinking;
            if (delta.thinking.length > 0) {
              yield { type: 'delta', kind: 'reasoning', text: delta.thinking };
            }
          } else if (delta.type === 'signature_delta') {
            if (active.kind !== 'thinking' || typeof delta.signature !== 'string') throw new ModelError('invalid-stream');
            semantic = countSemantic(semantic, delta.signature, semanticLimit);
            if (delta.signature.length > 0) {
              active.block.signature = (active.block.signature ?? '') + delta.signature;
            }
          } else if (delta.type === 'input_json_delta') {
            if (active.kind !== 'tool_use' || typeof delta.partial_json !== 'string') throw new ModelError('invalid-stream');
            semantic = countSemantic(semantic, delta.partial_json, semanticLimit);
            if (!active.sawDelta) {
              active.partialJson = delta.partial_json;
              active.sawDelta = true;
            } else {
              active.partialJson += delta.partial_json;
            }
          }
          continue;
        }

        if (eventType === 'content_block_stop') {
          const idx = raw.index;
          if (typeof idx !== 'number' || !Number.isInteger(idx)) throw new ModelError('invalid-stream');
          const active = activeBlocks.get(idx);
          if (active !== undefined) {
            activeBlocks.delete(idx);
            if (active.kind === 'tool_use') {
              const normalizedJson = active.partialJson.trim() === '' ? '{}' : active.partialJson;
              completedToolCalls.set(idx, {
                id: active.id,
                name: active.name,
                arguments: normalizedJson,
              });
            } else if (active.kind === 'text' && active.block.text === '') {
              const pos = blocks.indexOf(active.block);
              if (pos >= 0) blocks.splice(pos, 1);
            }
          }
          continue;
        }

        if (eventType === 'message_delta') {
          if (isRecord(raw.delta) && raw.delta.stop_reason !== undefined && raw.delta.stop_reason !== null) {
            const sr = raw.delta.stop_reason;
            if (sr === 'end_turn' || sr === 'stop_sequence') {
              finish = 'stop';
            } else if (sr === 'tool_use') {
              finish = 'tools';
            } else if (sr === 'max_tokens') {
              finish = 'length';
            } else if (sr === 'model_context_window_exceeded') {
              throw new ModelError('context-overflow');
            } else {
              throw new ModelError('unsupported-finish-reason');
            }
          }
          if (raw.usage !== undefined && raw.usage !== null) {
            const merged = mergeAnthropicUsage(counters, raw.usage);
            counters = merged.counters;
            latestNormalizedUsage = merged.normalized;
            const folded = foldUsage(tally, latestNormalizedUsage, false);
            tally = folded.tally;
            yield { type: 'usage', usage: tally.usage, finalFields: [] };
          }
          continue;
        }

        if (eventType === 'message_stop') {
          // Close any unstopped tool_use blocks defensively if upstream omitted content_block_stop.
          for (const [idx, active] of activeBlocks) {
            if (active.kind === 'tool_use') {
              completedToolCalls.set(idx, {
                id: active.id,
                name: active.name,
                arguments: active.partialJson.trim() === '' ? '{}' : active.partialJson,
              });
            }
          }
          activeBlocks.clear();

          if (latestNormalizedUsage !== undefined && Object.keys(latestNormalizedUsage).length > 0) {
            const confirmed = foldUsage(tally, latestNormalizedUsage, true);
            tally = confirmed.tally;
            finalUsage = tally.usage;
            finalFields = confirmed.finalFields;
            yield { type: 'usage', usage: finalUsage, finalFields };
          }
          messageStopped = true;
        }
      }
      if (bufferBytes > FRAME_LIMIT) throw new ModelError('model-stream-too-large');
    }

    if (!messageStopped || !finish || buffer.trim()) {
      throw incompleteStreamError(started, total);
    }

    const sortedCalls: ModelToolCall[] = finish === 'length'
      ? []
      : [...completedToolCalls.entries()]
          .sort(([a], [b]) => a - b)
          .map(([, call]) => call);
    const seenIds = new Set<string>();
    for (const call of sortedCalls) {
      if (seenIds.has(call.id)) throw new ModelError('invalid-stream');
      seenIds.add(call.id);
    }
    if (finish === 'stop' && sortedCalls.length > 0) finish = 'tools';

    yield {
      type: 'result',
      text,
      ...(blocks.length > 0 ? { blocks } : {}),
      stop: finish,
      ...(sortedCalls.length > 0 ? { toolCalls: sortedCalls } : {}),
      ...(finalUsage ? { usage: finalUsage, finalFields } : {}),
    };
  } catch (error) {
    signal.throwIfAborted();
    if (error instanceof ModelError) throw error;
    const diag = emitTransportDiagnostic('stream-read-exception', started, { bytes: total });
    throw new ModelError('transport', true, 0, diag !== undefined ? { transport: diag } : undefined);
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export const anthropicMessages: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    const effectiveProvider = entry !== undefined ? resolveEffectiveProvider(request.provider, entry) : request.provider;
    const effectiveRequest = effectiveProvider === request.provider ? request : { ...request, provider: effectiveProvider };
    const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
    return streamAnthropicMessages(effectiveRequest, signal, capabilityEntry);
  },
};
