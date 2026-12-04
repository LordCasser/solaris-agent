/** Built-in Anthropic Messages API (`POST /messages`) streaming adapter with <=4 `cache_control` breakpoints and total Usage normalization.
 *
 *  Zero imports from `protocol.ts`; cleanly separated into request encoding (`wireAnthropicMessagesInput`),
 *  pure synchronous decoder (`AnthropicStreamDecoder`), and thin streaming wrapper (`streamAnthropicMessages`). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import { hasOnlyFiniteNumbers, parseStrictFiniteJson, utf8CodepointPrefix } from '../util/json.js';
import {
  buildProtocolToolIdMap,
  clearRealToolCalls,
  extractAssistantText,
  hasLiveImagePart,
  isSameOriginModel,
  liveImagePart,
  mapToolCallId,
  recordSyntheticCalls,
  resolveSyntheticToolProjection,
  stripTrailingLayer7Notices,
  type SyntheticCallEntry,
} from './projection.js';
import type { NormalizedProxyConfig } from './proxy.js';
import type { SseEvent } from './sse.js';
import { invalidStreamError } from './transportDiagnostics.js';
import type {
  ContentBlock,
  ModelEvent,
  ModelMessage,
  ModelPayload,
  ModelRequest,
  ModelResult,
  ModelToolCall,
  ProviderProtocol,
} from './types.js';
import {
  AnthropicUsageAccumulator,
  emptyUsageTally,
  foldUsage,
  hasUsageFields,
  type UsageTally,
} from './usage.js';
import {
  ceilings,
  countSemantic,
  DecoderIncompleteStreamError,
  DecoderStreamError,
  detectStreamErrorFrame,
  isRecord,
  MAX_TOOL_CALLS,
  openSseResponse,
  parseJsonObjectFrame,
  runSseStream,
  safeNonNegInt,
  type StreamDecoder,
  uniqueWireEntry,
} from './wire.js';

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
    const wellFormed = typeof rawArgs.toWellFormed === 'function' ? rawArgs.toWellFormed() : rawArgs;
    return { _raw: utf8CodepointPrefix(wellFormed, ANTHROPIC_RAW_FALLBACK_BYTES) };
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
  | { kind: 'text' }
  | { kind: 'thinking'; block: Extract<ContentBlock, { type: 'reasoning' }> }
  | { kind: 'redacted_thinking'; block?: Extract<ContentBlock, { type: 'reasoning' }> }
  | {
      kind: 'tool_use';
      id: string;
      name: string;
      initialJson: string;
      partialJson: string;
      sawNonEmptyJsonDelta: boolean;
    }
  | { kind: 'ignored' };

function encodeUserBlocks(message: Extract<ModelMessage, { role: 'user' }>): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  if (message.parts !== undefined && message.parts.length > 0) {
    let sawText = false;
    for (const part of message.parts) {
      if (part.type === 'text') {
        if (part.text.length > 0) {
          sawText = true;
          out.push({ type: 'text', text: part.text });
        }
      } else {
        const img = liveImagePart(part);
        if (img !== null) {
          out.push({
            type: 'image',
            source: {
              type: 'base64',
              media_type: img.mediaType,
              data: img.data,
            },
          });
        }
      }
    }
    if (!sawText && message.content.length > 0) {
      out.unshift({ type: 'text', text: message.content });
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

function encodeToolResultBlock(
  message: Extract<ModelMessage, { role: 'tool' }>,
  toolIdMap: ReadonlyMap<string, string>,
): Record<string, unknown> {
  let content: string | Array<Record<string, unknown>> = message.content;
  if (hasLiveImagePart(message.parts)) {
    const blocks: Array<Record<string, unknown>> = [];
    let includedText = false;
    for (const part of message.parts!) {
      if (part.type === 'text') {
        if (part.text.length > 0) {
          includedText = true;
          blocks.push({ type: 'text', text: part.text });
        }
      } else {
        const img = liveImagePart(part);
        if (img !== null) {
          blocks.push({
            type: 'image',
            source: {
              type: 'base64',
              media_type: img.mediaType,
              data: img.data,
            },
          });
        }
      }
    }
    if (!includedText && message.content.length > 0) {
      blocks.unshift({ type: 'text', text: message.content });
    }
    content = blocks;
  }
  return {
    type: 'tool_result',
    tool_use_id: mapToolCallId(message.callId, toolIdMap),
    content,
    ...(isErrorToolReceipt(message) ? { is_error: true } : {}),
  };
}

function encodeAssistantBlocks(
  message: Extract<ModelMessage, { role: 'assistant' }>,
  toolIdMap: ReadonlyMap<string, string>,
  activeModelKey?: string,
  activeModelBindingHash?: string,
): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  let emittedText = false;
  const sameOriginModel = isSameOriginModel(message, activeModelKey, activeModelBindingHash);

  for (const block of message.blocks ?? []) {
    if (block.type === 'reasoning') {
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
      id: mapToolCallId(call.id, toolIdMap),
      name: call.name,
      input: parseToolUseInput(call.arguments),
    });
  }

  return out;
}

function appendUserBlocks(target: Array<Record<string, unknown>>, incoming: readonly Record<string, unknown>[]): void {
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
  activeModelBindingHash?: string,
): Record<string, unknown> {
  const resolvedModelKey = activeModelKey ?? payload.activeModelKey;
  const resolvedBindingHash = activeModelBindingHash ?? payload.activeModelBindingHash;
  const systemTexts: string[] = [];
  const wireMessages: AnthropicWireMessage[] = [];
  const emittedAsstSigned: boolean[] = [];

  const { durableMessages, trailingNotices } = stripTrailingLayer7Notices(payload.messages);
  const toolIdMap = buildProtocolToolIdMap(durableMessages, 'anthropic-messages');
  const syntheticCalls = new Map<string, SyntheticCallEntry>();

  const pushUserBlocks = (blocks: readonly Record<string, unknown>[]): void => {
    if (blocks.length === 0) return;
    const prev = wireMessages.at(-1);
    if (prev !== undefined && prev.role === 'user') {
      appendUserBlocks(prev.content, blocks);
      return;
    }
    wireMessages.push({ role: 'user', content: [...blocks] });
    emittedAsstSigned.push(true);
  };

  const pushAssistantBlocks = (blocks: readonly Record<string, unknown>[]): void => {
    if (blocks.length === 0) return;
    const prev = wireMessages.at(-1);
    if (prev !== undefined && prev.role === 'assistant') {
      const stripped = blocks.filter(b => b.type !== 'thinking' && b.type !== 'redacted_thinking');
      if (stripped.length > 0) {
        prev.content.push(...stripped);
      }
      emittedAsstSigned[emittedAsstSigned.length - 1] = false;
      return;
    }
    wireMessages.push({ role: 'assistant', content: [...blocks] });
    emittedAsstSigned.push(startsWithSignedThinkingBlock(blocks));
  };

  for (const message of durableMessages) {
    if (message.role === 'system') {
      if (message.content.length > 0) systemTexts.push(message.content);
      continue;
    }
    if (message.role === 'user') {
      pushUserBlocks(encodeUserBlocks(message));
      continue;
    }
    if (message.role === 'tool') {
      const projected = resolveSyntheticToolProjection(message, syntheticCalls);
      if (projected !== null) {
        const blocks: Array<Record<string, unknown>> = [];
        for (const part of projected.parts) {
          if (part.type === 'text') {
            if (part.text.length > 0) blocks.push({ type: 'text', text: part.text });
          } else {
            blocks.push({
              type: 'image',
              source: {
                type: 'base64',
                media_type: part.image.mediaType,
                data: part.image.data,
              },
            });
          }
        }
        if (blocks.length > 0) {
          pushUserBlocks(blocks);
        } else if (projected.text.length > 0) {
          pushUserBlocks([{ type: 'text', text: projected.text }]);
        }
        continue;
      }
      pushUserBlocks([encodeToolResultBlock(message, toolIdMap)]);
      continue;
    }
    if (message.role === 'assistant') {
      if (message.synthetic === true && message.toolCalls !== undefined && message.toolCalls.length > 0) {
        recordSyntheticCalls(message.toolCalls, syntheticCalls);
        const text = extractAssistantText(message);
        if (text.length > 0) {
          pushAssistantBlocks([{ type: 'text', text }]);
        }
        continue;
      }
      if (message.synthetic !== true) {
        clearRealToolCalls(message.toolCalls, syntheticCalls);
      }
      const blocks = encodeAssistantBlocks(message, toolIdMap, resolvedModelKey, resolvedBindingHash);
      pushAssistantBlocks(blocks);
    }
  }

  if (wireMessages.length === 0 || wireMessages[0]!.role !== 'user') {
    wireMessages.unshift({
      role: 'user',
      content: [{ type: 'text', text: '[Conversation context]' }],
    });
    emittedAsstSigned.unshift(true);
  }

  let lastPureUserIdx = -1;
  for (let i = wireMessages.length - 1; i >= 0; i -= 1) {
    const msg = wireMessages[i]!;
    if (
      msg.role === 'user'
      && msg.content.length > 0
      && !msg.content.some(b => b.type === 'tool_result')
    ) {
      lastPureUserIdx = i;
      break;
    }
  }
  let hasUnsignedTailAssistant = false;
  for (let j = lastPureUserIdx + 1; j < wireMessages.length; j += 1) {
    if (wireMessages[j]!.role === 'assistant' && emittedAsstSigned[j] === false) {
      hasUnsignedTailAssistant = true;
      break;
    }
  }

  // Breakpoint 1: last tool definition
  const tools = payload.tools && payload.tools.length > 0
    ? payload.tools.map((tool, index) => ({
        name: tool.name,
        description: tool.description,
        input_schema: tool.parameters,
        ...(index === payload.tools!.length - 1 ? { cache_control: EPHEMERAL_CACHE } : {}),
      }))
    : undefined;

  // Breakpoint 2: primary static `system[0]` block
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

  // Breakpoint 3: last cacheable block of the second-to-last durable message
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

  for (const notice of trailingNotices) {
    pushUserBlocks([{ type: 'text', text: notice }]);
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

function mapAnthropicStopReason(rawReason: unknown): ModelResult['stop'] | undefined {
  if (rawReason === undefined || rawReason === null || rawReason === '') return undefined;
  if (typeof rawReason !== 'string') throw new ModelError('unsupported-finish-reason', false, 0);
  if (
    rawReason === 'end_turn'
    || rawReason === 'stop_sequence'
    || rawReason === 'pause_turn'
    || rawReason === 'stop'
  ) {
    return 'stop';
  }
  if (rawReason === 'tool_use' || rawReason === 'tool_calls') return 'tools';
  if (rawReason === 'max_tokens' || rawReason === 'length') return 'length';
  if (rawReason === 'model_context_window_exceeded') {
    throw new ModelError('context-overflow', false, 0);
  }
  if (rawReason === 'refusal') {
    throw new ModelError('model-error', false, 0, { upstream: { type: 'refusal' } });
  }
  throw new ModelError('unsupported-finish-reason', false, 0);
}

export type AnthropicStreamDecoderOptions = {
  readonly semanticLimit: number;
  readonly toolChoice?: 'auto' | 'none';
};

/** Pure synchronous Anthropic Messages SSE state-machine decoder.
 *  Defers unique final `result` emission until EOF `finish()`. */
export class AnthropicStreamDecoder implements StreamDecoder {
  private readonly semanticLimit: number;
  private readonly toolChoice?: 'auto' | 'none';
  private semantic = 0;
  private text = '';
  private readonly blocks: ContentBlock[] = [];
  private readonly activeBlocks = new Map<number, ActiveAnthropicBlock>();
  private readonly completedToolCalls = new Map<number, ModelToolCall>();
  private toolUseCount = 0;

  private readonly usageAcc = new AnthropicUsageAccumulator();
  private tally: UsageTally = emptyUsageTally();
  private finishReason: ModelResult['stop'] | undefined = undefined;
  private stopped = false;
  private pendingResult: Extract<ModelEvent, { type: 'result' }> | undefined = undefined;

  constructor(options: AnthropicStreamDecoderOptions) {
    this.semanticLimit = options.semanticLimit;
    this.toolChoice = options.toolChoice;
  }

  private appendText(value: string): void {
    if (!value) return;
    const last = this.blocks.at(-1);
    if (last?.type === 'text') last.text += value;
    else this.blocks.push({ type: 'text', text: value });
  }

  private closeBlock(idx: number, active: ActiveAnthropicBlock): void {
    if (active.kind === 'tool_use') {
      const rawJson = active.sawNonEmptyJsonDelta ? active.partialJson : active.initialJson;
      this.completedToolCalls.set(idx, {
        id: active.id,
        name: active.name,
        arguments: rawJson.trim() === '' ? '{}' : rawJson,
      });
    }
  }

  *push(sse: SseEvent): Generator<ModelEvent, void, void> {
    const trimmed = sse.data.trim();
    if (trimmed === '' || trimmed === '[DONE]') return;

    const raw = parseJsonObjectFrame(sse.data);
    const sseEv = sse.event?.trim();
    const eventType = typeof raw.type === 'string' && raw.type !== '' ? raw.type : sseEv;

    if (eventType === 'ping') return;
    if (this.stopped) throw invalidStreamError('unexpected-post-terminal-output');

    const errFrame = detectStreamErrorFrame(raw, eventType === 'error');
    if (errFrame !== undefined) throw new DecoderStreamError(errFrame);

    if (eventType === 'message_start') {
      if (raw.message === undefined || raw.message === null) return;
      if (!isRecord(raw.message)) throw invalidStreamError('invalid-content-block');
      if (raw.message.usage !== undefined && raw.message.usage !== null) {
        const normalized = this.usageAcc.update(raw.message.usage);
        if (hasUsageFields(normalized)) {
          const folded = foldUsage(this.tally, normalized, false);
          this.tally = folded.tally;
          yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: [] };
        }
      }
      return;
    }

    if (eventType === 'content_block_start') {
      const idx = safeNonNegInt(raw.index);
      const cb = raw.content_block;
      if (idx === undefined || !isRecord(cb)) {
        throw invalidStreamError('invalid-content-block');
      }

      if (cb.type === 'text') {
        if (cb.text !== undefined && cb.text !== null && typeof cb.text !== 'string') {
          throw invalidStreamError('invalid-content-block');
        }
        const initial = typeof cb.text === 'string' ? cb.text : '';
        this.activeBlocks.set(idx, { kind: 'text' });
        if (initial.length > 0) {
          this.semantic = countSemantic(this.semantic, initial, this.semanticLimit);
          this.text += initial;
          this.appendText(initial);
          yield { type: 'delta', kind: 'text', text: initial };
        }
      } else if (cb.type === 'thinking') {
        if (cb.thinking !== undefined && cb.thinking !== null && typeof cb.thinking !== 'string') {
          throw invalidStreamError('invalid-content-block');
        }
        if (cb.signature !== undefined && cb.signature !== null && typeof cb.signature !== 'string') {
          throw invalidStreamError('invalid-content-block');
        }
        const initial = typeof cb.thinking === 'string' ? cb.thinking : '';
        const initialSig = typeof cb.signature === 'string' && cb.signature !== '' ? cb.signature : undefined;
        if (initial.length > 0) this.semantic = countSemantic(this.semantic, initial, this.semanticLimit);
        if (initialSig !== undefined) this.semantic = countSemantic(this.semantic, initialSig, this.semanticLimit);
        const block: Extract<ContentBlock, { type: 'reasoning' }> = {
          type: 'reasoning',
          text: initial,
          ...(initialSig !== undefined ? { signature: initialSig } : {}),
        };
        this.blocks.push(block);
        this.activeBlocks.set(idx, { kind: 'thinking', block });
        if (initial.length > 0) {
          yield { type: 'delta', kind: 'reasoning', text: initial };
        }
      } else if (cb.type === 'redacted_thinking') {
        if (cb.data !== undefined && cb.data !== null && typeof cb.data !== 'string') {
          throw invalidStreamError('invalid-content-block');
        }
        if (typeof cb.data === 'string' && cb.data.length > 0) {
          this.semantic = countSemantic(this.semantic, cb.data, this.semanticLimit);
          const block: Extract<ContentBlock, { type: 'reasoning' }> = {
            type: 'reasoning',
            text: '',
            redactedData: cb.data,
          };
          this.blocks.push(block);
          this.activeBlocks.set(idx, { kind: 'redacted_thinking', block });
        } else {
          // Do not emit empty `redactedData` blocks (L2 `attempt` rejects empty strings).
          this.activeBlocks.set(idx, { kind: 'redacted_thinking' });
        }
      } else if (cb.type === 'tool_use') {
        if (this.toolUseCount >= MAX_TOOL_CALLS) {
          throw invalidStreamError('tool-call-limit');
        }
        if (cb.id !== undefined && cb.id !== null && typeof cb.id !== 'string') {
          throw invalidStreamError('invalid-tool-call');
        }
        if (cb.name !== undefined && cb.name !== null && typeof cb.name !== 'string') {
          throw invalidStreamError('invalid-tool-call');
        }
        if (cb.input !== undefined && cb.input !== null && !isRecord(cb.input)) {
          throw invalidStreamError('invalid-tool-call');
        }
        this.toolUseCount += 1;
        const initialJson = isRecord(cb.input) && Object.keys(cb.input).length > 0
          ? JSON.stringify(cb.input)
          : '';
        if (initialJson.length > 0) this.semantic = countSemantic(this.semantic, initialJson, this.semanticLimit);
        this.activeBlocks.set(idx, {
          kind: 'tool_use',
          id: typeof cb.id === 'string' ? cb.id : '',
          name: typeof cb.name === 'string' ? cb.name : '',
          initialJson,
          partialJson: '',
          sawNonEmptyJsonDelta: false,
        });
      } else {
        // Register unknown content_block types (e.g. `server_tool_use`, `web_search_tool_result`) as ignored slots.
        this.activeBlocks.set(idx, { kind: 'ignored' });
      }
      return;
    }

    if (eventType === 'content_block_delta') {
      const idx = safeNonNegInt(raw.index);
      if (idx === undefined) throw invalidStreamError('invalid-content-block');
      const active = this.activeBlocks.get(idx);
      if (active === undefined) throw invalidStreamError('invalid-content-block');
      if (active.kind === 'ignored') return;

      if (raw.delta === undefined || raw.delta === null) return;
      if (!isRecord(raw.delta)) throw invalidStreamError('invalid-content-block');
      const delta = raw.delta;

      if (delta.type === 'text_delta') {
        if (active.kind !== 'text') throw invalidStreamError('invalid-content-block');
        if (delta.text === undefined || delta.text === null) return;
        if (typeof delta.text !== 'string') throw invalidStreamError('invalid-content-block');
        if (delta.text.length > 0) {
          this.semantic = countSemantic(this.semantic, delta.text, this.semanticLimit);
          this.text += delta.text;
          this.appendText(delta.text);
          yield { type: 'delta', kind: 'text', text: delta.text };
        }
      } else if (delta.type === 'thinking_delta') {
        if (active.kind !== 'thinking') throw invalidStreamError('invalid-content-block');
        if (delta.thinking === undefined || delta.thinking === null) return;
        if (typeof delta.thinking !== 'string') throw invalidStreamError('invalid-content-block');
        if (delta.thinking.length > 0) {
          this.semantic = countSemantic(this.semantic, delta.thinking, this.semanticLimit);
          active.block.text += delta.thinking;
          yield { type: 'delta', kind: 'reasoning', text: delta.thinking };
        }
      } else if (delta.type === 'signature_delta') {
        if (active.kind !== 'thinking') throw invalidStreamError('invalid-content-block');
        if (delta.signature === undefined || delta.signature === null) return;
        if (typeof delta.signature !== 'string') throw invalidStreamError('invalid-content-block');
        if (delta.signature.length > 0) {
          this.semantic = countSemantic(this.semantic, delta.signature, this.semanticLimit);
          active.block.signature = (active.block.signature ?? '') + delta.signature;
        }
      } else if (delta.type === 'input_json_delta') {
        if (active.kind !== 'tool_use') throw invalidStreamError('invalid-content-block');
        if (delta.partial_json === undefined || delta.partial_json === null) return;
        if (typeof delta.partial_json !== 'string') throw invalidStreamError('invalid-tool-call');
        if (delta.partial_json.length > 0) {
          this.semantic = countSemantic(this.semantic, delta.partial_json, this.semanticLimit);
          active.sawNonEmptyJsonDelta = true;
          active.partialJson += delta.partial_json;
        }
      }
      // Unknown delta.type (e.g. `citations_delta`) is silently ignored.
      return;
    }

    if (eventType === 'content_block_stop') {
      const idx = safeNonNegInt(raw.index);
      if (idx === undefined) throw invalidStreamError('invalid-content-block');
      const active = this.activeBlocks.get(idx);
      if (active !== undefined) {
        this.activeBlocks.delete(idx);
        this.closeBlock(idx, active);
      }
      return;
    }

    if (eventType === 'message_delta') {
      if (raw.usage !== undefined && raw.usage !== null) {
        const normalized = this.usageAcc.update(raw.usage);
        if (hasUsageFields(normalized)) {
          const folded = foldUsage(this.tally, normalized, false);
          this.tally = folded.tally;
          yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: [] };
        }
      }
      if (raw.delta !== undefined && raw.delta !== null) {
        if (!isRecord(raw.delta)) throw invalidStreamError('invalid-delta');
        const mapped = mapAnthropicStopReason(raw.delta.stop_reason);
        if (mapped !== undefined) {
          this.finishReason = mapped;
        }
      }
      return;
    }

    if (eventType === 'message_stop') {
      // Flush all unclosed blocks in ascending index order.
      const remainingIndices = [...this.activeBlocks.keys()].sort((a, b) => a - b);
      for (const idx of remainingIndices) {
        const active = this.activeBlocks.get(idx)!;
        this.closeBlock(idx, active);
      }
      this.activeBlocks.clear();

      const latestUsage = this.usageAcc.current();
      if (hasUsageFields(latestUsage)) {
        const confirmed = foldUsage(this.tally, latestUsage, true);
        this.tally = confirmed.tally;
        yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: confirmed.finalFields };
      }

      // 1. Check `toolChoice === 'none'` BEFORE `length` truncation discard
      if (this.toolChoice === 'none' && this.completedToolCalls.size > 0) {
        throw invalidStreamError('disallowed-tool-call');
      }

      // 2. Default stop_reason when omitted
      let stop: ModelResult['stop'] = this.finishReason ?? (this.completedToolCalls.size > 0 ? 'tools' : 'stop');

      // 3. `length` clears partial/unclosed tool calls
      let sortedCalls: ModelToolCall[];
      if (stop === 'length') {
        sortedCalls = [];
      } else {
        sortedCalls = [...this.completedToolCalls.entries()]
          .sort(([a], [b]) => a - b)
          .map(([, call]) => call);
        const seenIds = new Set<string>();
        for (const call of sortedCalls) {
          if (!call.id || !call.name) throw invalidStreamError('incomplete-tool-call');
          if (seenIds.has(call.id)) throw invalidStreamError('duplicate-tool-id');
          seenIds.add(call.id);
        }
        if (stop === 'stop' && sortedCalls.length > 0) {
          stop = 'tools';
        }
        if (stop === 'tools' && sortedCalls.length === 0) {
          throw invalidStreamError('empty-tool-stop');
        }
      }

      const hasUsage = hasUsageFields(this.tally.usage);
      this.pendingResult = {
        type: 'result',
        text: this.text,
        ...(this.blocks.length > 0 ? { blocks: this.blocks } : {}),
        stop,
        ...(sortedCalls.length > 0 ? { toolCalls: sortedCalls } : {}),
        ...(hasUsage ? { usage: { ...this.tally.usage }, finalFields: [...this.tally.final] } : {}),
      };
      this.stopped = true;
    }
  }

  finish(): Extract<ModelEvent, { type: 'result' }> {
    if (!this.stopped || this.pendingResult === undefined) {
      throw new DecoderIncompleteStreamError();
    }
    return this.pendingResult;
  }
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
  const activeModelKey = payload.activeModelKey ?? `${provider.id}/${selected?.id ?? payload.model}`;
  const activeModelBindingHash = payload.activeModelBindingHash;
  const { semantic: semanticLimit, transport: transportLimit } = ceilings(selected, payload);

  const url = provider.baseUrl === undefined
    ? new URL(provider.endpoint.url)
    : new URL('messages', provider.baseUrl.replace(/\/?$/, '/'));
  for (const [name, value] of Object.entries(provider.endpoint?.query ?? {})) {
    url.searchParams.append(name, value);
  }

  const configuredHeaders = Object.entries(provider.endpoint?.headers ?? {});
  const hasAnthropicVersion = configuredHeaders.some(([name]) => name.toLowerCase() === 'anthropic-version');

  const { response, started } = await openSseResponse({
    url,
    signal,
    proxyConfig,
    onTransportConfirmed: request.onTransportConfirmed,
    headers: [
      ...configuredHeaders,
      ...(hasAnthropicVersion ? [] : [['anthropic-version', DEFAULT_ANTHROPIC_VERSION] as [string, string]]),
      ['content-type', 'application/json'],
      ['accept', 'text/event-stream'],
      provider.auth.scheme === 'bearer'
        ? ['authorization', `Bearer ${secret}`]
        : [provider.auth.header ?? 'x-api-key', secret],
    ],
    body: JSON.stringify(wireAnthropicMessagesInput(payload, selected, activeModelKey, activeModelBindingHash)),
  });

  const decoder = new AnthropicStreamDecoder({
    semanticLimit,
    toolChoice: payload.toolChoice,
  });
  yield* runSseStream(response, transportLimit, decoder, signal, started);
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
