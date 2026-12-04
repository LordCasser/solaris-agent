/** Built-in OpenAI-compatible Chat Completions (`POST /chat/completions`) streaming adapter.
 *
 *  Cleanly separates request encoding (`wireInput`), static input token estimation
 *  (`estimateInputTokens`), pure synchronous stream state machine (`ChatStreamDecoder`),
 *  and thin HTTP/SSE wrapper (`streamChatCompletions` / `chatCompletions`). */
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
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
  sanitizeWireToolArguments,
  stripTrailingLayer7Notices,
  type SyntheticCallEntry,
} from './projection.js';
import type { NormalizedProxyConfig } from './proxy.js';
import type { SseEvent } from './sse.js';
import {
  invalidStreamError,
  MAX_RETRY_AFTER_MS,
  parseRetryAfterMs,
} from './transportDiagnostics.js';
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
} from './types.js';
import {
  emptyUsageTally,
  foldUsage,
  hasUsageFields,
  normalizeChatUsage,
  type UsageTally,
} from './usage.js';
import {
  boundedBody,
  ceilings,
  countSemantic,
  DecoderIncompleteStreamError,
  DecoderStreamError,
  detectStreamErrorFrame,
  eventStreamType,
  FRAME_LIMIT,
  httpResponseError,
  incompleteStreamError,
  isRecord,
  MAX_TOOL_CALLS,
  mergeToolIdentity,
  nonSseError,
  openSseResponse,
  parseJsonObjectFrame,
  responseError,
  runSseStream,
  safeNonNegInt,
  streamError,
  type StreamDecoder,
  uniqueWireEntry,
} from './wire.js';

// Thin compatibility re-exports for existing internal callers and tests.
export {
  boundedBody,
  ceilings,
  countSemantic,
  eventStreamType,
  foldUsage,
  FRAME_LIMIT,
  httpResponseError,
  incompleteStreamError,
  isRecord,
  MAX_RETRY_AFTER_MS,
  nonSseError,
  parseRetryAfterMs,
  responseError,
  streamError,
  uniqueWireEntry,
  type UsageTally,
};

type PartialToolCall = { id: string; name: string; arguments: string };

function chatUserContentParts(message: Extract<ModelMessage, { role: 'user' }>): string | Array<Record<string, unknown>> {
  if (!hasLiveImagePart(message.parts)) return message.content;
  const out: Array<Record<string, unknown>> = [];
  let sawText = false;
  for (const part of message.parts!) {
    if (part.type === 'text') {
      if (part.text.length > 0) {
        sawText = true;
        out.push({ type: 'text', text: part.text });
      }
    } else {
      const img = liveImagePart(part);
      if (img !== null) {
        out.push({
          type: 'image_url',
          image_url: { url: `data:${img.mediaType};base64,${img.data}` },
        });
      }
    }
  }
  if (!sawText && message.content.length > 0) {
    out.unshift({ type: 'text', text: message.content });
  }
  return out.length > 0 ? out : message.content;
}

function pushUserText(messages: Array<Record<string, unknown>>, text: string): void {
  const last = messages.at(-1);
  if (last !== undefined && last.role === 'user') {
    if (typeof last.content === 'string') {
      if (last.content.length > 0 && text.length > 0) {
        last.content = `${last.content}\n\n${text}`;
      } else if (text.length > 0) {
        last.content = text;
      }
    } else if (Array.isArray(last.content)) {
      if (text.length > 0) {
        last.content.push({ type: 'text', text });
      }
    }
    return;
  }
  messages.push({ role: 'user', content: text });
}

function pushUserBlocks(messages: Array<Record<string, unknown>>, blocks: readonly Record<string, unknown>[]): void {
  if (blocks.length === 0) return;
  const last = messages.at(-1);
  if (last !== undefined && last.role === 'user') {
    if (typeof last.content === 'string') {
      const upgraded: Array<Record<string, unknown>> = [];
      if (last.content.length > 0) upgraded.push({ type: 'text', text: last.content });
      upgraded.push(...blocks);
      last.content = upgraded;
    } else if (Array.isArray(last.content)) {
      last.content.push(...blocks);
    }
    return;
  }
  messages.push({ role: 'user', content: [...blocks] });
}

function pushChatAssistant(
  messages: Array<Record<string, unknown>>,
  content: string,
  reasoningContent?: string,
): void {
  const last = messages.at(-1);
  if (last !== undefined && last.role === 'assistant' && last.tool_calls === undefined) {
    const prevContent = typeof last.content === 'string' ? last.content : '';
    last.content = prevContent.length > 0 && content.length > 0
      ? `${prevContent}\n\n${content}`
      : prevContent.length > 0
        ? prevContent
        : content;
    if (reasoningContent !== undefined) {
      const prevReasoning = typeof last.reasoning_content === 'string' ? last.reasoning_content : undefined;
      if (prevReasoning !== undefined && prevReasoning.length > 0 && reasoningContent.length > 0) {
        last.reasoning_content = `${prevReasoning}\n\n${reasoningContent}`;
      } else if ((prevReasoning === undefined || prevReasoning.length === 0) && reasoningContent.length > 0) {
        last.reasoning_content = reasoningContent;
      }
    }
    return;
  }
  messages.push({
    role: 'assistant',
    content,
    ...(reasoningContent === undefined ? {} : { reasoning_content: reasoningContent }),
  });
}

function formatChatToolOmittedImages(message: Extract<ModelMessage, { role: 'tool' }>): string {
  if (message.parts === undefined || message.parts.length === 0) return message.content;
  const imageParts = message.parts.filter(
    (part): part is Extract<ModelMessagePart, { type: 'image' }> => part.type === 'image',
  );
  if (imageParts.length === 0 || message.content.includes('[Image omitted')) {
    return message.content;
  }
  const omittedLines = imageParts.map(part => {
    const byteCount = part.bytes ?? (typeof part.data === 'string' ? Buffer.from(part.data, 'base64').length : 0);
    const ref = part.artifactRef ?? part.sha256 ?? 'inline';
    return `[Image omitted in chat-completions tool result: mediaType=${part.mediaType}, bytes=${byteCount}, ref=${ref}]`;
  });
  return message.content.length > 0
    ? `${message.content}\n${omittedLines.join('\n')}`
    : omittedLines.join('\n');
}

export function wireInput(
  payload: ModelPayload,
  activeModelKey?: string,
  activeModelBindingHash?: string,
) {
  const resolvedModelKey = activeModelKey ?? payload.activeModelKey;
  const resolvedBindingHash = activeModelBindingHash ?? payload.activeModelBindingHash;
  const messages: Array<Record<string, unknown>> = [];
  const { durableMessages, trailingNotices } = stripTrailingLayer7Notices(payload.messages);
  const toolIdMap = buildProtocolToolIdMap(durableMessages, 'chat-completions');
  const syntheticCalls = new Map<string, SyntheticCallEntry>();

  for (const message of durableMessages) {
    if (message.role === 'system') {
      messages.push({ role: 'system', content: message.content });
      continue;
    }

    if (message.role === 'user') {
      const encoded = chatUserContentParts(message);
      if (typeof encoded === 'string') {
        pushUserText(messages, encoded);
      } else {
        pushUserBlocks(messages, encoded);
      }
      continue;
    }

    if (message.role === 'tool') {
      const projected = resolveSyntheticToolProjection(message, syntheticCalls);
      if (projected !== null) {
        if (projected.liveImages.length === 0) {
          pushUserText(messages, projected.text);
        } else {
          const blocks: Array<Record<string, unknown>> = [];
          for (const part of projected.parts) {
            if (part.type === 'text') {
              if (part.text.length > 0) blocks.push({ type: 'text', text: part.text });
            } else {
              blocks.push({
                type: 'image_url',
                image_url: { url: `data:${part.image.mediaType};base64,${part.image.data}` },
              });
            }
          }
          if (blocks.length > 0) {
            pushUserBlocks(messages, blocks);
          } else {
            pushUserText(messages, projected.text);
          }
        }
        continue;
      }
      messages.push({
        role: 'tool',
        tool_call_id: mapToolCallId(message.callId, toolIdMap),
        content: formatChatToolOmittedImages(message),
      });
      continue;
    }

    if (message.role === 'assistant') {
      if (message.synthetic === true) {
        if (message.toolCalls !== undefined && message.toolCalls.length > 0) {
          recordSyntheticCalls(message.toolCalls, syntheticCalls);
          const text = extractAssistantText(message);
          if (text.length > 0) {
            pushChatAssistant(messages, text, undefined);
          }
          continue;
        }
        const synthText = extractAssistantText(message);
        if (synthText.length > 0) {
          pushChatAssistant(messages, synthText, undefined);
        }
        continue;
      }

      clearRealToolCalls(message.toolCalls, syntheticCalls);
      const text = extractAssistantText(message);
      const sameOrigin = isSameOriginModel(message, resolvedModelKey, resolvedBindingHash);
      const hasReasoning = sameOrigin && message.blocks?.some(block => block.type === 'reasoning') === true;
      const rawReasoning = hasReasoning
        ? message.blocks!.filter(block => block.type === 'reasoning').map(block => block.text).join('')
        : undefined;
      const reasoningContent = rawReasoning !== undefined && rawReasoning.length > 0 ? rawReasoning : undefined;

      if (message.toolCalls !== undefined && message.toolCalls.length > 0) {
        messages.push({
          role: 'assistant',
          content: text,
          ...(reasoningContent === undefined ? {} : { reasoning_content: reasoningContent }),
          tool_calls: message.toolCalls.map(call => ({
            id: mapToolCallId(call.id, toolIdMap),
            type: 'function',
            function: { name: call.name, arguments: sanitizeWireToolArguments(call.arguments) },
          })),
        });
        continue;
      }
      if (text.length === 0 && reasoningContent === undefined) {
        continue;
      }
      pushChatAssistant(messages, text, reasoningContent);
    }
  }

  for (const notice of trailingNotices) {
    pushUserText(messages, notice);
  }

  const tools = payload.tools?.map(tool => ({
    type: 'function',
    function: { name: tool.name, description: tool.description, parameters: tool.parameters },
  }));
  return {
    messages,
    ...(tools ? { tools } : {}),
    ...(payload.toolChoice !== undefined ? { tool_choice: payload.toolChoice } : {}),
    ...(payload.responseFormat !== undefined
      ? {
          response_format: {
            type: 'json_schema',
            json_schema: {
              name: payload.responseFormat.name,
              schema: payload.responseFormat.schema,
              strict: true,
            },
          },
        }
      : {}),
    ...(payload.effort !== undefined ? { reasoning_effort: payload.effort } : {}),
  };
}

/** Estimate visual tokens of one image content part using standard 512x512 tile accounting. */
export function estimateImagePartTokens(width?: number, height?: number): number {
  if (
    typeof width === 'number'
    && Number.isFinite(width)
    && width > 0
    && typeof height === 'number'
    && Number.isFinite(height)
    && height > 0
  ) {
    const tiles = Math.ceil(width / 512) * Math.ceil(height / 512);
    return Math.min(2560, Math.max(255, tiles * 170 + 85));
  }
  return 1600;
}

export function estimateInputTokens(payload: ModelPayload): number {
  let imageTokens = 0;
  let sawLiveImage = false;
  for (const msg of payload.messages) {
    if ((msg.role === 'user' || msg.role === 'tool') && hasLiveImagePart(msg.parts)) {
      sawLiveImage = true;
      for (const part of msg.parts!) {
        const img = liveImagePart(part);
        if (img !== null) {
          imageTokens += estimateImagePartTokens(img.width, img.height);
        }
      }
    }
  }
  if (!sawLiveImage) {
    return Math.ceil(Buffer.byteLength(JSON.stringify(wireInput(payload)), 'utf8') / 3);
  }
  const strippedMessages: ModelMessage[] = payload.messages.map(msg => {
    if ((msg.role === 'user' || msg.role === 'tool') && hasLiveImagePart(msg.parts)) {
      const { parts: _parts, ...rest } = msg;
      return rest as ModelMessage;
    }
    return msg;
  });
  const textTokens = Math.ceil(
    Buffer.byteLength(JSON.stringify(wireInput({ ...payload, messages: strippedMessages })), 'utf8') / 3,
  );
  return textTokens + imageTokens;
}

function mapChatFinishReason(rawReason: unknown): ModelResult['stop'] | undefined {
  if (rawReason === undefined || rawReason === null || rawReason === '') return undefined;
  if (typeof rawReason !== 'string') throw new ModelError('unsupported-finish-reason', false, 0);
  if (rawReason === 'stop' || rawReason === 'end_turn' || rawReason === 'stop_sequence') return 'stop';
  if (rawReason === 'tool_calls' || rawReason === 'function_call' || rawReason === 'tool_use') return 'tools';
  if (rawReason === 'length' || rawReason === 'max_tokens') return 'length';
  if (rawReason === 'refusal') {
    throw new ModelError('model-error', false, 0, { upstream: { type: 'refusal' } });
  }
  throw new ModelError('unsupported-finish-reason', false, 0);
}

type ContentOutput = { readonly kind: 'reasoning' | 'text'; readonly text: string };

function extractChatContentOutputs(rawContent: unknown): ContentOutput[] {
  if (rawContent === undefined || rawContent === null) return [];
  if (typeof rawContent === 'string') {
    return rawContent.length > 0 ? [{ kind: 'text', text: rawContent }] : [];
  }
  if (!Array.isArray(rawContent)) {
    throw invalidStreamError('invalid-delta');
  }
  const out: ContentOutput[] = [];
  for (const part of rawContent) {
    if (!isRecord(part)) throw invalidStreamError('invalid-delta');
    if (part.type === 'thinking' || part.type === 'reasoning') {
      if (part.thinking !== undefined && part.thinking !== null) {
        if (typeof part.thinking === 'string') {
          if (part.thinking.length > 0) out.push({ kind: 'reasoning', text: part.thinking });
        } else if (Array.isArray(part.thinking)) {
          for (const sub of part.thinking) {
            if (!isRecord(sub)) throw invalidStreamError('invalid-delta');
            if (sub.text !== undefined && sub.text !== null) {
              if (typeof sub.text !== 'string') throw invalidStreamError('invalid-delta');
              if (sub.text.length > 0) out.push({ kind: 'reasoning', text: sub.text });
            }
          }
        } else {
          throw invalidStreamError('invalid-delta');
        }
      } else if (part.text !== undefined && part.text !== null) {
        if (typeof part.text !== 'string') throw invalidStreamError('invalid-delta');
        if (part.text.length > 0) out.push({ kind: 'reasoning', text: part.text });
      }
    } else if (part.type === 'text') {
      if (part.text !== undefined && part.text !== null) {
        if (typeof part.text !== 'string') throw invalidStreamError('invalid-delta');
        if (part.text.length > 0) out.push({ kind: 'text', text: part.text });
      }
    }
    // Unknown part.type is ignored.
  }
  return out;
}

type ValidatedToolCallFragment = {
  readonly explicitIndex: number | undefined;
  readonly id: string | undefined;
  readonly name: string | undefined;
  readonly arguments: string | undefined;
};

function parseChatToolCalls(rawToolCalls: unknown): ValidatedToolCallFragment[] {
  if (rawToolCalls === undefined || rawToolCalls === null) return [];
  if (!Array.isArray(rawToolCalls)) throw invalidStreamError('invalid-tool-call');
  const out: ValidatedToolCallFragment[] = [];
  for (const item of rawToolCalls) {
    if (!isRecord(item)) throw invalidStreamError('invalid-tool-call');

    let explicitIndex: number | undefined;
    if (item.index !== undefined && item.index !== null) {
      explicitIndex = safeNonNegInt(item.index);
      if (explicitIndex === undefined) throw invalidStreamError('invalid-tool-call');
    }

    if (
      item.type !== undefined
      && item.type !== null
      && item.type !== ''
      && item.type !== 'function'
    ) {
      throw invalidStreamError('invalid-tool-call');
    }

    let id: string | undefined;
    if (item.id !== undefined && item.id !== null) {
      if (typeof item.id !== 'string') throw invalidStreamError('invalid-tool-call');
      id = item.id;
    }

    let name: string | undefined;
    let args: string | undefined;
    if (item.function !== undefined && item.function !== null) {
      if (!isRecord(item.function)) throw invalidStreamError('invalid-tool-call');
      if (item.function.name !== undefined && item.function.name !== null) {
        if (typeof item.function.name !== 'string') throw invalidStreamError('invalid-tool-call');
        name = item.function.name;
      }
      if (item.function.arguments !== undefined && item.function.arguments !== null) {
        if (typeof item.function.arguments !== 'string') throw invalidStreamError('invalid-tool-call');
        args = item.function.arguments;
      }
    }

    out.push({ explicitIndex, id, name, arguments: args });
  }
  return out;
}

export type ChatStreamDecoderOptions = {
  readonly semanticLimit: number;
  readonly toolChoice?: 'auto' | 'none';
};

/** Pure synchronous Chat Completions SSE state-machine decoder.
 *  Defers unique final `result` emission until EOF `finish()`. */
export class ChatStreamDecoder implements StreamDecoder {
  private readonly semanticLimit: number;
  private readonly toolChoice?: 'auto' | 'none';
  private semantic = 0;
  private text = '';
  private readonly blocks: ContentBlock[] = [];
  private readonly toolCalls = new Map<number, PartialToolCall>();
  private lastSlot: number | undefined = undefined;
  private nextSlot = 0;
  private finishReason: ModelResult['stop'] | undefined = undefined;
  private done = false;
  private sawLegacyFunctionCall = false;
  private tally: UsageTally = emptyUsageTally();

  constructor(options: ChatStreamDecoderOptions) {
    this.semanticLimit = options.semanticLimit;
    this.toolChoice = options.toolChoice;
  }

  private appendContent(kind: ContentBlock['type'], value: string): void {
    if (!value) return;
    const last = this.blocks.at(-1);
    if (last?.type === kind) last.text += value;
    else this.blocks.push({ type: kind, text: value });
  }

  private resolveToolSlot(fragment: ValidatedToolCallFragment): number {
    if (fragment.explicitIndex !== undefined) {
      return fragment.explicitIndex;
    }
    const incomingId = fragment.id !== undefined && fragment.id !== '' ? fragment.id : undefined;
    const incomingName = fragment.name !== undefined && fragment.name !== '' ? fragment.name : undefined;

    if (incomingId !== undefined) {
      for (const [slot, call] of this.toolCalls) {
        if (call.id === incomingId) return slot;
      }
      return this.nextSlot;
    }

    if (incomingName !== undefined) {
      if (this.lastSlot === undefined) return this.nextSlot;
      const lastCall = this.toolCalls.get(this.lastSlot);
      if (lastCall !== undefined && lastCall.name !== '' && lastCall.name !== incomingName) {
        return this.nextSlot;
      }
    }

    if (this.lastSlot !== undefined) return this.lastSlot;
    return 0;
  }

  private applyToolFragments(fragments: readonly ValidatedToolCallFragment[]): void {
    for (const fragment of fragments) {
      const slot = this.resolveToolSlot(fragment);
      if (!this.toolCalls.has(slot) && this.toolCalls.size >= MAX_TOOL_CALLS) {
        throw invalidStreamError('tool-call-limit');
      }
      const call = this.toolCalls.get(slot) ?? { id: '', name: '', arguments: '' };
      call.id = mergeToolIdentity(call.id, fragment.id);
      call.name = mergeToolIdentity(call.name, fragment.name);
      if (fragment.arguments !== undefined && fragment.arguments.length > 0) {
        this.semantic = countSemantic(this.semantic, fragment.arguments, this.semanticLimit);
        call.arguments += fragment.arguments;
      }
      this.toolCalls.set(slot, call);
      this.lastSlot = slot;
      if (slot < Number.MAX_SAFE_INTEGER) {
        this.nextSlot = Math.max(this.nextSlot, slot + 1);
      }
    }
  }

  *push(sse: SseEvent): Generator<ModelEvent, void, void> {
    const trimmed = sse.data.trim();
    if (trimmed === '') return;

    if (trimmed === '[DONE]') {
      if (this.done) throw invalidStreamError('unexpected-post-terminal-output');
      if (this.finishReason === undefined) throw new DecoderIncompleteStreamError();
      this.done = true;
      return;
    }

    if (this.done) throw invalidStreamError('unexpected-post-terminal-output');

    const raw = parseJsonObjectFrame(sse.data);
    const errFrame = detectStreamErrorFrame(raw, false);
    if (errFrame !== undefined) throw new DecoderStreamError(errFrame);

    // Validate `choices` BEFORE extracting `usage` so malformed choices frames never leak usage events.
    let rawChoices: unknown[];
    if (raw.choices === undefined || raw.choices === null) {
      rawChoices = [];
    } else if (Array.isArray(raw.choices)) {
      rawChoices = raw.choices;
    } else {
      throw invalidStreamError('invalid-choices');
    }

    const validatedChoices: Array<{ readonly choice: Record<string, unknown>; readonly index: number }> = [];
    for (const entry of rawChoices) {
      if (!isRecord(entry)) throw invalidStreamError('invalid-choices');
      let idx = 0;
      if (entry.index !== undefined && entry.index !== null) {
        const parsedIdx = safeNonNegInt(entry.index);
        if (parsedIdx === undefined) throw invalidStreamError('invalid-choices');
        idx = parsedIdx;
      }
      validatedChoices.push({ choice: entry, index: idx });
    }

    const usageBlock = normalizeChatUsage(raw);
    if (hasUsageFields(usageBlock)) {
      const folded = foldUsage(this.tally, usageBlock, rawChoices.length === 0);
      this.tally = folded.tally;
      yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: folded.finalFields };
    }

    for (const { choice, index } of validatedChoices) {
      if (index !== 0) continue;

      let delta: Record<string, unknown>;
      if (choice.delta !== undefined && choice.delta !== null) {
        if (!isRecord(choice.delta)) throw invalidStreamError('invalid-delta');
        delta = choice.delta;
      } else if (choice.message !== undefined && choice.message !== null) {
        if (!isRecord(choice.message)) throw invalidStreamError('invalid-delta');
        delta = choice.message;
      } else {
        delta = {};
      }

      // 1. Validate legacy `delta.function_call`
      let hasLegacy = false;
      if (delta.function_call !== undefined && delta.function_call !== null) {
        if (!isRecord(delta.function_call)) throw invalidStreamError('legacy-function-call');
        hasLegacy = true;
      }

      // 2. Reasoning first (`reasoning_content`, fallback-only `reasoning` when `reasoning_content` absent/null/empty)
      let reasoningText = '';
      if (delta.reasoning_content !== undefined && delta.reasoning_content !== null) {
        if (typeof delta.reasoning_content !== 'string') throw invalidStreamError('invalid-delta');
        reasoningText = delta.reasoning_content;
      }
      if (reasoningText === '' && delta.reasoning !== undefined && delta.reasoning !== null) {
        if (typeof delta.reasoning !== 'string') throw invalidStreamError('invalid-delta');
        reasoningText = delta.reasoning;
      }

      // 3. Content (`string` or multi-part array)
      const contentOutputs = extractChatContentOutputs(delta.content);

      // 4. Tool calls
      const toolFragments = parseChatToolCalls(delta.tool_calls);

      // 5. Post-terminal guard
      if (this.finishReason !== undefined) {
        const hasOutput = reasoningText.length > 0
          || contentOutputs.length > 0
          || toolFragments.length > 0
          || hasLegacy;
        if (hasOutput) throw invalidStreamError('unexpected-post-terminal-output');
        const mappedFinish = mapChatFinishReason(choice.finish_reason);
        if (mappedFinish !== undefined && mappedFinish !== this.finishReason) {
          throw invalidStreamError('unexpected-post-terminal-output');
        }
        continue;
      }

      // Apply validated increments in reasoning -> content -> tool_calls -> finish_reason order
      if (hasLegacy) this.sawLegacyFunctionCall = true;

      if (reasoningText.length > 0) {
        this.semantic = countSemantic(this.semantic, reasoningText, this.semanticLimit);
        this.appendContent('reasoning', reasoningText);
        yield { type: 'delta', kind: 'reasoning', text: reasoningText };
      }

      for (const piece of contentOutputs) {
        this.semantic = countSemantic(this.semantic, piece.text, this.semanticLimit);
        if (piece.kind === 'reasoning') {
          this.appendContent('reasoning', piece.text);
          yield { type: 'delta', kind: 'reasoning', text: piece.text };
        } else {
          this.text += piece.text;
          this.appendContent('text', piece.text);
          yield { type: 'delta', kind: 'text', text: piece.text };
        }
      }

      if (toolFragments.length > 0) {
        this.applyToolFragments(toolFragments);
      }

      const mappedFinish = mapChatFinishReason(choice.finish_reason);
      if (mappedFinish !== undefined) {
        this.finishReason = mappedFinish;
      }
    }
  }

  finish(): Extract<ModelEvent, { type: 'result' }> {
    if (this.finishReason === undefined) {
      throw new DecoderIncompleteStreamError();
    }

    // 1. Check `toolChoice === 'none'` BEFORE `length` truncation discard
    if (this.toolChoice === 'none' && (this.toolCalls.size > 0 || this.sawLegacyFunctionCall)) {
      throw invalidStreamError('disallowed-tool-call');
    }

    let stop: ModelResult['stop'] = this.finishReason;
    let completedCalls: ModelToolCall[];

    // 2. `length` clears partial/unclosed tool calls
    if (stop === 'length') {
      completedCalls = [];
    } else {
      if (this.sawLegacyFunctionCall) {
        throw invalidStreamError('legacy-function-call');
      }
      const ordered = [...this.toolCalls.entries()].sort(([a], [b]) => a - b);
      const seenIds = new Set<string>();
      completedCalls = [];
      for (const [, call] of ordered) {
        if (!call.id || !call.name) throw invalidStreamError('incomplete-tool-call');
        if (seenIds.has(call.id)) throw invalidStreamError('duplicate-tool-id');
        seenIds.add(call.id);
        completedCalls.push({
          id: call.id,
          name: call.name,
          arguments: call.arguments.trim() === '' ? '{}' : call.arguments,
        });
      }
      if (stop === 'stop' && completedCalls.length > 0) {
        stop = 'tools';
      }
      if (stop === 'tools' && completedCalls.length === 0) {
        throw invalidStreamError('empty-tool-stop');
      }
    }

    const hasUsage = hasUsageFields(this.tally.usage);
    return {
      type: 'result',
      text: this.text,
      ...(this.blocks.length > 0 ? { blocks: this.blocks } : {}),
      stop,
      ...(completedCalls.length > 0 ? { toolCalls: completedCalls } : {}),
      ...(hasUsage ? { usage: { ...this.tally.usage }, finalFields: [...this.tally.final] } : {}),
    };
  }
}

/** Decode one built-in Chat Completions stream under one catalog entry's ceilings. */
export async function* streamChatCompletions(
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
    : new URL('chat/completions', provider.baseUrl.replace(/\/?$/, '/'));
  for (const [name, value] of Object.entries(provider.endpoint?.query ?? {})) {
    url.searchParams.append(name, value);
  }

  const { response, started } = await openSseResponse({
    url,
    signal,
    proxyConfig,
    onTransportConfirmed: request.onTransportConfirmed,
    headers: [
      ...Object.entries(provider.endpoint?.headers ?? {}),
      ['content-type', 'application/json'],
      ['accept', 'text/event-stream'],
      provider.auth.scheme === 'bearer'
        ? ['authorization', `Bearer ${secret}`]
        : [provider.auth.header ?? 'x-api-key', secret],
    ],
    body: JSON.stringify({
      model: payload.model,
      ...wireInput(payload, activeModelKey, activeModelBindingHash),
      stream: true,
      stream_options: { include_usage: true },
      [provider.outputLimitField ?? 'max_completion_tokens']: payload.maxOutputTokens,
    }),
  });

  const decoder = new ChatStreamDecoder({
    semanticLimit,
    toolChoice: payload.toolChoice,
  });
  yield* runSseStream(response, transportLimit, decoder, signal, started);
}

// Host protocols keep this shape. The selected catalog entry is not part of it.
export const chatCompletions: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    const effectiveProvider = entry !== undefined ? resolveEffectiveProvider(request.provider, entry) : request.provider;
    const effectiveRequest = effectiveProvider === request.provider ? request : { ...request, provider: effectiveProvider };
    const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
    return streamChatCompletions(effectiveRequest, signal, capabilityEntry);
  },
};
