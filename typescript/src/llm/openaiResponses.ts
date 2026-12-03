/** Built-in stateless OpenAI Responses API (`POST /responses`, `store: false`) streaming adapter.
 *
 *  Zero imports from `protocol.ts`; cleanly separated into request encoding (`wireOpenaiResponsesInput`),
 *  pure synchronous decoder (`ResponsesStreamDecoder`), and thin streaming wrapper (`streamOpenaiResponses`). */
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { LAYER7_NOTICE_NAMES } from '../definitions/tool.js';
import { ModelError } from '../errors/modelError.js';
import type { NormalizedProxyConfig } from './proxy.js';
import type { SseEvent } from './sse.js';
import { invalidStreamError } from './transportDiagnostics.js';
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
  normalizeResponsesUsage,
  type UsageTally,
} from './usage.js';
import {
  ceilings,
  countSemantic,
  DecoderIncompleteStreamError,
  DecoderResponseFailedError,
  DecoderStreamError,
  detectStreamErrorFrame,
  extractErrorObject,
  isRecord,
  MAX_TOOL_CALLS,
  mergeToolIdentity,
  openSseResponse,
  parseJsonObjectFrame,
  runSseStream,
  safeNonNegInt,
  type StreamDecoder,
  uniqueWireEntry,
} from './wire.js';

type PartialResponsesCall = {
  outputIndex: number;
  itemId: string;
  callId: string;
  name: string;
  arguments: string;
  sawDelta: boolean;
};

type ActiveReasoningItem = {
  block: Extract<ContentBlock, { type: 'reasoning' }>;
  attached: boolean;
  summaryText: string;
  contentText: string;
  sawSummaryDelta: boolean;
  sawContentDelta: boolean;
  pendingSummarySeparator: boolean;
  reasoningId?: string;
  encryptedContent?: string;
};

function hasImagePart(parts: readonly ModelMessagePart[] | undefined): boolean {
  return parts !== undefined && parts.some(p => p.type === 'image' && typeof p.data === 'string' && p.data !== '');
}

function pushUserParts(
  input: Array<Record<string, unknown>>,
  parts: readonly Record<string, unknown>[],
): void {
  if (parts.length === 0) return;
  const last = input.at(-1);
  if (last !== undefined && last.type === 'message' && last.role === 'user' && Array.isArray(last.content)) {
    last.content.push(...parts);
    return;
  }
  input.push({
    type: 'message',
    role: 'user',
    content: [...parts],
  });
}

function encodeUserContent(message: Extract<ModelMessage, { role: 'user' }>): Array<Record<string, unknown>> {
  if (message.parts !== undefined && message.parts.length > 0) {
    const out: Array<Record<string, unknown>> = [];
    for (const part of message.parts) {
      if (part.type === 'text') {
        if (part.text.length > 0) out.push({ type: 'input_text', text: part.text });
      } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
        out.push({
          type: 'input_image',
          image_url: `data:${part.mediaType};base64,${part.data}`,
        });
      }
    }
    if (out.length > 0) return out;
  }
  return [{ type: 'input_text', text: message.content }];
}

function encodeSyntheticAnchorParts(
  message: Extract<ModelMessage, { role: 'tool' }>,
): Array<Record<string, unknown>> {
  if (message.parts !== undefined && message.parts.length > 0) {
    const out: Array<Record<string, unknown>> = [];
    let sawText = false;
    for (const part of message.parts) {
      if (part.type === 'text') {
        sawText = true;
        if (part.text.length > 0) out.push({ type: 'input_text', text: part.text });
      } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
        out.push({
          type: 'input_image',
          image_url: `data:${part.mediaType};base64,${part.data}`,
        });
      }
    }
    if (!sawText && message.content.length > 0) {
      out.unshift({ type: 'input_text', text: message.content });
    }
    if (out.length > 0) return out;
  }
  return [{ type: 'input_text', text: message.content }];
}

function encodeSyntheticEventParts(
  toolName: string,
  args: string,
  message: Extract<ModelMessage, { role: 'tool' }>,
): Array<Record<string, unknown>> {
  if (toolName === 'compacted_context_anchor') {
    return encodeSyntheticAnchorParts(message);
  }
  const trimmedArgs = args.trim();
  const text = trimmedArgs !== '' && trimmedArgs !== '{}'
    ? `<runtime_event name="${toolName}">\n<arguments>${trimmedArgs}</arguments>\n<result>${message.content}</result>\n</runtime_event>`
    : `<runtime_event name="${toolName}">${message.content}</runtime_event>`;
  const out: Array<Record<string, unknown>> = [{ type: 'input_text', text }];
  if (message.parts !== undefined) {
    for (const part of message.parts) {
      if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
        out.push({
          type: 'input_image',
          image_url: `data:${part.mediaType};base64,${part.data}`,
        });
      }
    }
  }
  return out;
}

function encodeToolOutput(
  message: Extract<ModelMessage, { role: 'tool' }>,
): string | Array<Record<string, unknown>> {
  if (!hasImagePart(message.parts)) {
    return message.content;
  }
  const out: Array<Record<string, unknown>> = [];
  let includedText = false;
  for (const part of message.parts!) {
    if (part.type === 'text') {
      includedText = true;
      if (part.text.length > 0) out.push({ type: 'input_text', text: part.text });
    } else if (part.type === 'image' && typeof part.data === 'string' && part.data !== '') {
      out.push({
        type: 'input_image',
        image_url: `data:${part.mediaType};base64,${part.data}`,
      });
    }
  }
  if (!includedText && message.content.length > 0) {
    out.unshift({ type: 'input_text', text: message.content });
  }
  return out;
}

function extractReasoningParts(
  parts: unknown,
  expectedType: 'summary_text' | 'reasoning_text',
): string {
  if (typeof parts === 'string') return parts;
  if (!Array.isArray(parts)) return '';
  const segments: string[] = [];
  for (const part of parts) {
    if (typeof part === 'string') {
      segments.push(part);
    } else if (
      isRecord(part)
      && typeof part.text === 'string'
      && (part.type === undefined || part.type === expectedType || part.type === 'text')
    ) {
      segments.push(part.text);
    }
  }
  return segments.join('');
}

/** Build the stateless OpenAI Responses JSON payload (`store: false`, never `previous_response_id`). */
export function wireOpenaiResponsesInput(
  payload: ModelPayload,
  activeModelKey?: string,
): Record<string, unknown> {
  const systemParts: string[] = [];
  const input: Array<Record<string, unknown>> = [];

  // Strip ALL consecutive trailing transient Layer 7 synthetic pairs (`task_board_notice`, `tool_changes_notice`)
  // and fold them onto the tail `user` message at the end of `input`.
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

  const syntheticCalls = new Map<string, { name: string; arguments: string }>();

  for (const message of sourceMessages) {
    if (message.role === 'system') {
      if (message.content.length > 0) systemParts.push(message.content);
      continue;
    }
    if (message.role === 'user') {
      input.push({
        type: 'message',
        role: 'user',
        content: encodeUserContent(message),
      });
      continue;
    }
    if (message.role === 'assistant') {
      if (message.synthetic === true && message.toolCalls !== undefined && message.toolCalls.length > 0) {
        for (const call of message.toolCalls) {
          syntheticCalls.set(call.id, { name: call.name, arguments: call.arguments });
        }
        if (message.content.length > 0) {
          input.push({
            type: 'message',
            role: 'assistant',
            content: [{ type: 'output_text', text: message.content }],
          });
        }
        continue;
      }

      const hasNonEmptyOriginModel = typeof message.model === 'string' && message.model !== '';
      const sameOriginModel = message.synthetic !== true
        && hasNonEmptyOriginModel
        && (activeModelKey === undefined || message.model === activeModelKey);
      if (sameOriginModel) {
        for (const block of message.blocks ?? []) {
          if (block.type !== 'reasoning') continue;
          const enc = typeof block.encryptedContent === 'string' && block.encryptedContent !== ''
            ? block.encryptedContent
            : undefined;
          const rid = typeof block.reasoningId === 'string' && block.reasoningId !== ''
            ? block.reasoningId
            : undefined;
          if (block.reasoningFormat === 'content') {
            if (block.text.length > 0 || enc !== undefined) {
              const summaryText = typeof block.reasoningSummary === 'string' && block.reasoningSummary !== ''
                ? block.reasoningSummary
                : undefined;
              input.push({
                type: 'reasoning',
                ...(rid !== undefined && enc !== undefined ? { id: rid } : {}),
                summary: summaryText !== undefined ? [{ type: 'summary_text', text: summaryText }] : [],
                ...(block.text.length > 0 ? { content: [{ type: 'reasoning_text', text: block.text }] } : {}),
                ...(enc !== undefined ? { encrypted_content: enc } : {}),
              });
            }
          } else if (enc !== undefined) {
            input.push({
              type: 'reasoning',
              ...(rid !== undefined ? { id: rid } : {}),
              summary: block.text.length > 0 ? [{ type: 'summary_text', text: block.text }] : [],
              encrypted_content: enc,
            });
          }
        }
      }
      if (message.content.length > 0) {
        input.push({
          type: 'message',
          role: 'assistant',
          content: [{ type: 'output_text', text: message.content }],
        });
      }
      for (const call of message.toolCalls ?? []) {
        input.push({
          type: 'function_call',
          call_id: call.id,
          name: call.name,
          arguments: call.arguments,
        });
      }
      continue;
    }
    if (message.role === 'tool') {
      const synCall = syntheticCalls.get(message.callId);
      if (synCall !== undefined || message.synthetic === true) {
        const toolName = synCall?.name ?? 'runtime_event';
        const args = synCall?.arguments ?? '';
        pushUserParts(input, encodeSyntheticEventParts(toolName, args, message));
        continue;
      }
      input.push({
        type: 'function_call_output',
        call_id: message.callId,
        output: encodeToolOutput(message),
      });
    }
  }

  if (trailingNotices.length > 0) {
    pushUserParts(
      input,
      trailingNotices.map(text => ({ type: 'input_text', text })),
    );
  }

  const tools = payload.tools?.map(tool => ({
    type: 'function',
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
  }));

  return {
    model: payload.model,
    stream: true,
    store: false,
    max_output_tokens: payload.maxOutputTokens,
    ...(systemParts.length > 0 ? { instructions: systemParts.join('\n\n') } : {}),
    input,
    ...(tools !== undefined ? { tools } : {}),
    ...(tools !== undefined && tools.length > 0 && payload.toolChoice !== undefined
      ? { tool_choice: payload.toolChoice }
      : {}),
    ...(payload.effort !== undefined
      ? payload.effort === 'none'
        ? { reasoning: { effort: 'none' } }
        : {
            reasoning: { effort: payload.effort, summary: 'auto' },
            include: ['reasoning.encrypted_content'],
          }
      : {}),
    ...(payload.responseFormat !== undefined
      ? {
          text: {
            format: {
              type: 'json_schema',
              name: payload.responseFormat.name,
              schema: payload.responseFormat.schema,
              strict: true,
            },
          },
        }
      : {}),
  };
}

function optionalToolStringField(value: unknown): string | undefined {
  if (value === undefined || value === null) return undefined;
  if (typeof value !== 'string') throw invalidStreamError('invalid-tool-call');
  return value;
}

export type ResponsesStreamDecoderOptions = {
  readonly semanticLimit: number;
  readonly toolChoice?: 'auto' | 'none';
};

/** Pure synchronous OpenAI Responses SSE state-machine decoder.
 *  Defers unique final `result` emission until EOF `finish()`. */
export class ResponsesStreamDecoder implements StreamDecoder {
  private readonly semanticLimit: number;
  private readonly toolChoice?: 'auto' | 'none';
  private semantic = 0;
  private text = '';
  private readonly blocks: ContentBlock[] = [];
  private readonly reasoningByIndex = new Map<number, ActiveReasoningItem>();
  private readonly capturedContentParts = new Set<string>();
  private readonly messageTextCaptured = new Set<number>();
  private sawUnindexedTextDelta = false;
  private readonly toolCallsByIndex = new Map<number, PartialResponsesCall>();
  private readonly indexByItemId = new Map<string, number>();
  private nextOutputIndex = 0;

  private tally: UsageTally = emptyUsageTally();
  private completed = false;
  private pendingResult: Extract<ModelEvent, { type: 'result' }> | undefined = undefined;

  constructor(options: ResponsesStreamDecoderOptions) {
    this.semanticLimit = options.semanticLimit;
    this.toolChoice = options.toolChoice;
  }

  private claimOutputIndex(idx: number): number {
    if (idx < Number.MAX_SAFE_INTEGER && idx + 1 > this.nextOutputIndex) {
      this.nextOutputIndex = idx + 1;
    }
    return idx;
  }

  private appendText(value: string): void {
    if (!value) return;
    const last = this.blocks.at(-1);
    if (last?.type === 'text') last.text += value;
    else this.blocks.push({ type: 'text', text: value });
  }

  private syncReasoningBlock(active: ActiveReasoningItem): void {
    if (active.contentText.length > 0) {
      active.block.text = active.contentText;
      active.block.reasoningFormat = 'content';
      if (active.summaryText.length > 0) {
        active.block.reasoningSummary = active.summaryText;
      } else {
        delete active.block.reasoningSummary;
      }
    } else {
      active.block.text = active.summaryText;
      delete active.block.reasoningFormat;
      delete active.block.reasoningSummary;
    }
    if (active.reasoningId) {
      active.block.reasoningId = active.reasoningId;
    } else {
      delete active.block.reasoningId;
    }
    if (active.encryptedContent) {
      active.block.encryptedContent = active.encryptedContent;
    } else {
      delete active.block.encryptedContent;
    }
  }

  private getOrCreateReasoning(
    outputIndex: number,
    itemId?: string,
    encryptedContent?: string,
  ): ActiveReasoningItem {
    let active = this.reasoningByIndex.get(outputIndex);
    if (active === undefined) {
      const block: Extract<ContentBlock, { type: 'reasoning' }> = {
        type: 'reasoning',
        text: '',
      };
      active = {
        block,
        attached: false,
        summaryText: '',
        contentText: '',
        sawSummaryDelta: false,
        sawContentDelta: false,
        pendingSummarySeparator: false,
        ...(itemId ? { reasoningId: itemId } : {}),
        ...(encryptedContent ? { encryptedContent } : {}),
      };
      this.syncReasoningBlock(active);
      this.reasoningByIndex.set(outputIndex, active);
    } else {
      if (itemId && !active.reasoningId) active.reasoningId = itemId;
      if (encryptedContent) active.encryptedContent = encryptedContent;
      this.syncReasoningBlock(active);
    }
    return active;
  }

  private attachReasoningIfNeeded(active: ActiveReasoningItem): void {
    if (!active.attached) {
      this.blocks.push(active.block);
      active.attached = true;
    }
  }

  private applyReasoningItem(
    outIdx: number,
    item: Record<string, unknown>,
    itemId: string | undefined,
  ): string[] {
    const enc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
      ? item.encrypted_content
      : undefined;
    const summaryFallback = extractReasoningParts(item.summary, 'summary_text');
    const contentFallback = extractReasoningParts(item.content, 'reasoning_text');
    const existing = this.reasoningByIndex.get(outIdx);
    if (existing === undefined && enc === undefined && summaryFallback === '' && contentFallback === '') {
      return [];
    }
    const active = this.getOrCreateReasoning(outIdx, itemId, enc);
    const emittedDeltas: string[] = [];
    if (active.summaryText.length === 0 && summaryFallback.length > 0) {
      this.semantic = countSemantic(this.semantic, summaryFallback, this.semanticLimit);
      active.summaryText = summaryFallback;
      active.pendingSummarySeparator = false;
      emittedDeltas.push(summaryFallback);
    }
    if (active.contentText.length === 0 && contentFallback.length > 0) {
      this.semantic = countSemantic(this.semantic, contentFallback, this.semanticLimit);
      active.contentText = contentFallback;
      emittedDeltas.push(contentFallback);
    }
    this.syncReasoningBlock(active);
    if (active.block.text.length > 0 || active.summaryText.length > 0 || active.encryptedContent !== undefined) {
      this.attachReasoningIfNeeded(active);
    }
    return emittedDeltas;
  }

  private resolveOutputIndex(raw: Record<string, unknown>, fallbackItemId?: string): number {
    const rawItemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
    const fbItemId = fallbackItemId !== undefined && fallbackItemId !== '' ? fallbackItemId : undefined;
    const explicitOut = safeNonNegInt(raw.output_index);
    if (explicitOut !== undefined) {
      const idx = this.claimOutputIndex(explicitOut);
      if (rawItemId !== undefined) this.indexByItemId.set(rawItemId, idx);
      if (fbItemId !== undefined) this.indexByItemId.set(fbItemId, idx);
      return idx;
    }
    if (rawItemId !== undefined && this.indexByItemId.has(rawItemId)) {
      return this.indexByItemId.get(rawItemId)!;
    }
    if (fbItemId !== undefined && this.indexByItemId.has(fbItemId)) {
      return this.indexByItemId.get(fbItemId)!;
    }
    const idKey = rawItemId ?? fbItemId;
    if (idKey !== undefined) {
      const allocated = this.nextOutputIndex++;
      this.indexByItemId.set(idKey, allocated);
      if (fbItemId !== undefined && fbItemId !== idKey) {
        this.indexByItemId.set(fbItemId, allocated);
      }
      return allocated;
    }
    return this.claimOutputIndex(0);
  }

  private resolveContentIndex(raw: Record<string, unknown>): number {
    return safeNonNegInt(raw.content_index) ?? 0;
  }

  private captureText(
    raw: Record<string, unknown>,
    value: string,
    deduplicateByPart: boolean,
  ): boolean {
    if (value.length === 0) return false;
    const hasExplicitIndex = safeNonNegInt(raw.output_index) !== undefined
      || (typeof raw.item_id === 'string' && raw.item_id !== '' && this.indexByItemId.has(raw.item_id));
    const outIdx = this.resolveOutputIndex(raw);
    const contentIdx = this.resolveContentIndex(raw);
    const key = `${outIdx}:${contentIdx}`;
    if (deduplicateByPart && this.capturedContentParts.has(key)) {
      return false;
    }
    if (!hasExplicitIndex) {
      this.sawUnindexedTextDelta = true;
    }
    this.capturedContentParts.add(key);
    this.messageTextCaptured.add(outIdx);
    this.semantic = countSemantic(this.semantic, value, this.semanticLimit);
    this.text += value;
    this.appendText(value);
    return true;
  }

  private finalizeToolCalls(): ModelToolCall[] {
    const ordered = [...this.toolCallsByIndex.values()].sort((a, b) => a.outputIndex - b.outputIndex);
    const ids = new Set<string>();
    const out: ModelToolCall[] = [];
    for (const entry of ordered) {
      const id = entry.callId || entry.itemId;
      if (!id || !entry.name) throw invalidStreamError('incomplete-tool-call');
      if (ids.has(id)) throw invalidStreamError('duplicate-tool-id');
      ids.add(id);
      out.push({
        id,
        name: entry.name,
        arguments: entry.arguments.trim() === '' ? '{}' : entry.arguments,
      });
    }
    return out;
  }

  *push(sse: SseEvent): Generator<ModelEvent, void, void> {
    const trimmed = sse.data.trim();
    if (trimmed === '' || trimmed === '[DONE]') return;
    if (this.completed) throw invalidStreamError('unexpected-post-terminal-output');

    const raw = parseJsonObjectFrame(sse.data);
    const sseEv = sse.event?.trim();
    const eventType = typeof raw.type === 'string' && raw.type !== '' ? raw.type : sseEv;

    if (eventType === 'response.failed') {
      const respObj = isRecord(raw.response) ? raw.response : undefined;
      if (respObj !== undefined && respObj.usage !== undefined && respObj.usage !== null) {
        const block = normalizeResponsesUsage(respObj.usage);
        if (hasUsageFields(block)) {
          const folded = foldUsage(this.tally, block, false);
          this.tally = folded.tally;
          yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: folded.finalFields };
        }
      }
      const extracted = (respObj !== undefined ? extractErrorObject(respObj, false) : undefined)
        ?? extractErrorObject(raw, false);
      throw new DecoderResponseFailedError(extracted);
    }

    const errFrame = detectStreamErrorFrame(raw, eventType === 'error');
    if (errFrame !== undefined) throw new DecoderStreamError(errFrame);

    if (eventType === 'response.output_item.added') {
      const item = raw.item;
      if (!isRecord(item)) return;
      if (item.type === 'function_call') {
        const itemId = optionalToolStringField(item.id) ?? '';
        const callId = optionalToolStringField(item.call_id) ?? '';
        const name = optionalToolStringField(item.name) ?? '';
        const initialArgs = optionalToolStringField(item.arguments) ?? '';
        const outIdx = this.resolveOutputIndex(raw, itemId || undefined);
        if (itemId) this.indexByItemId.set(itemId, outIdx);
        if (!this.toolCallsByIndex.has(outIdx) && this.toolCallsByIndex.size >= MAX_TOOL_CALLS) {
          throw invalidStreamError('tool-call-limit');
        }
        const existing = this.toolCallsByIndex.get(outIdx) ?? {
          outputIndex: outIdx,
          itemId: '',
          callId: '',
          name: '',
          arguments: '',
          sawDelta: false,
        };
        existing.itemId = mergeToolIdentity(existing.itemId, itemId);
        existing.callId = mergeToolIdentity(existing.callId, callId);
        existing.name = mergeToolIdentity(existing.name, name);
        if (!existing.sawDelta && existing.arguments === '' && initialArgs.length > 0) {
          this.semantic = countSemantic(this.semantic, initialArgs, this.semanticLimit);
          existing.arguments = initialArgs;
        }
        this.toolCallsByIndex.set(outIdx, existing);
      } else if (item.type === 'reasoning') {
        const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
        const outIdx = this.resolveOutputIndex(raw, itemId);
        if (itemId) this.indexByItemId.set(itemId, outIdx);
        const enc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
          ? item.encrypted_content
          : undefined;
        const active = this.getOrCreateReasoning(outIdx, itemId, enc);
        if (enc !== undefined) this.attachReasoningIfNeeded(active);
      } else {
        const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
        const outIdx = this.resolveOutputIndex(raw, itemId);
        if (itemId) this.indexByItemId.set(itemId, outIdx);
      }
      return;
    }

    if (eventType === 'response.output_text.delta') {
      if (raw.delta === undefined || raw.delta === null) return;
      if (typeof raw.delta !== 'string') throw invalidStreamError('invalid-delta');
      if (this.captureText(raw, raw.delta, false)) {
        yield { type: 'delta', kind: 'text', text: raw.delta };
      }
      return;
    }

    if (eventType === 'response.content_part.added') {
      const part = raw.part;
      if (
        isRecord(part)
        && part.type === 'output_text'
        && typeof part.text === 'string'
        && this.captureText(raw, part.text, true)
      ) {
        yield { type: 'delta', kind: 'text', text: part.text };
      }
      return;
    }

    if (eventType === 'response.output_text.done' || eventType === 'response.content_part.done') {
      const doneText = eventType === 'response.output_text.done'
        ? (typeof raw.text === 'string' ? raw.text : undefined)
        : (isRecord(raw.part) && raw.part.type === 'output_text' && typeof raw.part.text === 'string'
          ? raw.part.text
          : undefined);
      if (doneText !== undefined && this.captureText(raw, doneText, true)) {
        yield { type: 'delta', kind: 'text', text: doneText };
      }
      return;
    }

    if (eventType === 'response.reasoning_summary_part.added') {
      const outIdx = this.resolveOutputIndex(raw);
      const active = this.reasoningByIndex.get(outIdx);
      if (active !== undefined && active.summaryText.length > 0) {
        active.pendingSummarySeparator = true;
        active.sawSummaryDelta = false;
      }
      return;
    }

    if (eventType === 'response.reasoning_summary_text.delta') {
      if (raw.delta === undefined || raw.delta === null) return;
      if (typeof raw.delta !== 'string') throw invalidStreamError('invalid-delta');
      if (raw.delta.length === 0) return;
      const outIdx = this.resolveOutputIndex(raw);
      const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
      const active = this.getOrCreateReasoning(outIdx, itemId);
      const chunkText = active.pendingSummarySeparator ? `\n\n${raw.delta}` : raw.delta;
      active.pendingSummarySeparator = false;
      this.semantic = countSemantic(this.semantic, chunkText, this.semanticLimit);
      active.sawSummaryDelta = true;
      active.summaryText += chunkText;
      this.syncReasoningBlock(active);
      this.attachReasoningIfNeeded(active);
      yield { type: 'delta', kind: 'reasoning', text: chunkText };
      return;
    }

    if (eventType === 'response.reasoning_text.delta') {
      if (raw.delta === undefined || raw.delta === null) return;
      if (typeof raw.delta !== 'string') throw invalidStreamError('invalid-delta');
      if (raw.delta.length === 0) return;
      const outIdx = this.resolveOutputIndex(raw);
      const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
      const active = this.getOrCreateReasoning(outIdx, itemId);
      this.semantic = countSemantic(this.semantic, raw.delta, this.semanticLimit);
      active.sawContentDelta = true;
      active.contentText += raw.delta;
      this.syncReasoningBlock(active);
      this.attachReasoningIfNeeded(active);
      yield { type: 'delta', kind: 'reasoning', text: raw.delta };
      return;
    }

    if (eventType === 'response.reasoning_summary_text.done') {
      if (typeof raw.text === 'string' && raw.text.length > 0) {
        const outIdx = this.resolveOutputIndex(raw);
        const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
        const active = this.getOrCreateReasoning(outIdx, itemId);
        if (!active.sawSummaryDelta || active.summaryText.length === 0) {
          const chunkText = active.pendingSummarySeparator ? `\n\n${raw.text}` : raw.text;
          active.pendingSummarySeparator = false;
          this.semantic = countSemantic(this.semantic, chunkText, this.semanticLimit);
          active.sawSummaryDelta = true;
          active.summaryText += chunkText;
          this.syncReasoningBlock(active);
          this.attachReasoningIfNeeded(active);
          yield { type: 'delta', kind: 'reasoning', text: chunkText };
        }
      }
      return;
    }

    if (eventType === 'response.reasoning_text.done') {
      if (typeof raw.text === 'string' && raw.text.length > 0) {
        const outIdx = this.resolveOutputIndex(raw);
        const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
        const active = this.getOrCreateReasoning(outIdx, itemId);
        if (!active.sawContentDelta || active.contentText.length === 0) {
          this.semantic = countSemantic(this.semantic, raw.text, this.semanticLimit);
          active.sawContentDelta = true;
          active.contentText += raw.text;
          this.syncReasoningBlock(active);
          this.attachReasoningIfNeeded(active);
          yield { type: 'delta', kind: 'reasoning', text: raw.text };
        }
      }
      return;
    }

    if (eventType === 'response.function_call_arguments.delta') {
      if (raw.delta === undefined || raw.delta === null) return;
      if (typeof raw.delta !== 'string') throw invalidStreamError('invalid-tool-call');
      const outIdx = this.resolveOutputIndex(raw);
      if (!this.toolCallsByIndex.has(outIdx) && this.toolCallsByIndex.size >= MAX_TOOL_CALLS) {
        throw invalidStreamError('tool-call-limit');
      }
      const entryCall = this.toolCallsByIndex.get(outIdx) ?? {
        outputIndex: outIdx,
        itemId: '',
        callId: '',
        name: '',
        arguments: '',
        sawDelta: false,
      };
      if (typeof raw.item_id === 'string' && raw.item_id !== '') {
        entryCall.itemId = mergeToolIdentity(entryCall.itemId, raw.item_id);
      }
      if (raw.delta.length > 0) {
        this.semantic = countSemantic(this.semantic, raw.delta, this.semanticLimit);
        if (!entryCall.sawDelta) {
          entryCall.sawDelta = true;
          entryCall.arguments = raw.delta;
        } else {
          entryCall.arguments += raw.delta;
        }
      }
      this.toolCallsByIndex.set(outIdx, entryCall);
      return;
    }

    if (eventType === 'response.function_call_arguments.done') {
      const doneArgs = optionalToolStringField(raw.arguments);
      if (doneArgs === undefined) return;
      const outIdx = this.resolveOutputIndex(raw);
      if (!this.toolCallsByIndex.has(outIdx) && this.toolCallsByIndex.size >= MAX_TOOL_CALLS) {
        throw invalidStreamError('tool-call-limit');
      }
      const entryCall = this.toolCallsByIndex.get(outIdx) ?? {
        outputIndex: outIdx,
        itemId: '',
        callId: '',
        name: '',
        arguments: '',
        sawDelta: false,
      };
      if (typeof raw.item_id === 'string' && raw.item_id !== '') {
        entryCall.itemId = mergeToolIdentity(entryCall.itemId, raw.item_id);
      }
      const name = optionalToolStringField(raw.name);
      if (name !== undefined && name !== '') {
        entryCall.name = mergeToolIdentity(entryCall.name, name);
      }
      if (!entryCall.sawDelta && entryCall.arguments === '' && doneArgs.length > 0) {
        this.semantic = countSemantic(this.semantic, doneArgs, this.semanticLimit);
        entryCall.arguments = doneArgs;
      }
      this.toolCallsByIndex.set(outIdx, entryCall);
      return;
    }

    if (eventType === 'response.output_item.done') {
      const item = raw.item;
      if (!isRecord(item)) return;
      if (item.type === 'function_call') {
        const itemId = optionalToolStringField(item.id) ?? '';
        const callId = optionalToolStringField(item.call_id) ?? '';
        const name = optionalToolStringField(item.name) ?? '';
        const args = optionalToolStringField(item.arguments) ?? '';
        const outIdx = this.resolveOutputIndex(raw, itemId || undefined);
        if (itemId) this.indexByItemId.set(itemId, outIdx);
        if (!this.toolCallsByIndex.has(outIdx) && this.toolCallsByIndex.size >= MAX_TOOL_CALLS) {
          throw invalidStreamError('tool-call-limit');
        }
        const existing = this.toolCallsByIndex.get(outIdx) ?? {
          outputIndex: outIdx,
          itemId: '',
          callId: '',
          name: '',
          arguments: '',
          sawDelta: false,
        };
        existing.itemId = mergeToolIdentity(existing.itemId, itemId);
        existing.callId = mergeToolIdentity(existing.callId, callId);
        existing.name = mergeToolIdentity(existing.name, name);
        if (!existing.sawDelta && existing.arguments === '' && args.length > 0) {
          this.semantic = countSemantic(this.semantic, args, this.semanticLimit);
          existing.arguments = args;
        }
        this.toolCallsByIndex.set(outIdx, existing);
        return;
      }

      const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
      const outIdx = this.resolveOutputIndex(raw, itemId);
      if (itemId) this.indexByItemId.set(itemId, outIdx);

      if (item.type === 'reasoning') {
        const deltas = this.applyReasoningItem(outIdx, item, itemId);
        for (const d of deltas) {
          yield { type: 'delta', kind: 'reasoning', text: d };
        }
      } else if (
        item.type === 'message'
        && !this.messageTextCaptured.has(outIdx)
        && !this.sawUnindexedTextDelta
        && Array.isArray(item.content)
      ) {
        let extractedAny = false;
        for (const [partIdx, part] of item.content.entries()) {
          if (isRecord(part) && part.type === 'output_text' && typeof part.text === 'string' && part.text.length > 0) {
            extractedAny = true;
            this.capturedContentParts.add(`${outIdx}:${partIdx}`);
            this.semantic = countSemantic(this.semantic, part.text, this.semanticLimit);
            this.text += part.text;
            this.appendText(part.text);
            yield { type: 'delta', kind: 'text', text: part.text };
          }
        }
        if (extractedAny) this.messageTextCaptured.add(outIdx);
      }
      return;
    }

    if (eventType === 'response.completed' || eventType === 'response.incomplete') {
      const respObj = isRecord(raw.response) ? raw.response : raw;
      if (respObj.usage !== undefined && respObj.usage !== null) {
        const block = normalizeResponsesUsage(respObj.usage);
        if (hasUsageFields(block)) {
          const folded = foldUsage(this.tally, block, true);
          this.tally = folded.tally;
          yield { type: 'usage', usage: { ...this.tally.usage }, finalFields: folded.finalFields };
        }
      }

      const status = typeof respObj.status === 'string'
        ? respObj.status
        : eventType === 'response.incomplete'
          ? 'incomplete'
          : 'completed';
      if (status === 'failed') {
        const extracted = extractErrorObject(respObj, false) ?? extractErrorObject(raw, false);
        throw new DecoderResponseFailedError(extracted);
      }

      // Fallback extraction from `response.output` when items were not already streamed.
      if (Array.isArray(respObj.output)) {
        const matchedToolSlots = new Set<number>();
        for (const [idx, item] of respObj.output.entries()) {
          if (!isRecord(item)) continue;
          if (item.type === 'reasoning') {
            const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
            let outIdx: number;
            if (itemId !== undefined && this.indexByItemId.has(itemId)) {
              outIdx = this.indexByItemId.get(itemId)!;
            } else {
              const existingAtIdx = this.reasoningByIndex.get(idx);
              const itemSummaryText = extractReasoningParts(item.summary, 'summary_text');
              const itemContentText = extractReasoningParts(item.content, 'reasoning_text');
              const itemEnc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
                ? item.encrypted_content
                : undefined;
              const collidesWithOtherSlot = this.toolCallsByIndex.has(idx) || this.messageTextCaptured.has(idx);
              const collidesWithOtherReasoning = existingAtIdx !== undefined && (
                existingAtIdx.reasoningId !== undefined
                || (existingAtIdx.contentText.length > 0 && itemContentText !== '' && existingAtIdx.contentText !== itemContentText)
                || (existingAtIdx.summaryText.length > 0 && itemSummaryText !== '' && existingAtIdx.summaryText !== itemSummaryText)
                || (existingAtIdx.encryptedContent !== undefined && itemEnc !== undefined && existingAtIdx.encryptedContent !== itemEnc)
              );
              outIdx = (collidesWithOtherSlot || collidesWithOtherReasoning)
                ? this.nextOutputIndex++
                : this.claimOutputIndex(idx);
              if (itemId !== undefined) this.indexByItemId.set(itemId, outIdx);
            }
            const deltas = this.applyReasoningItem(outIdx, item, itemId);
            for (const d of deltas) {
              yield { type: 'delta', kind: 'reasoning', text: d };
            }
          } else if (item.type === 'message') {
            const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
            const outIdx = itemId !== undefined && this.indexByItemId.has(itemId)
              ? this.indexByItemId.get(itemId)!
              : this.claimOutputIndex(idx);
            if (!this.messageTextCaptured.has(outIdx) && !this.sawUnindexedTextDelta && Array.isArray(item.content)) {
              let extractedAny = false;
              for (const [partIdx, part] of item.content.entries()) {
                if (isRecord(part) && part.type === 'output_text' && typeof part.text === 'string' && part.text.length > 0) {
                  extractedAny = true;
                  this.capturedContentParts.add(`${outIdx}:${partIdx}`);
                  this.semantic = countSemantic(this.semantic, part.text, this.semanticLimit);
                  this.text += part.text;
                  this.appendText(part.text);
                  yield { type: 'delta', kind: 'text', text: part.text };
                }
              }
              if (extractedAny) {
                this.messageTextCaptured.add(outIdx);
                if (itemId !== undefined) this.indexByItemId.set(itemId, outIdx);
              }
            }
          } else if (item.type === 'function_call') {
            const itemIdStr = optionalToolStringField(item.id) ?? '';
            const itemId = itemIdStr !== '' ? itemIdStr : undefined;
            const itemCallId = optionalToolStringField(item.call_id) ?? '';
            const itemName = optionalToolStringField(item.name) ?? '';
            const itemArgs = optionalToolStringField(item.arguments) ?? '';

            let existing: PartialResponsesCall | undefined;
            if (itemId !== undefined && this.indexByItemId.has(itemId)) {
              const mappedIdx = this.indexByItemId.get(itemId)!;
              if (!matchedToolSlots.has(mappedIdx)) {
                existing = this.toolCallsByIndex.get(mappedIdx);
              }
            }
            if (existing === undefined && (itemCallId !== '' || itemId !== undefined)) {
              for (const candidate of this.toolCallsByIndex.values()) {
                if (matchedToolSlots.has(candidate.outputIndex)) continue;
                if (
                  (itemCallId !== '' && candidate.callId === itemCallId)
                  || (itemId !== undefined && candidate.itemId === itemId)
                ) {
                  existing = candidate;
                  break;
                }
              }
            }
            if (existing === undefined && !matchedToolSlots.has(idx)) {
              const atIdx = this.toolCallsByIndex.get(idx);
              if (
                atIdx !== undefined
                && (itemCallId === '' || atIdx.callId === '' || atIdx.callId === itemCallId)
                && (itemId === undefined || atIdx.itemId === '' || atIdx.itemId === itemId)
              ) {
                existing = atIdx;
              }
            }
            if (existing === undefined) {
              if (this.toolCallsByIndex.size >= MAX_TOOL_CALLS) {
                throw invalidStreamError('tool-call-limit');
              }
              const slotIdx = (this.toolCallsByIndex.has(idx) || this.reasoningByIndex.has(idx) || this.messageTextCaptured.has(idx))
                ? this.nextOutputIndex++
                : this.claimOutputIndex(idx);
              if (itemId !== undefined && !this.indexByItemId.has(itemId)) {
                this.indexByItemId.set(itemId, slotIdx);
              }
              if (itemArgs.length > 0) this.semantic = countSemantic(this.semantic, itemArgs, this.semanticLimit);
              this.toolCallsByIndex.set(slotIdx, {
                outputIndex: slotIdx,
                itemId: itemId ?? '',
                callId: itemCallId,
                name: itemName,
                arguments: itemArgs,
                sawDelta: false,
              });
              matchedToolSlots.add(slotIdx);
            } else {
              existing.itemId = mergeToolIdentity(existing.itemId, itemId);
              existing.callId = mergeToolIdentity(existing.callId, itemCallId);
              existing.name = mergeToolIdentity(existing.name, itemName);
              if (itemId !== undefined && !this.indexByItemId.has(itemId)) {
                this.indexByItemId.set(itemId, existing.outputIndex);
              }
              if (!existing.sawDelta && existing.arguments === '' && itemArgs.length > 0) {
                this.semantic = countSemantic(this.semantic, itemArgs, this.semanticLimit);
                existing.arguments = itemArgs;
              }
              matchedToolSlots.add(existing.outputIndex);
            }
          }
        }
      }

      let finish: ModelResult['stop'];
      if (status === 'incomplete' || eventType === 'response.incomplete') {
        const details = isRecord(respObj.incomplete_details) ? respObj.incomplete_details : undefined;
        const reason = details?.reason;
        if (reason === undefined || reason === null || reason === '' || reason === 'max_output_tokens') {
          finish = 'length';
        } else {
          throw new ModelError('unsupported-finish-reason', false, 0);
        }
      } else {
        finish = this.toolCallsByIndex.size > 0 ? 'tools' : 'stop';
      }

      for (const active of this.reasoningByIndex.values()) {
        this.syncReasoningBlock(active);
      }

      // Check `toolChoice === 'none'` BEFORE `length` truncation discard
      if (this.toolChoice === 'none' && this.toolCallsByIndex.size > 0) {
        throw invalidStreamError('disallowed-tool-call');
      }

      const completedCalls = finish === 'length' ? [] : this.finalizeToolCalls();
      if (finish === 'stop' && completedCalls.length > 0) finish = 'tools';
      if (finish === 'tools' && completedCalls.length === 0) {
        throw invalidStreamError('empty-tool-stop');
      }

      const hasUsage = hasUsageFields(this.tally.usage);
      this.pendingResult = {
        type: 'result',
        text: this.text,
        ...(this.blocks.length > 0 ? { blocks: this.blocks } : {}),
        stop: finish,
        ...(completedCalls.length > 0 ? { toolCalls: completedCalls } : {}),
        ...(hasUsage ? { usage: { ...this.tally.usage }, finalFields: [...this.tally.final] } : {}),
      };
      this.completed = true;
    }
  }

  finish(): Extract<ModelEvent, { type: 'result' }> {
    if (!this.completed || this.pendingResult === undefined) {
      throw new DecoderIncompleteStreamError();
    }
    return this.pendingResult;
  }
}

/** Decode one OpenAI Responses SSE stream under the selected catalog entry's dual byte ceilings. */
export async function* streamOpenaiResponses(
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

  const url = provider.baseUrl === undefined
    ? new URL(provider.endpoint.url)
    : new URL('responses', provider.baseUrl.replace(/\/?$/, '/'));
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
    body: JSON.stringify(wireOpenaiResponsesInput(payload, activeModelKey)),
  });

  const decoder = new ResponsesStreamDecoder({
    semanticLimit,
    toolChoice: payload.toolChoice,
  });
  yield* runSseStream(response, transportLimit, decoder, signal, started);
}

export const openaiResponses: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    const effectiveProvider = entry !== undefined ? resolveEffectiveProvider(request.provider, entry) : request.provider;
    const effectiveRequest = effectiveProvider === request.provider ? request : { ...request, provider: effectiveProvider };
    const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
    return streamOpenaiResponses(effectiveRequest, signal, capabilityEntry);
  },
};
