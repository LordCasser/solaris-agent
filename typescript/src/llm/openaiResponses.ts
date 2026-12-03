/** Built-in stateless OpenAI Responses API (`POST /responses`, `store: false`) streaming adapter. */
import {
  resolveEffectiveProvider,
  stripModelTransportOverrides,
  type ProviderModel,
} from '../definitions/provider.js';
import { LAYER7_NOTICE_NAMES } from '../definitions/tool.js';
import { ModelError } from '../errors/modelError.js';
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

function normalizeResponsesUsage(raw: unknown): Usage {
  if (!isRecord(raw)) throw new ModelError('invalid-usage');
  const inputDetails = isRecord(raw.input_tokens_details) ? raw.input_tokens_details : undefined;
  const outputDetails = isRecord(raw.output_tokens_details) ? raw.output_tokens_details : undefined;
  return usage({
    ...(raw.input_tokens !== undefined ? { input: raw.input_tokens as number } : {}),
    ...(raw.output_tokens !== undefined ? { output: raw.output_tokens as number } : {}),
    ...(inputDetails?.cached_tokens !== undefined ? { cacheRead: inputDetails.cached_tokens as number } : {}),
    ...(inputDetails?.cache_write_tokens !== undefined ? { cacheWrite: inputDetails.cache_write_tokens as number } : {}),
    ...(outputDetails?.reasoning_tokens !== undefined ? { reasoning: outputDetails.reasoning_tokens as number } : {}),
  });
}

function finalizeToolCalls(calls: Map<number, PartialResponsesCall>): ModelToolCall[] {
  const ordered = [...calls.values()].sort((a, b) => a.outputIndex - b.outputIndex);
  const ids = new Set<string>();
  const out: ModelToolCall[] = [];
  for (const entry of ordered) {
    const id = entry.callId || entry.itemId;
    if (!id || !entry.name || ids.has(id)) throw new ModelError('invalid-stream');
    ids.add(id);
    out.push({
      id,
      name: entry.name,
      arguments: entry.arguments === '' ? '{}' : entry.arguments,
    });
  }
  return out;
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
  const started = Date.now();

  const url = provider.baseUrl === undefined
    ? new URL(provider.endpoint.url)
    : new URL('responses', provider.baseUrl.replace(/\/?$/, '/'));
  for (const [name, value] of Object.entries(provider.endpoint?.query ?? {})) {
    url.searchParams.append(name, value);
  }

  let response: Response;
  try {
    response = await postSseRequest(url, {
      signal,
      headers: [
        ...Object.entries(provider.endpoint?.headers ?? {}),
        ['content-type', 'application/json'],
        ['accept', 'text/event-stream'],
        provider.auth.scheme === 'bearer'
          ? ['authorization', `Bearer ${secret}`]
          : [provider.auth.header ?? 'x-api-key', secret],
      ],
      body: JSON.stringify(wireOpenaiResponsesInput(payload, activeModelKey)),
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
  const reasoningByIndex = new Map<number, ActiveReasoningItem>();
  const messageTextCaptured = new Set<number>();
  let sawUnindexedTextDelta = false;
  const toolCallsByIndex = new Map<number, PartialResponsesCall>();
  const indexByItemId = new Map<string, number>();
  let nextOutputIndex = 0;

  let finish: ModelResult['stop'] | undefined;
  let completed = false;
  let tally: UsageTally = { usage: {}, final: new Set() };
  let finalUsage: Usage | undefined;
  let finalFields: UsageField[] = [];

  const claimOutputIndex = (idx: number): number => {
    if (idx + 1 > nextOutputIndex) nextOutputIndex = idx + 1;
    return idx;
  };

  const appendText = (value: string): void => {
    if (!value) return;
    const last = blocks.at(-1);
    if (last?.type === 'text') last.text += value;
    else blocks.push({ type: 'text', text: value });
  };

  const syncReasoningBlock = (active: ActiveReasoningItem): void => {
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
  };

  const getOrCreateReasoning = (
    outputIndex: number,
    itemId?: string,
    encryptedContent?: string,
  ): ActiveReasoningItem => {
    let active = reasoningByIndex.get(outputIndex);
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
        ...(itemId ? { reasoningId: itemId } : {}),
        ...(encryptedContent ? { encryptedContent } : {}),
      };
      syncReasoningBlock(active);
      reasoningByIndex.set(outputIndex, active);
    } else {
      if (itemId && !active.reasoningId) active.reasoningId = itemId;
      if (encryptedContent) active.encryptedContent = encryptedContent;
      syncReasoningBlock(active);
    }
    return active;
  };

  const attachReasoningIfNeeded = (active: ActiveReasoningItem): void => {
    if (!active.attached) {
      blocks.push(active.block);
      active.attached = true;
    }
  };

  const applyReasoningItem = (
    outIdx: number,
    item: Record<string, unknown>,
    itemId: string | undefined,
  ): string[] => {
    const enc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
      ? item.encrypted_content
      : undefined;
    const summaryFallback = extractReasoningParts(item.summary, 'summary_text');
    const contentFallback = extractReasoningParts(item.content, 'reasoning_text');
    const existing = reasoningByIndex.get(outIdx);
    if (existing === undefined && enc === undefined && summaryFallback === '' && contentFallback === '') {
      return [];
    }
    const active = getOrCreateReasoning(outIdx, itemId, enc);
    const emittedDeltas: string[] = [];
    if (active.summaryText.length === 0 && summaryFallback.length > 0) {
      semantic = countSemantic(semantic, summaryFallback, semanticLimit);
      active.summaryText = summaryFallback;
      emittedDeltas.push(summaryFallback);
    }
    if (active.contentText.length === 0 && contentFallback.length > 0) {
      semantic = countSemantic(semantic, contentFallback, semanticLimit);
      active.contentText = contentFallback;
      emittedDeltas.push(contentFallback);
    }
    syncReasoningBlock(active);
    if (active.block.text.length > 0 || active.summaryText.length > 0 || active.encryptedContent !== undefined) {
      attachReasoningIfNeeded(active);
    }
    return emittedDeltas;
  };

  const resolveOutputIndex = (raw: Record<string, unknown>, fallbackItemId?: string): number => {
    const rawItemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
    const fbItemId = fallbackItemId !== undefined && fallbackItemId !== '' ? fallbackItemId : undefined;
    if (typeof raw.output_index === 'number' && Number.isInteger(raw.output_index) && raw.output_index >= 0) {
      const idx = claimOutputIndex(raw.output_index);
      if (rawItemId !== undefined) indexByItemId.set(rawItemId, idx);
      if (fbItemId !== undefined) indexByItemId.set(fbItemId, idx);
      return idx;
    }
    if (rawItemId !== undefined && indexByItemId.has(rawItemId)) {
      return indexByItemId.get(rawItemId)!;
    }
    if (fbItemId !== undefined && indexByItemId.has(fbItemId)) {
      return indexByItemId.get(fbItemId)!;
    }
    const idKey = rawItemId ?? fbItemId;
    if (idKey !== undefined) {
      const allocated = nextOutputIndex++;
      indexByItemId.set(idKey, allocated);
      if (fbItemId !== undefined && fbItemId !== idKey) {
        indexByItemId.set(fbItemId, allocated);
      }
      return allocated;
    }
    return claimOutputIndex(0);
  };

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
        if (completed) throw new ModelError('invalid-stream');

        let raw: unknown;
        try {
          raw = JSON.parse(encoded);
        } catch {
          throw new ModelError('invalid-stream');
        }
        if (!isRecord(raw)) throw new ModelError('invalid-stream');
        const eventType = typeof raw.type === 'string' ? raw.type : sseEvent;

        if (eventType === 'error' || raw.error !== undefined) {
          throw streamError(raw.error ?? raw, started, total);
        }
        if (eventType === 'response.failed') {
          const respObj = isRecord(raw.response) ? raw.response : undefined;
          throw streamError(respObj?.error ?? raw, started, total);
        }

        if (eventType === 'response.output_item.added') {
          const item = raw.item;
          if (!isRecord(item)) continue;
          const itemId = typeof item.id === 'string' ? item.id : '';
          const outIdx = resolveOutputIndex(raw, itemId || undefined);
          if (itemId) indexByItemId.set(itemId, outIdx);

          if (item.type === 'function_call') {
            if (!toolCallsByIndex.has(outIdx) && toolCallsByIndex.size >= 64) {
              throw new ModelError('invalid-stream');
            }
            const initialArgs = typeof item.arguments === 'string' ? item.arguments : '';
            if (initialArgs) semantic = countSemantic(semantic, initialArgs, semanticLimit);
            toolCallsByIndex.set(outIdx, {
              outputIndex: outIdx,
              itemId,
              callId: typeof item.call_id === 'string' ? item.call_id : '',
              name: typeof item.name === 'string' ? item.name : '',
              arguments: initialArgs,
              sawDelta: false,
            });
          } else if (item.type === 'reasoning') {
            const enc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
              ? item.encrypted_content
              : undefined;
            const active = getOrCreateReasoning(outIdx, itemId || undefined, enc);
            if (enc !== undefined) attachReasoningIfNeeded(active);
          }
          continue;
        }

        if (eventType === 'response.output_text.delta') {
          if (typeof raw.delta !== 'string') throw new ModelError('invalid-stream');
          const hasExplicitIndex = (typeof raw.output_index === 'number' && Number.isInteger(raw.output_index) && raw.output_index >= 0)
            || (typeof raw.item_id === 'string' && indexByItemId.has(raw.item_id));
          if (!hasExplicitIndex) sawUnindexedTextDelta = true;
          const outIdx = resolveOutputIndex(raw);
          messageTextCaptured.add(outIdx);
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          text += raw.delta;
          appendText(raw.delta);
          if (raw.delta.length > 0) {
            yield { type: 'delta', kind: 'text', text: raw.delta };
          }
          continue;
        }

        if (eventType === 'response.reasoning_summary_text.delta') {
          if (typeof raw.delta !== 'string') throw new ModelError('invalid-stream');
          const outIdx = resolveOutputIndex(raw);
          const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          const active = getOrCreateReasoning(outIdx, itemId);
          if (raw.delta.length > 0) {
            active.sawSummaryDelta = true;
            active.summaryText += raw.delta;
            syncReasoningBlock(active);
            attachReasoningIfNeeded(active);
            yield { type: 'delta', kind: 'reasoning', text: raw.delta };
          }
          continue;
        }

        if (eventType === 'response.reasoning_text.delta') {
          if (typeof raw.delta !== 'string') throw new ModelError('invalid-stream');
          const outIdx = resolveOutputIndex(raw);
          const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          const active = getOrCreateReasoning(outIdx, itemId);
          if (raw.delta.length > 0) {
            active.sawContentDelta = true;
            active.contentText += raw.delta;
            syncReasoningBlock(active);
            attachReasoningIfNeeded(active);
            yield { type: 'delta', kind: 'reasoning', text: raw.delta };
          }
          continue;
        }

        if (eventType === 'response.reasoning_summary_text.done') {
          if (typeof raw.text === 'string' && raw.text.length > 0) {
            const outIdx = resolveOutputIndex(raw);
            const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
            const active = getOrCreateReasoning(outIdx, itemId);
            if (!active.sawSummaryDelta || active.summaryText.length === 0) {
              semantic = countSemantic(semantic, raw.text, semanticLimit);
              active.summaryText += raw.text;
              syncReasoningBlock(active);
              attachReasoningIfNeeded(active);
              yield { type: 'delta', kind: 'reasoning', text: raw.text };
            }
          }
          continue;
        }

        if (eventType === 'response.reasoning_text.done') {
          if (typeof raw.text === 'string' && raw.text.length > 0) {
            const outIdx = resolveOutputIndex(raw);
            const itemId = typeof raw.item_id === 'string' && raw.item_id !== '' ? raw.item_id : undefined;
            const active = getOrCreateReasoning(outIdx, itemId);
            if (!active.sawContentDelta || active.contentText.length === 0) {
              semantic = countSemantic(semantic, raw.text, semanticLimit);
              active.contentText += raw.text;
              syncReasoningBlock(active);
              attachReasoningIfNeeded(active);
              yield { type: 'delta', kind: 'reasoning', text: raw.text };
            }
          }
          continue;
        }

        if (eventType === 'response.function_call_arguments.delta') {
          if (typeof raw.delta !== 'string') throw new ModelError('invalid-stream');
          const outIdx = resolveOutputIndex(raw);
          if (!toolCallsByIndex.has(outIdx) && toolCallsByIndex.size >= 64) {
            throw new ModelError('invalid-stream');
          }
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          const entryCall = toolCallsByIndex.get(outIdx) ?? {
            outputIndex: outIdx,
            itemId: typeof raw.item_id === 'string' ? raw.item_id : '',
            callId: '',
            name: '',
            arguments: '',
            sawDelta: false,
          };
          if (!entryCall.sawDelta) {
            entryCall.arguments = raw.delta;
            entryCall.sawDelta = true;
          } else {
            entryCall.arguments += raw.delta;
          }
          toolCallsByIndex.set(outIdx, entryCall);
          continue;
        }

        if (eventType === 'response.output_item.done') {
          const item = raw.item;
          if (!isRecord(item)) continue;
          const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
          const outIdx = resolveOutputIndex(raw, itemId);
          if (itemId) indexByItemId.set(itemId, outIdx);

          if (item.type === 'reasoning') {
            const deltas = applyReasoningItem(outIdx, item, itemId);
            for (const d of deltas) {
              yield { type: 'delta', kind: 'reasoning', text: d };
            }
          } else if (item.type === 'function_call') {
            if (!toolCallsByIndex.has(outIdx) && toolCallsByIndex.size >= 64) {
              throw new ModelError('invalid-stream');
            }
            const existing = toolCallsByIndex.get(outIdx) ?? {
              outputIndex: outIdx,
              itemId: itemId ?? '',
              callId: '',
              name: '',
              arguments: '',
              sawDelta: false,
            };
            if (typeof item.call_id === 'string' && item.call_id !== '') existing.callId = item.call_id;
            if (itemId && !existing.itemId) existing.itemId = itemId;
            if (typeof item.name === 'string' && item.name !== '') existing.name = item.name;
            if (!existing.sawDelta && typeof item.arguments === 'string' && existing.arguments === '') {
              semantic = countSemantic(semantic, item.arguments, semanticLimit);
              existing.arguments = item.arguments;
            }
            toolCallsByIndex.set(outIdx, existing);
          } else if (
            item.type === 'message'
            && !messageTextCaptured.has(outIdx)
            && !(sawUnindexedTextDelta && text.length > 0)
            && Array.isArray(item.content)
          ) {
            let extractedAny = false;
            for (const part of item.content) {
              if (isRecord(part) && part.type === 'output_text' && typeof part.text === 'string' && part.text.length > 0) {
                extractedAny = true;
                semantic = countSemantic(semantic, part.text, semanticLimit);
                text += part.text;
                appendText(part.text);
                yield { type: 'delta', kind: 'text', text: part.text };
              }
            }
            if (extractedAny) messageTextCaptured.add(outIdx);
          }
          continue;
        }

        if (eventType === 'response.completed' || eventType === 'response.incomplete') {
          const respObj = isRecord(raw.response) ? raw.response : raw;
          if (respObj.usage !== undefined && respObj.usage !== null) {
            const block = normalizeResponsesUsage(respObj.usage);
            const folded = foldUsage(tally, block, true);
            tally = folded.tally;
            finalUsage = tally.usage;
            finalFields = folded.finalFields;
            yield { type: 'usage', usage: finalUsage, finalFields };
          }

          const status = typeof respObj.status === 'string'
            ? respObj.status
            : eventType === 'response.incomplete'
              ? 'incomplete'
              : 'completed';
          if (status === 'failed') {
            throw streamError(respObj.error ?? respObj, started, total);
          }

          // Fallback extraction from `response.output` when items were not already streamed.
          if (Array.isArray(respObj.output)) {
            for (const [idx, item] of respObj.output.entries()) {
              if (!isRecord(item)) continue;
              const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;
              if (item.type === 'reasoning') {
                let outIdx: number;
                if (itemId !== undefined && indexByItemId.has(itemId)) {
                  outIdx = indexByItemId.get(itemId)!;
                } else {
                  const existingAtIdx = reasoningByIndex.get(idx);
                  const itemSummaryText = extractReasoningParts(item.summary, 'summary_text');
                  const itemContentText = extractReasoningParts(item.content, 'reasoning_text');
                  const itemEnc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
                    ? item.encrypted_content
                    : undefined;
                  const collidesWithOtherSlot = toolCallsByIndex.has(idx) || messageTextCaptured.has(idx);
                  const collidesWithOtherReasoning = existingAtIdx !== undefined && (
                    existingAtIdx.reasoningId !== undefined
                    || (existingAtIdx.contentText.length > 0 && itemContentText !== '' && existingAtIdx.contentText !== itemContentText)
                    || (existingAtIdx.summaryText.length > 0 && itemSummaryText !== '' && existingAtIdx.summaryText !== itemSummaryText)
                    || (existingAtIdx.encryptedContent !== undefined && itemEnc !== undefined && existingAtIdx.encryptedContent !== itemEnc)
                  );
                  outIdx = (collidesWithOtherSlot || collidesWithOtherReasoning)
                    ? nextOutputIndex++
                    : claimOutputIndex(idx);
                  if (itemId !== undefined) indexByItemId.set(itemId, outIdx);
                }
                const deltas = applyReasoningItem(outIdx, item, itemId);
                for (const d of deltas) {
                  yield { type: 'delta', kind: 'reasoning', text: d };
                }
              } else if (item.type === 'message') {
                const outIdx = itemId !== undefined && indexByItemId.has(itemId)
                  ? indexByItemId.get(itemId)!
                  : claimOutputIndex(idx);
                if (!messageTextCaptured.has(outIdx) && !(sawUnindexedTextDelta && text.length > 0) && Array.isArray(item.content)) {
                  let extractedAny = false;
                  for (const part of item.content) {
                    if (isRecord(part) && part.type === 'output_text' && typeof part.text === 'string' && part.text.length > 0) {
                      extractedAny = true;
                      semantic = countSemantic(semantic, part.text, semanticLimit);
                      text += part.text;
                      appendText(part.text);
                      yield { type: 'delta', kind: 'text', text: part.text };
                    }
                  }
                  if (extractedAny) {
                    messageTextCaptured.add(outIdx);
                    if (itemId !== undefined) indexByItemId.set(itemId, outIdx);
                  }
                }
              } else if (item.type === 'function_call') {
                const itemCallId = typeof item.call_id === 'string' && item.call_id !== '' ? item.call_id : '';
                let existing: PartialResponsesCall | undefined;
                if (itemId !== undefined && indexByItemId.has(itemId)) {
                  existing = toolCallsByIndex.get(indexByItemId.get(itemId)!);
                }
                if (existing === undefined && (itemCallId !== '' || itemId !== undefined)) {
                  for (const candidate of toolCallsByIndex.values()) {
                    if (
                      (itemCallId !== '' && candidate.callId === itemCallId)
                      || (itemId !== undefined && candidate.itemId === itemId)
                    ) {
                      existing = candidate;
                      break;
                    }
                  }
                }
                if (existing === undefined) {
                  const atIdx = toolCallsByIndex.get(idx);
                  if (
                    atIdx !== undefined
                    && (itemCallId === '' || atIdx.callId === '' || atIdx.callId === itemCallId)
                    && (itemId === undefined || atIdx.itemId === '' || atIdx.itemId === itemId)
                  ) {
                    existing = atIdx;
                  }
                }
                if (existing === undefined) {
                  if (toolCallsByIndex.size >= 64) {
                    throw new ModelError('invalid-stream');
                  }
                  const slotIdx = (toolCallsByIndex.has(idx) || reasoningByIndex.has(idx) || messageTextCaptured.has(idx))
                    ? nextOutputIndex++
                    : claimOutputIndex(idx);
                  if (itemId !== undefined) indexByItemId.set(itemId, slotIdx);
                  const args = typeof item.arguments === 'string' ? item.arguments : '';
                  if (args.length > 0) semantic = countSemantic(semantic, args, semanticLimit);
                  toolCallsByIndex.set(slotIdx, {
                    outputIndex: slotIdx,
                    itemId: itemId ?? '',
                    callId: itemCallId,
                    name: typeof item.name === 'string' ? item.name : '',
                    arguments: args,
                    sawDelta: false,
                  });
                } else {
                  if (itemCallId !== '' && existing.callId === '') existing.callId = itemCallId;
                  if (itemId !== undefined && existing.itemId === '') existing.itemId = itemId;
                  if (itemId !== undefined && !indexByItemId.has(itemId)) indexByItemId.set(itemId, existing.outputIndex);
                  if (typeof item.name === 'string' && item.name !== '' && existing.name === '') {
                    existing.name = item.name;
                  }
                  if (!existing.sawDelta && typeof item.arguments === 'string' && existing.arguments === '' && item.arguments.length > 0) {
                    semantic = countSemantic(semantic, item.arguments, semanticLimit);
                    existing.arguments = item.arguments;
                  }
                }
              }
            }
          }

          if (status === 'incomplete' || eventType === 'response.incomplete') {
            const details = isRecord(respObj.incomplete_details) ? respObj.incomplete_details : undefined;
            if (details?.reason === 'max_output_tokens') {
              finish = 'length';
            } else {
              throw new ModelError('unsupported-finish-reason');
            }
          } else {
            finish = toolCallsByIndex.size > 0 ? 'tools' : 'stop';
          }
          completed = true;
        }
      }
      if (bufferBytes > FRAME_LIMIT) throw new ModelError('model-stream-too-large');
    }

    if (!completed || !finish || buffer.trim()) {
      throw incompleteStreamError(started, total);
    }
    for (const active of reasoningByIndex.values()) {
      syncReasoningBlock(active);
    }
    if (payload.toolChoice === 'none' && toolCallsByIndex.size > 0) {
      throw new ModelError('invalid-stream');
    }
    const completedCalls = finish === 'length' ? [] : finalizeToolCalls(toolCallsByIndex);
    if (finish === 'stop' && completedCalls.length > 0) finish = 'tools';

    yield {
      type: 'result',
      text,
      ...(blocks.length > 0 ? { blocks } : {}),
      stop: finish,
      ...(completedCalls.length > 0 ? { toolCalls: completedCalls } : {}),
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

export const openaiResponses: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    const effectiveProvider = entry !== undefined ? resolveEffectiveProvider(request.provider, entry) : request.provider;
    const effectiveRequest = effectiveProvider === request.provider ? request : { ...request, provider: effectiveProvider };
    const capabilityEntry = entry !== undefined ? stripModelTransportOverrides(entry) : undefined;
    return streamOpenaiResponses(effectiveRequest, signal, capabilityEntry);
  },
};
