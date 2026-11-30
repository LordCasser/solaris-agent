/** Built-in stateless OpenAI Responses API (`POST /responses`, `store: false`) streaming adapter. */
import type { Provider, ProviderModel } from '../definitions/provider.js';
import { ModelError } from '../errors/modelError.js';
import {
  boundedBody,
  ceilings,
  countSemantic,
  eventStreamType,
  foldUsage,
  FRAME_LIMIT,
  isRecord,
  nonSseError,
  responseError,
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
  sawDelta: boolean;
};

function hasImagePart(parts: readonly ModelMessagePart[] | undefined): boolean {
  return parts !== undefined && parts.some(p => p.type === 'image' && typeof p.data === 'string' && p.data !== '');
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

/** Build the stateless OpenAI Responses JSON payload (`store: false`, never `previous_response_id`). */
export function wireOpenaiResponsesInput(
  payload: ModelPayload,
  activeModelKey?: string,
): Record<string, unknown> {
  const systemParts: string[] = [];
  const input: Array<Record<string, unknown>> = [];

  for (const message of payload.messages) {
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
      const hasNonEmptyOriginModel = typeof message.model === 'string' && message.model !== '';
      const sameOriginModel = message.synthetic !== true
        && hasNonEmptyOriginModel
        && (activeModelKey === undefined || message.model === activeModelKey);
      if (sameOriginModel) {
        for (const block of message.blocks ?? []) {
          if (block.type === 'reasoning' && typeof block.encryptedContent === 'string' && block.encryptedContent !== '') {
            input.push({
              type: 'reasoning',
              ...(typeof block.reasoningId === 'string' && block.reasoningId !== '' ? { id: block.reasoningId } : {}),
              summary: block.text.length > 0 ? [{ type: 'summary_text', text: block.text }] : [],
              encrypted_content: block.encryptedContent,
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
      input.push({
        type: 'function_call_output',
        call_id: message.callId,
        output: encodeToolOutput(message),
      });
    }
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
    ...(tools ? { tools } : {}),
    ...(payload.toolChoice !== undefined ? { tool_choice: payload.toolChoice } : {}),
    ...(payload.effort !== undefined
      ? { reasoning: { effort: payload.effort, summary: 'auto' } }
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
): AsyncGenerator<ModelEvent> {
  const { provider, payload, secret } = request;
  const selected = arguments.length >= 3 ? entry : uniqueWireEntry(provider, payload.model);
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
    response = await fetch(url, {
      method: 'POST',
      signal,
      redirect: 'manual',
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
  } catch {
    signal.throwIfAborted();
    emitTransportDiagnostic('send-exception', started);
    throw new ModelError('transport', true);
  }

  if (!response.ok) {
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
    const failure = responseError(response.status, code);
    if (failure.code === 'transport') emitTransportDiagnostic('http-response-5xx', started, { status: response.status });
    throw failure;
  }

  if (!eventStreamType(response.headers.get('content-type'))) {
    const { sample, truncated, bytes } = await boundedBody(response);
    throw nonSseError(response.status, sample, truncated, started, bytes);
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
  const messageSawTextDelta = new Set<number>();
  const toolCallsByIndex = new Map<number, PartialResponsesCall>();
  const indexByItemId = new Map<string, number>();

  let finish: ModelResult['stop'] | undefined;
  let completed = false;
  let tally: UsageTally = { usage: {}, final: new Set() };
  let finalUsage: Usage | undefined;
  let finalFields: UsageField[] = [];

  const appendText = (value: string): void => {
    if (!value) return;
    const last = blocks.at(-1);
    if (last?.type === 'text') last.text += value;
    else blocks.push({ type: 'text', text: value });
  };

  const getOrCreateReasoning = (outputIndex: number, itemId?: string, encryptedContent?: string): ActiveReasoningItem => {
    let active = reasoningByIndex.get(outputIndex);
    if (active === undefined) {
      const block: Extract<ContentBlock, { type: 'reasoning' }> = {
        type: 'reasoning',
        text: '',
        ...(itemId ? { reasoningId: itemId } : {}),
        ...(encryptedContent ? { encryptedContent } : {}),
      };
      active = { block, attached: false, sawDelta: false };
      reasoningByIndex.set(outputIndex, active);
    } else {
      if (itemId && !active.block.reasoningId) active.block.reasoningId = itemId;
      if (encryptedContent) active.block.encryptedContent = encryptedContent;
    }
    return active;
  };

  const attachReasoningIfNeeded = (active: ActiveReasoningItem): void => {
    if (!active.attached) {
      blocks.push(active.block);
      active.attached = true;
    }
  };

  const resolveOutputIndex = (raw: Record<string, unknown>): number => {
    if (typeof raw.output_index === 'number' && Number.isInteger(raw.output_index) && raw.output_index >= 0) {
      if (typeof raw.item_id === 'string' && raw.item_id !== '') {
        indexByItemId.set(raw.item_id, raw.output_index);
      }
      return raw.output_index;
    }
    if (typeof raw.item_id === 'string' && indexByItemId.has(raw.item_id)) {
      return indexByItemId.get(raw.item_id)!;
    }
    return 0;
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
          const outIdx = resolveOutputIndex(raw);
          const itemId = typeof item.id === 'string' ? item.id : '';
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
          const outIdx = resolveOutputIndex(raw);
          messageSawTextDelta.add(outIdx);
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          text += raw.delta;
          appendText(raw.delta);
          if (raw.delta.length > 0) {
            yield { type: 'delta', kind: 'text', text: raw.delta };
          }
          continue;
        }

        if (eventType === 'response.reasoning_summary_text.delta' || eventType === 'response.reasoning_text.delta') {
          if (typeof raw.delta !== 'string') throw new ModelError('invalid-stream');
          const outIdx = resolveOutputIndex(raw);
          semantic = countSemantic(semantic, raw.delta, semanticLimit);
          const active = getOrCreateReasoning(outIdx);
          active.sawDelta = true;
          if (raw.delta.length > 0) {
            attachReasoningIfNeeded(active);
            active.block.text += raw.delta;
            yield { type: 'delta', kind: 'reasoning', text: raw.delta };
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
          const outIdx = resolveOutputIndex(raw);
          const itemId = typeof item.id === 'string' && item.id !== '' ? item.id : undefined;

          if (item.type === 'reasoning') {
            const enc = typeof item.encrypted_content === 'string' && item.encrypted_content !== ''
              ? item.encrypted_content
              : undefined;
            const active = getOrCreateReasoning(outIdx, itemId, enc);
            if (!active.sawDelta && Array.isArray(item.summary)) {
              const summaryText = item.summary
                .filter((s): s is Record<string, unknown> => isRecord(s) && typeof s.text === 'string')
                .map(s => s.text as string)
                .join('');
              if (summaryText.length > 0) {
                semantic = countSemantic(semantic, summaryText, semanticLimit);
                active.block.text += summaryText;
                attachReasoningIfNeeded(active);
                yield { type: 'delta', kind: 'reasoning', text: summaryText };
              }
            }
            if (active.block.text.length > 0 || active.block.encryptedContent !== undefined) {
              attachReasoningIfNeeded(active);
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
          } else if (item.type === 'message' && !messageSawTextDelta.has(outIdx) && Array.isArray(item.content)) {
            for (const part of item.content) {
              if (isRecord(part) && part.type === 'output_text' && typeof part.text === 'string' && part.text.length > 0) {
                semantic = countSemantic(semantic, part.text, semanticLimit);
                text += part.text;
                appendText(part.text);
                yield { type: 'delta', kind: 'text', text: part.text };
              }
            }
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
      throw new ModelError('incomplete-stream', true);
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
    emitTransportDiagnostic('stream-read-exception', started, { bytes: total });
    throw new ModelError('transport', true);
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export const openaiResponses: ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const entry = uniqueWireEntry(request.provider, request.payload.model);
    return streamOpenaiResponses(request, signal, entry);
  },
};
