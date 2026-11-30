import {
  ModelError,
  type ContentBlock,
  type ModelEvent,
  type ModelMessage,
  type ModelPayload,
  type ModelRequest,
  type ModelResult,
  type ModelTool,
  type ModelToolCall,
  type ProviderProtocol,
  type Usage,
  type UsageField,
} from 'solaris-agent';

export type {
  ContentBlock,
  ModelEvent,
  ModelMessage,
  ModelPayload,
  ModelRequest,
  ModelResult,
  ModelTool,
  ModelToolCall,
  ProviderProtocol,
  Usage,
  UsageField,
};

const MAX_FRAME_BYTES = 512 * 1024;
const MIN_OUTPUT_BYTES = 512 * 1024;
const MIN_STREAM_BYTES = 16 * 1024 * 1024;

function usage(raw: Record<string, number | undefined>): Usage {
  const value: Usage = {};
  for (const [from, to] of [['prompt_tokens', 'input'], ['completion_tokens', 'output']] as const) {
    if (raw[from] !== undefined) value[to] = raw[from];
  }
  return value;
}

function wireMessage(message: ModelMessage): Record<string, unknown> {
  if (message.role === 'tool') {
    return { role: 'tool', tool_call_id: message.callId, content: message.content };
  }
  if (message.role === 'assistant' && message.toolCalls?.length) {
    return {
      role: 'assistant',
      content: message.content || null,
      tool_calls: message.toolCalls.map(call => ({
        id: call.id,
        type: 'function',
        function: { name: call.name, arguments: call.arguments },
      })),
    };
  }
  return { role: message.role, content: message.content };
}

export const budgetedChatCompletions: ProviderProtocol = {
  async *stream(request, signal) {
    const { provider, payload, secret } = request;
    const outputLimit = Math.max(MIN_OUTPUT_BYTES, payload.maxOutputTokens * 12);
    const streamLimit = Math.max(MIN_STREAM_BYTES, payload.maxOutputTokens * 1024);
    const url = provider.endpoint?.url
      ? new URL(provider.endpoint.url)
      : new URL('chat/completions', (provider.baseUrl ?? '').replace(/\/?$/, '/'));
    const body: Record<string, unknown> = {
      model: payload.model,
      messages: payload.messages.map(wireMessage),
      stream: true,
      stream_options: { include_usage: true },
      [provider.outputLimitField ?? 'max_completion_tokens']: payload.maxOutputTokens,
    };
    if (payload.tools?.length) {
      body.tools = payload.tools.map(tool => ({
        type: 'function',
        function: { name: tool.name, description: tool.description, parameters: tool.parameters },
      }));
    }
    if (payload.toolChoice !== undefined) body.tool_choice = payload.toolChoice;
    const response = await fetch(url, {
      method: 'POST',
      signal,
      redirect: 'manual',
      headers: {
        'content-type': 'application/json',
        accept: 'text/event-stream',
        ...(provider.auth.scheme === 'bearer' ? { authorization: `Bearer ${secret}` } : { 'x-api-key': secret }),
      },
      body: JSON.stringify(body),
    });
    if (!response.ok || !response.body) throw new ModelError('invalid-stream');
    const reader = response.body.getReader();
    const decoder = new TextDecoder('utf-8', { fatal: true });
    let buffer = '';
    let bufferBytes = 0;
    let total = 0;
    let outputBytes = 0;
    let reasoningBytes = 0;
    let text = '';
    let done = false;
    const blocks: ContentBlock[] = [];
    let finish: ModelResult['stop'] | undefined;
    const append = (kind: ContentBlock['type'], value: string) => {
      if (!value) return;
      const last = blocks.at(-1);
      if (last?.type === kind) last.text += value;
      else blocks.push({ type: kind, text: value });
    };
    try {
      while (true) {
        const chunk = await reader.read();
        if (chunk.done) {
          const tail = decoder.decode();
          buffer += tail;
          bufferBytes += Buffer.byteLength(tail);
          if (bufferBytes > MAX_FRAME_BYTES) throw new ModelError('model-output-too-large');
          break;
        }
        total += chunk.value.byteLength;
        if (total > streamLimit) throw new ModelError('model-output-too-large');
        const decoded = decoder.decode(chunk.value, { stream: true });
        buffer += decoded;
        bufferBytes += Buffer.byteLength(decoded);
        let match: RegExpExecArray | null;
        while ((match = /\r?\n\r?\n/.exec(buffer))) {
          const frame = buffer.slice(0, match.index);
          buffer = buffer.slice(match.index + match[0].length);
          const frameBytes = Buffer.byteLength(frame);
          if (frameBytes > MAX_FRAME_BYTES) throw new ModelError('model-output-too-large');
          bufferBytes -= frameBytes + Buffer.byteLength(match[0]);
          const encoded = frame
            .split(/\r?\n/)
            .filter(line => line.startsWith('data:'))
            .map(line => line.slice(5).replace(/^ /, ''))
            .join('\n');
          if (!encoded) continue;
          if (encoded === '[DONE]') {
            done = true;
            continue;
          }
          const raw = JSON.parse(encoded) as {
            choices?: {
              index: number;
              delta?: { content?: string | null; reasoning_content?: string | null };
              finish_reason?: string | null;
              usage?: Record<string, number>;
            }[];
            usage?: Record<string, number>;
          };
          for (const choice of raw.choices ?? []) {
            if (choice.delta?.content) {
              outputBytes += Buffer.byteLength(choice.delta.content);
              if (outputBytes > outputLimit) throw new ModelError('model-output-too-large');
              text += choice.delta.content;
              append('text', choice.delta.content);
              yield { type: 'delta' as const, kind: 'text' as const, text: choice.delta.content };
            }
            if (choice.delta?.reasoning_content) {
              reasoningBytes += Buffer.byteLength(choice.delta.reasoning_content);
              if (reasoningBytes > outputLimit) throw new ModelError('model-output-too-large');
              append('reasoning', choice.delta.reasoning_content);
              yield { type: 'delta' as const, kind: 'reasoning' as const, text: choice.delta.reasoning_content };
            }
            if (choice.finish_reason) {
              finish = choice.finish_reason === 'length' ? 'length' : choice.finish_reason === 'stop' ? 'stop' : 'tools';
            }
          }
          if (raw.usage) yield { type: 'usage' as const, usage: usage(raw.usage), finalFields: [] };
        }
        if (bufferBytes > MAX_FRAME_BYTES) throw new ModelError('model-output-too-large');
      }
      if (!done || !finish) throw new ModelError('incomplete-stream', true);
      yield { type: 'result', text, ...(blocks.length ? { blocks } : {}), stop: finish };
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  },
};
