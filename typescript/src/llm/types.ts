/** Wire vocabulary of one model send: payload, stream events and complete result. */
import type { Provider } from '../definitions/provider.js';

export type UsageField = 'input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning';

export type Usage = {
  input?: number;
  output?: number;
  cacheRead?: number;
  cacheWrite?: number;
  reasoning?: number;
};

export type ModelToolCall = { id: string; name: string; arguments: string };

export type ContentBlock = { type: 'text' | 'reasoning'; text: string };

export type ModelMessage =
  | { role: 'system' | 'user'; content: string }
  | { role: 'assistant'; content: string; toolCalls?: ModelToolCall[]; blocks?: ContentBlock[] }
  | { role: 'tool'; content: string; callId: string };

export type ModelTool = { name: string; description: string; parameters: unknown };

export type ModelPayload = {
  model: string;
  messages: ModelMessage[];
  tools?: readonly ModelTool[];
  maxOutputTokens: number;
};

export type ModelResult = {
  text: string;
  blocks?: ContentBlock[];
  stop: 'stop' | 'tools' | 'length';
  toolCalls?: ModelToolCall[];
  usage?: Usage;
  finalFields?: UsageField[];
};

export type ModelEvent =
  | { type: 'delta'; kind: ContentBlock['type']; text: string; blockIndex?: number }
  | { type: 'usage'; usage: Usage; finalFields?: UsageField[] }
  | ({ type: 'result' } & ModelResult);

export type ModelRequest = {
  provider: Provider;
  payload: ModelPayload;
  secret: string;
  /** Built-in transport evidence. Not a stream event, so existing consumers stay exhaustive.

      The built-in adapter calls this once after a 2xx `text/event-stream` response
      has headers and a body, and before it reads the first token. A custom adapter
      may call it at an equivalent point. Absent means that adapter has no earlier
      evidence; the attempt then confirms from the first provider event instead. */
  onTransportConfirmed?: () => void;
};

export type ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent>;
};
