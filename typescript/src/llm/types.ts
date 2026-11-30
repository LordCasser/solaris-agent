/** Wire vocabulary of one model send: payload, stream events and complete result. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { Provider } from '../definitions/provider.js';

export type UsageField = 'input' | 'output' | 'cacheRead' | 'cacheWrite' | 'reasoning';

export type Usage = {
  input?: number;
  output?: number;
  cacheRead?: number;
  cacheWrite?: number;
  reasoning?: number;
};

export type ImageMediaType = 'image/png' | 'image/jpeg' | 'image/webp' | 'image/gif';

export type InputContentPart =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'image'; readonly mediaType: ImageMediaType; readonly data: string };

export type StoredMessagePart =
  | { readonly type: 'text'; readonly text: string }
  | {
      readonly type: 'image';
      readonly mediaType: ImageMediaType;
      readonly bytes: number;
      readonly sha256?: string;
      readonly data?: string;
      readonly artifactRef?: string;
      readonly width?: number;
      readonly height?: number;
    };

export type ModelMessagePart =
  | { readonly type: 'text'; readonly text: string }
  | {
      readonly type: 'image';
      readonly mediaType: ImageMediaType;
      readonly bytes?: number;
      readonly sha256?: string;
      readonly data?: string;
      readonly artifactRef?: string;
      readonly width?: number;
      readonly height?: number;
    };

export type ModelToolCall = { id: string; name: string; arguments: string };

export type ContentBlock =
  | { type: 'text'; text: string }
  | {
      type: 'reasoning';
      text: string;
      signature?: string;
      redactedData?: string;
      encryptedContent?: string;
      reasoningId?: string;
    };

export type ModelMessage =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string; parts?: readonly ModelMessagePart[] }
  | { role: 'assistant'; content: string; model?: string; toolCalls?: ModelToolCall[]; blocks?: ContentBlock[]; synthetic?: true }
  | { role: 'tool'; content: string; callId: string; parts?: readonly ModelMessagePart[]; isError?: boolean; synthetic?: true };

export type ModelTool = { name: string; description: string; parameters: unknown };

export type ModelPayload = {
  model: string;
  messages: ModelMessage[];
  tools?: readonly ModelTool[];
  /** Explicit tool choice override (`'none'` used by `conversation.sideband` to preserve Prefix KV Cache). */
  toolChoice?: 'auto' | 'none';
  /** Optional JSON Schema response format constraint for structured sideband / compaction outputs. */
  responseFormat?: {
    readonly type: 'json_schema';
    readonly name: string;
    readonly schema: Record<string, unknown>;
  };
  maxOutputTokens: number;
  effort?: ReasoningEffort;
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
  onTransportConfirmed?: () => void;
};

export type ProviderProtocol = {
  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent>;
};
