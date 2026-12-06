/** Wire vocabulary of one model send: payload, stream events and complete result. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type {
  ContentBlock,
  ImageMediaType,
  InputContentPart,
  ModelMessagePart,
  StoredMessagePart,
  Usage,
  UsageField,
} from '../definitions/content.js';
import type { Provider } from '../definitions/provider.js';

export type {
  ContentBlock,
  ImageMediaType,
  InputContentPart,
  ModelMessagePart,
  StoredMessagePart,
  Usage,
  UsageField,
};

export type ModelToolCall = { id: string; name: string; arguments: string };

export type ModelMessage =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string; parts?: readonly ModelMessagePart[] }
  | {
      role: 'assistant';
      content: string;
      model?: string;
      modelBindingHash?: string;
      toolCalls?: ModelToolCall[];
      blocks?: ContentBlock[];
    }
  | { role: 'tool'; content: string; callId: string; name?: string; parts?: readonly ModelMessagePart[]; isError?: boolean }
  | {
      role: 'event';
      event: string;
      content: string;
      meta?: Readonly<Record<string, unknown>>;
      parts?: readonly ModelMessagePart[];
    };

export type ModelTool = { name: string; description: string; parameters: unknown };

export type ModelResponseFormat = {
  readonly type: 'json_schema';
  readonly name: string;
  readonly schema: Record<string, unknown>;
};

export type ModelPayload = {
  model: string;
  /** Optional catalog model key (`<providerId>/<modelId>`) for unified same-origin reasoning gating across protocols & token estimation. */
  activeModelKey?: string;
  /** Optional route fingerprint (`modelBindingHash`) for same-key gateway/wireModel hot-switch gating. */
  activeModelBindingHash?: string;
  messages: ModelMessage[];
  tools?: readonly ModelTool[];
  /** Explicit tool choice override (`'none'` used by `conversation.sideband` to preserve Prefix KV Cache). */
  toolChoice?: 'auto' | 'none';
  /** Optional JSON Schema response format constraint for structured sideband / compaction outputs. */
  responseFormat?: ModelResponseFormat;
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
