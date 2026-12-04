/** Durable conversation message DTOs shared between `records/conversation` and `records/runtimeEvent` (L1 leaf). */
import type { ContentBlock, StoredMessagePart } from '../definitions/content.js';

export type StoredToolCallEntry = {
  readonly callRef: string;
  readonly id: string;
  readonly name: string;
  readonly arguments: string;
};

export type StoredMessage = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool' | 'event';
  readonly content: string;
  /** Exact `<providerId>/<modelId>` that generated an assistant message (for reasoning signature binding). */
  readonly model?: string;
  /** Route/binding fingerprint (`modelBindingHash`) of the assistant message for same-key hot-switch gating. */
  readonly modelBindingHash?: string;
  readonly parts?: readonly StoredMessagePart[];
  readonly blocks?: readonly ContentBlock[];
  readonly responseRef?: string;
  readonly toolCalls?: readonly StoredToolCallEntry[];
  readonly callRef?: string;
  readonly callId?: string;
  readonly name?: string;
  readonly isError?: boolean;
  /** Canonical runtime event kind (present strictly and exclusively when `role === 'event'`). */
  readonly event?: string;
  /** Structured index/audit metadata for `role === 'event'` messages (never projected directly on wire). */
  readonly meta?: Readonly<Record<string, unknown>>;
  readonly turnId?: string;
  readonly requestId?: string;
  readonly createdAt: string;
};
