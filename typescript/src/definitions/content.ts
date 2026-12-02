/** Shared neutral content, multimodal part, and token-usage value types (L1 leaf, zero upward dependencies). */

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

export type ContentBlock =
  | { type: 'text'; text: string }
  | {
      type: 'reasoning';
      text: string;
      signature?: string;
      redactedData?: string;
      encryptedContent?: string;
      reasoningId?: string;
      reasoningFormat?: 'content' | 'summary';
      reasoningSummary?: string;
    };
