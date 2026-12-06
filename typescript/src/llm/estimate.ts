/** Protocol-aware static input token estimation (L2 top of intra-layer DAG: `projection -> adapters -> estimate`).
 *
 *  Strips live inline image `parts` uniformly before invoking the target protocol's wire encoder so
 *  base64 image bytes never distort text token accounting, while protocol-specific wire fields
 *  (such as OpenAI Responses `reasoningSummary` and Anthropic content blocks) accurately enter budgets. */
import type { ProviderType } from '../definitions/provider.js';
import { wireAnthropicMessagesInput } from './anthropicMessages.js';
import { wireOpenaiResponsesInput } from './openaiResponses.js';
import { estimableImagePart, hasEstimableImagePart } from './projection.js';
import { wireInput } from './protocol.js';
import type { ModelMessage, ModelPayload } from './types.js';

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

function encodeForProtocol(payload: ModelPayload, protocol: ProviderType): unknown {
  if (protocol === 'openai-responses') {
    return wireOpenaiResponsesInput(payload);
  }
  if (protocol === 'anthropic-messages') {
    return wireAnthropicMessagesInput(payload);
  }
  return wireInput(payload);
}

/** Estimate input tokens for `payload` using the target wire `protocol` (defaults to `'chat-completions'`). */
export function estimateInputTokens(
  payload: ModelPayload,
  protocol: ProviderType = 'chat-completions',
): number {
  let imageTokens = 0;
  let sawEstimableImage = false;
  for (const msg of payload.messages) {
    if ((msg.role === 'user' || msg.role === 'tool' || msg.role === 'event') && hasEstimableImagePart(msg.parts)) {
      sawEstimableImage = true;
      for (const part of msg.parts!) {
        const img = estimableImagePart(part);
        if (img !== null) {
          imageTokens += estimateImagePartTokens(img.width, img.height);
        }
      }
    }
  }
  const effectivePayload: ModelPayload = !sawEstimableImage
    ? payload
    : {
        ...payload,
        messages: payload.messages.map((msg): ModelMessage => {
          if ((msg.role === 'user' || msg.role === 'tool' || msg.role === 'event') && hasEstimableImagePart(msg.parts)) {
            const { parts: _parts, ...rest } = msg;
            return rest as ModelMessage;
          }
          return msg;
        }),
      };
  const encoded = encodeForProtocol(effectivePayload, protocol);
  const textTokens = Math.ceil(Buffer.byteLength(JSON.stringify(encoded), 'utf8') / 3);
  return textTokens + imageTokens;
}
