/** Shared L2 outbound wire-projection helpers reused across chat-completions, anthropic-messages, and openai-responses. */
import { LAYER7_NOTICE_NAMES } from '../definitions/tool.js';
import type { ModelMessage, ModelMessagePart, ModelToolCall } from './types.js';

export type SyntheticCallEntry = {
  readonly name: string;
  readonly arguments: string;
};

export type LiveImagePart = {
  readonly mediaType: string;
  readonly data: string;
  readonly width?: number;
  readonly height?: number;
};

export type ProjectedContentPart =
  | { readonly type: 'text'; readonly text: string }
  | { readonly type: 'image'; readonly image: LiveImagePart };

export type SyntheticToolProjection = {
  readonly kind: 'raw_anchor' | 'runtime_event';
  readonly toolName: string;
  readonly text: string;
  readonly liveImages: readonly LiveImagePart[];
  readonly parts: readonly ProjectedContentPart[];
};

/** Narrow one `ModelMessagePart` to a sendable inline image requiring BOTH non-empty `mediaType` and non-empty `data`. */
export function liveImagePart(part: ModelMessagePart): LiveImagePart | null {
  if (
    part.type === 'image'
    && typeof part.mediaType === 'string'
    && part.mediaType.length > 0
    && typeof part.data === 'string'
    && part.data.length > 0
  ) {
    return {
      mediaType: part.mediaType,
      data: part.data,
      ...(part.width === undefined ? {} : { width: part.width }),
      ...(part.height === undefined ? {} : { height: part.height }),
    };
  }
  return null;
}

/** Whether `parts` contains at least one sendable inline image (`mediaType` and `data` both non-empty). */
export function hasLiveImagePart(parts: readonly ModelMessagePart[] | undefined): boolean {
  if (parts === undefined || parts.length === 0) return false;
  for (const part of parts) {
    if (liveImagePart(part) !== null) return true;
  }
  return false;
}

/** Extract plain assistant text by concatenating `blocks[type === 'text']` with fallback to `msg.content` when empty. */
export function extractAssistantText(message: Extract<ModelMessage, { role: 'assistant' }>): string {
  if (message.blocks !== undefined && message.blocks.length > 0) {
    const segments: string[] = [];
    for (const block of message.blocks) {
      if (block.type === 'text' && block.text.length > 0) {
        segments.push(block.text);
      }
    }
    if (segments.length > 0) return segments.join('');
  }
  return message.content;
}

/** Unconditionally strip consecutive trailing transient Layer 7 synthetic pairs (`task_board_notice`, `tool_changes_notice`).
 *  Returns durable prefix messages and non-empty notice texts in their original chronological order. */
export function stripTrailingLayer7Notices(messages: readonly ModelMessage[]): {
  readonly durableMessages: readonly ModelMessage[];
  readonly trailingNotices: readonly string[];
} {
  let end = messages.length;
  const trailingNotices: string[] = [];
  while (end >= 2) {
    const prev = messages[end - 2]!;
    const tail = messages[end - 1]!;
    if (
      prev.role === 'assistant'
      && prev.synthetic === true
      && prev.toolCalls?.length === 1
      && typeof prev.toolCalls[0]!.id === 'string'
      && prev.toolCalls[0]!.id.length > 0
      && LAYER7_NOTICE_NAMES.has(prev.toolCalls[0]!.name)
      && tail.role === 'tool'
      && tail.synthetic === true
      && tail.callId === prev.toolCalls[0]!.id
    ) {
      end -= 2;
      if (tail.content.length > 0) {
        trailingNotices.unshift(tail.content);
      }
    } else {
      break;
    }
  }
  return {
    durableMessages: end === messages.length ? messages : messages.slice(0, end),
    trailingNotices,
  };
}

/** Record all non-empty synthetic tool call IDs from a `synthetic: true` assistant message. */
export function recordSyntheticCalls(
  calls: readonly ModelToolCall[] | undefined,
  syntheticCalls: Map<string, SyntheticCallEntry>,
): void {
  if (calls === undefined) return;
  for (const call of calls) {
    if (typeof call.id === 'string' && call.id.length > 0) {
      syntheticCalls.set(call.id, { name: call.name, arguments: call.arguments });
    }
  }
}

/** Evict real tool call IDs from `syntheticCalls` so an orphaned historical synthetic call ID can never hijack a real receipt. */
export function clearRealToolCalls(
  calls: readonly ModelToolCall[] | undefined,
  syntheticCalls: Map<string, SyntheticCallEntry>,
): void {
  if (calls === undefined || syntheticCalls.size === 0) return;
  for (const call of calls) {
    if (typeof call.id === 'string' && call.id.length > 0) {
      syntheticCalls.delete(call.id);
    }
  }
}

/** Resolve whether a `role: 'tool'` message is synthetic and project it to a `user`-bound representation.
 *  Consumes and deletes any matching `callId` from `syntheticCalls`; returns `null` for real tool receipts. */
export function resolveSyntheticToolProjection(
  message: Extract<ModelMessage, { role: 'tool' }>,
  syntheticCalls: Map<string, SyntheticCallEntry>,
): SyntheticToolProjection | null {
  const matched = typeof message.callId === 'string' && message.callId.length > 0
    ? syntheticCalls.get(message.callId)
    : undefined;
  if (matched === undefined && message.synthetic !== true) {
    return null;
  }
  if (matched !== undefined) {
    syntheticCalls.delete(message.callId);
  }
  const toolName = matched?.name
    ?? (typeof message.name === 'string' && message.name.length > 0 ? message.name : 'runtime_event');
  const args = matched?.arguments ?? '';

  const liveImages: LiveImagePart[] = [];
  if (message.parts !== undefined) {
    for (const part of message.parts) {
      const img = liveImagePart(part);
      if (img !== null) liveImages.push(img);
    }
  }

  if (toolName === 'compacted_context_anchor') {
    const parts: ProjectedContentPart[] = [];
    const textSegments: string[] = [];
    let sawText = false;
    if (message.parts !== undefined && message.parts.length > 0) {
      for (const part of message.parts) {
        if (part.type === 'text') {
          if (part.text.length > 0) {
            sawText = true;
            textSegments.push(part.text);
            parts.push({ type: 'text', text: part.text });
          }
        } else {
          const img = liveImagePart(part);
          if (img !== null) {
            parts.push({ type: 'image', image: img });
          }
        }
      }
      if (!sawText && message.content.length > 0) {
        textSegments.unshift(message.content);
        parts.unshift({ type: 'text', text: message.content });
      }
    } else if (message.content.length > 0) {
      textSegments.push(message.content);
      parts.push({ type: 'text', text: message.content });
    }
    const text = textSegments.length > 0 ? textSegments.join('\n\n') : message.content;
    return {
      kind: 'raw_anchor',
      toolName,
      text,
      liveImages,
      parts,
    };
  }

  const trimmedArgs = args.trim();
  const text = trimmedArgs !== '' && trimmedArgs !== '{}'
    ? `<runtime_event name="${toolName}">\n<arguments>${trimmedArgs}</arguments>\n<result>${message.content}</result>\n</runtime_event>`
    : `<runtime_event name="${toolName}">${message.content}</runtime_event>`;
  const parts: ProjectedContentPart[] = [
    { type: 'text', text },
    ...liveImages.map(image => ({ type: 'image' as const, image })),
  ];
  return {
    kind: 'runtime_event',
    toolName,
    text,
    liveImages,
    parts,
  };
}
