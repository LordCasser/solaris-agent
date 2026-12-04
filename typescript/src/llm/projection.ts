/** Shared L2 outbound wire-projection helpers reused across chat-completions, anthropic-messages, and openai-responses. */
import { createHash } from 'node:crypto';
import { LAYER7_NOTICE_NAMES } from '../definitions/tool.js';
import { hasOnlyFiniteNumbers, isJsonObject, parseStrictFiniteJson, utf8CodepointPrefix } from '../util/json.js';
import type { ModelMessage, ModelMessagePart, ModelToolCall } from './types.js';

export type ProjectionProtocolKind = 'chat-completions' | 'openai-responses' | 'anthropic-messages';

export const WIRE_TOOL_ARGS_RAW_FALLBACK_BYTES = 8_192;

const ANTHROPIC_TOOL_ID_RE = /^[A-Za-z0-9_-]{1,64}$/;

/** Single source of truth for same-origin model & route gating shared by L4 (`messages.ts`) and all 3 L2 protocols.
 *  - Returns `false` for synthetic messages, empty/missing `activeModelKey`, missing `msg.model`, or `msg.model !== activeModelKey`.
 *  - When BOTH `msg.modelBindingHash` and `activeModelBindingHash` are non-empty, requires exact equality;
 *    otherwise falls back to `msg.model === activeModelKey` for v6 backward compatibility. */
export function isSameOriginModel(
  message: { readonly synthetic?: boolean; readonly model?: string; readonly modelBindingHash?: string },
  activeModelKey?: string,
  activeModelBindingHash?: string,
): boolean {
  if (message.synthetic === true) return false;
  if (typeof activeModelKey !== 'string' || activeModelKey.length === 0) return false;
  if (typeof message.model !== 'string' || message.model.length === 0) return false;
  if (message.model !== activeModelKey) return false;
  const msgHash = typeof message.modelBindingHash === 'string' && message.modelBindingHash.length > 0
    ? message.modelBindingHash
    : undefined;
  const activeHash = typeof activeModelBindingHash === 'string' && activeModelBindingHash.length > 0
    ? activeModelBindingHash
    : undefined;
  if (msgHash !== undefined && activeHash !== undefined) {
    return msgHash === activeHash;
  }
  return true;
}

/** Whether a real tool call ID satisfies the outbound wire constraint for `protocol`. */
export function isProtocolValidToolId(id: string, protocol: ProjectionProtocolKind): boolean {
  if (id.length === 0) return false;
  if (protocol === 'anthropic-messages') {
    return ANTHROPIC_TOOL_ID_RE.test(id);
  }
  if (protocol === 'chat-completions') {
    return id.length <= 40;
  }
  return id.length <= 64;
}

/** Build a pure outbound deterministic `tool_call_id` remapping table for `durableMessages` (AFTER `stripTrailingLayer7Notices`).
 *  - Scans ONLY real non-synthetic tool IDs using the exact `syntheticCalls` state machine so synthetic IDs never trigger the slow path.
 *  - Fast path: returns an empty map when all real IDs already satisfy `protocol` (100% verbatim passthrough, zero KV Cache disruption).
 *  - Slow path: maps each invalid real ID to `tc_<sha256_hex[0..24]>` with `_1`/`_2` collision avoidance against all reserved & allocated IDs. */
export function buildProtocolToolIdMap(
  durableMessages: readonly ModelMessage[],
  protocol: ProjectionProtocolKind,
): Map<string, string> {
  const syntheticCalls = new Map<string, SyntheticCallEntry>();
  const orderedRealIds: string[] = [];
  const seenRealIds = new Set<string>();
  let hasInvalid = false;

  const recordRealId = (id: string): void => {
    if (!seenRealIds.has(id)) {
      seenRealIds.add(id);
      orderedRealIds.push(id);
      if (!isProtocolValidToolId(id, protocol)) {
        hasInvalid = true;
      }
    }
  };

  for (const message of durableMessages) {
    if (message.role === 'assistant') {
      if (message.synthetic === true) {
        if (message.toolCalls !== undefined && message.toolCalls.length > 0) {
          recordSyntheticCalls(message.toolCalls, syntheticCalls);
        }
        continue;
      }
      clearRealToolCalls(message.toolCalls, syntheticCalls);
      for (const call of message.toolCalls ?? []) {
        recordRealId(call.id);
      }
      continue;
    }
    if (message.role === 'tool') {
      const matched = typeof message.callId === 'string' && message.callId.length > 0
        ? syntheticCalls.get(message.callId)
        : undefined;
      if (matched !== undefined || message.synthetic === true) {
        if (matched !== undefined) {
          syntheticCalls.delete(message.callId);
        }
        continue;
      }
      recordRealId(message.callId);
    }
  }

  if (!hasInvalid) {
    return new Map<string, string>();
  }

  const reserved = new Set<string>(seenRealIds);
  const allocated = new Set<string>();
  const mapping = new Map<string, string>();
  for (const id of orderedRealIds) {
    if (isProtocolValidToolId(id, protocol)) continue;
    const base = `tc_${createHash('sha256').update(id, 'utf8').digest('hex').slice(0, 24)}`;
    let candidate = base;
    let suffix = 1;
    while (reserved.has(candidate) || allocated.has(candidate)) {
      candidate = `${base}_${suffix}`;
      suffix += 1;
    }
    allocated.add(candidate);
    mapping.set(id, candidate);
  }
  return mapping;
}

/** Look up a remapped real tool call ID (returns verbatim `id` on fast path / valid IDs). */
export function mapToolCallId(id: string, toolIdMap: ReadonlyMap<string, string>): string {
  return toolIdMap.get(id) ?? id;
}

function wellFormedText(text: string): string {
  return typeof text.toWellFormed === 'function' ? text.toWellFormed() : text;
}

/** Non-destructive outbound wire JSON sanitizer for historical `toolCalls[].arguments` across OpenAI Chat & Responses.
 *  - Empty/whitespace -> `"{}"`.
 *  - Valid strict finite RFC 8259 JSON object -> verbatim original string (KV Cache byte-preserving).
 *  - Valid strict finite non-object JSON -> `{"_value": parsed}`.
 *  - Invalid/truncated/non-finite JSON -> `{"_raw": utf8CodepointPrefix(wellFormed(raw), 8192)}`. */
export function sanitizeWireToolArguments(raw: unknown): string {
  if (typeof raw === 'string') {
    if (raw.trim().length === 0) return '{}';
    const parsed = parseStrictFiniteJson(raw);
    if (parsed.ok) {
      if (isJsonObject(parsed.value)) return raw;
      return JSON.stringify({ _value: parsed.value });
    }
    return JSON.stringify({ _raw: utf8CodepointPrefix(wellFormedText(raw), WIRE_TOOL_ARGS_RAW_FALLBACK_BYTES) });
  }
  if (isJsonObject(raw)) {
    if (hasOnlyFiniteNumbers(raw)) {
      return JSON.stringify(raw);
    }
    let text: string;
    try {
      text = JSON.stringify(raw);
    } catch {
      text = String(raw);
    }
    return JSON.stringify({ _raw: utf8CodepointPrefix(wellFormedText(text), WIRE_TOOL_ARGS_RAW_FALLBACK_BYTES) });
  }
  return '{}';
}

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
