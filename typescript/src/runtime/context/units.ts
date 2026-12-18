/** Indivisible closed ContextUnit (`u_1..u_N`) derivation, monotonic multi-gen IDs,
 *  projection-time deterministic `<unit_spine>` XML anchors, and lock-free tail splicing (Layer 4).
 *
 *  Guarantees:
 *  - Every `assistant(tool_calls)` and ALL of its paired `role: 'tool'` receipts stay bound in one `ToolStepUnit`;
 *  - Every persisted `role: 'event'` message forms its own standalone atomic `event` unit;
 *  - Unit IDs are strictly monotonic across compaction generations (zero ID reuse or cross-generation range collision);
 *  - Compacted summary anchors project as a single transient `role: 'event'` (`compacted_context_anchor`) message
 *    with full XML escaping and proportionally capped `<unit_spine>`. */
import { DEFAULT_RECALL_SPINE_MAX_BYTES } from '../../definitions/profile.js';
import { estimateInputTokens } from '../../llm/estimate.js';
import type { ModelMessage } from '../../llm/types.js';
import { getBranchMetaView, type IndexedMessageSlot } from '../../records/branchMetaView.js';
import {
  loadConversationMessages,
  messageKey,
  parseStoredMessage,
  type CompactionUnitRange,
  type CompactionViewEntry,
  type CompactionViewRecord,
  type StoredMessage,
} from '../../records/conversation.js';
import { alignUtf8Down, sanitizeUtf8String } from '../../util/json.js';

export type ContextUnitKind =
  | 'user_input'
  | 'tool_step'
  | 'assistant_reply'
  | 'event'
  | 'compacted_summary';

export type ContextUnit = {
  readonly unitId: string;
  /** 1-based monotonic ordinal matching `u_<ordinal>` or `c_<ordinal>`. */
  readonly ordinal: number;
  readonly kind: ContextUnitKind;
  readonly startMsgIndex: number;
  readonly endMsgIndex: number;
  readonly startCommitSeq: number;
  readonly endCommitSeq: number;
  readonly messages: readonly StoredMessage[];
  readonly estimatedTokens: number;
  readonly preview: string;
  readonly summary?: string;
  readonly preservedRefs?: readonly string[];
  /** Original compacted entry if this unit is itself a compacted summary from an earlier generation. */
  readonly compactedEntry?: Extract<CompactionViewEntry, { kind: 'compact' }>;
};

export type ContextUnitsSnapshot = {
  readonly units: readonly ContextUnit[];
  /** Highest commit seq covered by the closed units, or 0 if empty. */
  readonly snapshotSeq: number;
  /** Highest raw message index covered by the closed units, or -1 if empty. */
  readonly snapshotMsgIndex: number;
  /** Next unused monotonic atomic `u_<ordinal>` strictly greater than all existing atomic unit IDs. */
  readonly nextUnitOrdinal: number;
  /** Next unused monotonic summary `c_<ordinal>` strictly greater than all existing summary anchor IDs. */
  readonly nextSummaryOrdinal: number;
};

/** Backing message source for projection-time `<unit_spine>` rendering: either an explicit `StoredMessage[]`
 *  slice or a lazy `(conversationId, records)` pair that leverages `BranchMetaView` with zero extra preads. */
export type SpineMessageSource =
  | readonly StoredMessage[]
  | {
      readonly conversationId: string;
      readonly records: ReadonlyMap<string, unknown>;
    };

export type SpineProjectionOptions = {
  readonly spineMaxBytes?: number;
  readonly spineSource?: SpineMessageSource;
};

const MIN_EFFECTIVE_SPINE_BYTES = 160;
const USER_SPINE_MAX_BYTES = 96;
const ASSISTANT_SPINE_MAX_BYTES = 96;
const EVENT_SPINE_MAX_BYTES = 72;
const TOOLS_SIG_SPINE_MAX_BYTES = 80;
const TOOLS_LEAD_SPINE_MAX_BYTES = 48;

/** Parse positive integer ordinal from an atomic `u_<N>` unit identifier, or `null` if invalid. */
export function parseUnitOrdinal(unitId: string): number | null {
  if (!/^u_[1-9][0-9]*$/.test(unitId)) return null;
  const n = Number.parseInt(unitId.slice(2), 10);
  return Number.isSafeInteger(n) && n >= 1 ? n : null;
}

/** Parse positive integer ordinal from a compacted summary `c_<N>` identifier, or `null` if invalid. */
export function parseSummaryOrdinal(unitId: string): number | null {
  if (!/^c_[1-9][0-9]*$/.test(unitId)) return null;
  const n = Number.parseInt(unitId.slice(2), 10);
  return Number.isSafeInteger(n) && n >= 1 ? n : null;
}

/** Escape XML text content (`&`, `<`, `>`). */
export function xmlEscapeText(text: string): string {
  let out = '';
  let last = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text.charCodeAt(i);
    if (ch === 0x26) { // &
      out += `${text.slice(last, i)}&amp;`;
      last = i + 1;
    } else if (ch === 0x3c) { // <
      out += `${text.slice(last, i)}&lt;`;
      last = i + 1;
    } else if (ch === 0x3e) { // >
      out += `${text.slice(last, i)}&gt;`;
      last = i + 1;
    }
  }
  return last === 0 ? text : `${out}${text.slice(last)}`;
}

/** Escape XML attribute values (`&`, `<`, `>`, `"`). */
export function xmlEscapeAttr(text: string): string {
  let out = '';
  let last = 0;
  for (let i = 0; i < text.length; i += 1) {
    const ch = text.charCodeAt(i);
    if (ch === 0x26) {
      out += `${text.slice(last, i)}&amp;`;
      last = i + 1;
    } else if (ch === 0x3c) {
      out += `${text.slice(last, i)}&lt;`;
      last = i + 1;
    } else if (ch === 0x3e) {
      out += `${text.slice(last, i)}&gt;`;
      last = i + 1;
    } else if (ch === 0x22) { // "
      out += `${text.slice(last, i)}&quot;`;
      last = i + 1;
    }
  }
  return last === 0 ? text : `${out}${text.slice(last)}`;
}

function isAsciiWhitespace(code: number): boolean {
  return code === 0x20 || code === 0x09 || code === 0x0a || code === 0x0b || code === 0x0c || code === 0x0d;
}

/** Collapse runs of ASCII whitespace (`[ \t\n\r\f\v]+`) to a single `' '` and trim leading/trailing ASCII whitespace. */
export function collapseAsciiWhitespace(text: string): string {
  let out = '';
  let inSpace = true;
  let pendingSpace = false;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (isAsciiWhitespace(code)) {
      if (!inSpace) {
        pendingSpace = true;
        inSpace = true;
      }
      continue;
    }
    if (pendingSpace) {
      out += ' ';
      pendingSpace = false;
    }
    inSpace = false;
    out += text[i]!;
  }
  return out;
}

/** UTF-8 code-point safe prefix truncation to `<= maxBytes` UTF-8 bytes (`<= maxBytes - 3` + `"..."` when truncated). */
export function truncateUtf8WithEllipsis(text: string, maxBytes: number): string {
  const safe = sanitizeUtf8String(text);
  if (maxBytes <= 0 || safe.length === 0) return '';
  const buf = Buffer.from(safe, 'utf8');
  if (buf.length <= maxBytes) return safe;
  if (maxBytes <= 3) return '.'.repeat(maxBytes);
  const end = alignUtf8Down(buf, maxBytes - 3);
  return `${buf.subarray(0, end).toString('utf8')}...`;
}

/** Estimate UTF-8 token footprint of a list of stored/model messages using the shared ceil(bytes/3) heuristic. */
export function estimateMessagesTokens(messages: readonly StoredMessage[]): number {
  if (messages.length === 0) return 0;
  const wire: ModelMessage[] = messages.map(toModelMessagePreview);
  return estimateInputTokens({ model: 'est', messages: wire, maxOutputTokens: 1 });
}

function toModelMessagePreview(message: StoredMessage): ModelMessage {
  if (message.role === 'tool') {
    return {
      role: 'tool',
      content: message.content,
      callId: message.callId ?? message.callRef ?? '',
      ...(typeof message.name === 'string' && message.name !== '' ? { name: message.name } : {}),
      ...(message.parts === undefined ? {} : { parts: [...message.parts] }),
    };
  }
  if (message.role === 'assistant') {
    return {
      role: 'assistant',
      content: message.content,
      ...(message.model === undefined ? {} : { model: message.model }),
      ...(message.modelBindingHash === undefined ? {} : { modelBindingHash: message.modelBindingHash }),
      ...(message.toolCalls === undefined
        ? {}
        : { toolCalls: message.toolCalls.map(c => ({ id: c.id, name: c.name, arguments: c.arguments })) }),
      ...(message.blocks === undefined ? {} : { blocks: [...message.blocks] }),
    };
  }
  if (message.role === 'event') {
    return {
      role: 'event',
      event: message.event ?? 'runtime_event',
      content: message.content,
      ...(message.meta === undefined ? {} : { meta: message.meta }),
      ...(message.parts === undefined ? {} : { parts: [...message.parts] }),
    };
  }
  if (message.role === 'user') {
    return {
      role: 'user',
      content: message.content,
      ...(message.parts === undefined ? {} : { parts: [...message.parts] }),
    };
  }
  return { role: message.role, content: message.content };
}

function makePreview(messages: readonly StoredMessage[], summary?: string): string {
  const source = summary ?? messages.map(m => `${m.role}${m.role === 'event' && m.event ? `(${m.event})` : ''}: ${m.content || (m.toolCalls?.map(c => c.name).join(',') ?? '')}`).join(' | ');
  const singleLine = collapseAsciiWhitespace(source);
  return singleLine.length <= 160 ? singleLine : `${singleLine.slice(0, 157)}...`;
}

function collapseConsecutiveSignatures(sigs: readonly string[]): string {
  if (sigs.length === 0) return '';
  const parts: string[] = [];
  let i = 0;
  while (i < sigs.length) {
    const cur = sigs[i]!;
    let count = 1;
    while (i + count < sigs.length && sigs[i + count] === cur) {
      count += 1;
    }
    parts.push(count > 1 ? `${cur}x${count}` : cur);
    i += count;
  }
  return parts.join(', ');
}

function extractSpineDisplayText(msg: StoredMessage): string {
  if (msg.content.length > 0) return msg.content;
  let hasImage = false;
  if (msg.parts !== undefined && msg.parts.length > 0) {
    const textParts: string[] = [];
    for (const part of msg.parts) {
      if (part.type === 'text' && part.text.length > 0) {
        textParts.push(part.text);
      } else if (part.type === 'image') {
        hasImage = true;
      }
    }
    if (textParts.length > 0) return textParts.join('\n');
  }
  return hasImage ? '[image]' : '';
}

function renderUnitSpineLineFromMessages(unitId: string, unitMsgs: readonly StoredMessage[]): string | null {
  if (unitMsgs.length === 0) return null;
  const first = unitMsgs[0]!;
  if (first.role === 'user') {
    const text = truncateUtf8WithEllipsis(collapseAsciiWhitespace(extractSpineDisplayText(first)), USER_SPINE_MAX_BYTES);
    return `${unitId} [user] "${xmlEscapeText(text)}"`;
  }
  if (first.role === 'event') {
    const ev = first.event ?? 'runtime_event';
    const text = truncateUtf8WithEllipsis(collapseAsciiWhitespace(extractSpineDisplayText(first)), EVENT_SPINE_MAX_BYTES);
    return text.length > 0
      ? `${unitId} [event:${xmlEscapeText(ev)}] "${xmlEscapeText(text)}"`
      : `${unitId} [event:${xmlEscapeText(ev)}]`;
  }
  if (first.role === 'assistant' && first.toolCalls !== undefined && first.toolCalls.length > 0) {
    const errByCallRef = new Set<string>();
    const errByCallId = new Set<string>();
    for (let k = 1; k < unitMsgs.length; k += 1) {
      const receipt = unitMsgs[k]!;
      if (receipt.role === 'tool' && receipt.isError === true) {
        if (receipt.callRef !== undefined && receipt.callRef !== '') errByCallRef.add(receipt.callRef);
        if (receipt.callId !== undefined && receipt.callId !== '') errByCallId.add(receipt.callId);
      }
    }
    const sigs = first.toolCalls.map(tc => {
      const failed = errByCallRef.has(tc.callRef) || errByCallId.has(tc.id);
      return failed ? `${tc.name}(err)` : tc.name;
    });
    const toolsRaw = collapseConsecutiveSignatures(sigs);
    const toolsStr = truncateUtf8WithEllipsis(toolsRaw, TOOLS_SIG_SPINE_MAX_BYTES);
    const leadCollapsed = collapseAsciiWhitespace(extractSpineDisplayText(first));
    const lead = leadCollapsed.length > 0
      ? truncateUtf8WithEllipsis(leadCollapsed, TOOLS_LEAD_SPINE_MAX_BYTES)
      : '';
    return lead.length > 0
      ? `${unitId} [tools: ${xmlEscapeText(toolsStr)}] "${xmlEscapeText(lead)}"`
      : `${unitId} [tools: ${xmlEscapeText(toolsStr)}]`;
  }
  if (first.role === 'assistant') {
    const text = truncateUtf8WithEllipsis(collapseAsciiWhitespace(extractSpineDisplayText(first)), ASSISTANT_SPINE_MAX_BYTES);
    return `${unitId} [assistant] "${xmlEscapeText(text)}"`;
  }
  return null;
}

/** Attempt exact lossless text truncation from `MessageMeta.preview` without any journal body pread.
 *  Matches `extractSpineDisplayText` (and `metaIndex.extractMessagePreviewAndBytes`) bit-for-bit across
 *  inline text, `parts`-only text, mixed text+image, and image-only (`"[image]"`) messages.
 *  Returns `null` whenever a fallback read of the full message body is required to guarantee bit-exact parity. */
function tryTruncateFromMessageMeta(
  meta: IndexedMessageSlot['meta'],
  maxBytes: number,
): string | null {
  if (meta.contentBytes === 0) {
    if (meta.preview === '[image]') return '[image]';
    if (meta.preview === '') return '';
    return null;
  }
  const previewBytes = Buffer.byteLength(meta.preview, 'utf8');
  const collapsed = collapseAsciiWhitespace(meta.preview);
  if (previewBytes === meta.contentBytes) {
    return truncateUtf8WithEllipsis(collapsed, maxBytes);
  }
  // `meta.preview` is a strict prefix of the extracted display text. If its collapsed form already exceeds `maxBytes`
  // strictly (`> maxBytes`), the first `<= maxBytes - 3` UTF-8 bytes plus `"..."` cannot be altered by any
  // suffix beyond `preview`.
  if (Buffer.byteLength(collapsed, 'utf8') > maxBytes) {
    return truncateUtf8WithEllipsis(collapsed, maxBytes);
  }
  return null;
}

function tryRenderUnitSpineLineFromMeta(
  unitId: string,
  unitSlots: readonly IndexedMessageSlot[],
  callNameByRef: (callRef: string) => string | undefined,
): string | null {
  if (unitSlots.length === 0) return null;
  const first = unitSlots[0]!.meta;
  if (first.role === 'user') {
    const text = tryTruncateFromMessageMeta(first, USER_SPINE_MAX_BYTES);
    if (text === null) return null;
    return `${unitId} [user] "${xmlEscapeText(text)}"`;
  }
  if (first.role === 'event') {
    if (first.event === undefined || first.event.length === 0) return null;
    const text = tryTruncateFromMessageMeta(first, EVENT_SPINE_MAX_BYTES);
    if (text === null) return null;
    return text.length > 0
      ? `${unitId} [event:${xmlEscapeText(first.event)}] "${xmlEscapeText(text)}"`
      : `${unitId} [event:${xmlEscapeText(first.event)}]`;
  }
  if (first.role === 'assistant' && first.hasToolCalls) {
    const refs = first.assistantToolCallRefs;
    if (refs === undefined || refs.length !== first.toolCallCount || refs.length === 0) return null;
    const errByCallRef = new Set<string>();
    for (let k = 1; k < unitSlots.length; k += 1) {
      const m = unitSlots[k]!.meta;
      if (m.role === 'tool') {
        if (m.callRef === undefined || m.callRef === '') return null;
        if (m.isError === true) errByCallRef.add(m.callRef);
      }
    }
    const sigs: string[] = [];
    for (const ref of refs) {
      const name = callNameByRef(ref);
      if (name === undefined || name === '') return null;
      sigs.push(errByCallRef.has(ref) ? `${name}(err)` : name);
    }
    const lead = tryTruncateFromMessageMeta(first, TOOLS_LEAD_SPINE_MAX_BYTES);
    if (lead === null) return null;
    const toolsRaw = collapseConsecutiveSignatures(sigs);
    const toolsStr = truncateUtf8WithEllipsis(toolsRaw, TOOLS_SIG_SPINE_MAX_BYTES);
    return lead.length > 0
      ? `${unitId} [tools: ${xmlEscapeText(toolsStr)}] "${xmlEscapeText(lead)}"`
      : `${unitId} [tools: ${xmlEscapeText(toolsStr)}]`;
  }
  if (first.role === 'assistant') {
    const text = tryTruncateFromMessageMeta(first, ASSISTANT_SPINE_MAX_BYTES);
    if (text === null) return null;
    return `${unitId} [assistant] "${xmlEscapeText(text)}"`;
  }
  return null;
}

function sliceStoredMessagesInRange(
  sortedMessages: readonly StoredMessage[],
  startMsgIndex: number,
  endMsgIndex: number,
): StoredMessage[] {
  const out: StoredMessage[] = [];
  for (const msg of sortedMessages) {
    if (msg.role === 'system') continue;
    if (msg.index < startMsgIndex) continue;
    if (msg.index > endMsgIndex) break;
    out.push(msg);
  }
  return out;
}

function sliceSlotsInRange(
  slots: readonly IndexedMessageSlot[],
  startMsgIndex: number,
  endMsgIndex: number,
): IndexedMessageSlot[] {
  // Binary search first slot with index >= startMsgIndex
  let lo = 0;
  let hi = slots.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (slots[mid]!.meta.index < startMsgIndex) lo = mid + 1;
    else hi = mid;
  }
  const out: IndexedMessageSlot[] = [];
  for (let i = lo; i < slots.length; i += 1) {
    const slot = slots[i]!;
    if (slot.meta.index > endMsgIndex) break;
    if (slot.meta.role === 'system') continue;
    out.push(slot);
  }
  return out;
}

function buildSpineBlock(
  entry: Extract<CompactionViewEntry, { kind: 'compact' }>,
  baseAnchorBytes: number,
  rawMessagesOrSource: SpineMessageSource,
  spineMaxBytes: number,
): string {
  if (spineMaxBytes <= 0 || entry.unitRanges.length === 0) return '';

  let effectiveSpineBytes: number;
  let activeRanges: readonly CompactionUnitRange[];
  let renderLine: (idx: number) => string;

  if (Array.isArray(rawMessagesOrSource)) {
    const sorted = [...rawMessagesOrSource]
      .filter(m => m.role !== 'system' && m.index >= entry.startMsgIndex && m.index <= entry.endMsgIndex)
      .sort((a, b) => a.index - b.index);
    const replacedRawBytes = Buffer.byteLength(JSON.stringify(sorted), 'utf8');
    effectiveSpineBytes = Math.min(
      spineMaxBytes,
      Math.floor(Math.max(0, replacedRawBytes - baseAnchorBytes) * 0.30),
    );
    if (effectiveSpineBytes < MIN_EFFECTIVE_SPINE_BYTES) return '';

    const rendered: string[] = [];
    const validRanges: CompactionUnitRange[] = [];
    for (const ur of entry.unitRanges) {
      const unitMsgs = sliceStoredMessagesInRange(sorted, ur.startMsgIndex, ur.endMsgIndex);
      const line = renderUnitSpineLineFromMessages(ur.unitId, unitMsgs);
      if (line !== null) {
        validRanges.push(ur);
        rendered.push(line);
      }
    }
    if (validRanges.length === 0) return '';
    activeRanges = validRanges;
    renderLine = idx => rendered[idx]!;
  } else {
    const { conversationId, records } = rawMessagesOrSource as {
      readonly conversationId: string;
      readonly records: ReadonlyMap<string, unknown>;
    };
    const metaView = getBranchMetaView(records);
    if (metaView === undefined) {
      return buildSpineBlock(entry, baseAnchorBytes, loadConversationMessages(records, conversationId), spineMaxBytes);
    }

    const allSlots = metaView.messagesForConversation(conversationId);
    const spanSlots = sliceSlotsInRange(allSlots, entry.startMsgIndex, entry.endMsgIndex);
    let contentBytesSum = 0;
    for (const s of spanSlots) contentBytesSum += s.meta.contentBytes;
    const saturationThreshold = baseAnchorBytes + Math.ceil((spineMaxBytes + 1) / 0.30) + 16;
    if (contentBytesSum >= saturationThreshold) {
      effectiveSpineBytes = spineMaxBytes;
    } else {
      const spanMsgs: StoredMessage[] = [];
      for (const s of spanSlots) {
        const key = messageKey(conversationId, s.meta.index);
        const val = records.get(key);
        if (val !== undefined) spanMsgs.push(parseStoredMessage(key, conversationId, val));
      }
      const replacedRawBytes = Buffer.byteLength(JSON.stringify(spanMsgs), 'utf8');
      effectiveSpineBytes = Math.min(
        spineMaxBytes,
        Math.floor(Math.max(0, replacedRawBytes - baseAnchorBytes) * 0.30),
      );
    }
    if (effectiveSpineBytes < MIN_EFFECTIVE_SPINE_BYTES) return '';

    const validEntries: { readonly ur: CompactionUnitRange; readonly slots: IndexedMessageSlot[] }[] = [];
    for (const ur of entry.unitRanges) {
      const unitSlots = sliceSlotsInRange(allSlots, ur.startMsgIndex, ur.endMsgIndex);
      if (unitSlots.length === 0) continue;
      const firstRole = unitSlots[0]!.meta.role;
      if (firstRole !== 'user' && firstRole !== 'event' && firstRole !== 'assistant') continue;
      validEntries.push({ ur, slots: unitSlots });
    }
    if (validEntries.length === 0) return '';

    const memo = new Map<number, string>();
    const callNameByRef = (ref: string): string | undefined => metaView.callByRef(ref)?.meta.name;
    activeRanges = validEntries.map(e => e.ur);
    renderLine = idx => {
      const cached = memo.get(idx);
      if (cached !== undefined) return cached;
      const item = validEntries[idx]!;
      let line = tryRenderUnitSpineLineFromMeta(item.ur.unitId, item.slots, callNameByRef);
      if (line === null) {
        const msgs: StoredMessage[] = [];
        for (const s of item.slots) {
          const key = messageKey(conversationId, s.meta.index);
          const val = records.get(key);
          if (val !== undefined) msgs.push(parseStoredMessage(key, conversationId, val));
        }
        line = renderUnitSpineLineFromMessages(item.ur.unitId, msgs) ?? `${item.ur.unitId} [${item.slots[0]!.meta.role}] ""`;
      }
      memo.set(idx, line);
      return line;
    };
  }

  const N = activeRanges.length;
  const openSpine = `<unit_spine count="${N}">\n`;
  const closeSpine = `\n</unit_spine>\n`;
  const openCloseBytes = Buffer.byteLength(openSpine, 'utf8') + Buffer.byteLength(closeSpine, 'utf8');
  if (openCloseBytes >= effectiveSpineBytes) return '';

  // Fast path: check whether all N lines fit within `effectiveSpineBytes`.
  if (openCloseBytes + N * 10 + Math.max(0, N - 1) <= effectiveSpineBytes) {
    const allLines: string[] = [];
    let totalBytes = openCloseBytes;
    let fitsAll = true;
    for (let i = 0; i < N; i += 1) {
      const line = renderLine(i);
      allLines.push(line);
      totalBytes += Buffer.byteLength(line, 'utf8') + (i > 0 ? 1 : 0);
      if (totalBytes > effectiveSpineBytes) {
        fitsAll = false;
        break;
      }
    }
    if (fitsAll) {
      return `${openSpine}${allLines.join('\n')}${closeSpine}`;
    }
  }

  // Greedy head (40%) / tail (60%) line-boundary sampler:
  // pick tail when `tailCount * 2 <= headCount * 3`, else pick head.
  const headLines: string[] = [];
  const tailLinesRev: string[] = [];
  let headBytes = 0;
  let tailBytes = 0;

  const fitsCandidate = (
    nextHeadCount: number,
    nextHeadBytes: number,
    nextTailCount: number,
    nextTailBytes: number,
  ): boolean => {
    const omitted = N - nextHeadCount - nextTailCount;
    if (omitted <= 0) return false;
    const omLine = `... (${omitted} units omitted; use recall_context({ query }) to search) ...`;
    const omBytes = Buffer.byteLength(omLine, 'utf8');
    const lineCount = nextHeadCount + 1 + nextTailCount;
    const total = openCloseBytes + nextHeadBytes + omBytes + nextTailBytes + Math.max(0, lineCount - 1);
    return total <= effectiveSpineBytes;
  };

  while (headLines.length + tailLinesRev.length < N) {
    const preferTail = tailLinesRev.length * 2 <= headLines.length * 3;
    const tryTail = (): boolean => {
      const idx = N - 1 - tailLinesRev.length;
      if (idx < headLines.length) return false;
      const line = renderLine(idx);
      const lb = Buffer.byteLength(line, 'utf8');
      if (!fitsCandidate(headLines.length, headBytes, tailLinesRev.length + 1, tailBytes + lb)) return false;
      tailLinesRev.push(line);
      tailBytes += lb;
      return true;
    };
    const tryHead = (): boolean => {
      const idx = headLines.length;
      if (idx >= N - tailLinesRev.length) return false;
      const line = renderLine(idx);
      const lb = Buffer.byteLength(line, 'utf8');
      if (!fitsCandidate(headLines.length + 1, headBytes + lb, tailLinesRev.length, tailBytes)) return false;
      headLines.push(line);
      headBytes += lb;
      return true;
    };
    if (preferTail) {
      if (!tryTail() && !tryHead()) break;
    } else {
      if (!tryHead() && !tryTail()) break;
    }
  }

  if (headLines.length === 0 && tailLinesRev.length === 0) return '';
  const omitted = N - headLines.length - tailLinesRev.length;
  const omLine = `... (${omitted} units omitted; use recall_context({ query }) to search) ...`;
  const parts = [...headLines, omLine, ...tailLinesRev.reverse()];
  return `${openSpine}${parts.join('\n')}${closeSpine}`;
}

/** Format a compacted summary entry as a single transient `role: 'event'` (`compacted_context_anchor`) message
 *  with full XML escaping and projection-time proportionally capped `<unit_spine>`. */
export function formatCompactedSummaryMessages(
  entry: Extract<CompactionViewEntry, { kind: 'compact' }>,
  rawMessagesOrSource: SpineMessageSource = [],
  spineMaxBytes: number = DEFAULT_RECALL_SPINE_MAX_BYTES,
): readonly StoredMessage[] {
  const refsLine = entry.preservedRefs !== undefined && entry.preservedRefs.length > 0
    ? `<preserved_refs>${xmlEscapeText(entry.preservedRefs.join(', '))}</preserved_refs>\n`
    : '';
  const openHeader =
    `<compacted_context unit="${xmlEscapeAttr(entry.summaryId)}" units="${xmlEscapeAttr(entry.startUnitId)}..${xmlEscapeAttr(entry.endUnitId)}" messages="${entry.startMsgIndex}..${entry.endMsgIndex}" scope="replaced_history_only">\n`
    + `<summary>\n`
    + `${xmlEscapeText(entry.summary)}\n`
    + `</summary>\n`
    + refsLine;
  const footer =
    `Use recall_context({ query }) to search compacted history, or recall_context({ startUnitId, endUnitId? }) to inspect specific units.\n`
    + `</compacted_context>`;
  const baseAnchor = `${openHeader}${footer}`;
  const baseAnchorBytes = Buffer.byteLength(baseAnchor, 'utf8');
  const spineBlock = buildSpineBlock(entry, baseAnchorBytes, rawMessagesOrSource, spineMaxBytes);
  const summaryContent = spineBlock.length > 0 ? `${openHeader}${spineBlock}${footer}` : baseAnchor;

  return [
    {
      index: entry.endMsgIndex,
      role: 'event',
      event: 'compacted_context_anchor',
      content: summaryContent,
      meta: {
        scope: 'replaced_history_only',
        unit: entry.summaryId,
        units: `${entry.startUnitId}..${entry.endUnitId}`,
        messages: `${entry.startMsgIndex}..${entry.endMsgIndex}`,
        unitCount: entry.unitRanges.length,
      },
      createdAt: '',
    },
  ];
}

/** Compute the highest atomic `u_<N>` ordinal already allocated anywhere inside `activeView`. */
function maxAllocatedOrdinal(view: CompactionViewRecord): number {
  let maxOrd = view.nextUnitOrdinal !== undefined ? view.nextUnitOrdinal - 1 : 0;
  for (const entry of view.entries) {
    const f = parseUnitOrdinal(entry.startUnitId);
    const t = parseUnitOrdinal(entry.endUnitId);
    if (f !== null) maxOrd = Math.max(maxOrd, f);
    if (t !== null) maxOrd = Math.max(maxOrd, t);
    for (const r of entry.unitRanges) {
      const u = parseUnitOrdinal(r.unitId);
      if (u !== null) maxOrd = Math.max(maxOrd, u);
    }
  }
  return maxOrd;
}

/** Compute the highest summary `c_<N>` ordinal already allocated anywhere inside `activeView`. */
function maxAllocatedSummaryOrdinal(view: CompactionViewRecord): number {
  let maxOrd = view.nextSummaryOrdinal !== undefined ? view.nextSummaryOrdinal - 1 : 0;
  for (const entry of view.entries) {
    const f = parseSummaryOrdinal(entry.startUnitId);
    const t = parseSummaryOrdinal(entry.endUnitId);
    if (f !== null) maxOrd = Math.max(maxOrd, f);
    if (t !== null) maxOrd = Math.max(maxOrd, t);
    if (entry.kind === 'compact') {
      const s = parseSummaryOrdinal(entry.summaryId);
      if (s !== null) maxOrd = Math.max(maxOrd, s);
      for (const sr of entry.summaryRanges ?? []) {
        const sro = parseSummaryOrdinal(sr.unitId);
        if (sro !== null) maxOrd = Math.max(maxOrd, sro);
      }
    }
  }
  return maxOrd;
}

/** Group a sequence of raw messages into indivisible closed ContextUnits.
 *
 *  Any trailing `assistant(tool_calls)` that has not yet received ALL of its paired
 *  `role: 'tool'` receipts is excluded from the closed unit list. */
export function groupRawMessages(
  rawMessages: readonly StoredMessage[],
  commitSeqOfMessage: (msgIndex: number) => number,
  nextId: () => { unitId: string; ordinal: number },
): ContextUnit[] {
  const units: ContextUnit[] = [];
  let i = 0;

  while (i < rawMessages.length) {
    const msg = rawMessages[i]!;
    if (msg.role === 'system') {
      i += 1;
      continue;
    }
    if (msg.role === 'user') {
      const seq = commitSeqOfMessage(msg.index);
      const { unitId, ordinal } = nextId();
      units.push({
        unitId,
        ordinal,
        kind: 'user_input',
        startMsgIndex: msg.index,
        endMsgIndex: msg.index,
        startCommitSeq: seq,
        endCommitSeq: seq,
        messages: [msg],
        estimatedTokens: estimateMessagesTokens([msg]),
        preview: makePreview([msg]),
      });
      i += 1;
      continue;
    }
    if (msg.role === 'event') {
      const seq = commitSeqOfMessage(msg.index);
      const { unitId, ordinal } = nextId();
      units.push({
        unitId,
        ordinal,
        kind: 'event',
        startMsgIndex: msg.index,
        endMsgIndex: msg.index,
        startCommitSeq: seq,
        endCommitSeq: seq,
        messages: [msg],
        estimatedTokens: estimateMessagesTokens([msg]),
        preview: makePreview([msg]),
      });
      i += 1;
      continue;
    }
    if (msg.role === 'assistant' && msg.toolCalls && msg.toolCalls.length > 0) {
      const expected = new Set(msg.toolCalls.map(c => c.callRef));
      const group: StoredMessage[] = [msg];
      let j = i + 1;
      while (j < rawMessages.length && expected.size > 0) {
        const next = rawMessages[j]!;
        if (next.role !== 'tool' || next.callRef === undefined || !expected.has(next.callRef)) break;
        group.push(next);
        expected.delete(next.callRef);
        j += 1;
      }
      if (expected.size > 0) {
        // Open/unclosed tool batch: stop closed-unit derivation here.
        break;
      }
      const startSeq = commitSeqOfMessage(group[0]!.index);
      const endSeq = commitSeqOfMessage(group[group.length - 1]!.index);
      const { unitId, ordinal } = nextId();
      units.push({
        unitId,
        ordinal,
        kind: 'tool_step',
        startMsgIndex: group[0]!.index,
        endMsgIndex: group[group.length - 1]!.index,
        startCommitSeq: startSeq,
        endCommitSeq: endSeq,
        messages: group,
        estimatedTokens: estimateMessagesTokens(group),
        preview: makePreview(group),
      });
      i = j;
      continue;
    }
    if (msg.role === 'assistant') {
      const seq = commitSeqOfMessage(msg.index);
      const { unitId, ordinal } = nextId();
      units.push({
        unitId,
        ordinal,
        kind: 'assistant_reply',
        startMsgIndex: msg.index,
        endMsgIndex: msg.index,
        startCommitSeq: seq,
        endCommitSeq: seq,
        messages: [msg],
        estimatedTokens: estimateMessagesTokens([msg]),
        preview: makePreview([msg]),
      });
      i += 1;
      continue;
    }
    // Stray tool message without preceding assistant: stop before corruption.
    break;
  }

  return units;
}

/** Pure derivation of closed `ContextUnit[]` from raw branch messages and an optional active `CompactionView`.
 *
 *  Unit IDs are strictly monotonic and never reused across compaction generations:
 *  - Kept spans retain their original `u_<k>` IDs from `entry.unitRanges`;
 *  - Compacted summary anchors surface with their unique `entry.summaryId` and projection-time `<unit_spine>`;
 *  - Newly appended tail messages allocate fresh IDs starting at `nextUnitOrdinal`. */
export function deriveContextUnits(
  rawMessages: readonly StoredMessage[],
  activeView: CompactionViewRecord | null,
  commitSeqOfMessage: (msgIndex: number) => number = index => index + 1,
  spineOptions?: number | SpineProjectionOptions,
): ContextUnitsSnapshot {
  const spineMaxBytes = typeof spineOptions === 'number'
    ? spineOptions
    : (spineOptions?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES);
  const spineSource: SpineMessageSource = typeof spineOptions === 'number'
    ? rawMessages
    : (spineOptions?.spineSource ?? rawMessages);

  const units: ContextUnit[] = [];
  let nextOrd = activeView === null ? 1 : maxAllocatedOrdinal(activeView) + 1;
  let nextSumOrd = activeView === null ? 1 : maxAllocatedSummaryOrdinal(activeView) + 1;
  const allocateNext = (): { unitId: string; ordinal: number } => {
    const ordinal = nextOrd;
    nextOrd += 1;
    return { unitId: `u_${ordinal}`, ordinal };
  };
  const allocateSummary = (): { unitId: string; ordinal: number } => {
    const ordinal = nextSumOrd;
    nextSumOrd += 1;
    return { unitId: `c_${ordinal}`, ordinal };
  };

  if (activeView === null) {
    const grouped = groupRawMessages(rawMessages, commitSeqOfMessage, allocateNext);
    units.push(...grouped);
  } else {
    for (const entry of activeView.entries) {
      if (entry.kind === 'compact') {
        const anchorMsgs = formatCompactedSummaryMessages(entry, spineSource, spineMaxBytes);
        const startSeq = commitSeqOfMessage(entry.startMsgIndex);
        const endSeq = commitSeqOfMessage(entry.endMsgIndex);
        const existingSumOrd = parseSummaryOrdinal(entry.summaryId) ?? parseUnitOrdinal(entry.summaryId);
        const { unitId, ordinal } = existingSumOrd !== null
          ? { unitId: entry.summaryId, ordinal: existingSumOrd }
          : allocateSummary();
        units.push({
          unitId,
          ordinal,
          kind: 'compacted_summary',
          startMsgIndex: entry.startMsgIndex,
          endMsgIndex: entry.endMsgIndex,
          startCommitSeq: startSeq,
          endCommitSeq: endSeq,
          messages: anchorMsgs,
          estimatedTokens: estimateMessagesTokens(anchorMsgs),
          preview: makePreview(anchorMsgs, entry.summary),
          summary: entry.summary,
          ...(entry.preservedRefs === undefined ? {} : { preservedRefs: entry.preservedRefs }),
          compactedEntry: entry,
        });
      } else {
        const spanRaw = rawMessages.filter(
          m => m.index >= entry.startMsgIndex && m.index <= entry.endMsgIndex,
        );
        const preservedIds = entry.unitRanges.map(r => r.unitId);
        let cursor = 0;
        const fromOrd = parseUnitOrdinal(entry.startUnitId);
        const keepIdFor = (): { unitId: string; ordinal: number } => {
          if (cursor < preservedIds.length) {
            const id = preservedIds[cursor]!;
            cursor += 1;
            const ord = parseUnitOrdinal(id);
            if (ord !== null) return { unitId: id, ordinal: ord };
          }
          if (fromOrd !== null) {
            const ord = fromOrd + cursor;
            cursor += 1;
            if (ord >= nextOrd) nextOrd = ord + 1;
            return { unitId: `u_${ord}`, ordinal: ord };
          }
          return allocateNext();
        };
        const grouped = groupRawMessages(spanRaw, commitSeqOfMessage, keepIdFor);
        units.push(...grouped);
      }
    }

    // Lock-free tail splicing: append every raw message produced AFTER coveredThroughMsgIndex with fresh monotonic IDs.
    const tailRaw = rawMessages.filter(m => m.index > activeView.coveredThroughMsgIndex);
    const tailUnits = groupRawMessages(tailRaw, commitSeqOfMessage, allocateNext);
    units.push(...tailUnits);
  }

  const last = units.at(-1);
  const snapshotSeq = last === undefined ? 0 : Math.max(activeView?.coveredThroughSeq ?? 0, last.endCommitSeq);
  const snapshotMsgIndex = last === undefined ? -1 : last.endMsgIndex;
  return { units, snapshotSeq, snapshotMsgIndex, nextUnitOrdinal: nextOrd, nextSummaryOrdinal: nextSumOrd };
}

/** Lock-free projection of effective model history:
 *  `Project(CompactionView, <= coveredThroughMsgIndex) || RawTail(> coveredThroughMsgIndex)`.
 *
 *  Unlike `deriveContextUnits`, this also includes any currently open tail messages (e.g.
 *  an in-progress step's messages) when assembling the active model request. */
export function projectEffectiveMessages(
  rawMessages: readonly StoredMessage[],
  activeView: CompactionViewRecord | null,
  spineOptions?: number | SpineProjectionOptions,
): StoredMessage[] {
  if (activeView === null) {
    return rawMessages.filter(m => m.role !== 'system');
  }
  const spineMaxBytes = typeof spineOptions === 'number'
    ? spineOptions
    : (spineOptions?.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES);
  const spineSource: SpineMessageSource = typeof spineOptions === 'number'
    ? rawMessages
    : (spineOptions?.spineSource ?? rawMessages);

  const projected: StoredMessage[] = [];
  for (const entry of activeView.entries) {
    if (entry.kind === 'compact') {
      projected.push(...formatCompactedSummaryMessages(entry, spineSource, spineMaxBytes));
    } else {
      for (const msg of rawMessages) {
        if (msg.role === 'system') continue;
        if (msg.index >= entry.startMsgIndex && msg.index <= entry.endMsgIndex) {
          projected.push(msg);
        }
      }
    }
  }
  for (const msg of rawMessages) {
    if (msg.role === 'system') continue;
    if (msg.index > activeView.coveredThroughMsgIndex) {
      projected.push(msg);
    }
  }
  return projected;
}
