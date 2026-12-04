/** Indivisible closed ContextUnit (`u_1..u_N`) derivation, monotonic multi-gen IDs, and lock-free tail splicing (Layer 4).
 *
 *  Guarantees:
 *  - Every `assistant(tool_calls)` and ALL of its paired `role: 'tool'` receipts stay bound in one `ToolStepUnit`;
 *  - Every persisted `role: 'event'` message forms its own standalone atomic `event` unit;
 *  - Unit IDs are strictly monotonic across compaction generations (zero ID reuse or cross-generation range collision);
 *  - Compacted summary anchors project as a single transient `role: 'event'` (`compacted_context_anchor`) message. */
import type { CompactionViewEntry, CompactionViewRecord, StoredMessage } from '../../records/conversation.js';
import { estimateInputTokens } from '../../llm/estimate.js';
import type { ModelMessage } from '../../llm/types.js';

export type ContextUnitKind =
  | 'user_input'
  | 'tool_step'
  | 'assistant_reply'
  | 'event'
  | 'compacted_summary';

export type ContextUnit = {
  readonly unitId: string;
  /** 1-based monotonic ordinal matching `u_<ordinal>`. */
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
  readonly compactedEntry?: Extract<CompactionViewEntry, { action: 'compact' }>;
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
  const singleLine = source.replace(/\s+/g, ' ').trim();
  return singleLine.length <= 160 ? singleLine : `${singleLine.slice(0, 157)}...`;
}

/** Format a compacted summary entry as a single transient `role: 'event'` (`compacted_context_anchor`) message. */
export function formatCompactedSummaryMessages(
  entry: Extract<CompactionViewEntry, { action: 'compact' }>,
): readonly StoredMessage[] {
  const refsLine = entry.preservedRefs && entry.preservedRefs.length > 0
    ? `\npreservedRefs: ${JSON.stringify(entry.preservedRefs)}`
    : '';
  const anchorUnitId = entry.summaryUnitId ?? `${entry.fromUnitId}..${entry.toUnitId}`;
  const summaryContent =
    `{"scope":"replaced_history_only"}\n`
    + `<compacted_context unit="${anchorUnitId}" units="${entry.fromUnitId}..${entry.toUnitId}" messages="${entry.startMsgIndex}..${entry.endMsgIndex}" scope="replaced_history_only">\n`
    + `${entry.summary}${refsLine}\n`
    + `Use recall_context({ startUnitId: "${entry.fromUnitId}", endUnitId: "${entry.toUnitId}" }) to inspect verbatim history.\n`
    + `</compacted_context>`;
  return [
    {
      index: entry.endMsgIndex,
      role: 'event',
      event: 'compacted_context_anchor',
      content: summaryContent,
      meta: {
        scope: 'replaced_history_only',
        unit: anchorUnitId,
        units: `${entry.fromUnitId}..${entry.toUnitId}`,
        messages: `${entry.startMsgIndex}..${entry.endMsgIndex}`,
      },
      createdAt: '',
    },
  ];
}

/** Compute the highest atomic `u_<N>` ordinal already allocated anywhere inside `activeView`. */
function maxAllocatedOrdinal(view: CompactionViewRecord): number {
  let maxOrd = view.nextUnitOrdinal !== undefined ? view.nextUnitOrdinal - 1 : 0;
  for (const entry of view.entries) {
    const f = parseUnitOrdinal(entry.fromUnitId);
    const t = parseUnitOrdinal(entry.toUnitId);
    if (f !== null) maxOrd = Math.max(maxOrd, f);
    if (t !== null) maxOrd = Math.max(maxOrd, t);
    for (const r of entry.unitRanges ?? []) {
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
    const f = parseSummaryOrdinal(entry.fromUnitId);
    const t = parseSummaryOrdinal(entry.toUnitId);
    if (f !== null) maxOrd = Math.max(maxOrd, f);
    if (t !== null) maxOrd = Math.max(maxOrd, t);
    if (entry.action === 'compact' && entry.summaryUnitId !== undefined) {
      const s = parseSummaryOrdinal(entry.summaryUnitId);
      if (s !== null) maxOrd = Math.max(maxOrd, s);
    }
    for (const r of entry.unitRanges ?? []) {
      const s = parseSummaryOrdinal(r.unitId);
      if (s !== null) maxOrd = Math.max(maxOrd, s);
    }
  }
  return maxOrd;
}

/** Group a sequence of raw messages into indivisible closed ContextUnits.
 *
 *  Any trailing `assistant(tool_calls)` that has not yet received ALL of its paired
 *  `role: 'tool'` receipts is excluded from the closed unit list. */
function groupRawMessages(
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
 *  - Kept spans retain their original `u_<k>` IDs from `entry.unitRanges` (or `fromUnitId..toUnitId`);
 *  - Compacted summary anchors surface with their unique `entry.summaryUnitId`;
 *  - Newly appended tail messages allocate fresh IDs starting at `nextUnitOrdinal`. */
export function deriveContextUnits(
  rawMessages: readonly StoredMessage[],
  activeView: CompactionViewRecord | null,
  commitSeqOfMessage: (msgIndex: number) => number = index => index + 1,
): ContextUnitsSnapshot {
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
      if (entry.action === 'compact') {
        const anchorMsgs = formatCompactedSummaryMessages(entry);
        const startSeq = commitSeqOfMessage(entry.startMsgIndex);
        const endSeq = commitSeqOfMessage(entry.endMsgIndex);
        const existingSumOrd = entry.summaryUnitId !== undefined
          ? (parseSummaryOrdinal(entry.summaryUnitId) ?? parseUnitOrdinal(entry.summaryUnitId))
          : null;
        const { unitId, ordinal } = existingSumOrd !== null
          ? { unitId: entry.summaryUnitId!, ordinal: existingSumOrd }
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
        const preservedIds = entry.unitRanges?.map(r => r.unitId) ?? [];
        let cursor = 0;
        const fromOrd = parseUnitOrdinal(entry.fromUnitId);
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
): StoredMessage[] {
  if (activeView === null) {
    return rawMessages.filter(m => m.role !== 'system');
  }
  const projected: StoredMessage[] = [];
  for (const entry of activeView.entries) {
    if (entry.action === 'compact') {
      projected.push(...formatCompactedSummaryMessages(entry));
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
