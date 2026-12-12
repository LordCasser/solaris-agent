/** Frozen model requests, context window budget computation, unified Layer 7 notice projection, and `<tool_changes>` diffing. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { Provider, ProviderModel, ProviderType } from '../../definitions/provider.js';
import {
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  type ToolDefinition,
} from '../../definitions/tool.js';
import { estimateInputTokens } from '../../llm/estimate.js';
import type { ContentBlock, ModelMessage, ModelResponseFormat, ModelTool } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import type { CompactionViewRecord } from '../../records/conversation.js';
import { newRef } from '../../util/ids.js';
import { alignUtf8Down, clone, isJsonObject } from '../../util/json.js';
import { toolFingerprint } from '../../surface/snapshot.js';
import { providerToolReceiptMessages, type LogicalModelMessage } from './messages.js';
import { schedulingMessages, type ScheduleHistoryEntry, type ScheduleProjection } from '../scheduler/scheduleProjection.js';
import { resolveModelMessagesModalities } from '../tools/imageArtifact.js';

export type RequestPurpose = 'turn' | 'sideband' | 'probe' | 'compaction' | 'recall';

export type Layer7NoticeName = 'task_board_notice' | 'tool_changes_notice';

/** Transient Layer 7 tail notice projected identically as a single native `role: 'event'` for budget & wire. */
export type Layer7Notice = {
  readonly event: Layer7NoticeName;
  readonly content: string;
  readonly meta?: Readonly<Record<string, unknown>>;
};

/** Compact per-group summary stored in `FrozenRequest.announcedToolPool` (zero descriptions, zero schemas). */
export type AnnouncedToolGroup = {
  readonly kind: string;
  readonly tools: readonly string[];
};

/** Persistent observation baseline for `<tool_changes>` diffing on `purpose === 'turn'` requests. */
export type AnnouncedToolPool = {
  readonly standalone: readonly string[];
  readonly groups: Readonly<Record<string, AnnouncedToolGroup>>;
};

export type ContextBudgetSnapshot = {
  readonly contextTokens: number;
  readonly estimatedInputTokens: number;
  readonly reservedOutputTokens: number;
  readonly headroomTokens: number;
  readonly availableInputBudget: number;
  readonly remainingInputTokens: number;
  readonly ratio: number;
};

export type RequestOwner = {
  readonly conversationId: string;
  readonly branchId: string;
  readonly turnId?: string;
  readonly submissionId?: string;
  readonly sidebandRunId?: string;
};

export type FrozenRequest = {
  readonly requestRef: string;
  readonly purpose: RequestPurpose;
  readonly owner: RequestOwner;
  readonly model: string;
  readonly wireModel: string;
  readonly providerId: string;
  /** Route fingerprint (`modelBindingHash`) persisted top-level for same-key hot-switch gating & O(1) calibration. */
  readonly modelBindingHash?: string;
  /** Raw uncalibrated static input token estimate persisted top-level (never calibrated) for O(1) calibration. */
  readonly estimatedInputTokens?: number;
  readonly maxOutputTokens: number;
  readonly effort?: ReasoningEffort;
  readonly messages: ModelMessage[];
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly responseFormat?: {
    readonly type: 'json_schema';
    readonly name: string;
    readonly schema: Record<string, unknown>;
  };
  readonly budget: ContextBudgetSnapshot;
  readonly compactionViewId?: string | null;
  readonly scheduling?: ScheduleProjection;
  schedulingHistory?: readonly ScheduleHistoryEntry[];
  /** Unified ordered Layer 7 tail notices (`[task_board_notice, tool_changes_notice]`); NEVER present on `sideband`. */
  readonly layer7Notices?: readonly Layer7Notice[];
  /** Lightweight tool-pool observation baseline (`purpose === 'turn'` only). */
  readonly announcedToolPool?: AnnouncedToolPool;
  /** Exact domain tool fingerprints exposed to the model in this request (`purpose === 'turn'` only). */
  readonly toolFingerprints?: Readonly<Record<string, string>>;
  result?: {
    readonly text: string;
    readonly blocks: ContentBlock[];
    readonly stop: 'stop' | 'tools' | 'length';
  };
  readonly createdAt: string;
};

const MAX_TOOL_CHANGES_BYTES = 2048;

const XML_ENTITIES: Readonly<Record<string, string>> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&apos;',
};

function escapeXml(text: string): string {
  return text.replace(/[&<>"']/g, ch => XML_ENTITIES[ch] ?? ch);
}

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

const DEFERRED_CATALOG_BYTES = 6_144;
const DEFERRED_CATALOG_DESC_BYTES = 256;
const DEFERRED_TOOL_GUIDE =
  'Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names. Only exact names auto-admit; call active tools directly.';
const TOOL_CHANGES_DEFERRED_GUIDE =
  'Use search_tools({ query, group?, limit? }) to discover deferred tools, or search_tools({ names }) to admit exact canonical names.';

function truncateSingleLineUtf8(text: string, maxBytes: number): string {
  const singleLine = text.replace(/\r\n?|\n/g, ' ');
  const buf = Buffer.from(singleLine, 'utf8');
  if (buf.length <= maxBytes) return singleLine;
  const end = alignUtf8Down(buf, maxBytes);
  return buf.subarray(0, end).toString('utf8');
}

function formatBoundedGroupLine(entries: readonly string[], maxBytes: number): string {
  const prefix = 'Groups: ';
  const full = `${prefix}${entries.join(', ')}`;
  if (Buffer.byteLength(full, 'utf8') <= maxBytes) return full;
  const chosen: string[] = [];
  for (let i = 0; i < entries.length; i++) {
    const remaining = entries.length - (i + 1);
    const body = chosen.length === 0 ? entries[i]! : `${chosen.join(', ')}, ${entries[i]!}`;
    const suffix = remaining > 0 ? `, ... and ${remaining} more` : '';
    const candidate = `${prefix}${body}${suffix}`;
    if (Buffer.byteLength(candidate, 'utf8') <= maxBytes) {
      chosen.push(entries[i]!);
    } else {
      break;
    }
  }
  if (chosen.length === 0) return `${prefix}... and ${entries.length} more`;
  const omitted = entries.length - chosen.length;
  return omitted === 0
    ? `${prefix}${chosen.join(', ')}`
    : `${prefix}${chosen.join(', ')}, ... and ${omitted} more`;
}

export function buildDeferredToolCatalog(
  pool: readonly ToolDefinition[],
  mode: 'auto' | 'always',
): string {
  const footer = `${DEFERRED_TOOL_GUIDE}\n</deferred_tools>`;
  if (mode === 'always') return `<deferred_tools>\n${footer}`;

  const groupOf = (tool: ToolDefinition): string => tool.group ?? DEFAULT_TOOL_GROUP;
  const sorted = [...pool].sort((a, b) => asciiCompare(groupOf(a), groupOf(b)) || asciiCompare(a.name, b.name));
  const inlineOpen = `<deferred_tools mode="inline" total="${pool.length}">\n`;
  const lines: string[] = [];
  let bytes = Buffer.byteLength(inlineOpen + footer, 'utf8');
  for (const tool of sorted) {
    const summaryDesc = truncateSingleLineUtf8(tool.description, DEFERRED_CATALOG_DESC_BYTES);
    const line = `- [${escapeXml(groupOf(tool))}] ${escapeXml(tool.name)}: ${escapeXml(summaryDesc)}\n`;
    bytes += Buffer.byteLength(line, 'utf8');
    if (bytes > DEFERRED_CATALOG_BYTES) break;
    lines.push(line);
  }
  if (lines.length === pool.length) return inlineOpen + lines.join('') + footer;

  const counts = new Map<string, number>();
  for (const tool of sorted) {
    const group = groupOf(tool);
    counts.set(group, (counts.get(group) ?? 0) + 1);
  }
  const entries = [...counts].map(([group, count]) => `${escapeXml(group)} (${count})`);
  const summaryOpen = `<deferred_tools mode="search" total="${pool.length}">\n`;
  const available = Math.max(0, DEFERRED_CATALOG_BYTES - Buffer.byteLength(`${summaryOpen}\n${footer}`, 'utf8'));
  const groupsLine = formatBoundedGroupLine(entries, available);
  return `${summaryOpen}${groupsLine}\n${footer}`;
}

/** Build the compact `AnnouncedToolPool` snapshot from effective available domain tools (`active ∪ deferred`). */
export function buildAnnouncedToolPool(
  activeDomainTools: readonly ToolDefinition[],
  deferredPool: readonly ToolDefinition[],
): AnnouncedToolPool {
  const standaloneSet = new Set<string>();
  const groupBuckets = new Map<string, { kind: string; tools: Set<string> }>();
  const ingest = (tool: ToolDefinition): void => {
    const group = tool.group ?? DEFAULT_TOOL_GROUP;
    if (group === DEFAULT_TOOL_GROUP) {
      standaloneSet.add(tool.name);
      return;
    }
    let bucket = groupBuckets.get(group);
    if (bucket === undefined) {
      bucket = { kind: tool.kind ?? DEFAULT_TOOL_KIND, tools: new Set() };
      groupBuckets.set(group, bucket);
    }
    bucket.tools.add(tool.name);
  };
  for (const t of activeDomainTools) ingest(t);
  for (const t of deferredPool) ingest(t);

  const standalone = [...standaloneSet].sort(asciiCompare);
  const groups: Record<string, AnnouncedToolGroup> = {};
  for (const gid of [...groupBuckets.keys()].sort(asciiCompare)) {
    const bucket = groupBuckets.get(gid)!;
    groups[gid] = {
      kind: bucket.kind,
      tools: [...bucket.tools].sort(asciiCompare),
    };
  }
  return { standalone, groups };
}

/** Build exact exposed domain tool fingerprints for `FrozenRequest.toolFingerprints`. */
export function buildToolFingerprints(activeDomainTools: readonly ToolDefinition[]): Record<string, string> {
  const out: Record<string, string> = {};
  for (const tool of activeDomainTools) {
    out[tool.name] = toolFingerprint(tool);
  }
  return out;
}

/** Find the `announcedToolPool` of the most recent durably committed (`result !== undefined`) `purpose === 'turn'`
 *  request for `conversationId` on the active branch. Returns `null` on the first turn (suppresses `<tool_changes>`). */
export function findLastCommittedTurnAnnouncedPool(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  firstCommitSeq: (recordId: string) => number | undefined,
): AnnouncedToolPool | null {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    let bestSeq = -1;
    let bestCreatedAt = '';
    let bestRef: string | null = null;
    for (const slot of metaView.requests(conversationId)) {
      if (slot.meta.purpose !== 'turn' || !slot.meta.hasResult || slot.meta.hasAnnouncedToolPool !== true) continue;
      const key = `request:${slot.meta.requestRef}`;
      const seq = firstCommitSeq(key) ?? slot.seq;
      const createdAt = slot.meta.createdAt ?? '';
      if (seq > bestSeq || (seq === bestSeq && createdAt > bestCreatedAt)) {
        bestSeq = seq;
        bestCreatedAt = createdAt;
        bestRef = slot.meta.requestRef;
      }
    }
    if (bestRef === null) return null;
    if (metaView.readRequestAnnouncedToolPool !== undefined) {
      const pool = metaView.readRequestAnnouncedToolPool(bestRef);
      return isJsonObject(pool) ? (pool as unknown as AnnouncedToolPool) : null;
    }
    const raw = records.get(`request:${bestRef}`);
    return isJsonObject(raw) && isJsonObject(raw.announcedToolPool)
      ? (raw.announcedToolPool as unknown as AnnouncedToolPool)
      : null;
  }

  let bestSeq = -1;
  let bestCreatedAt = '';
  let bestPool: AnnouncedToolPool | null = null;

  for (const key of records.keys()) {
    if (!key.startsWith('request:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    if (value.purpose !== 'turn') continue;
    if (value.result === undefined || value.result === null) continue;
    if (!isJsonObject(value.owner) || value.owner.conversationId !== conversationId) continue;
    if (!isJsonObject(value.announcedToolPool)) continue;
    const seq = firstCommitSeq(key) ?? 0;
    const createdAt = typeof value.createdAt === 'string' ? value.createdAt : '';
    if (seq > bestSeq || (seq === bestSeq && createdAt > bestCreatedAt)) {
      bestSeq = seq;
      bestCreatedAt = createdAt;
      bestPool = value.announcedToolPool as unknown as AnnouncedToolPool;
    }
  }
  return bestPool;
}

/** Compute bounded (`<= 2048` UTF-8 bytes) `<tool_changes>` Layer 7 notice diffing `prev` vs `curr`.
 *  - Whole-group additions/removals emit group-level lines ONLY (never expanded into tool lists).
 *  - Surviving-group internal tool additions/removals fold into `Added tools:` / `Removed tools:`.
 *  - Appends `Use search_tools...` guidance ONLY when `searchToolsMounted === true`. */
export function buildToolChangesNotice(params: {
  readonly prev: AnnouncedToolPool | null;
  readonly curr: AnnouncedToolPool;
  readonly searchToolsMounted: boolean;
}): Layer7Notice | undefined {
  const { prev, curr, searchToolsMounted } = params;
  if (prev === null) return undefined;

  const addedGroups: string[] = [];
  const removedGroups: string[] = [];
  const addedToolsSet = new Set<string>();
  const removedToolsSet = new Set<string>();

  const prevGroupIds = new Set(Object.keys(prev.groups));
  const currGroupIds = new Set(Object.keys(curr.groups));

  for (const gid of [...currGroupIds].sort(asciiCompare)) {
    if (!prevGroupIds.has(gid)) {
      addedGroups.push(`${escapeXml(gid)} [${escapeXml(curr.groups[gid]!.kind)}]`);
    }
  }
  for (const gid of [...prevGroupIds].sort(asciiCompare)) {
    if (!currGroupIds.has(gid)) {
      removedGroups.push(`${escapeXml(gid)} [${escapeXml(prev.groups[gid]!.kind)}]`);
    }
  }

  // Standalone core tool diffs
  const prevStandalone = new Set(prev.standalone);
  const currStandalone = new Set(curr.standalone);
  for (const name of curr.standalone) {
    if (!prevStandalone.has(name)) addedToolsSet.add(name);
  }
  for (const name of prev.standalone) {
    if (!currStandalone.has(name)) removedToolsSet.add(name);
  }

  // Surviving-group internal tool diffs
  for (const gid of [...currGroupIds].sort(asciiCompare)) {
    if (!prevGroupIds.has(gid)) continue;
    const pSet = new Set(prev.groups[gid]!.tools);
    const cSet = new Set(curr.groups[gid]!.tools);
    for (const name of curr.groups[gid]!.tools) {
      if (!pSet.has(name)) addedToolsSet.add(name);
    }
    for (const name of prev.groups[gid]!.tools) {
      if (!cSet.has(name)) removedToolsSet.add(name);
    }
  }

  const addedTools = [...addedToolsSet].sort(asciiCompare).map(escapeXml);
  const removedTools = [...removedToolsSet].sort(asciiCompare).map(escapeXml);

  if (addedGroups.length === 0 && removedGroups.length === 0 && addedTools.length === 0 && removedTools.length === 0) {
    return undefined;
  }

  const sections: Array<{ readonly prefix: string; readonly items: readonly string[] }> = [];
  if (addedGroups.length > 0) sections.push({ prefix: 'Added groups: ', items: addedGroups });
  if (removedGroups.length > 0) sections.push({ prefix: 'Removed groups: ', items: removedGroups });
  if (addedTools.length > 0) sections.push({ prefix: 'Added tools: ', items: addedTools });
  if (removedTools.length > 0) sections.push({ prefix: 'Removed tools: ', items: removedTools });

  const openTag = '<tool_changes>\n';
  const tailGuide = searchToolsMounted
    ? `\n${TOOL_CHANGES_DEFERRED_GUIDE}`
    : '';
  const closeTag = `${tailGuide}\n</tool_changes>`;

  const renderLines = (lines: readonly string[]): string => `${openTag}${lines.join('\n')}${closeTag}`;
  const fullLines = sections.map(s => `${s.prefix}${s.items.join(', ')}`);
  const fullXml = renderLines(fullLines);
  if (Buffer.byteLength(fullXml, 'utf8') <= MAX_TOOL_CHANGES_BYTES) {
    return {
      event: 'tool_changes_notice',
      content: fullXml,
    };
  }

  // Entry-boundary bounded truncation (`<= 2048` UTF-8 bytes) reserving space so every non-empty section renders.
  const overheadBytes = Buffer.byteLength(openTag, 'utf8')
    + Buffer.byteLength(closeTag, 'utf8')
    + Math.max(0, sections.length - 1); // `\n` separators between section lines
  const minReservedPerSection = sections.map(s =>
    Buffer.byteLength(`${s.prefix}... and ${s.items.length} more`, 'utf8'),
  );
  let remainingBodyBytes = MAX_TOOL_CHANGES_BYTES - overheadBytes;
  const boundedLines: string[] = [];

  for (let idx = 0; idx < sections.length; idx += 1) {
    const sec = sections[idx]!;
    let reservedLater = 0;
    for (let j = idx + 1; j < sections.length; j += 1) {
      reservedLater += minReservedPerSection[j]!;
    }
    const available = Math.max(minReservedPerSection[idx]!, remainingBodyBytes - reservedLater);
    const fullLine = `${sec.prefix}${sec.items.join(', ')}`;
    const fullLineBytes = Buffer.byteLength(fullLine, 'utf8');
    if (fullLineBytes <= available) {
      boundedLines.push(fullLine);
      remainingBodyBytes -= fullLineBytes;
      continue;
    }

    const kept: string[] = [];
    for (let i = 0; i < sec.items.length; i += 1) {
      const candidateItems = [...kept, sec.items[i]!];
      const restCount = sec.items.length - candidateItems.length;
      const candidateLine = restCount > 0
        ? `${sec.prefix}${candidateItems.join(', ')}, ... and ${restCount} more`
        : `${sec.prefix}${candidateItems.join(', ')}`;
      if (Buffer.byteLength(candidateLine, 'utf8') <= available) {
        kept.push(sec.items[i]!);
      } else {
        break;
      }
    }
    const omitted = sec.items.length - kept.length;
    const line = kept.length > 0
      ? `${sec.prefix}${kept.join(', ')}, ... and ${omitted} more`
      : `${sec.prefix}... and ${omitted} more`;
    boundedLines.push(line);
    remainingBodyBytes -= Buffer.byteLength(line, 'utf8');
  }

  const content = renderLines(boundedLines);
  return {
    event: 'tool_changes_notice',
    content,
  };
}

/** Single shared projection of `FrozenRequest.layer7Notices` into transient native `role: 'event'` tail messages.
 *  Used identically by `computeContextBudget` (budget) and `providerRequest` (wire). */
export function projectLayer7NoticeMessages(notices: readonly Layer7Notice[] | undefined): ModelMessage[] {
  if (notices === undefined || notices.length === 0) return [];
  const out: ModelMessage[] = [];
  for (const notice of notices) {
    out.push({
      role: 'event',
      event: notice.event,
      content: notice.content,
      ...(notice.meta === undefined ? {} : { meta: notice.meta }),
    });
  }
  return out;
}

/** Compute default headroom `max(1024, ceil(0.05 * contextTokens))` unless overridden. */
export function resolveHeadroomTokens(contextTokens: number, override?: number): number {
  if (override !== undefined) return override;
  return Math.min(Math.floor(contextTokens / 4), Math.max(1024, Math.ceil(contextTokens * 0.05)));
}

/** Compute deterministic context budget snapshot together with raw uncalibrated static estimate. */
export function computeBudgetWithRaw(params: {
  readonly entry: ProviderModel;
  readonly protocol?: ProviderType;
  readonly maxOutputTokens: number;
  readonly headroomOverride?: number;
  readonly messages: ModelMessage[];
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly responseFormat?: ModelResponseFormat;
  readonly effort?: ReasoningEffort;
  readonly activeModelKey?: string;
  readonly activeModelBindingHash?: string;
  readonly calibrationRatio?: number;
}): { readonly budget: ContextBudgetSnapshot; readonly rawEstimatedInputTokens: number } {
  const {
    entry,
    protocol,
    maxOutputTokens,
    headroomOverride,
    messages,
    tools,
    toolChoice,
    responseFormat,
    effort,
    activeModelKey,
    activeModelBindingHash,
    calibrationRatio,
  } = params;
  const headroomTokens = resolveHeadroomTokens(entry.contextTokens, headroomOverride);
  const availableInputBudget = Math.max(1, entry.contextTokens - maxOutputTokens - headroomTokens);
  // Apply the exact same modality rule as dispatch (`resolveModelMessagesModalities`) without reading disk base64:
  // - `!supportsImage`: project image parts (`data` OR `artifactRef`) to omitted-image placeholders before encoding.
  // - `supportsImage`: `estimateInputTokens` counts both inline (`data`) and offloaded (`artifactRef`) image tiles.
  const supportsImage = (entry.inputModalities ?? ['text']).includes('image');
  const budgetMessages = supportsImage
    ? messages
    : resolveModelMessagesModalities(messages, false);
  const rawEstimatedInputTokens = estimateInputTokens(
    {
      model: entry.wireModelId ?? entry.id,
      ...(activeModelKey === undefined ? {} : { activeModelKey }),
      ...(activeModelBindingHash === undefined ? {} : { activeModelBindingHash }),
      messages: budgetMessages,
      ...(tools === undefined ? {} : { tools }),
      ...(toolChoice === undefined ? {} : { toolChoice }),
      ...(responseFormat === undefined ? {} : { responseFormat }),
      maxOutputTokens,
      ...(effort === undefined ? {} : { effort }),
    },
    protocol,
  );
  const effectiveRatio = calibrationRatio !== undefined && Number.isFinite(calibrationRatio) && calibrationRatio > 1.0
    ? calibrationRatio
    : 1.0;
  const estimatedInputTokens = effectiveRatio > 1.0
    ? Math.ceil(rawEstimatedInputTokens * effectiveRatio)
    : rawEstimatedInputTokens;
  const remainingInputTokens = availableInputBudget - estimatedInputTokens;
  const ratio = estimatedInputTokens / availableInputBudget;
  return {
    rawEstimatedInputTokens,
    budget: {
      contextTokens: entry.contextTokens,
      estimatedInputTokens,
      reservedOutputTokens: maxOutputTokens,
      headroomTokens,
      availableInputBudget,
      remainingInputTokens,
      ratio,
    },
  };
}

/** Compute deterministic context budget snapshot for a candidate model payload. */
export function computeContextBudget(params: {
  readonly entry: ProviderModel;
  readonly protocol?: ProviderType;
  readonly maxOutputTokens: number;
  readonly headroomOverride?: number;
  readonly messages: ModelMessage[];
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly responseFormat?: ModelResponseFormat;
  readonly effort?: ReasoningEffort;
  readonly activeModelKey?: string;
  readonly activeModelBindingHash?: string;
  readonly calibrationRatio?: number;
}): ContextBudgetSnapshot {
  return computeBudgetWithRaw(params).budget;
}

/** Project one frozen request into the provider-ready payload copy (leaving frozen logical history intact). */
export function providerRequest(request: FrozenRequest): FrozenRequest {
  const logical = clone(request.messages) as LogicalModelMessage[];
  const base = providerToolReceiptMessages(logical, request.model, request.modelBindingHash);
  const scheduled = request.scheduling === undefined
    ? base
    : schedulingMessages(base, request.scheduling, request.schedulingHistory ?? []);
  const noticeMessages = projectLayer7NoticeMessages(request.layer7Notices);
  const messages: ModelMessage[] = noticeMessages.length === 0
    ? scheduled
    : [...scheduled, ...noticeMessages];
  return {
    ...request,
    messages,
    ...(request.tools === undefined ? {} : { tools: request.tools }),
  };
}

const MIN_CALIBRATION_RAW_ESTIMATE = 4_096;
const MAX_CALIBRATION_RATIO = 2.5;

/** Resolve O(1) upward input-token calibration ratio (`1.0..=2.5`) from the latest branch-visible
 *  terminal `purpose === 'turn'` attempt matching `(conversationId, activeModel, activeModelBindingHash)`
 *  committed strictly after `max(activeCompactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq)`.
 *  Performs zero disk body reads and yields identical results across warm and cold open. */
export function resolveInputTokenCalibrationRatio(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly conversationId: string;
  readonly activeModel: string;
  readonly activeModelBindingHash?: string;
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly compactionViewCommitSeq: number;
  readonly firstCommitSeq?: (recordId: string) => number | undefined;
}): number {
  const {
    records,
    conversationId,
    activeModel,
    activeModelBindingHash,
    activeCompactionView,
    compactionViewCommitSeq,
    firstCommitSeq,
  } = params;
  const compactionBarrierSeq = Math.max(
    activeCompactionView?.coveredThroughSeq ?? 0,
    compactionViewCommitSeq,
  );

  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    let latest: {
      readonly requestCommitSeq: number;
      readonly attemptNumber: number;
      readonly requestRef: string;
      readonly model: string;
      readonly input: number;
    } | undefined;
    if (metaView.latestCalibrationSample !== undefined) {
      // Strict O(1) lookup with zero disk reads and zero iteration over historical attempts.
      latest = metaView.latestCalibrationSample(conversationId);
    } else {
      for (const slot of metaView.attempts()) {
        const m = slot.meta;
        if (m.conversationId !== conversationId) continue;
        if (m.purpose !== 'turn') continue;
        if (m.status === 'pending') continue;
        if (!m.finalFields?.includes('input')) continue;
        const input = m.usage?.input;
        if (typeof input !== 'number' || !Number.isSafeInteger(input) || input <= 0) continue;
        const reqCommitSeq = metaView.firstCommitSeq(`request:${m.ref}`) ?? metaView.requestByRef(m.ref)?.seq;
        if (reqCommitSeq === undefined) continue;
        if (
          latest === undefined
          || reqCommitSeq > latest.requestCommitSeq
          || (reqCommitSeq === latest.requestCommitSeq && m.number > latest.attemptNumber)
        ) {
          latest = {
            requestCommitSeq: reqCommitSeq,
            attemptNumber: m.number,
            requestRef: m.ref,
            model: m.model,
            input,
          };
        }
      }
    }
    if (latest === undefined) return 1.0;
    if (latest.requestCommitSeq <= compactionBarrierSeq) return 1.0;
    if (latest.model !== activeModel) return 1.0;
    const reqSlot = metaView.requestByRef(latest.requestRef);
    if (reqSlot === undefined) return 1.0;
    const rawEst = reqSlot.meta.estimatedInputTokens;
    if (typeof rawEst !== 'number' || !Number.isSafeInteger(rawEst) || rawEst < MIN_CALIBRATION_RAW_ESTIMATE) {
      return 1.0;
    }
    const reqHash = reqSlot.meta.modelBindingHash;
    if (
      typeof reqHash === 'string' && reqHash.length > 0
      && typeof activeModelBindingHash === 'string' && activeModelBindingHash.length > 0
      && reqHash !== activeModelBindingHash
    ) {
      return 1.0;
    }
    if (latest.input <= rawEst) return 1.0;
    return Math.min(MAX_CALIBRATION_RATIO, Math.max(1.0, latest.input / rawEst));
  }

  let latest: {
    readonly requestCommitSeq: number;
    readonly attemptNumber: number;
    readonly requestRef: string;
    readonly model: string;
    readonly input: number;
  } | null = null;
  for (const key of records.keys()) {
    if (!key.startsWith('attempt:')) continue;
    const val = records.get(key);
    if (!isJsonObject(val) || val.status === 'pending' || !isJsonObject(val.usage)) continue;
    if (!Array.isArray(val.finalFields) || !val.finalFields.includes('input')) continue;
    const input = val.usage.input;
    if (typeof input !== 'number' || !Number.isSafeInteger(input) || input <= 0) continue;
    const rest = key.slice('attempt:'.length);
    const colon = rest.lastIndexOf(':');
    const ref = colon > 0 ? rest.slice(0, colon) : rest;
    const num = typeof val.number === 'number' && Number.isSafeInteger(val.number) ? val.number : 1;
    const rawReq = records.get(`request:${ref}`);
    if (!isJsonObject(rawReq) || !isJsonObject(rawReq.owner)) continue;
    if (rawReq.owner.conversationId !== conversationId || rawReq.purpose !== 'turn') continue;
    const model = typeof rawReq.model === 'string' ? rawReq.model : '';
    const reqCommitSeq = firstCommitSeq?.(`request:${ref}`) ?? firstCommitSeq?.(key) ?? 0;
    if (
      latest === null
      || reqCommitSeq > latest.requestCommitSeq
      || (reqCommitSeq === latest.requestCommitSeq && num > latest.attemptNumber)
    ) {
      latest = { requestCommitSeq: reqCommitSeq, attemptNumber: num, requestRef: ref, model, input };
    }
  }
  if (latest === null) return 1.0;
  if (latest.requestCommitSeq <= compactionBarrierSeq) return 1.0;
  if (latest.model !== activeModel) return 1.0;
  const rawReq = records.get(`request:${latest.requestRef}`);
  if (!isJsonObject(rawReq)) return 1.0;
  const rawEst = typeof rawReq.estimatedInputTokens === 'number' && Number.isSafeInteger(rawReq.estimatedInputTokens)
    ? rawReq.estimatedInputTokens
    : isJsonObject(rawReq.budget)
        && typeof rawReq.budget.estimatedInputTokens === 'number'
        && Number.isSafeInteger(rawReq.budget.estimatedInputTokens)
      ? rawReq.budget.estimatedInputTokens
      : undefined;
  if (rawEst === undefined || rawEst < MIN_CALIBRATION_RAW_ESTIMATE) return 1.0;
  const reqHash = typeof rawReq.modelBindingHash === 'string' ? rawReq.modelBindingHash : undefined;
  if (
    reqHash !== undefined && reqHash.length > 0
    && typeof activeModelBindingHash === 'string' && activeModelBindingHash.length > 0
    && reqHash !== activeModelBindingHash
  ) {
    return 1.0;
  }
  if (latest.input <= rawEst) return 1.0;
  return Math.min(MAX_CALIBRATION_RATIO, Math.max(1.0, latest.input / rawEst));
}

/** Resolve effective output token limit clamped against catalog entry bounds. */
export function effectiveMaxOutputTokens(
  entry: ProviderModel,
  requested: number | null | undefined,
  provider?: Provider,
): number {
  void provider;
  const cap = Math.min(entry.maxOutputTokens, Math.max(1, entry.contextTokens - 1));
  if (requested === undefined || requested === null) return cap;
  return Math.min(requested, cap);
}
