/** CompactionPlanSchema, selective compaction prompt asset, and deterministic partition validation (Layer 4). */
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { DEFAULT_RECALL_SPINE_MAX_BYTES } from '../../definitions/profile.js';
import type { CompactionUnitRange, CompactionViewEntry, CompactionViewRecord } from '../../records/conversation.js';
import { newRef } from '../../util/ids.js';
import { isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  estimateMessagesTokens,
  formatCompactedSummaryMessages,
  parseSummaryOrdinal,
  parseUnitOrdinal,
  type ContextUnit,
  type SpineMessageSource,
} from './units.js';

const PROMPT_PATH = join(import.meta.dirname, '..', 'prompts', 'compaction', 'selective-plan.md');
let cachedPrompt: string | null = null;

/** Load and cache the packaged default selective compaction prompt asset. */
export function loadSelectivePlanPrompt(): string {
  if (cachedPrompt !== null) return cachedPrompt;
  cachedPrompt = readFileSync(PROMPT_PATH, 'utf8').trim();
  return cachedPrompt;
}

/** Canonical JSON Schema for selective span compaction strictly conforming to OpenAI Structured Outputs (`strict: true`). */
export const COMPACTION_PLAN_SCHEMA: Record<string, unknown> = {
  type: 'object',
  additionalProperties: false,
  properties: {
    spans: {
      type: 'array',
      items: {
        type: 'object',
        additionalProperties: false,
        properties: {
          action: { type: 'string', enum: ['keep', 'compact'] },
          startUnitId: { type: 'string' },
          endUnitId: { type: 'string' },
          summary: { type: ['string', 'null'] },
          preservedRefs: {
            anyOf: [
              { type: 'array', items: { type: 'string' } },
              { type: 'null' },
            ],
          },
        },
        required: ['action', 'startUnitId', 'endUnitId', 'summary', 'preservedRefs'],
      },
    },
  },
  required: ['spans'],
};

export type CompactionPlanSpan =
  | {
      readonly action: 'keep';
      readonly startUnitId: string;
      readonly endUnitId: string;
    }
  | {
      readonly action: 'compact';
      readonly startUnitId: string;
      readonly endUnitId: string;
      readonly summary: string;
      readonly preservedRefs?: readonly string[];
    };

export type CompactionPlan = {
  readonly spans: readonly CompactionPlanSpan[];
};

export type PlanValidationResult =
  | { readonly ok: true; readonly view: CompactionViewRecord }
  | { readonly ok: false; readonly reason: string };

/** Build the sideband directive prompt combining custom/default instructions with the ordered unit catalog and optional focus. */
export function buildCompactionDirectivePrompt(
  units: readonly ContextUnit[],
  customPrompt?: string,
  focus?: string,
): string {
  const base = customPrompt !== undefined && customPrompt.trim().length > 0
    ? customPrompt.trim()
    : loadSelectivePlanPrompt();
  const catalog = units.map(unit =>
    `- ${unit.unitId} [${unit.kind}, ~${unit.estimatedTokens} tok, msgs ${unit.startMsgIndex}..${unit.endMsgIndex}]: ${unit.preview}`,
  ).join('\n');
  const trimmedFocus = focus?.trim();
  const focusSuffix = trimmedFocus !== undefined && trimmedFocus.length > 0
    ? `\n\n<compaction_focus>\n${trimmedFocus}\n</compaction_focus>`
    : '';
  return (
    `${base}\n\n`
    + `Closed context units (${units[0]?.unitId ?? 'none'} .. ${units.at(-1)?.unitId ?? 'none'}):\n`
    + `${catalog}\n\n`
    + `Return strictly valid JSON: {"spans":[{"action":"keep"|"compact","startUnitId":"u_...","endUnitId":"u_...","summary":"..."|null,"preservedRefs":[...]|null}]}.${focusSuffix}`
  );
}

/** Normalize either `{ spans: [{ startUnitId, endUnitId }] }` or `{ segments: [{ fromUnitId, toUnitId }] }`. */
function extractRawSpans(candidate: unknown): unknown[] | null {
  if (!isJsonObject(candidate)) return null;
  if (Array.isArray(candidate.spans)) return candidate.spans;
  if (Array.isArray(candidate.segments)) return candidate.segments;
  return null;
}

function compareUnitRange(a: CompactionUnitRange, b: CompactionUnitRange): number {
  if (a.startMsgIndex !== b.startMsgIndex) return a.startMsgIndex - b.startMsgIndex;
  if (a.endMsgIndex !== b.endMsgIndex) return a.endMsgIndex - b.endMsgIndex;
  return a.unitId < b.unitId ? -1 : a.unitId > b.unitId ? 1 : 0;
}

/** Separate underlying leaf atomic `u_<N>` ranges (strictly ascending by `startMsgIndex`)
 *  from nested absorbed ancestor `c_<N>` summary ranges (`summaryRanges`). */
function collectLeafAndSummaryRanges(spanUnits: readonly ContextUnit[]): {
  readonly unitRanges: CompactionUnitRange[];
  readonly summaryRanges: CompactionUnitRange[];
} {
  const leafRanges: CompactionUnitRange[] = [];
  const leafSeen = new Set<string>();
  const summaryRanges: CompactionUnitRange[] = [];
  const summarySeen = new Set<string>();

  const addLeaf = (r: CompactionUnitRange): void => {
    if (parseUnitOrdinal(r.unitId) === null || leafSeen.has(r.unitId)) return;
    leafSeen.add(r.unitId);
    leafRanges.push({
      unitId: r.unitId,
      startMsgIndex: r.startMsgIndex,
      endMsgIndex: r.endMsgIndex,
    });
  };

  const addSummary = (r: CompactionUnitRange): void => {
    if (parseSummaryOrdinal(r.unitId) === null || summarySeen.has(r.unitId)) return;
    summarySeen.add(r.unitId);
    summaryRanges.push({
      unitId: r.unitId,
      startMsgIndex: r.startMsgIndex,
      endMsgIndex: r.endMsgIndex,
    });
  };

  for (const u of spanUnits) {
    if (u.kind === 'compacted_summary' && u.compactedEntry !== undefined) {
      for (const nestedLeaf of u.compactedEntry.unitRanges) {
        addLeaf(nestedLeaf);
      }
      for (const nestedSum of u.compactedEntry.summaryRanges ?? []) {
        addSummary(nestedSum);
      }
      addSummary({
        unitId: u.compactedEntry.summaryId,
        startMsgIndex: u.compactedEntry.startMsgIndex,
        endMsgIndex: u.compactedEntry.endMsgIndex,
      });
    } else if (parseUnitOrdinal(u.unitId) !== null) {
      addLeaf({
        unitId: u.unitId,
        startMsgIndex: u.startMsgIndex,
        endMsgIndex: u.endMsgIndex,
      });
    } else if (parseSummaryOrdinal(u.unitId) !== null) {
      addSummary({
        unitId: u.unitId,
        startMsgIndex: u.startMsgIndex,
        endMsgIndex: u.endMsgIndex,
      });
    }
  }

  leafRanges.sort(compareUnitRange);
  summaryRanges.sort(compareUnitRange);
  return { unitRanges: leafRanges, summaryRanges };
}

/** Deterministic pure validator & materializer for a selective compaction plan (Schema v8).
 *
 *  Checks:
 *  1. Non-empty units & valid span array;
 *  2. Exact contiguous partition from `units[0]` through `units[last]` (zero gaps, zero overlaps);
 *  3. At least one `compact` span with non-empty `summary`;
 *  4. Strict positive net token reduction (`afterTokens < beforeTokens`), computed with the EXACT
 *     same `<compacted_context>` + proportionally capped `<unit_spine>` formatter and `spineMaxBytes`
 *     used by normal context projection;
 *  5. Assigns unique monotonic `summaryId` (`c_<N>`), leaf-only `unitRanges`, and optional absorbed `summaryRanges`. */
export function validateAndMaterializePlan(params: {
  readonly conversationId: string;
  readonly branchId: string;
  readonly units: readonly ContextUnit[];
  readonly candidatePlan: unknown;
  readonly coveredThroughSeq: number;
  readonly parentViewId: string | null;
  readonly nextUnitOrdinal?: number;
  readonly nextSummaryOrdinal?: number;
  readonly requireNetReduction?: boolean;
  readonly spineSource?: SpineMessageSource;
  readonly spineMaxBytes?: number;
}): PlanValidationResult {
  const { conversationId, branchId, units, candidatePlan, coveredThroughSeq, parentViewId } = params;
  if (units.length === 0) return { ok: false, reason: 'no-units' };
  const rawSpans = extractRawSpans(candidatePlan);
  if (rawSpans === null || rawSpans.length === 0) return { ok: false, reason: 'invalid-spans' };

  const spineMaxBytes = params.spineMaxBytes ?? DEFAULT_RECALL_SPINE_MAX_BYTES;
  const spineSource: SpineMessageSource = params.spineSource
    ?? units.flatMap(u => (u.kind === 'compacted_summary' ? [] : u.messages));

  const unitById = new Map<string, { unit: ContextUnit; idx: number }>();
  let maxUnitOrd = (params.nextUnitOrdinal ?? 1) - 1;
  let maxSumOrd = (params.nextSummaryOrdinal ?? 1) - 1;
  for (let i = 0; i < units.length; i += 1) {
    const u = units[i]!;
    unitById.set(u.unitId, { unit: u, idx: i });
    const uo = parseUnitOrdinal(u.unitId);
    if (uo !== null) maxUnitOrd = Math.max(maxUnitOrd, uo);
    const so = parseSummaryOrdinal(u.unitId);
    if (so !== null) maxSumOrd = Math.max(maxSumOrd, so);
    if (u.compactedEntry !== undefined) {
      const eso = parseSummaryOrdinal(u.compactedEntry.summaryId);
      if (eso !== null) maxSumOrd = Math.max(maxSumOrd, eso);
      for (const r of u.compactedEntry.unitRanges) {
        const ro = parseUnitOrdinal(r.unitId);
        if (ro !== null) maxUnitOrd = Math.max(maxUnitOrd, ro);
      }
      for (const sr of u.compactedEntry.summaryRanges ?? []) {
        const sro = parseSummaryOrdinal(sr.unitId);
        if (sro !== null) maxSumOrd = Math.max(maxSumOrd, sro);
      }
    }
  }
  const nextUnitOrd = maxUnitOrd + 1;
  let nextSumOrd = maxSumOrd + 1;

  const entries: CompactionViewEntry[] = [];
  let expectedIndex = 0;
  let compactCount = 0;
  let beforeTokens = 0;
  for (const unit of units) beforeTokens += unit.estimatedTokens;
  let afterTokens = 0;

  for (const raw of rawSpans) {
    if (!isJsonObject(raw)) return { ok: false, reason: 'invalid-spans' };
    const action = raw.action;
    if (action !== 'keep' && action !== 'compact') return { ok: false, reason: 'invalid-span-action' };
    const startId = typeof raw.startUnitId === 'string'
      ? raw.startUnitId
      : typeof raw.fromUnitId === 'string'
        ? raw.fromUnitId
        : null;
    const endId = typeof raw.endUnitId === 'string'
      ? raw.endUnitId
      : typeof raw.toUnitId === 'string'
        ? raw.toUnitId
        : null;
    if (startId === null || endId === null) return { ok: false, reason: 'invalid-spans' };
    const startInfo = unitById.get(startId);
    const endInfo = unitById.get(endId);
    if (startInfo === undefined || endInfo === undefined) return { ok: false, reason: 'unknown-unit-id' };
    if (startInfo.idx !== expectedIndex) return { ok: false, reason: 'non-contiguous-or-overlapping-span' };
    if (endInfo.idx < startInfo.idx) return { ok: false, reason: 'non-contiguous-or-overlapping-span' };

    const spanUnits = units.slice(startInfo.idx, endInfo.idx + 1);
    const startMsgIndex = spanUnits[0]!.startMsgIndex;
    const endMsgIndex = spanUnits[spanUnits.length - 1]!.endMsgIndex;

    if (action === 'keep') {
      if (raw.summary !== undefined && raw.summary !== null && typeof raw.summary !== 'string') {
        return { ok: false, reason: 'invalid-spans' };
      }
      if (
        raw.preservedRefs !== undefined
        && raw.preservedRefs !== null
        && (!Array.isArray(raw.preservedRefs) || raw.preservedRefs.some(r => typeof r !== 'string' || r === ''))
      ) {
        return { ok: false, reason: 'invalid-spans' };
      }
      // Preserve any nested previously-compacted summary entries intact AND preserve exact leaf unitRanges.
      let run: ContextUnit[] = [];
      const flushRun = (): void => {
        if (run.length > 0) {
          const first = run[0]!;
          const last = run[run.length - 1]!;
          entries.push({
            kind: 'keep',
            startUnitId: first.unitId,
            endUnitId: last.unitId,
            startMsgIndex: first.startMsgIndex,
            endMsgIndex: last.endMsgIndex,
            unitRanges: run.map(u => ({
              unitId: u.unitId,
              startMsgIndex: u.startMsgIndex,
              endMsgIndex: u.endMsgIndex,
            })),
          });
          run = [];
        }
      };
      for (const u of spanUnits) {
        afterTokens += u.estimatedTokens;
        if (u.kind === 'compacted_summary' && u.compactedEntry !== undefined) {
          flushRun();
          entries.push({ ...u.compactedEntry });
        } else {
          run.push(u);
        }
      }
      flushRun();
    } else {
      if (typeof raw.summary !== 'string' || raw.summary.trim().length === 0) {
        return { ok: false, reason: 'empty-compact-summary' };
      }
      let preservedRefs: readonly string[] | undefined;
      if (raw.preservedRefs !== undefined && raw.preservedRefs !== null) {
        if (!Array.isArray(raw.preservedRefs) || raw.preservedRefs.some(r => typeof r !== 'string' || r === '')) {
          return { ok: false, reason: 'invalid-spans' };
        }
        if (raw.preservedRefs.length > 0) {
          preservedRefs = [...raw.preservedRefs];
        }
      }
      compactCount += 1;
      const summaryId = `c_${nextSumOrd}`;
      nextSumOrd += 1;
      const { unitRanges, summaryRanges } = collectLeafAndSummaryRanges(spanUnits);
      const leafStartUnitId = unitRanges[0]?.unitId ?? startId;
      const leafEndUnitId = unitRanges[unitRanges.length - 1]?.unitId ?? endId;
      const compactEntry: Extract<CompactionViewEntry, { kind: 'compact' }> = {
        kind: 'compact',
        summaryId,
        startUnitId: leafStartUnitId,
        endUnitId: leafEndUnitId,
        startMsgIndex,
        endMsgIndex,
        summary: raw.summary.trim(),
        ...(preservedRefs === undefined ? {} : { preservedRefs }),
        unitRanges,
        ...(summaryRanges.length === 0 ? {} : { summaryRanges }),
      };
      entries.push(compactEntry);
      afterTokens += estimateMessagesTokens(
        formatCompactedSummaryMessages(compactEntry, spineSource, spineMaxBytes),
      );
    }

    expectedIndex = endInfo.idx + 1;
  }

  if (expectedIndex !== units.length) {
    return { ok: false, reason: 'incomplete-partition' };
  }
  if (compactCount === 0) {
    return { ok: false, reason: 'no-compact-span' };
  }
  if (params.requireNetReduction !== false && afterTokens >= beforeTokens) {
    return { ok: false, reason: 'no-net-token-reduction' };
  }

  const lastUnit = units[units.length - 1]!;
  return {
    ok: true,
    view: {
      viewId: newRef(),
      conversationId,
      branchId,
      coveredThroughSeq,
      coveredThroughMsgIndex: lastUnit.endMsgIndex,
      parentViewId,
      entries,
      nextUnitOrdinal: nextUnitOrd,
      nextSummaryOrdinal: nextSumOrd,
      beforeTokens,
      afterTokens,
      createdAt: now(),
    },
  };
}
