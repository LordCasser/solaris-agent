/** Deferred domain tool discovery (`search_tools`) and KV-cache-safe skill catalog search/loading (`search_skills`, `load_skill`). */
import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
} from '../../definitions/profile.js';
import {
  isValidSkillId,
  isValidSkillPrefixFilter,
  SKILL_INLINE_RECEIPT_BYTES,
  type NormalizedSkill,
} from '../../definitions/skill.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { SkillCatalogEntry } from '../../surface/skills.js';
import { toolFingerprint } from '../../surface/snapshot.js';
import {
  alignUtf8Down,
  isJsonObject,
  nextUtf8CodepointEnd,
  onlyKeys,
  serializedInnerJsonBytes,
} from '../../util/json.js';
import { addressDisplay, producerRef, storeEvidence } from '../tools/evidence.js';
import type { CallContinuation, CallEvidence } from '../tools/records.js';

export type { SkillCatalogEntry };

const DEFAULT_SEARCH_SKILLS_LIMIT = 16;
const MAX_SEARCH_SKILLS_LIMIT = 50;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

export type DiscoveryMatch = {
  readonly name: string;
  readonly description: string;
  readonly fingerprint: string;
};

/** Parse and validate `search_tools({ query })` arguments. */
export function parseSearchToolsArguments(value: unknown): { query: string } {
  if (!isJsonObject(value) || typeof value.query !== 'string' || value.query.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  return { query: value.query.trim() };
}

/** Lexical search over allowed deferred domain tools for the current conversation. */
export function searchDeferredTools(
  query: string,
  deferredPool: readonly ToolDefinition[],
  limit = 16,
): DiscoveryMatch[] {
  const lowered = query.toLowerCase();
  const tokens = lowered.split(/[^a-z0-9_\u4e00-\u9fff]+/i).filter(t => t.length > 0);
  const scored: { tool: ToolDefinition; score: number; order: number }[] = [];
  for (const [order, tool] of deferredPool.entries()) {
    const haystack = `${tool.name} ${tool.description}`.toLowerCase();
    let score = 0;
    if (haystack.includes(lowered)) score += 100;
    for (const token of tokens) {
      if (tool.name.toLowerCase().includes(token)) score += 20;
      else if (tool.description.toLowerCase().includes(token)) score += 10;
    }
    if (score > 0 || lowered === '*') scored.push({ tool, score, order });
  }
  scored.sort((a, b) => b.score - a.score || a.order - b.order);
  return scored.slice(0, limit).map(({ tool }) => ({
    name: tool.name,
    description: tool.description.slice(0, 256),
    fingerprint: toolFingerprint(tool),
  }));
}

export type SearchSkillsArguments = {
  readonly query: string;
  readonly prefix?: string;
  readonly limit: number;
};

/** Parse and validate `search_skills({ query, prefix?, limit? })`. */
export function parseSearchSkillsArguments(value: unknown): SearchSkillsArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  onlyKeys(value, ['query', 'prefix', 'limit'], 'invalid-arguments');
  if (typeof value.query !== 'string' || value.query.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  let prefix: string | undefined;
  if (value.prefix !== undefined) {
    if (!isValidSkillPrefixFilter(value.prefix)) {
      throw new ServiceError('invalid-arguments');
    }
    prefix = value.prefix;
  }
  let limit = DEFAULT_SEARCH_SKILLS_LIMIT;
  if (value.limit !== undefined) {
    if (typeof value.limit !== 'number' || !Number.isSafeInteger(value.limit) || value.limit < 1) {
      throw new ServiceError('invalid-arguments');
    }
    limit = Math.min(MAX_SEARCH_SKILLS_LIMIT, value.limit);
  }
  return {
    query: value.query.trim(),
    ...(prefix === undefined ? {} : { prefix }),
    limit,
  };
}

/** Parse and validate `load_skill({ id })` requiring strict ASCII `SKILL_ID`. */
export function parseLoadSkillArguments(value: unknown): { id: string } {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  onlyKeys(value, ['id'], 'invalid-arguments');
  if (!isValidSkillId(value.id)) {
    throw new ServiceError('invalid-arguments');
  }
  return { id: value.id };
}

/** Search `onDemandEntries` with optional `prefix` and `limit`, sorted deterministically by `(score DESC, id ASC)`. */
export function searchSkillCatalog(
  query: string,
  entries: readonly SkillCatalogEntry[],
  options: { readonly prefix?: string; readonly limit?: number } = {},
): { readonly totalMatched: number; readonly matches: SkillCatalogEntry[] } {
  const { prefix, limit = DEFAULT_SEARCH_SKILLS_LIMIT } = options;
  const scoped = prefix === undefined ? entries : entries.filter(e => e.id.startsWith(prefix));
  const lowered = query.toLowerCase();
  const tokens = lowered.split(/[^a-z0-9_/\u4e00-\u9fff]+/i).filter(t => t.length > 0);
  const scored: { entry: SkillCatalogEntry; score: number }[] = [];
  for (const entry of scoped) {
    const haystack = `${entry.id} ${entry.name} ${entry.description} ${entry.whenToUse ?? ''}`.toLowerCase();
    let score = 0;
    if (lowered !== '*' && haystack.includes(lowered)) score += 100;
    for (const token of tokens) {
      if (entry.id.toLowerCase().includes(token)) score += 20;
      else if (haystack.includes(token)) score += 10;
    }
    if (score > 0 || lowered === '*') scored.push({ entry, score });
  }
  scored.sort((a, b) => b.score - a.score || asciiCompare(a.entry.id, b.entry.id));
  return {
    totalMatched: scored.length,
    matches: scored.slice(0, limit).map(item => item.entry),
  };
}

function utf8CodePointBoundaries(buf: Buffer, maxOffset = buf.length): number[] {
  const limit = Math.min(buf.length, maxOffset);
  const boundaries: number[] = [0];
  for (let pos = 1; pos <= limit; pos += 1) {
    if (pos === buf.length || (buf[pos]! & 0xc0) !== 0x80) {
      boundaries.push(pos);
    }
  }
  return boundaries;
}

/** Shrink `text` strictly along UTF-8 code-point boundaries until `fits(candidate)` returns true (or `floorBytes` is reached). */
function shrinkUtf8Text(text: string, floorBytes: number, fits: (candidate: string) => boolean): string {
  if (fits(text)) return text;
  const buf = Buffer.from(text, 'utf8');
  const boundaries = utf8CodePointBoundaries(buf);
  let floorIdx = 0;
  if (floorBytes > 0) {
    for (let i = 0; i < boundaries.length; i += 1) {
      if (boundaries[i]! <= floorBytes) floorIdx = i;
      else break;
    }
  }
  const floorCandidate = buf.subarray(0, boundaries[floorIdx]!).toString('utf8');
  if (!fits(floorCandidate)) return floorCandidate;
  let lo = floorIdx;
  let hi = boundaries.length - 1;
  let best = floorCandidate;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const cand = buf.subarray(0, boundaries[mid]!).toString('utf8');
    if (fits(cand)) {
      best = cand;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return best;
}

export type LoadSkillReceiptResult = {
  readonly content: string;
  readonly evidence: CallEvidence;
  readonly continuation?: CallContinuation;
};

/** Build a KV-cache-safe `load_skill({ id })` tool receipt:
 *  - `serializedInnerJsonBytes <= skillInlineLimit` (`min(max(32 KiB, effectiveLimit), max(1 KiB, floor(384 KiB / batchSize)))`)
 *    -> inline JSON receipt + `storeEvidence(receiptObj, artifactsDir)`
 *  - `> skillInlineLimit` -> raw UTF-8 `body` via `addressDisplay` + `p1.` `continuation`
 *    + strictly `serializedInnerJsonBytes <= effectiveLimit` JSON preview (shrinking `resources`,
 *    `compatibility`, `description`, and `name` as needed to preserve `min(512, floor(effectiveLimit / 4))` preview budget). */
export function buildLoadSkillReceipt(params: {
  readonly id: string;
  readonly allowedIds: ReadonlySet<string>;
  readonly serverSkills: ReadonlyMap<string, NormalizedSkill>;
  readonly artifactsDir: string;
  readonly sessionId: string;
  readonly callRef: string;
  readonly effectiveLimit?: number;
  readonly batchSize?: number;
}): LoadSkillReceiptResult {
  const { id, allowedIds, serverSkills, artifactsDir, sessionId, callRef } = params;
  const entry = serverSkills.get(id);
  if (!allowedIds.has(id) || entry === undefined) {
    throw new ServiceError('skill-not-found', 404, { id });
  }

  const effectiveLimit = params.effectiveLimit ?? DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES;
  const batchSize = params.batchSize !== undefined && Number.isSafeInteger(params.batchSize) && params.batchSize > 1
    ? params.batchSize
    : 1;
  const skillInlineLimit = Math.min(
    Math.max(SKILL_INLINE_RECEIPT_BYTES, effectiveLimit),
    Math.max(MIN_BATCH_PER_CALL_OUTPUT_BYTES, Math.floor(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES / batchSize)),
  );
  const minPreviewBudget = Math.min(512, Math.floor(effectiveLimit / 4));

  const body = entry.body;
  const allResourcePaths = entry.resources?.map(r => r.path) ?? [];

  const fullReceipt: Record<string, unknown> = {
    id,
    name: entry.name,
    description: entry.description,
    ...(entry.compatibility === undefined ? {} : { compatibility: entry.compatibility }),
    ...(allResourcePaths.length > 0 ? { resources: allResourcePaths } : {}),
    content: body,
  };
  const fullJson = JSON.stringify(fullReceipt);
  if (serializedInnerJsonBytes(fullJson) <= skillInlineLimit) {
    const evidence = storeEvidence(fullReceipt, artifactsDir);
    return { content: fullJson, evidence };
  }

  // Overflow (> skillInlineLimit): persist raw un-re-encoded UTF-8 `body` via `addressDisplay` and return <= effectiveLimit preview.
  const addressed = addressDisplay(artifactsDir, { value: null }, body);
  const bodyBuf = Buffer.from(body, 'utf8');
  const totalBytes = bodyBuf.length;
  const p1 = producerRef(sessionId, callRef, addressed.kind);
  const continuation: CallContinuation = {
    p1,
    kind: addressed.kind,
    digest: addressed.digest,
    bytes: totalBytes,
  };

  let nameText = entry.name;
  let descText = entry.description;
  let compatText = entry.compatibility;

  const buildPreview = (
    resList: readonly string[],
    resTruncated: boolean,
    previewEnd: number,
    offsetHintOverride?: number,
  ): { readonly obj: Record<string, unknown>; readonly encoded: string; readonly serializedBytes: number } => {
    const nextOff = offsetHintOverride ?? previewEnd;
    const previewText = bodyBuf.subarray(0, previewEnd).toString('utf8');
    const hint = `Call read_artifact({"artifactRef":"${p1}","offset":${nextOff},"limit":${effectiveLimit}}) to read the rest.`;
    const obj: Record<string, unknown> = {
      id,
      name: nameText,
      description: descText,
      ...(compatText === undefined ? {} : { compatibility: compatText }),
      ...(resList.length > 0 ? { resources: resList } : {}),
      ...(resTruncated ? { resourcesTruncated: true } : {}),
      truncated: true,
      artifactRef: p1,
      totalBytes,
      nextOffset: nextOff,
      preview: previewText,
      hint,
    };
    const encoded = JSON.stringify(obj);
    return { obj, encoded, serializedBytes: serializedInnerJsonBytes(encoded) };
  };

  let finalResources: readonly string[] = allResourcePaths;
  let resourcesTruncated = false;

  const baseCheck = buildPreview(allResourcePaths, false, 0, totalBytes);
  if (effectiveLimit - baseCheck.serializedBytes < minPreviewBudget && allResourcePaths.length > 0) {
    resourcesTruncated = true;
    let lo = 0;
    let hi = allResourcePaths.length;
    let bestCount = 0;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const cand = buildPreview(allResourcePaths.slice(0, mid), true, 0, totalBytes);
      if (effectiveLimit - cand.serializedBytes >= minPreviewBudget) {
        bestCount = mid;
        lo = mid + 1;
      } else {
        hi = mid - 1;
      }
    }
    finalResources = allResourcePaths.slice(0, bestCount);
  }

  // Safeguard on UTF-8 code-point boundaries if large `compatibility`, `description`, or `name`
  // leave less than `minPreviewBudget` or exceed `effectiveLimit`.
  const targetBaseMax = effectiveLimit - minPreviewBudget;
  const emptyBaseBytes = (): number => buildPreview(finalResources, resourcesTruncated, 0, totalBytes).serializedBytes;
  if (emptyBaseBytes() > targetBaseMax) {
    if (compatText !== undefined) {
      compatText = shrinkUtf8Text(compatText, 256, cand => {
        const prev = compatText;
        compatText = cand;
        const ok = emptyBaseBytes() <= targetBaseMax;
        compatText = prev;
        return ok;
      });
    }
    if (emptyBaseBytes() > targetBaseMax) {
      descText = shrinkUtf8Text(descText, 256, cand => {
        const prev = descText;
        descText = cand;
        const ok = emptyBaseBytes() <= targetBaseMax;
        descText = prev;
        return ok;
      });
    }
    if (emptyBaseBytes() > targetBaseMax && compatText !== undefined) {
      const shrunk = shrinkUtf8Text(compatText, 0, cand => {
        const prev = compatText;
        compatText = cand.length === 0 ? undefined : cand;
        const ok = emptyBaseBytes() <= targetBaseMax;
        compatText = prev;
        return ok;
      });
      compatText = shrunk.length === 0 ? undefined : shrunk;
    }
    if (emptyBaseBytes() > targetBaseMax) {
      descText = shrinkUtf8Text(descText, 0, cand => {
        const prev = descText;
        descText = cand;
        const ok = emptyBaseBytes() <= targetBaseMax;
        descText = prev;
        return ok;
      });
    }
    if (emptyBaseBytes() > targetBaseMax) {
      nameText = shrinkUtf8Text(nameText, 0, cand => {
        const prev = nameText;
        nameText = cand;
        const ok = emptyBaseBytes() <= targetBaseMax;
        nameText = prev;
        return ok;
      });
    }
  }

  // Binary search preview end strictly along UTF-8 code-point boundaries within `[0..min(totalBytes, effectiveLimit)]`.
  let best = buildPreview(finalResources, resourcesTruncated, 0);
  let lo = 0;
  let hi = alignUtf8Down(bodyBuf, Math.min(totalBytes, effectiveLimit));
  while (lo < hi) {
    const midRaw = Math.floor((lo + hi + 1) / 2);
    let mid = alignUtf8Down(bodyBuf, midRaw);
    if (mid <= lo) mid = nextUtf8CodepointEnd(bodyBuf, lo);
    const cand = buildPreview(finalResources, resourcesTruncated, mid);
    if (cand.serializedBytes <= effectiveLimit) {
      best = cand;
      lo = mid;
    } else {
      hi = alignUtf8Down(bodyBuf, mid - 1);
    }
  }

  return {
    content: best.encoded,
    evidence: { value: best.obj },
    continuation,
  };
}
