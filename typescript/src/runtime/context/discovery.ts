/** Deferred domain tool discovery (`search_tools`) and skill catalog search/loading (`search_skills`, `load_skill`). */
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { SkillCatalogEntry } from '../../surface/skills.js';
import { toolFingerprint } from '../../surface/snapshot.js';
import { isJsonObject } from '../../util/json.js';
import { MODEL_OUTPUT_BYTES } from '../tools/projection.js';

export type { SkillCatalogEntry };

export type DiscoveryCandidate = {
  readonly name: string;
  readonly fingerprint: string;
};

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

export function parseSearchSkillsArguments(value: unknown): { query: string } {
  if (!isJsonObject(value) || typeof value.query !== 'string' || value.query.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  return { query: value.query.trim() };
}

export function parseLoadSkillArguments(value: unknown): { id: string } {
  if (!isJsonObject(value) || typeof value.id !== 'string' || value.id.length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.id.includes('..') || value.id.startsWith('/') || value.id.includes('\\')) {
    throw new ServiceError('invalid-arguments');
  }
  return { id: value.id };
}

export function searchSkillCatalog(query: string, entries: readonly SkillCatalogEntry[], limit = 16): SkillCatalogEntry[] {
  const lowered = query.toLowerCase();
  const tokens = lowered.split(/[^a-z0-9_/\u4e00-\u9fff]+/i).filter(t => t.length > 0);
  const scored: { entry: SkillCatalogEntry; score: number; order: number }[] = [];
  for (const [order, entry] of entries.entries()) {
    const haystack = `${entry.id} ${entry.description} ${entry.whenToUse}`.toLowerCase();
    let score = 0;
    if (haystack.includes(lowered)) score += 100;
    for (const token of tokens) {
      if (entry.id.toLowerCase().includes(token)) score += 20;
      else if (haystack.includes(token)) score += 10;
    }
    if (score > 0 || lowered === '*') scored.push({ entry, score, order });
  }
  scored.sort((a, b) => b.score - a.score || a.order - b.order);
  return scored.slice(0, limit).map(item => item.entry);
}

/** Load one skill's frozen snapshot text if disclosed/allowed and within the receipt byte cap. */
export function loadSkillBody(
  id: string,
  allowedIds: ReadonlySet<string>,
  snapshot: Readonly<Record<string, string>>,
): string {
  if (!allowedIds.has(id) || !(id in snapshot)) {
    throw new ServiceError('skill-not-found', 404, { id });
  }
  const body = snapshot[id]!;
  if (Buffer.byteLength(body, 'utf8') > MODEL_OUTPUT_BYTES) {
    throw new ServiceError('skill-too-large', 413, { id });
  }
  return body;
}
