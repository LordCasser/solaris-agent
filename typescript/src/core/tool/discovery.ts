/** Deferred domain tool discovery and pure tool definition fingerprinting (zero business IAM). */
import { createHash } from 'node:crypto';
import {
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  type ToolBackground,
  type ToolDefinition,
} from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { canonicalJson, isJsonObject } from '../../util/json.js';

export type DiscoveryCandidate = {
  readonly name: string;
  readonly fingerprint: string;
};

export type DiscoveryMatch = {
  readonly name: string;
  readonly description: string;
  readonly fingerprint: string;
};

/** Pure JSON representation of a tool's declared background policy. */
export function declaredToolBackground(background: ToolBackground | undefined): Record<string, unknown> | undefined {
  if (background === undefined) return undefined;
  const declared: Record<string, unknown> = {};
  if (background.foregroundTimeoutMs !== undefined) declared.foregroundTimeoutMs = background.foregroundTimeoutMs;
  if (background.maxLifetimeMs !== undefined) declared.maxLifetimeMs = background.maxLifetimeMs;
  if (background.allowDetach !== undefined) declared.allowDetach = background.allowDetach;
  if (background.kind !== undefined) declared.kind = background.kind;
  return declared;
}

/** Deterministic SHA-256 fingerprint of a tool's pure schema & metadata (ignores `execute` closures). */
export function toolFingerprint(tool: ToolDefinition): string {
  const background = declaredToolBackground(tool.background);
  const descriptor = {
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
    replay: tool.replay,
    kind: tool.kind ?? DEFAULT_TOOL_KIND,
    group: tool.group ?? DEFAULT_TOOL_GROUP,
    ...(tool.delivery === undefined ? {} : { delivery: tool.delivery }),
    ...(tool.usagePrompt === undefined ? {} : { usagePrompt: tool.usagePrompt }),
    ...(background === undefined ? {} : { background }),
  };
  return createHash('sha256').update(canonicalJson(descriptor), 'utf8').digest('hex');
}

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
