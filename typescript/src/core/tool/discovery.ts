/** Deferred-tool directory: presentation, bounded search, and candidate admission.

    The host's `deferredTools` list only changes which ordinary schemas an
    answer shows. Search reads one already-published registry snapshot and
    the current `read` decisions; it does not call a target, refresh a
    catalog, or sample a model. A successful receipt replaces that turn's
    ordered candidates in the same commit. The next ordinary answer admits
    whole schemas that still match and still fit, and says what it left out. */
import { createHash } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage, ModelTool } from '../../llm/types.js';
import { canonicalJson, clone, isJsonObject } from '../../util/json.js';
import { ArgumentError } from './arguments.js';

/** Successful search receipts stay at or under this many UTF-8 bytes. */
export const SEARCH_RECEIPT_BYTES = 2048;

/** One search returns at most this many directory entries. */
export const SEARCH_MATCH_LIMIT = 5;

const QUERY_BYTES = 256;

/** The system directory tool. Execution is the tool batch, not `execute`. */
export const SEARCH_TOOL: ToolDefinition = {
  name: 'search_tools',
  description: 'Search the deferred tool directory. Accepts only {query: string}. Returns {status, matches}; each match is {name, description}.',
  parameters: {
    type: 'object',
    properties: { query: { type: 'string' } },
    required: ['query'],
  },
  system: 'search',
  parse: parseQuery,
  execute: (): unknown => {
    throw new ServiceError('internal-error', 500);
  },
  sources: [],
  replay: 'unsafe',
};

/** The model-visible schema of the system directory tool. */
export function searchSchema(): ModelTool {
  return { name: SEARCH_TOOL.name, description: SEARCH_TOOL.description, parameters: SEARCH_TOOL.parameters };
}

/** Whether this frozen tool list carries the system directory schema, not a historical namesake. */
export function declaresSystemSearch(tools: readonly ModelTool[] | undefined): boolean {
  const schema = searchSchema();
  const declared = tools?.find(tool => tool.name === schema.name);
  return declared !== undefined && isDeepStrictEqual(declared, schema);
}

/** Provider-visible status of one admission. Historical receipts are not this text. */
export const DISCOVERY_NOTE_PREFIX = 'Deferred tools:';

/** One ordered hit committed with a successful directory receipt. */
export type DiscoveryCandidate = { readonly name: string; readonly fingerprint: string };

/** The candidate replacement saved on that receipt's call. */
export type DiscoveryCommit = { readonly requestRef: string; readonly candidates: readonly DiscoveryCandidate[] };

/** Identity of one ordinary definition: name, description, parameters, sources, replay and the declared background policy.

    A later refresh that changes any of these is a different tool. The hash is
    not a provider field and is not a schema. A tool without a background
    declaration keeps its historical fingerprint. A declaration is an
    eligibility statement even with every field omitted, so it hashes apart
    from no declaration; an explicitly undefined field is the same statement
    as an omitted one. A declared `kind: 'service'` is part of that policy. */
export function definitionFingerprint(tool: ToolDefinition): string {
  const background = declaredToolBackground(tool.background);
  return createHash('sha256').update(canonicalJson({
    name: tool.name,
    description: tool.description,
    parameters: tool.parameters,
    sources: [...tool.sources],
    replay: tool.replay,
    ...(background === undefined ? {} : { background }),
  }), 'utf8').digest('hex');
}

/** The declared background policy of one tool as identity data: the fixed field order, only the declared fields.

    Shared with the implementation descriptor, so one declaration is spelled
    the same way in a tool's fingerprint and in a channel's `backgroundTools`.
    No declaration yields nothing; a declaration with every field omitted is
    still an eligibility statement and yields `{}`; an explicitly undefined
    field is the same statement as an omitted one. */
export function declaredToolBackground(background: ToolDefinition['background']): Record<string, unknown> | undefined {
  if (background === undefined) return undefined;
  const declared: Record<string, unknown> = {};
  if (background.foregroundTimeoutMs !== undefined) declared.foregroundTimeoutMs = background.foregroundTimeoutMs;
  if (background.maxLifetimeMs !== undefined) declared.maxLifetimeMs = background.maxLifetimeMs;
  if (background.allowDetach !== undefined) declared.allowDetach = background.allowDetach;
  if (background.kind !== undefined) declared.kind = background.kind;
  return declared;
}

/** The ordered hits of one successful receipt, fingerprinted from the snapshot just read. */
export function searchDiscovery(requestRef: string, content: string, registry: ReadonlyMap<string, ToolDefinition>): DiscoveryCommit {
  if (requestRef === '') throw new ServiceError('internal-error', 500);
  let parsed: unknown;
  try {
    parsed = JSON.parse(content);
  } catch {
    throw new ServiceError('internal-error', 500);
  }
  if (!isJsonObject(parsed) || !Array.isArray(parsed.matches)) throw new ServiceError('internal-error', 500);
  const candidates: DiscoveryCandidate[] = [];
  for (const match of parsed.matches) {
    if (!isJsonObject(match) || typeof match.name !== 'string') throw new ServiceError('internal-error', 500);
    const tool = registry.get(match.name);
    if (tool === undefined || tool.system !== undefined) throw new ServiceError('internal-error', 500);
    candidates.push({ name: tool.name, fingerprint: definitionFingerprint(tool) });
  }
  return { requestRef, candidates };
}

/** The latest committed directory replacement for one turn, or none.

    A success counts only after its receipt is paired, and only when the
    request that issued it still proves the system directory schema. An empty
    hit list is a replacement. A missing or unproved commit leaves the caller
    with no search. */
export function committedDiscovery(
  records: ReadonlyMap<string, unknown>,
  history: readonly { index?: number; role: string; callRef?: string; isError?: boolean }[],
  owner: { readonly turnId: string; readonly requestId: string },
): { readonly searched: boolean; readonly candidates: readonly DiscoveryCandidate[] } {
  let bestIndex = -1;
  let bestCall: string | undefined;
  let best: readonly DiscoveryCandidate[] | undefined;
  for (const [id, value] of records) {
    if (!id.startsWith('call:') || !isJsonObject(value) || value.callRef !== id.slice('call:'.length)) continue;
    if (value.name !== SEARCH_TOOL.name || value.status !== 'succeeded' || value.turnId !== owner.turnId || value.requestId !== owner.requestId) continue;
    const discovery = discoveryCommit(value.discovery);
    if (discovery === undefined) continue;
    const request = records.get(`request:${discovery.requestRef}`);
    if (!isJsonObject(request) || !declaresSystemSearch(modelToolsOf(request.tools))) continue;
    const requestOwner = request.owner;
    if (!isJsonObject(requestOwner) || requestOwner.turnId !== owner.turnId || requestOwner.submissionId !== owner.requestId) continue;
    const receipt = history.find(message => message.role === 'tool' && message.callRef === value.callRef && message.isError !== true && message.index !== undefined);
    if (receipt?.index === undefined || receipt.index <= bestIndex) continue;
    bestIndex = receipt.index;
    bestCall = id;
    best = discovery.candidates;
  }
  if (best === undefined || bestCall === undefined) return { searched: false, candidates: [] };
  // A later answer in this turn already chose what fit. Budget omissions stay
  // out until another successful search replaces this commit.
  const hits = best;
  let narrowed: readonly DiscoveryCandidate[] | undefined;
  let after = false;
  for (const [id, value] of records) {
    if (!after) {
      if (id === bestCall) after = true;
      continue;
    }
    const admitted = admissionOf(value, owner);
    if (admitted !== undefined) narrowed = admitted.filter(item => hits.some(hit => hit.name === item.name && hit.fingerprint === item.fingerprint));
  }
  return { searched: true, candidates: narrowed ?? best };
}

/** Remember the definitions a freeze admitted so a later refresh cannot retarget that request.

    Recovery has no pin and uses the published registry only when the fingerprint still matches. */
const admissionPins = new Map<string, ReadonlyMap<string, ToolDefinition>>();

export function pinAdmission(requestRef: string, admitted: readonly DiscoveryCandidate[] | undefined, registry: ReadonlyMap<string, ToolDefinition>): void {
  const pinned = new Map<string, ToolDefinition>();
  for (const item of admitted ?? []) {
    const tool = registry.get(item.name);
    if (tool !== undefined && tool.system === undefined && definitionFingerprint(tool) === item.fingerprint) pinned.set(item.name, tool);
  }
  if (pinned.size === 0) admissionPins.delete(requestRef);
  else admissionPins.set(requestRef, pinned);
}

/** The definition frozen for this answer, or the one its replacement inherited. */
export function pinnedTool(requestRef: string | undefined, replaces: string | undefined, name: string, fingerprint: string): ToolDefinition | undefined {
  for (const ref of [requestRef, replaces]) {
    if (ref === undefined) continue;
    const tool = admissionPins.get(ref)?.get(name);
    if (tool !== undefined && definitionFingerprint(tool) === fingerprint) return tool;
  }
  return undefined;
}

/** Whether this turn's own frozen answer declared the system directory, not a historical namesake. */
export function turnDeclaresSystemSearch(records: ReadonlyMap<string, unknown>, turnId: unknown, requestId: unknown): boolean {
  if (typeof turnId !== 'string' || typeof requestId !== 'string') return false;
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isJsonObject(value)) continue;
    const owner = value.owner;
    if (!isJsonObject(owner) || owner.turnId !== turnId || owner.submissionId !== requestId) continue;
    if (declaresSystemSearch(modelToolsOf(value.tools))) return true;
  }
  return false;
}

/** Admit whole schemas in hit order. A schema that does not fit is skipped, not cut.

    `estimate` is the provider projection of the fixed request plus these
    tools and this note. The comparison is the same `P < B` the send uses.
    The note names who was admitted, who the budget skipped, and whose
    definition changed. No search writes no note. */
export function admitDeferred(input: {
  readonly fixed: readonly ModelTool[];
  readonly discoverable: readonly string[];
  readonly searched: boolean;
  readonly candidates: readonly DiscoveryCandidate[];
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  readonly read: (tool: ToolDefinition) => boolean | null;
  readonly estimate: (tools: readonly ModelTool[], note: string | undefined) => number;
  readonly budget: number;
}): { readonly tools: readonly ModelTool[]; readonly admitted: readonly DiscoveryCandidate[]; readonly note?: string } {
  if (!input.searched) return { tools: input.fixed, admitted: [] };
  const ceiling = new Set(input.discoverable);
  const drifted: string[] = [];
  const unreadable: string[] = [];
  const eligible: { readonly candidate: DiscoveryCandidate; readonly schema: ModelTool }[] = [];
  const seen = new Set<string>();
  for (const candidate of input.candidates) {
    if (seen.has(candidate.name)) continue;
    seen.add(candidate.name);
    const tool = input.registry.get(candidate.name);
    if (!ceiling.has(candidate.name) || tool === undefined || tool.system !== undefined || definitionFingerprint(tool) !== candidate.fingerprint) {
      drifted.push(candidate.name);
      continue;
    }
    const decision = input.read(tool);
    if (decision === null) throw new ServiceError('authorization-unavailable', 503);
    if (decision !== true) {
      unreadable.push(candidate.name);
      continue;
    }
    eligible.push({
      candidate,
      schema: { name: tool.name, description: tool.description, parameters: clone(tool.parameters) },
    });
  }
  const chosen: typeof eligible = [];
  for (const item of eligible) {
    const trial = [...chosen, item];
    const kept = new Set(trial);
    const omitted = eligible.filter(entry => !kept.has(entry)).map(entry => entry.candidate.name);
    const note = discoveryNote(trial.map(entry => entry.candidate.name), omitted, drifted, unreadable);
    if (input.estimate([...input.fixed, ...trial.map(entry => entry.schema)], note) < input.budget) chosen.push(item);
  }
  const omitted = eligible.filter(item => !chosen.includes(item)).map(item => item.candidate.name);
  return {
    tools: [...input.fixed, ...chosen.map(item => item.schema)],
    admitted: chosen.map(item => item.candidate),
    note: discoveryNote(chosen.map(item => item.candidate.name), omitted, drifted, unreadable),
  };
}

/** Put the admission result on one not-yet-persisted answer. The fixed schemas stay. */
export function applyDeferredAdmission(record: {
  tools?: readonly ModelTool[];
  messages: ModelMessage[];
  discoverableTools?: readonly string[];
  admittedTools?: readonly DiscoveryCandidate[];
  owner: { turnId?: string; submissionId?: string };
}, options: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly history: readonly { index?: number; role: string; callRef?: string; isError?: boolean }[];
  readonly registry: ReadonlyMap<string, ToolDefinition>;
  readonly read: (tool: ToolDefinition) => boolean | null;
  readonly estimate: (tools: readonly ModelTool[], note: string | undefined) => number;
  readonly budget: number;
}): void {
  const fixed = record.tools;
  if (fixed === undefined || record.owner.turnId === undefined || record.owner.submissionId === undefined) return;
  const found = committedDiscovery(options.records, options.history, { turnId: record.owner.turnId, requestId: record.owner.submissionId });
  const admitted = admitDeferred({
    fixed, discoverable: record.discoverableTools ?? [], searched: found.searched, candidates: found.candidates,
    registry: options.registry, read: options.read, estimate: options.estimate, budget: options.budget,
  });
  record.tools = admitted.tools;
  if (admitted.note !== undefined) record.messages = [...record.messages, { role: 'system', content: admitted.note }];
  if (admitted.admitted.length > 0) record.admittedTools = admitted.admitted.map(item => ({ name: item.name, fingerprint: item.fingerprint }));
}

/** The status sentence already frozen on a request, if it has one. */
export function discoveryStatusText(messages: readonly { role: string; content: string }[]): string | undefined {
  return [...messages].reverse().find(message => message.role === 'system' && message.content.startsWith(DISCOVERY_NOTE_PREFIX))?.content;
}

/** A running directory call whose evidence is already the receipt body.

    Recovery pairs that text and does not search again. Nothing here invents
    hits from the live catalog; a commit that never wrote `discovery` stays
    without candidates. */
export function savedDirectoryReceipt(record: unknown): { record: Record<string, unknown>; content: string } | undefined {
  if (!isJsonObject(record) || record.name !== SEARCH_TOOL.name || record.status !== 'running') return undefined;
  const evidence = record.evidence;
  if (!isJsonObject(evidence) || !isJsonObject(evidence.value)) return undefined;
  const body = evidence.value;
  if ((body.status !== 'matches' && body.status !== 'no_match') || !Array.isArray(body.matches)) return undefined;
  for (const match of body.matches) {
    if (!isJsonObject(match) || typeof match.name !== 'string' || typeof match.description !== 'string') return undefined;
  }
  const { error: _error, ...kept } = record;
  return { record: { ...kept, status: 'succeeded' }, content: JSON.stringify(body) };
}

/** Hide deferred ordinary schemas and add the directory tool when any remain.

    System schemas stay. An empty intersection leaves the original list,
    including a tool-less `undefined`, untouched. */
export function presentDeferred(specs: readonly ModelTool[] | undefined, deferred: readonly string[] | undefined): { specs: readonly ModelTool[] | undefined; discoverable: readonly string[] } {
  if (specs === undefined || deferred === undefined || deferred.length === 0) return { specs, discoverable: [] };
  const hidden = new Set(deferred);
  const discoverable: string[] = [];
  const visible: ModelTool[] = [];
  for (const spec of specs) {
    if (hidden.has(spec.name)) discoverable.push(spec.name);
    else visible.push(spec);
  }
  if (discoverable.length === 0) return { specs, discoverable: [] };
  visible.push(searchSchema());
  return { specs: visible, discoverable };
}

/** One catalog entry the snapshot still contains and the caller may read. */
export type DirectoryEntry = {
  readonly name: string;
  readonly description: string;
  readonly sources: readonly string[];
};

/** The directory identity of one registered tool, plus the sources its definition declared. */
export function directorySources(tool: ToolDefinition): readonly string[] {
  const sources = [`tool-definition:${tool.name}`];
  for (const source of tool.sources) {
    if (!sources.includes(source)) sources.push(source);
  }
  return sources;
}

/** Rank readable entries. Exact registered names win; equal tiers use the name's UTF-8 bytes. */
export function rankDirectory(query: string, entries: readonly DirectoryEntry[]): DirectoryEntry[] {
  const tokens = query.split(/[^A-Za-z0-9_-]+/).filter(token => token.length > 0 && token !== query);
  const ranked = entries.flatMap(entry => {
    const exact = entry.name === query;
    const phrase = entry.name.includes(query) || entry.description.includes(query);
    const tokenHits = tokens.reduce((count, token) => count + (entry.name.includes(token) || entry.description.includes(token) ? 1 : 0), 0);
    const tier = exact ? 0 : phrase ? 1 : tokenHits > 0 ? 2 : undefined;
    return tier === undefined ? [] : [{ entry, tier, tokenHits }];
  });
  ranked.sort((left, right) => {
    if (left.tier !== right.tier) return left.tier - right.tier;
    if (left.tier === 2 && left.tokenHits !== right.tokenHits) return right.tokenHits - left.tokenHits;
    return Buffer.compare(Buffer.from(left.entry.name), Buffer.from(right.entry.name));
  });
  return ranked.map(item => item.entry);
}

/** The complete receipt JSON, shortened only in descriptions until it fits. */
export function directoryReceipt(entries: readonly DirectoryEntry[]): { content: string; delivered: readonly DirectoryEntry[] } {
  if (entries.length === 0) {
    return { content: JSON.stringify({ status: 'no_match', matches: [] }), delivered: [] };
  }
  const delivered = entries.slice(0, SEARCH_MATCH_LIMIT).map(entry => ({ ...entry }));
  const matches = delivered.map(entry => ({ name: entry.name, description: entry.description }));
  const encode = (): string => JSON.stringify({ status: 'matches', matches });
  for (let index = matches.length - 1; index >= 0 && Buffer.byteLength(encode(), 'utf8') > SEARCH_RECEIPT_BYTES; index -= 1) {
    const item = matches[index];
    let low = 0;
    let high = item.description.length;
    while (low < high) {
      const mid = Math.ceil((low + high) / 2);
      const previous = item.description;
      item.description = clip(previous, mid);
      const fits = Buffer.byteLength(encode(), 'utf8') <= SEARCH_RECEIPT_BYTES;
      item.description = previous;
      if (fits) low = mid;
      else high = mid - 1;
    }
    item.description = clip(item.description, low);
    delivered[index] = { ...delivered[index], description: item.description };
  }
  const content = encode();
  if (Buffer.byteLength(content, 'utf8') > SEARCH_RECEIPT_BYTES) throw new ServiceError('internal-error', 500);
  return { content, delivered };
}

/** `{query}` only, trimmed, 1–256 UTF-8 bytes. Anything else is `invalid-arguments`. */
function parseQuery(value: unknown): { query: string } {
  if (!isJsonObject(value) || Object.keys(value).length !== 1 || !Object.hasOwn(value, 'query') || typeof value.query !== 'string') {
    throw new ArgumentError('arguments: expected string', '$.query', 'string');
  }
  const query = value.query.trim();
  const bytes = Buffer.byteLength(query, 'utf8');
  if (bytes < 1 || bytes > QUERY_BYTES) throw new ArgumentError('arguments: expected string', '$.query', 'string');
  return { query };
}

/** Names the model can see: admitted, skipped for space, and definitions that must be searched again. */
function discoveryNote(admitted: readonly string[], budgetOmitted: readonly string[], drifted: readonly string[], unreadable: readonly string[]): string {
  const parts = [`admitted ${admitted.length === 0 ? 'none' : admitted.join(', ')}`];
  if (budgetOmitted.length > 0) parts.push(`budget omitted ${budgetOmitted.join(', ')}`);
  if (drifted.length > 0) parts.push(`definition changed, search again for ${drifted.join(', ')}`);
  if (unreadable.length > 0) parts.push(`not readable, search again for ${unreadable.join(', ')}`);
  return `${DISCOVERY_NOTE_PREFIX} ${parts.join('; ')}.`;
}

/** The admitted set a later answer in this turn already froze, or nothing if this request did not admit. */
function admissionOf(value: unknown, owner: { readonly turnId: string; readonly requestId: string }): readonly DiscoveryCandidate[] | undefined {
  if (!isJsonObject(value) || value.purpose !== 'answer') return undefined;
  const requestOwner = value.owner;
  if (!isJsonObject(requestOwner) || requestOwner.turnId !== owner.turnId || requestOwner.submissionId !== owner.requestId) return undefined;
  const messages = value.messages;
  if (!Array.isArray(messages) || !messages.some(message => isJsonObject(message) && message.role === 'system' && typeof message.content === 'string' && message.content.startsWith(DISCOVERY_NOTE_PREFIX))) return undefined;
  if (!Array.isArray(value.admittedTools)) return [];
  const admitted: DiscoveryCandidate[] = [];
  for (const item of value.admittedTools) {
    if (!isJsonObject(item) || typeof item.name !== 'string' || item.name === '' || typeof item.fingerprint !== 'string' || !/^[0-9a-f]{64}$/.test(item.fingerprint)) return [];
    admitted.push({ name: item.name, fingerprint: item.fingerprint });
  }
  return admitted;
}

/** A commit written by the directory tool, or nothing when the field is absent or not that shape. */
function discoveryCommit(value: unknown): DiscoveryCommit | undefined {
  if (!isJsonObject(value) || typeof value.requestRef !== 'string' || value.requestRef === '' || !Array.isArray(value.candidates)) return undefined;
  const candidates: DiscoveryCandidate[] = [];
  for (const item of value.candidates) {
    if (!isJsonObject(item) || typeof item.name !== 'string' || item.name === '' || typeof item.fingerprint !== 'string' || !/^[0-9a-f]{64}$/.test(item.fingerprint)) return undefined;
    candidates.push({ name: item.name, fingerprint: item.fingerprint });
  }
  return { requestRef: value.requestRef, candidates };
}

/** Tool schemas as the system-search check reads them. A non-list is not a declaration. */
function modelToolsOf(value: unknown): readonly ModelTool[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) return undefined;
  return value.filter(isJsonObject).map(tool => ({
    name: typeof tool.name === 'string' ? tool.name : '',
    description: typeof tool.description === 'string' ? tool.description : '',
    parameters: tool.parameters,
  }));
}

/** A UTF-16 prefix that does not end on a leading surrogate. */
function clip(text: string, end: number): string {
  if (end >= text.length) return text;
  if (end <= 0) return '';
  const code = text.charCodeAt(end - 1);
  if (code >= 0xd800 && code <= 0xdbff) return text.slice(0, end - 1);
  return text.slice(0, end);
}
