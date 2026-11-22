/** System skill search and exact load. Identity is the frozen schema, not the name.

    Both tools read the session snapshot. They do not scan the deployment
    directory, follow links, or return a body for an id this request did not
    freeze as loadable. */
import { isDeepStrictEqual } from 'node:util';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelTool } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';
import { ArgumentError } from './arguments.js';
import { MODEL_OUTPUT_BYTES } from './projection.js';
import type { SkillDisclosure, SkillMeta } from '../model/skillCatalog.js';

const QUERY_BYTES = 256;
const SEARCH_LIMIT = 5;

/** Fixed hint for a catalog that does not fit in one listing. */
export const SEARCH_HINT = '可搜索本会话的参考手册，按返回的完整 ID 加载';

const SEARCH_PARAMETERS = { type: 'object', properties: { query: { type: 'string' } }, required: ['query'], additionalProperties: false };
const LOAD_PARAMETERS = { type: 'object', properties: { id: { type: 'string' } }, required: ['id'], additionalProperties: false };

/** The system search tool. The batch runs it; `execute` is never the host. */
export const SEARCH_SKILLS_TOOL: ToolDefinition = {
  name: 'search_skills',
  description: 'Search the session skill catalog. Accepts only {query: string}. Returns {items: [{id, description, whenToUse}]}.',
  parameters: SEARCH_PARAMETERS,
  system: 'skill-search',
  parse: parseQuery,
  execute: (): unknown => { throw new ServiceError('internal-error', 500); },
  sources: [],
  replay: 'unsafe',
};

/** The system load tool. A successful receipt is the whole snapshot body. */
export const LOAD_SKILL_TOOL: ToolDefinition = {
  name: 'load_skill',
  description: 'Load one skill by its exact id. Accepts only {id: string}. Returns {id, body}.',
  parameters: LOAD_PARAMETERS,
  system: 'skill-load',
  parse: parseLoad,
  execute: (): unknown => { throw new ServiceError('internal-error', 500); },
  sources: [],
  replay: 'unsafe',
};

export const SEARCH_SKILLS_SCHEMA: ModelTool = { name: SEARCH_SKILLS_TOOL.name, description: SEARCH_SKILLS_TOOL.description, parameters: SEARCH_SKILLS_TOOL.parameters };
export const LOAD_SKILL_SCHEMA: ModelTool = { name: LOAD_SKILL_TOOL.name, description: LOAD_SKILL_TOOL.description, parameters: LOAD_SKILL_TOOL.parameters };

export function declaresSkillSearch(tools: readonly ModelTool[] | undefined): boolean {
  return declares(tools, SEARCH_SKILLS_SCHEMA);
}

export function declaresSkillLoad(tools: readonly ModelTool[] | undefined): boolean {
  return declares(tools, LOAD_SKILL_SCHEMA);
}

function declares(tools: readonly ModelTool[] | undefined, schema: ModelTool): boolean {
  const declared = tools?.find(tool => tool.name === schema.name);
  return declared !== undefined && isDeepStrictEqual(declared, schema);
}

/** Whether this input's frozen answer declared the system skill tool, not a historical namesake.

    The trusted facts are `skillDisclosure` and the exact schema. A matching name,
    a similar schema, or model arguments are not an identity. */
export function turnDeclaresSystemSkill(records: ReadonlyMap<string, unknown>, turnId: unknown, requestId: unknown, name: unknown): boolean {
  const kind = name === SEARCH_SKILLS_TOOL.name ? 'search' : name === LOAD_SKILL_TOOL.name ? 'load' : undefined;
  if (kind === undefined || typeof turnId !== 'string' || typeof requestId !== 'string') return false;
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isJsonObject(value)) continue;
    const owner = value.owner;
    if (!isJsonObject(owner) || owner.turnId !== turnId || owner.submissionId !== requestId) continue;
    const disclosure = value.skillDisclosure;
    if (!isJsonObject(disclosure)) continue;
    const tools = declaredTools(value.tools);
    if (kind === 'search') {
      if (disclosure.mode === 'search' && declaresSkillSearch(tools)) return true;
      continue;
    }
    const loadable = Array.isArray(disclosure.loadable) ? disclosure.loadable : [];
    if (declaresSkillLoad(tools) && (disclosure.mode === 'list' || loadable.length > 0)) return true;
  }
  return false;
}

/** A running system skill call whose evidence is already the receipt body.

    Recovery pairs that text once and does not search or load again. The
    evidence has to be the exact receipt: search `{items}` or load `{id,body}`.
    Anything else, including a business tool of the same name, stays unpaired. */
export function savedSkillReceipt(record: unknown): { record: Record<string, unknown>; content: string } | undefined {
  if (!isJsonObject(record) || record.status !== 'running') return undefined;
  const evidence = record.evidence;
  if (!isJsonObject(evidence) || !isJsonObject(evidence.value)) return undefined;
  const body = evidence.value;
  if (record.name === SEARCH_SKILLS_TOOL.name) {
    const hits = searchItems(body);
    if (hits === undefined) return undefined;
    const { error: _error, ...kept } = record;
    const sources: string[] = [];
    for (const item of hits) {
      const tag = `skill:${item.id}`;
      if (!sources.includes(tag)) sources.push(tag);
    }
    return { record: { ...kept, status: 'succeeded', sources, skillHits: hits }, content: JSON.stringify(body) };
  }
  if (record.name !== LOAD_SKILL_TOOL.name || !loadBody(body)) return undefined;
  const { error: _error, ...kept } = record;
  return { record: { ...kept, status: 'succeeded', sources: [`skill:${body.id as string}`] }, content: JSON.stringify(body) };
}

/** Tool schemas as the system-skill check reads them. A non-list is not a declaration. */
function declaredTools(value: unknown): readonly ModelTool[] | undefined {
  if (!Array.isArray(value)) return undefined;
  return value.filter(isJsonObject).map(tool => ({
    name: typeof tool.name === 'string' ? tool.name : '',
    description: typeof tool.description === 'string' ? tool.description : '',
    parameters: tool.parameters,
  }));
}

/** Exact search receipt items, or nothing when the committed value is not that receipt. */
function searchItems(body: Record<string, unknown>): SkillMeta[] | undefined {
  if (Object.keys(body).length !== 1 || !Array.isArray(body.items)) return undefined;
  const hits: SkillMeta[] = [];
  for (const item of body.items) {
    if (!isJsonObject(item) || Object.keys(item).length !== 3) return undefined;
    if (typeof item.id !== 'string' || item.id === '' || typeof item.description !== 'string' || typeof item.whenToUse !== 'string') return undefined;
    hits.push({ id: item.id, description: item.description, whenToUse: item.whenToUse });
  }
  return hits;
}

/** Exact load receipt. A preview, a path, or an extra field is not committed evidence. */
function loadBody(body: Record<string, unknown>): boolean {
  return Object.keys(body).length === 2 && typeof body.id === 'string' && body.id !== '' && typeof body.body === 'string';
}

/** `{query}` only, trimmed, 1–256 UTF-8 bytes. */
function parseQuery(value: unknown): { query: string } {
  if (!isJsonObject(value) || Object.keys(value).length !== 1 || typeof value.query !== 'string') {
    throw new ArgumentError('arguments: expected string', '$.query', 'string');
  }
  const query = value.query.trim();
  const bytes = Buffer.byteLength(query, 'utf8');
  if (bytes < 1 || bytes > QUERY_BYTES) throw new ArgumentError('arguments: expected string', '$.query', 'string');
  return { query };
}

/** `{id}` only. Membership is the request's frozen loadable set, not this shape. */
function parseLoad(value: unknown): { id: string } {
  if (!isJsonObject(value) || Object.keys(value).length !== 1 || typeof value.id !== 'string' || value.id === '') {
    throw new ArgumentError('arguments: expected string', '$.id', 'string');
  }
  return { id: value.id };
}

export type SkillSearchReceipt = { content: string; sources: readonly string[]; hits: readonly SkillMeta[] };
export type SkillLoadReceipt = { content: string; sources: readonly string[] };

/** Search the frozen metadata. Denied entries drop out; an unknown read fails the call.

    Exact ids come first. Other literal matches keep host order. At most five
    whole items are returned, and only a prefix that fits the receipt byte
    cap and the catalog token budget. */
export function skillSearch(disclosure: SkillDisclosure, prepared: unknown, read: (id: string) => boolean | null): SkillSearchReceipt {
  if (!isJsonObject(prepared) || typeof prepared.query !== 'string') throw new ServiceError('internal-error', 500);
  const visible: SkillMeta[] = [];
  for (const entry of disclosure.entries) {
    const decision = read(entry.id);
    if (decision === null) throw new ServiceError('authorization-unavailable', 503);
    if (decision === true) visible.push(entry);
  }
  const ranked = rank(prepared.query, visible).slice(0, SEARCH_LIMIT);
  const kept: SkillMeta[] = [];
  for (const item of ranked) {
    const next = [...kept, item];
    if (!receiptFits(JSON.stringify({ items: next }), disclosure.catalogBudgetTokens)) {
      if (kept.length === 0) throw new ServiceError('skill-catalog-budget');
      break;
    }
    kept.push(item);
  }
  for (const item of kept) {
    const decision = read(item.id);
    if (decision !== true) throw new ServiceError(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503);
  }
  return {
    content: JSON.stringify({ items: kept }),
    sources: kept.map(item => `skill:${item.id}`),
    hits: kept,
  };
}

/** Load one frozen id from the session snapshot. Out of range reveals nothing.

    The complete JSON receipt must fit the model tool-text cap. One byte over
    is `skill-too-large` and carries the source without a body. */
export function skillLoad(disclosure: SkillDisclosure, prepared: unknown, bodyOf: (id: string) => string | undefined, read: (id: string) => boolean | null): SkillLoadReceipt {
  if (!isJsonObject(prepared) || typeof prepared.id !== 'string') throw new ServiceError('internal-error', 500);
  const id = prepared.id;
  if (!disclosure.loadable.includes(id)) throw new ServiceError('invalid-arguments');
  const decision = read(id);
  if (decision === null) throw new ServiceError('authorization-unavailable', 503);
  if (decision !== true) throw new ServiceError('forbidden', 403);
  const body = bodyOf(id);
  if (typeof body !== 'string') throw new ServiceError('corrupt-session', 503);
  const content = JSON.stringify({ id, body });
  if (Buffer.byteLength(content, 'utf8') > MODEL_OUTPUT_BYTES) throw new ServiceError('skill-too-large');
  return { content, sources: [`skill:${id}`] };
}

function rank(query: string, entries: readonly SkillMeta[]): SkillMeta[] {
  const exact = entries.filter(entry => entry.id === query);
  const rest = entries.filter(entry => entry.id !== query && (entry.id.includes(query) || entry.description.includes(query) || entry.whenToUse.includes(query)));
  return [...exact, ...rest];
}

/** The receipt's own JSON must fit the byte cap and the catalog token budget. */
function receiptFits(content: string, budget: number): boolean {
  const bytes = Buffer.byteLength(content, 'utf8');
  return bytes <= MODEL_OUTPUT_BYTES && Math.ceil(bytes / 3) <= budget;
}
