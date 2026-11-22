/** Decide one answer's skill catalog from the input ceiling and the current read.

    Preselected knowledge stays on the body list. A disclosed id is only a
    source: it never expands `SKILL.md`. A large catalog keeps the search
    hint; a later answer may add load for the last delivered hits. W-05 copies
    the frozen disclosure instead of asking this again. */
import type { DiscoverableSkillEntry } from '../../definitions/configuration.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage, ModelTool } from '../../llm/types.js';
import { isJsonObject } from '../../util/json.js';
import { skillSources, uniqueSources } from './selection.js';
import type { FrozenRequest } from './request.js';
import { LOAD_SKILL_SCHEMA, SEARCH_HINT, SEARCH_SKILLS_SCHEMA } from '../tool/skillTools.js';

export type SkillMeta = { id: string; description: string; whenToUse: string };

/** What one answer froze: mode, searchable or listed metadata, and loadable ids. */
export type SkillDisclosure = {
  mode: 'list' | 'search';
  entries: readonly SkillMeta[];
  loadable: readonly string[];
  catalogBudgetTokens: number;
};

type HistoryReceipt = { readonly role: string; readonly callRef?: string; readonly index: number; readonly name?: string; readonly responseRef?: string };

export type DisclosureInput = {
  selection: unknown;
  entries: readonly DiscoverableSkillEntry[];
  catalogBudgetTokens: number;
  records: ReadonlyMap<string, unknown>;
  messages: readonly HistoryReceipt[];
  turnId: string;
  requestId: string;
  read: (id: string) => boolean | null;
  estimate: (messages: readonly ModelMessage[], tools: readonly ModelTool[] | undefined) => number;
  allowance: number;
};

const LIST_TAIL = '需要正文时调用 load_skill，参数为列出的完整 ID。';

/** The private catalog one session froze. An empty entry list means discovery is off. */
export type SkillCatalogView = {
  readonly entries: readonly DiscoverableSkillEntry[];
  readonly catalogBudgetTokens: number;
};

/** Attach the session catalog to one answer. An empty catalog leaves the request unchanged. */
export function discloseAnswerSkills(record: FrozenRequest, catalog: SkillCatalogView | undefined, facts: Omit<DisclosureInput, 'entries' | 'catalogBudgetTokens'>): void {
  if (catalog === undefined || catalog.entries.length === 0 || catalog.catalogBudgetTokens < 1) return;
  applySkillDisclosure(record, { ...facts, entries: catalog.entries, catalogBudgetTokens: catalog.catalogBudgetTokens });
}

/** The prompt a frozen disclosure shows. Search mode never lists entries. */
export function disclosurePrompt(disclosure: { mode: 'list' | 'search'; entries: readonly SkillMeta[] }): string {
  if (disclosure.mode === 'search') return SEARCH_HINT;
  return listPrompt(disclosure.entries);
}

/** Attach a catalog to one answer, or leave it unchanged when discovery is off.

    An unconfirmable read fails the disclosure before anything is attached.
    A catalog budget that cannot hold the search declaration fails with
    `skill-catalog-budget`. An input that still exceeds its own window keeps
    the declaration and lets the existing compaction decide. */
export function applySkillDisclosure(record: FrozenRequest, input: DisclosureInput): void {
  const ceiling = discoverableSelection(input.selection);
  if (ceiling === undefined || ceiling.length === 0) return;
  const preselected = new Set(knowledgeIds(input.selection));
  const allowed = new Set(ceiling);
  const eligible: SkillMeta[] = [];
  for (const entry of input.entries) {
    if (!allowed.has(entry.id) || preselected.has(entry.id)) continue;
    const decision = input.read(entry.id);
    if (decision === null) throw new ServiceError('authorization-unavailable', 503);
    if (decision === true) eligible.push({ id: entry.id, description: entry.description, whenToUse: entry.whenToUse });
  }
  if (eligible.length === 0) return;
  const baseMessages = record.messages;
  const baseTools = record.tools;
  const base = input.estimate(baseMessages, baseTools);
  const listTools = [...(baseTools ?? []), LOAD_SKILL_SCHEMA];
  const listNote = listPrompt(eligible);
  const listed = input.estimate([...baseMessages, { role: 'system', content: listNote }], listTools);
  if (listed - base <= input.catalogBudgetTokens && listed < input.allowance) {
    publish(record, { mode: 'list', entries: eligible, loadable: eligible.map(entry => entry.id), catalogBudgetTokens: input.catalogBudgetTokens }, listNote, listTools, input, preselected);
    return;
  }
  const hits = (latestSkillHits(input.records, input.messages, input.turnId, input.requestId) ?? [])
    .filter(hit => eligible.some(entry => entry.id === hit.id));
  const searchTools = [...(baseTools ?? []), SEARCH_SKILLS_SCHEMA, ...(hits.length > 0 ? [LOAD_SKILL_SCHEMA] : [])];
  const searched = input.estimate([...baseMessages, { role: 'system', content: SEARCH_HINT }], searchTools);
  if (searched - base > input.catalogBudgetTokens) throw new ServiceError('skill-catalog-budget');
  publish(record, {
    mode: 'search', entries: eligible, loadable: hits.map(hit => hit.id), catalogBudgetTokens: input.catalogBudgetTokens,
  }, SEARCH_HINT, searchTools, input, preselected);
}

/** The prompt that lists every disclosed entry, in the frozen order. */
function listPrompt(entries: readonly SkillMeta[]): string {
  const lines = ['可加载的参考手册：'];
  for (const entry of entries) {
    lines.push(`- id: ${entry.id}`);
    lines.push(`  description: ${entry.description}`);
    lines.push(`  whenToUse: ${entry.whenToUse}`);
  }
  lines.push(LIST_TAIL);
  return lines.join('\n');
}

function publish(record: FrozenRequest, disclosure: SkillDisclosure, note: string, tools: ModelTool[], input: DisclosureInput, preselected: ReadonlySet<string>): void {
  record.messages = [...record.messages, { role: 'system', content: note }];
  record.tools = tools;
  record.skillDisclosure = disclosure;
  const disclosed = disclosure.mode === 'list' ? disclosure.entries.map(entry => `skill:${entry.id}`) : [];
  const consumed = consumedSkillTags(input).filter(tag => !preselected.has(tag.slice('skill:'.length)));
  const catalog = uniqueSources([...disclosed, ...consumed]);
  if (catalog.length === 0) return;
  record.catalogSkills = catalog;
  record.sources = uniqueSources([...(record.sources ?? []), ...catalog]);
}

/** Ids the input preselected. Discovery removes these from the catalog. */
function knowledgeIds(selection: unknown): string[] {
  return (skillSources(selection) ?? []).map(source => source.slice('skill:'.length));
}

/** The input ceiling, or undefined when this input never froze discovery. */
function discoverableSelection(selection: unknown): readonly string[] | undefined {
  if (!isJsonObject(selection) || !isJsonObject(selection.selection) || !('discoverableSkills' in selection.selection)) return undefined;
  const listed = selection.selection.discoverableSkills;
  if (!Array.isArray(listed)) throw new ServiceError('corrupt-session', 503);
  const ids: string[] = [];
  for (const item of listed) {
    if (typeof item !== 'string' || item === '') throw new ServiceError('corrupt-session', 503);
    ids.push(item);
  }
  return ids;
}

/** Skill sources already delivered in this conversation, excluding a fresh listing. */
function consumedSkillTags(input: DisclosureInput): string[] {
  const found: string[] = [];
  for (const message of input.messages) {
    if (message.role === 'tool' && typeof message.callRef === 'string') {
      const saved = input.records.get(`call:${message.callRef}`);
      pushSkillTags(saved, found);
    }
    if (message.role === 'assistant' && typeof message.responseRef === 'string') {
      pushSkillTags(input.records.get(`request:${message.responseRef}`), found, true);
    }
  }
  return found;
}

function pushSkillTags(value: unknown, found: string[], catalogOnly = false): void {
  if (!isJsonObject(value)) return;
  const listed = catalogOnly ? value.catalogSkills : value.sources;
  if (!Array.isArray(listed)) return;
  for (const item of listed) {
    if (typeof item === 'string' && item.startsWith('skill:') && item.length > 'skill:'.length) found.push(item);
  }
}

/** The last delivered system search in this input, branch, conversation and turn.

    An empty hit list is an empty array and clears older hits. Undefined means
    this turn has no paired system search yet. */
export function latestSkillHits(records: ReadonlyMap<string, unknown>, messages: readonly HistoryReceipt[], turnId: string, requestId: string): SkillMeta[] | undefined {
  let hits: SkillMeta[] | undefined;
  const receipts = messages.filter(message => message.role === 'tool' && message.name === 'search_skills' && typeof message.callRef === 'string');
  receipts.sort((left, right) => left.index - right.index);
  for (const receipt of receipts) {
    const saved = records.get(`call:${receipt.callRef}`);
    if (!isJsonObject(saved) || saved.status !== 'succeeded' || saved.turnId !== turnId || saved.requestId !== requestId) continue;
    if (!Array.isArray(saved.skillHits)) continue;
    const parsed: SkillMeta[] = [];
    for (const item of saved.skillHits) {
      if (!isJsonObject(item) || typeof item.id !== 'string' || typeof item.description !== 'string' || typeof item.whenToUse !== 'string') {
        throw new ServiceError('corrupt-session', 503);
      }
      parsed.push({ id: item.id, description: item.description, whenToUse: item.whenToUse });
    }
    hits = parsed;
  }
  return hits;
}
