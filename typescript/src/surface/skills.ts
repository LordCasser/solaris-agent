/** Pure in-memory skill permission selection, explicit skill request validation, and non-silent two-stage catalog disclosure (Layer 3). */
import type { ProfileDefinition } from '../definitions/profile.js';
import {
  DEFAULT_CATALOG_BUDGET_TOKENS,
  isValidSkillId,
  matchesSkillPattern,
  type NormalizedSkill,
  type SkillDisclosurePolicy,
} from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';

export type SkillCatalogEntry = {
  readonly id: string;
  readonly name: string;
  readonly description: string;
  readonly whenToUse?: string;
};

export type SkillDisclosureMode =
  | { readonly kind: 'none' }
  | { readonly kind: 'inline-index'; readonly entries: readonly SkillCatalogEntry[] }
  | {
      readonly kind: 'search';
      readonly entries: readonly SkillCatalogEntry[];
      readonly namespaceCounts: Readonly<Record<string, number>>;
    };

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Resolve all effective allowed skill IDs for `profile` against live/pinned `serverSkills`
 *  (`(defaultSkills ∪ allowedSkills) ∩ serverSkills`), ASCII sorted. */
export function resolveProfileAllowedSkillIds(
  profile: ProfileDefinition,
  serverSkills: ReadonlyMap<string, NormalizedSkill>,
): string[] {
  const allowed = new Set<string>();
  const knowledge = profile.knowledge;
  if (knowledge === undefined) return [];
  for (const id of knowledge.defaultSkills ?? []) {
    if (serverSkills.has(id)) allowed.add(id);
  }
  const patterns = knowledge.allowedSkills ?? [];
  if (patterns.length > 0) {
    for (const id of serverSkills.keys()) {
      if (patterns.some(p => matchesSkillPattern(id, p))) {
        allowed.add(id);
      }
    }
  }
  return [...allowed].sort(asciiCompare);
}

/** Resolve effective default pinned skills for `profile` (`profile.knowledge.defaultSkills ∩ serverSkills`), deduplicated in declaration order. */
export function resolveProfileDefaultSkillIds(
  profile: ProfileDefinition,
  serverSkills: ReadonlyMap<string, NormalizedSkill>,
): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const id of profile.knowledge?.defaultSkills ?? []) {
    if (serverSkills.has(id) && !seen.has(id)) {
      seen.add(id);
      out.push(id);
    }
  }
  return out;
}

/** Validate explicit `skills` list strictly distinguishing:
 *  - non-array -> `400 invalid-input`
 *  - malformed `SKILL_ID` -> `400 invalid-skill-id`
 *  - absent from `serverSkills` -> `400 skill-not-registered`
 *  - outside `allowedSet` -> `400 skill-not-allowed`.
 *  Returns deduplicated IDs preserving caller order. */
export function validateExplicitSkillIds(params: {
  readonly skills: unknown;
  readonly serverSkills: ReadonlyMap<string, NormalizedSkill>;
  readonly allowedSet: ReadonlySet<string>;
  readonly profileId: string;
}): string[] {
  const { skills, serverSkills, allowedSet, profileId } = params;
  if (!Array.isArray(skills)) {
    throw new ServiceError('invalid-input', 400, { field: 'skills' });
  }
  const seen = new Set<string>();
  const out: string[] = [];
  for (const rawId of skills) {
    if (!isValidSkillId(rawId)) {
      throw new ServiceError('invalid-skill-id', 400, { skillId: rawId });
    }
    if (!serverSkills.has(rawId)) {
      throw new ServiceError('skill-not-registered', 400, { skillId: rawId, profileId });
    }
    if (!allowedSet.has(rawId)) {
      throw new ServiceError('skill-not-allowed', 400, { skillId: rawId, profileId });
    }
    if (!seen.has(rawId)) {
      seen.add(rawId);
      out.push(rawId);
    }
  }
  return out;
}

/** Compute the ordered `onDemandEntries` (`effectiveAllowed \ loadedSkills`) for one conversation directly from in-memory `serverSkills`. */
export function onDemandSkillEntriesFor(
  profile: ProfileDefinition,
  serverSkills: ReadonlyMap<string, NormalizedSkill>,
  loadedSkills: readonly string[],
): {
  readonly entries: readonly SkillCatalogEntry[];
  readonly disclosure: SkillDisclosurePolicy;
  readonly catalogBudgetTokens: number | null;
} {
  const allowedIds = resolveProfileAllowedSkillIds(profile, serverSkills);
  const pinned = new Set(loadedSkills);
  const entries: SkillCatalogEntry[] = [];
  for (const id of allowedIds) {
    if (pinned.has(id)) continue;
    const skill = serverSkills.get(id);
    if (skill === undefined) continue;
    entries.push({
      id,
      name: skill.name,
      description: skill.description,
      ...(skill.whenToUse === undefined ? {} : { whenToUse: skill.whenToUse }),
    });
  }
  const disclosure: SkillDisclosurePolicy = profile.knowledge?.disclosure ?? 'auto';
  const catalogBudgetTokens = profile.knowledge?.catalogBudgetTokens === undefined
    ? DEFAULT_CATALOG_BUDGET_TOKENS
    : profile.knowledge.catalogBudgetTokens;
  return {
    entries,
    disclosure,
    catalogBudgetTokens,
  };
}

/** Format one inline skill catalog line (omits `(when: ...)` when `whenToUse` is absent). */
export function formatSkillCatalogLine(entry: SkillCatalogEntry): string {
  return entry.whenToUse !== undefined && entry.whenToUse.length > 0
    ? `- ${entry.id}: ${entry.description} (when: ${entry.whenToUse})`
    : `- ${entry.id}: ${entry.description}`;
}

/** Compute non-silent two-stage disclosure mode (default budget 2048 tokens; `null` = unlimited). */
export function chooseSkillDisclosure(
  entries: readonly SkillCatalogEntry[],
  disclosure: SkillDisclosurePolicy,
  catalogBudgetTokens: number | null,
): SkillDisclosureMode {
  if (entries.length === 0) return { kind: 'none' };
  const inlineText = entries.map(formatSkillCatalogLine).join('\n');
  const estimatedTokens = Math.ceil(Buffer.byteLength(inlineText, 'utf8') / 3);
  if (
    disclosure === 'inline'
    || (disclosure === 'auto' && (catalogBudgetTokens === null || estimatedTokens <= catalogBudgetTokens))
  ) {
    return { kind: 'inline-index', entries };
  }
  const counts: Record<string, number> = {};
  for (const entry of entries) {
    const slash = entry.id.indexOf('/');
    const ns = slash >= 0 ? `${entry.id.slice(0, slash)}/*` : '(root)';
    counts[ns] = (counts[ns] ?? 0) + 1;
  }
  const sortedCounts: Record<string, number> = {};
  for (const ns of Object.keys(counts).sort(asciiCompare)) {
    sortedCounts[ns] = counts[ns]!;
  }
  return { kind: 'search', entries, namespaceCounts: sortedCounts };
}
