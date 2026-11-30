/** Frozen session skill snapshot loader, two-phase strict refresh staging, and budget-aware catalog disclosure (zero business IAM). */
import {
  closeSync,
  existsSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
  writeSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import type { KnowledgeOptions, ProfileDefinition } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import { newRef } from '../util/ids.js';

export type SkillCatalogEntry = {
  readonly id: string;
  readonly description: string;
  readonly whenToUse: string;
};

export type SkillDisclosureMode =
  | { readonly kind: 'none' }
  | { readonly kind: 'inline-index'; readonly entries: readonly SkillCatalogEntry[] }
  | { readonly kind: 'search'; readonly entries: readonly SkillCatalogEntry[]; readonly searchHitIds: ReadonlySet<string> };

export type LoadedSkillSnapshot = {
  readonly bodies: Readonly<Record<string, string>>;
  readonly entries: readonly SkillCatalogEntry[];
  readonly catalogBudgetTokens: number;
};

const DEFAULT_CATALOG_BUDGET_TOKENS = 1024;

export function snapshotFilePath(journalPath: string, explicitPath?: string): string {
  return explicitPath ?? `${journalPath.slice(0, -'.jsonl'.length)}.skills.json`;
}

function readSkillFile(rootDir: string, id: string): string | null {
  if (id.includes('..') || id.startsWith('/') || id.includes('\\')) return null;
  const resolvedRoot = resolve(rootDir);
  const candidate = resolve(resolvedRoot, ...id.split('/'), 'SKILL.md');
  if (!candidate.startsWith(resolvedRoot)) return null;
  try {
    const stat = lstatSync(candidate);
    if (stat.isSymbolicLink() || !stat.isFile()) return null;
    return readFileSync(candidate, 'utf8');
  } catch {
    return null;
  }
}

function readSkillFileStrict(rootDir: string, id: string): string {
  if (id.includes('..') || id.startsWith('/') || id.includes('\\')) {
    throw new ServiceError('skill-not-found', 404, { id, reason: 'invalid-skill-path' });
  }
  const resolvedRoot = resolve(rootDir);
  const candidate = resolve(resolvedRoot, ...id.split('/'), 'SKILL.md');
  if (!candidate.startsWith(resolvedRoot)) {
    throw new ServiceError('skill-not-found', 404, { id, reason: 'skill-path-escape' });
  }
  let stat;
  try {
    stat = lstatSync(candidate);
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'ENOENT' || code === 'ENOTDIR') {
      throw new ServiceError('skill-not-found', 404, { id });
    }
    throw new ServiceError('storage-failed', 503, { id, reason: 'skill-unreadable' });
  }
  if (stat.isSymbolicLink() || !stat.isFile()) {
    throw new ServiceError('storage-failed', 503, { id, reason: 'skill-not-regular-file' });
  }
  try {
    return readFileSync(candidate, 'utf8');
  } catch (error) {
    const code = (error as NodeJS.ErrnoException).code;
    if (code === 'ENOENT') {
      throw new ServiceError('skill-not-found', 404, { id });
    }
    throw new ServiceError('storage-failed', 503, { id, reason: 'skill-unreadable' });
  }
}

/** Strictly scan all declared disk skill files across `profiles` for `updateSurface({ refreshOpenSessionSkills: true })`.
 *  Missing or unreadable declared skill files immediately throw instead of silently returning `null`. */
export function scanSkillSnapshotStrict(profiles: Iterable<ProfileDefinition>): LoadedSkillSnapshot {
  const bodies: Record<string, string> = {};
  const entriesById = new Map<string, SkillCatalogEntry>();
  let catalogBudgetTokens = DEFAULT_CATALOG_BUDGET_TOKENS;

  const ingest = (knowledge: KnowledgeOptions | undefined): void => {
    if (knowledge === undefined) return;
    if (knowledge.skillsDirectory) {
      for (const id of [...(knowledge.defaultSkills ?? []), ...(knowledge.onDemandSkills ?? [])]) {
        if (!(id in bodies)) {
          bodies[id] = readSkillFileStrict(knowledge.skillsDirectory, id);
        }
        if (!entriesById.has(id) && (knowledge.onDemandSkills?.includes(id) ?? false)) {
          entriesById.set(id, { id, description: id, whenToUse: 'on-demand skill' });
        }
      }
    }
    if (knowledge.discoverableSkills) {
      if (knowledge.discoverableSkills.catalogBudgetTokens !== undefined) {
        catalogBudgetTokens = Math.min(catalogBudgetTokens, knowledge.discoverableSkills.catalogBudgetTokens);
      }
      for (const entry of knowledge.discoverableSkills.entries) {
        bodies[entry.id] = readSkillFileStrict(knowledge.discoverableSkills.directory, entry.id);
        entriesById.set(entry.id, entry);
      }
    }
  };

  for (const profile of profiles) ingest(profile.knowledge);
  return { bodies, entries: [...entriesById.values()], catalogBudgetTokens };
}

/** Phase 1 staging: write & fsync `.skills-<ref>.tmp` beside `targetPath` (including empty JSON to overwrite stale files). */
export function stageSkillSnapshotFile(targetPath: string, payload: LoadedSkillSnapshot): string {
  const dir = dirname(targetPath);
  const tmpPath = join(dir, `.skills-${newRef()}.tmp`);
  try {
    mkdirSync(dir, { recursive: true });
    const data = Buffer.from(JSON.stringify(payload), 'utf8');
    const fd = openSync(tmpPath, 'wx');
    try {
      let offset = 0;
      while (offset < data.length) {
        offset += writeSync(fd, data, offset);
      }
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    return tmpPath;
  } catch {
    try {
      rmSync(tmpPath, { force: true });
    } catch { /* best-effort cleanup */ }
    throw new ServiceError('storage-failed', 503, { reason: 'skill-stage-failed' });
  }
}

/** Phase 2 atomic swap: rename staged temp file onto `targetPath`. */
export function commitStagedSkillSnapshot(tmpPath: string, targetPath: string): void {
  renameSync(tmpPath, targetPath);
}

/** Best-effort cleanup of Phase 1 staged temp files on abort. */
export function cleanupStagedSkillFiles(paths: readonly string[]): void {
  for (const p of paths) {
    try {
      rmSync(p, { force: true });
    } catch { /* ignore */ }
  }
}

/** Capture immutable skill bodies from disk across all configured profiles and persist beside the journal. */
export function captureSkillSnapshot(
  journalPath: string,
  profiles: Iterable<ProfileDefinition>,
  snapshotPath?: string,
): LoadedSkillSnapshot {
  const bodies: Record<string, string> = {};
  const entriesById = new Map<string, SkillCatalogEntry>();
  let catalogBudgetTokens = DEFAULT_CATALOG_BUDGET_TOKENS;

  const ingest = (knowledge: KnowledgeOptions | undefined): void => {
    if (knowledge === undefined) return;
    if (knowledge.skillsDirectory) {
      for (const id of [...(knowledge.defaultSkills ?? []), ...(knowledge.onDemandSkills ?? [])]) {
        if (id in bodies) continue;
        const body = readSkillFile(knowledge.skillsDirectory, id);
        if (body !== null) {
          bodies[id] = body;
          if (!entriesById.has(id) && (knowledge.onDemandSkills?.includes(id) ?? false)) {
            entriesById.set(id, { id, description: id, whenToUse: 'on-demand skill' });
          }
        }
      }
    }
    if (knowledge.discoverableSkills) {
      if (knowledge.discoverableSkills.catalogBudgetTokens !== undefined) {
        catalogBudgetTokens = Math.min(catalogBudgetTokens, knowledge.discoverableSkills.catalogBudgetTokens);
      }
      for (const entry of knowledge.discoverableSkills.entries) {
        const body = readSkillFile(knowledge.discoverableSkills.directory, entry.id);
        if (body !== null) {
          bodies[entry.id] = body;
          entriesById.set(entry.id, entry);
        }
      }
    }
  };

  for (const profile of profiles) ingest(profile.knowledge);
  const entries = [...entriesById.values()];
  const payload: LoadedSkillSnapshot = { bodies, entries, catalogBudgetTokens };
  if (Object.keys(bodies).length > 0 || entries.length > 0) {
    const target = snapshotFilePath(journalPath, snapshotPath);
    mkdirSync(dirname(target), { recursive: true });
    writeFileSync(target, JSON.stringify(payload), 'utf8');
  }
  return payload;
}

/** Load previously frozen skill snapshot beside the journal (never rescans disk on cold open). */
export function loadSkillSnapshot(journalPath: string, snapshotPath?: string): LoadedSkillSnapshot {
  const target = snapshotFilePath(journalPath, snapshotPath);
  if (!existsSync(target)) {
    return { bodies: {}, entries: [], catalogBudgetTokens: DEFAULT_CATALOG_BUDGET_TOKENS };
  }
  try {
    const parsed = JSON.parse(readFileSync(target, 'utf8')) as LoadedSkillSnapshot;
    return {
      bodies: parsed.bodies ?? {},
      entries: Array.isArray(parsed.entries) ? parsed.entries : [],
      catalogBudgetTokens: typeof parsed.catalogBudgetTokens === 'number' ? parsed.catalogBudgetTokens : DEFAULT_CATALOG_BUDGET_TOKENS,
    };
  } catch {
    return { bodies: {}, entries: [], catalogBudgetTokens: DEFAULT_CATALOG_BUDGET_TOKENS };
  }
}

/** Delete the skill snapshot file when deleting a quiescent session. */
export function removeSkillSnapshot(journalPath: string, snapshotPath?: string): void {
  const target = snapshotFilePath(journalPath, snapshotPath);
  try {
    rmSync(target, { force: true });
  } catch { /* ignore */ }
}

/** Decide inline catalog vs. search_skills disclosure based on catalog token budget. */
export function chooseSkillDisclosure(
  entries: readonly SkillCatalogEntry[],
  catalogBudgetTokens: number,
  searchHitIds: ReadonlySet<string>,
): SkillDisclosureMode {
  if (entries.length === 0) return { kind: 'none' };
  const inlineText = entries.map(e => `- ${e.id}: ${e.description} (when: ${e.whenToUse})`).join('\n');
  const estimatedTokens = Math.ceil(Buffer.byteLength(inlineText, 'utf8') / 3);
  if (estimatedTokens <= catalogBudgetTokens) {
    return { kind: 'inline-index', entries };
  }
  return { kind: 'search', entries, searchHitIds };
}
