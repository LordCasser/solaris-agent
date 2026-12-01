/** Volume-level lock-free CAS skill blob store (`.skill-blobs/<sha256>.md`), lightweight `skills.json` v2 manifest,
 *  incremental materialization, two-phase atomic refresh, and non-silent two-stage catalog disclosure (Layer 3). */
import { createHash } from 'node:crypto';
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
  writeSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import type { ProfileDefinition } from '../definitions/profile.js';
import {
  DEFAULT_CATALOG_BUDGET_TOKENS,
  isValidSkillId,
  isValidSkillResourcePath,
  matchesSkillPattern,
  type NormalizedSkill,
  type SkillDisclosurePolicy,
  type SkillResourceEntry,
  type SkillResourceKind,
} from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';
import { skillBlobsDirOf } from '../storage/layout.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';

export const SKILL_MANIFEST_VERSION = 2;
const SHA256_HEX = /^[0-9a-f]{64}$/;
const UTF8_DECODER = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
const RESOURCE_KINDS: readonly SkillResourceKind[] = ['script', 'reference', 'asset', 'other'];

export type SkillCatalogEntry = {
  readonly id: string;
  readonly name: string;
  readonly description: string;
  readonly whenToUse?: string;
};

export type SkillManifestSkillEntry = {
  readonly name: string;
  readonly description: string;
  readonly whenToUse?: string;
  readonly sha256: string;
  readonly bytes: number;
  readonly license?: string;
  readonly compatibility?: string;
  readonly metadata?: Readonly<Record<string, string>>;
  readonly allowedTools?: readonly string[];
  readonly resources?: readonly SkillResourceEntry[];
};

export type SkillManifestProfileEntry = {
  readonly defaultSkills: readonly string[];
  readonly allowedSkillIds: readonly string[];
  readonly disclosure: SkillDisclosurePolicy;
  readonly catalogBudgetTokens: number | null;
};

export type SessionSkillManifestV2 = {
  readonly version: 2;
  readonly skills: Readonly<Record<string, SkillManifestSkillEntry>>;
  readonly profiles: Readonly<Record<string, SkillManifestProfileEntry>>;
};

export type LoadedSkillSnapshot = {
  readonly dataDir: string;
  readonly manifest: SessionSkillManifestV2;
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

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function emptySkillSnapshot(dataDir: string): LoadedSkillSnapshot {
  return {
    dataDir,
    manifest: { version: 2, skills: {}, profiles: {} },
  };
}

export function snapshotFilePath(journalPath: string, explicitPath?: string): string {
  return explicitPath ?? `${journalPath.slice(0, -'.jsonl'.length)}.skills.json`;
}

/** Resolve all effective allowed skill IDs for `profile` against `serverSkills` (`defaultSkills ∪ allowedSkills`), ASCII sorted. */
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

function toManifestSkillEntry(skill: NormalizedSkill): SkillManifestSkillEntry {
  return clone({
    name: skill.name,
    description: skill.description,
    ...(skill.whenToUse === undefined ? {} : { whenToUse: skill.whenToUse }),
    sha256: skill.sha256,
    bytes: skill.bytes,
    ...(skill.license === undefined ? {} : { license: skill.license }),
    ...(skill.compatibility === undefined ? {} : { compatibility: skill.compatibility }),
    ...(skill.metadata === undefined ? {} : { metadata: skill.metadata }),
    ...(skill.allowedTools === undefined ? {} : { allowedTools: skill.allowedTools }),
    ...(skill.resources === undefined ? {} : { resources: skill.resources }),
  });
}

function toManifestProfileEntry(
  profile: ProfileDefinition,
  serverSkills: ReadonlyMap<string, NormalizedSkill>,
): SkillManifestProfileEntry {
  const allowedSkillIds = resolveProfileAllowedSkillIds(profile, serverSkills);
  const allowedSet = new Set(allowedSkillIds);
  const defaultSkills = (profile.knowledge?.defaultSkills ?? []).filter(id => allowedSet.has(id));
  const disclosure: SkillDisclosurePolicy = profile.knowledge?.disclosure ?? 'auto';
  const catalogBudgetTokens = profile.knowledge?.catalogBudgetTokens === undefined
    ? DEFAULT_CATALOG_BUDGET_TOKENS
    : profile.knowledge.catalogBudgetTokens;
  return {
    defaultSkills,
    allowedSkillIds,
    disclosure,
    catalogBudgetTokens,
  };
}

/** Lock-free idempotent CAS write to `<dataDir>/.skill-blobs/<sha256>.md`.
 *  Uses `lstatSync` fast-path (NEVER follows symlinks!), `O_EXCL` temp file + `fsync` + atomic `rename`. */
export function writeSkillBlob(dataDir: string, sha256: string, body: string): void {
  if (!SHA256_HEX.test(sha256)) {
    throw new ServiceError('storage-failed', 503, { reason: 'invalid-skill-digest' });
  }
  const blobsDir = skillBlobsDirOf(dataDir);
  const targetPath = join(blobsDir, `${sha256}.md`);
  const data = Buffer.from(body, 'utf8');

  // Fast-path check using `lstatSync` (never follow symlinks!).
  try {
    const st = lstatSync(targetPath);
    if (st.isSymbolicLink() || !st.isFile()) {
      throw new ServiceError('storage-failed', 503, { reason: 'skill-blob-not-regular-file' });
    }
    if (st.size === data.length) {
      return;
    }
  } catch (err) {
    if (err instanceof ServiceError) throw err;
    const code = (err as NodeJS.ErrnoException).code;
    if (code !== 'ENOENT') {
      throw new ServiceError('storage-failed', 503, { reason: 'skill-blob-stat-failed' });
    }
  }

  const tmpPath = join(blobsDir, `.tmp-${sha256}-${newRef()}`);
  try {
    mkdirSync(blobsDir, { recursive: true, mode: 0o700 });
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
    try {
      renameSync(tmpPath, targetPath);
    } catch (renameErr) {
      // Handle concurrent atomic rename race on Windows where destination already exists with matching size.
      if (process.platform === 'win32') {
        try {
          const st = lstatSync(targetPath);
          if (!st.isSymbolicLink() && st.isFile() && st.size === data.length) {
            try { rmSync(tmpPath, { force: true }); } catch { /* ignore */ }
            return;
          }
        } catch { /* fall through */ }
      }
      throw renameErr;
    }
    // Best-effort parent directory fsync on POSIX.
    if (process.platform !== 'win32') {
      try {
        const dirFd = openSync(blobsDir, 'r');
        try {
          fsyncSync(dirFd);
        } finally {
          closeSync(dirFd);
        }
      } catch { /* best-effort */ }
    }
  } catch (err) {
    try { rmSync(tmpPath, { force: true }); } catch { /* best-effort cleanup */ }
    if (err instanceof ServiceError) throw err;
    throw new ServiceError('storage-failed', 503, { reason: 'skill-blob-write-failed' });
  }
}

/** Read and SHA-256 verify one immutable skill blob from `<dataDir>/.skill-blobs/<sha256>.md`.
 *  Rejects missing files, symlinks, length mismatch, or tampered bytes with `503 corrupt-session`. */
export function readSkillBlob(dataDir: string, sha256: string, expectedBytes?: number): string {
  if (!SHA256_HEX.test(sha256)) throw corrupt();
  const targetPath = join(skillBlobsDirOf(dataDir), `${sha256}.md`);
  let st;
  try {
    st = lstatSync(targetPath);
  } catch {
    throw corrupt();
  }
  if (st.isSymbolicLink() || !st.isFile()) throw corrupt();
  if (expectedBytes !== undefined && st.size !== expectedBytes) throw corrupt();

  let data: Buffer;
  try {
    data = readFileSync(targetPath);
  } catch {
    throw corrupt();
  }
  if (expectedBytes !== undefined && data.length !== expectedBytes) throw corrupt();
  if (createHash('sha256').update(data).digest('hex') !== sha256) throw corrupt();

  try {
    return UTF8_DECODER.decode(data);
  } catch {
    throw corrupt();
  }
}

/** Read the verified Markdown body of `skillId` from a loaded immutable snapshot (zero external disk access). */
export function readSkillBody(snapshot: LoadedSkillSnapshot, skillId: string): string {
  const entry = snapshot.manifest.skills[skillId];
  if (entry === undefined) {
    throw new ServiceError('skill-not-found', 404, { id: skillId });
  }
  return readSkillBlob(snapshot.dataDir, entry.sha256, entry.bytes);
}

/** BFS reachable profile IDs starting from `seedProfileIds` along `delegation.allowedProfiles`. */
export function collectReachableSkillProfiles(
  seedProfileIds: Iterable<string>,
  profiles: ReadonlyMap<string, ProfileDefinition>,
): ProfileDefinition[] {
  const visited = new Map<string, ProfileDefinition>();
  const queue = [...seedProfileIds];
  while (queue.length > 0) {
    const pid = queue.shift()!;
    if (visited.has(pid)) continue;
    const p = profiles.get(pid);
    if (p === undefined) continue;
    visited.set(pid, p);
    if (p.delegation !== undefined) {
      const targets = p.delegation.allowedProfiles ?? [...profiles.keys()];
      for (const tid of targets) {
        if (!visited.has(tid)) queue.push(tid);
      }
    }
  }
  return [...visited.values()].sort((a, b) => asciiCompare(a.id, b.id));
}

/** Build a lightweight v2 manifest for a set of profile definitions against `serverSkills`. */
export function buildSessionSkillManifest(
  profiles: Iterable<ProfileDefinition>,
  serverSkills: ReadonlyMap<string, NormalizedSkill>,
): { readonly manifest: SessionSkillManifestV2; readonly referencedSkills: readonly NormalizedSkill[] } {
  const sortedProfiles = [...profiles].sort((a, b) => asciiCompare(a.id, b.id));
  const skillMap = new Map<string, NormalizedSkill>();
  const profileEntries: Record<string, SkillManifestProfileEntry> = {};

  for (const profile of sortedProfiles) {
    const entry = toManifestProfileEntry(profile, serverSkills);
    profileEntries[profile.id] = entry;
    for (const sid of entry.allowedSkillIds) {
      const skill = serverSkills.get(sid);
      if (skill !== undefined) skillMap.set(sid, skill);
    }
  }

  const sortedSkills = [...skillMap.values()].sort((a, b) => asciiCompare(a.id, b.id));
  const skillEntries: Record<string, SkillManifestSkillEntry> = {};
  for (const skill of sortedSkills) {
    skillEntries[skill.id] = toManifestSkillEntry(skill);
  }

  return {
    manifest: {
      version: 2,
      skills: skillEntries,
      profiles: profileEntries,
    },
    referencedSkills: sortedSkills,
  };
}

/** Phase 1 staging: write & fsync `.skills-<ref>.tmp` beside `targetPath` (always writes even if empty v2 manifest). */
export function stageSkillSnapshotFile(targetPath: string, manifest: SessionSkillManifestV2): string {
  const dir = dirname(targetPath);
  const tmpPath = join(dir, `.skills-${newRef()}.tmp`);
  try {
    mkdirSync(dir, { recursive: true });
    const data = Buffer.from(JSON.stringify(manifest), 'utf8');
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
    try { rmSync(tmpPath, { force: true }); } catch { /* best-effort cleanup */ }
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
    try { rmSync(p, { force: true }); } catch { /* ignore */ }
  }
}

/** Materialize initial skill blobs (volume CAS) and lightweight `skills.json` v2 on `createSession`.
 *  Writes 0 bytes (`skills.json` omitted) when reachable profiles resolve zero skills. */
export function captureSessionSkillSnapshot(params: {
  readonly dataDir: string;
  readonly journalPath: string;
  readonly skillsPath?: string;
  readonly rootProfileId: string;
  readonly profiles: ReadonlyMap<string, ProfileDefinition>;
  readonly serverSkills: ReadonlyMap<string, NormalizedSkill>;
}): LoadedSkillSnapshot {
  const reachable = collectReachableSkillProfiles([params.rootProfileId], params.profiles);
  const { manifest, referencedSkills } = buildSessionSkillManifest(reachable, params.serverSkills);

  for (const skill of referencedSkills) {
    writeSkillBlob(params.dataDir, skill.sha256, skill.body);
  }

  if (referencedSkills.length > 0) {
    const target = snapshotFilePath(params.journalPath, params.skillsPath);
    const tmp = stageSkillSnapshotFile(target, manifest);
    try {
      commitStagedSkillSnapshot(tmp, target);
    } catch {
      cleanupStagedSkillFiles([tmp]);
      throw new ServiceError('storage-failed', 503, { reason: 'skill-commit-failed' });
    }
  }

  return { dataDir: params.dataDir, manifest };
}

/** Incrementally materialize a newly introduced `profile` into `<dataDir>/.skill-blobs/` and `<session>/skills.json` v2.
 *  Caller MUST hold the session `commitMutex`. Returns the updated immutable `LoadedSkillSnapshot`. */
export function materializeProfileIntoSkillSnapshot(params: {
  readonly current: LoadedSkillSnapshot;
  readonly journalPath: string;
  readonly skillsPath?: string;
  readonly profile: ProfileDefinition;
  readonly serverSkills: ReadonlyMap<string, NormalizedSkill>;
}): LoadedSkillSnapshot {
  const { current, profile, serverSkills } = params;
  if (Object.hasOwn(current.manifest.profiles, profile.id)) {
    return current;
  }

  const profileEntry = toManifestProfileEntry(profile, serverSkills);
  const nextSkills: Record<string, SkillManifestSkillEntry> = { ...current.manifest.skills };
  const newlyReferenced: NormalizedSkill[] = [];
  for (const sid of profileEntry.allowedSkillIds) {
    if (Object.hasOwn(nextSkills, sid)) {
      // Preserve already-frozen session skill version unless `refreshOpenSessionSkills: true` was explicitly invoked.
      continue;
    }
    const skill = serverSkills.get(sid);
    if (skill !== undefined) {
      newlyReferenced.push(skill);
      nextSkills[sid] = toManifestSkillEntry(skill);
    }
  }
  const sortedSkills: Record<string, SkillManifestSkillEntry> = {};
  for (const id of Object.keys(nextSkills).sort(asciiCompare)) {
    sortedSkills[id] = nextSkills[id]!;
  }
  const nextProfiles: Record<string, SkillManifestProfileEntry> = {
    ...current.manifest.profiles,
    [profile.id]: profileEntry,
  };
  const sortedProfiles: Record<string, SkillManifestProfileEntry> = {};
  for (const pid of Object.keys(nextProfiles).sort(asciiCompare)) {
    sortedProfiles[pid] = nextProfiles[pid]!;
  }

  const nextManifest: SessionSkillManifestV2 = {
    version: 2,
    skills: sortedSkills,
    profiles: sortedProfiles,
  };

  for (const skill of newlyReferenced) {
    writeSkillBlob(current.dataDir, skill.sha256, skill.body);
  }

  const target = snapshotFilePath(params.journalPath, params.skillsPath);
  if (Object.keys(sortedSkills).length > 0 || existsSync(target)) {
    const tmp = stageSkillSnapshotFile(target, nextManifest);
    try {
      commitStagedSkillSnapshot(tmp, target);
    } catch {
      cleanupStagedSkillFiles([tmp]);
      throw new ServiceError('storage-failed', 503, { reason: 'skill-commit-failed' });
    }
  }

  return { dataDir: current.dataDir, manifest: nextManifest };
}

function parseManifestSkillEntry(id: string, value: unknown): SkillManifestSkillEntry {
  if (!isValidSkillId(id) || !isJsonObject(value)) throw corrupt();
  if (typeof value.name !== 'string' || value.name.length === 0) throw corrupt();
  if (typeof value.description !== 'string' || value.description.length === 0) throw corrupt();
  if (value.whenToUse !== undefined && typeof value.whenToUse !== 'string') throw corrupt();
  if (typeof value.sha256 !== 'string' || !SHA256_HEX.test(value.sha256)) throw corrupt();
  if (typeof value.bytes !== 'number' || !Number.isSafeInteger(value.bytes) || value.bytes < 1) throw corrupt();
  if (value.license !== undefined && typeof value.license !== 'string') throw corrupt();
  if (value.compatibility !== undefined && typeof value.compatibility !== 'string') throw corrupt();
  if (value.metadata !== undefined) {
    if (!isJsonObject(value.metadata)) throw corrupt();
    for (const v of Object.values(value.metadata)) {
      if (typeof v !== 'string') throw corrupt();
    }
  }
  if (value.allowedTools !== undefined) {
    if (!Array.isArray(value.allowedTools) || value.allowedTools.some(x => typeof x !== 'string')) throw corrupt();
  }
  if (value.resources !== undefined) {
    if (!Array.isArray(value.resources)) throw corrupt();
    for (const r of value.resources) {
      if (
        !isJsonObject(r)
        || !isValidSkillResourcePath(r.path)
        || typeof r.kind !== 'string'
        || !(RESOURCE_KINDS as readonly string[]).includes(r.kind as SkillResourceKind)
        || typeof r.bytes !== 'number'
        || !Number.isSafeInteger(r.bytes)
        || r.bytes < 0
      ) {
        throw corrupt();
      }
    }
  }
  return value as unknown as SkillManifestSkillEntry;
}

function parseManifestProfileEntry(
  value: unknown,
  skills: Readonly<Record<string, SkillManifestSkillEntry>>,
): SkillManifestProfileEntry {
  if (!isJsonObject(value)) throw corrupt();
  if (!Array.isArray(value.defaultSkills) || value.defaultSkills.some(s => !isValidSkillId(s))) throw corrupt();
  if (!Array.isArray(value.allowedSkillIds) || value.allowedSkillIds.some(s => !isValidSkillId(s))) throw corrupt();
  if (value.disclosure !== 'auto' && value.disclosure !== 'inline' && value.disclosure !== 'search_only') {
    throw corrupt();
  }
  if (
    value.catalogBudgetTokens !== null
    && (typeof value.catalogBudgetTokens !== 'number' || !Number.isSafeInteger(value.catalogBudgetTokens) || value.catalogBudgetTokens < 1)
  ) {
    throw corrupt();
  }
  for (const sid of value.defaultSkills as string[]) {
    if (!Object.hasOwn(skills, sid)) throw corrupt();
  }
  for (const sid of value.allowedSkillIds as string[]) {
    if (!Object.hasOwn(skills, sid)) throw corrupt();
  }
  return {
    defaultSkills: [...(value.defaultSkills as string[])],
    allowedSkillIds: [...(value.allowedSkillIds as string[])],
    disclosure: value.disclosure,
    catalogBudgetTokens: value.catalogBudgetTokens as number | null,
  };
}

/** Load and strictly verify a session's lightweight `skills.json` v2 manifest + referenced volume CAS blobs.
 *  NEVER rescans `HostSurface.skills` or external directories on cold open; throws `503 corrupt-session` on ANY corruption. */
export function loadSkillSnapshot(
  dataDir: string,
  journalPath: string,
  snapshotPath?: string,
): LoadedSkillSnapshot {
  const target = snapshotFilePath(journalPath, snapshotPath);
  let st;
  try {
    st = lstatSync(target);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
      return emptySkillSnapshot(dataDir);
    }
    throw corrupt();
  }
  if (st.isSymbolicLink() || !st.isFile()) {
    throw corrupt();
  }

  let parsed: unknown;
  try {
    parsed = JSON.parse(readFileSync(target, 'utf8'));
  } catch {
    throw corrupt();
  }

  if (!isJsonObject(parsed) || parsed.version !== SKILL_MANIFEST_VERSION) {
    throw corrupt();
  }
  if (!isJsonObject(parsed.skills) || !isJsonObject(parsed.profiles)) {
    throw corrupt();
  }

  const skills: Record<string, SkillManifestSkillEntry> = {};
  for (const [id, rawEntry] of Object.entries(parsed.skills)) {
    const entry = parseManifestSkillEntry(id, rawEntry);
    // Verify referenced volume CAS blob exists, is not a symlink, and matches SHA-256 + byte length!
    readSkillBlob(dataDir, entry.sha256, entry.bytes);
    skills[id] = entry;
  }

  const profiles: Record<string, SkillManifestProfileEntry> = {};
  for (const [pid, rawProf] of Object.entries(parsed.profiles)) {
    if (pid.length === 0) throw corrupt();
    profiles[pid] = parseManifestProfileEntry(rawProf, skills);
  }

  return {
    dataDir,
    manifest: {
      version: 2,
      skills,
      profiles,
    },
  };
}

/** Delete ONLY the per-session `skills.json` manifest (NEVER deletes shared volume `.skill-blobs/`). */
export function removeSkillSnapshot(journalPath: string, snapshotPath?: string): void {
  const target = snapshotFilePath(journalPath, snapshotPath);
  try {
    rmSync(target, { force: true });
  } catch { /* ignore */ }
}

/** Compute the ordered `onDemandEntries` (`profileAllowed \ loadedSkills`) for one conversation from `snapshot`. */
export function onDemandSkillEntriesFor(
  snapshot: LoadedSkillSnapshot,
  profileId: string,
  loadedSkills: readonly string[],
): {
  readonly entries: readonly SkillCatalogEntry[];
  readonly disclosure: SkillDisclosurePolicy;
  readonly catalogBudgetTokens: number | null;
} {
  const profEntry = snapshot.manifest.profiles[profileId];
  if (profEntry === undefined) {
    return { entries: [], disclosure: 'auto', catalogBudgetTokens: DEFAULT_CATALOG_BUDGET_TOKENS };
  }
  const pinned = new Set(loadedSkills);
  const entries: SkillCatalogEntry[] = [];
  const sortedIds = [...profEntry.allowedSkillIds].sort(asciiCompare);
  for (const id of sortedIds) {
    if (pinned.has(id)) continue;
    const meta = snapshot.manifest.skills[id];
    if (meta === undefined) continue;
    entries.push({
      id,
      name: meta.name,
      description: meta.description,
      ...(meta.whenToUse === undefined ? {} : { whenToUse: meta.whenToUse }),
    });
  }
  return {
    entries,
    disclosure: profEntry.disclosure,
    catalogBudgetTokens: profEntry.catalogBudgetTokens,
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
