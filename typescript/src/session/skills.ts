/** Discover skill files once and keep their text beside the journal.

Declaration stores the directory and whether `ids` was omitted. It does not
read the tree. A new session scans that directory before its initialization
batch, writes `<sessionId>.skills` next to the journal, and later sends
selected text from that snapshot. Open, recover and rebind only read the
snapshot. The journal, the public configuration and activity events keep ids. */
import { lstatSync, readdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import type { Dirent } from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import type { Channel } from '../definitions/channel.js';
import type { DiscoverableSkillEntry } from '../definitions/configuration.js';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

const SKILL_FILE = 'SKILL.md';
const SNAPSHOT_VERSION = 1;

/** One session's private skill text and, when discovery was declared, its frozen catalog. */
export type LoadedSkills = {
  bodies: Record<string, string>;
  entries: DiscoverableSkillEntry[];
  catalogBudgetTokens: number;
};

const EMPTY_SKILLS: LoadedSkills = { bodies: {}, entries: [], catalogBudgetTokens: 0 };

/** Ordinary `SKILL.md` files under `directory`.

    Symlinks are not followed and do not enter the catalog. A real `SKILL.md`
    in the root, a non-file of that name, or a body that is not UTF-8 rejects
    the scan. `required` lists exact directory ids; `null` opens every
    discovered id, sorted. The returned map holds only the ids the catalog
    keeps. */
export function scanSkills(directory: string, required: readonly string[] | null): { catalog: readonly string[]; bodies: Record<string, string> } {
  let info;
  try {
    info = lstatSync(directory);
  } catch (error) {
    if (codeOf(error) === 'ENOENT') throw new ServiceError('invalid-configuration');
    throw new ServiceError('storage-failed', 503);
  }
  if (info.isSymbolicLink() || !info.isDirectory()) throw new ServiceError('invalid-configuration');
  const found: Record<string, string> = {};
  try {
    collect(directory, directory, found);
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('storage-failed', 503);
  }
  if (required === null) return { catalog: Object.keys(found).sort(), bodies: found };
  if (required.some(item => found[item] === undefined)) throw new ServiceError('invalid-configuration');
  const bodies: Record<string, string> = {};
  for (const item of required) bodies[item] = found[item]!;
  return { catalog: [...required], bodies };
}

/** Private snapshot file that sits beside one session journal. */
export function snapshotPath(journalPath: string): string {
  const name = journalPath.slice(journalPath.lastIndexOf(sep) + 1);
  const stem = name.endsWith('.jsonl') ? name.slice(0, -'.jsonl'.length) : name;
  return join(dirname(journalPath), `${stem}.skills`);
}

/** Atomically replace the session snapshot. The journal is not touched. */
export function writeSnapshot(journalPath: string, bodies: Readonly<Record<string, string>>): void {
  writeSnapshotValue(journalPath, bodies);
}

/** Atomically replace the snapshot with one JSON value. The journal is not touched. */
function writeSnapshotValue(journalPath: string, value: unknown): void {
  const target = snapshotPath(journalPath);
  const temporary = `${target}.tmp`;
  try {
    writeFileSync(temporary, JSON.stringify(value), 'utf8');
    renameSync(temporary, target);
  } catch {
    try {
      unlinkSync(temporary);
    } catch {
      // The temporary file is only an artifact of the failed replace.
    }
    throw new ServiceError('storage-failed', 503);
  }
}

/** Load a snapshot written for this journal. Absence means no skills.

    A map of id to body is an old snapshot: discovery stays off. A versioned
    catalog must carry its metadata, bodies and budget; a missing piece is
    `corrupt-session` and is not repaired from the deployment directory. */
export function loadSnapshot(journalPath: string): LoadedSkills {
  const target = snapshotPath(journalPath);
  let raw: Buffer;
  try {
    raw = readFileSync(target);
  } catch (error) {
    if (codeOf(error) === 'ENOENT') return { ...EMPTY_SKILLS, bodies: {} };
    throw new ServiceError('storage-failed', 503);
  }
  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(raw);
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
  if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
  if (Object.values(value).every(item => typeof item === 'string')) {
    const bodies: Record<string, string> = {};
    for (const [key, item] of Object.entries(value)) bodies[key] = item as string;
    return { bodies, entries: [], catalogBudgetTokens: 0 };
  }
  return parseCatalog(value);
}

const CATALOG_KEYS = ['version', 'catalogBudgetTokens', 'bodies', 'discoverable'];

/** A versioned catalog. Anything short of the frozen identity is damage. */
function parseCatalog(value: Record<string, unknown>): LoadedSkills {
  if (Object.keys(value).some(key => !CATALOG_KEYS.includes(key))) throw new ServiceError('corrupt-session', 503);
  if (value.version !== SNAPSHOT_VERSION) throw new ServiceError('corrupt-session', 503);
  const budget = value.catalogBudgetTokens;
  if (typeof budget !== 'number' || !Number.isSafeInteger(budget) || budget < 1) throw new ServiceError('corrupt-session', 503);
  if (!isJsonObject(value.bodies)) throw new ServiceError('corrupt-session', 503);
  const bodies: Record<string, string> = {};
  for (const [key, item] of Object.entries(value.bodies)) {
    if (typeof item !== 'string') throw new ServiceError('corrupt-session', 503);
    bodies[key] = item;
  }
  if (!Array.isArray(value.discoverable)) throw new ServiceError('corrupt-session', 503);
  const entries: DiscoverableSkillEntry[] = [];
  const seen = new Set<string>();
  for (const item of value.discoverable) {
    if (!isJsonObject(item) || Object.keys(item).length !== 3) throw new ServiceError('corrupt-session', 503);
    if (typeof item.id !== 'string' || item.id === '' || typeof item.description !== 'string' || item.description === '' || typeof item.whenToUse !== 'string' || item.whenToUse === '') {
      throw new ServiceError('corrupt-session', 503);
    }
    if (seen.has(item.id) || typeof bodies[item.id] !== 'string') throw new ServiceError('corrupt-session', 503);
    seen.add(item.id);
    entries.push({ id: item.id, description: item.description, whenToUse: item.whenToUse });
  }
  return { bodies, entries, catalogBudgetTokens: budget };
}

/** Drop the private snapshot. A missing file is already gone. */
export function removeSnapshot(journalPath: string): void {
  try {
    unlinkSync(snapshotPath(journalPath));
  } catch (error) {
    if (codeOf(error) === 'ENOENT') return;
    throw new ServiceError('storage-failed', 503);
  }
}

/** Scan once into the initialization record, then write the snapshot.

    The session record keeps ids only. Omitting knowledge `ids` opens every
    discovered id; a declared list is not expanded. Discoverable entries share
    that scan when knowledge has a directory, and otherwise use their own.
    Failure happens before the init batch. A declared id with no file fails
    the whole session. */
export function captureSkills(channel: Channel, record: Record<string, unknown>, journalPath: string): void {
  const entries = channel.discoverableEntries;
  const knowledgeDirectory = channel.knowledgeDirectory;
  const hasKnowledge = typeof knowledgeDirectory === 'string' && knowledgeDirectory !== '';
  if (!hasKnowledge && entries === undefined) return;
  const directory = hasKnowledge ? knowledgeDirectory : channel.discoverableDirectory;
  if (typeof directory !== 'string' || directory === '') throw new ServiceError('invalid-configuration');
  const configuration = record.configuration;
  if (!isJsonObject(configuration)) throw new ServiceError('invalid-configuration');
  const scanned = scanSkills(directory, null);
  const bodies: Record<string, string> = {};
  if (hasKnowledge) {
    const required = channel.knowledgeIds === undefined ? null : channel.knowledgeIds;
    const ids = required === null ? scanned.catalog : required;
    if (required === null) {
      const options = configuration.options;
      if (!isJsonObject(options)) throw new ServiceError('invalid-configuration');
      options.knowledge = [...scanned.catalog];
    }
    for (const id of ids) {
      const body = scanned.bodies[id];
      if (body === undefined) throw new ServiceError('invalid-configuration');
      bodies[id] = body;
    }
  }
  if (entries !== undefined) {
    for (const entry of entries) {
      const body = scanned.bodies[entry.id];
      if (body === undefined) throw new ServiceError('invalid-configuration');
      bodies[entry.id] = body;
    }
  }
  if (entries !== undefined && entries.length > 0) {
    writeSnapshotValue(journalPath, {
      version: SNAPSHOT_VERSION,
      catalogBudgetTokens: channel.catalogBudgetTokens ?? 512,
      bodies,
      discoverable: entries.map(entry => ({ id: entry.id, description: entry.description, whenToUse: entry.whenToUse })),
    });
    return;
  }
  writeSnapshot(journalPath, bodies);
}

/** Walk one real directory. Symlinks and non-skill files are skipped. */
function collect(root: string, directory: string, found: Record<string, string>): void {
  let entries: Dirent[];
  try {
    entries = readdirSync(directory, { withFileTypes: true });
  } catch {
    throw new ServiceError('storage-failed', 503);
  }
  for (const entry of entries) {
    if (entry.isSymbolicLink()) continue;
    const path = join(directory, entry.name);
    if (entry.name === SKILL_FILE) {
      readSkill(root, path, found);
      continue;
    }
    if (entry.isDirectory()) collect(root, path, found);
  }
}

/** Accept one ordinary UTF-8 skill file and key it by its directory. */
function readSkill(root: string, filePath: string, found: Record<string, string>): void {
  let info;
  try {
    info = lstatSync(filePath);
  } catch {
    throw new ServiceError('storage-failed', 503);
  }
  if (!info.isFile() || info.isSymbolicLink()) throw new ServiceError('invalid-configuration');
  const parent = dirname(filePath);
  if (relative(root, parent) === '') throw new ServiceError('invalid-configuration');
  let raw: Buffer;
  try {
    raw = readFileSync(filePath);
  } catch {
    throw new ServiceError('storage-failed', 503);
  }
  let text: string;
  try {
    text = new TextDecoder('utf-8', { fatal: true }).decode(raw);
  } catch {
    throw new ServiceError('invalid-configuration');
  }
  const id = relative(root, parent).split(sep).join('/');
  found[id] = text;
}

function codeOf(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) return undefined;
  return typeof error.code === 'string' ? error.code : undefined;
}
