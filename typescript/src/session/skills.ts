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
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

const SKILL_FILE = 'SKILL.md';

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
  const target = snapshotPath(journalPath);
  const temporary = `${target}.tmp`;
  try {
    writeFileSync(temporary, JSON.stringify(bodies), 'utf8');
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

/** Load a snapshot written for this journal. Absence means no skills. */
export function loadSnapshot(journalPath: string): Record<string, string> {
  const target = snapshotPath(journalPath);
  let raw: Buffer;
  try {
    raw = readFileSync(target);
  } catch (error) {
    if (codeOf(error) === 'ENOENT') return {};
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
  const snapshot: Record<string, string> = {};
  for (const [key, item] of Object.entries(value)) {
    if (typeof item !== 'string') throw new ServiceError('corrupt-session', 503);
    snapshot[key] = item;
  }
  return snapshot;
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

    The session record keeps ids only. Omitting `ids` opens every discovered
    id; a declared list is not expanded. Failure happens before the init batch. */
export function captureSkills(channel: Channel, record: Record<string, unknown>, journalPath: string): void {
  const directory = channel.knowledgeDirectory;
  if (typeof directory !== 'string' || directory === '') return;
  const configuration = record.configuration;
  if (!isJsonObject(configuration)) return;
  const required = channel.knowledgeIds === undefined ? null : channel.knowledgeIds;
  const scanned = scanSkills(directory, required);
  if (required === null) {
    const options = configuration.options;
    if (!isJsonObject(options)) throw new ServiceError('invalid-configuration');
    options.knowledge = [...scanned.catalog];
  }
  writeSnapshot(journalPath, scanned.bodies);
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
