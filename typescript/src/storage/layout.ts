/** Declarative storage layout, neutral lock naming, and explicit per-session paths. */
import { existsSync, readdirSync, statSync } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import { join } from 'node:path';
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

export type StorageLockScope = 'volume' | 'session';
export type StorageLayoutMode = 'per-session-dir' | 'flat';

export type StorageOptions = {
  /** Lock granularity: `'volume'` (default, exclusive per dataDir) or `'session'` (exclusive per open session). */
  readonly lockScope?: StorageLockScope;
  /** Neutral lock filename (default `'.lock'`). Must be a safe single-segment filename. */
  readonly lockFile?: string;
  /** On-disk session directory layout: `'per-session-dir'` (default) or `'flat'`. */
  readonly layout?: StorageLayoutMode;
  /** Relative subdirectory under `dataDir` for sessions (default `'sessions'`; `''` places sessions directly in `dataDir`). */
  readonly sessionsDir?: string;
  /** Main journal filename inside each session directory for `'per-session-dir'` (default `'journal.jsonl'`). */
  readonly journalFile?: string;
};

export type ResolvedStorageOptions = {
  readonly lockScope: StorageLockScope;
  readonly lockFile: string;
  readonly layout: StorageLayoutMode;
  readonly sessionsDir: string;
  readonly journalFile: string;
};

export type SessionPaths = {
  readonly sessionId: string;
  readonly layout: StorageLayoutMode;
  readonly sessionDir: string | null;
  readonly journalPath: string;
  readonly artifactsDir: string;
  readonly responseArtifactsDir: string;
  readonly indexDir: string;
  readonly skillsPath: string;
  readonly lockDir: string;
  readonly lockFile: string;
  readonly lockPath: string;
};

export const DEFAULT_LOCK_FILE = '.lock';
export const DEFAULT_SESSIONS_DIR = 'sessions';
export const DEFAULT_JOURNAL_FILE = 'journal.jsonl';
export const SKILL_BLOBS_DIR = '.skill-blobs';

const RESERVED_PER_SESSION_NAMES = new Set(['artifacts', 'index', 'skills.json']);
const RESERVED_SKILL_BLOB_NAMES = new Set([
  SKILL_BLOBS_DIR,
  `${SKILL_BLOBS_DIR}-journal`,
  `${SKILL_BLOBS_DIR}-wal`,
  `${SKILL_BLOBS_DIR}-shm`,
]);
const RESERVED_FLAT_LOCK_SUFFIXES = ['.jsonl', '.artifacts', '.index', '.skills.json'] as const;
const WINDOWS_ILLEGAL_CHARS = /[<>:"|?*]/;
const WINDOWS_DEVICE_NAME = /^(?:con|prn|aux|nul|com[1-9]|lpt[1-9])$/i;
const SESSION_ID_COLLISION_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

function hasControlChars(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code < 0x20 || (code >= 0x7f && code <= 0x9f)) return true;
  }
  return false;
}

function isWindowsReservedDevice(segment: string): boolean {
  const dotIdx = segment.indexOf('.');
  const base = (dotIdx >= 0 ? segment.slice(0, dotIdx) : segment).trimEnd();
  return WINDOWS_DEVICE_NAME.test(base);
}

function invalidConfig(field: string, reason?: string): ServiceError {
  return new ServiceError('invalid-server-config', 400, reason === undefined ? { field } : { field, reason });
}

function validateSafeSegment(value: string, field: string): string {
  if (value.length === 0 || value === '.' || value === '..') throw invalidConfig(field);
  if (value.trim().length === 0 || value !== value.trim() || value.endsWith('.')) {
    throw invalidConfig(field);
  }
  if (
    value.includes('/')
    || value.includes('\\')
    || value.includes('\0')
    || hasControlChars(value)
    || WINDOWS_ILLEGAL_CHARS.test(value)
  ) {
    throw invalidConfig(field);
  }
  if (isWindowsReservedDevice(value)) {
    throw invalidConfig(field, 'reserved-device-name');
  }
  return value;
}

function validateSingleFilename(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0 || Buffer.byteLength(value, 'utf8') > 128) {
    throw invalidConfig(field);
  }
  return validateSafeSegment(value, field);
}

function validateRelativeSubdir(value: unknown, field: string): string {
  if (typeof value !== 'string' || Buffer.byteLength(value, 'utf8') > 256) {
    throw invalidConfig(field);
  }
  if (value.length === 0) return '';
  if (
    value.startsWith('/')
    || value.endsWith('/')
    || value.includes('\\')
    || value.includes('\0')
    || hasControlChars(value)
  ) {
    throw invalidConfig(field);
  }
  const segments = value.split('/');
  for (const segment of segments) {
    validateSafeSegment(segment, field);
  }
  return value;
}

function endsWithFlatReservedSuffix(lowered: string): boolean {
  return RESERVED_FLAT_LOCK_SUFFIXES.some(suffix => lowered.endsWith(suffix));
}

/** Validate and normalize optional declarative `storage` configuration. */
export function resolveStorageOptions(input?: StorageOptions): ResolvedStorageOptions {
  if (input === undefined) {
    return {
      lockScope: 'volume',
      lockFile: DEFAULT_LOCK_FILE,
      layout: 'per-session-dir',
      sessionsDir: DEFAULT_SESSIONS_DIR,
      journalFile: DEFAULT_JOURNAL_FILE,
    };
  }
  if (!isJsonObject(input)) {
    throw invalidConfig('storage');
  }
  const allowedStorageKeys = new Set(['lockScope', 'lockFile', 'layout', 'sessionsDir', 'journalFile']);
  const unknownFields = Object.keys(input).filter(key => !allowedStorageKeys.has(key));
  if (unknownFields.length > 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'storage', unknownFields });
  }

  const lockScope = input.lockScope ?? 'volume';
  if (lockScope !== 'volume' && lockScope !== 'session') {
    throw invalidConfig('storage.lockScope');
  }

  const layout = input.layout ?? 'per-session-dir';
  if (layout !== 'per-session-dir' && layout !== 'flat') {
    throw invalidConfig('storage.layout');
  }

  const lockFile = input.lockFile === undefined
    ? DEFAULT_LOCK_FILE
    : validateSingleFilename(input.lockFile, 'storage.lockFile');

  const sessionsDir = input.sessionsDir === undefined
    ? DEFAULT_SESSIONS_DIR
    : validateRelativeSubdir(input.sessionsDir, 'storage.sessionsDir');

  let journalFile = DEFAULT_JOURNAL_FILE;
  if (input.journalFile !== undefined) {
    const validated = validateSingleFilename(input.journalFile, 'storage.journalFile');
    if (!validated.endsWith('.jsonl') || validated.length <= '.jsonl'.length || validated.startsWith('.')) {
      throw invalidConfig('storage.journalFile');
    }
    if (layout === 'flat' && validated !== DEFAULT_JOURNAL_FILE) {
      throw invalidConfig('storage.journalFile', 'journalFile-unsupported-in-flat-layout');
    }
    journalFile = validated;
  }

  const lockLower = lockFile.toLowerCase();
  const journalLower = journalFile.toLowerCase();
  const lockSidecarsLower = new Set([
    lockLower,
    `${lockLower}-journal`,
    `${lockLower}-wal`,
    `${lockLower}-shm`,
  ]);

  // Reject collisions with volume-level `.skill-blobs` CAS directory (and SQLite sidecars) under BOTH lockScopes.
  if (sessionsDir.length > 0 && sessionsDir.split('/')[0]!.toLowerCase() === SKILL_BLOBS_DIR) {
    throw invalidConfig('storage.sessionsDir', 'reserved-name');
  }
  if (RESERVED_SKILL_BLOB_NAMES.has(lockLower) || lockSidecarsLower.has(SKILL_BLOBS_DIR)) {
    throw invalidConfig('storage.lockFile', 'reserved-name');
  }

  // Reject lockFile / journalFile collisions case-insensitively (safe on APFS/NTFS as well as ext4).
  if (layout === 'per-session-dir') {
    if (RESERVED_PER_SESSION_NAMES.has(journalLower)) {
      throw invalidConfig('storage.journalFile', 'reserved-name');
    }
    if (
      lockScope === 'session'
      && (RESERVED_PER_SESSION_NAMES.has(lockLower) || lockSidecarsLower.has(journalLower) || lockLower === journalLower)
    ) {
      throw invalidConfig('storage.lockFile', 'reserved-name');
    }
  } else {
    const flatSuffixLower = lockLower.startsWith('.') ? lockLower : `.${lockLower}`;
    if (lockScope === 'session' && endsWithFlatReservedSuffix(flatSuffixLower)) {
      throw invalidConfig('storage.lockFile', 'reserved-name');
    }
  }

  if (lockScope === 'volume') {
    if (sessionsDir.length > 0) {
      const firstSegmentLower = sessionsDir.split('/')[0]!.toLowerCase();
      if (lockSidecarsLower.has(firstSegmentLower)) {
        throw invalidConfig('storage.lockFile', 'conflicts-with-sessionsDir');
      }
    } else {
      // When sessions sit directly under dataDir (`sessionsDir === ''`), volume lockFile must not collide
      // with any valid sessionId directory/file or reserved session artifact names.
      if (
        SESSION_ID_COLLISION_SHAPE.test(lockFile)
        || RESERVED_PER_SESSION_NAMES.has(lockLower)
        || endsWithFlatReservedSuffix(lockLower)
      ) {
        throw invalidConfig('storage.lockFile', 'conflicts-with-sessions');
      }
    }
  }

  return { lockScope, lockFile, layout, sessionsDir, journalFile };
}

/** Root directory where volume-level shared CAS skill blobs are stored (`<dataDir>/.skill-blobs`). */
export function skillBlobsDirOf(dataDir: string): string {
  return join(dataDir, SKILL_BLOBS_DIR);
}

/** Root directory where sessions are stored under `dataDir`. */
export function sessionsRootOf(dataDir: string, storage: ResolvedStorageOptions): string {
  return storage.sessionsDir.length === 0 ? dataDir : join(dataDir, ...storage.sessionsDir.split('/'));
}

/** Compute all on-disk paths for a single session under the configured layout. */
export function sessionPathsOf(
  dataDir: string,
  storage: ResolvedStorageOptions,
  sessionId: string,
): SessionPaths {
  const root = sessionsRootOf(dataDir, storage);
  if (storage.layout === 'per-session-dir') {
    const sessionDir = join(root, sessionId);
    const artifactsDir = join(sessionDir, 'artifacts');
    return {
      sessionId,
      layout: 'per-session-dir',
      sessionDir,
      journalPath: join(sessionDir, storage.journalFile),
      artifactsDir,
      responseArtifactsDir: artifactsDir,
      indexDir: join(sessionDir, 'index'),
      skillsPath: join(sessionDir, 'skills.json'),
      lockDir: sessionDir,
      lockFile: storage.lockFile,
      lockPath: join(sessionDir, storage.lockFile),
    };
  }

  const flatLockFile = storage.lockFile.startsWith('.')
    ? `${sessionId}${storage.lockFile}`
    : `${sessionId}.${storage.lockFile}`;
  return {
    sessionId,
    layout: 'flat',
    sessionDir: null,
    journalPath: join(root, `${sessionId}.jsonl`),
    artifactsDir: join(root, sessionId, 'artifacts'),
    responseArtifactsDir: join(root, `${sessionId}.artifacts`),
    indexDir: join(root, `${sessionId}.index`),
    skillsPath: join(root, `${sessionId}.skills.json`),
    lockDir: root,
    lockFile: flatLockFile,
    lockPath: join(root, flatLockFile),
  };
}

/** Zero-write startup probe detecting persisted sessions belonging to the opposite storage layout. */
export function detectStorageLayoutMismatch(
  sessionsRoot: string,
  storage: ResolvedStorageOptions,
): StorageLayoutMode | null {
  if (!existsSync(sessionsRoot)) return null;
  let entries;
  try {
    entries = readdirSync(sessionsRoot, { withFileTypes: true });
  } catch {
    return null;
  }
  if (storage.layout === 'per-session-dir') {
    for (const entry of entries) {
      if (entry.name.startsWith('.')) continue;
      try {
        if (entry.isFile() && entry.name.endsWith('.jsonl') && entry.name.length > '.jsonl'.length) {
          return 'flat';
        }
      } catch {
        // Ignore transient concurrent removal during scan.
      }
    }
    return null;
  }
  for (const entry of entries) {
    if (entry.name.startsWith('.')) continue;
    try {
      if (entry.isDirectory() && statSync(join(sessionsRoot, entry.name, DEFAULT_JOURNAL_FILE)).isFile()) {
        return 'per-session-dir';
      }
    } catch {
      // Ignore non-session directories or transient concurrent removals.
    }
  }
  return null;
}

/** Enumerate stored session IDs matching `idPattern` in ascending lexicographical order. */
export function listStoredSessionIds(
  dataDir: string,
  storage: ResolvedStorageOptions,
  idPattern: RegExp,
): string[] {
  const root = sessionsRootOf(dataDir, storage);
  if (!existsSync(root)) return [];
  const entries = readdirSync(root, { withFileTypes: true });
  if (storage.layout === 'per-session-dir') {
    const ids: string[] = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || !idPattern.test(entry.name)) continue;
      const journalPath = join(root, entry.name, storage.journalFile);
      try {
        if (statSync(journalPath).isFile()) ids.push(entry.name);
      } catch {
        // Ignore directories without a committed journal file.
      }
    }
    return ids.sort();
  }

  const ids: string[] = [];
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith('.jsonl')) continue;
    const stem = entry.name.slice(0, -'.jsonl'.length);
    if (idPattern.test(stem)) ids.push(stem);
  }
  return ids.sort();
}

/** Non-blocking enumeration of stored session IDs matching `idPattern` in ascending ASCII code-point order. */
export async function listStoredSessionIdsAsync(
  dataDir: string,
  storage: ResolvedStorageOptions,
  idPattern: RegExp,
): Promise<string[]> {
  const root = sessionsRootOf(dataDir, storage);
  let entries;
  try {
    entries = await readdir(root, { withFileTypes: true });
  } catch {
    return [];
  }
  const asciiCompare = (a: string, b: string): number => (a < b ? -1 : a > b ? 1 : 0);
  if (storage.layout === 'per-session-dir') {
    const ids: string[] = [];
    for (const entry of entries) {
      if (!entry.isDirectory() || !idPattern.test(entry.name)) continue;
      const journalPath = join(root, entry.name, storage.journalFile);
      try {
        const st = await stat(journalPath);
        if (st.isFile()) ids.push(entry.name);
      } catch {
        // Ignore directories without a committed journal file or concurrently deleted dirs.
      }
    }
    return ids.sort(asciiCompare);
  }

  const ids: string[] = [];
  for (const entry of entries) {
    if (!entry.isFile() || !entry.name.endsWith('.jsonl')) continue;
    const stem = entry.name.slice(0, -'.jsonl'.length);
    if (idPattern.test(stem)) ids.push(stem);
  }
  return ids.sort(asciiCompare);
}
