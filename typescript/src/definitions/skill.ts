/** Unified Agent Skills declarations, ASCII SKILL_ID / SKILL_PATTERN validators, and discovery DTOs (Layer 1). */
import { createHash } from 'node:crypto';
import { ServiceError } from '../errors/serviceError.js';
import { canPersist, clone, isJsonObject } from '../util/json.js';

export const MAX_SKILL_ID_BYTES = 128;
export const MAX_SKILL_ID_SEGMENTS = 8;
export const MAX_SKILL_BODY_BYTES = 2 * 1024 * 1024;
export const DEFAULT_CATALOG_BUDGET_TOKENS = 2048;
export const SKILL_INLINE_RECEIPT_BYTES = 32 * 1024;

/** Each segment of an ASCII `SKILL_ID`: starts with ASCII alnum, followed by 0..63 `[A-Za-z0-9_.-]`. */
export const SKILL_ID_SEGMENT = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;

export type SkillResourceKind = 'script' | 'reference' | 'asset' | 'other';

export type SkillResourceEntry = {
  readonly path: string;
  readonly kind: SkillResourceKind;
  readonly bytes: number;
};

/** Pure data skill definition accepted by `AgentServerOptions.skills` and `updateSurface({ skills })`. */
export type SkillDefinition = {
  readonly id: string;
  readonly name?: string;
  readonly description: string;
  readonly whenToUse?: string;
  readonly body: string;
  readonly license?: string;
  readonly compatibility?: string;
  readonly metadata?: Readonly<Record<string, string>>;
  readonly allowedTools?: readonly string[];
  readonly resources?: readonly SkillResourceEntry[];
};

/** Pure parsed result of `parseSkillMarkdown(raw, options?)` (no disk metadata). */
export type ParsedSkill = {
  readonly name?: string;
  readonly description: string;
  readonly whenToUse?: string;
  readonly body: string;
  readonly license?: string;
  readonly compatibility?: string;
  readonly metadata?: Readonly<Record<string, string>>;
  readonly allowedTools?: readonly string[];
};

/** Disk-discovered skill returned by `parseSkillDir` and `discoverSkills`.
 *  Host-only path fields (`rootDir`, `skillDir`, `filePath`, `sha256`, `resourcesTruncated`) are stripped
 *  automatically when passed to `AgentServerOptions.skills` / `updateSurface({ skills })`. */
export type DiscoveredSkill = SkillDefinition & {
  readonly name: string;
  readonly sha256: string;
  readonly resources: readonly SkillResourceEntry[];
  readonly resourcesTruncated: boolean;
  readonly rootDir: string;
  readonly skillDir: string;
  readonly filePath: string;
};

/** Read-only server skill summary returned by `server.listSkills(filter?)` (no body, zero host paths). */
export type SkillSummary = {
  readonly id: string;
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

export type SkillDiscoverySeverity = 'warning' | 'error';

export type SkillDiscoveryDiagnostic = {
  readonly severity: SkillDiscoverySeverity;
  readonly code: string;
  readonly message: string;
  readonly path?: string;
  readonly skillId?: string;
};

export type SkillValidationMode = 'lenient' | 'strict';
export type SkillIdStrategy = 'relative-path' | 'name';
export type SkillDuplicateStrategy = 'first-wins' | 'last-wins' | 'error';
export type SkillDisclosurePolicy = 'auto' | 'inline' | 'search_only';

export type ParseSkillMarkdownOptions = {
  readonly validation?: SkillValidationMode;
  readonly dirName?: string;
  readonly path?: string;
};

export type ParseSkillDirOptions = {
  readonly validation?: SkillValidationMode;
  readonly id?: string;
  readonly rootDir?: string;
  readonly maxResourcesPerSkill?: number;
};

export type DiscoverSkillsOptions = {
  readonly validation?: SkillValidationMode;
  readonly idStrategy?: SkillIdStrategy;
  readonly idPrefix?: string;
  readonly onDuplicate?: SkillDuplicateStrategy;
  readonly maxDepth?: number;
  readonly maxDirectories?: number;
  readonly maxResourcesPerSkill?: number;
  readonly ignoreDirs?: readonly string[];
};

export type ParseSkillMarkdownResult = {
  readonly skill: ParsedSkill | null;
  readonly diagnostics: readonly SkillDiscoveryDiagnostic[];
};

export type ParseSkillDirResult = {
  readonly skill: DiscoveredSkill | null;
  readonly diagnostics: readonly SkillDiscoveryDiagnostic[];
};

export type DiscoverSkillsResult = {
  readonly skills: readonly DiscoveredSkill[];
  readonly diagnostics: readonly SkillDiscoveryDiagnostic[];
};

export type ListSkillsFilter = {
  readonly prefix?: string;
};

/** Validated immutable server-side skill record with computed `sha256` and UTF-8 `bytes` (zero host paths). */
export type NormalizedSkill = {
  readonly id: string;
  readonly name: string;
  readonly description: string;
  readonly whenToUse?: string;
  readonly body: string;
  readonly sha256: string;
  readonly bytes: number;
  readonly license?: string;
  readonly compatibility?: string;
  readonly metadata?: Readonly<Record<string, string>>;
  readonly allowedTools?: readonly string[];
  readonly resources?: readonly SkillResourceEntry[];
};

const RESOURCE_KINDS: readonly SkillResourceKind[] = ['script', 'reference', 'asset', 'other'];

const ALLOWED_SKILL_DEF_KEYS = new Set([
  'id',
  'name',
  'description',
  'whenToUse',
  'body',
  'license',
  'compatibility',
  'metadata',
  'allowedTools',
  'resources',
  // Host-only fields from `DiscoveredSkill` that are silently stripped on server registration:
  'rootDir',
  'skillDir',
  'filePath',
  'sha256',
  'resourcesTruncated',
]);

function hasControlChars(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code < 0x20 || (code >= 0x7f && code <= 0x9f)) return true;
  }
  return false;
}

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Validate unified cross-language ASCII `SKILL_ID` (1..=8 segments, <= 128 UTF-8 bytes, safe namespace `/`). */
export function isValidSkillId(value: unknown): value is string {
  if (typeof value !== 'string' || value.length === 0) return false;
  if (Buffer.byteLength(value, 'utf8') > MAX_SKILL_ID_BYTES) return false;
  if (
    value.startsWith('/')
    || value.endsWith('/')
    || value.includes('//')
    || value.includes('\\')
    || value.includes('*')
    || value.includes('\0')
    || hasControlChars(value)
  ) {
    return false;
  }
  const segments = value.split('/');
  if (segments.length < 1 || segments.length > MAX_SKILL_ID_SEGMENTS) return false;
  for (const segment of segments) {
    if (segment === '.' || segment === '..' || !SKILL_ID_SEGMENT.test(segment)) {
      return false;
    }
  }
  return true;
}

/** Validate `SKILL_PATTERN` (`*`, exact `SKILL_ID`, or single trailing `*` like `domain/*` or `domain-*`). */
export function isValidSkillPattern(value: unknown): value is string {
  if (typeof value !== 'string' || value.length === 0) return false;
  if (value === '*') return true;
  const starIdx = value.indexOf('*');
  if (starIdx < 0) return isValidSkillId(value);
  if (starIdx !== value.length - 1) return false;
  const prefix = value.slice(0, -1);
  if (prefix.length === 0 || Buffer.byteLength(prefix, 'utf8') > MAX_SKILL_ID_BYTES) return false;
  if (prefix.endsWith('/')) {
    return isValidSkillId(prefix.slice(0, -1));
  }
  return isValidSkillId(prefix);
}

/** Test whether `skillId` matches one validated `SKILL_PATTERN`. */
export function matchesSkillPattern(skillId: string, pattern: string): boolean {
  if (pattern === '*') return true;
  if (pattern.endsWith('*')) return skillId.startsWith(pattern.slice(0, -1));
  return skillId === pattern;
}

/** Validate a relative POSIX resource path inside a skill directory (no leading/trailing `/`, `..`, `\`, or control chars). */
export function isValidSkillResourcePath(value: unknown): value is string {
  if (typeof value !== 'string' || value.length === 0 || Buffer.byteLength(value, 'utf8') > 512) return false;
  if (
    value.startsWith('/')
    || value.endsWith('/')
    || value.includes('//')
    || value.includes('\\')
    || value.includes('\0')
    || hasControlChars(value)
    || !canPersist(value)
  ) {
    return false;
  }
  const segments = value.split('/');
  for (const segment of segments) {
    if (segment.length === 0 || segment === '.' || segment === '..') return false;
  }
  return true;
}

/** Validate a `listSkills` / `search_skills` prefix filter (rejects leading `/`, `..`, `\`, `\0`, control chars). */
export function isValidSkillPrefixFilter(value: unknown): value is string {
  if (typeof value !== 'string' || value.length === 0 || Buffer.byteLength(value, 'utf8') > MAX_SKILL_ID_BYTES) {
    return false;
  }
  if (
    value.startsWith('/')
    || value.includes('//')
    || value.includes('\\')
    || value.includes('\0')
    || hasControlChars(value)
  ) {
    return false;
  }
  const segments = value.split('/');
  for (const segment of segments) {
    if (segment === '.' || segment === '..') return false;
  }
  return true;
}

/** Validate, normalize, and strip host-only disk paths from one `SkillDefinition` (or `DiscoveredSkill`). */
export function normalizeSkillDefinition(raw: unknown): NormalizedSkill {
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-skill', 400);
  }
  for (const key of Object.keys(raw)) {
    if (!ALLOWED_SKILL_DEF_KEYS.has(key)) {
      throw new ServiceError('invalid-skill', 400, { field: key });
    }
  }
  if (!isValidSkillId(raw.id)) {
    throw new ServiceError('invalid-skill', 400, { field: 'id', id: raw.id });
  }
  const id = raw.id;

  let name: string;
  if (raw.name === undefined) {
    name = id.split('/').at(-1)!;
  } else {
    if (typeof raw.name !== 'string' || raw.name.trim().length === 0 || !canPersist(raw.name)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'name' });
    }
    name = raw.name.trim();
  }

  if (typeof raw.description !== 'string' || raw.description.trim().length === 0 || !canPersist(raw.description)) {
    throw new ServiceError('invalid-skill', 400, { id, field: 'description' });
  }
  const description = raw.description.trim();

  let whenToUse: string | undefined;
  if (raw.whenToUse !== undefined) {
    if (typeof raw.whenToUse !== 'string' || !canPersist(raw.whenToUse)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'whenToUse' });
    }
    const trimmed = raw.whenToUse.trim();
    if (trimmed.length > 0) whenToUse = trimmed;
  }

  if (typeof raw.body !== 'string' || raw.body.trim().length === 0 || !canPersist(raw.body)) {
    throw new ServiceError('invalid-skill', 400, { id, field: 'body' });
  }
  const body = raw.body;
  const bytes = Buffer.byteLength(body, 'utf8');
  if (bytes > MAX_SKILL_BODY_BYTES) {
    throw new ServiceError('invalid-skill', 400, { id, field: 'body', maxBytes: MAX_SKILL_BODY_BYTES });
  }

  let license: string | undefined;
  if (raw.license !== undefined) {
    if (typeof raw.license !== 'string' || !canPersist(raw.license)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'license' });
    }
    const trimmed = raw.license.trim();
    if (trimmed.length > 0) license = trimmed;
  }

  let compatibility: string | undefined;
  if (raw.compatibility !== undefined) {
    if (typeof raw.compatibility !== 'string' || !canPersist(raw.compatibility)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'compatibility' });
    }
    const trimmed = raw.compatibility.trim();
    if (trimmed.length > 0) compatibility = trimmed;
  }

  let metadata: Record<string, string> | undefined;
  if (raw.metadata !== undefined) {
    if (!isJsonObject(raw.metadata)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'metadata' });
    }
    const entries: Record<string, string> = {};
    const keys = Object.keys(raw.metadata).sort(asciiCompare);
    for (const k of keys) {
      const v = raw.metadata[k];
      if (typeof v !== 'string' || !canPersist(k) || !canPersist(v)) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'metadata', key: k });
      }
      entries[k] = v;
    }
    if (keys.length > 0) metadata = entries;
  }

  let allowedTools: string[] | undefined;
  if (raw.allowedTools !== undefined) {
    if (!Array.isArray(raw.allowedTools)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'allowedTools' });
    }
    const items: string[] = [];
    for (const item of raw.allowedTools) {
      if (typeof item !== 'string' || item.trim().length === 0 || !canPersist(item)) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'allowedTools' });
      }
      items.push(item.trim());
    }
    if (items.length > 0) allowedTools = items;
  }

  let resources: SkillResourceEntry[] | undefined;
  if (raw.resources !== undefined) {
    if (!Array.isArray(raw.resources)) {
      throw new ServiceError('invalid-skill', 400, { id, field: 'resources' });
    }
    const seenPaths = new Set<string>();
    const list: SkillResourceEntry[] = [];
    for (const item of raw.resources) {
      if (!isJsonObject(item)) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'resources' });
      }
      for (const rk of Object.keys(item)) {
        if (rk !== 'path' && rk !== 'kind' && rk !== 'bytes') {
          throw new ServiceError('invalid-skill', 400, { id, field: 'resources' });
        }
      }
      if (!isValidSkillResourcePath(item.path) || seenPaths.has(item.path)) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'resources', path: item.path });
      }
      if (typeof item.kind !== 'string' || !(RESOURCE_KINDS as readonly string[]).includes(item.kind)) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'resources', kind: item.kind });
      }
      if (typeof item.bytes !== 'number' || !Number.isSafeInteger(item.bytes) || item.bytes < 0) {
        throw new ServiceError('invalid-skill', 400, { id, field: 'resources', bytes: item.bytes });
      }
      seenPaths.add(item.path);
      list.push({ path: item.path, kind: item.kind as SkillResourceKind, bytes: item.bytes });
    }
    list.sort((a, b) => asciiCompare(a.path, b.path));
    if (list.length > 0) resources = list;
  }

  const sha256 = createHash('sha256').update(body, 'utf8').digest('hex');

  return clone({
    id,
    name,
    description,
    ...(whenToUse === undefined ? {} : { whenToUse }),
    body,
    sha256,
    bytes,
    ...(license === undefined ? {} : { license }),
    ...(compatibility === undefined ? {} : { compatibility }),
    ...(metadata === undefined ? {} : { metadata }),
    ...(allowedTools === undefined ? {} : { allowedTools }),
    ...(resources === undefined ? {} : { resources }),
  });
}

/** Project a server-side `NormalizedSkill` to its public `SkillSummary` (omits `body`, zero host paths). */
export function skillSummaryOf(skill: NormalizedSkill): SkillSummary {
  return clone({
    id: skill.id,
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
