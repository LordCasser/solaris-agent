/** Unified zero-dependency in-memory `SkillLoader` with debounced `lstat` directory/resource watcher and L3 `SkillSurfaceSink` (Layer 3). */
import { createHash } from 'node:crypto';
import { lstatSync, readdirSync } from 'node:fs';
import { lstat, readdir } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import {
  isValidSkillId,
  isValidSkillPrefixFilter,
  normalizeSkillDefinition,
  skillSummaryOf,
  type DiscoveredSkill,
  type DiscoverSkillsOptions,
  type ListSkillsFilter,
  type NormalizedSkill,
  type SkillDefinition,
  type SkillDiscoveryDiagnostic,
  type SkillDuplicateStrategy,
  type SkillSummary,
  type SkillValidationMode,
} from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';
import { canonicalJson, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { runDetachedFromCommitLock } from './concurrency.js';
import { discoverSkills } from './skillParser.js';
import { surfaceSkillCanonical } from './snapshot.js';

const DEFAULT_POLL_INTERVAL_MS = 1000;
const MIN_POLL_INTERVAL_MS = 50;
const DEFAULT_DEBOUNCE_MS = 150;
const DEFAULT_MAX_DEPTH = 6;
const DEFAULT_MAX_DIRECTORIES = 2000;
const DEFAULT_MAX_RESOURCES_PER_SKILL = 128;
const DEFAULT_IGNORE_DIRS = ['.git', 'node_modules', '__pycache__', '.venv', 'target'] as const;

const LOADER_OPTION_KEYS = [
  'roots',
  'staticSkills',
  'transform',
  'discoverOptions',
  'watch',
  'onReload',
] as const;

const DISCOVER_OPTION_KEYS = [
  'validation',
  'idStrategy',
  'idPrefix',
  'onDuplicate',
  'maxDepth',
  'maxDirectories',
  'maxResourcesPerSkill',
  'ignoreDirs',
] as const;

const WATCH_OPTION_KEYS = ['enabled', 'pollIntervalMs', 'debounceMs'] as const;

export type SkillWatchOptions = {
  readonly enabled?: boolean;
  readonly pollIntervalMs?: number;
  readonly debounceMs?: number;
};

export type SkillReloadResult = {
  readonly changed: boolean;
  readonly generation?: number;
  readonly added: readonly string[];
  readonly updated: readonly string[];
  readonly removed: readonly string[];
  readonly diagnostics: readonly SkillDiscoveryDiagnostic[];
};

export type SkillReloadEvent = SkillReloadResult & {
  readonly error?: unknown;
};

export type SkillLoaderOptions = {
  readonly roots: readonly string[];
  readonly staticSkills?: readonly SkillDefinition[];
  readonly transform?: (
    discovered: readonly DiscoveredSkill[],
    diagnostics: readonly SkillDiscoveryDiagnostic[],
  ) => readonly SkillDefinition[];
  readonly discoverOptions?: DiscoverSkillsOptions;
  readonly watch?: SkillWatchOptions;
  readonly onReload?: (event: SkillReloadEvent) => void;
};

/** L3 abstract surface sink registered by L5 `AgentServer` (keeps strict L3->L5 zero upward imports). */
export type SkillSurfaceSink = {
  assertNotReentrant?(): void;
  applySkills(
    skills: readonly NormalizedSkill[],
  ): Promise<{ readonly changed: boolean; readonly generation: number }>;
};

export type SkillLoader = {
  skills(filter?: ListSkillsFilter): SkillSummary[];
  get(id: string): SkillDefinition | null;
  snapshot(): SkillDefinition[];
  diagnostics(): SkillDiscoveryDiagnostic[];
  reload(): Promise<SkillReloadResult>;
  close(): Promise<void>;
};

/** Internal 1-to-1 binding control bridge used ONLY by L5 `AgentServer` (not exported from package index). */
export type SkillLoaderControl = {
  assertBindable(): void;
  bind(sink: SkillSurfaceSink): readonly NormalizedSkill[];
  unbindAndDrain(sink: SkillSurfaceSink): Promise<void>;
};

const loaderControls = new WeakMap<SkillLoader, SkillLoaderControl>();

/** Obtain the internal binding control bridge for a `SkillLoader` instance (validates genuine loader). */
export function getSkillLoaderControl(loader: SkillLoader): SkillLoaderControl {
  const ctrl = loaderControls.get(loader);
  if (ctrl === undefined) {
    throw new ServiceError('invalid-server-config', 400, { field: 'skillLoader' });
  }
  return ctrl;
}

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function toPublicSkillDefinition(skill: NormalizedSkill): SkillDefinition {
  return clone({
    id: skill.id,
    name: skill.name,
    description: skill.description,
    ...(skill.whenToUse === undefined ? {} : { whenToUse: skill.whenToUse }),
    body: skill.body,
    ...(skill.license === undefined ? {} : { license: skill.license }),
    ...(skill.compatibility === undefined ? {} : { compatibility: skill.compatibility }),
    ...(skill.metadata === undefined ? {} : { metadata: skill.metadata }),
    ...(skill.allowedTools === undefined ? {} : { allowedTools: skill.allowedTools }),
    ...(skill.resources === undefined ? {} : { resources: skill.resources }),
  });
}

type FingerprintParams = {
  readonly roots: readonly string[];
  readonly ignoreSet: ReadonlySet<string>;
  readonly maxDepth: number;
  readonly maxDirectories: number;
  readonly maxResourcesPerSkill: number;
};

/** Synchronous bounded `lstat` fingerprint over roots, `SKILL.md`, and bundled resources (zero symlink traversal). */
function computeRootsFingerprintSync(params: FingerprintParams): string {
  const { roots, ignoreSet, maxDepth, maxDirectories, maxResourcesPerSkill } = params;
  const hash = createHash('sha256');
  let visitedDirs = 0;

  const hashResourcesSync = (skillDir: string): void => {
    const items: Array<{ readonly rel: string; readonly size: bigint; readonly mtimeNs: bigint }> = [];
    const walkRes = (absDir: string, relParts: readonly string[]): void => {
      let entries: string[];
      try {
        entries = readdirSync(absDir).sort(asciiCompare);
      } catch {
        hash.update(`RE:${relParts.join('/')}\n`);
        return;
      }
      for (const entry of entries) {
        if (relParts.length === 0 && entry === 'SKILL.md') continue;
        const fullPath = join(absDir, entry);
        let st;
        try {
          st = lstatSync(fullPath, { bigint: true });
        } catch {
          hash.update(`RS:${[...relParts, entry].join('/')}\n`);
          continue;
        }
        if (st.isSymbolicLink()) continue;
        if (st.isDirectory()) {
          if (ignoreSet.has(entry)) continue;
          if (relParts.length + 1 > maxDepth) continue;
          if (visitedDirs >= maxDirectories) return;
          visitedDirs += 1;
          walkRes(fullPath, [...relParts, entry]);
          continue;
        }
        if (st.isFile()) {
          items.push({
            rel: [...relParts, entry].join('/'),
            size: st.size,
            mtimeNs: st.mtimeNs,
          });
        }
      }
    };
    walkRes(skillDir, []);
    items.sort((a, b) => asciiCompare(a.rel, b.rel));
    const capped = items.length > maxResourcesPerSkill ? items.slice(0, maxResourcesPerSkill) : items;
    hash.update(`RC:${items.length}:${capped.length}\n`);
    for (const item of capped) {
      hash.update(`F:${item.rel}:${item.size.toString()}:${item.mtimeNs.toString()}\n`);
    }
  };

  for (let rootIdx = 0; rootIdx < roots.length; rootIdx += 1) {
    const resolvedRoot = resolve(roots[rootIdx]!);
    hash.update(`R:${rootIdx}:${resolvedRoot}\n`);
    let rootStat;
    try {
      rootStat = lstatSync(resolvedRoot, { bigint: true });
    } catch {
      hash.update('MISSING\n');
      continue;
    }
    if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
      hash.update('NOTDIR\n');
      continue;
    }
    const walk = (absDir: string, relParts: readonly string[], depth: number): void => {
      let entries: string[];
      try {
        entries = readdirSync(absDir).sort(asciiCompare);
      } catch {
        hash.update(`DE:${relParts.join('/')}\n`);
        return;
      }
      hash.update(`D:${relParts.join('/')}:${entries.join('\0')}\n`);
      for (const entry of entries) {
        const childPath = join(absDir, entry);
        let st;
        try {
          st = lstatSync(childPath, { bigint: true });
        } catch {
          continue;
        }
        if (st.isSymbolicLink() || !st.isDirectory()) continue;
        if (ignoreSet.has(entry)) continue;
        const nextDepth = depth + 1;
        if (nextDepth > maxDepth) continue;
        if (visitedDirs >= maxDirectories) return;
        visitedDirs += 1;

        let subEntries: string[];
        try {
          subEntries = readdirSync(childPath).sort(asciiCompare);
        } catch {
          hash.update(`DE:${[...relParts, entry].join('/')}\n`);
          continue;
        }
        const nextRelParts = [...relParts, entry];
        if (subEntries.includes('SKILL.md')) {
          const skillFile = join(childPath, 'SKILL.md');
          try {
            const fst = lstatSync(skillFile, { bigint: true });
            if (!fst.isSymbolicLink() && fst.isFile()) {
              hash.update(`S:${nextRelParts.join('/')}:${fst.size.toString()}:${fst.mtimeNs.toString()}\n`);
            } else {
              hash.update(`SX:${nextRelParts.join('/')}\n`);
            }
          } catch {
            hash.update(`SM:${nextRelParts.join('/')}\n`);
          }
          hashResourcesSync(childPath);
          continue;
        }
        walk(childPath, nextRelParts, nextDepth);
      }
    };
    walk(resolvedRoot, [], 0);
  }
  return hash.digest('hex');
}

/** Non-blocking bounded `lstat` fingerprint over roots, `SKILL.md`, and bundled resources (zero symlink traversal). */
async function computeRootsFingerprintAsync(params: FingerprintParams): Promise<string> {
  const { roots, ignoreSet, maxDepth, maxDirectories, maxResourcesPerSkill } = params;
  const hash = createHash('sha256');
  let visitedDirs = 0;

  const hashResourcesAsync = async (skillDir: string): Promise<void> => {
    const items: Array<{ readonly rel: string; readonly size: bigint; readonly mtimeNs: bigint }> = [];
    const walkRes = async (absDir: string, relParts: readonly string[]): Promise<void> => {
      let entries: string[];
      try {
        entries = (await readdir(absDir)).sort(asciiCompare);
      } catch {
        hash.update(`RE:${relParts.join('/')}\n`);
        return;
      }
      for (const entry of entries) {
        if (relParts.length === 0 && entry === 'SKILL.md') continue;
        const fullPath = join(absDir, entry);
        let st;
        try {
          st = await lstat(fullPath, { bigint: true });
        } catch {
          hash.update(`RS:${[...relParts, entry].join('/')}\n`);
          continue;
        }
        if (st.isSymbolicLink()) continue;
        if (st.isDirectory()) {
          if (ignoreSet.has(entry)) continue;
          if (relParts.length + 1 > maxDepth) continue;
          if (visitedDirs >= maxDirectories) return;
          visitedDirs += 1;
          await walkRes(fullPath, [...relParts, entry]);
          continue;
        }
        if (st.isFile()) {
          items.push({
            rel: [...relParts, entry].join('/'),
            size: st.size,
            mtimeNs: st.mtimeNs,
          });
        }
      }
    };
    await walkRes(skillDir, []);
    items.sort((a, b) => asciiCompare(a.rel, b.rel));
    const capped = items.length > maxResourcesPerSkill ? items.slice(0, maxResourcesPerSkill) : items;
    hash.update(`RC:${items.length}:${capped.length}\n`);
    for (const item of capped) {
      hash.update(`F:${item.rel}:${item.size.toString()}:${item.mtimeNs.toString()}\n`);
    }
  };

  for (let rootIdx = 0; rootIdx < roots.length; rootIdx += 1) {
    const resolvedRoot = resolve(roots[rootIdx]!);
    hash.update(`R:${rootIdx}:${resolvedRoot}\n`);
    let rootStat;
    try {
      rootStat = await lstat(resolvedRoot, { bigint: true });
    } catch {
      hash.update('MISSING\n');
      continue;
    }
    if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
      hash.update('NOTDIR\n');
      continue;
    }
    const walk = async (absDir: string, relParts: readonly string[], depth: number): Promise<void> => {
      let entries: string[];
      try {
        entries = (await readdir(absDir)).sort(asciiCompare);
      } catch {
        hash.update(`DE:${relParts.join('/')}\n`);
        return;
      }
      hash.update(`D:${relParts.join('/')}:${entries.join('\0')}\n`);
      for (const entry of entries) {
        const childPath = join(absDir, entry);
        let st;
        try {
          st = await lstat(childPath, { bigint: true });
        } catch {
          continue;
        }
        if (st.isSymbolicLink() || !st.isDirectory()) continue;
        if (ignoreSet.has(entry)) continue;
        const nextDepth = depth + 1;
        if (nextDepth > maxDepth) continue;
        if (visitedDirs >= maxDirectories) return;
        visitedDirs += 1;

        let subEntries: string[];
        try {
          subEntries = (await readdir(childPath)).sort(asciiCompare);
        } catch {
          hash.update(`DE:${[...relParts, entry].join('/')}\n`);
          continue;
        }
        const nextRelParts = [...relParts, entry];
        if (subEntries.includes('SKILL.md')) {
          const skillFile = join(childPath, 'SKILL.md');
          try {
            const fst = await lstat(skillFile, { bigint: true });
            if (!fst.isSymbolicLink() && fst.isFile()) {
              hash.update(`S:${nextRelParts.join('/')}:${fst.size.toString()}:${fst.mtimeNs.toString()}\n`);
            } else {
              hash.update(`SX:${nextRelParts.join('/')}\n`);
            }
          } catch {
            hash.update(`SM:${nextRelParts.join('/')}\n`);
          }
          await hashResourcesAsync(childPath);
          continue;
        }
        await walk(childPath, nextRelParts, nextDepth);
      }
    };
    await walk(resolvedRoot, [], 0);
  }
  return hash.digest('hex');
}

function diffSkillMaps(
  prev: ReadonlyMap<string, NormalizedSkill>,
  next: ReadonlyMap<string, NormalizedSkill>,
): {
  readonly changed: boolean;
  readonly added: string[];
  readonly updated: string[];
  readonly removed: string[];
} {
  const added: string[] = [];
  const updated: string[] = [];
  const removed: string[] = [];

  for (const [id, nextSkill] of next) {
    const prevSkill = prev.get(id);
    if (prevSkill === undefined) {
      added.push(id);
    } else if (
      canonicalJson(surfaceSkillCanonical(prevSkill)) !== canonicalJson(surfaceSkillCanonical(nextSkill))
    ) {
      updated.push(id);
    }
  }
  for (const id of prev.keys()) {
    if (!next.has(id)) {
      removed.push(id);
    }
  }
  added.sort(asciiCompare);
  updated.sort(asciiCompare);
  removed.sort(asciiCompare);
  return {
    changed: added.length > 0 || updated.length > 0 || removed.length > 0,
    added,
    updated,
    removed,
  };
}

/** Create a unified zero-dependency in-memory `SkillLoader` with optional debounced directory/resource watching. */
export function createSkillLoader(options: SkillLoaderOptions): SkillLoader {
  if (!isJsonObject(options)) {
    throw new ServiceError('invalid-server-config', 400);
  }
  onlyKeys(options, LOADER_OPTION_KEYS, 'invalid-server-config');

  if (!Array.isArray(options.roots) || options.roots.some(r => typeof r !== 'string' || r.trim().length === 0)) {
    throw new ServiceError('invalid-server-config', 400, { field: 'roots' });
  }
  const roots = options.roots.map(r => r);

  if (options.staticSkills !== undefined && !Array.isArray(options.staticSkills)) {
    throw new ServiceError('invalid-skill', 400, { field: 'staticSkills' });
  }
  const staticSkills: readonly SkillDefinition[] = options.staticSkills === undefined
    ? []
    : options.staticSkills.map(item => toPublicSkillDefinition(normalizeSkillDefinition(item)));

  if (options.transform !== undefined && typeof options.transform !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'transform' });
  }
  const transformFn = options.transform;

  if (options.onReload !== undefined && typeof options.onReload !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'onReload' });
  }
  const onReloadFn = options.onReload;

  let discoverOpts: DiscoverSkillsOptions = {};
  if (options.discoverOptions !== undefined) {
    if (!isJsonObject(options.discoverOptions)) {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions' });
    }
    onlyKeys(options.discoverOptions, DISCOVER_OPTION_KEYS, 'invalid-server-config');
    const d = options.discoverOptions;
    if (d.validation !== undefined && d.validation !== 'lenient' && d.validation !== 'strict') {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.validation' });
    }
    if (d.idStrategy !== undefined && d.idStrategy !== 'relative-path' && d.idStrategy !== 'name') {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.idStrategy' });
    }
    if (d.idPrefix !== undefined && !isValidSkillId(d.idPrefix)) {
      throw new ServiceError('invalid-skill-id', 400, {
        field: 'discoverOptions.idPrefix',
        idPrefix: d.idPrefix,
      });
    }
    if (d.onDuplicate !== undefined && d.onDuplicate !== 'first-wins' && d.onDuplicate !== 'last-wins' && d.onDuplicate !== 'error') {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.onDuplicate' });
    }
    if (d.ignoreDirs !== undefined && (!Array.isArray(d.ignoreDirs) || d.ignoreDirs.some(x => typeof x !== 'string'))) {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.ignoreDirs' });
    }
    if (d.maxDepth !== undefined && (typeof d.maxDepth !== 'number' || !Number.isSafeInteger(d.maxDepth) || d.maxDepth < 0)) {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.maxDepth' });
    }
    if (d.maxDirectories !== undefined && (typeof d.maxDirectories !== 'number' || !Number.isSafeInteger(d.maxDirectories) || d.maxDirectories < 1)) {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.maxDirectories' });
    }
    if (
      d.maxResourcesPerSkill !== undefined
      && (typeof d.maxResourcesPerSkill !== 'number' || !Number.isSafeInteger(d.maxResourcesPerSkill) || d.maxResourcesPerSkill < 0)
    ) {
      throw new ServiceError('invalid-server-config', 400, { field: 'discoverOptions.maxResourcesPerSkill' });
    }
    discoverOpts = clone(d);
  }

  const validation: SkillValidationMode = discoverOpts.validation ?? 'lenient';
  const onDuplicate: SkillDuplicateStrategy = discoverOpts.onDuplicate ?? 'first-wins';

  let watchEnabled = false;
  let pollIntervalMs = DEFAULT_POLL_INTERVAL_MS;
  let debounceMs = DEFAULT_DEBOUNCE_MS;
  if (options.watch !== undefined) {
    if (!isJsonObject(options.watch)) {
      throw new ServiceError('invalid-server-config', 400, { field: 'watch' });
    }
    onlyKeys(options.watch, WATCH_OPTION_KEYS, 'invalid-server-config');
    if (options.watch.enabled !== undefined) {
      if (typeof options.watch.enabled !== 'boolean') {
        throw new ServiceError('invalid-server-config', 400, { field: 'watch.enabled' });
      }
      watchEnabled = options.watch.enabled;
    }
    if (options.watch.pollIntervalMs !== undefined) {
      const v = options.watch.pollIntervalMs;
      if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < MIN_POLL_INTERVAL_MS) {
        throw new ServiceError('invalid-server-config', 400, {
          field: 'watch.pollIntervalMs',
          min: MIN_POLL_INTERVAL_MS,
        });
      }
      pollIntervalMs = v;
    }
    if (options.watch.debounceMs !== undefined) {
      const v = options.watch.debounceMs;
      if (typeof v !== 'number' || !Number.isSafeInteger(v) || v < 0) {
        throw new ServiceError('invalid-server-config', 400, { field: 'watch.debounceMs', min: 0 });
      }
      debounceMs = v;
    }
  }

  const fpParams: FingerprintParams = {
    roots,
    ignoreSet: new Set<string>(discoverOpts.ignoreDirs ?? DEFAULT_IGNORE_DIRS),
    maxDepth: discoverOpts.maxDepth ?? DEFAULT_MAX_DEPTH,
    maxDirectories: discoverOpts.maxDirectories ?? DEFAULT_MAX_DIRECTORIES,
    maxResourcesPerSkill: discoverOpts.maxResourcesPerSkill ?? DEFAULT_MAX_RESOURCES_PER_SKILL,
  };

  /** Execute one deterministic scan -> transform -> `[...transformed, ...staticSkills]` merge & validation batch.
   *  Returns either `{ ok: true, skills, diagnostics }` or `{ ok: false, error, diagnostics }`. */
  const loadBatch = ():
    | {
        readonly ok: true;
        readonly skills: Map<string, NormalizedSkill>;
        readonly diagnostics: SkillDiscoveryDiagnostic[];
      }
    | {
        readonly ok: false;
        readonly error: unknown;
        readonly diagnostics: SkillDiscoveryDiagnostic[];
      } => {
    let discovered: readonly DiscoveredSkill[];
    let batchDiagnostics: SkillDiscoveryDiagnostic[];
    try {
      const res = discoverSkills(roots, discoverOpts);
      discovered = res.skills;
      batchDiagnostics = [...res.diagnostics];
    } catch (error) {
      return { ok: false, error, diagnostics: [] };
    }

    if (onDuplicate === 'error') {
      const dupErr = batchDiagnostics.find(d => d.severity === 'error' && d.code === 'duplicate-skill-id');
      if (dupErr !== undefined) {
        return {
          ok: false,
          error: new ServiceError('invalid-skill', 400, {
            ...(dupErr.skillId === undefined ? {} : { id: dupErr.skillId }),
            reason: 'duplicate-skill-id',
          }),
          diagnostics: batchDiagnostics,
        };
      }
    }

    if (validation === 'strict') {
      const firstErr = batchDiagnostics.find(d => d.severity === 'error');
      if (firstErr !== undefined) {
        const err = firstErr.code === 'invalid-skill-id'
          ? new ServiceError('invalid-skill-id', 400, {
              ...(firstErr.skillId === undefined ? {} : { skillId: firstErr.skillId }),
              code: firstErr.code,
            })
          : new ServiceError('invalid-skill', 400, {
              code: firstErr.code,
              message: firstErr.message,
              ...(firstErr.path === undefined ? {} : { path: firstErr.path }),
            });
        return { ok: false, error: err, diagnostics: batchDiagnostics };
      }
    }

    let transformedDiscovered: readonly SkillDefinition[];
    if (transformFn !== undefined) {
      try {
        const out = transformFn(clone(discovered), clone(batchDiagnostics));
        if (!Array.isArray(out)) {
          return {
            ok: false,
            error: new ServiceError('invalid-skill', 400, { reason: 'transform-must-return-array' }),
            diagnostics: batchDiagnostics,
          };
        }
        transformedDiscovered = out;
      } catch (error) {
        return { ok: false, error, diagnostics: batchDiagnostics };
      }
    } else {
      transformedDiscovered = discovered;
    }

    const combined: readonly SkillDefinition[] = [...transformedDiscovered, ...staticSkills];
    const merged = new Map<string, NormalizedSkill>();
    for (const rawItem of combined) {
      let normalized: NormalizedSkill;
      try {
        normalized = normalizeSkillDefinition(rawItem);
      } catch (error) {
        return { ok: false, error, diagnostics: batchDiagnostics };
      }
      if (merged.has(normalized.id)) {
        if (onDuplicate === 'first-wins') {
          batchDiagnostics.push({
            severity: 'warning',
            code: 'duplicate-skill-id',
            message: `Duplicate skill id "${normalized.id}" ignored (first-wins).`,
            skillId: normalized.id,
          });
          continue;
        }
        if (onDuplicate === 'last-wins') {
          batchDiagnostics.push({
            severity: 'warning',
            code: 'duplicate-skill-id',
            message: `Duplicate skill id "${normalized.id}" replaced previous entry (last-wins).`,
            skillId: normalized.id,
          });
          merged.set(normalized.id, normalized);
          continue;
        }
        batchDiagnostics.push({
          severity: 'error',
          code: 'duplicate-skill-id',
          message: `Duplicate skill id "${normalized.id}" rejected (onDuplicate: error).`,
          skillId: normalized.id,
        });
        return {
          ok: false,
          error: new ServiceError('invalid-skill', 400, {
            id: normalized.id,
            reason: 'duplicate-skill-id',
          }),
          diagnostics: batchDiagnostics,
        };
      }
      merged.set(normalized.id, normalized);
    }

    const sortedMap = new Map<string, NormalizedSkill>();
    for (const id of [...merged.keys()].sort(asciiCompare)) {
      sortedMap.set(id, merged.get(id)!);
    }
    return { ok: true, skills: sortedMap, diagnostics: batchDiagnostics };
  };

  // Synchronous initial load during construction: fatal batch errors fail construction immediately.
  const initialFp = watchEnabled ? computeRootsFingerprintSync(fpParams) : '';
  const initialBatch = loadBatch();
  if (!initialBatch.ok) {
    throw initialBatch.error;
  }

  let currentSkills: Map<string, NormalizedSkill> = initialBatch.skills;
  let currentDiagnostics: SkillDiscoveryDiagnostic[] = initialBatch.diagnostics;
  let boundSink: SkillSurfaceSink | null = null;
  let closed = false;
  let closePromise: Promise<void> | null = null;

  // Coalescing single-flight reload state
  type PendingReloadSlot = {
    readonly promise: Promise<SkillReloadResult>;
    readonly resolve: (value: SkillReloadResult) => void;
    readonly reject: (reason: unknown) => void;
    hasExplicitCaller: boolean;
  };
  let activeWork: Promise<void> | null = null;
  let queuedSlot: PendingReloadSlot | null = null;

  // Watcher state
  let watcherActive = false;
  let watcherTimer: ReturnType<typeof setTimeout> | null = null;
  let watcherPollPromise: Promise<void> | null = null;
  let lastCommittedFp = initialFp;
  let pendingFp: string | null = null;
  let pendingSinceMs = 0;

  const invokeOnReload = (event: SkillReloadEvent): void => {
    if (onReloadFn === undefined) return;
    const safeEvent: SkillReloadEvent = {
      changed: event.changed,
      ...(event.generation === undefined ? {} : { generation: event.generation }),
      added: [...event.added],
      updated: [...event.updated],
      removed: [...event.removed],
      diagnostics: clone(event.diagnostics),
      ...(event.error === undefined ? {} : { error: event.error }),
    };
    try {
      onReloadFn(safeEvent);
    } catch {
      // Isolate user callback exceptions so reload/watcher loops never crash.
    }
  };

  const executeSingleReload = async (
    fromWatcher: boolean,
  ): Promise<
    | { readonly ok: true; readonly result: SkillReloadResult }
    | { readonly ok: false; readonly error: unknown; readonly diagnostics: SkillDiscoveryDiagnostic[] }
  > => {
    const preScanFp = watcherActive ? computeRootsFingerprintSync(fpParams) : undefined;
    const batch = loadBatch();
    if (!batch.ok) {
      currentDiagnostics = batch.diagnostics;
      return { ok: false, error: batch.error, diagnostics: batch.diagnostics };
    }
    // If `close()` ran before `sink.applySkills()` started (e.g. from `transform`), abort without mutating sink/snapshot.
    if (closed) {
      return { ok: false, error: new ServiceError('loader-closed', 503), diagnostics: batch.diagnostics };
    }

    const diff = diffSkillMaps(currentSkills, batch.skills);

    let generation: number | undefined;
    if (diff.changed) {
      const sink = boundSink;
      if (sink !== null) {
        try {
          const applied = await sink.applySkills([...batch.skills.values()]);
          generation = applied.generation;
        } catch (err) {
          if (err instanceof ServiceError && err.code === 'server-closed') {
            generation = undefined;
          } else {
            return { ok: false, error: err, diagnostics: batch.diagnostics };
          }
        }
      }
      // Always commit once `sink.applySkills()` has succeeded, even if `close()` arrived mid-await,
      // so frozen post-close `loader.snapshot()` stays consistent with `AgentServer`.
      currentSkills = batch.skills;
    }
    currentDiagnostics = batch.diagnostics;
    if (preScanFp !== undefined && !fromWatcher) {
      lastCommittedFp = preScanFp;
      if (pendingFp === preScanFp) pendingFp = null;
    }

    const result: SkillReloadResult = {
      changed: diff.changed,
      ...(generation === undefined ? {} : { generation }),
      added: diff.added,
      updated: diff.updated,
      removed: diff.removed,
      diagnostics: clone(batch.diagnostics),
    };
    return { ok: true, result };
  };

  const scheduleCycle = (slot: PendingReloadSlot): void => {
    let work!: Promise<void>;
    work = (async (): Promise<void> => {
      const fromWatcherOnly = !slot.hasExplicitCaller;
      const outcome = await executeSingleReload(fromWatcherOnly);
      // Clear `activeWork` BEFORE invoking `onReload` so callbacks can reentrantly call `reload()`/`skills()`/`close()`!
      if (activeWork === work) {
        activeWork = null;
      }

      if (outcome.ok) {
        invokeOnReload(outcome.result);
        slot.resolve(outcome.result);
      } else {
        if (!slot.hasExplicitCaller) {
          if (!(outcome.error instanceof ServiceError && outcome.error.code === 'loader-closed')) {
            invokeOnReload({
              changed: false,
              added: [],
              updated: [],
              removed: [],
              diagnostics: outcome.diagnostics,
              error: outcome.error,
            });
          }
          slot.resolve({
            changed: false,
            added: [],
            updated: [],
            removed: [],
            diagnostics: clone(outcome.diagnostics),
          });
        } else {
          slot.reject(outcome.error);
        }
      }

      // Launch at most ONE coalesced trailing rescan if callers arrived during this cycle.
      if (activeWork === null && queuedSlot !== null) {
        const nextSlot = queuedSlot;
        queuedSlot = null;
        if (closed) {
          if (nextSlot.hasExplicitCaller) {
            nextSlot.reject(new ServiceError('loader-closed', 503));
          } else {
            nextSlot.resolve({
              changed: false,
              added: [],
              updated: [],
              removed: [],
              diagnostics: clone(currentDiagnostics),
            });
          }
        } else if (!nextSlot.hasExplicitCaller) {
          runDetachedFromCommitLock(() => scheduleCycle(nextSlot));
        } else {
          scheduleCycle(nextSlot);
        }
      }
    })();
    activeWork = work;
  };

  const enqueueReload = (fromWatcher: boolean): Promise<SkillReloadResult> => {
    if (closed) {
      if (fromWatcher) {
        return Promise.resolve({
          changed: false,
          added: [],
          updated: [],
          removed: [],
          diagnostics: clone(currentDiagnostics),
        });
      }
      return Promise.reject(new ServiceError('loader-closed', 503));
    }

    if (!fromWatcher && boundSink?.assertNotReentrant !== undefined) {
      try {
        boundSink.assertNotReentrant();
      } catch (err) {
        return Promise.reject(err);
      }
    }

    if (activeWork !== null) {
      if (queuedSlot === null) {
        const deferred = Promise.withResolvers<SkillReloadResult>();
        queuedSlot = {
          promise: deferred.promise,
          resolve: deferred.resolve,
          reject: deferred.reject,
          hasExplicitCaller: !fromWatcher,
        };
      } else if (!fromWatcher) {
        queuedSlot.hasExplicitCaller = true;
      }
      return queuedSlot.promise;
    }

    const deferred = Promise.withResolvers<SkillReloadResult>();
    const slot: PendingReloadSlot = {
      promise: deferred.promise,
      resolve: deferred.resolve,
      reject: deferred.reject,
      hasExplicitCaller: !fromWatcher,
    };
    scheduleCycle(slot);
    return slot.promise;
  };

  const stopWatcher = (): void => {
    watcherActive = false;
    if (watcherTimer !== null) {
      clearTimeout(watcherTimer);
      watcherTimer = null;
    }
  };

  const scheduleWatcherTick = (delayMs: number): void => {
    if (!watcherActive || closed) return;
    if (watcherTimer !== null) {
      clearTimeout(watcherTimer);
      watcherTimer = null;
    }
    watcherTimer = runDetachedFromCommitLock(() =>
      setTimeout(() => {
        watcherTimer = null;
        if (!watcherActive || closed) return;
        const pollRun = (async (): Promise<void> => {
          let fp: string;
          try {
            fp = await computeRootsFingerprintAsync(fpParams);
          } catch {
            if (watcherActive && !closed) scheduleWatcherTick(pollIntervalMs);
            return;
          }
          if (!watcherActive || closed) return;

          if (fp === lastCommittedFp) {
            pendingFp = null;
            scheduleWatcherTick(pollIntervalMs);
            return;
          }

          const nowMs = Date.now();
          if (pendingFp !== fp) {
            pendingFp = fp;
            pendingSinceMs = nowMs;
            if (debounceMs > 0) {
              scheduleWatcherTick(Math.min(pollIntervalMs, Math.max(10, debounceMs)));
              return;
            }
          } else if (nowMs - pendingSinceMs < debounceMs) {
            const remaining = debounceMs - (nowMs - pendingSinceMs);
            scheduleWatcherTick(Math.min(pollIntervalMs, Math.max(10, remaining)));
            return;
          }

          // Fingerprint stabilized across `debounceMs`: commit reload and continue loop.
          lastCommittedFp = fp;
          pendingFp = null;
          await enqueueReload(true).catch(() => undefined);
          if (watcherActive && !closed) {
            scheduleWatcherTick(pollIntervalMs);
          }
        })();
        watcherPollPromise = pollRun;
        void pollRun.finally(() => {
          if (watcherPollPromise === pollRun) watcherPollPromise = null;
        });
      }, delayMs),
    );
  };

  const drainActiveReloads = async (): Promise<void> => {
    while (watcherPollPromise !== null || activeWork !== null) {
      if (watcherPollPromise !== null) {
        await watcherPollPromise.catch(() => undefined);
      }
      if (activeWork !== null) {
        await activeWork.catch(() => undefined);
      }
    }
  };

  if (watchEnabled) {
    watcherActive = true;
    scheduleWatcherTick(pollIntervalMs);
  }

  const loader: SkillLoader = {
    skills(filter?: ListSkillsFilter): SkillSummary[] {
      let prefix: string | undefined;
      if (filter !== undefined) {
        if (!isJsonObject(filter)) {
          throw new ServiceError('invalid-input', 400, { field: 'filter' });
        }
        onlyKeys(filter, ['prefix'], 'invalid-input');
        if (filter.prefix !== undefined) {
          if (!isValidSkillPrefixFilter(filter.prefix)) {
            throw new ServiceError('invalid-skill-id', 400, { prefix: filter.prefix });
          }
          prefix = filter.prefix;
        }
      }
      const matched: SkillSummary[] = [];
      for (const skill of currentSkills.values()) {
        if (prefix !== undefined && !skill.id.startsWith(prefix)) continue;
        matched.push(skillSummaryOf(skill));
      }
      return matched;
    },

    get(id: string): SkillDefinition | null {
      if (!isValidSkillId(id)) return null;
      const found = currentSkills.get(id);
      return found === undefined ? null : toPublicSkillDefinition(found);
    },

    snapshot(): SkillDefinition[] {
      return [...currentSkills.values()].map(toPublicSkillDefinition);
    },

    diagnostics(): SkillDiscoveryDiagnostic[] {
      return clone(currentDiagnostics);
    },

    reload(): Promise<SkillReloadResult> {
      return enqueueReload(false);
    },

    close(): Promise<void> {
      if (closePromise !== null) return closePromise;
      closed = true;
      stopWatcher();
      if (queuedSlot !== null) {
        const pending = queuedSlot;
        queuedSlot = null;
        if (pending.hasExplicitCaller) {
          pending.reject(new ServiceError('loader-closed', 503));
        } else {
          pending.resolve({
            changed: false,
            added: [],
            updated: [],
            removed: [],
            diagnostics: clone(currentDiagnostics),
          });
        }
      }
      closePromise = drainActiveReloads();
      return closePromise;
    },
  };

  loaderControls.set(loader, {
    assertBindable(): void {
      if (closed || boundSink !== null) {
        throw new ServiceError('invalid-server-config', 400, {
          field: 'skillLoader',
          reason: closed ? 'loader-closed' : 'loader-already-bound',
        });
      }
    },

    bind(sink: SkillSurfaceSink): readonly NormalizedSkill[] {
      if (closed || boundSink !== null) {
        throw new ServiceError('invalid-server-config', 400, {
          field: 'skillLoader',
          reason: closed ? 'loader-closed' : 'loader-already-bound',
        });
      }
      boundSink = sink;
      return [...currentSkills.values()];
    },

    async unbindAndDrain(sink: SkillSurfaceSink): Promise<void> {
      if (boundSink === sink) {
        boundSink = null;
      }
      stopWatcher();
      await drainActiveReloads();
    },
  });

  return loader;
}
