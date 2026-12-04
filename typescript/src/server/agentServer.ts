/** AgentServer entrypoint: declarative Profiles, Providers, Tools, MCP sources, non-blocking Session lifecycle, and lock-free inspection (zero IAM). */
import {
  existsSync,
  mkdirSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { type Provider } from '../definitions/provider.js';
import type {
  ListSkillsFilter,
  SkillDefinition,
  SkillSummary,
} from '../definitions/skill.js';
import { type ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { defaultProtocol } from '../llm/defaultProtocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import type {
  InspectorConversationSummary,
  InspectorSessionView,
  SessionSummary,
  SessionSummaryStatus,
} from '../observation/views.js';
import {
  assertSupportedSessionSchema,
  validateConversationMetadata,
} from '../records/conversation.js';
import type { TaskBoardItemInput } from '../records/taskBoard.js';
import { checkedTimeline, pointReady, visible } from '../records/timeline.js';
import { resolveInitialBinding } from '../runtime/context/selection.js';
import type { InteractionHook } from '../runtime/interaction.js';
import { convertFace, type McpToolSource } from '../runtime/tools/mcpTool.js';
import type {
  InspectorToolFactsOptions,
  InspectorToolValueOptions,
  SessionInspector,
} from '../session/inspector.js';
import type { TopologyPolicy } from '../session/registry.js';
import {
  getSessionJournalForInternal,
  getSessionServerControl,
  Session,
  type ResolveCredential,
  type ResolveSpawn,
  type SpawnResolution,
  type SpawnResolveContext,
} from '../session/session.js';
import {
  persistedSessionIdOf,
  prepareForkPayloadAsync,
  resolveForkCutFromJournal,
  verifyFirstLineSessionMetaAsync,
  writeForkedSessionFilesAsync,
  type ForkCut,
} from '../storage/fork.js';
import { Journal } from '../storage/journal.js';
import {
  detectStorageLayoutMismatch,
  listStoredSessionIds,
  listStoredSessionIdsAsync,
  resolveStorageOptions,
  sessionPathsOf,
  sessionsRootOf,
  type SessionPaths,
  type StorageLayoutMode,
  type StorageLockScope,
  type StorageOptions,
} from '../storage/layout.js';
import { cleanupLockArtifacts, VolumeLock } from '../storage/lock.js';
import {
  projectModelDefaults,
  validateBindingFallbackPolicy,
  type BindingFallbackContext,
  type BindingFallbackDecision,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
  type ModelCapabilitySummary,
  type ModelDefaultsSnapshot,
  type ProfileModelDefaults,
  type ResolveBindingFallback,
} from '../surface/bindingFallback.js';
import {
  extractActiveBranchImplementationSeeds,
  implementationHash,
  sessionImplementationDescriptor,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import {
  getSkillLoaderControl,
  type SkillLoader,
  type SkillLoaderControl,
  type SkillLoaderOptions,
  type SkillReloadEvent,
  type SkillReloadResult,
  type SkillSurfaceSink,
  type SkillWatchOptions,
} from '../surface/skillLoader.js';
import {
  assertNotReentrantForServer,
  buildHostSurfaceSnapshot,
  CommitMutex,
  listServerSkills,
  ToolRetirementTracker,
  type HostSurfaceSnapshot,
  type ToolGroupUpdate,
  type UpdateSurfacePatch,
  type UpdateSurfaceResult,
} from '../surface/snapshot.js';
import {
  listServerTools,
  type ListToolsFilter,
  type ServerToolView,
} from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import { openPinnedInspectorAsync, scanClosedSessionSummaryAsync } from './sessionReadOnly.js';
import { executeSurfaceUpdate, SurfaceReadWriteGate } from './surfaceUpdate.js';

export type {
  BindingFallbackContext,
  BindingFallbackDecision,
  BindingFallbackPhase,
  BindingFallbackPolicy,
  BindingFallbackReason,
  InspectorConversationSummary,
  InspectorSessionView,
  InspectorToolFactsOptions,
  InspectorToolValueOptions,
  ListSkillsFilter,
  ListToolsFilter,
  ModelCapabilitySummary,
  ModelDefaultsSnapshot,
  ProfileModelDefaults,
  ResolveBindingFallback,
  ResolveSpawn,
  ServerToolView,
  SessionInspector,
  SessionSummary,
  SessionSummaryStatus,
  SkillDefinition,
  SkillLoader,
  SkillLoaderOptions,
  SkillReloadEvent,
  SkillReloadResult,
  SkillSummary,
  SkillSurfaceSink,
  SkillWatchOptions,
  SpawnResolution,
  SpawnResolveContext,
  StorageLayoutMode,
  StorageLockScope,
  StorageOptions,
  ToolGroupUpdate,
  UpdateSurfacePatch,
  UpdateSurfaceResult,
};

export type AgentServerOptions = {
  readonly dataDir: string;
  readonly storage?: StorageOptions;
  readonly profiles: readonly ProfileDefinition[];
  readonly providers: readonly Provider[];
  readonly registeredTools?: readonly ToolDefinition[];
  readonly toolGroups?: Readonly<Record<string, ToolGroupUpdate>>;
  readonly skills?: readonly SkillDefinition[];
  readonly skillLoader?: SkillLoader;
  readonly mcpSources?: readonly McpToolSource[];
  readonly resolveCredential: ResolveCredential;
  readonly protocol?: ProviderProtocol;
  readonly workspaceInstructions?: string;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawn?: ResolveSpawn;
  readonly topologyPolicy?: TopologyPolicy;
  readonly defaultProfileId?: string;
  readonly bindingFallback?: BindingFallbackPolicy;
};

export type CreateSessionOptions = {
  readonly sessionId?: string;
  readonly profileId?: string;
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
  readonly metadata?: Record<string, unknown>;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly maxSessionTokens?: number | null;
};

export type OpenSessionOptions = {
  readonly signal?: AbortSignal;
};

export type ForkSessionOptions = {
  readonly pointId?: string;
  readonly newSessionId?: string;
  readonly metadata?: Record<string, unknown>;
};

export type AgentServer = {
  createSession(options?: CreateSessionOptions): Promise<Session>;
  openSession(sessionId: string, options?: OpenSessionOptions): Promise<Session>;
  forkSession(sourceSessionId: string, options?: ForkSessionOptions): Promise<Session>;
  deleteSession(sessionId: string): Promise<void>;
  listSessions(): string[];
  listSessionSummaries(): Promise<SessionSummary[]>;
  inspectSession(sessionId: string): Promise<SessionInspector>;
  profiles(): readonly ProfileDefinition[];
  modelDefaults(): ModelDefaultsSnapshot;
  listTools(filter?: ListToolsFilter): ServerToolView[];
  listSkills(filter?: ListSkillsFilter): SkillSummary[];
  updateSurface(patch: UpdateSurfacePatch): Promise<UpdateSurfaceResult>;
  close(): Promise<void>;
};

const SESSION_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Stable on-disk identity for a journal file (guards against case-insensitive FS aliasing on macOS/Windows). */
function fileIdentityOf(path: string): string | null {
  try {
    const st = statSync(path, { bigint: true });
    if (st.ino !== 0n) return `${st.dev}:${st.ino}`;
    const real = typeof realpathSync.native === 'function' ? realpathSync.native(path) : realpathSync(path);
    return real.toLowerCase();
  } catch {
    return null;
  }
}

type OpeningWaiter = {
  settled: boolean;
  readonly signal?: AbortSignal;
  onAbort?: () => void;
  readonly resolve: (session: Session) => void;
  readonly reject: (err: unknown) => void;
};

type OpeningSessionEntry = {
  readonly abortController: AbortController;
  readonly waiters: Set<OpeningWaiter>;
  published: boolean;
  readonly cleanupDone: Promise<void>;
};

/** Create a Solaris AgentServer configured with declarative storage layout and volume- or session-scoped locking. */
export async function createAgentServer(options: AgentServerOptions): Promise<AgentServer> {
  if (!isJsonObject(options)) throw new ServiceError('invalid-server-config', 400);
  if (typeof options.dataDir !== 'string' || options.dataDir.trim().length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'dataDir' });
  }
  if (!Array.isArray(options.profiles) || options.profiles.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'profiles' });
  }
  if (!Array.isArray(options.providers) || options.providers.length === 0) {
    throw new ServiceError('invalid-server-config', 400, { field: 'providers' });
  }
  if (typeof options.resolveCredential !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveCredential' });
  }
  if (Object.hasOwn(options, 'resolveSpawnMetadata')) {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveSpawnMetadata' });
  }
  if (options.resolveSpawn !== undefined && typeof options.resolveSpawn !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveSpawn' });
  }
  const bindingFallback = validateBindingFallbackPolicy(options.bindingFallback);
  if (options.toolGroups !== undefined && !isJsonObject(options.toolGroups)) {
    throw new ServiceError('invalid-tool', 400, { field: 'toolGroups' });
  }
  if (options.skills !== undefined && options.skillLoader !== undefined) {
    throw new ServiceError('invalid-server-config', 400, {
      field: 'skillLoader',
      reason: 'mutually-exclusive-with-skills',
    });
  }
  if (options.skills !== undefined && !Array.isArray(options.skills)) {
    throw new ServiceError('invalid-skill', 400, { field: 'skills' });
  }
  let skillLoaderCtrl: SkillLoaderControl | null = null;
  if (options.skillLoader !== undefined) {
    skillLoaderCtrl = getSkillLoaderControl(options.skillLoader);
    skillLoaderCtrl.assertBindable();
  }
  const storage = resolveStorageOptions(options.storage);
  const mcpSources = [...(options.mcpSources ?? [])];
  const initialDefaultProfileId = options.defaultProfileId ?? options.profiles[0]!.id;
  const previewSkills = options.skillLoader !== undefined ? options.skillLoader.snapshot() : options.skills;

  // Validate config upfront BEFORE acquiring volume lock, creating directories, or binding `skillLoader`.
  let initialSurface: HostSurfaceSnapshot | null = null;
  if (mcpSources.length === 0) {
    initialSurface = buildHostSurfaceSnapshot({
      generation: 1,
      providers: options.providers,
      profiles: options.profiles,
      defaultProfileId: initialDefaultProfileId,
      startupMcpTools: [],
      staticRegisteredTools: options.registeredTools ?? [],
      ...(options.toolGroups === undefined ? {} : { toolGroupPatch: options.toolGroups }),
      ...(previewSkills === undefined ? {} : { skills: previewSkills }),
      workspaceInstructions: options.workspaceInstructions,
    });
  } else {
    buildHostSurfaceSnapshot({
      generation: 1,
      providers: options.providers,
      profiles: options.profiles.map(p => ({
        ...p,
        tools: [],
        deferredTools: undefined,
        toolScheduling: p.toolScheduling === undefined ? undefined : { ...p.toolScheduling, serialTools: undefined },
      })),
      defaultProfileId: initialDefaultProfileId,
      startupMcpTools: [],
      staticRegisteredTools: options.registeredTools ?? [],
      ...(options.toolGroups === undefined ? {} : { toolGroupPatch: options.toolGroups }),
      ...(previewSkills === undefined ? {} : { skills: previewSkills }),
      workspaceInstructions: options.workspaceInstructions,
    });
  }

  const volumeLock = storage.lockScope === 'volume'
    ? new VolumeLock(options.dataDir, { lockFile: storage.lockFile })
    : null;
  const sessionsRoot = sessionsRootOf(options.dataDir, storage);

  const detectedMismatch = detectStorageLayoutMismatch(sessionsRoot, storage);
  if (detectedMismatch !== null) {
    try {
      volumeLock?.close();
    } catch {
      // Preserve layout mismatch error.
    }
    throw new ServiceError('storage-layout-mismatch', 409, {
      constraint: 'storage-layout',
      expectedLayout: storage.layout,
      detectedLayout: detectedMismatch,
    });
  }

  try {
    if (storage.lockScope === 'session') {
      mkdirSync(options.dataDir, { recursive: true, mode: 0o700 });
    }
    mkdirSync(sessionsRoot, { recursive: true, mode: 0o700 });
  } catch {
    try {
      volumeLock?.close();
    } catch {
      // Preserve storage failure.
    }
    throw new ServiceError('storage-failed', 503);
  }

  // Connect optional MCP tool sources ONLY AFTER config, lock ownership, and layout checks succeed.
  const connectedMcp: McpToolSource[] = [];
  let startupMcpTools: ToolDefinition[] = [];
  let currentSurface: HostSurfaceSnapshot;
  try {
    if (initialSurface !== null) {
      currentSurface = initialSurface;
    } else {
      for (const source of mcpSources) {
        const conn = await source.connect();
        connectedMcp.push(source);
        startupMcpTools.push(...convertFace(conn, source));
      }
      currentSurface = buildHostSurfaceSnapshot({
        generation: 1,
        providers: options.providers,
        profiles: options.profiles,
        defaultProfileId: initialDefaultProfileId,
        startupMcpTools,
        staticRegisteredTools: options.registeredTools ?? [],
        ...(options.toolGroups === undefined ? {} : { toolGroupPatch: options.toolGroups }),
        ...(previewSkills === undefined ? {} : { skills: previewSkills }),
        workspaceInstructions: options.workspaceInstructions,
      });
    }
  } catch (error) {
    for (const source of connectedMcp) {
      await source.connection?.client.close().catch(() => undefined);
    }
    try {
      volumeLock?.close();
    } catch {
      // Preserve startup failure.
    }
    throw error;
  }

  const serverToken = {};
  const retirementTracker = new ToolRetirementTracker();
  const updateMutex = new CommitMutex();
  const surfaceGate = new SurfaceReadWriteGate();

  const availableHashForSurface = (
    surface: HostSurfaceSnapshot,
    seeds: ActiveBranchImplementationSeeds,
  ): string => {
    const descriptor = sessionImplementationDescriptor({
      rootProfileId: seeds.rootProfileId,
      seedProfileIds: seeds.seedProfileIds,
      boundModelKeys: seeds.boundModelKeys,
      profiles: surface.profiles,
      modelCatalog: surface.modelCatalog,
      coreTools: surface.coreTools,
    });
    return implementationHash(descriptor);
  };

  const availableHashFor = (seeds: ActiveBranchImplementationSeeds): string =>
    availableHashForSurface(currentSurface, seeds);

  const openSessions = new Map<string, Session>();
  const openByIdentity = new Map<string, string>();
  const sessionIdentity = new Map<string, string>();
  const sessionLocks = new Map<string, VolumeLock>();
  const suppressUnlockOnClose = new Set<string>();
  const deletingSessions = new Set<string>();
  const deletingByIdentity = new Set<string>();
  const exclusiveSessionOps = new Set<string>();
  const openingSessions = new Map<string, OpeningSessionEntry>();
  const forkReaders = new Map<string, number>();
  const inFlightDeletes = new Set<Promise<void>>();
  const inFlightUpdates = new Set<Promise<unknown>>();
  const inFlightOpens = new Set<Promise<unknown>>();
  const inFlightForks = new Set<Promise<unknown>>();
  const inFlightReads = new Set<Promise<unknown>>();
  let serverClosed = false;
  let serverClosePromise: Promise<void> | null = null;

  const assertOpen = (): void => {
    if (serverClosed) throw new ServiceError('server-closed', 503);
  };

  const surfaceUpdateCtx = () => ({
    serverToken,
    updateMutex,
    surfaceGate,
    retirementTracker,
    openSessions,
    inFlightUpdates,
    hasSkillLoader: skillLoaderCtrl !== null,
    bindingFallback,
    assertOpen,
    getCurrentSurface: () => currentSurface,
    setCurrentSurface: (next: HostSurfaceSnapshot) => {
      currentSurface = next;
    },
    availableHashForSurface,
  });

  // Late atomic 1-to-1 binding AFTER all async startup checks (`volumeLock`, layout, mkdir, `mcpSources.connect()`) succeed.
  // Synchronously captures live bind-time skills snapshot to build the final initial `HostSurfaceSnapshot` with ZERO TOCTOU!
  let boundSkillSink: SkillSurfaceSink | null = null;
  if (skillLoaderCtrl !== null) {
    const sink: SkillSurfaceSink = {
      assertNotReentrant() {
        assertNotReentrantForServer(serverToken);
      },
      async applySkills(nextSkills) {
        const skillsMap = new Map(nextSkills.map(s => [s.id, s]));
        const res = await executeSurfaceUpdate(
          surfaceUpdateCtx(),
          { skills: [] },
          { internalSkillLoader: true, internalSkillsMap: skillsMap },
        );
        return { changed: res.changed, generation: res.generation };
      },
    };
    try {
      const liveBoundSkills = skillLoaderCtrl.bind(sink);
      boundSkillSink = sink;
      const boundSkillsMap = new Map(liveBoundSkills.map(s => [s.id, s]));
      currentSurface = buildHostSurfaceSnapshot({
        generation: 1,
        providers: options.providers,
        profiles: options.profiles,
        defaultProfileId: initialDefaultProfileId,
        startupMcpTools,
        staticRegisteredTools: options.registeredTools ?? [],
        ...(options.toolGroups === undefined ? {} : { toolGroupPatch: options.toolGroups }),
        skills: boundSkillsMap,
        workspaceInstructions: options.workspaceInstructions,
      });
    } catch (error) {
      if (boundSkillSink !== null) {
        await skillLoaderCtrl.unbindAndDrain(boundSkillSink).catch(() => undefined);
      }
      for (const source of connectedMcp) {
        await source.connection?.client.close().catch(() => undefined);
      }
      try {
        volumeLock?.close();
      } catch {
        // Preserve bind failure.
      }
      throw error;
    }
  }

  const trackOpenIdentity = (sessionId: string, journalPath: string): void => {
    const ident = fileIdentityOf(journalPath);
    if (ident !== null) {
      sessionIdentity.set(sessionId, ident);
      openByIdentity.set(ident, sessionId);
    }
  };

  const untrackOpenIdentity = (sessionId: string): void => {
    const ident = sessionIdentity.get(sessionId);
    if (ident !== undefined) {
      sessionIdentity.delete(sessionId);
      if (openByIdentity.get(ident) === sessionId) {
        openByIdentity.delete(ident);
      }
    }
  };

  const acquireForkReader = (sourceSessionId: string): (() => void) => {
    forkReaders.set(sourceSessionId, (forkReaders.get(sourceSessionId) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const cur = forkReaders.get(sourceSessionId) ?? 0;
      if (cur <= 1) forkReaders.delete(sourceSessionId);
      else forkReaders.set(sourceSessionId, cur - 1);
    };
  };

  const pathsFor = (sessionId: string): SessionPaths => sessionPathsOf(options.dataDir, storage, sessionId);

  const removeLegacySkillsFile = (paths: SessionPaths): void => {
    const legacyPath = paths.sessionDir !== null
      ? join(paths.sessionDir, 'skills.json')
      : join(sessionsRoot, `${paths.sessionId}.skills.json`);
    try {
      rmSync(legacyPath, { force: true });
    } catch {
      // Best-effort cleanup of pre-v0.11.0 legacy `skills.json` files.
    }
  };

  const releaseSessionLock = (sessionId: string): void => {
    const held = sessionLocks.get(sessionId);
    if (held === undefined) return;
    sessionLocks.delete(sessionId);
    try {
      held.close();
    } catch {
      // Best-effort release during close/cleanup.
    }
  };

  const releaseAndRemoveHeldFlatLock = (lock: VolumeLock, lockDir: string, lockPath: string): void => {
    let stagedLockPath: string | null = null;
    try {
      const candidate = join(lockDir, `.delete-lock-${newRef()}`);
      renameSync(lockPath, candidate);
      stagedLockPath = candidate;
    } catch {
      // Fall back to post-close cleanup on platforms refusing rename of open files.
    }
    try {
      lock.close();
    } catch {
      // Best-effort release during cleanup.
    }
    if (stagedLockPath !== null) {
      cleanupLockArtifacts(stagedLockPath);
      for (const suffix of ['-journal', '-wal', '-shm']) {
        try {
          rmSync(`${lockPath}${suffix}`, { force: true });
        } catch {
          // Ignore best-effort sidecar cleanup.
        }
      }
    } else if (process.platform === 'win32') {
      cleanupLockArtifacts(lockPath);
    }
  };

  const cleanupSessionLocked = (
    paths: SessionPaths,
    lock: VolumeLock | null,
    opts: { readonly removeWholeSessionDir: boolean; readonly tempFiles?: readonly string[] },
  ): void => {
    for (const tmp of opts.tempFiles ?? []) {
      try {
        rmSync(tmp, { force: true });
      } catch {
        // Best-effort temp cleanup must never prevent releasing `lock`.
      }
    }
    if (paths.layout === 'per-session-dir' && paths.sessionDir !== null) {
      if (opts.removeWholeSessionDir) {
        let stagingDir: string | null = null;
        let lockAlreadyClosed = false;
        try {
          const candidate = join(sessionsRoot, `.delete-${newRef()}`);
          renameSync(paths.sessionDir, candidate);
          stagingDir = candidate;
        } catch {
          rmSync(paths.journalPath, { force: true });
          rmSync(paths.artifactsDir, { recursive: true, force: true });
          rmSync(paths.indexDir, { recursive: true, force: true });
          removeLegacySkillsFile(paths);
          if (lock !== null && process.platform !== 'win32') {
            releaseAndRemoveHeldFlatLock(lock, sessionsRoot, paths.lockPath);
            lockAlreadyClosed = true;
          }
        } finally {
          if (lock !== null && !lockAlreadyClosed) {
            try {
              lock.close();
            } catch {
              // Best-effort release during cleanup.
            }
          }
        }
        if (stagingDir !== null) {
          rmSync(stagingDir, { recursive: true, force: true });
        } else {
          if (process.platform === 'win32') {
            cleanupLockArtifacts(paths.lockPath);
          }
          try {
            rmdirSync(paths.sessionDir);
          } catch {
            // Never recursively force-delete post-unlock.
          }
        }
        return;
      }
      try {
        rmSync(paths.journalPath, { force: true });
        rmSync(paths.artifactsDir, { recursive: true, force: true });
        rmSync(paths.indexDir, { recursive: true, force: true });
        removeLegacySkillsFile(paths);
      } finally {
        if (lock !== null) {
          try {
            lock.close();
          } catch {
            // Best-effort release during cleanup.
          }
        }
      }
      return;
    }

    try {
      rmSync(paths.journalPath, { force: true });
      rmSync(paths.artifactsDir, { recursive: true, force: true });
      try {
        rmdirSync(join(sessionsRoot, paths.sessionId));
      } catch {
        // Only removes the empty `<sid>/` directory; refuses regular files and non-empty dirs.
      }
      rmSync(paths.responseArtifactsDir, { recursive: true, force: true });
      rmSync(paths.indexDir, { recursive: true, force: true });
      removeLegacySkillsFile(paths);
    } finally {
      if (lock !== null) {
        releaseAndRemoveHeldFlatLock(lock, paths.lockDir, paths.lockPath);
      }
    }
  };

  const acquireExistingSessionLock = (paths: SessionPaths): VolumeLock => {
    if (!existsSync(paths.journalPath)) {
      throw new ServiceError('session-not-found', 404, { sessionId: paths.sessionId });
    }
    const lock = new VolumeLock(paths.lockDir, {
      lockFile: paths.lockFile,
      sessionId: paths.sessionId,
      createDir: false,
    });
    if (!existsSync(paths.journalPath)) {
      if (paths.layout === 'flat') {
        releaseAndRemoveHeldFlatLock(lock, paths.lockDir, paths.lockPath);
      } else {
        try {
          lock.close();
        } catch {
          // Ignore close error while rejecting concurrent deletion.
        }
      }
      throw new ServiceError('session-not-found', 404, { sessionId: paths.sessionId });
    }
    return lock;
  };

  const acquireNewSessionLock = (paths: SessionPaths): { lock: VolumeLock; dirCreated: boolean } => {
    const dirCreated = paths.sessionDir !== null && !existsSync(paths.sessionDir);
    let lock: VolumeLock;
    try {
      lock = new VolumeLock(paths.lockDir, { lockFile: paths.lockFile, sessionId: paths.sessionId });
    } catch (error) {
      if (error instanceof ServiceError && error.code === 'session-already-open' && existsSync(paths.journalPath)) {
        throw new ServiceError('session-already-exists', 409, { sessionId: paths.sessionId });
      }
      throw error;
    }
    if (existsSync(paths.journalPath)) {
      try {
        lock.close();
      } catch {
        // Ignore close error while rejecting duplicate session creation.
      }
      throw new ServiceError('session-already-exists', 409, { sessionId: paths.sessionId });
    }
    return { lock, dirCreated };
  };

  /** Non-blocking session open & atomic attachment with cancellation safety and APFS `(dev, ino)` identity re-check. */
  const attachOpenedSessionAsync = async (
    sessionId: string,
    paths: SessionPaths,
    acquiredLock: VolumeLock | null,
    releaseLockOnError = true,
    signal?: AbortSignal,
    publishEntry?: OpeningSessionEntry,
    attachOpts?: { readonly openedFromDisk?: boolean },
  ): Promise<Session> => {
    const openedFromDisk = attachOpts?.openedFromDisk ?? true;
    let journal: Journal | null = null;
    try {
      if (signal?.aborted) throw new ServiceError('cancelled');
      await verifyFirstLineSessionMetaAsync(paths.journalPath, sessionId);
      if (signal?.aborted) throw new ServiceError('cancelled');
      journal = await Journal.openAsync(paths.journalPath, {
        sessionId,
        responseArtifactsDir: paths.responseArtifactsDir,
        indexDir: paths.indexDir,
        signal,
      });
      if (signal?.aborted) throw new ServiceError('cancelled');
      assertOpen();
      if (deletingSessions.has(sessionId)) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      const ident = fileIdentityOf(paths.journalPath);
      if (ident !== null) {
        if (deletingByIdentity.has(ident)) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const ownerSid = openByIdentity.get(ident);
        if (ownerSid !== undefined && ownerSid !== sessionId) {
          throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
        }
      }
      const persistedSid = persistedSessionIdOf(journal.records);
      if (persistedSid !== null && persistedSid !== sessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      assertSupportedSessionSchema(journal.records);
      const timeline = checkedTimeline(journal.records);
      const range = visible(timeline);
      const branchView = journal.branchView(range?.seqs ?? null);
      const seeds = extractActiveBranchImplementationSeeds(branchView, currentSurface.defaultProfileId, {
        surface: currentSurface,
        policy: bindingFallback,
        sessionId,
        phase: openedFromDisk ? 'open' : 'execution',
      });
      const availableHash = availableHashFor(seeds);
      const session = new Session({
        sessionId,
        dataDir: options.dataDir,
        journal,
        getSurface: () => currentSurface,
        bindingFallback,
        serverToken,
        retirementTracker,
        protocol: options.protocol ?? defaultProtocol,
        resolveCredential: options.resolveCredential,
        availableHash,
        computeAvailableHash: s => availableHashFor(s),
        onInteraction: options.onInteraction,
        resolveSpawn: options.resolveSpawn,
        topologyPolicy: options.topologyPolicy,
        artifactsDir: paths.artifactsDir,
        responseArtifactsDir: paths.responseArtifactsDir,
        openedFromDisk,
        onClose: () => {
          openSessions.delete(sessionId);
          untrackOpenIdentity(sessionId);
          if (!suppressUnlockOnClose.has(sessionId)) {
            releaseSessionLock(sessionId);
          }
        },
      });
      // Atomic synchronous publication check (zero microtask gap between publish and settling waiters).
      if (
        signal?.aborted
        || (publishEntry !== undefined && (publishEntry.waiters.size === 0 || publishEntry.abortController.signal.aborted))
      ) {
        await session.close().catch(() => undefined);
        throw new ServiceError('cancelled');
      }
      openSessions.set(sessionId, session);
      trackOpenIdentity(sessionId, paths.journalPath);
      if (acquiredLock !== null) {
        sessionLocks.set(sessionId, acquiredLock);
      }
      if (publishEntry !== undefined) {
        publishEntry.published = true;
        for (const waiter of [...publishEntry.waiters]) {
          if (waiter.settled) continue;
          waiter.settled = true;
          if (waiter.signal !== undefined && waiter.onAbort !== undefined) {
            waiter.signal.removeEventListener('abort', waiter.onAbort);
          }
          waiter.resolve(session);
        }
        publishEntry.waiters.clear();
      }
      return session;
    } catch (error) {
      if (journal !== null) {
        try {
          journal.close();
        } catch {
          // Preserve original error and never block lock release.
        }
      }
      if (releaseLockOnError && acquiredLock !== null) {
        try {
          acquiredLock.close();
        } catch {
          // Preserve original error.
        }
      }
      throw error;
    }
  };

  /** Synchronously register a waiter on one single-flight `OpeningSessionEntry`, guaranteeing zero microtask race
   *  between `openSessions.set(...)` publication and caller `AbortSignal` firing. */
  const registerOpeningWaiter = (
    entry: OpeningSessionEntry,
    signal?: AbortSignal,
  ): Promise<Session> => {
    if (signal?.aborted) {
      return Promise.reject(new ServiceError('cancelled'));
    }
    return new Promise<Session>((resolve, reject) => {
      const waiter: OpeningWaiter = {
        settled: false,
        signal,
        resolve,
        reject,
      };
      if (signal !== undefined) {
        const onAbort = (): void => {
          if (waiter.settled || entry.published) return;
          waiter.settled = true;
          entry.waiters.delete(waiter);
          if (entry.waiters.size === 0) {
            entry.abortController.abort(new ServiceError('cancelled'));
            void entry.cleanupDone.then(() => {
              reject(new ServiceError('cancelled'));
            });
          } else {
            reject(new ServiceError('cancelled'));
          }
        };
        waiter.onAbort = onAbort;
        signal.addEventListener('abort', onAbort, { once: true });
      }
      entry.waiters.add(waiter);
    });
  };

  const server: AgentServer = {
    async createSession(createOpts: CreateSessionOptions = {}): Promise<Session> {
      assertOpen();
      const releaseRead = await surfaceGate.acquireRead();
      let trackedExclusiveSid: string | null = null;
      try {
        assertOpen();
        const sessionId = createOpts.sessionId ?? newRef();
        if (!SESSION_ID_SHAPE.test(sessionId)) {
          throw new ServiceError('invalid-session-id', 400, { sessionId });
        }
        if (deletingSessions.has(sessionId) || exclusiveSessionOps.has(sessionId) || openingSessions.has(sessionId)) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const profileId = createOpts.profileId ?? currentSurface.defaultProfileId;
        const profile = currentSurface.profiles.get(profileId);
        if (profile === undefined) {
          throw new ServiceError('profile-not-found', 404, { profileId });
        }
        const initialBinding = resolveInitialBinding({
          profile,
          modelCatalog: currentSurface.modelCatalog,
          requestedModel: createOpts.model,
          explicitEffort: createOpts.effort,
          explicitMaxOutputTokens: createOpts.maxOutputTokens,
        });
        const paths = pathsFor(sessionId);
        if (openSessions.has(sessionId) || existsSync(paths.journalPath)) {
          throw new ServiceError('session-already-exists', 409, { sessionId });
        }
        exclusiveSessionOps.add(sessionId);
        trackedExclusiveSid = sessionId;

        let acquiredLock: VolumeLock | null = null;
        let dirCreated = false;
        if (storage.lockScope === 'session') {
          const res = acquireNewSessionLock(paths);
          acquiredLock = res.lock;
          dirCreated = res.dirCreated;
        } else {
          dirCreated = paths.sessionDir !== null && !existsSync(paths.sessionDir);
        }
        const availableHash = availableHashFor({
          rootProfileId: profileId,
          seedProfileIds: [profileId],
          boundModelKeys: [initialBinding.model],
        });
        let journal: Journal | null = null;
        try {
          journal = new Journal(paths.journalPath, {
            sessionId,
            responseArtifactsDir: paths.responseArtifactsDir,
            indexDir: paths.indexDir,
          });
          const session = Session.create(
            {
              sessionId,
              dataDir: options.dataDir,
              journal,
              getSurface: () => currentSurface,
              bindingFallback,
              serverToken,
              retirementTracker,
              protocol: options.protocol ?? defaultProtocol,
              resolveCredential: options.resolveCredential,
              availableHash,
              computeAvailableHash: s => availableHashFor(s),
              onInteraction: options.onInteraction,
              resolveSpawn: options.resolveSpawn,
              topologyPolicy: options.topologyPolicy,
              artifactsDir: paths.artifactsDir,
              responseArtifactsDir: paths.responseArtifactsDir,
              onClose: () => {
                openSessions.delete(sessionId);
                untrackOpenIdentity(sessionId);
                if (!suppressUnlockOnClose.has(sessionId)) {
                  releaseSessionLock(sessionId);
                }
              },
            },
            {
              profileId,
              model: createOpts.model,
              effort: createOpts.effort,
              maxOutputTokens: createOpts.maxOutputTokens,
              metadata: createOpts.metadata,
              skills: createOpts.skills,
              instructionPreset: createOpts.instructionPreset,
              initialTasks: createOpts.initialTasks,
              maxSessionTokens: createOpts.maxSessionTokens,
            },
          );
          openSessions.set(sessionId, session);
          trackOpenIdentity(sessionId, paths.journalPath);
          if (acquiredLock !== null) {
            sessionLocks.set(sessionId, acquiredLock);
          }
          return session;
        } catch (error) {
          if (journal !== null) {
            try {
              journal.close();
            } catch {
              // Preserve original error and never block locked rollback.
            }
          }
          cleanupSessionLocked(paths, acquiredLock, { removeWholeSessionDir: dirCreated });
          throw error;
        }
      } finally {
        if (trackedExclusiveSid !== null) {
          exclusiveSessionOps.delete(trackedExclusiveSid);
        }
        releaseRead();
      }
    },

    async openSession(sessionId: string, openOpts?: OpenSessionOptions): Promise<Session> {
      assertOpen();
      if (typeof sessionId !== 'string' || !SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      if (openOpts !== undefined && !isJsonObject(openOpts)) {
        throw new ServiceError('invalid-arguments', 400);
      }
      const signal = openOpts?.signal;
      if (signal?.aborted) {
        throw new ServiceError('cancelled');
      }

      let followerRetried = false;
      for (;;) {
        assertOpen();
        if (signal?.aborted) throw new ServiceError('cancelled');
        if (deletingSessions.has(sessionId)) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const existing = openSessions.get(sessionId);
        if (existing !== undefined) {
          if (existing.isClosed) {
            throw new ServiceError('session-busy', 409, { sessionId });
          }
          return existing;
        }

        // Single-flight convergence for concurrent `openSession(sid)` calls on the same `sessionId`.
        const inFlight = openingSessions.get(sessionId);
        if (inFlight !== undefined) {
          if (inFlight.abortController.signal.aborted) {
            await inFlight.cleanupDone;
            continue;
          }
          try {
            return await registerOpeningWaiter(inFlight, signal);
          } catch (err) {
            if (!signal?.aborted && !followerRetried && !serverClosed) {
              followerRetried = true;
              await inFlight.cleanupDone;
              continue;
            }
            throw err;
          }
        }

        if (exclusiveSessionOps.has(sessionId)) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }

        const releaseRead = surfaceGate.tryAcquireReadSync() ?? await surfaceGate.acquireRead();
        if (serverClosed) {
          releaseRead();
          throw new ServiceError('server-closed', 503);
        }
        if (signal?.aborted) {
          releaseRead();
          throw new ServiceError('cancelled');
        }
        if (deletingSessions.has(sessionId)) {
          releaseRead();
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const liveExisting = openSessions.get(sessionId);
        if (liveExisting !== undefined) {
          releaseRead();
          if (liveExisting.isClosed) {
            throw new ServiceError('session-busy', 409, { sessionId });
          }
          return liveExisting;
        }
        const liveInFlight = openingSessions.get(sessionId);
        if (liveInFlight !== undefined) {
          releaseRead();
          if (liveInFlight.abortController.signal.aborted) {
            await liveInFlight.cleanupDone;
            continue;
          }
          try {
            return await registerOpeningWaiter(liveInFlight, signal);
          } catch (err) {
            if (!signal?.aborted && !followerRetried && !serverClosed) {
              followerRetried = true;
              await liveInFlight.cleanupDone;
              continue;
            }
            throw err;
          }
        }
        if (exclusiveSessionOps.has(sessionId)) {
          releaseRead();
          throw new ServiceError('session-busy', 409, { sessionId });
        }

        const paths = pathsFor(sessionId);
        if (!existsSync(paths.journalPath)) {
          releaseRead();
          throw new ServiceError('session-not-found', 404, { sessionId });
        }
        const existingIdent = fileIdentityOf(paths.journalPath);
        if (existingIdent !== null) {
          if (deletingByIdentity.has(existingIdent)) {
            releaseRead();
            throw new ServiceError('session-busy', 409, { sessionId });
          }
          const ownerSid = openByIdentity.get(existingIdent);
          if (ownerSid !== undefined && ownerSid !== sessionId) {
            releaseRead();
            throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
          }
        }

        // Enter per-session exclusive gate and launch single-flight non-blocking open.
        exclusiveSessionOps.add(sessionId);
        const openAbort = new AbortController();
        const cleanupDeferred = Promise.withResolvers<void>();
        const entry: OpeningSessionEntry = {
          abortController: openAbort,
          waiters: new Set(),
          published: false,
          cleanupDone: cleanupDeferred.promise,
        };
        const leaderPromise = registerOpeningWaiter(entry, signal);
        openingSessions.set(sessionId, entry);

        let runOpen!: Promise<void>;
        runOpen = (async (): Promise<void> => {
          let acquiredLock: VolumeLock | null = null;
          let openError: unknown = undefined;
          try {
            if (openAbort.signal.aborted || entry.waiters.size === 0) throw new ServiceError('cancelled');
            acquiredLock = storage.lockScope === 'session' ? acquireExistingSessionLock(paths) : null;
            await attachOpenedSessionAsync(sessionId, paths, acquiredLock, true, openAbort.signal, entry);
          } catch (err) {
            openError = err;
          } finally {
            // Strictly release per-session gate ONLY AFTER attachOpenedSessionAsync has closed Journal & VolumeLock on error/cancel!
            if (openingSessions.get(sessionId) === entry) {
              openingSessions.delete(sessionId);
            }
            exclusiveSessionOps.delete(sessionId);
            inFlightOpens.delete(runOpen);
            releaseRead();
            cleanupDeferred.resolve();
            if (!entry.published) {
              const failure = openError ?? new ServiceError('cancelled');
              for (const waiter of [...entry.waiters]) {
                if (waiter.settled) continue;
                waiter.settled = true;
                if (waiter.signal !== undefined && waiter.onAbort !== undefined) {
                  waiter.signal.removeEventListener('abort', waiter.onAbort);
                }
                waiter.reject(failure);
              }
              entry.waiters.clear();
            }
          }
        })();

        if (openingSessions.get(sessionId) === entry) {
          inFlightOpens.add(runOpen);
        }

        return await leaderPromise;
      }
    },

    async forkSession(sourceSessionId: string, forkOpts: ForkSessionOptions = {}): Promise<Session> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sourceSessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId: sourceSessionId });
      }
      if (!isJsonObject(forkOpts)) {
        throw new ServiceError('invalid-input', 400);
      }
      onlyKeys(forkOpts, ['pointId', 'newSessionId', 'metadata'], 'invalid-input');
      if (forkOpts.pointId !== undefined && (typeof forkOpts.pointId !== 'string' || forkOpts.pointId.trim().length === 0)) {
        throw new ServiceError('invalid-input', 400, { field: 'pointId' });
      }
      const newSessionId = forkOpts.newSessionId ?? newRef();
      if (!SESSION_ID_SHAPE.test(newSessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId: newSessionId });
      }
      const sourceBusy = deletingSessions.has(sourceSessionId)
        || openingSessions.has(sourceSessionId)
        || exclusiveSessionOps.has(sourceSessionId);
      const destBusy = deletingSessions.has(newSessionId)
        || exclusiveSessionOps.has(newSessionId)
        || openingSessions.has(newSessionId);
      if (sourceBusy || destBusy) {
        throw new ServiceError('session-busy', 409, {
          sessionId: sourceBusy ? sourceSessionId : newSessionId,
        });
      }
      const cleanMetadata = validateConversationMetadata(forkOpts.metadata);

      // Register source `forkReaders` refcount, reserve `newSessionId`, and (for closed-source head forks)
      // hold `exclusiveSessionOps` on `sourceSessionId` SYNCHRONOUSLY before awaiting `surfaceGate` so
      // concurrent `deleteSession(sourceSessionId)` and `openSession(sourceSessionId)` are immediately blocked.
      const releaseForkReader = acquireForkReader(sourceSessionId);
      exclusiveSessionOps.add(newSessionId);
      let heldSourceExclusive = false;
      if (
        !openSessions.has(sourceSessionId)
        && forkOpts.pointId === undefined
        && sourceSessionId !== newSessionId
      ) {
        exclusiveSessionOps.add(sourceSessionId);
        heldSourceExclusive = true;
      }

      const runFork = (async (): Promise<Session> => {
        let releaseRead: (() => void) | null = null;
        try {
          releaseRead = await surfaceGate.acquireRead();
          assertOpen();
          const sourceStillBusy = deletingSessions.has(sourceSessionId)
            || openingSessions.has(sourceSessionId)
            || (!heldSourceExclusive && sourceSessionId !== newSessionId && exclusiveSessionOps.has(sourceSessionId));
          if (sourceStillBusy || deletingSessions.has(newSessionId)) {
            throw new ServiceError('session-busy', 409, {
              sessionId: sourceStillBusy ? sourceSessionId : newSessionId,
            });
          }
          const sourcePaths = pathsFor(sourceSessionId);
          const existingSource = openSessions.get(sourceSessionId);
          if (existingSource !== undefined && existingSource.isClosed) {
            throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
          }
          if (
            existingSource === undefined
            && forkOpts.pointId === undefined
            && !heldSourceExclusive
            && sourceSessionId !== newSessionId
          ) {
            exclusiveSessionOps.add(sourceSessionId);
            heldSourceExclusive = true;
          }
          if (existingSource === undefined && !existsSync(sourcePaths.journalPath)) {
            throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
          }
          if (existingSource === undefined) {
            const srcIdent = fileIdentityOf(sourcePaths.journalPath);
            if (srcIdent !== null && deletingByIdentity.has(srcIdent)) {
              throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
            }
          }
          const destPaths = pathsFor(newSessionId);
          if (openSessions.has(newSessionId) || existsSync(destPaths.journalPath)) {
            throw new ServiceError('session-already-exists', 409, { sessionId: newSessionId });
          }

          // Head fork holds an exclusive source lock through artifact copy in session-lock mode;
          // historical safePoint fork reads committed lines strictly read-only.
          const sourceLock = (
            existingSource === undefined
            && storage.lockScope === 'session'
            && forkOpts.pointId === undefined
          )
            ? acquireExistingSessionLock(sourcePaths)
            : null;

          try {
            let preResolvedCut: ForkCut | undefined;
            let destOpenedFromDisk = true;
            if (existingSource !== undefined) {
              // Resolve cut inside a short commitMutex (0 disk reads); copy `[0..snapshotOffset]` outside lock!
              const ctrl = getSessionServerControl(existingSource);
              preResolvedCut = await ctrl.commitMutex.run(() => {
                if (existingSource.isClosed) {
                  throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
                }
                destOpenedFromDisk = ctrl.isColdOpenDrifted();
                return resolveForkCutFromJournal({
                  journal: getSessionJournalForInternal(existingSource),
                  sourceSessionId,
                  pointId: forkOpts.pointId,
                  hasActiveWork: () => existingSource.hasActiveWork(),
                });
              });
            }

            const payload = await prepareForkPayloadAsync({
              sourceSessionId,
              newSessionId,
              sourcePaths,
              pointId: forkOpts.pointId,
              cleanMetadata,
              preResolvedCut,
            });

            let destLock: VolumeLock | null = null;
            let destDirCreated = false;
            if (storage.lockScope === 'session') {
              const res = acquireNewSessionLock(destPaths);
              destLock = res.lock;
              destDirCreated = res.dirCreated;
            } else {
              destDirCreated = destPaths.sessionDir !== null && !existsSync(destPaths.sessionDir);
            }

            const destJournalDir = dirname(destPaths.journalPath);
            const tempPath = join(destJournalDir, `.fork-${newRef()}.tmp`);

            try {
              await writeForkedSessionFilesAsync({
                sourceSessionId,
                sourcePaths,
                destPaths,
                tempPath,
                payload,
              });
              return await attachOpenedSessionAsync(newSessionId, destPaths, destLock, false, undefined, undefined, {
                openedFromDisk: destOpenedFromDisk,
              });
            } catch (error) {
              cleanupSessionLocked(destPaths, destLock, {
                removeWholeSessionDir: destDirCreated,
                tempFiles: [tempPath],
              });
              throw error;
            }
          } finally {
            if (sourceLock !== null) {
              try {
                sourceLock.close();
              } catch {
                // Ignore cleanup error.
              }
            }
          }
        } finally {
          if (heldSourceExclusive) {
            exclusiveSessionOps.delete(sourceSessionId);
          }
          exclusiveSessionOps.delete(newSessionId);
          releaseForkReader();
          releaseRead?.();
        }
      })();

      inFlightForks.add(runFork);
      try {
        return await runFork;
      } finally {
        inFlightForks.delete(runFork);
      }
    },

    async deleteSession(sessionId: string): Promise<void> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      if (
        deletingSessions.has(sessionId)
        || exclusiveSessionOps.has(sessionId)
        || openingSessions.has(sessionId)
        || (forkReaders.get(sessionId) ?? 0) > 0
      ) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      deletingSessions.add(sessionId);
      exclusiveSessionOps.add(sessionId);

      const runDelete = (async (): Promise<void> => {
        let trackedDeleteIdent: string | null = null;
        try {
          const paths = pathsFor(sessionId);
          let heldLock: VolumeLock | null = null;
          const existing = openSessions.get(sessionId);
          if (existing !== undefined) {
            if (existing.isClosed || existing.hasActiveWork()) {
              throw new ServiceError('session-busy', 409, { sessionId });
            }
            const openIdent = sessionIdentity.get(sessionId) ?? fileIdentityOf(paths.journalPath);
            if (openIdent !== null) {
              deletingByIdentity.add(openIdent);
              trackedDeleteIdent = openIdent;
            }
            suppressUnlockOnClose.add(sessionId);
            getSessionServerControl(existing).suppressDerivedPublication();
            try {
              await existing.close();
            } catch (closeErr) {
              releaseSessionLock(sessionId);
              throw closeErr;
            } finally {
              suppressUnlockOnClose.delete(sessionId);
            }
            heldLock = sessionLocks.get(sessionId) ?? null;
            sessionLocks.delete(sessionId);
          } else {
            if (!existsSync(paths.journalPath)) {
              throw new ServiceError('session-not-found', 404, { sessionId });
            }
            const coldIdent = fileIdentityOf(paths.journalPath);
            if (coldIdent !== null) {
              if (deletingByIdentity.has(coldIdent)) {
                throw new ServiceError('session-busy', 409, { sessionId });
              }
              const ownerSid = openByIdentity.get(coldIdent);
              if (ownerSid !== undefined && ownerSid !== sessionId) {
                throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
              }
              deletingByIdentity.add(coldIdent);
              trackedDeleteIdent = coldIdent;
            }
            if (storage.lockScope === 'session') {
              heldLock = acquireExistingSessionLock(paths);
            }
            let tempJournal: Journal | null = null;
            try {
              await verifyFirstLineSessionMetaAsync(paths.journalPath, sessionId);
              tempJournal = await Journal.openAsync(paths.journalPath, {
                sessionId,
                responseArtifactsDir: paths.responseArtifactsDir,
                indexDir: paths.indexDir,
                readOnly: true,
              });
              const persistedSid = persistedSessionIdOf(tempJournal.records);
              if (persistedSid !== null && persistedSid !== sessionId) {
                throw new ServiceError('session-not-found', 404, { sessionId });
              }
              assertSupportedSessionSchema(tempJournal.records);
              const timeline = checkedTimeline(tempJournal.records);
              const range = visible(timeline);
              const view = tempJournal.branchView(range?.seqs ?? null);
              if (!pointReady(view)) {
                throw new ServiceError('session-busy', 409, { sessionId });
              }
            } catch (error) {
              if (heldLock !== null) {
                try {
                  heldLock.close();
                } catch {
                  // Preserve quiescence / identity / corruption error.
                }
              }
              throw error;
            } finally {
              tempJournal?.close();
            }
          }
          cleanupSessionLocked(paths, heldLock, { removeWholeSessionDir: true });
        } finally {
          if (trackedDeleteIdent !== null) {
            deletingByIdentity.delete(trackedDeleteIdent);
          }
          exclusiveSessionOps.delete(sessionId);
          deletingSessions.delete(sessionId);
        }
      })();

      inFlightDeletes.add(runDelete);
      try {
        await runDelete;
      } finally {
        inFlightDeletes.delete(runDelete);
      }
    },

    listSessions(): string[] {
      assertOpen();
      return listStoredSessionIds(options.dataDir, storage, SESSION_ID_SHAPE);
    },

    async listSessionSummaries(): Promise<SessionSummary[]> {
      assertOpen();
      const runList = (async (): Promise<SessionSummary[]> => {
        const storedIds = await listStoredSessionIdsAsync(options.dataDir, storage, SESSION_ID_SHAPE);
        const allIdSet = new Set<string>(storedIds);
        for (const [sid, session] of openSessions) {
          if (!session.isClosed) allIdSet.add(sid);
        }
        const sortedIds = [...allIdSet].sort(asciiCompare);
        const summaries: SessionSummary[] = [];
        for (const sid of sortedIds) {
          const open = openSessions.get(sid);
          if (open !== undefined && !open.isClosed) {
            summaries.push(getSessionServerControl(open).sessionSummary());
            continue;
          }
          const summary = await scanClosedSessionSummaryAsync(sid, pathsFor(sid));
          if (summary !== null) {
            summaries.push(summary);
          }
        }
        return summaries;
      })();

      inFlightReads.add(runList);
      try {
        return await runList;
      } finally {
        inFlightReads.delete(runList);
      }
    },

    async inspectSession(sessionId: string): Promise<SessionInspector> {
      assertOpen();
      if (typeof sessionId !== 'string' || !SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      const runInspect = openPinnedInspectorAsync(sessionId, pathsFor(sessionId));
      inFlightReads.add(runInspect);
      try {
        return await runInspect;
      } finally {
        inFlightReads.delete(runInspect);
      }
    },

    profiles(): readonly ProfileDefinition[] {
      return [...currentSurface.profiles.values()];
    },

    modelDefaults(): ModelDefaultsSnapshot {
      assertOpen();
      return projectModelDefaults(currentSurface);
    },

    listTools(filter?: ListToolsFilter): ServerToolView[] {
      assertOpen();
      return listServerTools(currentSurface, filter);
    },

    listSkills(filter?: ListSkillsFilter): SkillSummary[] {
      assertOpen();
      return listServerSkills(currentSurface, filter);
    },

    updateSurface(patch: UpdateSurfacePatch): Promise<UpdateSurfaceResult> {
      return executeSurfaceUpdate(surfaceUpdateCtx(), patch);
    },

    close(): Promise<void> {
      if (serverClosePromise !== null) return serverClosePromise;
      serverClosed = true;
      serverClosePromise = (async () => {
        if (skillLoaderCtrl !== null && boundSkillSink !== null) {
          await skillLoaderCtrl.unbindAndDrain(boundSkillSink).catch(() => undefined);
          boundSkillSink = null;
        }
        for (const pendingUpdate of [...inFlightUpdates]) {
          await pendingUpdate.catch(() => undefined);
        }
        for (const pendingOpen of [...inFlightOpens]) {
          await pendingOpen.catch(() => undefined);
        }
        for (const pendingFork of [...inFlightForks]) {
          await pendingFork.catch(() => undefined);
        }
        for (const pendingRead of [...inFlightReads]) {
          await pendingRead.catch(() => undefined);
        }
        for (const pendingDelete of [...inFlightDeletes]) {
          await pendingDelete.catch(() => undefined);
        }
        for (const session of [...openSessions.values()]) {
          await session.close().catch(() => undefined);
        }
        openSessions.clear();
        openByIdentity.clear();
        sessionIdentity.clear();
        for (const sid of [...sessionLocks.keys()]) {
          releaseSessionLock(sid);
        }
        for (const source of mcpSources) {
          await source.connection?.client.close().catch(() => undefined);
        }
        volumeLock?.close();
      })();
      return serverClosePromise;
    },
  };

  return server;
}
