/** AgentServer entrypoint: declarative Profiles, Providers, Tools, MCP sources, non-blocking Session lifecycle, and lock-free inspection (zero IAM). */
import { mkdirSync } from 'node:fs';
import type { ProfileDefinition, ResolveSpawn, SpawnResolution, SpawnResolveContext } from '../definitions/profile.js';
import { type Provider } from '../definitions/provider.js';
import type {
  ListSkillsFilter,
  SkillDefinition,
  SkillSummary,
} from '../definitions/skill.js';
import { type ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ProviderProtocol } from '../llm/types.js';
import type {
  InspectorConversationSummary,
  InspectorSessionView,
  SessionSummary,
  SessionSummaryStatus,
} from '../observation/views.js';
import { resolveWatchServerOptions, type WatchServerOptions } from '../observation/watch.js';
import type { InteractionHook } from '../runtime/interaction.js';
import {
  DEFAULT_MODEL_ERROR_POLICY,
  validateModelErrorPolicy,
  type DefaultModelErrorDecision,
  type ModelErrorContext,
  type ModelErrorDecision,
  type ModelErrorPolicy,
  type ModelErrorSnapshot,
  type ResolveModelErrorPolicy,
} from '../runtime/modelErrorPolicy.js';
import { convertFace, type McpToolSource } from '../runtime/tools/mcpTool.js';
import type {
  InspectorToolFactsOptions,
  InspectorToolValueOptions,
  SessionInspector,
} from '../session/inspector.js';
import type { TopologyPolicy } from '../session/registry.js';
import {
  getSessionServerControl,
  type ResolveCredential,
  type Session,
} from '../session/session.js';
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
import { VolumeLock } from '../storage/lock.js';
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
  assertNotReentrantForServer,
  CommitMutex,
  ToolRetirementTracker,
} from '../surface/concurrency.js';
import {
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
  buildHostSurfaceSnapshot,
  listServerSkills,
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
import { isJsonObject } from '../util/json.js';
import {
  asciiCompare,
  cloneAndFreezeProfile,
  createSessionLifecycle,
  deleteSessionLifecycle,
  forkSessionLifecycle,
  openSessionLifecycle,
  releaseSessionLock,
  SESSION_ID_SHAPE,
  type CreateSessionOptions,
  type ForkSessionOptions,
  type OpeningSessionEntry,
  type OpenSessionOptions,
  type SessionLifecycleContext,
} from './sessionLifecycle.js';
import { openPinnedInspectorAsync, scanClosedSessionSummaryAsync } from './sessionReadOnly.js';
import { executeSurfaceUpdate, SurfaceReadWriteGate } from './surfaceUpdate.js';

export { DEFAULT_MODEL_ERROR_POLICY };

export type {
  BindingFallbackContext,
  BindingFallbackDecision,
  BindingFallbackPhase,
  BindingFallbackPolicy,
  BindingFallbackReason,
  CreateSessionOptions,
  DefaultModelErrorDecision,
  ForkSessionOptions,
  InspectorConversationSummary,
  InspectorSessionView,
  InspectorToolFactsOptions,
  InspectorToolValueOptions,
  ListSkillsFilter,
  ListToolsFilter,
  ModelCapabilitySummary,
  ModelDefaultsSnapshot,
  ModelErrorContext,
  ModelErrorDecision,
  ModelErrorPolicy,
  ModelErrorSnapshot,
  OpenSessionOptions,
  ProfileModelDefaults,
  ResolveBindingFallback,
  ResolveModelErrorPolicy,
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
  WatchServerOptions,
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
  readonly modelErrorPolicy?: ModelErrorPolicy;
  readonly watch?: WatchServerOptions;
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
  const modelErrorPolicy = validateModelErrorPolicy(options.modelErrorPolicy);
  const watchDefaults = resolveWatchServerOptions(options.watch);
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

  const lifecycleCtx: SessionLifecycleContext = {
    dataDir: options.dataDir,
    storage,
    sessionsRoot,
    bindingFallback,
    modelErrorPolicy,
    watchDefaults,
    serverToken,
    retirementTracker,
    surfaceGate,
    protocol: options.protocol,
    resolveCredential: options.resolveCredential,
    onInteraction: options.onInteraction,
    resolveSpawn: options.resolveSpawn,
    topologyPolicy: options.topologyPolicy,
    openSessions,
    openByIdentity,
    sessionIdentity,
    sessionLocks,
    suppressUnlockOnClose,
    deletingSessions,
    deletingByIdentity,
    exclusiveSessionOps,
    openingSessions,
    forkReaders,
    inFlightDeletes,
    inFlightOpens,
    inFlightForks,
    isServerClosed: () => serverClosed,
    assertOpen,
    getCurrentSurface: () => currentSurface,
    availableHashFor,
  };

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

  const pathsFor = (sessionId: string): SessionPaths => sessionPathsOf(options.dataDir, storage, sessionId);

  const server: AgentServer = {
    createSession(createOpts?: CreateSessionOptions): Promise<Session> {
      return createSessionLifecycle(lifecycleCtx, createOpts);
    },

    openSession(sessionId: string, openOpts?: OpenSessionOptions): Promise<Session> {
      return openSessionLifecycle(lifecycleCtx, sessionId, openOpts);
    },

    forkSession(sourceSessionId: string, forkOpts?: ForkSessionOptions): Promise<Session> {
      return forkSessionLifecycle(lifecycleCtx, sourceSessionId, forkOpts);
    },

    deleteSession(sessionId: string): Promise<void> {
      return deleteSessionLifecycle(lifecycleCtx, sessionId);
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
      assertOpen();
      return Object.freeze([...currentSurface.profiles.values()].map(cloneAndFreezeProfile));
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
          releaseSessionLock(sessionLocks, sid);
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
