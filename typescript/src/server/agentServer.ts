/** AgentServer entrypoint: declarative Profiles, Providers, Tools, MCP sources, and Session lifecycle (zero IAM). */
import {
  closeSync,
  copyFileSync,
  existsSync,
  fsyncSync,
  linkSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
  writeSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import { convertFace, type McpToolSource } from '../definitions/mcpTool.js';
import type { ProfileDefinition } from '../definitions/profile.js';
import { type Provider } from '../definitions/provider.js';
import { type ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { defaultProtocol } from '../llm/defaultProtocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import {
  assertSupportedSessionSchema,
  CONVERSATION_PREFIX,
  CONV_PREFIX,
  parseConversationRecord,
  parseMessageKey,
  parseTurnKey,
  ROOT_CONVERSATION_ID,
  SESSION_META_KEY,
  SESSION_SCHEMA_VERSION,
  SIDEBAND_PREFIX,
  validateConversationMetadata,
} from '../records/conversation.js';
import { INTERACTION_PREFIX } from '../records/interaction.js';
import type { TaskBoardItemInput } from '../records/taskBoard.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  NODE_PREFIX,
  POINT_PREFIX,
  REWIND_PREFIX,
  visible,
  type VisibleRange,
} from '../records/timeline.js';
import { Journal, MAX_RECORD_BYTES } from '../storage/journal.js';
import {
  detectStorageLayoutMismatch,
  listStoredSessionIds,
  resolveStorageOptions,
  sessionPathsOf,
  sessionsRootOf,
  type SessionPaths,
  type StorageLayoutMode,
  type StorageLockScope,
  type StorageOptions,
} from '../storage/layout.js';
import { cleanupLockArtifacts, VolumeLock } from '../storage/lock.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject, onlyKeys, persistableReplacer } from '../util/json.js';
import {
  cleanupStagedSkillFiles,
  commitStagedSkillSnapshot,
  removeSkillSnapshot,
  scanSkillSnapshotStrict,
  stageSkillSnapshotFile,
  type LoadedSkillSnapshot,
} from '../core/model/skillCatalog.js';
import type { InteractionHook } from '../session/interactions.js';
import type { TopologyPolicy } from '../session/registry.js';
import {
  getSessionServerControl,
  Session,
  type ConversationToolWatchSnapshot,
  type ResolveCredential,
  type ResolveSpawnMetadata,
  type ResolveSpawnMetadataContext,
} from '../session/session.js';
import { pointReady } from '../session/timelineCommit.js';
import { implementationHash, sessionImplementationDescriptor } from './implementation.js';
import {
  assertNotReentrantForServer,
  buildHostSurfaceSnapshot,
  CommitMutex,
  diffHostSurfaceSnapshots,
  listServerTools,
  ToolRetirementTracker,
  type HostSurfaceSnapshot,
  type ListToolsFilter,
  type ServerToolView,
  type ToolGroupUpdate,
  type UpdateSurfacePatch,
  type UpdateSurfaceResult,
} from './surface.js';

export type {
  ListToolsFilter,
  ResolveSpawnMetadata,
  ResolveSpawnMetadataContext,
  ServerToolView,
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
  readonly mcpSources?: readonly McpToolSource[];
  readonly resolveCredential: ResolveCredential;
  readonly protocol?: ProviderProtocol;
  readonly workspaceInstructions?: string;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawnMetadata?: ResolveSpawnMetadata;
  readonly topologyPolicy?: TopologyPolicy;
  readonly defaultProfileId?: string;
};

export type CreateSessionOptions = {
  readonly sessionId?: string;
  readonly profileId?: string;
  readonly metadata?: Record<string, unknown>;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly maxSessionTokens?: number | null;
};

export type ForkSessionOptions = {
  readonly pointId?: string;
  readonly newSessionId?: string;
  readonly metadata?: Record<string, unknown>;
};

export type AgentServer = {
  createSession(options?: CreateSessionOptions): Promise<Session>;
  openSession(sessionId: string): Promise<Session>;
  forkSession(sourceSessionId: string, options?: ForkSessionOptions): Promise<Session>;
  deleteSession(sessionId: string): Promise<void>;
  listSessions(): string[];
  profiles(): readonly ProfileDefinition[];
  listTools(filter?: ListToolsFilter): ServerToolView[];
  updateSurface(patch: UpdateSurfacePatch): Promise<UpdateSurfaceResult>;
  close(): Promise<void>;
};

const UPDATE_SURFACE_KEYS = [
  'providers',
  'profiles',
  'defaultProfileId',
  'registeredTools',
  'toolGroups',
  'workspaceInstructions',
  'refreshOpenSessionSkills',
] as const;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Reader-writer gate coordinating concurrent session opens (readers) with atomic `updateSurface` (writer). */
class SurfaceReadWriteGate {
  private activeReaders = 0;
  private writerActive = false;
  private waitingWriters = 0;
  private readonly readerQueue: Array<() => void> = [];
  private readonly writerQueue: Array<() => void> = [];

  async acquireRead(): Promise<() => void> {
    if (this.writerActive || this.waitingWriters > 0) {
      await new Promise<void>(resolve => this.readerQueue.push(resolve));
      // `activeReaders` was already incremented synchronously when `releaseWrite()` woke us.
    } else {
      this.activeReaders += 1;
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.activeReaders -= 1;
      if (this.activeReaders === 0 && this.writerQueue.length > 0) {
        this.writerActive = true;
        const wake = this.writerQueue.shift()!;
        wake();
      }
    };
  }

  async acquireWrite(): Promise<() => void> {
    this.waitingWriters += 1;
    if (this.writerActive || this.activeReaders > 0) {
      await new Promise<void>(resolve => this.writerQueue.push(resolve));
    } else {
      this.writerActive = true;
    }
    this.waitingWriters -= 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.writerActive = false;
      if (this.writerQueue.length > 0) {
        this.writerActive = true;
        const wake = this.writerQueue.shift()!;
        wake();
      } else {
        const readers = this.readerQueue.splice(0);
        this.activeReaders += readers.length;
        for (const wake of readers) wake();
      }
    };
  }
}

const SESSION_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;
const SHA256_HEX = /^[0-9a-f]{64}$/;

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

/** Extract the authoritative persisted `session:meta.sessionId` if present in loaded records. */
function persistedSessionIdOf(records: ReadonlyMap<string, unknown>): string | null {
  const meta = records.get(SESSION_META_KEY);
  return isJsonObject(meta) && typeof meta.sessionId === 'string' ? meta.sessionId : null;
}

/** Zero-side-effect first-line pre-check: rejects case-alias mismatches (`404 session-not-found`)
 *  AND unsupported `schemaVersion !== SESSION_SCHEMA_VERSION` (`409 session-schema-unsupported`)
 *  strictly BEFORE `new Journal(...)` can touch `index/manifest.json`, truncate a tail, or reject
 *  future v6 record shapes as `503 corrupt-session`. */
function verifyFirstLineSessionMeta(journalPathOrBuf: string | Buffer, expectedSessionId: string): void {
  let raw: Buffer;
  if (typeof journalPathOrBuf === 'string') {
    try {
      raw = readFileSync(journalPathOrBuf);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
      }
      return;
    }
  } else {
    raw = journalPathOrBuf;
  }
  const nl = raw.indexOf(0x0a);
  const firstLine = nl >= 0 ? raw.subarray(0, nl) : raw;
  if (firstLine.length === 0) return;
  try {
    const row = JSON.parse(firstLine.toString('utf8')) as { changes?: Array<{ id?: unknown; value?: unknown }> };
    if (!Array.isArray(row?.changes)) return;
    for (const ch of row.changes) {
      if (ch?.id === SESSION_META_KEY && isJsonObject(ch.value)) {
        if (typeof ch.value.sessionId === 'string' && ch.value.sessionId !== expectedSessionId) {
          throw new ServiceError('session-not-found', 404, { sessionId: expectedSessionId });
        }
        if (
          typeof ch.value.schemaVersion === 'number'
          && Number.isSafeInteger(ch.value.schemaVersion)
          && ch.value.schemaVersion >= 1
          && ch.value.schemaVersion !== SESSION_SCHEMA_VERSION
        ) {
          throw new ServiceError('session-schema-unsupported', 409, {
            found: ch.value.schemaVersion,
            supported: SESSION_SCHEMA_VERSION,
          });
        }
        return;
      }
    }
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    // Defer corrupt-line handling to Journal cold replay.
  }
}

/** Extract exact on-disk artifact filenames required by storage-owned schema slots of rewritten forked journal changes.
 *  Never descends into opaque user/business payloads (`metadata`, inline `evidence.value`, inline `prepared`, `turn.output`, `content`). */
function collectRequiredArtifacts(
  changes: ReadonlyArray<{ readonly id: string; readonly value: unknown }>,
): { readonly mainFiles: Set<string>; readonly responseFiles: Set<string> } {
  const mainFiles = new Set<string>();
  const responseFiles = new Set<string>();

  const checkArgsMarkerString = (raw: unknown): void => {
    if (typeof raw !== 'string' || !raw.startsWith('{"argumentsRef":"') || !raw.endsWith('}')) return;
    try {
      const parsed = JSON.parse(raw) as Record<string, unknown>;
      if (
        isJsonObject(parsed)
        && Object.keys(parsed).length === 2
        && typeof parsed.argumentsRef === 'string'
        && SHA256_HEX.test(parsed.argumentsRef)
        && typeof parsed.bytes === 'number'
      ) {
        mainFiles.add(`${parsed.argumentsRef}.json`);
      }
    } catch {
      // Not a valid argumentsRef marker string.
    }
  };

  const checkImageParts = (parts: unknown): void => {
    if (!Array.isArray(parts)) return;
    for (const part of parts) {
      if (isJsonObject(part) && part.type === 'image' && typeof part.artifactRef === 'string' && SHA256_HEX.test(part.artifactRef)) {
        mainFiles.add(`${part.artifactRef}.bin`);
      }
    }
  };

  const checkToolCallArgs = (toolCalls: unknown): void => {
    if (!Array.isArray(toolCalls)) return;
    for (const tc of toolCalls) {
      if (isJsonObject(tc)) checkArgsMarkerString(tc.arguments);
    }
  };

  for (const ch of changes) {
    const val = ch.value;
    if (!isJsonObject(val)) continue;

    if (ch.id.startsWith('request:')) {
      if (
        isJsonObject(val.resultBody)
        && Object.keys(val.resultBody).length === 2
        && typeof val.resultBody.artifactRef === 'string'
        && SHA256_HEX.test(val.resultBody.artifactRef)
        && typeof val.resultBody.bytes === 'number'
      ) {
        responseFiles.add(`${val.resultBody.artifactRef}.json`);
      }
      if (Array.isArray(val.messages)) {
        for (const msg of val.messages) {
          if (!isJsonObject(msg)) continue;
          checkImageParts(msg.parts);
          checkToolCallArgs(msg.toolCalls);
        }
      }
      continue;
    }

    if (ch.id.startsWith('call:')) {
      if (
        isJsonObject(val.evidence)
        && Object.keys(val.evidence).length === 2
        && typeof val.evidence.artifactRef === 'string'
        && SHA256_HEX.test(val.evidence.artifactRef)
        && typeof val.evidence.bytes === 'number'
      ) {
        mainFiles.add(`${val.evidence.artifactRef}.json`);
      }
      if (
        isJsonObject(val.prepared)
        && Object.keys(val.prepared).length === 2
        && typeof val.prepared.preparedRef === 'string'
        && SHA256_HEX.test(val.prepared.preparedRef)
        && typeof val.prepared.bytes === 'number'
      ) {
        mainFiles.add(`${val.prepared.preparedRef}.json`);
      }
      checkArgsMarkerString(val.rawArguments);
      if (
        isJsonObject(val.continuation)
        && typeof val.continuation.digest === 'string'
        && SHA256_HEX.test(val.continuation.digest)
        && (val.continuation.kind === 'evidence' || val.continuation.kind === 'projection')
      ) {
        mainFiles.add(`${val.continuation.digest}.json`);
      }
      checkImageParts(val.receiptParts);
      continue;
    }

    if (parseMessageKey(ch.id) !== null) {
      checkImageParts(val.parts);
      checkToolCallArgs(val.toolCalls);
      continue;
    }

    if (ch.id.includes(':pending-directive:')) {
      if (isJsonObject(val.reduced)) {
        checkImageParts(val.reduced.messageParts);
      }
      continue;
    }

    if (ch.id.startsWith('attempt:')) {
      checkToolCallArgs(val.toolCalls);
    }
  }
  return { mainFiles, responseFiles };
}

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
  if (options.resolveSpawnMetadata !== undefined && typeof options.resolveSpawnMetadata !== 'function') {
    throw new ServiceError('invalid-server-config', 400, { field: 'resolveSpawnMetadata' });
  }
  if (options.toolGroups !== undefined && !isJsonObject(options.toolGroups)) {
    throw new ServiceError('invalid-tool', 400, { field: 'toolGroups' });
  }
  const storage = resolveStorageOptions(options.storage);
  const mcpSources = [...(options.mcpSources ?? [])];
  const initialDefaultProfileId = options.defaultProfileId ?? options.profiles[0]!.id;

  // Validate config upfront BEFORE acquiring volume lock or creating directories.
  // When no `mcpSources` are present, validate the entire HostSurfaceSnapshot immediately.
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
      workspaceInstructions: options.workspaceInstructions,
    });
  } else {
    // Pre-validate providers, profiles, delegation targets, defaultProfileId, and toolGroups syntax before touching disk.
    // Core `Profile.tools` membership is validated again after `mcpSources` connect.
    buildHostSurfaceSnapshot({
      generation: 1,
      providers: options.providers,
      profiles: options.profiles.map(p => ({ ...p, tools: [], deferredTools: undefined, toolScheduling: p.toolScheduling === undefined ? undefined : { ...p.toolScheduling, serialTools: undefined } })),
      defaultProfileId: initialDefaultProfileId,
      startupMcpTools: [],
      staticRegisteredTools: options.registeredTools ?? [],
      ...(options.toolGroups === undefined ? {} : { toolGroupPatch: options.toolGroups }),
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

  // Connect optional MCP tool sources ONLY AFTER config, lock ownership, and layout checks succeed;
  // close any connected MCP sources and release volumeLock if assembly fails.
  const connectedMcp: McpToolSource[] = [];
  let currentSurface: HostSurfaceSnapshot;
  try {
    if (initialSurface !== null) {
      currentSurface = initialSurface;
    } else {
      const startupMcpTools: ToolDefinition[] = [];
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

  const availableHashForSurface = (surface: HostSurfaceSnapshot, seedProfileIds: string | Iterable<string>): string => {
    const descriptor = sessionImplementationDescriptor(
      seedProfileIds,
      surface.profiles,
      surface.providers,
      surface.coreTools,
      surface.workspaceInstructions,
    );
    return implementationHash(descriptor);
  };

  const availableHashFor = (seedProfileIds: string | Iterable<string>): string =>
    availableHashForSurface(currentSurface, seedProfileIds);

  const openSessions = new Map<string, Session>();
  const openByIdentity = new Map<string, string>();
  const sessionIdentity = new Map<string, string>();
  const sessionLocks = new Map<string, VolumeLock>();
  const suppressUnlockOnClose = new Set<string>();
  const deletingSessions = new Set<string>();
  const deletingByIdentity = new Set<string>();
  const inFlightDeletes = new Set<Promise<void>>();
  const inFlightUpdates = new Set<Promise<unknown>>();
  let serverClosed = false;
  let serverClosePromise: Promise<void> | null = null;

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

  const pathsFor = (sessionId: string): SessionPaths => sessionPathsOf(options.dataDir, storage, sessionId);

  const assertOpen = (): void => {
    if (serverClosed) throw new ServiceError('server-closed', 503);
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

  /** Atomically retire a held session lock file in `'flat'` layout BEFORE releasing the lock (prevents split-brain unlink races). */
  const releaseAndRemoveHeldFlatLock = (lock: VolumeLock, lockDir: string, lockPath: string): void => {
    let stagedLockPath: string | null = null;
    try {
      const candidate = join(lockDir, `.delete-lock-${newRef()}`);
      renameSync(lockPath, candidate);
      stagedLockPath = candidate;
    } catch {
      // On platforms that refuse renaming an open file (e.g. Windows), fall back to best-effort post-close cleanup.
    }
    try {
      lock.close();
    } catch {
      // Best-effort release during cleanup.
    }
    if (stagedLockPath !== null) {
      cleanupLockArtifacts(stagedLockPath);
      // Also clean any SQLite journal sidecar that may have been left at the original name on rollback.
      for (const suffix of ['-journal', '-wal', '-shm']) {
        try {
          rmSync(`${lockPath}${suffix}`, { force: true });
        } catch {
          // Ignore best-effort sidecar cleanup.
        }
      }
    } else if (process.platform === 'win32') {
      // Only Windows (which forbids deleting open files held by concurrent owners) allows post-close fallback unlink.
      cleanupLockArtifacts(lockPath);
    }
  };

  /** Clean up a session directory or flat artifacts WHILE holding its lock to prevent post-unlock wipe / split-brain races. */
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
          removeSkillSnapshot(paths.journalPath, paths.skillsPath);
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
        removeSkillSnapshot(paths.journalPath, paths.skillsPath);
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

    // Flat layout: remove only explicit session paths — NEVER recursive rmSync(join(sessionsRoot, sessionId))
    // because a sibling lock file like `foo.lock` is a valid sessionId name!
    try {
      rmSync(paths.journalPath, { force: true });
      rmSync(paths.artifactsDir, { recursive: true, force: true });
      try {
        rmdirSync(join(sessionsRoot, paths.sessionId));
      } catch {
        // Only removes the empty `<sid>/` directory; refuses regular files (such as `<other>.lock`) and non-empty dirs.
      }
      rmSync(paths.responseArtifactsDir, { recursive: true, force: true });
      rmSync(paths.indexDir, { recursive: true, force: true });
      removeSkillSnapshot(paths.journalPath, paths.skillsPath);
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

  const attachOpenedSession = (
    sessionId: string,
    paths: SessionPaths,
    acquiredLock: VolumeLock | null,
    releaseLockOnError = true,
  ): Session => {
    let journal: Journal | null = null;
    try {
      verifyFirstLineSessionMeta(paths.journalPath, sessionId);
      journal = new Journal(paths.journalPath, {
        sessionId,
        responseArtifactsDir: paths.responseArtifactsDir,
        indexDir: paths.indexDir,
      });
      const persistedSid = persistedSessionIdOf(journal.records);
      if (persistedSid !== null && persistedSid !== sessionId) {
        throw new ServiceError('session-not-found', 404, { sessionId });
      }
      // Strictly check `session:meta.schemaVersion === 5` BEFORE parsing ANY `conversation:*` record!
      assertSupportedSessionSchema(journal.records);
      const persistedProfileIds = new Set<string>();
      for (const [key, val] of journal.records) {
        if (!key.startsWith(CONVERSATION_PREFIX) || !isJsonObject(val)) continue;
        const cid = key.slice(CONVERSATION_PREFIX.length);
        persistedProfileIds.add(parseConversationRecord(cid, val).profileKey);
      }
      if (persistedProfileIds.size === 0) persistedProfileIds.add(currentSurface.defaultProfileId);
      const availableHash = availableHashFor(persistedProfileIds);
      const session = new Session({
        sessionId,
        journal,
        getSurface: () => currentSurface,
        serverToken,
        retirementTracker,
        protocol: options.protocol ?? defaultProtocol,
        resolveCredential: options.resolveCredential,
        availableHash,
        computeAvailableHash: profileIds => availableHashFor(profileIds),
        onInteraction: options.onInteraction,
        resolveSpawnMetadata: options.resolveSpawnMetadata,
        topologyPolicy: options.topologyPolicy,
        artifactsDir: paths.artifactsDir,
        skillsPath: paths.skillsPath,
        onClose: () => {
          openSessions.delete(sessionId);
          untrackOpenIdentity(sessionId);
          if (!suppressUnlockOnClose.has(sessionId)) {
            releaseSessionLock(sessionId);
          }
        },
      });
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

  const server: AgentServer = {
    async createSession(createOpts: CreateSessionOptions = {}): Promise<Session> {
      assertOpen();
      const releaseRead = await surfaceGate.acquireRead();
      try {
        assertOpen();
        const sessionId = createOpts.sessionId ?? newRef();
        if (!SESSION_ID_SHAPE.test(sessionId)) {
          throw new ServiceError('invalid-session-id', 400, { sessionId });
        }
        if (deletingSessions.has(sessionId)) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const profileId = createOpts.profileId ?? currentSurface.defaultProfileId;
        if (!currentSurface.profiles.has(profileId)) {
          throw new ServiceError('profile-not-found', 404, { profileId });
        }
        const paths = pathsFor(sessionId);
        if (openSessions.has(sessionId) || existsSync(paths.journalPath)) {
          throw new ServiceError('session-already-exists', 409, { sessionId });
        }
        let acquiredLock: VolumeLock | null = null;
        let dirCreated = false;
        if (storage.lockScope === 'session') {
          const res = acquireNewSessionLock(paths);
          acquiredLock = res.lock;
          dirCreated = res.dirCreated;
        } else {
          dirCreated = paths.sessionDir !== null && !existsSync(paths.sessionDir);
        }
        const availableHash = availableHashFor(profileId);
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
              journal,
              getSurface: () => currentSurface,
              serverToken,
              retirementTracker,
              protocol: options.protocol ?? defaultProtocol,
              resolveCredential: options.resolveCredential,
              availableHash,
              computeAvailableHash: profileIds => availableHashFor(profileIds),
              onInteraction: options.onInteraction,
              resolveSpawnMetadata: options.resolveSpawnMetadata,
              topologyPolicy: options.topologyPolicy,
              artifactsDir: paths.artifactsDir,
              skillsPath: paths.skillsPath,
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
              metadata: createOpts.metadata,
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
        releaseRead();
      }
    },

    async openSession(sessionId: string): Promise<Session> {
      assertOpen();
      const releaseRead = await surfaceGate.acquireRead();
      try {
        assertOpen();
        if (!SESSION_ID_SHAPE.test(sessionId)) {
          throw new ServiceError('invalid-session-id', 400, { sessionId });
        }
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
        const paths = pathsFor(sessionId);
        if (!existsSync(paths.journalPath)) {
          throw new ServiceError('session-not-found', 404, { sessionId });
        }
        const existingIdent = fileIdentityOf(paths.journalPath);
        if (existingIdent !== null) {
          if (deletingByIdentity.has(existingIdent)) {
            throw new ServiceError('session-busy', 409, { sessionId });
          }
          const ownerSid = openByIdentity.get(existingIdent);
          if (ownerSid !== undefined && ownerSid !== sessionId) {
            throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
          }
        }
        const acquiredLock = storage.lockScope === 'session' ? acquireExistingSessionLock(paths) : null;
        return attachOpenedSession(sessionId, paths, acquiredLock);
      } finally {
        releaseRead();
      }
    },

    async forkSession(sourceSessionId: string, forkOpts: ForkSessionOptions = {}): Promise<Session> {
      assertOpen();
      const releaseRead = await surfaceGate.acquireRead();
      try {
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
      if (deletingSessions.has(sourceSessionId) || deletingSessions.has(newSessionId)) {
        throw new ServiceError('session-busy', 409, { sessionId: deletingSessions.has(sourceSessionId) ? sourceSessionId : newSessionId });
      }
      const sourcePaths = pathsFor(sourceSessionId);
      const existingSource = openSessions.get(sourceSessionId);
      if (existingSource !== undefined && existingSource.isClosed) {
        throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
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
      const cleanMetadata = validateConversationMetadata(forkOpts.metadata);

      const resolveVisibleForNode = (
        timeline: ReturnType<typeof checkedTimeline>,
        nodeId: string,
      ): ReturnType<typeof visible> => {
        const cur = timeline.current === null ? null : visible(timeline, timeline.current.branchId, nodeId);
        if (cur !== null) return cur;
        for (const br of timeline.branches.values()) {
          const found = visible(timeline, br.branchId, nodeId);
          if (found !== null) return found;
        }
        return null;
      };

      // Head fork (no pointId) holds an exclusive source lock through artifact copy in session-lock mode;
      // historical safePoint fork reads committed lines strictly read-only without blocking an active writer.
      const sourceLock = (
        existingSource === undefined
        && storage.lockScope === 'session'
        && forkOpts.pointId === undefined
      )
        ? acquireExistingSessionLock(sourcePaths)
        : null;

      try {
        let targetSeq: number;
        let cutRange: VisibleRange | null;
        let rawBuf: Buffer;

        if (existingSource !== undefined) {
          const timeline = checkedTimeline(existingSource.journal.records);
          if (forkOpts.pointId === undefined) {
            const range = visible(timeline);
            const snap = range?.seqs === null || range === null
              ? existingSource.journal.records
              : existingSource.journal.snapshot({ seqs: range.seqs });
            if (existingSource.hasActiveWork() || !pointReady(snap)) {
              throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
            }
            targetSeq = range?.untilSeq ?? existingSource.journal.seq;
            cutRange = range;
          } else {
            const point = timeline.points.get(forkOpts.pointId);
            if (point === undefined) {
              throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
            }
            const targetNode = timeline.nodes.get(point.nodeId);
            if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
            const resolved = resolveVisibleForNode(timeline, point.nodeId);
            if (resolved === null) {
              throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
            }
            targetSeq = targetNode.seq;
            cutRange = resolved;
          }
          rawBuf = readFileSync(sourcePaths.journalPath);
        } else {
          let tempJournal: Journal | null = null;
          try {
            try {
              rawBuf = readFileSync(sourcePaths.journalPath);
            } catch (error) {
              if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
                throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
              }
              throw new ServiceError('storage-failed', 503);
            }
            verifyFirstLineSessionMeta(rawBuf, sourceSessionId);
            tempJournal = new Journal(sourcePaths.journalPath, {
              sessionId: sourceSessionId,
              responseArtifactsDir: sourcePaths.responseArtifactsDir,
              indexDir: sourcePaths.indexDir,
              readOnly: true,
              initialData: rawBuf,
            });
            const persistedSourceSid = persistedSessionIdOf(tempJournal.records);
            if (persistedSourceSid !== null && persistedSourceSid !== sourceSessionId) {
              throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
            }
            assertSupportedSessionSchema(tempJournal.records);
            const timeline = checkedTimeline(tempJournal.records);
            if (forkOpts.pointId === undefined) {
              const range = visible(timeline);
              const snap = range?.seqs === null || range === null
                ? tempJournal.records
                : tempJournal.snapshot({ seqs: range.seqs });
              if (!pointReady(snap)) {
                throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
              }
              targetSeq = range?.untilSeq ?? tempJournal.seq;
              cutRange = range;
            } else {
              const point = timeline.points.get(forkOpts.pointId);
              if (point === undefined) {
                throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
              }
              const targetNode = timeline.nodes.get(point.nodeId);
              if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
              const resolved = resolveVisibleForNode(timeline, point.nodeId);
              if (resolved === null) {
                throw new ServiceError('safe-point-not-found', 404, { pointId: forkOpts.pointId });
              }
              targetSeq = targetNode.seq;
              cutRange = resolved;
            }
          } finally {
            tempJournal?.close();
          }
        }

        if (!Number.isSafeInteger(targetSeq) || targetSeq < 1) {
          throw new ServiceError('corrupt-session', 503);
        }

        const visibleSeqs = cutRange?.seqs ?? null;
        const completeBytes = rawBuf.lastIndexOf(0x0a) + 1;
        const rawText = completeBytes > 0 ? rawBuf.subarray(0, completeBytes).toString('utf8') : '';
        const rawLines = rawText.split('\n').filter(line => line.length > 0);
        if (rawLines.length < targetSeq) {
          throw new ServiceError('corrupt-session', 503);
        }
        const prefixRows = rawLines.slice(0, targetSeq).map((line, index) => {
          const row = JSON.parse(line) as { version: number; seq: number; changes: Array<{ id: string; value: unknown }> };
          if (row.seq !== index + 1 || !Array.isArray(row.changes)) {
            throw new ServiceError('corrupt-session', 503);
          }
          return row;
        });

        const filteredRows = visibleSeqs === null
          ? prefixRows
          : prefixRows.filter(row => visibleSeqs.has(row.seq));
        if (filteredRows.length === 0) {
          throw new ServiceError('corrupt-session', 503);
        }

        const oldSeqList = filteredRows.map(r => r.seq);
        const seqMap = new Map<number, number>();
        for (let i = 0; i < filteredRows.length; i += 1) {
          seqMap.set(filteredRows[i]!.seq, i + 1);
        }
        const remapSeq = (s: number): number => {
          if (!Number.isSafeInteger(s) || s <= 0) return 0;
          const hit = seqMap.get(s);
          if (hit !== undefined) return hit;
          let mapped = 1;
          for (let i = 0; i < oldSeqList.length; i += 1) {
            if (oldSeqList[i]! <= s) mapped = i + 1;
            else break;
          }
          return mapped;
        };

        const forkBranchId = cutRange?.branchId ?? newRef();
        const visibleNodeSet = cutRange !== null && cutRange.nodes.length > 0 ? new Set(cutRange.nodes) : null;
        const rootNodeId = cutRange?.nodes[0];

        let rootConversationId = ROOT_CONVERSATION_ID;
        for (const ch of filteredRows[0]!.changes) {
          if (ch.id === SESSION_META_KEY && isJsonObject(ch.value) && typeof ch.value.rootConversationId === 'string') {
            rootConversationId = ch.value.rootConversationId;
          }
        }
        const rootConvKey = `${CONVERSATION_PREFIX}${rootConversationId}`;

        let lastVisibleMetaNewSeq = 1;
        let lastVisibleRootConvNewSeq = 1;
        for (let i = 0; i < filteredRows.length; i += 1) {
          const newSeq = i + 1;
          for (const ch of filteredRows[i]!.changes) {
            if (ch.id === SESSION_META_KEY) lastVisibleMetaNewSeq = newSeq;
            if (ch.id === rootConvKey) lastVisibleRootConvNewSeq = newSeq;
          }
        }

        const serializedLines: string[] = [];
        const allRewrittenChanges: Array<{ id: string; value: unknown }> = [];
        for (let i = 0; i < filteredRows.length; i += 1) {
          const row = filteredRows[i]!;
          const newSeq = i + 1;
          let rowNodeId: string | undefined = cutRange?.nodes[i];
          const rewrittenChanges: Array<{ id: string; value: unknown }> = [];

          for (const ch of row.changes) {
            // Drop stale multi-branch / rewind markers so the forked session opens onto one clean unfrozen branch.
            if (
              ch.id.startsWith(BRANCH_PREFIX)
              || ch.id === CURRENT_KEY
              || ch.id.startsWith(REWIND_PREFIX)
              || ch.id.startsWith('rewind-op:')
            ) {
              continue;
            }
            if (ch.id.startsWith(POINT_PREFIX) && isJsonObject(ch.value)) {
              if (visibleNodeSet !== null && typeof ch.value.nodeId === 'string' && !visibleNodeSet.has(ch.value.nodeId)) {
                continue;
              }
              rewrittenChanges.push(ch);
              continue;
            }
            if (ch.id.startsWith(NODE_PREFIX) && isJsonObject(ch.value)) {
              const nid = typeof ch.value.nodeId === 'string' ? ch.value.nodeId : ch.id.slice(NODE_PREFIX.length);
              rowNodeId = nid;
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  seq: newSeq,
                  depth: newSeq,
                },
              });
              continue;
            }
            if (ch.id === SESSION_META_KEY && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  sessionId: newSessionId,
                  ...(cleanMetadata !== undefined && newSeq === lastVisibleMetaNewSeq
                    ? { metadata: clone(cleanMetadata) }
                    : {}),
                },
              });
              continue;
            }
            if (ch.id.startsWith(CONVERSATION_PREFIX) && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  activeBranchId: forkBranchId,
                  ...(ch.id === rootConvKey && cleanMetadata !== undefined && newSeq === lastVisibleRootConvNewSeq
                    ? { metadata: clone(cleanMetadata) }
                    : {}),
                },
              });
              continue;
            }
            if (ch.id.startsWith(INTERACTION_PREFIX) && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  sessionId: newSessionId,
                },
              });
              continue;
            }
            if (ch.id.startsWith(CONV_PREFIX) && ch.id.includes(':compaction:') && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  branchId: forkBranchId,
                  coveredThroughSeq: remapSeq(Number(ch.value.coveredThroughSeq ?? 1)),
                },
              });
              continue;
            }
            if (ch.id.startsWith(CONV_PREFIX) && ch.id.endsWith(':board') && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  lastUpdatedCommitSeq: remapSeq(Number(ch.value.lastUpdatedCommitSeq ?? 0)),
                },
              });
              continue;
            }
            if (parseTurnKey(ch.id) !== null && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  branchId: forkBranchId,
                },
              });
              continue;
            }
            if (ch.id.startsWith(SIDEBAND_PREFIX) && isJsonObject(ch.value)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  branchId: forkBranchId,
                  snapshotSeq: remapSeq(Number(ch.value.snapshotSeq ?? 0)),
                },
              });
              continue;
            }
            if (ch.id.startsWith('request:') && isJsonObject(ch.value) && isJsonObject(ch.value.owner)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  owner: {
                    ...ch.value.owner,
                    branchId: forkBranchId,
                  },
                },
              });
              continue;
            }
            if (ch.id.startsWith('directive:') && isJsonObject(ch.value) && isJsonObject(ch.value.result)) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  result: {
                    ...ch.value.result,
                    branchId: forkBranchId,
                  },
                },
              });
              continue;
            }
            if (
              ch.id.startsWith('post-event:')
              && isJsonObject(ch.value)
              && isJsonObject(ch.value.result)
              && typeof ch.value.result.commitSeq === 'number'
            ) {
              rewrittenChanges.push({
                id: ch.id,
                value: {
                  ...ch.value,
                  result: {
                    ...ch.value.result,
                    commitSeq: remapSeq(ch.value.result.commitSeq),
                  },
                },
              });
              continue;
            }
            rewrittenChanges.push(ch);
          }

          if (rootNodeId !== undefined && rowNodeId !== undefined) {
            rewrittenChanges.push({
              id: `${BRANCH_PREFIX}${forkBranchId}`,
              value: {
                branchId: forkBranchId,
                head: rowNodeId,
                baseHead: rootNodeId,
                createdSeq: 1,
              },
            });
            rewrittenChanges.push({
              id: CURRENT_KEY,
              value: {
                branchId: forkBranchId,
                head: rowNodeId,
              },
            });
          }

          for (const ch of rewrittenChanges) allRewrittenChanges.push(ch);
          const encoded = `${JSON.stringify({ version: row.version, seq: newSeq, changes: rewrittenChanges }, persistableReplacer)}\n`;
          if (Buffer.byteLength(encoded, 'utf8') > MAX_RECORD_BYTES) {
            throw new ServiceError('record-too-large', 413);
          }
          serializedLines.push(encoded);
        }

        const fullPayloadText = serializedLines.join('');
        const referencedDigests = new Set<string>(fullPayloadText.match(/[0-9a-f]{64}/g) ?? []);
        const required = collectRequiredArtifacts(allRewrittenChanges);

        const copyReferencedArtifacts = (
          srcDir: string,
          dstDir: string,
          requiredFiles: ReadonlySet<string>,
        ): void => {
          if (referencedDigests.size === 0 && requiredFiles.size === 0) return;
          if (!existsSync(srcDir)) {
            if (requiredFiles.size > 0) {
              if (!existsSync(sourcePaths.journalPath)) {
                throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
              }
              throw new ServiceError('storage-failed', 503);
            }
            return;
          }
          let createdDir = false;
          const copied = new Set<string>();
          let entries;
          try {
            entries = readdirSync(srcDir, { withFileTypes: true });
          } catch {
            if (!existsSync(sourcePaths.journalPath)) {
              throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
            }
            throw new ServiceError('storage-failed', 503);
          }
          for (const entry of entries) {
            if (!entry.isFile() || entry.name.startsWith('.')) continue;
            const dotIdx = entry.name.indexOf('.');
            const stem = dotIdx > 0 ? entry.name.slice(0, dotIdx) : entry.name;
            if (!referencedDigests.has(stem) && !requiredFiles.has(entry.name)) continue;
            if (!createdDir) {
              mkdirSync(dstDir, { recursive: true });
              createdDir = true;
            }
            const srcFile = join(srcDir, entry.name);
            const dstFile = join(dstDir, entry.name);
            if (!existsSync(dstFile)) {
              try {
                linkSync(srcFile, dstFile);
              } catch {
                try {
                  copyFileSync(srcFile, dstFile);
                } catch {
                  if (!existsSync(sourcePaths.journalPath)) {
                    throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
                  }
                  throw new ServiceError('storage-failed', 503);
                }
              }
            }
            copied.add(entry.name);
          }
          for (const reqFile of requiredFiles) {
            if (!copied.has(reqFile)) {
              if (!existsSync(sourcePaths.journalPath)) {
                throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
              }
              throw new ServiceError('storage-failed', 503);
            }
          }
        };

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
          mkdirSync(destJournalDir, { recursive: true });
          if (sourcePaths.responseArtifactsDir === sourcePaths.artifactsDir) {
            const unifiedRequired = new Set<string>([...required.mainFiles, ...required.responseFiles]);
            copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, unifiedRequired);
          } else {
            copyReferencedArtifacts(sourcePaths.artifactsDir, destPaths.artifactsDir, required.mainFiles);
            copyReferencedArtifacts(sourcePaths.responseArtifactsDir, destPaths.responseArtifactsDir, required.responseFiles);
          }
          if (existsSync(sourcePaths.skillsPath)) {
            try {
              copyFileSync(sourcePaths.skillsPath, destPaths.skillsPath);
            } catch {
              if (!existsSync(sourcePaths.journalPath)) {
                throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
              }
              throw new ServiceError('storage-failed', 503);
            }
          }

          const payload = Buffer.from(fullPayloadText, 'utf8');
          const fd = openSync(tempPath, 'wx');
          try {
            let offset = 0;
            while (offset < payload.length) {
              offset += writeSync(fd, payload, offset);
            }
            fsyncSync(fd);
          } finally {
            closeSync(fd);
          }
          renameSync(tempPath, destPaths.journalPath);

          // Hand off `destLock` directly into the opened Session inside rollback protection.
          return attachOpenedSession(newSessionId, destPaths, destLock, false);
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
        releaseRead();
      }
    },

    async deleteSession(sessionId: string): Promise<void> {
      assertOpen();
      if (!SESSION_ID_SHAPE.test(sessionId)) {
        throw new ServiceError('invalid-session-id', 400, { sessionId });
      }
      if (deletingSessions.has(sessionId)) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      deletingSessions.add(sessionId);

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
            try {
              await existing.close();
            } catch (closeErr) {
              // Ensure lock is never leaked in sessionLocks if close fails before deletion.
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
            // Verify canonical sessionId identity and persisted quiescence (`pointReady`) strictly read-only.
            let tempJournal: Journal | null = null;
            try {
              verifyFirstLineSessionMeta(paths.journalPath, sessionId);
              tempJournal = new Journal(paths.journalPath, {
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
              const snap = range?.seqs === null || range === null
                ? tempJournal.records
                : tempJournal.snapshot({ seqs: range.seqs });
              if (!pointReady(snap)) {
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

    profiles(): readonly ProfileDefinition[] {
      return [...currentSurface.profiles.values()];
    },

    listTools(filter?: ListToolsFilter): ServerToolView[] {
      assertOpen();
      return listServerTools(currentSurface, filter);
    },

    async updateSurface(patch: UpdateSurfacePatch): Promise<UpdateSurfaceResult> {
      assertOpen();
      assertNotReentrantForServer(serverToken);
      if (!isJsonObject(patch)) {
        throw new ServiceError('invalid-server-config', 400);
      }
      onlyKeys(patch, UPDATE_SURFACE_KEYS, 'invalid-server-config');
      if (patch.refreshOpenSessionSkills !== undefined && typeof patch.refreshOpenSessionSkills !== 'boolean') {
        throw new ServiceError('invalid-server-config', 400, { field: 'refreshOpenSessionSkills' });
      }
      if (
        patch.workspaceInstructions !== undefined
        && patch.workspaceInstructions !== null
        && typeof patch.workspaceInstructions !== 'string'
      ) {
        throw new ServiceError('invalid-server-config', 400, { field: 'workspaceInstructions' });
      }
      if (patch.toolGroups !== undefined && !isJsonObject(patch.toolGroups)) {
        throw new ServiceError('invalid-tool', 400, { field: 'toolGroups' });
      }

      const work = updateMutex.run(async (): Promise<UpdateSurfaceResult> => {
        const releaseWrite = await surfaceGate.acquireWrite();
        const heldReleases: Array<() => void> = [];
        try {
          assertOpen();
          // Lock order: `updateMutex` -> all open sessions' `commitMutex` in ascending `sessionId` order -> swap snapshot.
          const openEntries = [...openSessions.entries()]
            .filter(([, session]) => !session.isClosed)
            .sort((a, b) => asciiCompare(a[0], b[0]));

          const acquiredSessions: Array<{
            readonly sid: string;
            readonly session: Session;
            readonly ctrl: ReturnType<typeof getSessionServerControl>;
          }> = [];
          const heldMutexes: CommitMutex[] = [];

          for (const [sid, session] of openEntries) {
            const ctrl = getSessionServerControl(session);
            const rel = await ctrl.commitMutex.acquire();
            heldReleases.push(rel);
            if (!session.isClosed) {
              heldMutexes.push(ctrl.commitMutex);
              acquiredSessions.push({ sid, session, ctrl });
            }
          }

          // Re-filter after acquiring ALL session commit mutexes so a session that began closing
          // while awaiting later locks is skipped cleanly (no spurious `bindingFailures` or skill writes).
          const lockedSessions = acquiredSessions.filter(entry => !entry.session.isClosed);

          return await CommitMutex.runInContext(heldMutexes, serverToken, async () => {
            const prevSurface = currentSurface;
            const nextProviders = patch.providers ?? prevSurface.providers;
            const nextProfiles = patch.profiles ?? [...prevSurface.profiles.values()];
            const nextDefaultProfileId = patch.defaultProfileId ?? prevSurface.defaultProfileId;
            const nextStaticRegisteredTools = patch.registeredTools ?? prevSurface.staticRegisteredTools;
            const nextWorkspaceInstructions = patch.workspaceInstructions === undefined
              ? prevSurface.workspaceInstructions
              : patch.workspaceInstructions === null
                ? undefined
                : patch.workspaceInstructions;

            const candidate = buildHostSurfaceSnapshot({
              generation: prevSurface.generation,
              providers: nextProviders,
              profiles: nextProfiles,
              defaultProfileId: nextDefaultProfileId,
              startupMcpTools: prevSurface.startupMcpTools,
              staticRegisteredTools: nextStaticRegisteredTools,
              existingToolGroups: prevSurface.toolGroups,
              ...(patch.toolGroups === undefined ? {} : { toolGroupPatch: patch.toolGroups }),
              workspaceInstructions: nextWorkspaceInstructions,
              replacedCoreTools: patch.registeredTools !== undefined,
            });

            // Full-branch referential integrity checks across ALL open sessions BEFORE any mutation!
            // Only reject removals/narrowings introduced by *this* update so a cold-opened read-only
            // incompatible session (whose profile/model was deleted offline) never deadlocks unrelated updates.
            for (const { sid, ctrl } of lockedSessions) {
              const usedProfiles = ctrl.persistedProfileIdsAllBranches();
              for (const pendingPid of ctrl.pendingSpawnProfileIds()) {
                usedProfiles.add(pendingPid);
              }
              for (const pid of usedProfiles) {
                if (prevSurface.profiles.has(pid) && !candidate.profiles.has(pid)) {
                  throw new ServiceError('surface-in-use', 409, { sessionId: sid, profileId: pid });
                }
              }
              for (const ref of ctrl.referencedModelsAllBranches()) {
                if (prevSurface.modelCatalog.has(ref.model) && !candidate.modelCatalog.has(ref.model)) {
                  throw new ServiceError('model-in-use', 409, {
                    sessionId: sid,
                    conversationId: ref.conversationId,
                    model: ref.model,
                  });
                }
                const prevProfile = prevSurface.profiles.get(ref.profileKey);
                const nextProfile = candidate.profiles.get(ref.profileKey);
                if (prevProfile !== undefined && nextProfile === undefined) {
                  throw new ServiceError('surface-in-use', 409, { sessionId: sid, profileId: ref.profileKey });
                }
                if (prevProfile !== undefined && nextProfile !== undefined) {
                  const prevAllowed = new Set(prevProfile.models.allowed ?? [prevProfile.models.default]);
                  const nextAllowed = new Set(nextProfile.models.allowed ?? [nextProfile.models.default]);
                  if (prevAllowed.has(ref.model) && !nextAllowed.has(ref.model)) {
                    throw new ServiceError('model-in-use', 409, {
                      sessionId: sid,
                      conversationId: ref.conversationId,
                      profileId: ref.profileKey,
                      model: ref.model,
                    });
                  }
                }
              }
            }

            const diff = diffHostSurfaceSnapshots(prevSurface, candidate);
            const wantSkillRefresh = patch.refreshOpenSessionSkills === true;
            if (!diff.declarationsChanged && !diff.callbacksChanged && !wantSkillRefresh) {
              return {
                generation: prevSurface.generation,
                changed: false,
                retired: Promise.resolve(),
              };
            }

            // Phase 1 skill refresh: strict disk scan + stage `.skills-<ref>.tmp` + `fsync` for ALL open sessions BEFORE swap!
            let stagedSkillSnapshot: LoadedSkillSnapshot | null = null;
            const stagedSkillFiles: Array<{
              readonly sid: string;
              readonly session: Session;
              readonly ctrl: ReturnType<typeof getSessionServerControl>;
              readonly tempPath: string;
              readonly targetPath: string;
            }> = [];
            if (wantSkillRefresh) {
              try {
                const scanned = scanSkillSnapshotStrict(candidate.profiles.values());
                stagedSkillSnapshot = scanned;
                for (const { sid, session, ctrl } of lockedSessions) {
                  if (session.isClosed) continue;
                  const targetPath = ctrl.skillsSnapshotPath();
                  const tempPath = stageSkillSnapshotFile(targetPath, scanned);
                  stagedSkillFiles.push({ sid, session, ctrl, tempPath, targetPath });
                }
              } catch (err) {
                cleanupStagedSkillFiles(stagedSkillFiles.map(s => s.tempPath));
                throw err;
              }
            }

            // Capture compatibility & tool watch snapshots BEFORE swapping `currentSurface`.
            const wasCompatible = new Map<string, boolean>();
            const beforeWatch = new Map<string, Map<string, ConversationToolWatchSnapshot>>();
            for (const { sid, session, ctrl } of lockedSessions) {
              if (session.isClosed) continue;
              wasCompatible.set(sid, ctrl.isCompatible());
              if (diff.declarationsChanged) {
                beforeWatch.set(sid, ctrl.captureToolWatchStates());
              }
            }

            // Atomically swap snapshot (even on callback-only refresh where `declarationsChanged === false`!).
            const nextGeneration = diff.declarationsChanged
              ? prevSurface.generation + 1
              : prevSurface.generation;
            if (diff.declarationsChanged || diff.callbacksChanged) {
              currentSurface = { ...candidate, generation: nextGeneration };
            }
            const retired = retirementTracker.waitForDrain(diff.retiredTools);

            // Synchronously advance `BINDING_KEY` ONLY for sessions that were ALREADY `compatible === true` before update!
            const bindingFailures: Record<string, string> = {};
            for (const { sid, session, ctrl } of lockedSessions) {
              if (session.isClosed) continue;
              const profileIds = ctrl.persistedProfileIdsAllBranches();
              const seeds = profileIds.size > 0 ? profileIds : [currentSurface.defaultProfileId];
              const prevHash = availableHashForSurface(prevSurface, seeds);
              const nextHash = availableHashForSurface(currentSurface, seeds);
              if (wasCompatible.get(sid) === true && nextHash !== prevHash) {
                try {
                  ctrl.advanceBindingRecordLocked(nextHash);
                } catch (err) {
                  ctrl.updateAvailableHash(nextHash);
                  bindingFailures[sid] = err instanceof Error ? err.message : 'binding-write-failed';
                }
              } else {
                ctrl.updateAvailableHash(nextHash);
              }
            }

            // Phase 2 skill refresh: atomic `rename` + adopt in-memory snapshot under held `commitMutex`.
            const skillRefreshFailures: Record<string, string> = {};
            if (wantSkillRefresh && stagedSkillSnapshot !== null) {
              for (const staged of stagedSkillFiles) {
                if (staged.session.isClosed) {
                  cleanupStagedSkillFiles([staged.tempPath]);
                  continue;
                }
                try {
                  commitStagedSkillSnapshot(staged.tempPath, staged.targetPath);
                  staged.ctrl.adoptSkillSnapshot(stagedSkillSnapshot);
                } catch (err) {
                  cleanupStagedSkillFiles([staged.tempPath]);
                  skillRefreshFailures[staged.sid] = err instanceof Error ? err.message : 'skill-refresh-failed';
                }
              }
            }

            // Emit per-conversation transient `tools_changed` watch events ONLY on declaration changes!
            if (diff.declarationsChanged) {
              for (const { sid, session, ctrl } of lockedSessions) {
                if (session.isClosed) continue;
                const before = beforeWatch.get(sid);
                if (before !== undefined) {
                  ctrl.emitToolsChangedDiff(before, nextGeneration);
                }
              }
            }

            return {
              generation: nextGeneration,
              changed: diff.declarationsChanged,
              retired,
              ...(wantSkillRefresh ? { skillsRefreshed: Object.keys(skillRefreshFailures).length === 0 } : {}),
              ...(Object.keys(bindingFailures).length === 0 ? {} : { bindingFailures }),
              ...(Object.keys(skillRefreshFailures).length === 0 ? {} : { skillRefreshFailures }),
            };
          });
        } finally {
          for (let i = heldReleases.length - 1; i >= 0; i -= 1) {
            heldReleases[i]!();
          }
          releaseWrite();
        }
      });

      inFlightUpdates.add(work);
      try {
        return await work;
      } finally {
        inFlightUpdates.delete(work);
      }
    },

    close(): Promise<void> {
      if (serverClosePromise !== null) return serverClosePromise;
      serverClosed = true;
      serverClosePromise = (async () => {
        for (const pendingUpdate of [...inFlightUpdates]) {
          await pendingUpdate.catch(() => undefined);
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
