/** Non-blocking Session lifecycle operations (`createSession`, `openSession`, `forkSession`, `deleteSession`), lock ownership, and read-only Profile cloning (Layer 5). */
import {
  existsSync,
  realpathSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
} from 'node:fs';
import { dirname, join } from 'node:path';
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { ProfileDefinition, ResolveSpawn } from '../definitions/profile.js';
import type { TaskBoardItemInput } from '../definitions/taskBoard.js';
import { ServiceError } from '../errors/serviceError.js';
import { defaultProtocol } from '../llm/defaultProtocol.js';
import type { ProviderProtocol } from '../llm/types.js';
import {
  assertSupportedSessionSchema,
  validateConversationMetadata,
} from '../records/conversation.js';
import { checkedTimeline, pointReady, visible } from '../records/timeline.js';
import { resolveInitialBinding } from '../runtime/context/selection.js';
import type { InteractionHook } from '../runtime/interaction.js';
import type { TopologyPolicy } from '../session/registry.js';
import {
  getSessionJournalForInternal,
  getSessionServerControl,
  Session,
  type ResolveCredential,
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
  sessionPathsOf,
  type ResolvedStorageOptions,
  type SessionPaths,
} from '../storage/layout.js';
import { cleanupLockArtifacts, VolumeLock } from '../storage/lock.js';
import type { BindingFallbackPolicy } from '../surface/bindingFallback.js';
import type { ToolRetirementTracker } from '../surface/concurrency.js';
import {
  extractActiveBranchImplementationSeeds,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { isJsonObject, onlyKeys } from '../util/json.js';
import type { SurfaceReadWriteGate } from './surfaceUpdate.js';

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

export const SESSION_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/;

export function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function deepCloneAndFreeze<T>(value: T): T {
  if (value === null || typeof value !== 'object') return value;
  if (Array.isArray(value)) {
    return Object.freeze(value.map(item => deepCloneAndFreeze(item))) as unknown as T;
  }
  const proto = Object.getPrototypeOf(value);
  if (proto !== Object.prototype && proto !== null) {
    return value;
  }
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
    out[k] = deepCloneAndFreeze(v);
  }
  return Object.freeze(out) as unknown as T;
}

/** Deep-clone and recursively freeze a `ProfileDefinition` (preserving function callbacks) so host callers cannot mutate live surface state. */
export function cloneAndFreezeProfile(profile: ProfileDefinition): ProfileDefinition {
  return deepCloneAndFreeze(profile);
}

/** Stable on-disk identity for a journal file (guards against case-insensitive FS aliasing on macOS/Windows). */
export function fileIdentityOf(path: string): string | null {
  try {
    const st = statSync(path, { bigint: true });
    if (st.ino !== 0n) return `${st.dev}:${st.ino}`;
    const real = typeof realpathSync.native === 'function' ? realpathSync.native(path) : realpathSync(path);
    return real.toLowerCase();
  } catch {
    return null;
  }
}

export type OpeningWaiter = {
  settled: boolean;
  readonly signal?: AbortSignal;
  onAbort?: () => void;
  readonly resolve: (session: Session) => void;
  readonly reject: (err: unknown) => void;
};

export type OpeningSessionEntry = {
  readonly abortController: AbortController;
  readonly waiters: Set<OpeningWaiter>;
  published: boolean;
  readonly cleanupDone: Promise<void>;
};

export type SessionLifecycleContext = {
  readonly dataDir: string;
  readonly storage: ResolvedStorageOptions;
  readonly sessionsRoot: string;
  readonly bindingFallback: BindingFallbackPolicy;
  readonly serverToken: object;
  readonly retirementTracker: ToolRetirementTracker;
  readonly surfaceGate: SurfaceReadWriteGate;
  readonly protocol?: ProviderProtocol;
  readonly resolveCredential: ResolveCredential;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawn?: ResolveSpawn;
  readonly topologyPolicy?: TopologyPolicy;
  readonly openSessions: Map<string, Session>;
  readonly openByIdentity: Map<string, string>;
  readonly sessionIdentity: Map<string, string>;
  readonly sessionLocks: Map<string, VolumeLock>;
  readonly suppressUnlockOnClose: Set<string>;
  readonly deletingSessions: Set<string>;
  readonly deletingByIdentity: Set<string>;
  readonly exclusiveSessionOps: Set<string>;
  readonly openingSessions: Map<string, OpeningSessionEntry>;
  readonly forkReaders: Map<string, number>;
  readonly inFlightDeletes: Set<Promise<void>>;
  readonly inFlightOpens: Set<Promise<unknown>>;
  readonly inFlightForks: Set<Promise<unknown>>;
  isServerClosed(): boolean;
  assertOpen(): void;
  getCurrentSurface(): HostSurfaceSnapshot;
  availableHashFor(seeds: ActiveBranchImplementationSeeds): string;
};

function pathsFor(ctx: SessionLifecycleContext, sessionId: string): SessionPaths {
  return sessionPathsOf(ctx.dataDir, ctx.storage, sessionId);
}

function trackOpenIdentity(ctx: SessionLifecycleContext, sessionId: string, journalPath: string): void {
  const ident = fileIdentityOf(journalPath);
  if (ident !== null) {
    ctx.sessionIdentity.set(sessionId, ident);
    ctx.openByIdentity.set(ident, sessionId);
  }
}

function untrackOpenIdentity(ctx: SessionLifecycleContext, sessionId: string): void {
  const ident = ctx.sessionIdentity.get(sessionId);
  if (ident !== undefined) {
    ctx.sessionIdentity.delete(sessionId);
    if (ctx.openByIdentity.get(ident) === sessionId) {
      ctx.openByIdentity.delete(ident);
    }
  }
}

function acquireForkReader(ctx: SessionLifecycleContext, sourceSessionId: string): () => void {
  ctx.forkReaders.set(sourceSessionId, (ctx.forkReaders.get(sourceSessionId) ?? 0) + 1);
  let released = false;
  return () => {
    if (released) return;
    released = true;
    const cur = ctx.forkReaders.get(sourceSessionId) ?? 0;
    if (cur <= 1) ctx.forkReaders.delete(sourceSessionId);
    else ctx.forkReaders.set(sourceSessionId, cur - 1);
  };
}

function removeLegacySkillsFile(sessionsRoot: string, paths: SessionPaths): void {
  const legacyPath = paths.sessionDir !== null
    ? join(paths.sessionDir, 'skills.json')
    : join(sessionsRoot, `${paths.sessionId}.skills.json`);
  try {
    rmSync(legacyPath, { force: true });
  } catch {
    // Best-effort cleanup of pre-v0.11.0 legacy `skills.json` files.
  }
}

export function releaseSessionLock(sessionLocks: Map<string, VolumeLock>, sessionId: string): void {
  const held = sessionLocks.get(sessionId);
  if (held === undefined) return;
  sessionLocks.delete(sessionId);
  try {
    held.close();
  } catch {
    // Best-effort release during close/cleanup.
  }
}

function releaseAndRemoveHeldFlatLock(lock: VolumeLock, lockDir: string, lockPath: string): void {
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
}

function cleanupSessionLocked(
  sessionsRoot: string,
  paths: SessionPaths,
  lock: VolumeLock | null,
  opts: { readonly removeWholeSessionDir: boolean; readonly tempFiles?: readonly string[] },
): void {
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
        removeLegacySkillsFile(sessionsRoot, paths);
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
      removeLegacySkillsFile(sessionsRoot, paths);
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
    removeLegacySkillsFile(sessionsRoot, paths);
  } finally {
    if (lock !== null) {
      releaseAndRemoveHeldFlatLock(lock, paths.lockDir, paths.lockPath);
    }
  }
}

function acquireExistingSessionLock(paths: SessionPaths): VolumeLock {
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
}

function acquireNewSessionLock(paths: SessionPaths): { lock: VolumeLock; dirCreated: boolean } {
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
}

/** Non-blocking session open & atomic attachment with cancellation safety and APFS `(dev, ino)` identity re-check. */
async function attachOpenedSessionAsync(
  ctx: SessionLifecycleContext,
  sessionId: string,
  paths: SessionPaths,
  acquiredLock: VolumeLock | null,
  releaseLockOnError = true,
  signal?: AbortSignal,
  publishEntry?: OpeningSessionEntry,
  attachOpts?: { readonly openedFromDisk?: boolean },
): Promise<Session> {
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
    ctx.assertOpen();
    if (ctx.deletingSessions.has(sessionId)) {
      throw new ServiceError('session-busy', 409, { sessionId });
    }
    const ident = fileIdentityOf(paths.journalPath);
    if (ident !== null) {
      if (ctx.deletingByIdentity.has(ident)) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      const ownerSid = ctx.openByIdentity.get(ident);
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
    const currentSurface = ctx.getCurrentSurface();
    const seeds = extractActiveBranchImplementationSeeds(branchView, currentSurface.defaultProfileId, {
      surface: currentSurface,
      policy: ctx.bindingFallback,
      sessionId,
      phase: openedFromDisk ? 'open' : 'execution',
    });
    const availableHash = ctx.availableHashFor(seeds);
    const session = new Session({
      sessionId,
      dataDir: ctx.dataDir,
      journal,
      getSurface: () => ctx.getCurrentSurface(),
      bindingFallback: ctx.bindingFallback,
      serverToken: ctx.serverToken,
      retirementTracker: ctx.retirementTracker,
      protocol: ctx.protocol ?? defaultProtocol,
      resolveCredential: ctx.resolveCredential,
      availableHash,
      computeAvailableHash: s => ctx.availableHashFor(s),
      onInteraction: ctx.onInteraction,
      resolveSpawn: ctx.resolveSpawn,
      topologyPolicy: ctx.topologyPolicy,
      artifactsDir: paths.artifactsDir,
      responseArtifactsDir: paths.responseArtifactsDir,
      openedFromDisk,
      onClose: () => {
        ctx.openSessions.delete(sessionId);
        untrackOpenIdentity(ctx, sessionId);
        if (!ctx.suppressUnlockOnClose.has(sessionId)) {
          releaseSessionLock(ctx.sessionLocks, sessionId);
        }
      },
    });
    if (
      signal?.aborted
      || (publishEntry !== undefined && (publishEntry.waiters.size === 0 || publishEntry.abortController.signal.aborted))
    ) {
      await session.close().catch(() => undefined);
      throw new ServiceError('cancelled');
    }
    ctx.openSessions.set(sessionId, session);
    trackOpenIdentity(ctx, sessionId, paths.journalPath);
    if (acquiredLock !== null) {
      ctx.sessionLocks.set(sessionId, acquiredLock);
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
}

function registerOpeningWaiter(entry: OpeningSessionEntry, signal?: AbortSignal): Promise<Session> {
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
}

export async function createSessionLifecycle(
  ctx: SessionLifecycleContext,
  createOpts: CreateSessionOptions = {},
): Promise<Session> {
  ctx.assertOpen();
  const releaseRead = await ctx.surfaceGate.acquireRead();
  let trackedExclusiveSid: string | null = null;
  try {
    ctx.assertOpen();
    const sessionId = createOpts.sessionId ?? newRef();
    if (!SESSION_ID_SHAPE.test(sessionId)) {
      throw new ServiceError('invalid-session-id', 400, { sessionId });
    }
    if (ctx.deletingSessions.has(sessionId) || ctx.exclusiveSessionOps.has(sessionId) || ctx.openingSessions.has(sessionId)) {
      throw new ServiceError('session-busy', 409, { sessionId });
    }
    const currentSurface = ctx.getCurrentSurface();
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
    const paths = pathsFor(ctx, sessionId);
    if (ctx.openSessions.has(sessionId) || existsSync(paths.journalPath)) {
      throw new ServiceError('session-already-exists', 409, { sessionId });
    }
    ctx.exclusiveSessionOps.add(sessionId);
    trackedExclusiveSid = sessionId;

    let acquiredLock: VolumeLock | null = null;
    let dirCreated = false;
    if (ctx.storage.lockScope === 'session') {
      const res = acquireNewSessionLock(paths);
      acquiredLock = res.lock;
      dirCreated = res.dirCreated;
    } else {
      dirCreated = paths.sessionDir !== null && !existsSync(paths.sessionDir);
    }
    const availableHash = ctx.availableHashFor({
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
          dataDir: ctx.dataDir,
          journal,
          getSurface: () => ctx.getCurrentSurface(),
          bindingFallback: ctx.bindingFallback,
          serverToken: ctx.serverToken,
          retirementTracker: ctx.retirementTracker,
          protocol: ctx.protocol ?? defaultProtocol,
          resolveCredential: ctx.resolveCredential,
          availableHash,
          computeAvailableHash: s => ctx.availableHashFor(s),
          onInteraction: ctx.onInteraction,
          resolveSpawn: ctx.resolveSpawn,
          topologyPolicy: ctx.topologyPolicy,
          artifactsDir: paths.artifactsDir,
          responseArtifactsDir: paths.responseArtifactsDir,
          onClose: () => {
            ctx.openSessions.delete(sessionId);
            untrackOpenIdentity(ctx, sessionId);
            if (!ctx.suppressUnlockOnClose.has(sessionId)) {
              releaseSessionLock(ctx.sessionLocks, sessionId);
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
          ...(createOpts.maxSessionTokens === undefined ? {} : { maxSessionTokens: createOpts.maxSessionTokens }),
        },
      );
      ctx.openSessions.set(sessionId, session);
      trackOpenIdentity(ctx, sessionId, paths.journalPath);
      if (acquiredLock !== null) {
        ctx.sessionLocks.set(sessionId, acquiredLock);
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
      cleanupSessionLocked(ctx.sessionsRoot, paths, acquiredLock, { removeWholeSessionDir: dirCreated });
      throw error;
    }
  } finally {
    if (trackedExclusiveSid !== null) {
      ctx.exclusiveSessionOps.delete(trackedExclusiveSid);
    }
    releaseRead();
  }
}

export async function openSessionLifecycle(
  ctx: SessionLifecycleContext,
  sessionId: string,
  openOpts?: OpenSessionOptions,
): Promise<Session> {
  ctx.assertOpen();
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
    ctx.assertOpen();
    if (signal?.aborted) throw new ServiceError('cancelled');
    if (ctx.deletingSessions.has(sessionId)) {
      throw new ServiceError('session-busy', 409, { sessionId });
    }
    const existing = ctx.openSessions.get(sessionId);
    if (existing !== undefined) {
      if (existing.isClosed) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      return existing;
    }

    const inFlight = ctx.openingSessions.get(sessionId);
    if (inFlight !== undefined) {
      if (inFlight.abortController.signal.aborted) {
        await inFlight.cleanupDone;
        continue;
      }
      try {
        return await registerOpeningWaiter(inFlight, signal);
      } catch (err) {
        if (!signal?.aborted && !followerRetried && !ctx.isServerClosed()) {
          followerRetried = true;
          await inFlight.cleanupDone;
          continue;
        }
        throw err;
      }
    }

    if (ctx.exclusiveSessionOps.has(sessionId)) {
      throw new ServiceError('session-busy', 409, { sessionId });
    }

    const releaseRead = ctx.surfaceGate.tryAcquireReadSync() ?? await ctx.surfaceGate.acquireRead();
    if (ctx.isServerClosed()) {
      releaseRead();
      throw new ServiceError('server-closed', 503);
    }
    if (signal?.aborted) {
      releaseRead();
      throw new ServiceError('cancelled');
    }
    if (ctx.deletingSessions.has(sessionId)) {
      releaseRead();
      throw new ServiceError('session-busy', 409, { sessionId });
    }
    const liveExisting = ctx.openSessions.get(sessionId);
    if (liveExisting !== undefined) {
      releaseRead();
      if (liveExisting.isClosed) {
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      return liveExisting;
    }
    const liveInFlight = ctx.openingSessions.get(sessionId);
    if (liveInFlight !== undefined) {
      releaseRead();
      if (liveInFlight.abortController.signal.aborted) {
        await liveInFlight.cleanupDone;
        continue;
      }
      try {
        return await registerOpeningWaiter(liveInFlight, signal);
      } catch (err) {
        if (!signal?.aborted && !followerRetried && !ctx.isServerClosed()) {
          followerRetried = true;
          await liveInFlight.cleanupDone;
          continue;
        }
        throw err;
      }
    }
    if (ctx.exclusiveSessionOps.has(sessionId)) {
      releaseRead();
      throw new ServiceError('session-busy', 409, { sessionId });
    }

    const paths = pathsFor(ctx, sessionId);
    if (!existsSync(paths.journalPath)) {
      releaseRead();
      throw new ServiceError('session-not-found', 404, { sessionId });
    }
    const existingIdent = fileIdentityOf(paths.journalPath);
    if (existingIdent !== null) {
      if (ctx.deletingByIdentity.has(existingIdent)) {
        releaseRead();
        throw new ServiceError('session-busy', 409, { sessionId });
      }
      const ownerSid = ctx.openByIdentity.get(existingIdent);
      if (ownerSid !== undefined && ownerSid !== sessionId) {
        releaseRead();
        throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
      }
    }

    ctx.exclusiveSessionOps.add(sessionId);
    const openAbort = new AbortController();
    const cleanupDeferred = Promise.withResolvers<void>();
    const entry: OpeningSessionEntry = {
      abortController: openAbort,
      waiters: new Set(),
      published: false,
      cleanupDone: cleanupDeferred.promise,
    };
    const leaderPromise = registerOpeningWaiter(entry, signal);
    ctx.openingSessions.set(sessionId, entry);

    let runOpen!: Promise<void>;
    runOpen = (async (): Promise<void> => {
      let acquiredLock: VolumeLock | null = null;
      let openError: unknown = undefined;
      try {
        if (openAbort.signal.aborted || entry.waiters.size === 0) throw new ServiceError('cancelled');
        acquiredLock = ctx.storage.lockScope === 'session' ? acquireExistingSessionLock(paths) : null;
        await attachOpenedSessionAsync(ctx, sessionId, paths, acquiredLock, true, openAbort.signal, entry);
      } catch (err) {
        openError = err;
      } finally {
        if (ctx.openingSessions.get(sessionId) === entry) {
          ctx.openingSessions.delete(sessionId);
        }
        ctx.exclusiveSessionOps.delete(sessionId);
        ctx.inFlightOpens.delete(runOpen);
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

    if (ctx.openingSessions.get(sessionId) === entry) {
      ctx.inFlightOpens.add(runOpen);
    }

    return await leaderPromise;
  }
}

export async function forkSessionLifecycle(
  ctx: SessionLifecycleContext,
  sourceSessionId: string,
  forkOpts: ForkSessionOptions = {},
): Promise<Session> {
  ctx.assertOpen();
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
  const sourceBusy = ctx.deletingSessions.has(sourceSessionId)
    || ctx.openingSessions.has(sourceSessionId)
    || ctx.exclusiveSessionOps.has(sourceSessionId);
  const destBusy = ctx.deletingSessions.has(newSessionId)
    || ctx.exclusiveSessionOps.has(newSessionId)
    || ctx.openingSessions.has(newSessionId);
  if (sourceBusy || destBusy) {
    throw new ServiceError('session-busy', 409, {
      sessionId: sourceBusy ? sourceSessionId : newSessionId,
    });
  }
  const cleanMetadata = validateConversationMetadata(forkOpts.metadata);

  const releaseForkReader = acquireForkReader(ctx, sourceSessionId);
  ctx.exclusiveSessionOps.add(newSessionId);
  let heldSourceExclusive = false;
  if (
    !ctx.openSessions.has(sourceSessionId)
    && forkOpts.pointId === undefined
    && sourceSessionId !== newSessionId
  ) {
    ctx.exclusiveSessionOps.add(sourceSessionId);
    heldSourceExclusive = true;
  }

  const runFork = (async (): Promise<Session> => {
    let releaseRead: (() => void) | null = null;
    try {
      releaseRead = await ctx.surfaceGate.acquireRead();
      ctx.assertOpen();
      const sourceStillBusy = ctx.deletingSessions.has(sourceSessionId)
        || ctx.openingSessions.has(sourceSessionId)
        || (!heldSourceExclusive && sourceSessionId !== newSessionId && ctx.exclusiveSessionOps.has(sourceSessionId));
      if (sourceStillBusy || ctx.deletingSessions.has(newSessionId)) {
        throw new ServiceError('session-busy', 409, {
          sessionId: sourceStillBusy ? sourceSessionId : newSessionId,
        });
      }
      const sourcePaths = pathsFor(ctx, sourceSessionId);
      const existingSource = ctx.openSessions.get(sourceSessionId);
      if (existingSource !== undefined && existingSource.isClosed) {
        throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
      }
      if (
        existingSource === undefined
        && forkOpts.pointId === undefined
        && !heldSourceExclusive
        && sourceSessionId !== newSessionId
      ) {
        ctx.exclusiveSessionOps.add(sourceSessionId);
        heldSourceExclusive = true;
      }
      if (existingSource === undefined && !existsSync(sourcePaths.journalPath)) {
        throw new ServiceError('session-not-found', 404, { sessionId: sourceSessionId });
      }
      if (existingSource === undefined) {
        const srcIdent = fileIdentityOf(sourcePaths.journalPath);
        if (srcIdent !== null && ctx.deletingByIdentity.has(srcIdent)) {
          throw new ServiceError('session-busy', 409, { sessionId: sourceSessionId });
        }
      }
      const destPaths = pathsFor(ctx, newSessionId);
      if (ctx.openSessions.has(newSessionId) || existsSync(destPaths.journalPath)) {
        throw new ServiceError('session-already-exists', 409, { sessionId: newSessionId });
      }

      const sourceLock = (
        existingSource === undefined
        && ctx.storage.lockScope === 'session'
        && forkOpts.pointId === undefined
      )
        ? acquireExistingSessionLock(sourcePaths)
        : null;

      try {
        let preResolvedCut: ForkCut | undefined;
        let destOpenedFromDisk = true;
        if (existingSource !== undefined) {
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
        if (ctx.storage.lockScope === 'session') {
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
          return await attachOpenedSessionAsync(ctx, newSessionId, destPaths, destLock, false, undefined, undefined, {
            openedFromDisk: destOpenedFromDisk,
          });
        } catch (error) {
          cleanupSessionLocked(ctx.sessionsRoot, destPaths, destLock, {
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
        ctx.exclusiveSessionOps.delete(sourceSessionId);
      }
      ctx.exclusiveSessionOps.delete(newSessionId);
      releaseForkReader();
      releaseRead?.();
    }
  })();

  ctx.inFlightForks.add(runFork);
  try {
    return await runFork;
  } finally {
    ctx.inFlightForks.delete(runFork);
  }
}

export async function deleteSessionLifecycle(
  ctx: SessionLifecycleContext,
  sessionId: string,
): Promise<void> {
  ctx.assertOpen();
  if (!SESSION_ID_SHAPE.test(sessionId)) {
    throw new ServiceError('invalid-session-id', 400, { sessionId });
  }
  if (
    ctx.deletingSessions.has(sessionId)
    || ctx.exclusiveSessionOps.has(sessionId)
    || ctx.openingSessions.has(sessionId)
    || (ctx.forkReaders.get(sessionId) ?? 0) > 0
  ) {
    throw new ServiceError('session-busy', 409, { sessionId });
  }
  ctx.deletingSessions.add(sessionId);
  ctx.exclusiveSessionOps.add(sessionId);

  const runDelete = (async (): Promise<void> => {
    let trackedDeleteIdent: string | null = null;
    try {
      const paths = pathsFor(ctx, sessionId);
      let heldLock: VolumeLock | null = null;
      const existing = ctx.openSessions.get(sessionId);
      if (existing !== undefined) {
        if (existing.isClosed || existing.hasActiveWork()) {
          throw new ServiceError('session-busy', 409, { sessionId });
        }
        const openIdent = ctx.sessionIdentity.get(sessionId) ?? fileIdentityOf(paths.journalPath);
        if (openIdent !== null) {
          ctx.deletingByIdentity.add(openIdent);
          trackedDeleteIdent = openIdent;
        }
        ctx.suppressUnlockOnClose.add(sessionId);
        getSessionServerControl(existing).suppressDerivedPublication();
        try {
          await existing.close();
        } catch (closeErr) {
          releaseSessionLock(ctx.sessionLocks, sessionId);
          throw closeErr;
        } finally {
          ctx.suppressUnlockOnClose.delete(sessionId);
        }
        heldLock = ctx.sessionLocks.get(sessionId) ?? null;
        ctx.sessionLocks.delete(sessionId);
      } else {
        if (!existsSync(paths.journalPath)) {
          throw new ServiceError('session-not-found', 404, { sessionId });
        }
        const coldIdent = fileIdentityOf(paths.journalPath);
        if (coldIdent !== null) {
          if (ctx.deletingByIdentity.has(coldIdent)) {
            throw new ServiceError('session-busy', 409, { sessionId });
          }
          const ownerSid = ctx.openByIdentity.get(coldIdent);
          if (ownerSid !== undefined && ownerSid !== sessionId) {
            throw new ServiceError('session-already-open', 409, { constraint: 'storage-owner', sessionId });
          }
          ctx.deletingByIdentity.add(coldIdent);
          trackedDeleteIdent = coldIdent;
        }
        if (ctx.storage.lockScope === 'session') {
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
      cleanupSessionLocked(ctx.sessionsRoot, paths, heldLock, { removeWholeSessionDir: true });
    } finally {
      if (trackedDeleteIdent !== null) {
        ctx.deletingByIdentity.delete(trackedDeleteIdent);
      }
      ctx.exclusiveSessionOps.delete(sessionId);
      ctx.deletingSessions.delete(sessionId);
    }
  })();

  ctx.inFlightDeletes.add(runDelete);
  try {
    await runDelete;
  } finally {
    ctx.inFlightDeletes.delete(runDelete);
  }
}
