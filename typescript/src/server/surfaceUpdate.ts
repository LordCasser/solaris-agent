/** Atomic `AgentServer.updateSurface` orchestration and reader-writer surface gate. */
import { ServiceError } from '../errors/serviceError.js';
import {
  getSessionServerControl,
  type ConversationToolWatchSnapshot,
  type Session,
} from '../session/session.js';
import type { ActiveBranchImplementationSeeds } from '../surface/implementation.js';
import {
  buildSessionSkillManifest,
  cleanupStagedSkillFiles,
  collectReachableSkillProfiles,
  commitStagedSkillSnapshot,
  stageSkillSnapshotFile,
  writeSkillBlob,
  type SessionSkillManifestV2,
} from '../surface/skills.js';
import {
  assertNotReentrantForServer,
  buildHostSurfaceSnapshot,
  CommitMutex,
  diffHostSurfaceSnapshots,
  type HostSurfaceSnapshot,
  type ToolRetirementTracker,
  type UpdateSurfacePatch,
  type UpdateSurfaceResult,
} from '../surface/snapshot.js';
import { isJsonObject, onlyKeys } from '../util/json.js';

const UPDATE_SURFACE_KEYS = [
  'providers',
  'profiles',
  'defaultProfileId',
  'registeredTools',
  'toolGroups',
  'skills',
  'workspaceInstructions',
  'refreshOpenSessionSkills',
] as const;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** Reader-writer gate coordinating concurrent session opens/creates/forks (readers) with atomic `updateSurface` (writer). */
export class SurfaceReadWriteGate {
  private activeReaders = 0;
  private writerActive = false;
  private waitingWriters = 0;
  private readonly readerQueue: Array<() => void> = [];
  private readonly writerQueue: Array<() => void> = [];

  private makeReadReleaser(): () => void {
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

  /** Synchronously acquire a read slot when no writer is active or waiting (avoids microtask yield races). */
  tryAcquireReadSync(): (() => void) | null {
    if (this.writerActive || this.waitingWriters > 0) return null;
    this.activeReaders += 1;
    return this.makeReadReleaser();
  }

  async acquireRead(): Promise<() => void> {
    if (this.writerActive || this.waitingWriters > 0) {
      await new Promise<void>(resolve => this.readerQueue.push(resolve));
      // `activeReaders` was already incremented synchronously when `releaseWrite()` woke us.
    } else {
      this.activeReaders += 1;
    }
    return this.makeReadReleaser();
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

export type SurfaceUpdateContext = {
  readonly dataDir: string;
  readonly serverToken: object;
  readonly updateMutex: CommitMutex;
  readonly surfaceGate: SurfaceReadWriteGate;
  readonly retirementTracker: ToolRetirementTracker;
  readonly openSessions: ReadonlyMap<string, Session>;
  readonly inFlightUpdates: Set<Promise<unknown>>;
  assertOpen(): void;
  getCurrentSurface(): HostSurfaceSnapshot;
  setCurrentSurface(next: HostSurfaceSnapshot): void;
  availableHashForSurface(surface: HostSurfaceSnapshot, seeds: ActiveBranchImplementationSeeds): string;
};

/** Execute atomic `updateSurface(patch)` under `updateMutex -> surfaceGate(write) -> ascending session commitMutex` lock order. */
export async function executeSurfaceUpdate(
  ctx: SurfaceUpdateContext,
  patch: UpdateSurfacePatch,
): Promise<UpdateSurfaceResult> {
  ctx.assertOpen();
  assertNotReentrantForServer(ctx.serverToken);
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
  if (patch.skills !== undefined && !Array.isArray(patch.skills)) {
    throw new ServiceError('invalid-skill', 400, { field: 'skills' });
  }

  const work = ctx.updateMutex.run(async (): Promise<UpdateSurfaceResult> => {
    const releaseWrite = await ctx.surfaceGate.acquireWrite();
    const heldReleases: Array<() => void> = [];
    try {
      ctx.assertOpen();
      // Lock order: `updateMutex` -> all open sessions' `commitMutex` in ascending `sessionId` order -> swap snapshot.
      const openEntries = [...ctx.openSessions.entries()]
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
      // while awaiting later locks is skipped cleanly.
      const lockedSessions = acquiredSessions.filter(entry => !entry.session.isClosed);

      return await CommitMutex.runInContext(heldMutexes, ctx.serverToken, async () => {
        const prevSurface = ctx.getCurrentSurface();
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
          skills: patch.skills ?? prevSurface.skills,
          workspaceInstructions: nextWorkspaceInstructions,
          replacedCoreTools: patch.registeredTools !== undefined,
        });

        // Full-branch referential integrity checks across ALL open sessions BEFORE any mutation.
        // Only reject removals/narrowings introduced by *this* update so a cold-opened incompatible
        // session never deadlocks unrelated updates.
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
          const presets = ctrl.referencedPresetsAllBranches();
          for (const ref of presets.instructionPresets) {
            const prevProfile = prevSurface.profiles.get(ref.profileKey);
            const nextProfile = candidate.profiles.get(ref.profileKey);
            if (prevProfile !== undefined && nextProfile !== undefined) {
              const prevHas = prevProfile.instructionPresets !== undefined && Object.hasOwn(prevProfile.instructionPresets, ref.preset);
              const nextHas = nextProfile.instructionPresets !== undefined && Object.hasOwn(nextProfile.instructionPresets, ref.preset);
              if (prevHas && !nextHas) {
                throw new ServiceError('surface-in-use', 409, {
                  sessionId: sid,
                  conversationId: ref.conversationId,
                  profileId: ref.profileKey,
                  instructionPreset: ref.preset,
                });
              }
            }
          }
          for (const ref of presets.settlePresets) {
            const prevProfile = prevSurface.profiles.get(ref.profileKey);
            const nextProfile = candidate.profiles.get(ref.profileKey);
            if (prevProfile !== undefined && nextProfile !== undefined) {
              const prevHas = prevProfile.completion.settlePresets !== undefined && Object.hasOwn(prevProfile.completion.settlePresets, ref.preset);
              const nextHas = nextProfile.completion.settlePresets !== undefined && Object.hasOwn(nextProfile.completion.settlePresets, ref.preset);
              if (prevHas && !nextHas) {
                throw new ServiceError('surface-in-use', 409, {
                  sessionId: sid,
                  conversationId: ref.conversationId,
                  profileId: ref.profileKey,
                  settlePreset: ref.preset,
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

        // Phase 1 skill refresh: build per-session v2 manifests, run all-branch `prev -> candidate` `409 skill-in-use`
        // guard BEFORE any disk writes, then write volume CAS blobs & stage `.skills-<ref>.tmp` + `fsync`.
        const stagedSkillFiles: Array<{
          readonly sid: string;
          readonly session: Session;
          readonly ctrl: ReturnType<typeof getSessionServerControl>;
          readonly manifest: SessionSkillManifestV2;
          readonly tempPath: string;
          readonly targetPath: string;
        }> = [];
        if (wantSkillRefresh) {
          const refreshPlans: Array<{
            readonly sid: string;
            readonly session: Session;
            readonly ctrl: ReturnType<typeof getSessionServerControl>;
            readonly manifest: SessionSkillManifestV2;
            readonly referencedSkills: ReturnType<typeof buildSessionSkillManifest>['referencedSkills'];
          }> = [];

          for (const { sid, session, ctrl } of lockedSessions) {
            if (session.isClosed) continue;
            const rootPid = ctrl.rootProfileId();
            // Skip orphan sessions whose root profile was already missing in candidate surface.
            if (!candidate.profiles.has(rootPid)) continue;

            const seedSet = new Set<string>([rootPid]);
            for (const pid of ctrl.persistedProfileIdsAllBranches()) {
              if (candidate.profiles.has(pid)) seedSet.add(pid);
            }
            for (const pid of ctrl.pendingSpawnProfileIds()) {
              if (candidate.profiles.has(pid)) seedSet.add(pid);
            }
            const reachable = collectReachableSkillProfiles(seedSet, candidate.profiles);
            const built = buildSessionSkillManifest(reachable, candidate.skills);

            // All-branch `prev -> candidate` delta check for pinned/queued skills (`409 skill-in-use`).
            const prevSnap = ctrl.currentSkillSnapshot();
            for (const ref of ctrl.referencedSkillsAllBranches()) {
              const prevProf = prevSnap.manifest.profiles[ref.profileKey];
              const wasValidInPrev = prevProf !== undefined
                && prevProf.allowedSkillIds.includes(ref.skillId)
                && Object.hasOwn(prevSnap.manifest.skills, ref.skillId);
              const nextProf = built.manifest.profiles[ref.profileKey];
              const isValidInNext = nextProf !== undefined
                && nextProf.allowedSkillIds.includes(ref.skillId)
                && Object.hasOwn(built.manifest.skills, ref.skillId);
              if (wasValidInPrev && !isValidInNext) {
                throw new ServiceError('skill-in-use', 409, {
                  sessionId: sid,
                  conversationId: ref.conversationId,
                  profileId: ref.profileKey,
                  skillId: ref.skillId,
                });
              }
            }

            refreshPlans.push({
              sid,
              session,
              ctrl,
              manifest: built.manifest,
              referencedSkills: built.referencedSkills,
            });
          }

          try {
            const writtenBlobs = new Set<string>();
            for (const plan of refreshPlans) {
              for (const skill of plan.referencedSkills) {
                if (!writtenBlobs.has(skill.sha256)) {
                  writeSkillBlob(ctx.dataDir, skill.sha256, skill.body);
                  writtenBlobs.add(skill.sha256);
                }
              }
              const targetPath = plan.ctrl.skillsSnapshotPath();
              const tempPath = stageSkillSnapshotFile(targetPath, plan.manifest);
              stagedSkillFiles.push({
                sid: plan.sid,
                session: plan.session,
                ctrl: plan.ctrl,
                manifest: plan.manifest,
                tempPath,
                targetPath,
              });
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

        // Atomically swap snapshot (even on callback-only refresh where `declarationsChanged === false`).
        const nextGeneration = diff.declarationsChanged
          ? prevSurface.generation + 1
          : prevSurface.generation;
        if (diff.declarationsChanged || diff.callbacksChanged) {
          ctx.setCurrentSurface({ ...candidate, generation: nextGeneration });
        }
        const activeSurface = ctx.getCurrentSurface();
        const retired = ctx.retirementTracker.waitForDrain(diff.retiredTools);

        // Synchronously advance `BINDING_KEY` ONLY for sessions that were ALREADY `compatible === true` before update.
        const bindingFailures: Record<string, string> = {};
        for (const { sid, session, ctrl } of lockedSessions) {
          if (session.isClosed) continue;
          const seeds = ctrl.activeBranchImplementationSeeds();
          const prevHash = ctx.availableHashForSurface(prevSurface, seeds);
          const nextHash = ctx.availableHashForSurface(activeSurface, seeds);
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
        if (wantSkillRefresh) {
          for (const staged of stagedSkillFiles) {
            if (staged.session.isClosed) {
              cleanupStagedSkillFiles([staged.tempPath]);
              continue;
            }
            try {
              commitStagedSkillSnapshot(staged.tempPath, staged.targetPath);
              staged.ctrl.adoptSkillSnapshot({
                dataDir: ctx.dataDir,
                manifest: staged.manifest,
              });
            } catch (err) {
              cleanupStagedSkillFiles([staged.tempPath]);
              skillRefreshFailures[staged.sid] = err instanceof Error ? err.message : 'skill-refresh-failed';
            }
          }
        }

        // Emit per-conversation transient `tools_changed` watch events ONLY on declaration changes.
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

  ctx.inFlightUpdates.add(work);
  try {
    return await work;
  } finally {
    ctx.inFlightUpdates.delete(work);
  }
}
