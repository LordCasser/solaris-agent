/** Atomic `AgentServer.updateSurface` orchestration and reader-writer surface gate. */
import type { NormalizedSkill } from '../definitions/skill.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  getSessionServerControl,
  type ConversationSkillWatchSnapshot,
  type ConversationToolWatchSnapshot,
  type Session,
} from '../session/session.js';
import type { ActiveBranchImplementationSeeds } from '../surface/implementation.js';
import {
  resolveBindingWithFallback,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
} from '../surface/bindingFallback.js';
import {
  assertNotReentrantForServer,
  CommitMutex,
  type ToolRetirementTracker,
} from '../surface/concurrency.js';
import {
  buildHostSurfaceSnapshot,
  diffHostSurfaceSnapshots,
  type HostSurfaceSnapshot,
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
] as const;

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

/** O(1) surface-shrink detector: returns `true` iff any profile, model, profile allowed-model,
 *  model `reasoningEfforts`, instructionPreset, or settlePreset present in `prev` was removed in `next`. */
function isSurfaceShrunk(prev: HostSurfaceSnapshot, next: HostSurfaceSnapshot): boolean {
  for (const pid of prev.profiles.keys()) {
    if (!next.profiles.has(pid)) return true;
  }
  for (const [modelKey, prevBinding] of prev.modelCatalog) {
    const nextBinding = next.modelCatalog.get(modelKey);
    if (nextBinding === undefined) return true;
    const prevEfforts = prevBinding.entry.reasoningEfforts ?? [];
    if (prevEfforts.length > 0) {
      const nextEfforts = new Set(nextBinding.entry.reasoningEfforts ?? []);
      for (const e of prevEfforts) {
        if (!nextEfforts.has(e)) return true;
      }
    }
  }
  for (const [pid, prevProfile] of prev.profiles) {
    const nextProfile = next.profiles.get(pid);
    if (nextProfile === undefined) return true;
    const prevAllowed = new Set(prevProfile.models.allowed ?? [prevProfile.models.default]);
    const nextAllowed = new Set(nextProfile.models.allowed ?? [nextProfile.models.default]);
    for (const m of prevAllowed) {
      if (!nextAllowed.has(m)) return true;
    }
    if (prevProfile.instructionPresets !== undefined) {
      const nextInst = nextProfile.instructionPresets;
      for (const preset of Object.keys(prevProfile.instructionPresets)) {
        if (nextInst === undefined || !Object.hasOwn(nextInst, preset)) return true;
      }
    }
    if (prevProfile.completion.settlePresets !== undefined) {
      const nextSettle = nextProfile.completion.settlePresets;
      for (const preset of Object.keys(prevProfile.completion.settlePresets)) {
        if (nextSettle === undefined || !Object.hasOwn(nextSettle, preset)) return true;
      }
    }
  }
  return false;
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
  readonly serverToken: object;
  readonly updateMutex: CommitMutex;
  readonly surfaceGate: SurfaceReadWriteGate;
  readonly retirementTracker: ToolRetirementTracker;
  readonly openSessions: ReadonlyMap<string, Session>;
  readonly inFlightUpdates: Set<Promise<unknown>>;
  readonly hasSkillLoader: boolean;
  readonly bindingFallback: BindingFallbackPolicy;
  assertOpen(): void;
  getCurrentSurface(): HostSurfaceSnapshot;
  setCurrentSurface(next: HostSurfaceSnapshot): void;
  availableHashForSurface(surface: HostSurfaceSnapshot, seeds: ActiveBranchImplementationSeeds): string;
};

export type ExecuteSurfaceUpdateInternalOptions = {
  readonly internalSkillLoader?: boolean;
  readonly internalSkillsMap?: ReadonlyMap<string, NormalizedSkill>;
};

/** Execute atomic `updateSurface(patch)` under `updateMutex -> surfaceGate(write) -> ascending session commitMutex` lock order. */
export async function executeSurfaceUpdate(
  ctx: SurfaceUpdateContext,
  patch: UpdateSurfacePatch,
  internalOpts?: ExecuteSurfaceUpdateInternalOptions,
): Promise<UpdateSurfaceResult> {
  ctx.assertOpen();
  assertNotReentrantForServer(ctx.serverToken);
  if (!isJsonObject(patch)) {
    throw new ServiceError('invalid-server-config', 400);
  }
  onlyKeys(patch, UPDATE_SURFACE_KEYS, 'invalid-server-config');
  if (ctx.hasSkillLoader && patch.skills !== undefined && internalOpts?.internalSkillLoader !== true) {
    throw new ServiceError('skill-loader-managed', 409);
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
  if (patch.skills !== undefined && internalOpts?.internalSkillsMap === undefined && !Array.isArray(patch.skills)) {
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
        const nextSkillsInput = internalOpts?.internalSkillsMap ?? patch.skills ?? prevSurface.skills;

        const candidate = buildHostSurfaceSnapshot({
          generation: prevSurface.generation,
          providers: nextProviders,
          profiles: nextProfiles,
          defaultProfileId: nextDefaultProfileId,
          startupMcpTools: prevSurface.startupMcpTools,
          staticRegisteredTools: nextStaticRegisteredTools,
          existingToolGroups: prevSurface.toolGroups,
          ...(patch.toolGroups === undefined ? {} : { toolGroupPatch: patch.toolGroups }),
          skills: nextSkillsInput,
          workspaceInstructions: nextWorkspaceInstructions,
          replacedCoreTools: patch.registeredTools !== undefined,
          prevAllTools: prevSurface.allTools,
        });

        // Active-branch referential integrity checks across ALL open sessions BEFORE any mutation.
        // O(1) fast path: skip scanning completely when `!surfaceShrunk` (purely additive / non-shrinking update).
        // Frozen historical branches are NOT scanned here; `Session.rewind()` enforces target-branch gates on rewind.
        if (isSurfaceShrunk(prevSurface, candidate)) {
          for (const { sid, ctrl } of lockedSessions) {
            const usedProfiles = ctrl.activeBranchProfileIds();
            for (const pendingPid of ctrl.pendingSpawnProfileIds()) {
              usedProfiles.add(pendingPid);
            }
            for (const pid of usedProfiles) {
              if (prevSurface.profiles.has(pid) && !candidate.profiles.has(pid)) {
                throw new ServiceError('surface-in-use', 409, { sessionId: sid, profileId: pid });
              }
            }
            // In-flight `pendingSpawn` reservations are explicit creations, NEVER persisted bindings:
            // shrinking their reserved model or effort MUST reject with `409 model-in-use` / `409 effort-in-use`
            // regardless of `bindingFallback` policy.
            for (const pending of ctrl.pendingSpawnModels()) {
              const prevProfile = prevSurface.profiles.get(pending.profileKey);
              const nextProfile = candidate.profiles.get(pending.profileKey);
              if (prevProfile !== undefined && nextProfile === undefined) {
                throw new ServiceError('surface-in-use', 409, { sessionId: sid, profileId: pending.profileKey });
              }
              if (prevSurface.modelCatalog.has(pending.model) && !candidate.modelCatalog.has(pending.model)) {
                throw new ServiceError('model-in-use', 409, {
                  sessionId: sid,
                  profileId: pending.profileKey,
                  model: pending.model,
                });
              }
              if (prevProfile !== undefined && nextProfile !== undefined) {
                const prevAllowed = new Set(prevProfile.models.allowed ?? [prevProfile.models.default]);
                const nextAllowed = new Set(nextProfile.models.allowed ?? [nextProfile.models.default]);
                if (prevAllowed.has(pending.model) && !nextAllowed.has(pending.model)) {
                  throw new ServiceError('model-in-use', 409, {
                    sessionId: sid,
                    profileId: pending.profileKey,
                    model: pending.model,
                  });
                }
              }
              if (pending.effort !== undefined && pending.effort !== null) {
                const prevEntry = prevSurface.modelCatalog.get(pending.model)?.entry;
                const nextEntry = candidate.modelCatalog.get(pending.model)?.entry;
                if (prevEntry !== undefined && nextEntry !== undefined) {
                  const prevSupported = prevEntry.reasoningEfforts ?? [];
                  const nextSupported = nextEntry.reasoningEfforts ?? [];
                  if (prevSupported.includes(pending.effort) && !nextSupported.includes(pending.effort)) {
                    throw new ServiceError('effort-in-use', 409, {
                      sessionId: sid,
                      profileId: pending.profileKey,
                      model: pending.model,
                      effort: pending.effort,
                      supportedEfforts: [...nextSupported],
                    });
                  }
                }
              }
            }
            // Persisted active-branch bindings (conversations + queued pending-directives):
            // govern via `bindingFallback` ONLY when `prevSurface` supported the binding and `candidate` broke it.
            for (const ref of ctrl.activeBranchReferencedBindings()) {
              const prevProfile = prevSurface.profiles.get(ref.profileKey);
              const nextProfile = candidate.profiles.get(ref.profileKey);
              if (prevProfile !== undefined && nextProfile === undefined) {
                throw new ServiceError('surface-in-use', 409, { sessionId: sid, profileId: ref.profileKey });
              }
              if (prevProfile === undefined || nextProfile === undefined) continue;

              // Always evaluate `candidate` first so an invalid or throwing custom `bindingFallback` callback
              // fails closed with `400 invalid-fallback-binding` even if the session was already cold-drifted on `prevSurface`.
              const resolved = resolveBindingWithFallback({
                surface: candidate,
                policy: ctx.bindingFallback,
                phase: 'surface_update',
                sessionId: sid,
                conversationId: ref.conversationId,
                profileId: ref.profileKey,
                currentBinding: ref.binding,
              });
              if (resolved.kind === 'valid' || resolved.kind === 'fallback') {
                continue;
              }
              if (resolved.kind === 'invalid-fallback') {
                throw resolved.error;
              }
              if (resolved.kind === 'reject') {
                const prevPhase: BindingFallbackPhase = ctrl.isColdOpenDrifted() ? 'open' : 'execution';
                const prevResolved = resolveBindingWithFallback({
                  surface: prevSurface,
                  policy: ctx.bindingFallback,
                  phase: prevPhase,
                  sessionId: sid,
                  conversationId: ref.conversationId,
                  profileId: ref.profileKey,
                  currentBinding: ref.binding,
                });
                // Do not deadlock unrelated `updateSurface` calls over a cold-drifted binding already unresolvable on `prevSurface`.
                if (prevResolved.kind !== 'valid' && prevResolved.kind !== 'fallback') continue;

                if (resolved.reason === 'model-unavailable') {
                  throw new ServiceError('model-in-use', 409, {
                    sessionId: sid,
                    conversationId: ref.conversationId,
                    profileId: ref.profileKey,
                    model: ref.binding.model,
                  });
                }
                if (resolved.reason === 'effort-unsupported' && resolved.effort !== null) {
                  throw new ServiceError('effort-in-use', 409, {
                    sessionId: sid,
                    conversationId: ref.conversationId,
                    profileId: ref.profileKey,
                    model: ref.binding.model,
                    effort: resolved.effort,
                    supportedEfforts: [...resolved.supportedEfforts],
                  });
                }
              }
            }
            const presets = ctrl.activeBranchReferencedPresets();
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
        }

        const diff = diffHostSurfaceSnapshots(prevSurface, candidate);
        if (!diff.declarationsChanged && !diff.callbacksChanged) {
          return {
            generation: prevSurface.generation,
            changed: false,
            retired: Promise.resolve(),
          };
        }

        // Capture compatibility, tool watch, and skill watch snapshots BEFORE swapping `currentSurface`.
        const wasCompatible = new Map<string, boolean>();
        const beforeWatch = new Map<string, Map<string, ConversationToolWatchSnapshot>>();
        const beforeSkillWatch = new Map<string, Map<string, ConversationSkillWatchSnapshot>>();
        for (const { sid, session, ctrl } of lockedSessions) {
          if (session.isClosed) continue;
          wasCompatible.set(sid, ctrl.isCompatible());
          if (diff.declarationsChanged) {
            beforeWatch.set(sid, ctrl.captureToolWatchStates());
            beforeSkillWatch.set(sid, ctrl.captureSkillWatchStates());
          }
        }

        // Atomically swap snapshot (even on callback-only refresh where `declarationsChanged === false`).
        const nextGeneration = diff.declarationsChanged
          ? prevSurface.generation + 1
          : prevSurface.generation;
        ctx.setCurrentSurface({ ...candidate, generation: nextGeneration });
        const activeSurface = ctx.getCurrentSurface();
        const retired = ctx.retirementTracker.waitForDrain(diff.retiredTools);

        // Synchronously advance `BINDING_KEY` ONLY for sessions that were ALREADY `compatible === true` before update.
        const bindingFailures: Record<string, string> = {};
        for (const { sid, session, ctrl } of lockedSessions) {
          if (session.isClosed) continue;
          const sessionWasCompatible = wasCompatible.get(sid) === true;
          const prevPhase: BindingFallbackPhase = ctrl.isColdOpenDrifted() ? 'open' : 'execution';
          const nextPhase: BindingFallbackPhase = sessionWasCompatible ? 'surface_update' : 'open';
          const prevSeeds = ctrl.activeBranchImplementationSeeds(prevSurface, prevPhase);
          const nextSeeds = ctrl.activeBranchImplementationSeeds(activeSurface, nextPhase);
          const prevHash = ctx.availableHashForSurface(prevSurface, prevSeeds);
          const nextHash = ctx.availableHashForSurface(activeSurface, nextSeeds);
          if (sessionWasCompatible && nextHash !== prevHash) {
            try {
              ctrl.advanceBindingRecordLocked(nextHash);
            } catch (err) {
              ctrl.updateAvailableHash(nextHash);
              bindingFailures[sid] = err instanceof Error ? err.message : 'binding-write-failed';
            }
          } else {
            ctrl.updateAvailableHash(nextHash);
            if (!sessionWasCompatible && ctrl.isCompatible()) {
              ctrl.clearColdOpenDrifted();
            }
          }
        }

        // Emit per-conversation transient `tools_changed` & `skills_changed` watch events ONLY on declaration changes.
        if (diff.declarationsChanged) {
          for (const { sid, session, ctrl } of lockedSessions) {
            if (session.isClosed) continue;
            const beforeTools = beforeWatch.get(sid);
            if (beforeTools !== undefined) {
              ctrl.emitToolsChangedDiff(beforeTools, nextGeneration);
            }
            const beforeSkills = beforeSkillWatch.get(sid);
            if (beforeSkills !== undefined) {
              ctrl.emitSkillsChangedDiff(beforeSkills, nextGeneration);
            }
          }
        }

        return {
          generation: nextGeneration,
          changed: diff.declarationsChanged,
          retired,
          ...(Object.keys(bindingFailures).length === 0 ? {} : { bindingFailures }),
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
