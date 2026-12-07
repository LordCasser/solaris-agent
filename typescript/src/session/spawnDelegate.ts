/** Two-phase child spawn (`resolveSpawn` + `inheritSkills`), formal task delegation, and peer wake coordination (Layer 5). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { ResolveSpawn, SpawnResolveContext } from '../definitions/profile.js';
import type { TaskBoardItemInput } from '../definitions/taskBoard.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  conversationChange,
  hasActiveSubtreeReparentIntent,
  loadQueuedPendingDirectives,
  messageChange,
  pendingDirectiveChange,
  turnChange,
  validateConversationMetadata,
  type ConversationRecord,
  type PendingDirectiveRecord,
  type StoredMessage,
  type TurnRecord,
} from '../records/conversation.js';
import { delegationChange, type DelegationRecord } from '../records/delegation.js';
import { buildDelegationAssignedEvent, materializeRuntimeEvents } from '../records/runtimeEvent.js';
import type { DelegateArguments, DelegateResult } from '../runtime/collaboration/delegate.js';
import { resolveSessionArtifactProducer } from '../runtime/collaboration/inbox.js';
import type { SpawnArguments } from '../runtime/collaboration/spawn.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import { ARTIFACT_REF, CONTINUATION_REF } from '../runtime/tools/evidence.js';
import type { Change } from '../storage/journal.js';
import type { CommitMutex } from '../surface/concurrency.js';
import {
  resolveProfileAllowedSkillIds,
  resolveProfileDefaultSkillIds,
  validateExplicitSkillIds,
} from '../surface/skills.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { raceWithAbort } from '../util/async.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

export type SpawnChildContext = {
  readonly sessionId: string;
  readonly sessionSignal: AbortSignal;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly pendingSpawnIds: Set<string>;
  readonly pendingSpawnProfiles: Map<string, string>;
  readonly pendingSpawnModels: Map<string, { readonly profileKey: string; readonly model: string; readonly effort?: ReasoningEffort | null }>;
  readonly pendingSpawnCountsByParent: Map<string, number>;
  readonly resolveSpawn?: ResolveSpawn;
  requireOpen(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  currentBranchId(): string;
  currentSeq(): number;
  commitInternal(changes: readonly Change[]): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

type ParsedSpawnResolution = {
  readonly metadataOverride: 'inherit' | 'clear' | 'set';
  readonly metadata?: Record<string, unknown>;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly model?: string;
  readonly effortOverride: 'inherit' | 'clear' | 'set';
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokensOverride: 'inherit' | 'clear' | 'set';
  readonly maxOutputTokens?: number;
};

const SPAWN_RESOLUTION_KEYS = new Set([
  'metadata',
  'skills',
  'instructionPreset',
  'initialTasks',
  'model',
  'effort',
  'maxOutputTokens',
]);

function parseRawSpawnResolution(raw: unknown): ParsedSpawnResolution {
  if (raw === null || raw === undefined) {
    return { metadataOverride: 'inherit', effortOverride: 'inherit', maxOutputTokensOverride: 'inherit' };
  }
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-spawn-resolution', 400, { reason: 'resolution-must-be-object' });
  }
  for (const key of Object.keys(raw)) {
    if (!SPAWN_RESOLUTION_KEYS.has(key)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: key });
    }
  }

  let metadataOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let metadata: Record<string, unknown> | undefined;
  if (Object.hasOwn(raw, 'metadata') && raw.metadata !== undefined) {
    if (raw.metadata === null) {
      metadataOverride = 'clear';
    } else if (!isJsonObject(raw.metadata)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'metadata' });
    } else {
      metadataOverride = 'set';
      metadata = validateConversationMetadata(raw.metadata);
    }
  }

  let skills: readonly string[] | undefined;
  if (Object.hasOwn(raw, 'skills') && raw.skills !== undefined) {
    if (!Array.isArray(raw.skills) || raw.skills.some(s => typeof s !== 'string')) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'skills' });
    }
    skills = [...(raw.skills as string[])];
  }

  let instructionPreset: string | undefined;
  if (Object.hasOwn(raw, 'instructionPreset') && raw.instructionPreset !== undefined && raw.instructionPreset !== null) {
    if (typeof raw.instructionPreset !== 'string' || raw.instructionPreset.length === 0) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'instructionPreset' });
    }
    instructionPreset = raw.instructionPreset;
  }

  let initialTasks: readonly TaskBoardItemInput[] | undefined;
  if (Object.hasOwn(raw, 'initialTasks') && raw.initialTasks !== undefined) {
    if (!Array.isArray(raw.initialTasks)) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'initialTasks' });
    }
    initialTasks = raw.initialTasks as readonly TaskBoardItemInput[];
  }

  let model: string | undefined;
  if (Object.hasOwn(raw, 'model') && raw.model !== undefined) {
    if (typeof raw.model !== 'string' || raw.model.length === 0) {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'model' });
    }
    model = raw.model;
  }

  let effortOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let effort: ReasoningEffort | undefined;
  if (Object.hasOwn(raw, 'effort') && raw.effort !== undefined) {
    if (raw.effort === null) {
      effortOverride = 'clear';
    } else if (typeof raw.effort === 'string' && raw.effort.length > 0) {
      effortOverride = 'set';
      effort = raw.effort as ReasoningEffort;
    } else {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'effort' });
    }
  }

  let maxOutputTokensOverride: 'inherit' | 'clear' | 'set' = 'inherit';
  let maxOutputTokens: number | undefined;
  if (Object.hasOwn(raw, 'maxOutputTokens') && raw.maxOutputTokens !== undefined) {
    if (raw.maxOutputTokens === null) {
      maxOutputTokensOverride = 'clear';
    } else if (typeof raw.maxOutputTokens === 'number' && Number.isSafeInteger(raw.maxOutputTokens)) {
      maxOutputTokensOverride = 'set';
      maxOutputTokens = raw.maxOutputTokens;
    } else {
      throw new ServiceError('invalid-spawn-resolution', 400, { field: 'maxOutputTokens' });
    }
  }

  return {
    metadataOverride,
    ...(metadata === undefined ? {} : { metadata }),
    ...(skills === undefined ? {} : { skills }),
    ...(instructionPreset === undefined ? {} : { instructionPreset }),
    ...(initialTasks === undefined ? {} : { initialTasks }),
    ...(model === undefined ? {} : { model }),
    effortOverride,
    ...(effort === undefined ? {} : { effort }),
    maxOutputTokensOverride,
    ...(maxOutputTokens === undefined ? {} : { maxOutputTokens }),
  };
}

function dedupPreserveOrder(items: Iterable<string>): string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const item of items) {
    if (!seen.has(item)) {
      seen.add(item);
      out.push(item);
    }
  }
  return out;
}

/** Two-phase short-lock child spawn protocol with `resolveSpawn`, `inheritSkills`, Phase-2 live re-validation,
 *  cancel-signal racing, incremental profile skill materialization, and atomic `finally` slot release. */
export async function spawnChildConversation(
  ctx: SpawnChildContext,
  parentId: string,
  turnId: string,
  callRef: string,
  args: SpawnArguments,
  signal: AbortSignal,
): Promise<{ conversation: ConversationRecord; turnId?: string; delegationRef?: string }> {
  const childConversationId = args.conversationId ?? `conv_${newRef().slice(0, 12)}`;
  const effectiveSignal = AbortSignal.any([signal, ctx.sessionSignal]);

  let reservationHeld = false;
  const releaseReservationLocked = (): void => {
    if (!reservationHeld) return;
    reservationHeld = false;
    ctx.pendingSpawnIds.delete(childConversationId);
    ctx.pendingSpawnProfiles.delete(childConversationId);
    ctx.pendingSpawnModels.delete(childConversationId);
    const cur = ctx.pendingSpawnCountsByParent.get(parentId) ?? 0;
    if (cur <= 1) ctx.pendingSpawnCountsByParent.delete(parentId);
    else ctx.pendingSpawnCountsByParent.set(parentId, cur - 1);
  };

  // Phase 1 (holding `commitMutex`): pre-validate topology, delegation, requested model/effort/skills, and reserve slot/ID.
  const resolveContext = await ctx.commitMutex.run(async (): Promise<SpawnResolveContext> => {
    ctx.requireOpen();
    if (effectiveSignal.aborted) {
      throw new ServiceError('cancelled');
    }
    if (hasActiveSubtreeReparentIntent(ctx.getBranchRecords())) {
      throw new ServiceError('invalid-reparent', 409, {
        conversationId: parentId,
        reason: 'reparent-recovery-pending',
      });
    }
    const parentConv = ctx.registry.peek(parentId);
    if (parentConv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
    }
    if (parentConv.lifecycle === 'closed' || ctx.isClosing(parentId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: parentId });
    }
    if (parentConv.lifecycle !== 'active' || parentConv.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }
    const hasRequestedEffort = Object.hasOwn(args, 'effort') && args.effort !== undefined;
    // Dry-run topology, depth, maxOpenChildren, allowedProfiles, toolPool, model/effort, and ID uniqueness.
    const dryPrepared = ctx.registry.prepareCreate({
      conversationId: childConversationId,
      parentId,
      profileId: args.profileId,
      ...(args.model === undefined ? {} : { model: args.model }),
      ...(hasRequestedEffort ? { effort: args.effort } : {}),
      retention: args.retention,
      tools: args.tools,
      allowAskUser: args.allowAskUser,
      remainingDepth: args.remainingDepth,
      reservedIds: ctx.pendingSpawnIds,
      reservedChildCount: ctx.pendingSpawnCountsByParent.get(parentId) ?? 0,
      createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
      branchId: ctx.currentBranchId(),
    });

    const surface = ctx.getSurface();
    const parentProfile = surface.profiles.get(parentConv.profileKey);

    // Validate model-requested `skills` strictly against `surface.skills` (`skill-not-registered`)
    // and `parentVisibleSkills ∩ childAllowedSkills` (`skill-not-allowed`) BEFORE `resolveSpawn`.
    if (args.skills !== undefined) {
      const parentVisible = parentProfile === undefined
        ? new Set<string>()
        : new Set(resolveProfileAllowedSkillIds(parentProfile, surface.skills));
      const childProfile = surface.profiles.get(args.profileId)!;
      const childAllowed = new Set(resolveProfileAllowedSkillIds(childProfile, surface.skills));
      const intersection = new Set([...parentVisible].filter(id => childAllowed.has(id)));
      validateExplicitSkillIds({
        skills: args.skills,
        serverSkills: surface.skills,
        allowedSet: intersection,
        profileId: args.profileId,
      });
    }

    ctx.pendingSpawnIds.add(childConversationId);
    ctx.pendingSpawnProfiles.set(childConversationId, args.profileId);
    ctx.pendingSpawnModels.set(childConversationId, {
      profileKey: args.profileId,
      model: dryPrepared.record.activeBinding.model,
      ...(dryPrepared.record.activeBinding.effort === undefined
        ? {}
        : { effort: dryPrepared.record.activeBinding.effort }),
    });
    ctx.pendingSpawnCountsByParent.set(parentId, (ctx.pendingSpawnCountsByParent.get(parentId) ?? 0) + 1);
    reservationHeld = true;

    const parentModel = parentConv.activeBinding.model || parentProfile?.models.default || '';
    const parentEffort = resolveEffectiveEffort(parentConv.activeBinding);

    return {
      sessionId: ctx.sessionId,
      parentConversationId: parentId,
      parentProfileId: parentConv.profileKey,
      parentModel,
      parentEffort,
      ...(parentConv.metadata === undefined
        ? {}
        : { parentMetadata: Object.freeze(clone(parentConv.metadata)) }),
      parentPinnedSkills: Object.freeze([...parentConv.activeBinding.loadedSkills]),
      parentInstructionPreset: parentConv.activeBinding.instructionPreset ?? null,
      childConversationId,
      profileId: args.profileId,
      ...(args.model === undefined ? {} : { requestedModel: args.model }),
      ...(hasRequestedEffort ? { requestedEffort: args.effort } : {}),
      ...(args.skills === undefined ? {} : { requestedSkills: Object.freeze([...args.skills]) }),
      signal: effectiveSignal,
    };
  });

  try {
    // Unlocked external `resolveSpawn` invocation raced against cancel/session abort signal.
    let parsedResolution: ParsedSpawnResolution = {
      metadataOverride: 'inherit',
      effortOverride: 'inherit',
      maxOutputTokensOverride: 'inherit',
    };
    if (ctx.resolveSpawn !== undefined) {
      const raced = await raceWithAbort(Promise.resolve(ctx.resolveSpawn(resolveContext)), effectiveSignal);
      if (raced === 'aborted') {
        throw new ServiceError('cancelled');
      }
      parsedResolution = parseRawSpawnResolution(raced);
    }

    // Phase 2 (re-acquiring `commitMutex`): re-read live immutable `HostSurfaceSnapshot`,
    // recompute & re-validate `baseSkills` / `resolution.skills`, commit, and launch first turn.
    return await ctx.commitMutex.run(async () => {
      ctx.requireOpen();
      if (effectiveSignal.aborted) {
        throw new ServiceError('cancelled');
      }
      if (hasActiveSubtreeReparentIntent(ctx.getBranchRecords())) {
        throw new ServiceError('invalid-reparent', 409, {
          conversationId: parentId,
          reason: 'reparent-recovery-pending',
        });
      }
      const liveParent = ctx.registry.peek(parentId);
      if (liveParent !== undefined && (liveParent.lifecycle === 'closed' || ctx.isClosing(parentId))) {
        throw new ServiceError('conversation-closed', 409, { conversationId: parentId });
      }
      if (liveParent === undefined || liveParent.lifecycle !== 'active' || liveParent.activeTurnId !== turnId) {
        throw new ServiceError('cancelled');
      }

      const liveSurface = ctx.getSurface();
      const liveChildProfile = liveSurface.profiles.get(args.profileId);
      if (liveChildProfile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: args.profileId });
      }
      const liveParentProfile = liveSurface.profiles.get(liveParent.profileKey);

      const childAllowedSet = new Set<string>(resolveProfileAllowedSkillIds(liveChildProfile, liveSurface.skills));
      const childDefaultSkills = resolveProfileDefaultSkillIds(liveChildProfile, liveSurface.skills);

      const liveParentVisible = liveParentProfile === undefined
        ? new Set<string>()
        : new Set<string>(resolveProfileAllowedSkillIds(liveParentProfile, liveSurface.skills));
      if (args.skills !== undefined) {
        const liveIntersection = new Set([...liveParentVisible].filter(id => childAllowedSet.has(id)));
        validateExplicitSkillIds({
          skills: args.skills,
          serverSkills: liveSurface.skills,
          allowedSet: liveIntersection,
          profileId: args.profileId,
        });
      }

      const inheritSkills = liveParentProfile?.delegation?.inheritSkills === 'intersect'
        ? liveParent.activeBinding.loadedSkills.filter(sid => liveSurface.skills.has(sid) && childAllowedSet.has(sid))
        : [];
      const baseSkills = dedupPreserveOrder([
        ...childDefaultSkills,
        ...inheritSkills,
        ...(args.skills ?? []),
      ]);

      let finalLoadedSkills: readonly string[];
      if (parsedResolution.skills !== undefined) {
        finalLoadedSkills = validateExplicitSkillIds({
          skills: parsedResolution.skills,
          serverSkills: liveSurface.skills,
          allowedSet: childAllowedSet,
          profileId: args.profileId,
        });
      } else {
        finalLoadedSkills = baseSkills;
      }

      if (parsedResolution.instructionPreset !== undefined) {
        const presets = liveChildProfile.instructionPresets;
        if (presets === undefined || !Object.hasOwn(presets, parsedResolution.instructionPreset)) {
          throw new ServiceError('invalid-instruction-preset', 400, { preset: parsedResolution.instructionPreset });
        }
      }

      let childMetadata: Record<string, unknown> | undefined;
      if (parsedResolution.metadataOverride === 'inherit') {
        childMetadata = liveParent.metadata === undefined ? undefined : clone(liveParent.metadata);
      } else if (parsedResolution.metadataOverride === 'clear') {
        childMetadata = undefined;
      } else {
        childMetadata = parsedResolution.metadata;
      }

      const finalModel = parsedResolution.model ?? args.model;
      let hasFinalEffort = false;
      let finalEffort: ReasoningEffort | null | undefined;
      if (parsedResolution.effortOverride === 'clear') {
        hasFinalEffort = true;
        finalEffort = null;
      } else if (parsedResolution.effortOverride === 'set') {
        hasFinalEffort = true;
        finalEffort = parsedResolution.effort;
      } else if (Object.hasOwn(args, 'effort') && args.effort !== undefined) {
        hasFinalEffort = true;
        finalEffort = args.effort;
      }
      let finalMaxOutputTokens: number | null | undefined;
      if (parsedResolution.maxOutputTokensOverride === 'clear') {
        finalMaxOutputTokens = null;
      } else if (parsedResolution.maxOutputTokensOverride === 'set') {
        finalMaxOutputTokens = parsedResolution.maxOutputTokens;
      }

      releaseReservationLocked();
      const prepared = ctx.registry.prepareCreate({
        conversationId: childConversationId,
        parentId,
        profileId: args.profileId,
        ...(finalModel === undefined ? {} : { model: finalModel }),
        ...(hasFinalEffort ? { effort: finalEffort } : {}),
        ...(finalMaxOutputTokens === undefined ? {} : { maxOutputTokens: finalMaxOutputTokens }),
        retention: args.retention,
        tools: args.tools,
        allowAskUser: args.allowAskUser,
        remainingDepth: args.remainingDepth,
        reservedIds: ctx.pendingSpawnIds,
        reservedChildCount: ctx.pendingSpawnCountsByParent.get(parentId) ?? 0,
        commitSeq: ctx.currentSeq() + 1,
        ...(childMetadata === undefined ? {} : { metadata: childMetadata }),
        loadedSkills: finalLoadedSkills,
        ...(parsedResolution.instructionPreset === undefined
          ? {}
          : { instructionPreset: parsedResolution.instructionPreset }),
        ...(parsedResolution.initialTasks === undefined ? {} : { initialTasks: parsedResolution.initialTasks }),
        createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
        branchId: ctx.currentBranchId(),
      });

      if (args.prompt === undefined) {
        ctx.commitInternal(prepared.changes);
        ctx.registry.adoptConversation(prepared.record);
        return {
          conversation: ctx.registry.get(prepared.record.conversationId)!,
        };
      }

      const childId = prepared.record.conversationId;
      const childTurnId = newRef();
      const reqId = newRef();
      const stamp = now();
      const activeChild: ConversationRecord = {
        ...prepared.record,
        lifecycle: 'active',
        activeTurnId: childTurnId,
        messageCount: 1,
      };
      const openingMsg: StoredMessage = {
        index: 0,
        role: 'user',
        content: args.prompt,
        turnId: childTurnId,
        requestId: reqId,
        createdAt: stamp,
      };
      const turnRecord: TurnRecord = {
        turnId: childTurnId,
        conversationId: childId,
        requestId: reqId,
        branchId: activeChild.activeBranchId,
        status: 'running',
        startedAt: stamp,
      };
      const delegationRecord: DelegationRecord = {
        delegationRef: callRef,
        kind: 'spawn',
        delegatorConversationId: parentId,
        delegatorTurnId: turnId,
        targetConversationId: childId,
        targetTurnId: childTurnId,
        status: 'running',
        createdAt: stamp,
        settledAt: null,
        pauseReason: null,
        outcome: null,
        deliveredToDelegator: false,
        observedByDelegator: false,
      };
      const otherChanges = prepared.changes.filter(c => c.id !== `conversation:${childId}`);
      const batchChanges: Change[] = [
        conversationChange(activeChild),
        ...otherChanges,
        messageChange(childId, openingMsg),
        turnChange(turnRecord),
        delegationChange(delegationRecord),
      ];

      ctx.registry.waitGraph.tryAddDelegationEdge(callRef, parentId, childId);
      try {
        ctx.commitInternal(batchChanges);
      } catch (err) {
        ctx.registry.waitGraph.removeDelegationEdge(callRef);
        throw err;
      }
      ctx.registry.adoptConversation(activeChild);
      const childDriver = ctx.ensureDriver(childId);
      childDriver.attachRunningTurn({ turnId: childTurnId, requestId: reqId });

      return {
        conversation: ctx.registry.get(childId)!,
        turnId: childTurnId,
        delegationRef: callRef,
      };
    });
  } finally {
    if (reservationHeld) {
      await ctx.commitMutex.run(() => {
        releaseReservationLocked();
      }).catch(() => {
        releaseReservationLocked();
      });
    }
  }
}

export type DelegateTaskContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly interactionChannel: InteractionChannelImpl;
  requireOpen(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  commitInternal(changes: readonly Change[]): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
};

/** Formal `conversation_delegate({ targetId, prompt, artifactRefs? })` (`1 delegation = 1 dedicated Turn`). */
export async function delegateTaskToConversation(
  ctx: DelegateTaskContext,
  callerId: string,
  turnId: string,
  callRef: string,
  args: DelegateArguments,
): Promise<DelegateResult> {
  return await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    const caller = ctx.registry.peek(callerId);
    if (caller === undefined || caller.lifecycle === 'closed' || ctx.isClosing(callerId)) {
      throw new ServiceError('conversation-closed', 409, { conversationId: callerId });
    }
    if (caller.lifecycle !== 'active' || caller.activeTurnId !== turnId) {
      throw new ServiceError('cancelled');
    }

    if (args.targetId === callerId) {
      throw new ServiceError('self-target-forbidden', 400, { conversationId: callerId });
    }
    const target = ctx.registry.peek(args.targetId);
    if (target === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: args.targetId });
    }
    if (target.lifecycle === 'closed' || ctx.isClosing(args.targetId)) {
      throw new ServiceError('target-closed', 409, {
        conversationId: args.targetId,
        retention: target.retention,
        canAsk: true,
        ...(target.closedAt === undefined ? {} : { closedAt: target.closedAt }),
      });
    }
    if (target.lifecycle === 'paused') {
      throw new ServiceError('target-paused', 409, {
        conversationId: args.targetId,
        ...(target.pauseReason === undefined ? {} : { pauseReason: target.pauseReason }),
      });
    }

    const branchRecords = ctx.getBranchRecords();
    let uniqueArtifactRefs: string[] | undefined;
    let producerCallRefs: Record<string, string> | undefined;
    if (args.artifactRefs !== undefined && args.artifactRefs.length > 0) {
      const seen = new Set<string>();
      const cleaned: string[] = [];
      for (const rawRef of args.artifactRefs) {
        const trimmed = rawRef.trim();
        if (!ARTIFACT_REF.test(trimmed) && !CONTINUATION_REF.test(trimmed)) {
          throw new ServiceError('invalid-input', 400, { field: 'artifactRefs', artifactRef: rawRef });
        }
        if (!seen.has(trimmed)) {
          seen.add(trimmed);
          cleaned.push(trimmed);
        }
      }
      if (cleaned.length > 0) {
        uniqueArtifactRefs = cleaned;
        producerCallRefs = {};
        for (const ref of uniqueArtifactRefs) {
          producerCallRefs[ref] = resolveSessionArtifactProducer(branchRecords, ref, callerId);
        }
      }
    }

    ctx.registry.waitGraph.tryAddDelegationEdge(callRef, callerId, args.targetId);

    const targetDriver = ctx.drivers.get(args.targetId);
    const queuedDirectives = loadQueuedPendingDirectives(branchRecords, args.targetId);
    const hasPendingAskUser = ctx.interactionChannel
      .listPending({ conversationId: args.targetId })
      .some(item => item.kind === 'ask_user');
    const canStartImmediately =
      target.lifecycle === 'idle'
      && targetDriver?.isRunning !== true
      && queuedDirectives.length === 0
      && !hasPendingAskUser;

    const stamp = now();
    if (canStartImmediately) {
      const childTurnId = newRef();
      const reqId = newRef();
      const assignedEvent = buildDelegationAssignedEvent({
        delegationRef: callRef,
        fromConversationId: callerId,
        fromTurnId: turnId,
        prompt: args.prompt,
        ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
        createdAt: stamp,
      });
      const materialized = materializeRuntimeEvents({
        events: [assignedEvent],
        startIndex: target.messageCount,
        turnId: childTurnId,
        requestId: reqId,
      });
      const activeTarget: ConversationRecord = {
        ...target,
        lifecycle: 'active',
        pauseReason: undefined,
        pauseNote: undefined,
        activeTurnId: childTurnId,
        messageCount: target.messageCount + materialized.length,
      };
      const turnRecord: TurnRecord = {
        turnId: childTurnId,
        conversationId: args.targetId,
        requestId: reqId,
        branchId: target.activeBranchId,
        status: 'running',
        startedAt: stamp,
      };
      const delegationRecord: DelegationRecord = {
        delegationRef: callRef,
        kind: 'delegate',
        delegatorConversationId: callerId,
        delegatorTurnId: turnId,
        targetConversationId: args.targetId,
        targetTurnId: childTurnId,
        status: 'running',
        ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
        ...(producerCallRefs === undefined ? {} : { producerCallRefs }),
        createdAt: stamp,
        settledAt: null,
        pauseReason: null,
        outcome: null,
        deliveredToDelegator: false,
        observedByDelegator: false,
      };
      try {
        ctx.commitInternal([
          ...materialized.map(msg => messageChange(args.targetId, msg)),
          turnChange(turnRecord),
          delegationChange(delegationRecord),
          conversationChange(activeTarget),
        ]);
      } catch (err) {
        ctx.registry.waitGraph.removeDelegationEdge(callRef);
        throw err;
      }
      ctx.registry.adoptConversation(activeTarget);
      const driver = ctx.ensureDriver(args.targetId);
      driver.attachRunningTurn({ turnId: childTurnId, requestId: reqId });
      return {
        delegationRef: callRef,
        targetConversationId: args.targetId,
        status: 'running',
        turnId: childTurnId,
      };
    }

    const reqId = newRef();
    const driver = ctx.ensureDriver(args.targetId);
    const order = driver.allocateDirectiveOrder();
    const delegationPayload = {
      delegationRef: callRef,
      fromConversationId: callerId,
      fromTurnId: turnId,
      prompt: args.prompt,
      ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
    };
    const delegationRecord: DelegationRecord = {
      delegationRef: callRef,
      kind: 'delegate',
      delegatorConversationId: callerId,
      delegatorTurnId: turnId,
      targetConversationId: args.targetId,
      targetTurnId: null,
      status: 'queued',
      ...(uniqueArtifactRefs === undefined ? {} : { artifactRefs: uniqueArtifactRefs }),
      ...(producerCallRefs === undefined ? {} : { producerCallRefs }),
      createdAt: stamp,
      settledAt: null,
      pauseReason: null,
      outcome: null,
      deliveredToDelegator: false,
      observedByDelegator: false,
    };
    const pendingDir: PendingDirectiveRecord = {
      requestId: reqId,
      conversationId: args.targetId,
      control: 'followUp',
      reduced: {},
      nextBinding: clone(target.activeBinding),
      delegation: delegationPayload,
      status: 'queued',
      order,
      createdAt: stamp,
    };
    try {
      ctx.commitInternal([delegationChange(delegationRecord), pendingDirectiveChange(pendingDir)]);
    } catch (err) {
      ctx.registry.waitGraph.removeDelegationEdge(callRef);
      throw err;
    }
    driver.adoptQueuedDelegationDirective({
      requestId: reqId,
      control: 'followUp',
      reduced: {},
      nextBinding: clone(target.activeBinding),
      delegation: delegationPayload,
    });
    ctx.registry.waitGraph.notify(args.targetId);
    return {
      delegationRef: callRef,
      targetConversationId: args.targetId,
      status: 'queued',
    };
  });
}

/** Wake or notify a peer conversation after inbox delivery. */
export function wakePeerConversation(
  registry: ConversationRegistry,
  ensureDriver: (cid: string) => ConversationTurnDriver,
  targetId: string,
  mode: 'auto-wake' | 'notify',
): void {
  const driver = ensureDriver(targetId);
  if (mode === 'auto-wake') {
    driver.wakeForPendingWork('inbox');
  } else {
    driver.notifyBoundary();
  }
  registry.waitGraph.notify(targetId);
}
