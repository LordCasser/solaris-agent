/** Unified Session coordinator integrating Layers 1–5 (delegates subsystems to cohesive siblings). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { RetentionPolicy } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart, ProviderProtocol } from '../llm/types.js';
import { projectActivityView, type ActivityView } from '../observation/activity.js';
import {
  readBranchArtifact,
  resolveBranchArtifactSource,
  validateArtifactSourceInput,
  validateReadArtifactInput,
  type ArtifactSlice,
  type ArtifactSource,
  type ArtifactSourceOptions,
  type ReadArtifactOptions,
} from '../observation/artifacts.js';
import { projectContextView, type ContextView } from '../observation/context.js';
import {
  projectToolFact,
  projectToolFacts,
  projectToolFactsByRefs,
  type ToolFactsByRefsOptions,
  type ToolFactsByRefsResult,
  type ToolFactsQueryOptions,
  type ToolFactView,
} from '../observation/facts.js';
import { projectTurns, type TurnListEntry, type TurnsQueryOptions } from '../observation/inputs.js';
import { projectResponseView, type ResponseView } from '../observation/response.js';
import { confirmedSessionTokensLowerBound, projectUsageView, type UsageQuery, type UsageView } from '../observation/usage.js';
import {
  projectBranches,
  projectMessagePage,
  projectMessagesPage,
  projectMessageSummaries,
  projectSessionView,
  type BranchSummary,
  type ImplementationView,
  type MessagePage,
  type MessagesPage,
  type MessagesPageOptions,
  type MessageSummariesOptions,
  type MessageSummaryPage,
  type SessionSummary,
  type SessionView,
} from '../observation/views.js';
import { SessionWatchObserver, type WatchOptions, type WatchStream } from '../observation/watch.js';
import { ATTEMPT_PREFIX } from '../records/attempt.js';
import { BINDING_KEY, bindingRecord, checkedBinding, type BindingRecord } from '../records/binding.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  activeSubtreeCloseTargetIds,
  assertStrictMetadataPatch,
  CONVERSATION_PREFIX,
  conversationChange,
  hasActiveSubtreeCloseIntent,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  loadSessionOverrides,
  MAX_CONVERSATION_METADATA_BYTES,
  parseConversationRecord,
  SESSION_SCHEMA_VERSION,
  sessionMetaChange,
  type ActiveBinding,
  type CompactionViewRecord,
  type ConversationRecord,
  type ConversationToolPool,
  type ReActPhase,
  type SessionMetaRecord,
  type SessionOverridesPatch,
  type SessionOverridesView,
} from '../records/conversation.js';
import { maxIsoTimestamp, OverlayRecords } from '../records/metaIndex.js';
import { loadTaskBoard, type TaskBoardItemInput, type TaskBoardRecord } from '../records/taskBoard.js';
import {
  checkedTimeline,
  hasOpenWork,
  visible,
  type OpenWork,
  type TimelinePoint,
} from '../records/timeline.js';
import type { CloseSubtreeResult } from '../runtime/collaboration/close.js';
import type { ConfigureToolResult } from '../runtime/collaboration/configure.js';
import { collectActiveDelegationMirrorEdges } from '../runtime/collaboration/delegationLifecycle.js';
import { hasIdleWakeableInbox, type PostEventOptions, type PostEventResult } from '../runtime/collaboration/inbox.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import { isSessionTokenWatermarkReached } from '../runtime/execution/quotas.js';
import {
  preparePausedUnpairedHitlForResume,
  recoverSessionState,
  type RecoveryReport,
} from '../runtime/execution/recovery.js';
import { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import {
  InteractionChannelImpl,
  type InteractionChannel,
  type InteractionHook,
} from '../runtime/interaction.js';
import { BackgroundTasks } from '../runtime/scheduler/background.js';
import { runConversationSideband, type SidebandOutcome, type SidebandPort, type SidebandSpec } from '../runtime/sideband.js';
import { artifactsDirOf } from '../runtime/tools/evidence.js';
import { Journal, type Change } from '../storage/journal.js';
import type { LazyBranchView } from '../storage/secondaryIndex.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveExecutionBindingOrThrow,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from '../surface/bindingFallback.js';
import {
  checkSessionReferentialIntegrity,
  extractActiveBranchImplementationSeeds,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import {
  resolveProfileAllowedSkillIds,
  resolveProfileDefaultSkillIds,
  validateExplicitSkillIds,
} from '../surface/skills.js';
import {
  CommitMutex,
  type HostSurfaceSnapshot,
  type ToolRetirementTracker,
} from '../surface/snapshot.js';
import type {
  ListToolsFilter,
  SessionOverridesPair,
  SessionToolView,
} from '../surface/toolPool.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject, onlyKeys, sameJson } from '../util/json.js';
import { now } from '../util/time.js';
import { AttemptObservations, pendingAttemptChanges } from './attempts.js';
import {
  buildObserveItem,
  cancelConversationSubtree,
  closeConversationSubtree,
  createConversationHandle,
  createSidebandPort,
  delegateTaskToConversation,
  spawnChildConversation,
  wakePeerConversation,
  type CloseSubtreeOptions,
  type ConversationHandle,
  type ResolveSpawn,
  type SpawnResolution,
  type SpawnResolveContext,
} from './conversation.js';
import {
  executeSessionConfigure,
  executeSessionDirective,
  type ConfigureConversationPatch,
  type DirectiveBehavior,
  type DirectiveControl,
  type DirectiveOptions,
  type DirectiveResult,
} from './directive.js';
import {
  emitAttemptRetryWatchEvent,
  emitCompactionWatchEvent,
  emitConversationBindingEvents,
  emitDeltaWatchEvent,
  emitToolProgressWatchEvent,
  executeSessionPostEvent,
  publishSessionWatchEvents,
  type SessionPostEventOptions,
} from './events.js';
import {
  applySessionOverrides,
  buildOverridesView,
  captureConversationSkillWatchStates,
  captureConversationToolWatchStates,
  emitSkillsChangedDiff,
  emitToolsChangedDiff,
  listSessionTools,
  type ConversationSkillWatchSnapshot,
  type ConversationToolWatchSnapshot,
  type MutableOverridesLayer,
  type OverridesContext,
  type SetOverridesOptions,
} from './overrides.js';
import {
  ConversationRegistry,
  type ConversationListFilter,
  type TopologyPolicy,
} from './registry.js';
import {
  activeCompactionViewOnBranch,
  allCompactionViewsOnBranch,
  collectActiveBranchProfileIds,
  collectActiveBranchReferencedBindings,
  collectActiveBranchReferencedModels,
  collectActiveBranchReferencedPresets,
  computeSessionOpenWork,
  decorateTimeline,
  executeSessionRebind,
  executeSessionRewind,
  listSessionSafePoints,
  type RebindOptions,
  type RewindOptions,
  type RewindResult,
  type SafePointsPage,
  type SessionTimelineContext,
} from './timeline.js';

export type {
  ConversationHandle,
  ConversationSkillWatchSnapshot,
  ConversationToolWatchSnapshot,
  RebindOptions,
  RecoveryReport,
  ResolveSpawn,
  RewindOptions,
  RewindResult,
  SafePointsPage,
  SessionPostEventOptions,
  SetOverridesOptions,
  SpawnResolution,
  SpawnResolveContext,
};

export type ResolveCredential = (credentialRef: string) => string | Promise<string>;

export type CreateChildConversationInput = {
  readonly conversationId?: string;
  readonly parentId?: string;
  readonly profileId: string;
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
  readonly retention?: RetentionPolicy;
  readonly tools?: readonly string[];
  readonly toolPool?: ConversationToolPool;
  readonly allowAskUser?: boolean;
  readonly remainingDepth?: number;
  readonly metadata?: Record<string, unknown>;
  readonly skills?: readonly string[];
  readonly instructionPreset?: string;
  readonly initialTasks?: readonly TaskBoardItemInput[];
};

export type SessionDirectiveOptions = DirectiveOptions & {
  readonly conversationId?: string;
};

export type UpdateMetadataOptions = {
  readonly touchUpdatedAt?: boolean;
};

export type ConversationRegistryHandle = {
  list(filter?: ConversationListFilter): ConversationRecord[];
  get(conversationId: string): ConversationHandle | undefined;
  foreground(): ConversationHandle;
  create(options: CreateChildConversationInput): Promise<ConversationHandle>;
  configure(conversationId: string, patch: ConfigureConversationPatch): Promise<ConversationRecord>;
  setForeground(conversationId: string): Promise<void>;
  reparent(conversationId: string, newParentId: string): Promise<void>;
  close(conversationId: string): Promise<ConversationRecord>;
};

export type SessionRuntimeDeps = {
  readonly sessionId: string;
  readonly dataDir: string;
  readonly journal: Journal;
  readonly getSurface: () => HostSurfaceSnapshot;
  readonly bindingFallback?: BindingFallbackPolicy;
  readonly serverToken: object;
  readonly retirementTracker: ToolRetirementTracker;
  readonly protocol: ProviderProtocol;
  readonly resolveCredential: ResolveCredential;
  readonly availableHash: string;
  readonly computeAvailableHash: (seeds: ActiveBranchImplementationSeeds) => string;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawn?: ResolveSpawn;
  readonly topologyPolicy?: TopologyPolicy;
  readonly artifactsDir?: string;
  readonly responseArtifactsDir?: string;
  readonly openedFromDisk?: boolean;
  readonly onClose?: () => void;
};

/** Internal control bridge exposed ONLY to `AgentServer` (not exported from package index). */
export type SessionServerControl = {
  readonly commitMutex: CommitMutex;
  isCompatible(): boolean;
  isColdOpenDrifted(): boolean;
  clearColdOpenDrifted(): void;
  updateAvailableHash(hash: string): void;
  advanceBindingRecordLocked(newHash: string): void;
  activeBranchImplementationSeeds(
    surfaceOverride?: HostSurfaceSnapshot,
    phase?: BindingFallbackPhase,
  ): ActiveBranchImplementationSeeds;
  rootProfileId(): string;
  activeBranchProfileIds(): Set<string>;
  activeBranchReferencedModels(): Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }>;
  activeBranchReferencedBindings(): Array<{ readonly conversationId: string; readonly profileKey: string; readonly binding: ActiveBinding }>;
  activeBranchReferencedPresets(): {
    readonly instructionPresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }>;
    readonly settlePresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }>;
  };
  pendingSpawnProfileIds(): Set<string>;
  pendingSpawnModels(): Array<{ readonly profileKey: string; readonly model: string; readonly effort?: ReasoningEffort | null }>;
  captureToolWatchStates(): Map<string, ConversationToolWatchSnapshot>;
  emitToolsChangedDiff(before: ReadonlyMap<string, ConversationToolWatchSnapshot>, generation: number): void;
  captureSkillWatchStates(): Map<string, ConversationSkillWatchSnapshot>;
  emitSkillsChangedDiff(before: ReadonlyMap<string, ConversationSkillWatchSnapshot>, generation: number): void;
  sessionSummary(): SessionSummary;
  suppressDerivedPublication(): void;
};

const sessionServerControls = new WeakMap<Session, SessionServerControl>();
const sessionJournals = new WeakMap<Session, Journal>();

/** Obtain the internal `AgentServer` control bridge for a `Session` instance. */
export function getSessionServerControl(session: Session): SessionServerControl {
  const ctrl = sessionServerControls.get(session);
  if (ctrl === undefined) {
    throw new ServiceError('internal-error', 500, { reason: 'missing-session-control' });
  }
  return ctrl;
}

/** Obtain the underlying `Journal` of a `Session` for internal server operations (e.g. live fork cut) and white-box tests.
 *  NOT exported from package entry `src/index.ts`. */
export function getSessionJournalForInternal(session: Session): Journal {
  const journal = sessionJournals.get(session);
  if (journal === undefined) {
    throw new ServiceError('internal-error', 500, { reason: 'missing-session-journal' });
  }
  return journal;
}

export class Session {
  readonly sessionId: string;
  private readonly journal: Journal;
  private readonly artifactsDir: string;
  private readonly responseArtifactsDir: string;
  private readonly registry: ConversationRegistry;
  private readonly interactionChannel: InteractionChannelImpl;
  private readonly backgroundTasks: BackgroundTasks;
  private readonly observations = new AttemptObservations();
  private readonly drivers = new Map<string, ConversationTurnDriver>();
  private readonly handles = new Map<string, ConversationHandle>();
  private readonly watchers = new Set<SessionWatchObserver>();
  private readonly lastPublishedConvState = new Map<string, string>();
  private readonly inFlightSidebands = new Set<string>();
  private readonly closingConversations = new Map<string, number>();
  private readonly pendingSpawnIds = new Set<string>();
  private readonly pendingSpawnProfiles = new Map<string, string>();
  private readonly pendingSpawnModels = new Map<string, { readonly profileKey: string; readonly model: string; readonly effort?: ReasoningEffort | null }>();
  private readonly pendingSpawnCountsByParent = new Map<string, number>();
  private readonly inFlightDirectives = new Map<string, { fingerprint: string; promise: Promise<DirectiveResult> }>();
  private readonly inFlightPostEvents = new Map<string, { fingerprint: string; promise: Promise<PostEventResult> }>();
  private readonly commitMutex: CommitMutex;
  private readonly sessionAbort = new AbortController();
  private memoryOverrides: MutableOverridesLayer = { toolGroups: {}, tools: {} };
  private sessionOverrides: MutableOverridesLayer = { toolGroups: {}, tools: {} };
  private overridesRev = 0;
  private branchRecords!: LazyBranchView;
  private currentAvailableHash: string;
  private coldOpenDrifted = false;
  private closed = false;
  private closePromise: Promise<void> | null = null;

  constructor(private readonly deps: SessionRuntimeDeps) {
    this.sessionId = deps.sessionId;
    this.journal = deps.journal;
    sessionJournals.set(this, deps.journal);
    this.artifactsDir = deps.artifactsDir ?? artifactsDirOf(deps.journal.path);
    this.responseArtifactsDir = deps.responseArtifactsDir ?? this.artifactsDir;
    this.currentAvailableHash = deps.availableHash;
    this.commitMutex = new CommitMutex(deps.serverToken);

    const surface = deps.getSurface();
    const maxBgTasks = [...surface.profiles.values()].reduce(
      (max, p) => Math.max(max, p.background?.maxTasks ?? 8),
      8,
    );
    this.backgroundTasks = new BackgroundTasks(maxBgTasks);
    this.registry = new ConversationRegistry(deps.getSurface, deps.topologyPolicy);
    this.interactionChannel = new InteractionChannelImpl({
      sessionId: this.sessionId,
      onInteraction: deps.onInteraction,
      commitChanges: changes => this.commitInternal(changes),
      runWithLock: fn => this.commitMutex.run(fn),
      onChanged: cid => this.registry.waitGraph.notify(cid),
    });

    sessionServerControls.set(this, {
      commitMutex: this.commitMutex,
      isCompatible: () => this.implementationStatus()?.compatible ?? true,
      isColdOpenDrifted: () => this.coldOpenDrifted,
      clearColdOpenDrifted: () => {
        this.coldOpenDrifted = false;
      },
      updateAvailableHash: hash => {
        this.currentAvailableHash = hash;
      },
      advanceBindingRecordLocked: newHash => {
        this.currentAvailableHash = newHash;
        this.coldOpenDrifted = false;
        this.commitInternal([{ id: BINDING_KEY, value: bindingRecord(newHash, now()) }]);
      },
      activeBranchImplementationSeeds: (surfaceOverride, phase) => {
        const targetSurface = surfaceOverride ?? this.deps.getSurface();
        return extractActiveBranchImplementationSeeds(this.branchRecords, targetSurface.defaultProfileId, {
          surface: targetSurface,
          policy: this.bindingFallbackPolicy(),
          sessionId: this.sessionId,
          phase: phase ?? (this.coldOpenDrifted ? 'open' : 'surface_update'),
        });
      },
      rootProfileId: () =>
        this.registry.peek(this.registry.rootConversationId)?.profileKey ?? this.deps.getSurface().defaultProfileId,
      activeBranchProfileIds: () => collectActiveBranchProfileIds(this.branchRecords, this.registry),
      activeBranchReferencedModels: () => collectActiveBranchReferencedModels(this.branchRecords, this.registry),
      activeBranchReferencedBindings: () => collectActiveBranchReferencedBindings(this.branchRecords, this.registry),
      activeBranchReferencedPresets: () => collectActiveBranchReferencedPresets(this.branchRecords, this.registry),
      pendingSpawnProfileIds: () => new Set(this.pendingSpawnProfiles.values()),
      pendingSpawnModels: () => [...this.pendingSpawnModels.values()],
      captureToolWatchStates: () => captureConversationToolWatchStates(this.overridesContext()),
      emitToolsChangedDiff: (before, generation) => {
        emitToolsChangedDiff(this.overridesContext(), before, generation);
      },
      captureSkillWatchStates: () => captureConversationSkillWatchStates(this.overridesContext()),
      emitSkillsChangedDiff: (before, generation) => {
        emitSkillsChangedDiff(this.overridesContext(), before, generation);
      },
      sessionSummary: () => this.computeLiveSessionSummary(),
      suppressDerivedPublication: () => {
        this.journal.suppressDerivedPublication();
      },
    });

    this.hydrateCurrentBranch();
    if (deps.openedFromDisk === true) {
      const openStatus = this.implementationStatus('open');
      this.coldOpenDrifted = openStatus !== null && !openStatus.compatible;
    }
  }

  /** Initialize a brand-new Session journal atomically with root conversation, binding, and session-start safe point. */
  static create(
    deps: SessionRuntimeDeps,
    options: {
      readonly profileId: string;
      readonly model?: string;
      readonly effort?: ReasoningEffort | null;
      readonly maxOutputTokens?: number | null;
      readonly metadata?: Record<string, unknown>;
      readonly skills?: readonly string[];
      readonly instructionPreset?: string;
      readonly initialTasks?: readonly TaskBoardItemInput[];
      readonly maxSessionTokens?: number | null;
    },
  ): Session {
    const surface = deps.getSurface();
    const profile = surface.profiles.get(options.profileId);
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: options.profileId });
    }
    const allowedSet = new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
    const loadedSkills = options.skills !== undefined
      ? validateExplicitSkillIds({
          skills: options.skills,
          serverSkills: surface.skills,
          allowedSet,
          profileId: profile.id,
        })
      : resolveProfileDefaultSkillIds(profile, surface.skills);

    const branchId = newRef();
    const createdAt = now();
    const tempReg = new ConversationRegistry(deps.getSurface, deps.topologyPolicy);
    const { changes } = tempReg.buildRootRecords({
      sessionId: deps.sessionId,
      schemaVersion: SESSION_SCHEMA_VERSION,
      profileId: options.profileId,
      model: options.model,
      effort: options.effort,
      maxOutputTokens: options.maxOutputTokens,
      branchId,
      metadata: options.metadata,
      loadedSkills,
      instructionPreset: options.instructionPreset,
      initialTasks: options.initialTasks,
      commitSeq: deps.journal.seq + 1,
      workspaceInstructions: surface.workspaceInstructions,
      maxSessionTokens: options.maxSessionTokens,
      createdAt,
    });

    const initChanges: Change[] = [
      ...changes,
      { id: BINDING_KEY, value: bindingRecord(deps.availableHash, createdAt) },
    ];
    const decorated = decorateTimeline(
      deps.journal.records,
      deps.journal.records,
      deps.journal.seq + 1,
      initChanges,
      'session-start',
      branchId,
    );
    deps.journal.append(decorated.changes);
    return new Session(deps);
  }

  /** Public `session.conversations` topology & handle namespace. */
  get conversations(): ConversationRegistryHandle {
    return {
      list: filter => this.listConversations(filter),
      get: cid => this.getConversation(cid),
      foreground: () => this.foregroundConversation(),
      create: options => this.createConversation(options),
      configure: (cid, patch) => this.configureConversation(cid, patch),
      setForeground: cid => this.setForeground(cid),
      reparent: (cid, newParentId) => this.reparent(cid, newParentId),
      close: cid => this.closeConversation(cid),
    };
  }

  /** Public `session.interactions` HITL non-destructive pending queue (Layer 5). */
  get interactions(): InteractionChannel {
    return this.interactionChannel;
  }

  /** Summary view of this Session. */
  view(): SessionView {
    this.requireOpen();
    const timeline = checkedTimeline(this.journal.records);
    const currentBranch = timeline.current === null
      ? null
      : { branchId: timeline.current.branchId, head: timeline.current.head };
    const summary = this.journal.computeSummary();
    return projectSessionView({
      meta: this.registry.meta,
      conversations: this.registry.all(),
      pendingInteractions: this.interactionChannel.pendingCount(),
      branch: currentBranch,
      implementation: this.implementationStatus(),
      updatedAt: summary?.updatedAt,
    });
  }

  /** Atomically merge-patch top-level `session:meta.metadata` (never mutates any `conversation:<cid>.metadata`).
   *  Allowed during active turns & drifted sessions; commits via standard timeline path without emitting safe points or WatchStream events. */
  async updateMetadata(
    patch: Record<string, unknown>,
    options?: UpdateMetadataOptions,
  ): Promise<Record<string, unknown> | undefined> {
    this.requireOpen();
    assertStrictMetadataPatch(patch);
    if (options !== undefined) {
      if (!isJsonObject(options)) {
        throw new ServiceError('invalid-input', 400, { field: 'options' });
      }
      onlyKeys(options, ['touchUpdatedAt'], 'invalid-input');
      if (options.touchUpdatedAt !== undefined && typeof options.touchUpdatedAt !== 'boolean') {
        throw new ServiceError('invalid-input', 400, { field: 'touchUpdatedAt' });
      }
    }
    const touchUpdatedAt = options?.touchUpdatedAt === true;

    return await this.commitMutex.run(async () => {
      this.requireOpen();
      const currentMeta = this.registry.meta;
      const currentMetadata = currentMeta.metadata;
      const merged: Record<string, unknown> = currentMetadata === undefined ? {} : clone(currentMetadata);
      for (const [k, v] of Object.entries(patch)) {
        if (v === null) {
          delete merged[k];
        } else {
          merged[k] = clone(v);
        }
      }
      const nextMetadata = Object.keys(merged).length === 0 ? undefined : merged;
      if (nextMetadata !== undefined) {
        const encodedBytes = Buffer.byteLength(JSON.stringify(nextMetadata), 'utf8');
        if (encodedBytes > MAX_CONVERSATION_METADATA_BYTES) {
          throw new ServiceError('invalid-input', 400, {
            field: 'metadata',
            maxBytes: MAX_CONVERSATION_METADATA_BYTES,
          });
        }
      }

      const isLegacyEmptyStored = currentMetadata !== undefined && Object.keys(currentMetadata).length === 0;
      const metadataUnchanged = !isLegacyEmptyStored && (
        (currentMetadata === undefined && nextMetadata === undefined)
        || (currentMetadata !== undefined && nextMetadata !== undefined && sameJson(currentMetadata, nextMetadata))
      );
      if (metadataUnchanged && !touchUpdatedAt) {
        return currentMetadata === undefined ? undefined : clone(currentMetadata);
      }

      const { metadata: _droppedMeta, ...restMeta } = currentMeta;
      const nextMeta: SessionMetaRecord = {
        ...restMeta,
        ...(nextMetadata === undefined ? {} : { metadata: nextMetadata }),
        ...(touchUpdatedAt ? { updatedAt: now() } : {}),
      };
      this.commitInternal([sessionMetaChange(nextMeta)], { safePoint: false, emitWatch: false });
      this.registry.adoptMeta(nextMeta);
      return nextMetadata === undefined ? undefined : clone(nextMetadata);
    });
  }

  listConversations(filter?: ConversationListFilter): ConversationRecord[] {
    this.requireOpen();
    return this.registry.list(filter);
  }

  getConversation(conversationId: string): ConversationHandle | undefined {
    this.requireOpen();
    if (this.registry.peek(conversationId) === undefined) return undefined;
    return this.ensureHandle(conversationId);
  }

  foregroundConversation(): ConversationHandle {
    this.requireOpen();
    return this.ensureHandle(this.registry.foregroundConversationId);
  }

  hasActiveWork(): boolean {
    if (this.closed) return false;
    return hasOpenWork(this.computeOpenWork());
  }

  async createConversation(options: CreateChildConversationInput): Promise<ConversationHandle> {
    this.requireOpen();
    const created = await this.commitMutex.run(async () => {
      this.requireOpen();
      this.requireCompatible();
      const surface = this.deps.getSurface();
      const profile = surface.profiles.get(options.profileId);
      if (profile === undefined) {
        throw new ServiceError('profile-not-found', 404, { profileId: options.profileId });
      }

      const allowedSet = new Set(resolveProfileAllowedSkillIds(profile, surface.skills));
      const loadedSkills = options.skills !== undefined
        ? validateExplicitSkillIds({
            skills: options.skills,
            serverSkills: surface.skills,
            allowedSet,
            profileId: profile.id,
          })
        : resolveProfileDefaultSkillIds(profile, surface.skills);

      const branchId = this.currentBranchId();
      const targetParentId = options.parentId ?? this.registry.meta.rootConversationId;
      if (this.isClosing(targetParentId)) {
        throw new ServiceError('conversation-closed', 409, { conversationId: targetParentId });
      }
      const prepared = this.registry.prepareCreate({
        ...options,
        loadedSkills,
        instructionPreset: options.instructionPreset,
        reservedIds: this.pendingSpawnIds,
        reservedChildCount: this.pendingSpawnCountsByParent.get(targetParentId) ?? 0,
        commitSeq: this.journal.seq + 1,
        createdBy: { kind: 'host' },
        branchId,
      });
      this.commitInternal(prepared.changes);
      this.registry.adoptConversation(prepared.record);
      return prepared.record;
    });
    return this.ensureHandle(created.conversationId);
  }

  async configureConversation(
    conversationId: string,
    patch: ConfigureConversationPatch,
  ): Promise<ConversationRecord> {
    const outcome = await executeSessionConfigure(
      {
        sessionId: this.sessionId,
        bindingFallback: this.bindingFallbackPolicy(),
        commitMutex: this.commitMutex,
        registry: this.registry,
        drivers: this.drivers,
        requireOpen: () => this.requireOpen(),
        requireCompatible: () => this.requireCompatible(),
        isClosing: cid => this.isClosing(cid),
        getBranchRecords: () => this.branchRecords,
        getSurface: () => this.deps.getSurface(),
        ensureDriver: cid => this.ensureDriver(cid),
        commitInternal: (changes, opts) => this.commitInternal(changes, opts),
      },
      conversationId,
      patch,
    );
    return outcome.record;
  }

  async setForeground(conversationId: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      if (this.isClosing(conversationId)) {
        throw new ServiceError('conversation-closed', 409, { conversationId });
      }
      const prepared = this.registry.prepareSetForeground(conversationId);
      this.commitInternal(prepared.changes);
      this.registry.adoptMeta(prepared.meta);
    });
  }

  async reparent(conversationId: string, newParentId: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      if (this.isClosing(conversationId)) {
        throw new ServiceError('conversation-closed', 409, { conversationId });
      }
      if (this.isClosing(newParentId)) {
        throw new ServiceError('conversation-closed', 409, { conversationId: newParentId });
      }
      for (const id of this.registry.subtreeIds(conversationId)) {
        if (this.isClosing(id)) {
          throw new ServiceError('conversation-closed', 409, { conversationId: id });
        }
      }
      const prepared = this.registry.prepareReparent(
        conversationId,
        newParentId,
        this.pendingSpawnCountsByParent.get(newParentId) ?? 0,
      );
      if (prepared.changes.length === 0) return;
      this.commitInternal(prepared.changes);
      for (const updated of prepared.updatedRecords) {
        this.registry.adoptConversation(updated);
      }
      if (prepared.oldParentId !== null) {
        this.drivers.get(prepared.oldParentId)?.notifyBoundary();
        this.registry.waitGraph.notify(prepared.oldParentId);
      }
      this.drivers.get(newParentId)?.notifyBoundary();
      this.registry.waitGraph.notify(newParentId);
      this.registry.waitGraph.notify(conversationId);
    });
  }

  async closeConversation(conversationId: string): Promise<ConversationRecord> {
    await this.closeConversationSubtreeInternal(conversationId);
    const closed = this.registry.get(conversationId);
    if (closed === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    return closed;
  }

  async directive(
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: SessionDirectiveOptions,
  ): Promise<DirectiveResult> {
    this.requireOpen();
    const cid = options?.conversationId ?? this.registry.foregroundConversationId;
    return await this.executeDirective(cid, control, behaviors, options);
  }

  async submit(
    content: string | readonly InputContentPart[],
    options?: SessionDirectiveOptions,
  ): Promise<DirectiveResult> {
    return await this.directive('followUp', [{ type: 'message', content }], options);
  }

  async compact(
    options: CompactionRunOptions & { readonly conversationId?: string } = {},
  ): Promise<CompactionOutcome> {
    this.requireOpen();
    const { conversationId, ...rest } = options;
    const cid = conversationId ?? this.registry.foregroundConversationId;
    return await this.ensureDriver(cid).compactNow(rest);
  }

  async postEvent(options: SessionPostEventOptions): Promise<PostEventResult> {
    this.requireOpen();
    const cid = isJsonObject(options) && options.conversationId !== undefined
      ? String(options.conversationId)
      : this.registry.foregroundConversationId;
    return await this.executePostEvent(cid, options);
  }

  messages(options: { readonly conversationId?: string; readonly limit?: number; readonly cursor?: number } = {}): MessagePage {
    this.requireOpen();
    const cid = options.conversationId ?? this.registry.foregroundConversationId;
    if (this.registry.peek(cid) === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
    const raw = loadConversationMessages(this.branchRecords, cid);
    return projectMessagePage(raw, options.limit ?? 100, options.cursor ?? 0);
  }

  messagesPage(options: MessagesPageOptions = {}): MessagesPage {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records, branchId } = this.resolveBranchForQuery(options.branchId);
    return projectMessagesPage({
      records,
      branchId,
      commitSeq: this.journal.seq,
      options,
    });
  }

  messageSummaries(options: MessageSummariesOptions = {}): MessageSummaryPage {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    const { records, branchId } = this.resolveBranchForQuery(options.branchId);
    return projectMessageSummaries({
      records,
      branchId,
      commitSeq: this.journal.seq,
      options,
    });
  }

  toolFactsByRefs(callRefs: readonly string[], options: ToolFactsByRefsOptions = {}): ToolFactsByRefsResult {
    this.requireOpen();
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    for (const key of Object.keys(options)) {
      if (key !== 'includeValues' && key !== 'includeArguments' && key !== 'branchId') {
        throw new ServiceError('invalid-arguments', 400, { field: key });
      }
    }
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectToolFactsByRefs({
      records,
      artifactsDir: this.artifactsDir,
      commitSeq: this.journal.seq,
      callRefs,
      includeValues: options.includeValues,
      includeArguments: options.includeArguments,
    });
  }

  /** Complete topology enumeration of all active and frozen branches sorted by `(createdSeq ASC, branchId ASCII ASC)`.
   *  Performs zero `journal.jsonl` body `pread`s on a warm index. */
  branches(): BranchSummary[] {
    this.requireOpen();
    return projectBranches(this.journal.records);
  }

  turns(options?: string | TurnsQueryOptions): TurnListEntry[] {
    this.requireOpen();
    if (options === undefined) {
      return projectTurns(this.branchRecords, undefined);
    }
    if (typeof options === 'string') {
      return projectTurns(this.branchRecords, options);
    }
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    for (const key of Object.keys(options)) {
      if (key !== 'conversationId' && key !== 'branchId') {
        throw new ServiceError('invalid-arguments', 400, { field: key });
      }
    }
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectTurns(records, options.conversationId);
  }

  activity(conversationId?: string): ActivityView {
    this.requireOpen();
    const phases = new Map<string, ReActPhase>();
    for (const [cid, driver] of this.drivers) phases.set(cid, driver.phase);
    const pendingByConv = new Map<string, number>();
    for (const item of this.interactionChannel.listPending()) {
      pendingByConv.set(item.conversationId, (pendingByConv.get(item.conversationId) ?? 0) + 1);
    }
    return projectActivityView(
      this.branchRecords,
      this.journal.seq,
      {
        phases,
        activeRequests: this.observations.activeRefs(this.branchRecords),
        pendingInteractionsByConv: pendingByConv,
      },
      conversationId,
    );
  }

  usage(query?: UsageQuery): UsageView {
    this.requireOpen();
    return projectUsageView(this.branchRecords, this.journal.seq, query);
  }

  response(requestRef: string): ResponseView {
    this.requireOpen();
    return projectResponseView(this.branchRecords, this.journal.seq, requestRef);
  }

  toolFact(callRef: string): ToolFactView {
    this.requireOpen();
    return projectToolFact(this.branchRecords, this.artifactsDir, callRef);
  }

  taskBoard(conversationId?: string): TaskBoardRecord | null {
    this.requireOpen();
    const cid = conversationId ?? this.registry.foregroundConversationId;
    if (this.registry.peek(cid) === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
    }
    return loadTaskBoard(this.branchRecords, cid);
  }

  toolFacts(options?: string | ToolFactsQueryOptions): ToolFactView[] {
    this.requireOpen();
    if (options === undefined) {
      return projectToolFacts(this.branchRecords, this.artifactsDir, undefined, true, false);
    }
    if (typeof options === 'string') {
      return projectToolFacts(this.branchRecords, this.artifactsDir, options, true, false);
    }
    if (!isJsonObject(options)) throw new ServiceError('invalid-arguments', 400);
    for (const key of Object.keys(options)) {
      if (key !== 'conversationId' && key !== 'branchId' && key !== 'includeValues' && key !== 'includeArguments') {
        throw new ServiceError('invalid-arguments', 400, { field: key });
      }
    }
    if (options.conversationId !== undefined && typeof options.conversationId !== 'string') {
      throw new ServiceError('invalid-arguments', 400, { field: 'conversationId' });
    }
    if (options.includeValues !== undefined && typeof options.includeValues !== 'boolean') {
      throw new ServiceError('invalid-arguments', 400, { field: 'includeValues' });
    }
    if (options.includeArguments !== undefined && typeof options.includeArguments !== 'boolean') {
      throw new ServiceError('invalid-arguments', 400, { field: 'includeArguments' });
    }
    const { records } = this.resolveBranchForQuery(options.branchId);
    return projectToolFacts(
      records,
      this.artifactsDir,
      options.conversationId,
      options.includeValues ?? true,
      options.includeArguments ?? false,
    );
  }

  /** Pure in-memory, zero-disk-I/O branch-scoped artifact provenance lookup (`null` if unowned on target branch). */
  artifactSource(artifactRef: string, options?: ArtifactSourceOptions): ArtifactSource | null {
    this.requireOpen();
    const input = validateArtifactSourceInput(artifactRef, options);
    const { records, branchId } = this.resolveBranchForQuery(input.branchId);
    return resolveBranchArtifactSource({
      input,
      branchRecords: records,
      journalRecords: this.journal.records,
      targetBranchId: branchId,
      artifactsDir: this.artifactsDir,
      responseArtifactsDir: this.responseArtifactsDir,
    });
  }

  /** Controlled, branch-scoped, anti-symlink, full-file SHA-256 verified read-only artifact slicing. */
  readArtifact(artifactRef: string, options?: ReadArtifactOptions): ArtifactSlice {
    this.requireOpen();
    const input = validateReadArtifactInput(artifactRef, options);
    const { records, branchId } = this.resolveBranchForQuery(input.branchId);
    return readBranchArtifact({
      input,
      branchRecords: records,
      journalRecords: this.journal.records,
      targetBranchId: branchId,
      artifactsDir: this.artifactsDir,
      responseArtifactsDir: this.responseArtifactsDir,
    });
  }

  context(conversationId?: string): ContextView {
    this.requireOpen();
    const cid = conversationId ?? this.registry.foregroundConversationId;
    const driver = this.ensureDriver(cid);
    return projectContextView({
      conversationId: cid,
      commitSeq: this.journal.seq,
      budget: driver.currentContextBudget(),
      rawMessages: loadConversationMessages(this.branchRecords, cid),
      activeCompactionView: this.activeCompactionViewOf(cid),
    });
  }

  listTools(conversationId?: string, filter?: ListToolsFilter): SessionToolView[] {
    return listSessionTools(this.overridesContext(), conversationId, filter);
  }

  overrides(): SessionOverridesView {
    this.requireOpen();
    return buildOverridesView(this.overridesRev, this.memoryOverrides, this.sessionOverrides);
  }

  async setOverrides(
    patch: SessionOverridesPatch,
    options?: SetOverridesOptions,
  ): Promise<SessionOverridesView> {
    return await applySessionOverrides(this.overridesContext(), patch, options);
  }

  watch(options: WatchOptions = {}): WatchStream {
    this.requireOpen();
    const snapshot: ActivityView & { readonly type: 'snapshot' } = {
      ...this.activity(options.conversationId),
      type: 'snapshot',
    };
    const observer = new SessionWatchObserver(
      options.conversationId,
      snapshot,
      () => {
        this.watchers.delete(observer);
      },
      options.signal,
    );
    this.watchers.add(observer);
    return observer;
  }

  async updateLimits(limits: { readonly maxSessionTokens: number | null }): Promise<SessionView> {
    this.requireOpen();
    if (!isJsonObject(limits)) {
      throw new ServiceError('invalid-limits', 400);
    }
    onlyKeys(limits, ['maxSessionTokens'], 'invalid-limits');
    if (
      !Object.hasOwn(limits, 'maxSessionTokens')
      || (limits.maxSessionTokens !== null
        && (typeof limits.maxSessionTokens !== 'number' || !Number.isSafeInteger(limits.maxSessionTokens) || limits.maxSessionTokens < 1))
    ) {
      throw new ServiceError('invalid-limits', 400, { field: 'maxSessionTokens' });
    }
    await this.commitMutex.run(async () => {
      this.requireOpen();
      const nextMeta: SessionMetaRecord = {
        ...this.registry.meta,
        maxSessionTokens: limits.maxSessionTokens,
      };
      this.commitInternal([sessionMetaChange(nextMeta)]);
      this.registry.adoptMeta(nextMeta);
    });
    return this.view();
  }

  async resume(conversationId?: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      this.requireCompatible();
      const hasPendingAskUser = (cid: string): boolean =>
        this.interactionChannel.listPending({ conversationId: cid }).some(item => item.kind === 'ask_user');
      const hasIdleDrainableWork = (cid: string): boolean =>
        loadQueuedPendingDirectives(this.branchRecords, cid).length > 0
        || (hasIdleWakeableInbox(this.branchRecords, cid) && !hasPendingAskUser(cid));

      const meta = this.registry.meta;
      const actual = confirmedSessionTokensLowerBound(this.branchRecords);
      const limit = meta.maxSessionTokens ?? null;

      const resumePausedConv = (cid: string, conv: ConversationRecord): void => {
        const hitlPlan = preparePausedUnpairedHitlForResume({
          records: this.branchRecords,
          interactionChannel: this.interactionChannel,
          conv,
          cancelRunningTools: false,
          stamp: now(),
        });
        if (hitlPlan.kind === 'settled') {
          const updatedConv: ConversationRecord = { ...conv, messageCount: hitlPlan.nextMessageCount };
          this.commitInternal([...hitlPlan.changes, conversationChange(updatedConv)]);
          this.interactionChannel.adoptRecovered(hitlPlan.expiredInteractions);
          this.registry.adoptConversation(updatedConv);
          this.ensureDriver(cid).wakeForPendingWork('resume');
          return;
        }
        if (hitlPlan.kind === 'waiting') {
          const surface = this.deps.getSurface();
          const fb = resolveExecutionBindingOrThrow({
            surface,
            policy: this.bindingFallbackPolicy(),
            sessionId: this.sessionId,
            conversationId: cid,
            profileId: conv.profileKey,
            currentBinding: conv.activeBinding,
          });
          const activeConv: ConversationRecord = {
            ...conv,
            lifecycle: 'active',
            pauseReason: undefined,
            pauseNote: undefined,
            activeBinding: fb.binding,
            messageCount: hitlPlan.nextMessageCount,
          };
          const fallbackReasons = fb.fallbackReason === undefined
            ? undefined
            : new Map<string, BindingFallbackReason>([[cid, fb.fallbackReason]]);
          this.commitInternal(
            [...hitlPlan.preChanges, conversationChange(activeConv)],
            fallbackReasons === undefined ? undefined : { fallbackReasons },
          );
          this.interactionChannel.adoptRecovered(hitlPlan.expiredInteractions);
          this.registry.adoptConversation(activeConv);
          this.registry.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(this.branchRecords));
          this.ensureDriver(cid).resumeRecoveredPendingInteractions(hitlPlan.waitingItems);
          return;
        }
        this.ensureDriver(cid).wakeForPendingWork('resume');
      };

      if (conversationId !== undefined) {
        const conv = this.registry.peek(conversationId);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        if (this.isClosing(conversationId) || conv.lifecycle === 'closed') {
          throw new ServiceError('conversation-closed', 409, { conversationId });
        }
        if (conv.lifecycle === 'idle' && hasIdleDrainableWork(conversationId)) {
          const driver = this.ensureDriver(conversationId);
          driver.syncFromRecord();
          driver.wakeForPendingWork('queued');
          return;
        }
        if (conv.lifecycle !== 'paused') {
          throw new ServiceError('not-paused', 409, { conversationId, lifecycle: conv.lifecycle });
        }
        if (conv.pauseReason === 'quota_paused' && isSessionTokenWatermarkReached(actual, limit)) {
          throw new ServiceError('session-token-quota-reached', 429, { limit, actual });
        }
        resumePausedConv(conversationId, conv);
        return;
      }

      const targets = this.registry.all()
        .filter(c => !this.isClosing(c.conversationId) && (c.lifecycle === 'paused' || (c.lifecycle === 'idle' && hasIdleDrainableWork(c.conversationId))))
        .map(c => c.conversationId);

      if (targets.length === 0) {
        const fgId = this.registry.foregroundConversationId;
        const fg = this.registry.peek(fgId);
        if (fg === undefined || fg.lifecycle === 'closed' || this.isClosing(fgId)) {
          throw new ServiceError('conversation-closed', 409, { conversationId: fgId });
        }
        throw new ServiceError('not-paused', 409, { conversationId: fgId, lifecycle: fg.lifecycle });
      }

      // Atomic preflight across ALL targets BEFORE waking any conversation (zero partial wake/commit on 429).
      for (const cid of targets) {
        const conv = this.registry.peek(cid);
        if (conv !== undefined && conv.lifecycle === 'paused' && conv.pauseReason === 'quota_paused' && isSessionTokenWatermarkReached(actual, limit)) {
          throw new ServiceError('session-token-quota-reached', 429, { limit, actual });
        }
      }

      for (const cid of targets) {
        const conv = this.registry.peek(cid);
        if (conv === undefined) continue;
        if (conv.lifecycle === 'paused') {
          resumePausedConv(cid, conv);
        } else if (conv.lifecycle === 'idle' && hasIdleDrainableWork(cid)) {
          const driver = this.ensureDriver(cid);
          driver.syncFromRecord();
          driver.wakeForPendingWork('queued');
        }
      }
    });
  }

  safePoints(): TimelinePoint[] {
    return [...this.listSafePoints().items];
  }

  listSafePoints(options: { readonly branchId?: string; readonly limit?: number; readonly cursor?: number } = {}): SafePointsPage {
    this.requireOpen();
    return listSessionSafePoints(this.journal, options);
  }

  async rewind(pointIdOrOptions: string | RewindOptions): Promise<RewindResult> {
    return await executeSessionRewind(this.timelineContext(), pointIdOrOptions);
  }

  async recover(): Promise<RecoveryReport> {
    this.requireOpen();
    return await this.commitMutex.run(async () => {
      this.requireOpen();
      return recoverSessionState({
        branchRecords: this.branchRecords,
        artifactsDir: this.artifactsDir,
        interactionChannel: this.interactionChannel,
        getSurface: () => this.deps.getSurface(),
        allConversations: () => this.registry.all(),
        peekConversation: cid => this.registry.peek(cid),
        adoptConversation: conv => this.registry.adoptConversation(conv),
        getSessionMeta: () => this.registry.meta,
        adoptMeta: meta => this.registry.adoptMeta(meta),
        pendingAttemptChanges: () => pendingAttemptChanges(this.branchRecords),
        commitChanges: (changes, opts) => this.commitInternal(changes, opts),
        syncAllDrivers: () => {
          for (const driver of this.drivers.values()) driver.syncFromRecord();
        },
        syncWaitGraphDelegations: () => {
          this.registry.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(this.branchRecords));
        },
        isCompatible: () => this.implementationStatus()?.compatible ?? true,
        resumeConversationPendingInteractions: (cid, items) => {
          this.ensureDriver(cid).resumeRecoveredPendingInteractions(items);
        },
        drainIdleConversation: cid => {
          const driver = this.ensureDriver(cid);
          driver.syncFromRecord();
          driver.wakeForPendingWork('queued');
        },
      });
    });
  }

  async rebind(options: RebindOptions = {}): Promise<ImplementationView> {
    return await executeSessionRebind(this.timelineContext(), options);
  }

  async whenIdle(): Promise<void> {
    while (true) {
      let waited = false;
      for (const driver of [...this.drivers.values()]) {
        if (driver.isRunning || driver.isDraining || driver.compaction.isInFlight()) {
          await driver.whenIdle();
          waited = true;
        }
      }
      if (this.inFlightSidebands.size > 0 || this.closingConversations.size > 0) {
        await new Promise(resolve => setTimeout(resolve, 10));
        waited = true;
      }
      if (!waited) return;
    }
  }

  get isClosed(): boolean {
    return this.closed;
  }

  close(): Promise<void> {
    if (this.closePromise !== null) return this.closePromise;
    this.closed = true;
    this.closePromise = (async () => {
      this.sessionAbort.abort(new ServiceError('session-closed', 503));
      this.interactionChannel.close();
      for (const watcher of [...this.watchers]) {
        watcher.close();
      }
      this.watchers.clear();
      for (const driver of [...this.drivers.values()]) {
        await driver.stopForClose().catch(() => undefined);
      }
      await this.backgroundTasks.close(2_000);
      await this.whenIdle().catch(() => undefined);
      await this.commitMutex.run(() => undefined).catch(() => undefined);
      this.memoryOverrides = { toolGroups: {}, tools: {} };
      try {
        this.journal.close();
      } finally {
        this.deps.onClose?.();
      }
    })();
    return this.closePromise;
  }

  // ==================== Internal Coordination Helpers ====================

  private requireOpen(): void {
    if (this.closed) throw new ServiceError('session-closed', 503);
  }

  private isCoveredByDurableSubtreeClose(cid: string): boolean {
    const targets = activeSubtreeCloseTargetIds(this.branchRecords);
    if (targets.size === 0) return false;
    for (const rootId of targets) {
      if (rootId === cid || this.registry.isDescendant(rootId, cid)) {
        return true;
      }
    }
    return false;
  }

  private hasClosingBarrier(): boolean {
    return this.closingConversations.size > 0 || hasActiveSubtreeCloseIntent(this.branchRecords);
  }

  private isClosing(cid: string): boolean {
    return (this.closingConversations.get(cid) ?? 0) > 0 || this.isCoveredByDurableSubtreeClose(cid);
  }

  private closeConversationSubtreeInternal(
    targetId: string,
    options?: CloseSubtreeOptions,
  ): Promise<CloseSubtreeResult> {
    return closeConversationSubtree(
      {
        commitMutex: this.commitMutex,
        registry: this.registry,
        drivers: this.drivers,
        interactionChannel: this.interactionChannel,
        backgroundTasks: this.backgroundTasks,
        closingConversations: this.closingConversations,
        requireOpen: () => this.requireOpen(),
        requireCompatible: () => this.requireCompatible(),
        getSurface: () => this.deps.getSurface(),
        getBranchRecords: () => this.branchRecords,
        commitInternal: (changes, opts) => this.commitInternal(changes, opts),
      },
      targetId,
      options,
    );
  }

  private requireCompatible(): void {
    const status = this.implementationStatus();
    if (status !== null && !status.compatible) {
      throw new ServiceError('implementation-incompatible', 409, status);
    }
  }

  private currentBranchId(): string {
    const timeline = checkedTimeline(this.journal.records);
    if (timeline.current === null) throw new ServiceError('corrupt-session', 503);
    return timeline.current.branchId;
  }

  private resolveBranchForQuery(
    requestedBranchId?: string,
  ): { readonly records: ReadonlyMap<string, unknown>; readonly branchId: string | null } {
    const timeline = checkedTimeline(this.journal.records);
    if (requestedBranchId === undefined) {
      return { records: this.branchRecords, branchId: timeline.current?.branchId ?? null };
    }
    if (typeof requestedBranchId !== 'string') {
      throw new ServiceError('invalid-arguments', 400, { field: 'branchId' });
    }
    if (!timeline.branches.has(requestedBranchId)) {
      throw new ServiceError('branch-not-found', 404, { branchId: requestedBranchId });
    }
    if (timeline.current !== null && requestedBranchId === timeline.current.branchId) {
      return { records: this.branchRecords, branchId: requestedBranchId };
    }
    const range = visible(timeline, requestedBranchId);
    if (range === null) {
      throw new ServiceError('branch-not-found', 404, { branchId: requestedBranchId });
    }
    return { records: this.journal.branchView(range.seqs), branchId: requestedBranchId };
  }

  private computeLiveSessionSummary(): SessionSummary {
    const meta = this.registry.meta;
    const summary = this.journal.computeSummary();
    if (summary === null) {
      const rootProfileId = this.registry.peek(meta.rootConversationId)?.profileKey ?? '';
      const convs = this.registry.all();
      const fg = this.registry.peek(meta.foregroundConversationId);
      return {
        sessionId: this.sessionId,
        status: 'ok',
        isOpen: true,
        schemaVersion: meta.schemaVersion,
        createdAt: meta.createdAt,
        updatedAt: maxIsoTimestamp(meta.createdAt, meta.updatedAt) ?? meta.createdAt,
        rootProfileId,
        foregroundConversationId: meta.foregroundConversationId,
        messageCount: fg?.messageCount ?? 0,
        conversationCount: convs.length,
        ...(meta.metadata === undefined ? {} : { metadata: clone(meta.metadata) }),
      };
    }
    return {
      sessionId: this.sessionId,
      status: 'ok',
      isOpen: true,
      schemaVersion: meta.schemaVersion,
      createdAt: summary.createdAt,
      updatedAt: summary.updatedAt,
      rootProfileId: summary.rootProfileId,
      foregroundConversationId: summary.foregroundConversationId,
      messageCount: summary.conversationMessageCounts[summary.foregroundConversationId] ?? 0,
      conversationCount: Object.keys(summary.conversationMessageCounts).length,
      ...(summary.metadata === undefined ? {} : { metadata: clone(summary.metadata) }),
    };
  }

  private hydrateCurrentBranch(): void {
    const timeline = checkedTimeline(this.journal.records);
    const range = visible(timeline);
    const branchSeqs = range === null || range.seqs === null ? null : new Set(range.seqs);
    if (this.branchRecords === undefined) {
      this.branchRecords = this.journal.branchView(branchSeqs);
    } else {
      this.branchRecords.setBranchSeqs(branchSeqs);
    }
    this.registry.hydrate(this.branchRecords);
    this.interactionChannel.hydrate(this.branchRecords);
    this.lastPublishedConvState.clear();

    const loadedOverrides = loadSessionOverrides(this.branchRecords);
    this.sessionOverrides = {
      toolGroups: { ...loadedOverrides.toolGroups },
      tools: { ...loadedOverrides.tools },
    };
    // Warm tiny active-branch binding control record once during open so `view()` / `updateSurface()` do 0 prefix preads.
    this.branchRecords.get(BINDING_KEY);
  }

  private currentOverridesPair(): SessionOverridesPair {
    return {
      memory: this.memoryOverrides,
      session: this.sessionOverrides,
    };
  }

  private overridesContext(): OverridesContext {
    return {
      commitMutex: this.commitMutex,
      registry: this.registry,
      drivers: this.drivers,
      backgroundTasks: this.backgroundTasks,
      watchers: this.watchers,
      requireOpen: () => this.requireOpen(),
      getSurface: () => this.deps.getSurface(),
      getBranchRecords: () => this.branchRecords,
      firstCommitSeq: id => this.journal.firstCommitSeq(id),
      activeCompactionViewOf: cid => this.activeCompactionViewOf(cid),
      getOverridesPair: () => this.currentOverridesPair(),
      getOverridesRev: () => this.overridesRev,
      setSessionOverrides: next => {
        this.sessionOverrides = next;
      },
      setMemoryOverrides: next => {
        this.memoryOverrides = next;
      },
      incrementOverridesRev: () => {
        this.overridesRev += 1;
      },
      commitInternal: changes => this.commitInternal(changes),
    };
  }

  private bindingFallbackPolicy(): BindingFallbackPolicy {
    return this.deps.bindingFallback ?? DEFAULT_BINDING_FALLBACK;
  }

  private timelineContext(): SessionTimelineContext {
    return {
      sessionId: this.sessionId,
      journal: this.journal,
      commitMutex: this.commitMutex,
      registry: this.registry,
      bindingFallback: this.bindingFallbackPolicy(),
      requireOpen: () => this.requireOpen(),
      hasClosingConversations: () => this.hasClosingBarrier(),
      computeOpenWork: () => this.computeOpenWork(),
      getBranchRecords: () => this.branchRecords,
      getSurface: () => this.deps.getSurface(),
      getAvailableHash: () => this.currentAvailableHash,
      setAvailableHash: hash => {
        this.currentAvailableHash = hash;
      },
      clearColdOpenDrifted: () => {
        this.coldOpenDrifted = false;
      },
      computeAvailableHash: seeds => this.deps.computeAvailableHash(seeds),
      implementationStatus: () => this.implementationStatus(),
      commitInternal: (changes, opts) => this.commitInternal(changes, opts),
      emitBindingEvents: events => {
        emitConversationBindingEvents(this.watchers, events);
      },
      resetAndHydrateBranch: () => {
        this.drivers.clear();
        this.handles.clear();
        this.hydrateCurrentBranch();
      },
    };
  }

  private implementationStatus(phaseOverride?: BindingFallbackPhase): ImplementationView | null {
    const raw = this.journal.records.get(BINDING_KEY);
    if (raw === undefined) return null;
    const binding: BindingRecord = checkedBinding(raw);
    const surface = this.deps.getSurface();
    const phase: BindingFallbackPhase = phaseOverride ?? (this.coldOpenDrifted ? 'open' : 'execution');
    const integrity = checkSessionReferentialIntegrity(this.branchRecords, surface, {
      policy: this.bindingFallbackPolicy(),
      sessionId: this.sessionId,
      phase,
      throwOnInvalidFallback: false,
    });
    return {
      boundHash: binding.boundHash,
      availableHash: this.currentAvailableHash,
      compatible: binding.boundHash === this.currentAvailableHash && integrity.ok,
      ...(integrity.missingProfiles.length === 0 ? {} : { missingProfiles: integrity.missingProfiles }),
      ...(integrity.invalidModels.length === 0 ? {} : { invalidModels: integrity.invalidModels }),
      ...(integrity.invalidEfforts.length === 0 ? {} : { invalidEfforts: integrity.invalidEfforts }),
      ...(integrity.invalidFallbackBindings.length === 0 ? {} : { invalidFallbackBindings: integrity.invalidFallbackBindings }),
      ...(integrity.missingInstructionPresets.length === 0 ? {} : { missingInstructionPresets: integrity.missingInstructionPresets }),
      ...(integrity.missingSettlePresets.length === 0 ? {} : { missingSettlePresets: integrity.missingSettlePresets }),
    };
  }

  private computeOpenWork(): OpenWork {
    return computeSessionOpenWork({
      registry: this.registry,
      drivers: this.drivers,
      branchRecords: this.branchRecords,
      interactionChannel: this.interactionChannel,
      inFlightSidebands: this.inFlightSidebands,
      closed: this.closed,
      hasClosingConversations: this.hasClosingBarrier(),
    });
  }

  private activeCompactionViewOf(cid: string): CompactionViewRecord | null {
    return activeCompactionViewOnBranch(this.journal, this.branchRecords, cid);
  }

  private allCompactionViewsOf(cid: string): CompactionViewRecord[] {
    return allCompactionViewsOnBranch(this.branchRecords, cid);
  }

  private commitInternal(
    changes: readonly Change[],
    options?: {
      readonly safePoint?: boolean;
      readonly emitWatch?: boolean;
      readonly fallbackReasons?: ReadonlyMap<string, BindingFallbackReason>;
    },
  ): number {
    if (this.closed) throw new ServiceError('session-closed', 503);
    let effectiveChanges: readonly Change[] = changes;
    let pendingNextAvailableHash: string | undefined;
    const touchesConversation = changes.some(c => c.id.startsWith(CONVERSATION_PREFIX));
    const hasExplicitBinding = changes.some(c => c.id === BINDING_KEY);
    if (touchesConversation && !hasExplicitBinding && this.implementationStatus()?.compatible === true) {
      const candRecords = new OverlayRecords(this.branchRecords, changes);
      const surface = this.deps.getSurface();
      const seeds = extractActiveBranchImplementationSeeds(candRecords, surface.defaultProfileId, {
        surface,
        policy: this.bindingFallbackPolicy(),
        sessionId: this.sessionId,
        phase: 'execution',
      });
      const nextHash = this.deps.computeAvailableHash(seeds);
      if (nextHash !== this.currentAvailableHash) {
        effectiveChanges = [...changes, { id: BINDING_KEY, value: bindingRecord(nextHash, now()) }];
        pendingNextAvailableHash = nextHash;
      }
    }

    const decorated = decorateTimeline(
      this.journal.records,
      this.branchRecords,
      this.journal.seq + 1,
      effectiveChanges,
      options?.safePoint ? 'quiescent-turn' : undefined,
    );
    const shouldEmitWatch = options?.emitWatch !== false && this.watchers.size > 0;
    let prevAttemptStatuses: Map<string, string | undefined> | undefined;
    let prevConvBindings: Map<string, ActiveBinding | undefined> | undefined;
    if (shouldEmitWatch) {
      const metaView = getBranchMetaView(this.branchRecords);
      for (const ch of decorated.changes) {
        if (ch.id.startsWith(ATTEMPT_PREFIX)) {
          prevAttemptStatuses ??= new Map<string, string | undefined>();
          if (metaView?.attemptByKey !== undefined) {
            prevAttemptStatuses.set(ch.id, metaView.attemptByKey(ch.id)?.meta.status);
          } else {
            const prev = this.branchRecords.get(ch.id);
            prevAttemptStatuses.set(
              ch.id,
              isJsonObject(prev) && typeof prev.status === 'string' ? prev.status : undefined,
            );
          }
          continue;
        }
        if (ch.id.startsWith(CONVERSATION_PREFIX)) {
          const cid = ch.id.slice(CONVERSATION_PREFIX.length);
          prevConvBindings ??= new Map<string, ActiveBinding | undefined>();
          const prevRaw = this.branchRecords.get(ch.id);
          prevConvBindings.set(
            cid,
            prevRaw === undefined ? undefined : parseConversationRecord(cid, prevRaw).activeBinding,
          );
        }
      }
    }
    let seq = this.journal.seq;
    let appendedBatch: readonly Change[] = decorated.changes;
    this.observations.append(decorated.changes, batch => {
      appendedBatch = batch;
      seq = this.journal.append(batch);
    });
    if (pendingNextAvailableHash !== undefined) {
      this.currentAvailableHash = pendingNextAvailableHash;
    }
    this.branchRecords.addCommitSeq(seq);
    this.observations.settle(appendedBatch, this.branchRecords);
    if (shouldEmitWatch) {
      publishSessionWatchEvents(
        {
          watchers: this.watchers,
          drivers: this.drivers,
          lastPublishedConvState: this.lastPublishedConvState,
          getBranchRecords: () => this.branchRecords,
          activity: cid => this.activity(cid),
        },
        seq,
        appendedBatch,
        prevAttemptStatuses,
        prevConvBindings,
        options?.fallbackReasons,
      );
    }
    return seq;
  }

  private ensureDriver(conversationId: string): ConversationTurnDriver {
    let driver = this.drivers.get(conversationId);
    if (driver !== undefined) return driver;
    const conv = this.registry.peek(conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
    const surface = this.deps.getSurface();
    if (!surface.profiles.has(conv.profileKey)) {
      throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
    }

    driver = new ConversationTurnDriver({
      sessionId: this.sessionId,
      conversationId,
      protocol: this.deps.protocol,
      artifactsDir: this.artifactsDir,
      sessionSignal: this.sessionAbort.signal,
      waitGraph: this.registry.waitGraph,
      interactions: this.interactionChannel,
      backgroundTasks: this.backgroundTasks,
      records: this.branchRecords,
      firstCommitSeq: id => this.journal.firstCommitSeq(id),
      getSurface: () => this.deps.getSurface(),
      bindingFallback: this.bindingFallbackPolicy(),
      getOverrides: () => this.currentOverridesPair(),
      isCompatible: () => this.implementationStatus()?.compatible ?? true,
      acquireToolLease: def => this.deps.retirementTracker.acquire(def),
      hasAnyDescendants: () => this.registry.hasAnyDescendants(conversationId),
      isClosing: cid => this.isClosing(cid ?? conversationId),
      getConversation: cid => this.registry.get(cid ?? conversationId),
      currentSeq: () => this.journal.seq,
      getSessionMeta: () => this.registry.meta,
      getActiveCompactionView: cid => this.activeCompactionViewOf(cid),
      getAllCompactionViews: cid => this.allCompactionViewsOf(cid),
      getConfirmedSessionTokensLowerBound: () => confirmedSessionTokensLowerBound(this.branchRecords),
      resolveSecret: async provider => await this.deps.resolveCredential(provider.auth.credentialRef),
      commitChanges: (changes, opts) => this.commitInternal(changes, opts),
      runWithCommitLock: fn => this.commitMutex.run(fn),
      adoptConversation: rec => this.registry.adoptConversation(rec),
      adoptMeta: meta => this.registry.adoptMeta(meta),
      hasPendingAskUser: cid =>
        this.interactionChannel.listPending({ conversationId: cid }).some(item => item.kind === 'ask_user'),
      isDescendant: (anc, tgt) => this.registry.isDescendant(anc, tgt),
      spawnChild: (parentId, turnId, callRef, args, signal) =>
        spawnChildConversation(
          {
            sessionId: this.sessionId,
            sessionSignal: this.sessionAbort.signal,
            commitMutex: this.commitMutex,
            registry: this.registry,
            pendingSpawnIds: this.pendingSpawnIds,
            pendingSpawnProfiles: this.pendingSpawnProfiles,
            pendingSpawnModels: this.pendingSpawnModels,
            pendingSpawnCountsByParent: this.pendingSpawnCountsByParent,
            resolveSpawn: this.deps.resolveSpawn,
            requireOpen: () => this.requireOpen(),
            isClosing: cid => this.isClosing(cid),
            getSurface: () => this.deps.getSurface(),
            currentBranchId: () => this.currentBranchId(),
            currentSeq: () => this.journal.seq,
            commitInternal: changes => this.commitInternal(changes),
            ensureDriver: cid => this.ensureDriver(cid),
          },
          parentId,
          turnId,
          callRef,
          args,
          signal,
        ),
      delegateTask: (callerId, turnId, callRef, args) =>
        delegateTaskToConversation(
          {
            commitMutex: this.commitMutex,
            registry: this.registry,
            drivers: this.drivers,
            interactionChannel: this.interactionChannel,
            requireOpen: () => this.requireOpen(),
            isClosing: cid => this.isClosing(cid),
            getBranchRecords: () => this.branchRecords,
            commitInternal: changes => this.commitInternal(changes),
            ensureDriver: cid => this.ensureDriver(cid),
          },
          callerId,
          turnId,
          callRef,
          args,
        ),
      runPeerSideband: (targetId, spec) => this.runSidebandOn(targetId, spec),
      wakePeer: (targetId, mode) => wakePeerConversation(this.registry, cid => this.ensureDriver(cid), targetId, mode),
      cancelSubtree: (targetId, requiredAncestor) =>
        cancelConversationSubtree(
          this.commitMutex,
          this.registry,
          cid => this.ensureDriver(cid),
          cid => this.isClosing(cid),
          targetId,
          requiredAncestor,
        ),
      closeSubtree: (targetId, requiredAncestor) =>
        this.closeConversationSubtreeInternal(targetId, { requiredAncestor }),
      configureDescendant: async (targetId, requiredAncestor, patch): Promise<ConfigureToolResult> => {
        const outcome = await executeSessionConfigure(
          {
            sessionId: this.sessionId,
            bindingFallback: this.bindingFallbackPolicy(),
            commitMutex: this.commitMutex,
            registry: this.registry,
            drivers: this.drivers,
            requireOpen: () => this.requireOpen(),
            requireCompatible: () => this.requireCompatible(),
            isClosing: cid => this.isClosing(cid),
            getBranchRecords: () => this.branchRecords,
            getSurface: () => this.deps.getSurface(),
            ensureDriver: cid => this.ensureDriver(cid),
            commitInternal: (changes, opts) => this.commitInternal(changes, opts),
          },
          targetId,
          {
            ...(patch.model === undefined ? {} : { model: patch.model }),
            ...(patch.hasEffort ? { effort: patch.effort } : {}),
          },
          { requiredAncestor },
        );
        const effBinding = outcome.applied === 'immediate'
          ? outcome.record.activeBinding
          : outcome.projectedBinding;
        const effectiveEffort = resolveEffectiveEffort(effBinding);
        return {
          conversationId: outcome.record.conversationId,
          lifecycle: outcome.record.lifecycle,
          applied: outcome.applied,
          model: effBinding.model,
          ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
        };
      },
      resolveObserveTargets: (callerId, requested) =>
        requested !== undefined && requested.length > 0 ? [...requested] : this.registry.childIds(callerId),
      snapshotObserveItem: (callerId, cid) =>
        buildObserveItem(
          {
            registry: this.registry,
            branchRecords: this.branchRecords,
            surface: this.deps.getSurface(),
            isClosing: id => this.isClosing(id),
          },
          callerId,
          cid,
        ),
      createSidebandPort: cid => this.createSidebandPort(cid),
      onObservation: (reqRef, num, obs, turnId) => {
        this.observations.register(reqRef, num, obs);
        obs.bindPreview(reqRef, num, () => {
          emitDeltaWatchEvent(this.watchers, conversationId, turnId, obs.lastDelta);
        });
      },
      onAttemptRetry: ev => {
        if (!this.closed) emitAttemptRetryWatchEvent(this.watchers, ev);
      },
      onToolProgress: (turnId, callRef, name, summary) => {
        emitToolProgressWatchEvent(this.watchers, conversationId, turnId, callRef, name, summary);
      },
      onCompactionEvent: ev => {
        emitCompactionWatchEvent(this.watchers, ev);
      },
      onStateChanged: () => this.registry.waitGraph.notify(conversationId),
    });

    this.drivers.set(conversationId, driver);
    return driver;
  }

  private ensureHandle(conversationId: string): ConversationHandle {
    let handle = this.handles.get(conversationId);
    if (handle !== undefined) return handle;
    handle = createConversationHandle(
      {
        registry: this.registry,
        requireOpen: () => this.requireOpen(),
        isClosing: cid => (this.closingConversations.get(cid) ?? 0) > 0,
        getBranchRecords: () => this.branchRecords,
        ensureDriver: cid => this.ensureDriver(cid),
        executeDirective: (cid, control, behaviors, opts) => this.executeDirective(cid, control, behaviors, opts),
        configureConversation: (cid, patch) => this.configureConversation(cid, patch),
        executePostEvent: (cid, opts) => this.executePostEvent(cid, opts),
        runSidebandOn: (cid, spec) => this.runSidebandOn(cid, spec),
        createSidebandPort: cid => this.createSidebandPort(cid),
        messages: opts => this.messages(opts),
        messagesPage: (cid, opts) => {
          this.requireOpen();
          if (opts !== undefined && !isJsonObject(opts)) throw new ServiceError('invalid-arguments', 400);
          return this.messagesPage({ ...(opts ?? {}), conversationId: cid });
        },
        messageSummaries: (cid, opts) => {
          this.requireOpen();
          if (opts !== undefined && !isJsonObject(opts)) throw new ServiceError('invalid-arguments', 400);
          return this.messageSummaries({ ...(opts ?? {}), conversationId: cid });
        },
        toolFactsByRefs: (cid, callRefs, opts) => {
          this.requireOpen();
          if (opts !== undefined) {
            if (!isJsonObject(opts)) throw new ServiceError('invalid-arguments', 400);
            for (const key of Object.keys(opts)) {
              if (key !== 'includeValues' && key !== 'includeArguments' && key !== 'branchId') {
                throw new ServiceError('invalid-arguments', 400, { field: key });
              }
            }
          }
          const { records } = this.resolveBranchForQuery(opts?.branchId);
          return projectToolFactsByRefs({
            records,
            artifactsDir: this.artifactsDir,
            commitSeq: this.journal.seq,
            callRefs,
            includeValues: opts?.includeValues,
            includeArguments: opts?.includeArguments,
            conversationId: cid,
          });
        },
        turns: cid => this.turns(cid),
        activity: cid => this.activity(cid),
        taskBoard: cid => this.taskBoard(cid),
        context: cid => this.context(cid),
        listTools: (cid, filter) => this.listTools(cid, filter),
        activeCompactionViewOf: cid => this.activeCompactionViewOf(cid),
        resume: cid => this.resume(cid),
        closeConversation: cid => this.closeConversation(cid),
      },
      conversationId,
    );
    this.handles.set(conversationId, handle);
    return handle;
  }

  private executeDirective(
    conversationId: string,
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: DirectiveOptions,
  ): Promise<DirectiveResult> {
    return executeSessionDirective(
      {
        sessionId: this.sessionId,
        bindingFallback: this.bindingFallbackPolicy(),
        artifactsDir: this.artifactsDir,
        commitMutex: this.commitMutex,
        registry: this.registry,
        drivers: this.drivers,
        inFlightDirectives: this.inFlightDirectives,
        requireOpen: () => this.requireOpen(),
        requireCompatible: () => this.requireCompatible(),
        isCompatible: () => this.implementationStatus()?.compatible ?? true,
        isClosing: cid => this.isClosing(cid),
        closeConversationSubtree: (cid, opts) => this.closeConversationSubtreeInternal(cid, opts),
        getBranchRecords: () => this.branchRecords,
        getSurface: () => this.deps.getSurface(),
        ensureDriver: cid => this.ensureDriver(cid),
      },
      conversationId,
      control,
      behaviors,
      options,
    );
  }

  private executePostEvent(conversationId: string, options: PostEventOptions): Promise<PostEventResult> {
    return executeSessionPostEvent(
      {
        commitMutex: this.commitMutex,
        registry: this.registry,
        interactionChannel: this.interactionChannel,
        inFlightPostEvents: this.inFlightPostEvents,
        requireOpen: () => this.requireOpen(),
        requireCompatible: () => this.requireCompatible(),
        isClosing: cid => this.isClosing(cid),
        getBranchRecords: () => this.branchRecords,
        currentSeq: () => this.journal.seq,
        ensureDriver: cid => this.ensureDriver(cid),
        commitInternal: changes => this.commitInternal(changes),
      },
      conversationId,
      options,
    );
  }

  private createSidebandPort(conversationId: string): SidebandPort {
    return createSidebandPort(
      {
        sessionId: this.sessionId,
        bindingFallback: this.bindingFallbackPolicy(),
        protocol: this.deps.protocol,
        sessionSignal: this.sessionAbort.signal,
        artifactsDir: this.artifactsDir,
        commitMutex: this.commitMutex,
        registry: this.registry,
        drivers: this.drivers,
        inFlightSidebands: this.inFlightSidebands,
        isClosing: cid => this.isClosing(cid),
        getSurface: () => this.deps.getSurface(),
        resolveCredential: ref => this.deps.resolveCredential(ref),
        ensureDriver: cid => this.ensureDriver(cid),
        currentBranchId: () => this.currentBranchId(),
        activeCompactionViewOf: cid => this.activeCompactionViewOf(cid),
        commitInternal: changes => this.commitInternal(changes),
        onAttemptRetry: ev => {
          if (!this.closed) emitAttemptRetryWatchEvent(this.watchers, ev);
        },
      },
      conversationId,
    );
  }

  private async runSidebandOn<TOutput = string>(
    conversationId: string,
    spec: SidebandSpec<TOutput>,
  ): Promise<SidebandOutcome<TOutput>> {
    this.requireOpen();
    const port = this.createSidebandPort(conversationId);
    return await runConversationSideband(port, spec);
  }
}
