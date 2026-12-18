/** Unified Session coordinator integrating Layers 1–5 (delegates subsystems to cohesive siblings). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import type { ResolveSpawn, RetentionPolicy, SpawnResolution, SpawnResolveContext } from '../definitions/profile.js';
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
import {
  WatchHub,
  type ConversationWatchOptions,
  type ResolvedWatchServerOptions,
  type WatchOptions,
  type WatchStream,
} from '../observation/watch.js';
import { BINDING_KEY, bindingRecord, checkedBinding, type BindingRecord } from '../records/binding.js';
import {
  activeSubtreeCloseTargetIds,
  assertStrictMetadataPatch,
  CLOSE_CHUNK_BUDGET_BYTES,
  CONVERSATION_PREFIX,
  conversationChange,
  estimateChangesBytes,
  hasActiveSubtreeCloseIntent,
  hasActiveSubtreeReparentIntent,
  loadConversationMessages,
  loadSessionOverrides,
  MAX_CONVERSATION_METADATA_BYTES,
  packChangeGroupsIntoChunks,
  SESSION_SCHEMA_VERSION,
  sessionMetaChange,
  subtreeReparentChange,
  subtreeReparentTombstoneChange,
  type ActiveBinding,
  type CompactionViewRecord,
  type ConversationRecord,
  type ConversationToolPool,
  type ReActPhase,
  type SessionMetaRecord,
  type SessionOverridesPatch,
  type SessionOverridesView,
  type SubtreeReparentIntentRecord,
} from '../records/conversation.js';
import { maxIsoTimestamp } from '../records/metaIndex.js';
import { loadTaskBoard, type TaskBoardItemInput, type TaskBoardRecord } from '../records/taskBoard.js';
import {
  checkedTimeline,
  hasOpenWork,
  visible,
  type OpenWork,
  type TimelinePoint,
} from '../records/timeline.js';
import type { ConfigureToolResult } from '../runtime/collaboration/configure.js';
import { collectActiveDelegationMirrorEdges } from '../runtime/collaboration/delegationLifecycle.js';
import type { PostToInboxOptions, PostToInboxResult } from '../runtime/collaboration/inbox.js';
import type { TerminateSubtreeResult } from '../runtime/collaboration/terminate.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import {
  recoverSessionState,
  type RecoveryReport,
} from '../runtime/execution/recovery.js';
import { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import {
  InteractionChannelImpl,
  type InteractionChannel,
  type InteractionHook,
} from '../runtime/interaction.js';
import {
  DEFAULT_MODEL_ERROR_POLICY,
  type ModelErrorPolicy,
} from '../runtime/modelErrorPolicy.js';
import { BackgroundTasks } from '../runtime/scheduler/background.js';
import {
  runConversationProbe,
  runConversationSideband,
  type ProbeOptions,
  type ProbeResult,
  type SidebandOutcome,
  type SidebandPort,
  type SidebandSpec,
} from '../runtime/sideband.js';
import { artifactsDirOf } from '../runtime/tools/evidence.js';
import { Journal, MAX_RECORD_BYTES, type Change } from '../storage/journal.js';
import type { LazyBranchView } from '../storage/secondaryIndex.js';
import {
  DEFAULT_BINDING_FALLBACK,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
} from '../surface/bindingFallback.js';
import { CommitMutex, type ToolRetirementTracker } from '../surface/concurrency.js';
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
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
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
  executeSessionCommit,
  executeSessionResume,
  executeSessionResumeAll,
  type SessionCommitOptions,
} from './commitCoordinator.js';
import { executeSessionConfigure, formatConfigureConversationResult } from './configure.js';
import {
  buildObserveItem,
  createConversationHandle,
  type ConversationHandle,
  type ResumeResult,
} from './conversationHandle.js';
import { executeSessionDirective } from './directive.js';
import type {
  ConfigureConversationPatch,
  ConfigureConversationResult,
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
} from './directiveValidation.js';
import {
  emitAttemptRetryWatchEvent,
  emitCompactionWatchEvent,
  emitConversationBindingEvents,
  emitDeltaWatchEvent,
  emitToolProgressWatchEvent,
  executeSessionPostToInbox,
  type SessionPostToInboxOptions,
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
import { createSidebandPort } from './sidebandPort.js';
import {
  delegateTaskToConversation,
  spawnChildConversation,
  wakePeerConversation,
} from './spawnDelegate.js';
import {
  cancelConversationSubtree,
  terminateConversationSubtree,
  type TerminateSubtreeOptions,
} from './subtreeStop.js';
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
  ResumeResult,
  RewindOptions,
  RewindResult,
  SafePointsPage,
  SessionPostToInboxOptions,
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
  configure(conversationId: string, patch: ConfigureConversationPatch): Promise<ConfigureConversationResult>;
  setForeground(conversationId: string): Promise<void>;
  reparent(conversationId: string, newParentId: string): Promise<void>;
  terminate(conversationId: string): Promise<ConversationRecord>;
};

export type SessionRuntimeDeps = {
  readonly sessionId: string;
  readonly dataDir: string;
  readonly journal: Journal;
  readonly getSurface: () => HostSurfaceSnapshot;
  readonly bindingFallback?: BindingFallbackPolicy;
  readonly modelErrorPolicy?: ModelErrorPolicy;
  readonly serverToken: object;
  readonly retirementTracker: ToolRetirementTracker;
  readonly protocol: ProviderProtocol;
  readonly resolveCredential: ResolveCredential;
  readonly availableHash: string;
  readonly computeAvailableHash: (seeds: ActiveBranchImplementationSeeds) => string;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawn?: ResolveSpawn;
  readonly topologyPolicy?: TopologyPolicy;
  readonly watchDefaults?: ResolvedWatchServerOptions;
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

const ALLOWED_SESSION_DIRECTIVE_OPTION_KEYS = [
  'conversationId',
  'requestId',
  'branchId',
  'reclaimQueuedInputs',
  'cancelRunningTools',
  'cascadeChildren',
  'discardUncommittedDraft',
] as const;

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
  private readonly watchHub: WatchHub;
  private readonly lastPublishedConvState = new Map<string, string>();
  private readonly inFlightSidebands = new Map<string, string>();
  private readonly closingConversations = new Map<string, number>();
  private readonly idleWaiters = new Set<() => void>();
  private readonly pendingSpawnIds = new Set<string>();
  private readonly pendingSpawnProfiles = new Map<string, string>();
  private readonly pendingSpawnModels = new Map<string, { readonly profileKey: string; readonly model: string; readonly effort?: ReasoningEffort | null }>();
  private readonly pendingSpawnCountsByParent = new Map<string, number>();
  private readonly inFlightDirectives = new Map<string, { fingerprint: string; promise: Promise<DirectiveResult> }>();
  private readonly inFlightPostToInbox = new Map<string, { fingerprint: string; promise: Promise<PostToInboxResult> }>();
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
    this.watchHub = new WatchHub(deps.watchDefaults);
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
      isConversationClosedOrClosing: cid => {
        const conv = this.registry.peek(cid);
        return conv?.lifecycle === 'closed' || this.isClosing(cid);
      },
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
      ...(options.maxSessionTokens === undefined ? {} : { maxSessionTokens: options.maxSessionTokens }),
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
      terminate: cid => this.terminateConversation(cid),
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

  /** Atomically merge-patch top-level `session:meta.metadata` (never mutates any `conversation:<cid>.metadata`). */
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
      const targetParentId = options.parentId ?? this.registry.meta.rootConversationId;
      if (hasActiveSubtreeReparentIntent(this.branchRecords)) {
        throw new ServiceError('invalid-reparent', 409, {
          conversationId: targetParentId,
          reason: 'reparent-recovery-pending',
        });
      }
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
  ): Promise<ConfigureConversationResult> {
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
    return formatConfigureConversationResult(outcome.record, outcome.applied, outcome.projectedBinding);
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
      if (hasActiveSubtreeReparentIntent(this.branchRecords)) {
        throw new ServiceError('invalid-reparent', 409, {
          conversationId,
          reason: 'reparent-recovery-pending',
        });
      }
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

      const targetUpdated = prepared.updatedRecords[0]!;
      const descendantRecords = prepared.updatedRecords.slice(1);
      if (descendantRecords.length === 0) {
        // Leaf conversation (only 1 record changes): commit in ONE atomic batch directly,
        // never entering the chunked `subtree-reparent:*` barrier.
        this.commitInternal(prepared.changes);
        this.registry.adoptConversation(targetUpdated);
      } else if (estimateChangesBytes(prepared.changes) <= CLOSE_CHUNK_BUDGET_BYTES) {
        this.commitInternal(prepared.changes);
        for (const updated of prepared.updatedRecords) {
          this.registry.adoptConversation(updated);
        }
      } else {
        // Chunked resumable `subtree-reparent:<targetId>` barrier inside ONE `commitMutex` critical section:
        // If `[intent, targetUpdated]` fits within the single-row safe limit, commit them atomically in Batch 1;
        // otherwise split into Batch 0 `[intent]` followed by Batch 1 `[targetUpdated]`.
        // Subsequent batches commit BFS descendant chunks <= 512 KiB (large >512 KiB records occupy their own chunk),
        // and the final batch tombstones `subtree-reparent:<targetId>` (`null`).
        const stamp = now();
        const intentStart: SubtreeReparentIntentRecord = {
          targetId: conversationId,
          newParentId,
          newDepth: targetUpdated.depth,
          newRemainingDepth: targetUpdated.remainingDepth,
          maxDepthCeiling: targetUpdated.maxDepthCeiling,
          status: 'reparenting',
          updatedAt: stamp,
        };
        const intentChange = subtreeReparentChange(intentStart);
        const targetChange = conversationChange(targetUpdated);
        const rowSafeLimitBytes = MAX_RECORD_BYTES - 16 * 1024;
        const initialBatches: Change[][] =
          estimateChangesBytes([intentChange, targetChange]) <= rowSafeLimitBytes
            ? [[intentChange, targetChange]]
            : [[intentChange], [targetChange]];
        const descendantChunks = packChangeGroupsIntoChunks(
          descendantRecords.map(rec => [conversationChange(rec)]),
        );
        const tombstone = subtreeReparentTombstoneChange(conversationId);
        const batches: Change[][] = [...initialBatches, ...descendantChunks];
        const last = batches[batches.length - 1]!;
        if (descendantChunks.length > 0 && estimateChangesBytes([...last, tombstone]) <= CLOSE_CHUNK_BUDGET_BYTES) {
          batches[batches.length - 1] = [...last, tombstone];
        } else {
          batches.push([tombstone]);
        }

        for (const batch of batches) {
          this.commitInternal(batch);
          for (const ch of batch) {
            if (ch.id.startsWith(CONVERSATION_PREFIX) && isJsonObject(ch.value)) {
              this.registry.adoptConversation(ch.value as unknown as ConversationRecord);
            }
          }
        }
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

  async directive(
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: SessionDirectiveOptions,
  ): Promise<DirectiveResult> {
    this.requireOpen();
    let cid = this.registry.foregroundConversationId;
    let forwarded: DirectiveOptions | undefined;
    if (options !== undefined) {
      if (!isJsonObject(options)) {
        throw new ServiceError('invalid-input', 400);
      }
      onlyKeys(options, ALLOWED_SESSION_DIRECTIVE_OPTION_KEYS, 'invalid-input');
      const { conversationId, ...rest } = options;
      if (conversationId !== undefined) {
        if (typeof conversationId !== 'string' || conversationId.length === 0) {
          throw new ServiceError('invalid-input', 400, { field: 'conversationId' });
        }
        cid = conversationId;
      }
      forwarded = Object.keys(rest).length === 0 ? undefined : (rest as DirectiveOptions);
    }
    return await this.executeDirective(cid, control, behaviors, forwarded);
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

  async postToInbox(options: SessionPostToInboxOptions): Promise<PostToInboxResult> {
    this.requireOpen();
    const cid = isJsonObject(options) && options.conversationId !== undefined
      ? String(options.conversationId)
      : this.registry.foregroundConversationId;
    return await this.executePostToInbox(cid, options);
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

  /** Complete topology enumeration of all active and frozen branches sorted by `(createdSeq ASC, branchId ASCII ASC)`. */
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
    const conv = this.registry.peek(cid);
    const profile = conv === undefined ? undefined : this.deps.getSurface().profiles.get(conv.profileKey);
    return projectContextView({
      conversationId: cid,
      commitSeq: this.journal.seq,
      budget: driver.currentContextBudget(),
      rawMessages: loadConversationMessages(this.branchRecords, cid),
      activeCompactionView: this.activeCompactionViewOf(cid),
      ...(profile?.context?.recall?.spineMaxBytes === undefined
        ? {}
        : { spineMaxBytes: profile.context.recall.spineMaxBytes }),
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

  watch(options?: WatchOptions): WatchStream {
    this.requireOpen();
    return this.watchHub.subscribe({
      options,
      allowConversationId: true,
      assertConversationExists: cid => {
        if (this.registry.peek(cid) === undefined) {
          throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
        }
      },
      buildSnapshot: cid => this.activity(cid),
    });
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

  /** Resume a single conversation (defaults strictly to `foregroundConversationId` when omitted). */
  async resume(conversationId?: string): Promise<ResumeResult> {
    return await executeSessionResume(this.resumeCoordinatorContext(), conversationId);
  }

  /** Atomically preflight and resume/drain ALL eligible active-branch conversations in ASCII `conversationId` order. */
  async resumeAll(): Promise<readonly ResumeResult[]> {
    return await executeSessionResumeAll(this.resumeCoordinatorContext());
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

  /** Zero-polling wait until every active turn, follow-up drain, compaction, sideband/probe, and closing barrier settles. */
  async whenIdle(): Promise<void> {
    while (this.isSessionBusy()) {
      await this.waitForIdleChange();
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
      this.watchHub.close();
      for (const driver of [...this.drivers.values()]) {
        await driver.stopForClose().catch(() => undefined);
      }
      await this.backgroundTasks.close(2_000);
      await this.whenIdle().catch(() => undefined);
      this.notifyIdleWaiters();
      await this.commitMutex.run(() => undefined).catch(() => undefined);
      this.memoryOverrides = { toolGroups: {}, tools: {} };
      try {
        this.journal.close();
      } finally {
        this.notifyIdleWaiters();
        this.deps.onClose?.();
      }
    })();
    return this.closePromise;
  }

  // ==================== Internal Coordination Helpers ====================

  private requireOpen(): void {
    if (this.closed) throw new ServiceError('session-closed', 503);
  }

  private notifyIdleWaiters(): void {
    for (const resolve of [...this.idleWaiters]) {
      this.idleWaiters.delete(resolve);
      resolve();
    }
  }

  private waitForIdleChange(): Promise<void> {
    return new Promise(resolve => {
      this.idleWaiters.add(resolve);
    });
  }

  private hasInFlightSidebandFor(cid: string): boolean {
    for (const targetCid of this.inFlightSidebands.values()) {
      if (targetCid === cid) return true;
    }
    return false;
  }

  private isConversationBusy(cid: string): boolean {
    const drv = this.drivers.get(cid);
    if (drv !== undefined && (drv.isRunning || drv.isDraining || drv.compaction.isInFlight())) {
      return true;
    }
    if ((this.closingConversations.get(cid) ?? 0) > 0) return true;
    if (this.hasInFlightSidebandFor(cid)) return true;
    return false;
  }

  private isSessionBusy(): boolean {
    for (const drv of this.drivers.values()) {
      if (drv.isRunning || drv.isDraining || drv.compaction.isInFlight()) return true;
    }
    if (this.inFlightSidebands.size > 0 || this.closingConversations.size > 0) return true;
    return false;
  }

  private async waitConversationIdle(conversationId: string): Promise<void> {
    while (this.isConversationBusy(conversationId)) {
      await this.waitForIdleChange();
    }
  }

  private async terminateConversation(conversationId: string): Promise<ConversationRecord> {
    await this.terminateConversationSubtreeInternal(conversationId);
    const closed = this.registry.get(conversationId);
    if (closed === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    return closed;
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

  private terminateConversationSubtreeInternal(
    targetId: string,
    options?: TerminateSubtreeOptions,
  ): Promise<TerminateSubtreeResult> {
    return terminateConversationSubtree(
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
        onIdleChange: () => this.notifyIdleWaiters(),
      },
      targetId,
      options,
    );
  }

  private resumeCoordinatorContext() {
    return {
      sessionId: this.sessionId,
      commitMutex: this.commitMutex,
      registry: this.registry,
      drivers: this.drivers,
      interactionChannel: this.interactionChannel,
      bindingFallback: this.bindingFallbackPolicy(),
      requireOpen: () => this.requireOpen(),
      requireCompatible: () => this.requireCompatible(),
      isClosing: (cid: string) => this.isClosing(cid),
      getBranchRecords: () => this.branchRecords,
      getSurface: () => this.deps.getSurface(),
      ensureDriver: (cid: string) => this.ensureDriver(cid),
    };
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
      watchHub: this.watchHub,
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

  private modelErrorPolicy(): ModelErrorPolicy {
    return this.deps.modelErrorPolicy ?? DEFAULT_MODEL_ERROR_POLICY;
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
        emitConversationBindingEvents(this.watchHub, events);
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

  private commitInternal(changes: readonly Change[], options?: SessionCommitOptions): number {
    return executeSessionCommit(
      {
        sessionId: this.sessionId,
        journal: this.journal,
        branchRecords: this.branchRecords,
        observations: this.observations,
        watchHub: this.watchHub,
        drivers: this.drivers,
        lastPublishedConvState: this.lastPublishedConvState,
        bindingFallback: this.bindingFallbackPolicy(),
        isClosed: () => this.closed,
        isCompatible: () => this.implementationStatus()?.compatible === true,
        getSurface: () => this.deps.getSurface(),
        getAvailableHash: () => this.currentAvailableHash,
        setAvailableHash: hash => {
          this.currentAvailableHash = hash;
        },
        computeAvailableHash: seeds => this.deps.computeAvailableHash(seeds),
        activity: cid => this.activity(cid),
      },
      changes,
      options,
    );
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
      modelErrorPolicy: this.modelErrorPolicy(),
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
            getBranchRecords: () => this.branchRecords,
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
      terminateSubtree: (targetId, requiredAncestor) =>
        this.terminateConversationSubtreeInternal(targetId, { requiredAncestor }),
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
          emitDeltaWatchEvent(this.watchHub, conversationId, turnId, obs.lastDelta);
        });
      },
      onAttemptRetry: ev => {
        if (!this.closed) emitAttemptRetryWatchEvent(this.watchHub, ev);
      },
      onToolProgress: (turnId, callRef, name, summary) => {
        emitToolProgressWatchEvent(this.watchHub, conversationId, turnId, callRef, name, summary);
      },
      onCompactionEvent: ev => {
        emitCompactionWatchEvent(this.watchHub, ev);
      },
      onStateChanged: () => this.registry.waitGraph.notify(conversationId),
      onIdleChange: () => this.notifyIdleWaiters(),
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
        getBranchRecords: () => this.branchRecords,
        ensureDriver: cid => this.ensureDriver(cid),
        executeDirective: (cid, control, behaviors, opts) => this.executeDirective(cid, control, behaviors, opts),
        configureConversation: (cid, patch) => this.configureConversation(cid, patch),
        executePostToInbox: (cid, opts) => this.executePostToInbox(cid, opts),
        runSidebandOn: (cid, spec) => this.runSidebandOn(cid, spec),
        runProbeOn: (cid, options) => this.runProbeOn(cid, options),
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
        watch: (cid, opts) => this.watchConversation(cid, opts),
        taskBoard: cid => this.taskBoard(cid),
        context: cid => this.context(cid),
        listTools: (cid, filter) => this.listTools(cid, filter),
        activeCompactionViewOf: cid => this.activeCompactionViewOf(cid),
        waitConversationIdle: cid => this.waitConversationIdle(cid),
        resume: cid => this.resume(cid),
        terminateConversation: cid => this.terminateConversation(cid),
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

  private executePostToInbox(conversationId: string, options: PostToInboxOptions): Promise<PostToInboxResult> {
    return executeSessionPostToInbox(
      {
        commitMutex: this.commitMutex,
        registry: this.registry,
        interactionChannel: this.interactionChannel,
        inFlightPostToInbox: this.inFlightPostToInbox,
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
        modelErrorPolicy: this.modelErrorPolicy(),
        protocol: this.deps.protocol,
        sessionSignal: this.sessionAbort.signal,
        artifactsDir: this.artifactsDir,
        commitMutex: this.commitMutex,
        registry: this.registry,
        drivers: this.drivers,
        inFlightSidebands: this.inFlightSidebands,
        isClosing: cid => this.isClosing(cid),
        isSessionClosed: () => this.closed,
        getSurface: () => this.deps.getSurface(),
        resolveCredential: ref => this.deps.resolveCredential(ref),
        ensureDriver: cid => this.ensureDriver(cid),
        currentBranchId: () => this.currentBranchId(),
        getBranchRecords: () => this.branchRecords,
        activeCompactionViewOf: cid => this.activeCompactionViewOf(cid),
        commitInternal: changes => this.commitInternal(changes),
        onAttemptRetry: ev => {
          if (!this.closed) emitAttemptRetryWatchEvent(this.watchHub, ev);
        },
        onIdleChange: () => this.notifyIdleWaiters(),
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

  private watchConversation(conversationId: string, options?: ConversationWatchOptions): WatchStream {
    this.requireOpen();
    return this.watchHub.subscribe({
      options,
      allowConversationId: false,
      boundConversationId: conversationId,
      assertConversationExists: cid => {
        if (this.registry.peek(cid) === undefined) {
          throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
        }
      },
      buildSnapshot: cid => this.activity(cid),
    });
  }

  private async runProbeOn<TOutput = string>(
    conversationId: string,
    options: ProbeOptions,
  ): Promise<ProbeResult<TOutput>> {
    this.requireOpen();
    const port = this.createSidebandPort(conversationId);
    return await runConversationProbe(port, options);
  }
}
