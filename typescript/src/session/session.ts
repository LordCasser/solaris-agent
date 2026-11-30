/** Unified Session & ConversationHandle runtime integrating Layers 1–5 (zero business IAM). */
import { isDeepStrictEqual } from 'node:util';
import type { RetentionPolicy } from '../definitions/profile.js';
import {
  DEFAULT_TOOL_GROUP,
  RESERVED_TOOL_NAMES,
  TOOL_GROUP,
  TOOL_NAME,
} from '../definitions/tool.js';
import { isReasoningEffort } from '../definitions/configOptions.js';
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart, ProviderProtocol, StoredMessagePart } from '../llm/types.js';
import { BINDING_KEY, bindingRecord, checkedBinding, type BindingRecord } from '../records/binding.js';
import {
  compactionViewPrefixFor,
  CONV_PREFIX,
  CONVERSATION_PREFIX,
  conversationChange,
  inboxChange,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  loadSessionOverrides,
  messageChange,
  parseConversationRecord,
  parseTurnKey,
  pendingDirectiveKey,
  SESSION_META_KEY,
  SESSION_OVERRIDES_KEY,
  SESSION_SCHEMA_VERSION,
  sessionMetaChange,
  sessionOverridesChange,
  SIDEBAND_PREFIX,
  sidebandChange,
  turnChange,
  type CompactionViewRecord,
  type ConversationRecord,
  type ConversationToolPool,
  type PauseReason,
  type PendingDirectiveRecord,
  type ReActPhase,
  type SessionMetaRecord,
  type SessionOverridesLayer,
  type SessionOverridesPatch,
  type SessionOverridesView,
  type SidebandRunRecord,
  type StoredMessage,
  type ToolOverrideState,
  type TurnRecord,
} from '../records/conversation.js';
import {
  INTERACTION_PREFIX,
  parseInteraction,
  type InteractionRecord,
} from '../records/interaction.js';
import {
  loadTaskBoard,
  parseTaskBoardKey,
  parseTaskBoardRecord,
  type TaskBoardItemInput,
  type TaskBoardRecord,
} from '../records/taskBoard.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  freeze,
  hasOpenWork,
  newBranch,
  newCurrent,
  newNode,
  NODE_PREFIX,
  POINT_PREFIX,
  resolveEffectiveCompactionView,
  REWIND_PREFIX,
  visible,
  type OpenWork,
  type TimelineBranch,
  type TimelinePoint,
} from '../records/timeline.js';
import { Journal, type Change } from '../storage/journal.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { now } from '../util/time.js';
import type { CompactionOutcome, CompactionRunOptions } from '../core/execution/compaction.js';
import { ConversationTurnDriver } from '../core/execution/turnDriver.js';
import { isSessionTokenWatermarkReached } from '../core/execution/quotas.js';
import {
  assertSessionArtifactRefsReachable,
  countQueuedInbox,
  prepareHostPostEvent,
  validatePostEventInput,
  type PostEventDelivery,
  type PostEventOptions,
  type PostEventResult,
} from '../core/conversation/inbox.js';
import type { ObserveItem } from '../core/conversation/delegation/observe.js';
import type { SpawnArguments } from '../core/conversation/delegation/spawn.js';
import { effectiveMaxOutputTokens, type ContextBudgetSnapshot } from '../core/model/request.js';
import {
  assembleConversationCapabilities,
  deriveAdmittedDeferredTools,
  listSessionToolsFromCapabilities,
  resolveConversationToolStates,
  type SessionOverridesPair,
} from '../core/model/selection.js';
import {
  captureSkillSnapshot,
  chooseSkillDisclosure,
  loadSkillSnapshot,
  snapshotFilePath,
  type LoadedSkillSnapshot,
} from '../core/model/skillCatalog.js';
import {
  CommitMutex,
  type HostSurfaceSnapshot,
  type ListToolsFilter,
  type SessionToolView,
  type ToolRetirementTracker,
} from '../server/surface.js';
import { runConversationSideband, type SidebandOutcome, type SidebandPort, type SidebandSpec } from '../core/sideband/sideband.js';
import { projectActivityView, type ActivityView } from '../core/surface/activity.js';
import { projectContextView, type ContextView } from '../core/surface/context.js';
import { projectToolFact, projectToolFacts, type ToolFactView } from '../core/surface/facts.js';
import { projectTurns, type TurnListEntry } from '../core/surface/inputs.js';
import { projectResponseView, type ResponseView } from '../core/surface/response.js';
import { extractToolEvents } from '../core/surface/toolEvents.js';
import { cumulativeSessionTokens, projectUsageView, type UsageQuery, type UsageView } from '../core/surface/usage.js';
import { projectMessagePage, projectSessionView, type ImplementationView, type MessagePage, type SessionView } from '../core/surface/views.js';
import { approvalDeniedReceipt, approvalTimeoutReceipt } from '../core/tool/approvalGate.js';
import { askUserFailTimeoutReceipt, askUserTimeoutReceipt } from '../core/tool/askUser.js';
import { BackgroundTasks } from '../core/tool/background.js';
import { artifactsDirOf, evidenceValue } from '../core/tool/evidence.js';
import { errorContent } from '../core/tool/projection.js';
import { callChange, parseCall, type CallRecord } from '../core/tool/records.js';
import { canReadConversationTaskBoard } from '../core/tool/taskBoard.js';
import { AttemptObservations, pendingAttemptChanges } from './attempts.js';
import {
  materializeDirectiveMessageParts,
  preflightDirectiveBinding,
  reduceBehaviorSet,
  validateDirectiveControl,
  type DirectiveBehavior,
  type DirectiveControl,
  type DirectiveOptions,
  type DirectiveResult,
} from './directive.js';
import {
  InteractionChannelImpl,
  type InteractionChannel,
  type InteractionHook,
} from './interactions.js';
import { runConversationProbe, type ProbeOptions, type ProbeResult } from './probe.js';
import {
  ConversationRegistry,
  type ConversationListFilter,
  type TopologyPolicy,
} from './registry.js';
import { decorateTimeline } from './timelineCommit.js';
import { SessionWatchObserver, type WatchOptions, type WatchStream } from './watch.js';

export type ResolveCredential = (credentialRef: string) => string | Promise<string>;

export type ResolveSpawnMetadataContext = {
  readonly sessionId: string;
  readonly parentConversationId: string;
  readonly parentProfileId: string;
  readonly parentMetadata?: Readonly<Record<string, unknown>>;
  readonly childConversationId: string;
  readonly profileId: string;
};

export type ResolveSpawnMetadata = (
  ctx: ResolveSpawnMetadataContext,
) => Record<string, unknown> | null | undefined | Promise<Record<string, unknown> | null | undefined>;

export type CreateChildConversationInput = {
  readonly conversationId?: string;
  readonly parentId?: string;
  readonly profileId: string;
  readonly retention?: RetentionPolicy;
  readonly tools?: readonly string[];
  readonly toolPool?: ConversationToolPool;
  readonly allowAskUser?: boolean;
  readonly remainingDepth?: number;
  readonly metadata?: Record<string, unknown>;
  readonly initialTasks?: readonly TaskBoardItemInput[];
};

export type SetOverridesOptions = {
  readonly scope?: 'memory' | 'session';
};

export type SessionDirectiveOptions = DirectiveOptions & {
  readonly conversationId?: string;
};

export type SessionPostEventOptions = PostEventOptions & {
  readonly conversationId?: string;
};

export type RecoveryReport = {
  readonly recoveredConversations: readonly string[];
  readonly settledCalls: number;
  readonly expiredInteractions: number;
  readonly pendingInteractions: number;
  readonly settledAttempts: number;
  readonly compatible: boolean;
};

export type RewindOptions = {
  readonly pointId: string;
  readonly operationId?: string;
  readonly expectedHead?: { readonly branchId: string; readonly head: string };
};

export type RewindResult = {
  readonly branchId: string;
  readonly head: string;
  readonly pointId: string;
  readonly replayed?: boolean;
};

export type SafePointsPage = {
  readonly items: readonly TimelinePoint[];
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly untilCommit: number;
  readonly nextCursor?: number;
};

export type RebindOptions = {
  readonly expectedCommitSeq?: number;
  readonly expectedHash?: string;
};

export type ConversationHandle = {
  readonly id: string;
  record(): ConversationRecord;
  phase(): ReActPhase;
  directive(control: DirectiveControl, behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  followUp(messageOrBehaviors: string | readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  steer(messageOrBehaviors: string | readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  interrupt(behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  cancel(options?: DirectiveOptions): Promise<DirectiveResult>;
  postEvent(options: PostEventOptions): Promise<PostEventResult>;
  sideband<TOutput = string>(spec: SidebandSpec<TOutput>): Promise<SidebandOutcome<TOutput>>;
  probe<TOutput = string>(options: ProbeOptions): Promise<ProbeResult<TOutput>>;
  compact(options?: CompactionRunOptions): Promise<CompactionOutcome>;
  messages(options?: { readonly limit?: number; readonly cursor?: number }): MessagePage;
  rawMessages(): StoredMessage[];
  turns(): TurnListEntry[];
  activity(): ActivityView;
  taskBoard(): TaskBoardRecord | null;
  contextBudget(): ContextBudgetSnapshot;
  context(): ContextView;
  listTools(filter?: ListToolsFilter): SessionToolView[];
  activeCompactionView(): CompactionViewRecord | null;
  whenIdle(): Promise<void>;
  resume(): Promise<void>;
};

export type ConversationRegistryHandle = {
  list(filter?: ConversationListFilter): ConversationRecord[];
  get(conversationId: string): ConversationHandle | undefined;
  foreground(): ConversationHandle;
  create(options: CreateChildConversationInput): Promise<ConversationHandle>;
  setForeground(conversationId: string): Promise<void>;
  reparent(conversationId: string, newParentId: string): Promise<void>;
};

export type SessionRuntimeDeps = {
  readonly sessionId: string;
  readonly journal: Journal;
  readonly getSurface: () => HostSurfaceSnapshot;
  readonly serverToken: object;
  readonly retirementTracker: ToolRetirementTracker;
  readonly protocol: ProviderProtocol;
  readonly resolveCredential: ResolveCredential;
  readonly availableHash: string;
  readonly computeAvailableHash?: (profileIds: Iterable<string>) => string;
  readonly onInteraction?: InteractionHook;
  readonly resolveSpawnMetadata?: ResolveSpawnMetadata;
  readonly topologyPolicy?: TopologyPolicy;
  readonly artifactsDir?: string;
  readonly skillsPath?: string;
  readonly onClose?: () => void;
};

export type ConversationToolWatchSnapshot = {
  readonly poolGroups: ReadonlyMap<string, boolean>;
  readonly availableTools: ReadonlySet<string>;
};

/** Internal control bridge exposed ONLY to `AgentServer` (not exported from package index). */
export type SessionServerControl = {
  readonly commitMutex: CommitMutex;
  isCompatible(): boolean;
  updateAvailableHash(hash: string): void;
  advanceBindingRecordLocked(newHash: string): void;
  persistedProfileIdsAllBranches(): Set<string>;
  referencedModelsAllBranches(): Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }>;
  pendingSpawnProfileIds(): Set<string>;
  skillsSnapshotPath(): string;
  adoptSkillSnapshot(snapshot: LoadedSkillSnapshot): void;
  captureToolWatchStates(): Map<string, ConversationToolWatchSnapshot>;
  emitToolsChangedDiff(before: ReadonlyMap<string, ConversationToolWatchSnapshot>, generation: number): void;
};

const sessionServerControls = new WeakMap<Session, SessionServerControl>();

/** Obtain the internal `AgentServer` control bridge for a `Session` instance. */
export function getSessionServerControl(session: Session): SessionServerControl {
  const ctrl = sessionServerControls.get(session);
  if (ctrl === undefined) {
    throw new ServiceError('internal-error', 500, { reason: 'missing-session-control' });
  }
  return ctrl;
}

const VALID_OVERRIDE_STATES = new Set<ToolOverrideState>(['disabled', 'enabled', 'inherit']);

function asciiCompare(a: string, b: string): number {
  return a < b ? -1 : a > b ? 1 : 0;
}

function validateOverridesPatch(raw: unknown): SessionOverridesPatch {
  if (!isJsonObject(raw)) {
    throw new ServiceError('invalid-override', 400, { reason: 'patch-not-object' });
  }
  onlyKeys(raw, ['toolGroups', 'tools'], 'invalid-override');

  let toolGroups: Record<string, ToolOverrideState> | undefined;
  if (raw.toolGroups !== undefined) {
    if (!isJsonObject(raw.toolGroups)) {
      throw new ServiceError('invalid-override', 400, { field: 'toolGroups' });
    }
    toolGroups = {};
    for (const [gid, state] of Object.entries(raw.toolGroups)) {
      if (gid === DEFAULT_TOOL_GROUP || !TOOL_GROUP.test(gid)) {
        throw new ServiceError('invalid-override', 400, { field: 'toolGroups', group: gid });
      }
      if (typeof state !== 'string' || !VALID_OVERRIDE_STATES.has(state as ToolOverrideState)) {
        throw new ServiceError('invalid-override', 400, { field: 'toolGroups', group: gid });
      }
      toolGroups[gid] = state as ToolOverrideState;
    }
  }

  let tools: Record<string, ToolOverrideState> | undefined;
  if (raw.tools !== undefined) {
    if (!isJsonObject(raw.tools)) {
      throw new ServiceError('invalid-override', 400, { field: 'tools' });
    }
    tools = {};
    for (const [name, state] of Object.entries(raw.tools)) {
      if (!TOOL_NAME.test(name) || RESERVED_TOOL_NAMES.includes(name)) {
        throw new ServiceError('invalid-override', 400, { field: 'tools', tool: name });
      }
      if (typeof state !== 'string' || !VALID_OVERRIDE_STATES.has(state as ToolOverrideState)) {
        throw new ServiceError('invalid-override', 400, { field: 'tools', tool: name });
      }
      tools[name] = state as ToolOverrideState;
    }
  }

  return {
    ...(toolGroups === undefined ? {} : { toolGroups }),
    ...(tools === undefined ? {} : { tools }),
  };
}

function applyOverridesToLayer(
  base: SessionOverridesLayer,
  patch: SessionOverridesPatch,
): { toolGroups: Record<string, 'disabled' | 'enabled'>; tools: Record<string, 'disabled' | 'enabled'> } {
  const toolGroups: Record<string, 'disabled' | 'enabled'> = { ...base.toolGroups };
  if (patch.toolGroups !== undefined) {
    for (const [gid, state] of Object.entries(patch.toolGroups)) {
      if (state === 'inherit') delete toolGroups[gid];
      else toolGroups[gid] = state;
    }
  }
  const tools: Record<string, 'disabled' | 'enabled'> = { ...base.tools };
  if (patch.tools !== undefined) {
    for (const [name, state] of Object.entries(patch.tools)) {
      if (state === 'inherit') delete tools[name];
      else tools[name] = state;
    }
  }
  return { toolGroups, tools };
}

export class Session {
  readonly sessionId: string;
  readonly journal: Journal;
  private readonly artifactsDir: string;
  private readonly registry: ConversationRegistry;
  private readonly interactionChannel: InteractionChannelImpl;
  private readonly backgroundTasks: BackgroundTasks;
  private readonly observations = new AttemptObservations();
  private readonly drivers = new Map<string, ConversationTurnDriver>();
  private readonly handles = new Map<string, ConversationHandle>();
  private readonly watchers = new Set<SessionWatchObserver>();
  private readonly lastPublishedConvState = new Map<string, string>();
  private readonly inFlightSidebands = new Set<string>();
  private readonly pendingSpawnIds = new Set<string>();
  private readonly pendingSpawnProfiles = new Map<string, string>();
  private readonly pendingSpawnCountsByParent = new Map<string, number>();
  private readonly inFlightDirectives = new Map<string, { fingerprint: string; promise: Promise<DirectiveResult> }>();
  private readonly inFlightPostEvents = new Map<string, { fingerprint: string; promise: Promise<PostEventResult> }>();
  private readonly commitMutex: CommitMutex;
  private readonly sessionAbort = new AbortController();
  private memoryOverrides: { toolGroups: Record<string, 'disabled' | 'enabled'>; tools: Record<string, 'disabled' | 'enabled'> } = {
    toolGroups: {},
    tools: {},
  };
  private sessionOverrides: { toolGroups: Record<string, 'disabled' | 'enabled'>; tools: Record<string, 'disabled' | 'enabled'> } = {
    toolGroups: {},
    tools: {},
  };
  private overridesRev = 0;
  private skillSnapshot: LoadedSkillSnapshot = { bodies: {}, entries: [], catalogBudgetTokens: 1024 };
  private branchRecords = new Map<string, unknown>();
  private currentAvailableHash: string;
  private closed = false;
  private closePromise: Promise<void> | null = null;

  constructor(private readonly deps: SessionRuntimeDeps) {
    this.sessionId = deps.sessionId;
    this.journal = deps.journal;
    this.artifactsDir = deps.artifactsDir ?? artifactsDirOf(deps.journal.path);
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
    });

    sessionServerControls.set(this, {
      commitMutex: this.commitMutex,
      isCompatible: () => this.implementationStatus()?.compatible ?? true,
      updateAvailableHash: hash => {
        this.currentAvailableHash = hash;
      },
      advanceBindingRecordLocked: newHash => {
        this.currentAvailableHash = newHash;
        this.commitInternal([{ id: BINDING_KEY, value: bindingRecord(newHash, now()) }]);
      },
      persistedProfileIdsAllBranches: () => this.collectPersistedProfileIdsAllBranches(),
      referencedModelsAllBranches: () => this.collectReferencedModelsAllBranches(),
      pendingSpawnProfileIds: () => new Set(this.pendingSpawnProfiles.values()),
      skillsSnapshotPath: () => snapshotFilePath(this.journal.path, this.deps.skillsPath),
      adoptSkillSnapshot: snapshot => {
        this.skillSnapshot = snapshot;
      },
      captureToolWatchStates: () => this.captureConversationToolWatchStates(),
      emitToolsChangedDiff: (before, generation) => {
        this.emitToolsChangedDiff(before, generation);
      },
    });

    this.hydrateCurrentBranch();
  }

  /** Initialize a brand-new Session journal atomically with root conversation, binding, and session-start safe point. */
  static create(
    deps: SessionRuntimeDeps,
    options: {
      readonly profileId: string;
      readonly metadata?: Record<string, unknown>;
      readonly initialTasks?: readonly TaskBoardItemInput[];
      readonly maxSessionTokens?: number | null;
    },
  ): Session {
    const surface = deps.getSurface();
    const profile = surface.profiles.get(options.profileId);
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: options.profileId });
    }
    const branchId = newRef();
    const createdAt = now();
    const tempReg = new ConversationRegistry(deps.getSurface, deps.topologyPolicy);
    const { changes } = tempReg.buildRootRecords({
      sessionId: deps.sessionId,
      schemaVersion: SESSION_SCHEMA_VERSION,
      profileId: options.profileId,
      branchId,
      metadata: options.metadata,
      initialTasks: options.initialTasks,
      commitSeq: deps.journal.seq + 1,
      workspaceInstructions: surface.workspaceInstructions,
      maxSessionTokens: options.maxSessionTokens,
      createdAt,
    });

    // Capture frozen skill snapshot across all configured profiles.
    captureSkillSnapshot(deps.journal.path, surface.profiles.values(), deps.skillsPath);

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
      setForeground: cid => this.setForeground(cid),
      reparent: (cid, newParentId) => this.reparent(cid, newParentId),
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
    return projectSessionView({
      meta: this.registry.meta,
      conversations: this.registry.all(),
      pendingInteractions: this.interactionChannel.pendingCount(),
      branch: currentBranch,
      implementation: this.implementationStatus(),
    });
  }

  /** List conversation metadata snapshots matching optional filter. */
  listConversations(filter?: ConversationListFilter): ConversationRecord[] {
    this.requireOpen();
    return this.registry.list(filter);
  }

  /** Get a live `ConversationHandle` for one conversation id, or `undefined` if absent. */
  getConversation(conversationId: string): ConversationHandle | undefined {
    this.requireOpen();
    if (this.registry.peek(conversationId) === undefined) return undefined;
    return this.ensureHandle(conversationId);
  }

  /** Get the current foreground conversation handle. */
  foregroundConversation(): ConversationHandle {
    this.requireOpen();
    return this.ensureHandle(this.registry.foregroundConversationId);
  }

  /** Whether this Session currently has any active turns, unpaired calls, queued work, pending HITL, or in-flight sidebands. */
  hasActiveWork(): boolean {
    if (this.closed) return false;
    return hasOpenWork(this.computeOpenWork());
  }

  /** Create a new child conversation in this Session's tree. */
  async createConversation(options: CreateChildConversationInput): Promise<ConversationHandle> {
    this.requireOpen();
    const created = await this.commitMutex.run(async () => {
      this.requireOpen();
      this.requireCompatible();
      const branchId = this.currentBranchId();
      const targetParentId = options.parentId ?? this.registry.meta.rootConversationId;
      const prepared = this.registry.prepareCreate({
        ...options,
        reservedIds: this.pendingSpawnIds,
        reservedChildCount: this.pendingSpawnCountsByParent.get(targetParentId) ?? 0,
        commitSeq: this.journal.seq + 1,
        createdBy: { kind: 'host' },
        branchId,
      });
      const changes: Change[] = [...prepared.changes];
      if (this.deps.computeAvailableHash !== undefined) {
        const profileIds = new Set(this.registry.all().map(c => c.profileKey));
        profileIds.add(prepared.record.profileKey);
        const expandedHash = this.deps.computeAvailableHash(profileIds);
        if (expandedHash !== this.currentAvailableHash) {
          this.currentAvailableHash = expandedHash;
          changes.push({ id: BINDING_KEY, value: bindingRecord(expandedHash, now()) });
        }
      }
      this.commitInternal(changes);
      this.registry.adoptConversation(prepared.record);
      return prepared.record;
    });
    return this.ensureHandle(created.conversationId);
  }

  /** Atomically switch the Session's foreground conversation pointer. */
  async setForeground(conversationId: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      const prepared = this.registry.prepareSetForeground(conversationId);
      this.commitInternal(prepared.changes);
      this.registry.adoptMeta(prepared.meta);
    });
  }

  /** Atomically reparent a non-root conversation subtree under `newParentId`, enforcing all 4 topology invariants. */
  async reparent(conversationId: string, newParentId: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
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
      // Wake old parent and new parent drivers / observers immediately.
      if (prepared.oldParentId !== null) {
        this.drivers.get(prepared.oldParentId)?.notifyBoundary();
        this.registry.waitGraph.notify(prepared.oldParentId);
      }
      this.drivers.get(newParentId)?.notifyBoundary();
      this.registry.waitGraph.notify(newParentId);
      this.registry.waitGraph.notify(conversationId);
    });
  }

  /** Submit an orthogonal Directive (`followUp | steer | interrupt | cancel`) to foreground or named conversation. */
  async directive(
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: SessionDirectiveOptions,
  ): Promise<DirectiveResult> {
    this.requireOpen();
    const cid = options?.conversationId ?? this.registry.foregroundConversationId;
    return await this.executeDirective(cid, control, behaviors, options);
  }

  /** Convenience sugar for sending a user message (`followUp`, text or multimodal parts) to foreground or named conversation. */
  async submit(
    content: string | readonly InputContentPart[],
    options?: SessionDirectiveOptions,
  ): Promise<DirectiveResult> {
    return await this.directive('followUp', [{ type: 'message', content }], options);
  }

  /** Explicit manual selective compaction on foreground or named conversation. */
  async compact(
    options: CompactionRunOptions & { readonly conversationId?: string } = {},
  ): Promise<CompactionOutcome> {
    this.requireOpen();
    const { conversationId, ...rest } = options;
    const cid = conversationId ?? this.registry.foregroundConversationId;
    return await this.ensureDriver(cid).compactNow(rest);
  }

  /** Post a non-human external asynchronous event into the durable Inbox of foreground or named conversation. */
  async postEvent(options: SessionPostEventOptions): Promise<PostEventResult> {
    this.requireOpen();
    const cid = isJsonObject(options) && options.conversationId !== undefined
      ? String(options.conversationId)
      : this.registry.foregroundConversationId;
    return await this.executePostEvent(cid, options);
  }

  /** Paginated public messages for foreground or named conversation. */
  messages(options: { readonly conversationId?: string; readonly limit?: number; readonly cursor?: number } = {}): MessagePage {
    this.requireOpen();
    const cid = options.conversationId ?? this.registry.foregroundConversationId;
    if (this.registry.peek(cid) === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
    const raw = loadConversationMessages(this.branchRecords, cid);
    return projectMessagePage(raw, options.limit ?? 100, options.cursor ?? 0);
  }

  /** Committed turns across the session or for one conversation. */
  turns(conversationId?: string): TurnListEntry[] {
    this.requireOpen();
    return projectTurns(this.branchRecords, conversationId);
  }

  /** Activity projection for the whole session or one conversation. */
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

  /** Usage statistics across the whole session or filtered by conversationId / purpose. */
  usage(query?: UsageQuery): UsageView {
    this.requireOpen();
    return projectUsageView(this.branchRecords, this.journal.seq, query);
  }

  /** Canonical complete response for one frozen requestRef. */
  response(requestRef: string): ResponseView {
    this.requireOpen();
    return projectResponseView(this.branchRecords, this.journal.seq, requestRef);
  }

  /** Stored evidence & metadata of one tool call. */
  toolFact(callRef: string): ToolFactView {
    this.requireOpen();
    return projectToolFact(this.branchRecords, this.artifactsDir, callRef);
  }

  /** Read-only synchronous snapshot of a conversation's durable `TaskBoard` (`null` if never initialized). */
  taskBoard(conversationId?: string): TaskBoardRecord | null {
    this.requireOpen();
    const cid = conversationId ?? this.registry.foregroundConversationId;
    if (this.registry.peek(cid) === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
    }
    return loadTaskBoard(this.branchRecords, cid);
  }

  /** All stored tool call facts for the session or one conversation. */
  toolFacts(conversationId?: string): ToolFactView[] {
    this.requireOpen();
    return projectToolFacts(this.branchRecords, this.artifactsDir, conversationId);
  }

  /** Context view (budget + active CompactionView + derived closed units) for one conversation. */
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

  /** Read-only 3-layer tool enumeration (`system` mounted tools + `registered` tools with 6-state resolution).
   *  Defaults to `foregroundConversationId` when `conversationId` is omitted. */
  listTools(conversationId?: string, filter?: ListToolsFilter): SessionToolView[] {
    this.requireOpen();
    const cid = conversationId ?? this.registry.foregroundConversationId;
    const conv = this.registry.peek(cid);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
    }
    const surface = this.deps.getSurface();
    const profile = surface.profiles.get(conv.profileKey);
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });
    }
    const driver = this.drivers.get(cid);
    const skillHitIds = new Set<string>();
    if (driver === undefined) {
      for (const [key, value] of this.branchRecords) {
        if (!key.startsWith('call:') || !isJsonObject(value)) continue;
        if (value.conversationId !== cid || value.status !== 'succeeded') continue;
        if (value.name === 'search_skills' && Array.isArray(value.skillHits)) {
          for (const item of value.skillHits) {
            if (isJsonObject(item) && typeof item.id === 'string') skillHitIds.add(item.id);
          }
        }
      }
    }
    const caps = driver !== undefined
      ? driver.assembleCapabilities(conv, surface)
      : assembleConversationCapabilities({
          conversation: conv,
          profile,
          surface,
          overrides: this.currentOverridesPair(),
          workspaceInstructions: surface.workspaceInstructions,
          admittedDeferredTools: deriveAdmittedDeferredTools(
            this.branchRecords,
            cid,
            id => this.journal.firstCommitSeq(id),
          ),
          hasCompactedHistory: this.activeCompactionViewOf(cid) !== null,
          hasTreePeers: this.registry.hasTreePeers(cid),
          hasActiveBackgroundTasks: this.backgroundTasks.hasActiveForConversation(cid),
          skillSnapshot: this.skillSnapshot.bodies,
          skillDisclosure: chooseSkillDisclosure(this.skillSnapshot.entries, this.skillSnapshot.catalogBudgetTokens, skillHitIds),
          defaultSkillIds: conv.activeBinding.skills ?? profile.knowledge?.defaultSkills,
          effort: conv.activeBinding.effort,
        });
    return listSessionToolsFromCapabilities(caps, filter);
  }

  /** Read-only snapshot of the Session's memory (`Layer 3`), persisted journal (`Layer 2`), and effective merged override layers. */
  overrides(): SessionOverridesView {
    this.requireOpen();
    return {
      rev: this.overridesRev,
      memory: {
        toolGroups: { ...this.memoryOverrides.toolGroups },
        tools: { ...this.memoryOverrides.tools },
      },
      session: {
        toolGroups: { ...this.sessionOverrides.toolGroups },
        tools: { ...this.sessionOverrides.tools },
      },
      effective: {
        toolGroups: { ...this.sessionOverrides.toolGroups, ...this.memoryOverrides.toolGroups },
        tools: { ...this.sessionOverrides.tools, ...this.memoryOverrides.tools },
      },
    };
  }

  /** Apply tristate (`'disabled' | 'enabled' | 'inherit'`) overrides to this Session (`scope: 'memory'` default, or `'session'` persisted on branch). */
  async setOverrides(
    patch: SessionOverridesPatch,
    options?: SetOverridesOptions,
  ): Promise<SessionOverridesView> {
    this.requireOpen();
    if (options !== undefined && !isJsonObject(options)) {
      throw new ServiceError('invalid-override', 400, { field: 'options' });
    }
    if (options !== undefined) {
      onlyKeys(options, ['scope'], 'invalid-override');
    }
    const scope = options?.scope ?? 'memory';
    if (scope !== 'memory' && scope !== 'session') {
      throw new ServiceError('invalid-override', 400, { field: 'scope' });
    }
    const validated = validateOverridesPatch(patch);

    return await this.commitMutex.run(async () => {
      this.requireOpen();
      const before = this.captureConversationToolWatchStates();
      if (scope === 'session') {
        const nextLayer = applyOverridesToLayer(this.sessionOverrides, validated);
        this.commitInternal([
          sessionOverridesChange({
            toolGroups: { ...nextLayer.toolGroups },
            tools: { ...nextLayer.tools },
            updatedAt: now(),
          }),
        ]);
        this.sessionOverrides = nextLayer;
      } else {
        this.memoryOverrides = applyOverridesToLayer(this.memoryOverrides, validated);
      }
      this.overridesRev += 1;
      this.emitToolsChangedDiff(before, this.deps.getSurface().generation);
      return this.overrides();
    });
  }

  /** Subscribe to committed session activity, tool events, and HITL interaction updates. */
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

  /** Update Tier 3 cumulative session token watermark (`null` removes limit). */
  async updateLimits(limits: { readonly maxSessionTokens: number | null }): Promise<SessionView> {
    this.requireOpen();
    if (limits.maxSessionTokens !== null
      && (typeof limits.maxSessionTokens !== 'number' || !Number.isSafeInteger(limits.maxSessionTokens) || limits.maxSessionTokens < 1)) {
      throw new ServiceError('invalid-input', 400, { field: 'maxSessionTokens' });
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

  /** Resume a `Paused` conversation OR an `idle` conversation holding recovered durable queued directives (or all such conversations if omitted). */
  async resume(conversationId?: string): Promise<void> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      this.requireCompatible();
      const targets = conversationId !== undefined
        ? [conversationId]
        : this.registry.all()
            .filter(c => c.lifecycle === 'paused'
              || (c.lifecycle === 'idle' && loadQueuedPendingDirectives(this.branchRecords, c.conversationId).length > 0))
            .map(c => c.conversationId);

      const meta = this.registry.meta;
      const totalTokens = cumulativeSessionTokens(this.branchRecords);

      for (const cid of targets) {
        const conv = this.registry.peek(cid);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
        if (conv.lifecycle === 'paused') {
          if (conv.pauseReason === 'quota_paused' && isSessionTokenWatermarkReached(totalTokens, meta.maxSessionTokens)) {
            throw new ServiceError('session-token-quota-reached', 429, {
              totalTokens,
              maxSessionTokens: meta.maxSessionTokens,
            });
          }
          const driver = this.ensureDriver(cid);
          driver.wakeForPendingWork('resume');
        } else if (conv.lifecycle === 'idle' && loadQueuedPendingDirectives(this.branchRecords, cid).length > 0) {
          const driver = this.ensureDriver(cid);
          driver.wakeForPendingWork('queued');
        }
      }
    });
  }

  /** List quiescent timeline safe points on the current active branch. */
  safePoints(): TimelinePoint[] {
    return [...this.listSafePoints().items];
  }

  /** Paginated list of quiescent timeline safe points with branch & commit metadata (Layer 1). */
  listSafePoints(options: { readonly branchId?: string; readonly limit?: number; readonly cursor?: number } = {}): SafePointsPage {
    this.requireOpen();
    const timeline = checkedTimeline(this.journal.records);
    let targetBranch: TimelineBranch | null = null;
    if (options.branchId !== undefined) {
      const found = timeline.branches.get(options.branchId);
      if (found === undefined) throw new ServiceError('branch-not-found', 404, { branchId: options.branchId });
      targetBranch = found;
    } else if (timeline.current !== null) {
      targetBranch = timeline.branches.get(timeline.current.branchId) ?? null;
    }
    const range = options.branchId !== undefined ? visible(timeline, options.branchId) : visible(timeline);
    const branchInfo = targetBranch === null
      ? null
      : { branchId: targetBranch.branchId, head: targetBranch.head };
    if (range === null) {
      return { items: [], branch: branchInfo, untilCommit: this.journal.seq };
    }
    const nodeSet = new Set(range.nodes);
    const points: TimelinePoint[] = [];
    for (const point of timeline.points.values()) {
      if (nodeSet.has(point.nodeId)) points.push({ ...point });
    }
    points.sort((a, b) => (timeline.nodes.get(a.nodeId)?.seq ?? 0) - (timeline.nodes.get(b.nodeId)?.seq ?? 0));
    const cursor = Math.max(0, options.cursor ?? 0);
    const limit = Math.max(1, options.limit ?? 100);
    const items = points.slice(cursor, cursor + limit);
    const nextCursor = cursor + items.length < points.length ? cursor + items.length : undefined;
    return {
      items,
      branch: branchInfo,
      untilCommit: this.journal.seq,
      ...(nextCursor === undefined ? {} : { nextCursor }),
    };
  }

  /** Rewind the Session to a quiescent `pointId`, forking a new branch with optional CAS (`expectedHead`) & `operationId` idempotency. */
  async rewind(pointIdOrOptions: string | RewindOptions): Promise<RewindResult> {
    this.requireOpen();
    const opts: RewindOptions = typeof pointIdOrOptions === 'string'
      ? { pointId: pointIdOrOptions }
      : pointIdOrOptions;
    const { pointId, operationId, expectedHead } = opts;
    const opKey = operationId !== undefined ? `rewind-op:${operationId}` : undefined;
    const fingerprint = canonicalJson({ pointId, expectedHead: expectedHead ?? null });

    return await this.commitMutex.run(async () => {
      this.requireOpen();
      if (opKey !== undefined) {
        const existing = this.journal.records.get(opKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            const stored = existing.result as unknown as RewindResult;
            return { ...stored, replayed: true };
          }
          throw new ServiceError('request-id-conflict', 409, { operationId, pointId });
        }
      }

      const work = this.computeOpenWork();
      if (hasOpenWork(work)) {
        throw new ServiceError('session-busy', 409, { openWork: work });
      }
      const timeline = checkedTimeline(this.journal.records);
      const current = timeline.current;
      if (current === null) throw new ServiceError('corrupt-session', 503);
      if (expectedHead !== undefined && (current.branchId !== expectedHead.branchId || current.head !== expectedHead.head)) {
        throw new ServiceError('stale-branch', 409, {
          expected: expectedHead,
          actual: { branchId: current.branchId, head: current.head },
        });
      }
      const point = timeline.points.get(pointId);
      if (point === undefined) throw new ServiceError('point-not-found', 404, { pointId });
      const targetNode = timeline.nodes.get(point.nodeId);
      if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
      const oldBranch = timeline.branches.get(current.branchId);
      if (oldBranch === undefined) throw new ServiceError('corrupt-session', 503);

      // Compute exact visible snapshot at the fork point.
      const cutRange = visible(timeline, current.branchId, point.nodeId)
        ?? this.visibleForAnyBranch(timeline, point.nodeId);
      if (cutRange === null || cutRange.seqs === null) {
        throw new ServiceError('point-not-found', 404, { pointId });
      }
      const cutRecords = this.journal.snapshot({ seqs: cutRange.seqs });

      const newBranchId = newRef();
      const forkNodeId = newRef();
      const nextSeq = this.journal.seq + 1;
      const forkNode = newNode(forkNodeId, targetNode, nextSeq);
      const nextBranch: TimelineBranch = newBranch(newBranchId, forkNodeId, targetNode.nodeId, nextSeq);
      const result: RewindResult = { branchId: newBranchId, head: forkNodeId, pointId };

      const changes: Change[] = [
        { id: `${BRANCH_PREFIX}${oldBranch.branchId}`, value: freeze(oldBranch) },
        { id: `${NODE_PREFIX}${forkNodeId}`, value: forkNode },
        { id: `${BRANCH_PREFIX}${newBranchId}`, value: nextBranch },
        { id: CURRENT_KEY, value: newCurrent(newBranchId, forkNodeId) },
        {
          id: `${REWIND_PREFIX}${newRef()}`,
          value: {
            fromBranchId: oldBranch.branchId,
            toBranchId: newBranchId,
            pointId,
            targetNodeId: point.nodeId,
            createdAt: now(),
          },
        },
      ];
      if (opKey !== undefined) {
        changes.push({
          id: opKey,
          value: { operationId, fingerprint, result, createdAt: now() },
        });
      }

      // Bind restored conversations from `cutRecords` onto `newBranchId`.
      for (const [key, value] of cutRecords) {
        if (!key.startsWith(CONVERSATION_PREFIX)) continue;
        const cid = key.slice(CONVERSATION_PREFIX.length);
        const rec = parseConversationRecord(cid, value);
        changes.push(conversationChange({ ...rec, activeBranchId: newBranchId }));
      }

      this.journal.requestForcedPublication();
      this.journal.append(changes);

      // Re-hydrate entire in-memory state cleanly onto the forked branch.
      this.drivers.clear();
      this.handles.clear();
      this.hydrateCurrentBranch();

      return result;
    });
  }

  /** Two-phase crash recovery:
   *  - Settles offline-expired pending HITL interactions & re-arms unexpired timers
   *  - Settles interrupted pending attempts, running sidebands, and running tool calls without auto-re-executing unsafe tools
   *  - Preserves `Paused(user_interrupt)` and `Paused(quota_paused)` states untouched
   *  - Checks implementation hash compatibility without auto-starting turns */
  async recover(): Promise<RecoveryReport> {
    this.requireOpen();
    return await this.commitMutex.run(async () => {
      this.requireOpen();
      const changes: Change[] = [];
      const stamp = now();

      // 1. Offline-expired HITL interactions
      const expiry = this.interactionChannel.buildRecoveryExpiryChanges();
      changes.push(...expiry.changes);

      // Map of interactionId -> settled or pending status after step 1
      const interactionState = new Map<string, ReturnType<InteractionChannelImpl['get']>>();
      for (const [key, raw] of this.branchRecords) {
        if (!key.startsWith(INTERACTION_PREFIX)) continue;
        const id = key.slice(INTERACTION_PREFIX.length);
        interactionState.set(id, parseInteraction(id, raw));
      }
      for (const exp of expiry.expiredRecords) {
        interactionState.set(exp.interactionId, exp);
      }

      // 2. Pending model attempts -> stop-unknown
      const attemptChanges = pendingAttemptChanges(this.branchRecords);
      changes.push(...attemptChanges);

      // 3. Running sidebands -> failed
      for (const [key, raw] of this.branchRecords) {
        if (!key.startsWith(SIDEBAND_PREFIX) || !isJsonObject(raw)) continue;
        if (raw.status === 'running') {
          const run = raw as unknown as SidebandRunRecord;
          changes.push(sidebandChange({ ...run, status: 'failed', finishedAt: stamp }));
        }
      }

      // 4. Reconcile ALL unpaired assistant tool calls in exact declaration order (regardless of `call.status` — P0-C!)
      //    plus any running calls without a message declaration.
      let settledCalls = 0;
      const pendingInteractionConvs = new Set<string>();
      const pendingRecoveryByConv = new Map<
        string,
        Array<{ readonly call: CallRecord; readonly callId: string; readonly interaction: InteractionRecord }>
      >();
      const convUpdates = new Map<string, ConversationRecord>();
      for (const conv of this.registry.all()) {
        convUpdates.set(conv.conversationId, conv);
      }

      // Collect paired callRefs AND ordered unpaired assistant.toolCalls per conversation.
      const pairedByConv = new Map<string, Set<string>>();
      const unpairedDeclByConv = new Map<
        string,
        Array<{ readonly callRef: string; readonly callId: string; readonly name: string; readonly turnId?: string; readonly requestId?: string }>
      >();
      const callIdByRef = new Map<string, string>();
      for (const conv of convUpdates.values()) {
        const msgs = loadConversationMessages(this.branchRecords, conv.conversationId);
        const paired = new Set<string>();
        const decls: Array<{ readonly callRef: string; readonly callId: string; readonly name: string; readonly turnId?: string; readonly requestId?: string }> = [];
        for (const msg of msgs) {
          if (msg.role === 'assistant') {
            for (const tc of msg.toolCalls ?? []) {
              callIdByRef.set(tc.callRef, tc.id);
              decls.push({
                callRef: tc.callRef,
                callId: tc.id,
                name: tc.name,
                turnId: msg.turnId,
                requestId: msg.requestId,
              });
            }
          } else if (msg.role === 'tool' && msg.callRef) {
            paired.add(msg.callRef);
          }
        }
        pairedByConv.set(conv.conversationId, paired);
        unpairedDeclByConv.set(conv.conversationId, decls.filter(d => !paired.has(d.callRef)));
      }

      const appendRecoveredReceipt = (
        cid: string,
        callRef: string,
        callId: string,
        name: string,
        content: string,
        isError: boolean,
        turnId: string | undefined,
        requestId: string | undefined,
        parts?: readonly StoredMessagePart[],
      ): void => {
        const paired = pairedByConv.get(cid);
        const latestConv = convUpdates.get(cid);
        if (latestConv === undefined || paired?.has(callRef)) return;
        changes.push(
          messageChange(cid, {
            index: latestConv.messageCount,
            role: 'tool',
            content,
            ...(parts === undefined ? {} : { parts }),
            callRef,
            callId,
            name,
            isError,
            ...(turnId === undefined ? {} : { turnId }),
            ...(requestId === undefined ? {} : { requestId }),
            createdAt: stamp,
          }),
        );
        convUpdates.set(cid, { ...latestConv, messageCount: latestConv.messageCount + 1 });
        paired?.add(callRef);
      };

      const reconstructTerminalReceipt = (call: CallRecord): {
        readonly content: string;
        readonly isError: boolean;
        readonly parts?: readonly StoredMessagePart[];
      } => {
        if (call.receiptContent !== undefined) {
          return {
            content: call.receiptContent,
            isError: call.receiptIsError ?? (call.status === 'failed' || call.status === 'not-executed'),
            ...(call.receiptParts === undefined ? {} : { parts: call.receiptParts }),
          };
        }
        if (call.schedule?.content !== undefined) {
          return {
            content: call.schedule.content,
            isError: call.status === 'failed' || call.status === 'not-executed',
          };
        }
        if (call.status === 'failed' || call.status === 'not-executed') {
          const code = call.error?.code ?? (call.status === 'not-executed' ? 'not-executed' : 'tool-error');
          const msg = call.error?.message ?? `Tool "${call.name}" failed (${code}).`;
          return { content: errorContent(code, msg), isError: true };
        }
        if (call.evidence !== undefined) {
          try {
            const val = evidenceValue(this.artifactsDir, call.evidence);
            return { content: typeof val === 'string' ? val : JSON.stringify(val), isError: false };
          } catch {
            return { content: JSON.stringify({ status: call.status }), isError: false };
          }
        }
        return { content: JSON.stringify({ status: call.status }), isError: false };
      };

      const processedCallRefs = new Set<string>();

      const settleRunningCall = (call: CallRecord, callId: string): void => {
        const cid = call.conversationId;
        if (call.interactionId !== undefined) {
          const inter = interactionState.get(call.interactionId);
          if (inter !== undefined && inter.status === 'pending') {
            // Unexpired HITL interaction survives crash recovery and resumes waiting!
            pendingInteractionConvs.add(cid);
            const bucket = pendingRecoveryByConv.get(cid) ?? [];
            bucket.push({ call, callId, interaction: inter });
            pendingRecoveryByConv.set(cid, bucket);
            return;
          }
          if (inter !== undefined && inter.status === 'expired') {
            let receiptContent: string;
            let isError: boolean;
            if (inter.kind === 'ask_user') {
              const r = inter.timeoutBehavior === 'fail_tool'
                ? askUserFailTimeoutReceipt()
                : askUserTimeoutReceipt();
              receiptContent = r.content;
              isError = r.isError;
            } else {
              receiptContent = approvalTimeoutReceipt();
              isError = true;
            }
            changes.push(
              callChange({
                ...call,
                status: isError ? 'failed' : 'succeeded',
                receiptContent,
                receiptIsError: isError,
                ...(isError ? { error: { code: inter.kind === 'ask_user' ? 'ask-user-timed-out' : 'approval-timed-out' } } : {}),
              }),
            );
            appendRecoveredReceipt(cid, call.callRef, callId, call.name, receiptContent, isError, call.turnId, call.requestId);
            settledCalls += 1;
            return;
          }
          if (inter !== undefined && inter.status === 'resolved') {
            let receiptContent: string;
            let isError: boolean;
            if (inter.kind === 'ask_user') {
              receiptContent = JSON.stringify({
                status: 'answered',
                interactionId: inter.interactionId,
                ...(inter.resolution ?? {}),
              });
              isError = false;
            } else if (inter.resolution?.approved === false) {
              const reason = typeof inter.resolution.reason === 'string' ? inter.resolution.reason : undefined;
              receiptContent = approvalDeniedReceipt(reason);
              isError = true;
            } else {
              receiptContent = errorContent('interrupted-unknown', 'Tool approval resolved before process crash; call was not executed.');
              isError = true;
            }
            changes.push(
              callChange({
                ...call,
                status: isError ? 'failed' : 'succeeded',
                receiptContent,
                receiptIsError: isError,
                ...(isError ? { error: { code: inter.resolution?.approved === false ? 'approval-denied' : 'interrupted-unknown' } } : {}),
              }),
            );
            appendRecoveredReceipt(cid, call.callRef, callId, call.name, receiptContent, isError, call.turnId, call.requestId);
            settledCalls += 1;
            return;
          }
        }

        // Ordinary interrupted running call (never auto-re-executes!)
        const def = this.deps.getSurface().allTools.get(call.name);
        const notStarted = call.dispatchStarted !== true;
        const code = notStarted
          ? 'not-executed'
          : def?.idempotent === true
            ? 'recovered-interrupted'
            : 'interrupted-unknown';
        const status: CallRecord['status'] = notStarted ? 'not-executed' : 'failed';
        const receipt = errorContent(code, `Tool "${call.name}" interrupted by process restart.`);
        changes.push(callChange({ ...call, status, receiptContent: receipt, receiptIsError: true, error: { code } }));
        appendRecoveredReceipt(cid, call.callRef, callId, call.name, receipt, true, call.turnId, call.requestId);
        settledCalls += 1;
      };

      // Pass 4a: Walk EVERY unpaired `assistant.toolCalls` in original declaration order!
      for (const [cid, decls] of unpairedDeclByConv) {
        for (const decl of decls) {
          processedCallRefs.add(decl.callRef);
          const raw = this.branchRecords.get(`call:${decl.callRef}`);
          if (!isJsonObject(raw)) {
            const receipt = errorContent('not-executed', `Tool "${decl.name}" call record missing after restart.`);
            appendRecoveredReceipt(cid, decl.callRef, decl.callId, decl.name, receipt, true, decl.turnId, decl.requestId);
            settledCalls += 1;
            continue;
          }
          const call = parseCall(decl.callRef, raw);
          if (call.status !== 'running') {
            // P0-C: Call already finalized via Commit 2 before Commit 3 PairReceipts ran -> pair exact receipt now!
            const reconstructed = reconstructTerminalReceipt(call);
            appendRecoveredReceipt(
              cid,
              decl.callRef,
              decl.callId,
              call.name,
              reconstructed.content,
              reconstructed.isError,
              call.turnId,
              call.requestId,
              reconstructed.parts,
            );
            settledCalls += 1;
            continue;
          }
          settleRunningCall(call, decl.callId);
        }
      }

      // Pass 4b: Settle any stray `running` call records not covered by an unpaired assistant message.
      for (const [key, raw] of this.branchRecords) {
        if (!key.startsWith('call:') || !isJsonObject(raw)) continue;
        const callRef = key.slice('call:'.length);
        if (processedCallRefs.has(callRef)) continue;
        const call = parseCall(callRef, raw);
        if (call.status !== 'running') continue;
        if (!convUpdates.has(call.conversationId)) continue;
        const callId = callIdByRef.get(callRef) ?? call.schedule?.callId ?? callRef;
        settleRunningCall(call, callId);
      }

      // 5. Conversations left `active` (preserving `paused` untouched!)
      const recoveredConversations: string[] = [];
      for (const [cid, conv] of convUpdates) {
        if (conv.lifecycle === 'active' && !pendingInteractionConvs.has(cid)) {
          const isEphemeral = conv.retention === 'ephemeral';
          const nextConv: ConversationRecord = {
            ...conv,
            lifecycle: isEphemeral ? 'closed' : 'idle',
            activeTurnId: null,
            ...(isEphemeral ? { closedAt: stamp } : {}),
          };
          convUpdates.set(cid, nextConv);
          changes.push(conversationChange(nextConv));
          recoveredConversations.push(cid);

          if (conv.activeTurnId !== null) {
            const turnKeyId = `conv:${cid}:turn:${conv.activeTurnId}`;
            const rawTurn = this.branchRecords.get(turnKeyId);
            if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
              const turn = rawTurn as unknown as TurnRecord;
              changes.push(
                turnChange({
                  ...turn,
                  status: 'failed',
                  error: { code: 'recovered-interrupted' },
                  finishedAt: stamp,
                }),
              );
            }
          }
        } else if (!isDeepStrictEqual(conv, this.registry.peek(cid))) {
          changes.push(conversationChange(conv));
        }
      }

      if (changes.length > 0) {
        this.commitInternal(changes, { safePoint: true });
        for (const conv of convUpdates.values()) {
          this.registry.adoptConversation(conv);
        }
      }

      this.interactionChannel.adoptRecovered(expiry.expiredRecords);
      for (const driver of this.drivers.values()) {
        driver.syncFromRecord();
      }

      const compatible = this.implementationStatus()?.compatible ?? true;
      if (compatible && pendingRecoveryByConv.size > 0) {
        // Re-arm turn drivers for every conversation holding surviving unexpired pending HITL interactions!
        for (const [cid, items] of pendingRecoveryByConv) {
          this.ensureDriver(cid).resumeRecoveredPendingInteractions(items);
        }
      }

      return {
        recoveredConversations,
        settledCalls,
        expiredInteractions: expiry.expiredRecords.length,
        pendingInteractions: this.interactionChannel.pendingCount(),
        settledAttempts: attemptChanges.length,
        compatible,
      };
    });
  }

  /** Explicitly rebind this Session to the server's currently deployed implementation hash (requires quiescent session). */
  async rebind(options: RebindOptions = {}): Promise<ImplementationView> {
    this.requireOpen();
    await this.commitMutex.run(async () => {
      this.requireOpen();
      const work = this.computeOpenWork();
      if (hasOpenWork(work)) {
        throw new ServiceError('session-busy', 409, { openWork: work });
      }
      const surface = this.deps.getSurface();
      for (const profileId of this.collectPersistedProfileIdsAllBranches()) {
        if (!surface.profiles.has(profileId)) {
          throw new ServiceError('profile-not-found', 404, { profileId });
        }
      }
      if (options.expectedCommitSeq !== undefined && options.expectedCommitSeq !== this.journal.seq) {
        throw new ServiceError('stale-branch', 409, {
          expectedCommitSeq: options.expectedCommitSeq,
          actualCommitSeq: this.journal.seq,
        });
      }
      if (options.expectedHash !== undefined && options.expectedHash !== this.currentAvailableHash) {
        throw new ServiceError('implementation-mismatch', 409, {
          expectedHash: options.expectedHash,
          availableHash: this.currentAvailableHash,
        });
      }
      this.commitInternal([{ id: BINDING_KEY, value: bindingRecord(this.currentAvailableHash, now()) }]);
    });
    return this.implementationStatus()!;
  }

  /** Wait until ALL conversations, sidebands, and background compactions in this Session are idle. */
  async whenIdle(): Promise<void> {
    while (true) {
      let waited = false;
      for (const driver of [...this.drivers.values()]) {
        if (driver.isRunning || driver.compaction.isInFlight()) {
          await driver.whenIdle();
          waited = true;
        }
      }
      if (this.inFlightSidebands.size > 0) {
        await new Promise(resolve => setTimeout(resolve, 10));
        waited = true;
      }
      if (!waited) return;
    }
  }

  /** Whether this Session has started or completed closing. */
  get isClosed(): boolean {
    return this.closed;
  }

  /** Cleanly shut down this Session: single-flight drain schedulers, background tasks, compactions & sidebands, close watchers cleanly, then close journal and fire onClose. */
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

  // ==================== Internal Core Plumbing ====================

  private requireOpen(): void {
    if (this.closed) throw new ServiceError('session-closed', 503);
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

  private visibleForAnyBranch(timeline: ReturnType<typeof checkedTimeline>, nodeId: string): ReturnType<typeof visible> {
    for (const branch of timeline.branches.values()) {
      const range = visible(timeline, branch.branchId, nodeId);
      if (range !== null) return range;
    }
    return null;
  }

  private hydrateCurrentBranch(): void {
    const timeline = checkedTimeline(this.journal.records);
    const range = visible(timeline);
    if (range === null || range.seqs === null) {
      this.branchRecords = new Map(this.journal.records);
    } else {
      this.branchRecords = this.journal.snapshot({ seqs: range.seqs });
    }
    this.registry.hydrate(this.branchRecords);
    this.interactionChannel.hydrate(this.branchRecords);
    this.lastPublishedConvState.clear();

    const loadedOverrides = loadSessionOverrides(this.branchRecords);
    this.sessionOverrides = {
      toolGroups: { ...loadedOverrides.toolGroups },
      tools: { ...loadedOverrides.tools },
    };

    // Load frozen skill snapshot if present.
    this.skillSnapshot = loadSkillSnapshot(this.journal.path, this.deps.skillsPath);
  }

  private currentOverridesPair(): SessionOverridesPair {
    return {
      memory: this.memoryOverrides,
      session: this.sessionOverrides,
    };
  }

  private collectPersistedProfileIdsAllBranches(): Set<string> {
    const profileIds = new Set<string>();
    for (const conv of this.registry.all()) {
      profileIds.add(conv.profileKey);
    }
    for (const key of this.journal.records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      for (const ver of this.journal.versions(key)) {
        if (!isJsonObject(ver.value)) continue;
        profileIds.add(parseConversationRecord(cid, ver.value).profileKey);
      }
    }
    return profileIds;
  }

  private collectReferencedModelsAllBranches(): Array<{
    readonly conversationId: string;
    readonly profileKey: string;
    readonly model: string;
  }> {
    const seen = new Set<string>();
    const out: Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }> = [];
    const add = (conversationId: string, profileKey: string, model: string): void => {
      const k = `${conversationId}\0${profileKey}\0${model}`;
      if (!seen.has(k)) {
        seen.add(k);
        out.push({ conversationId, profileKey, model });
      }
    };

    // 1. Every historical & live version of every `conversation:*` record across ALL branches.
    for (const key of this.journal.records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      for (const ver of this.journal.versions(key)) {
        if (!isJsonObject(ver.value)) continue;
        const rec = parseConversationRecord(cid, ver.value);
        add(cid, rec.profileKey, rec.activeBinding.model);
      }
    }

    // 2. Every `queued` `PendingDirectiveRecord` across current branch and every timeline branch head.
    const scanQueuedDirectives = (snap: ReadonlyMap<string, unknown>): void => {
      for (const [key, raw] of snap) {
        if (!key.includes(':pending-directive:') || !isJsonObject(raw) || raw.status !== 'queued') continue;
        const rec = raw as unknown as PendingDirectiveRecord;
        const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
        const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
          ? convRaw.profileKey
          : this.registry.peek(rec.conversationId)?.profileKey;
        if (profileKey !== undefined && typeof rec.nextBinding?.model === 'string') {
          add(rec.conversationId, profileKey, rec.nextBinding.model);
        }
      }
    };

    scanQueuedDirectives(this.branchRecords);
    const timeline = checkedTimeline(this.journal.records);
    for (const branch of timeline.branches.values()) {
      const range = visible(timeline, branch.branchId);
      if (range === null) continue;
      const snap = range.seqs === null
        ? this.journal.records
        : this.journal.snapshot({ seqs: range.seqs });
      scanQueuedDirectives(snap);
    }

    return out;
  }

  private captureConversationToolWatchStates(): Map<string, ConversationToolWatchSnapshot> {
    const surface = this.deps.getSurface();
    const overrides = this.currentOverridesPair();
    const out = new Map<string, ConversationToolWatchSnapshot>();
    for (const conv of this.registry.all()) {
      const profile = surface.profiles.get(conv.profileKey);
      if (profile === undefined) continue;
      const admitted = deriveAdmittedDeferredTools(
        this.branchRecords,
        conv.conversationId,
        id => this.journal.firstCommitSeq(id),
      );
      const resolved = resolveConversationToolStates({
        conversation: conv,
        profile,
        surface,
        overrides,
        admittedOrdered: admitted,
      });
      out.set(conv.conversationId, {
        poolGroups: resolved.poolGroupStates,
        availableTools: resolved.effectiveAvailableTools,
      });
    }
    return out;
  }

  private emitToolsChangedDiff(
    before: ReadonlyMap<string, ConversationToolWatchSnapshot>,
    generation: number,
  ): void {
    if (this.watchers.size === 0) return;
    const after = this.captureConversationToolWatchStates();
    const cids = new Set<string>([...before.keys(), ...after.keys()]);
    const sortedCids = [...cids].sort(asciiCompare);

    for (const cid of sortedCids) {
      const prev = before.get(cid) ?? { poolGroups: new Map<string, boolean>(), availableTools: new Set<string>() };
      const curr = after.get(cid) ?? { poolGroups: new Map<string, boolean>(), availableTools: new Set<string>() };

      const addedGroups: string[] = [];
      const removedGroups: string[] = [];
      const disabledGroups: string[] = [];
      const enabledGroups: string[] = [];
      for (const [gid, enabled] of curr.poolGroups) {
        if (!prev.poolGroups.has(gid)) {
          addedGroups.push(gid);
        } else {
          const prevEnabled = prev.poolGroups.get(gid)!;
          if (prevEnabled && !enabled) disabledGroups.push(gid);
          else if (!prevEnabled && enabled) enabledGroups.push(gid);
        }
      }
      for (const gid of prev.poolGroups.keys()) {
        if (!curr.poolGroups.has(gid)) {
          removedGroups.push(gid);
        }
      }

      const addedTools: string[] = [];
      const removedTools: string[] = [];
      for (const name of curr.availableTools) {
        if (!prev.availableTools.has(name)) addedTools.push(name);
      }
      for (const name of prev.availableTools) {
        if (!curr.availableTools.has(name)) removedTools.push(name);
      }

      addedGroups.sort(asciiCompare);
      removedGroups.sort(asciiCompare);
      disabledGroups.sort(asciiCompare);
      enabledGroups.sort(asciiCompare);
      addedTools.sort(asciiCompare);
      removedTools.sort(asciiCompare);

      if (
        addedGroups.length === 0
        && removedGroups.length === 0
        && disabledGroups.length === 0
        && enabledGroups.length === 0
        && addedTools.length === 0
        && removedTools.length === 0
      ) {
        continue;
      }

      for (const watcher of [...this.watchers]) {
        if (watcher.conversationId === undefined || watcher.conversationId === cid) {
          try {
            watcher.push({
              type: 'tools_changed',
              conversationId: cid,
              generation,
              overridesRev: this.overridesRev,
              addedGroups,
              removedGroups,
              disabledGroups,
              enabledGroups,
              addedTools,
              removedTools,
            });
          } catch {
            // Isolate observer errors.
          }
        }
      }
    }
  }

  private implementationStatus(): ImplementationView | null {
    const raw = this.journal.records.get(BINDING_KEY);
    if (raw === undefined) return null;
    const binding: BindingRecord = checkedBinding(raw);
    return {
      boundHash: binding.boundHash,
      availableHash: this.currentAvailableHash,
      compatible: binding.boundHash === this.currentAvailableHash,
    };
  }

  private computeOpenWork(): OpenWork {
    let activeConversations = 0;
    let queuedInputs = 0;
    let pendingBackfills = 0;
    for (const conv of this.registry.all()) {
      if (conv.lifecycle === 'active') activeConversations += 1;
      pendingBackfills += conv.stagedBackfills.length;
      const driverQueued = this.drivers.get(conv.conversationId)?.queuedCount ?? 0;
      const durableQueued = loadQueuedPendingDirectives(this.branchRecords, conv.conversationId).length;
      queuedInputs += Math.max(driverQueued, durableQueued);
    }
    queuedInputs += countQueuedInbox(this.branchRecords);
    let unpairedCalls = 0;
    for (const [key, value] of this.branchRecords) {
      if (key.startsWith('call:') && isJsonObject(value) && value.status === 'running') unpairedCalls += 1;
    }
    let inFlightCompactions = 0;
    for (const driver of this.drivers.values()) {
      if (driver.compaction.isInFlight()) inFlightCompactions += 1;
    }
    return {
      activeConversations,
      unpairedCalls,
      queuedInputs,
      pendingInteractions: this.interactionChannel.pendingCount(),
      inFlightSidebands: this.inFlightSidebands.size + inFlightCompactions,
      pendingBackfills,
      closing: this.closed,
    };
  }

  private activeCompactionViewOf(cid: string): CompactionViewRecord | null {
    return resolveEffectiveCompactionView(
      this.branchRecords,
      cid,
      this.journal.seq,
      id => this.journal.firstCommitSeq(id),
    );
  }

  private allCompactionViewsOf(cid: string): CompactionViewRecord[] {
    const prefix = compactionViewPrefixFor(cid);
    const out: CompactionViewRecord[] = [];
    for (const [key, value] of this.branchRecords) {
      if (key.startsWith(prefix) && isJsonObject(value)) {
        out.push(value as unknown as CompactionViewRecord);
      }
    }
    out.sort((a, b) => b.coveredThroughSeq - a.coveredThroughSeq);
    return out;
  }

  private commitInternal(changes: readonly Change[], options?: { readonly safePoint?: boolean }): number {
    if (this.closed) throw new ServiceError('session-closed', 503);
    const decorated = decorateTimeline(
      this.journal.records,
      this.branchRecords,
      this.journal.seq + 1,
      changes,
      options?.safePoint ? 'quiescent-turn' : undefined,
    );
    let seq = this.journal.seq;
    this.observations.append(decorated.changes, batch => {
      seq = this.journal.append(batch);
    });
    for (const change of decorated.changes) {
      this.branchRecords.set(change.id, clone(change.value));
    }
    this.observations.settle(decorated.changes, this.branchRecords);
    this.publishWatchEvents(seq, decorated.changes);
    return seq;
  }

  private collectTouchedConversationIds(changes: readonly Change[]): {
    readonly touchedCids: Set<string>;
    readonly touchedSessionWide: boolean;
  } {
    const touchedCids = new Set<string>();
    let touchedSessionWide = false;
    for (const change of changes) {
      const id = change.id;
      if (id === SESSION_META_KEY || id === BINDING_KEY || id === SESSION_OVERRIDES_KEY) {
        touchedSessionWide = true;
        continue;
      }
      if (id.startsWith(CONVERSATION_PREFIX)) {
        touchedCids.add(id.slice(CONVERSATION_PREFIX.length));
        continue;
      }
      if (id.startsWith(CONV_PREFIX)) {
        const rest = id.slice(CONV_PREFIX.length);
        const colon = rest.indexOf(':');
        if (colon > 0) touchedCids.add(rest.slice(0, colon));
        continue;
      }
      if (id.startsWith(SIDEBAND_PREFIX)) {
        const rest = id.slice(SIDEBAND_PREFIX.length);
        const colon = rest.indexOf(':');
        if (colon > 0) touchedCids.add(rest.slice(0, colon));
        continue;
      }
      if (id.startsWith('directive:') || id.startsWith('post-event:')) {
        const rest = id.slice(id.indexOf(':') + 1);
        const colon = rest.indexOf(':');
        if (colon > 0) touchedCids.add(rest.slice(0, colon));
        continue;
      }
      if (id.startsWith('call:') && isJsonObject(change.value) && typeof change.value.conversationId === 'string') {
        touchedCids.add(change.value.conversationId);
        continue;
      }
      if (id.startsWith(INTERACTION_PREFIX) && isJsonObject(change.value) && typeof change.value.conversationId === 'string') {
        touchedCids.add(change.value.conversationId);
        continue;
      }
      if (id.startsWith('request:') && isJsonObject(change.value) && isJsonObject(change.value.owner)
        && typeof change.value.owner.conversationId === 'string') {
        touchedCids.add(change.value.owner.conversationId);
        continue;
      }
      if (id.startsWith('attempt:')) {
        const rest = id.slice('attempt:'.length);
        const lastColon = rest.lastIndexOf(':');
        const reqRef = lastColon > 0 ? rest.slice(0, lastColon) : rest;
        const req = this.branchRecords.get(`request:${reqRef}`);
        if (isJsonObject(req) && isJsonObject(req.owner) && typeof req.owner.conversationId === 'string') {
          touchedCids.add(req.owner.conversationId);
        }
      }
    }
    return { touchedCids, touchedSessionWide };
  }

  private effectivePhaseOf(cid: string, rec: ConversationRecord): ReActPhase {
    if (rec.lifecycle === 'closed') return 'Closed';
    if (rec.lifecycle === 'paused') return 'Paused';
    if (rec.lifecycle === 'idle') return 'Idle';
    const livePhase = this.drivers.get(cid)?.phase;
    if (livePhase === undefined || livePhase === 'Idle' || livePhase === 'Paused' || livePhase === 'Closed') {
      return 'Sampling';
    }
    return livePhase;
  }

  private publishWatchEvents(seq: number, changes: readonly Change[]): void {
    if (this.watchers.size === 0) return;
    const changedIds = changes.map(c => c.id);
    const { touchedCids, touchedSessionWide } = this.collectTouchedConversationIds(changes);

    // Compute deduplicated `conversation_state` transitions for touched conversations.
    const stateEvents: Array<{
      readonly type: 'conversation_state';
      readonly commitSeq: number;
      readonly conversationId: string;
      readonly lifecycle: ConversationRecord['lifecycle'];
      readonly phase: ReActPhase;
      readonly pauseReason?: PauseReason;
      readonly pauseNote?: string;
      readonly activeTurnId: string | null;
    }> = [];
    for (const cid of touchedCids) {
      const rawConv = this.branchRecords.get(`${CONVERSATION_PREFIX}${cid}`);
      if (rawConv === undefined) continue;
      const rec = parseConversationRecord(cid, rawConv);
      const phase = this.effectivePhaseOf(cid, rec);
      const stateKey = JSON.stringify([rec.lifecycle, phase, rec.pauseReason ?? null, rec.pauseNote ?? null, rec.activeTurnId]);
      if (this.lastPublishedConvState.get(cid) !== stateKey) {
        this.lastPublishedConvState.set(cid, stateKey);
        stateEvents.push({
          type: 'conversation_state',
          commitSeq: seq,
          conversationId: cid,
          lifecycle: rec.lifecycle,
          phase,
          ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
          ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
          activeTurnId: rec.activeTurnId,
        });
      }
    }

    for (const watcher of [...this.watchers]) {
      try {
        const matchesCid = (cid: string): boolean =>
          watcher.conversationId === undefined || watcher.conversationId === cid;

        if (watcher.conversationId === undefined || touchedSessionWide || touchedCids.has(watcher.conversationId)) {
          const view = this.activity(watcher.conversationId);
          watcher.push({ ...view, type: 'activity' });
        }

        for (const change of changes) {
          const turnMeta = parseTurnKey(change.id);
          if (turnMeta === null || !isJsonObject(change.value)) continue;
          const turn = change.value as unknown as TurnRecord;
          if (!matchesCid(turn.conversationId)) continue;
          if (turn.status === 'running') {
            watcher.push({
              type: 'turn_started',
              commitSeq: seq,
              conversationId: turn.conversationId,
              turnId: turn.turnId,
              requestId: turn.requestId,
              branchId: turn.branchId,
            });
          } else if (turn.status === 'completed') {
            watcher.push({
              type: 'turn_completed',
              commitSeq: seq,
              conversationId: turn.conversationId,
              turnId: turn.turnId,
              requestId: turn.requestId,
              branchId: turn.branchId,
              output: turn.output,
              ...(turn.outputKind === undefined ? {} : { outputKind: turn.outputKind }),
            });
          } else if (turn.status === 'failed') {
            watcher.push({
              type: 'turn_failed',
              commitSeq: seq,
              conversationId: turn.conversationId,
              turnId: turn.turnId,
              requestId: turn.requestId,
              branchId: turn.branchId,
              code: turn.error?.code ?? 'internal-error',
              ...(turn.error?.details === undefined ? {} : { details: turn.error.details }),
            });
          } else if (turn.status === 'cancelled') {
            watcher.push({
              type: 'turn_cancelled',
              commitSeq: seq,
              conversationId: turn.conversationId,
              turnId: turn.turnId,
              requestId: turn.requestId,
              branchId: turn.branchId,
            });
          }
        }

        for (const st of stateEvents) {
          if (matchesCid(st.conversationId)) watcher.push(st);
        }

        for (const toolEvent of extractToolEvents(this.branchRecords, seq, changedIds, watcher.conversationId)) {
          watcher.push(toolEvent);
        }

        for (const change of changes) {
          if (!change.id.startsWith(INTERACTION_PREFIX)) continue;
          const inter = parseInteraction(change.id.slice(INTERACTION_PREFIX.length), change.value);
          if (matchesCid(inter.conversationId)) {
            watcher.push({
              type: 'interaction',
              commitSeq: seq,
              conversationId: inter.conversationId,
              interaction: inter,
            });
          }
        }

        for (const change of changes) {
          const boardMeta = parseTaskBoardKey(change.id);
          if (boardMeta === null) continue;
          const board = parseTaskBoardRecord(boardMeta.conversationId, change.value);
          if (matchesCid(board.conversationId)) {
            watcher.push({
              type: 'task_board',
              commitSeq: seq,
              conversationId: board.conversationId,
              rev: board.rev,
              activeHeadline: board.activeHeadline,
              summary: board.summary,
              items: board.items,
            });
          }
        }
      } catch {
        // Never allow observer errors to break durable commits.
      }
    }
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
      getSkillSnapshot: () => this.skillSnapshot.bodies,
      getOverrides: () => this.currentOverridesPair(),
      acquireToolLease: def => this.deps.retirementTracker.acquire(def),
      skillDisclosure: hits => chooseSkillDisclosure(this.skillSnapshot.entries, this.skillSnapshot.catalogBudgetTokens, hits),
      hasTreePeers: () => this.registry.hasTreePeers(conversationId),
      getConversation: cid => this.registry.get(cid ?? conversationId),
      currentSeq: () => this.journal.seq,
      getSessionMeta: () => this.registry.meta,
      getActiveCompactionView: cid => this.activeCompactionViewOf(cid),
      getAllCompactionViews: cid => this.allCompactionViewsOf(cid),
      getSessionTotalTokens: () => cumulativeSessionTokens(this.branchRecords),
      resolveSecret: async provider => await this.deps.resolveCredential(provider.auth.credentialRef),
      commitChanges: (changes, opts) => this.commitInternal(changes, opts),
      runWithCommitLock: fn => this.commitMutex.run(fn),
      adoptConversation: rec => this.registry.adoptConversation(rec),
      adoptMeta: meta => this.registry.adoptMeta(meta),
      activeChildIds: cid => this.registry.activeChildIds(cid),
      isDescendant: (anc, tgt) => this.registry.isDescendant(anc, tgt),
      spawnChild: (parentId, turnId, callRef, args, signal) => this.spawnChildConversation(parentId, turnId, callRef, args, signal),
      runPeerSideband: (targetId, spec) => this.runSidebandOn(targetId, spec),
      wakePeer: (targetId, mode) => this.wakePeerConversation(targetId, mode),
      cancelSubtree: targetId => this.cancelConversationSubtree(targetId, true),
      resolveObserveTargets: (callerId, requested) =>
        requested !== undefined && requested.length > 0 ? [...requested] : this.registry.childIds(callerId),
      snapshotObserveItem: (callerId, cid) => this.buildObserveItem(callerId, cid),
      createSidebandPort: cid => this.createSidebandPort(cid),
      onObservation: (reqRef, num, obs, turnId) => {
        this.observations.register(reqRef, num, obs);
        obs.bindPreview(reqRef, num, () => {
          const delta = obs.lastDelta;
          if (delta === null || this.watchers.size === 0) return;
          for (const watcher of [...this.watchers]) {
            if (watcher.conversationId === undefined || watcher.conversationId === conversationId) {
              try {
                watcher.push({
                  type: 'delta',
                  conversationId,
                  turnId,
                  requestRef: delta.requestRef,
                  attempt: delta.attempt,
                  kind: delta.kind,
                  blockIndex: delta.blockIndex,
                  text: delta.text,
                  sequence: delta.sequence,
                });
              } catch { /* isolate observer */ }
            }
          }
        });
      },
      onToolProgress: (turnId, callRef, name, summary) => {
        if (this.watchers.size === 0) return;
        for (const watcher of [...this.watchers]) {
          if (watcher.conversationId === undefined || watcher.conversationId === conversationId) {
            try {
              watcher.push({
                type: 'tool_progress',
                conversationId,
                turnId,
                callRef,
                name,
                summary,
              });
            } catch { /* isolate observer */ }
          }
        }
      },
      onCompactionEvent: ev => {
        if (this.watchers.size === 0) return;
        for (const watcher of [...this.watchers]) {
          if (watcher.conversationId === undefined || watcher.conversationId === ev.conversationId) {
            try {
              if (ev.type === 'compaction_started') {
                watcher.push({
                  type: 'compaction_started',
                  conversationId: ev.conversationId,
                  trigger: ev.trigger,
                  snapshotSeq: ev.snapshotSeq,
                  ...(ev.focus === undefined ? {} : { focus: ev.focus }),
                });
              } else {
                watcher.push({
                  type: 'compaction_settled',
                  conversationId: ev.conversationId,
                  trigger: ev.trigger,
                  compacted: ev.compacted,
                  status: ev.status,
                  ...(ev.commitSeq === undefined ? {} : { commitSeq: ev.commitSeq }),
                  ...(ev.viewId === undefined ? {} : { viewId: ev.viewId }),
                  ...(ev.coveredThroughSeq === undefined ? {} : { coveredThroughSeq: ev.coveredThroughSeq }),
                  ...(ev.beforeTokens === undefined ? {} : { beforeTokens: ev.beforeTokens }),
                  ...(ev.afterTokens === undefined ? {} : { afterTokens: ev.afterTokens }),
                  ...(ev.reason === undefined ? {} : { reason: ev.reason }),
                });
              }
            } catch { /* isolate observer */ }
          }
        }
      },
      onStateChanged: () => this.registry.waitGraph.notify(conversationId),
    });

    this.drivers.set(conversationId, driver);
    return driver;
  }

  private ensureHandle(conversationId: string): ConversationHandle {
    let handle = this.handles.get(conversationId);
    if (handle !== undefined) return handle;
    const toBehaviors = (input: string | readonly DirectiveBehavior[]): readonly DirectiveBehavior[] =>
      typeof input === 'string' ? [{ type: 'message', content: input }] : input;

    handle = {
      id: conversationId,
      record: () => {
        this.requireOpen();
        const rec = this.registry.get(conversationId);
        if (rec === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        return rec;
      },
      phase: () => {
        this.requireOpen();
        return this.ensureDriver(conversationId).phase;
      },
      directive: (control, behaviors, options) => this.executeDirective(conversationId, control, behaviors, options),
      followUp: (input, options) => this.executeDirective(conversationId, 'followUp', toBehaviors(input), options),
      steer: (input, options) => this.executeDirective(conversationId, 'steer', toBehaviors(input), options),
      interrupt: (behaviors, options) => this.executeDirective(conversationId, 'interrupt', behaviors ?? [], options),
      cancel: options => this.executeDirective(conversationId, 'cancel', [], options),
      postEvent: options => this.executePostEvent(conversationId, options),
      sideband: spec => this.runSidebandOn(conversationId, spec),
      probe: options => runConversationProbe(this.createSidebandPort(conversationId), options),
      compact: options => this.ensureDriver(conversationId).compactNow(options),
      messages: options => this.messages({ conversationId, ...options }),
      rawMessages: () => {
        this.requireOpen();
        return loadConversationMessages(this.branchRecords, conversationId);
      },
      turns: () => this.turns(conversationId),
      activity: () => this.activity(conversationId),
      taskBoard: () => this.taskBoard(conversationId),
      contextBudget: () => {
        this.requireOpen();
        return this.ensureDriver(conversationId).currentContextBudget();
      },
      context: () => this.context(conversationId),
      listTools: filter => this.listTools(conversationId, filter),
      activeCompactionView: () => {
        this.requireOpen();
        return this.activeCompactionViewOf(conversationId);
      },
      whenIdle: () => this.ensureDriver(conversationId).whenIdle(),
      resume: () => this.resume(conversationId),
    };
    this.handles.set(conversationId, handle);
    return handle;
  }

  private async executeDirective(
    conversationId: string,
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: DirectiveOptions,
  ): Promise<DirectiveResult> {
    this.requireOpen();
    const requestId = options?.requestId ?? newRef();

    // Stage 1: Commutative slot reduction & control constraints (zero side effects!)
    const reduced = reduceBehaviorSet(behaviors);
    validateDirectiveControl(control, reduced, options);

    const closeConv = options?.closeConversation === true;
    const reclaimQueued = options?.reclaimQueuedInputs ?? (control === 'cancel');
    const cancelRunningTools = options?.cancelRunningTools ?? (control === 'cancel');
    const cascadeChildren = options?.cascadeChildren ?? (control === 'cancel');
    const discardUncommittedDraft = options?.discardUncommittedDraft ?? false;

    const fingerprint = canonicalJson({
      control,
      reduced,
      closeConversation: closeConv,
      reclaimQueuedInputs: reclaimQueued,
      cancelRunningTools,
      cascadeChildren,
      discardUncommittedDraft,
    });
    const idemKey = `directive:${conversationId}:${requestId}`;

    // Single-flight deduplication for concurrent identical requestIds (P0-8).
    const activeInFlight = this.inFlightDirectives.get(idemKey);
    if (activeInFlight !== undefined) {
      if (activeInFlight.fingerprint !== fingerprint) {
        throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
      }
      const res = await activeInFlight.promise;
      return { ...res, replayed: true };
    }

    const workPromise = (async (): Promise<DirectiveResult> => {
      if (control === 'cancel') {
        // Stage 2 (cancel): atomic preflight + idempotency check under lock.
        const cancelPre = await this.commitMutex.run(async () => {
          this.requireOpen();
          const existing = this.branchRecords.get(idemKey);
          if (isJsonObject(existing)) {
            if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
              return { replayed: true as const, result: clone(existing.result) as DirectiveResult };
            }
            throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
          }
          // Universal `cancel` remains available even when `compatible === false` (P2-2 / Layer 1 spec:35)
          // so drifted sessions with active HITL can always be cancelled and then rebound!
          const conv = this.registry.peek(conversationId);
          if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
          if (conv.lifecycle === 'closed') throw new ServiceError('conversation-closed', 409, { conversationId });
          if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
            throw new ServiceError('stale-branch', 409, {
              expected: conv.activeBranchId,
              actual: options.branchId,
            });
          }
          return { replayed: false as const };
        });
        if (cancelPre.replayed) {
          return { ...cancelPre.result, replayed: true };
        }

        // Cancel strict descendants bottom-up when `cascadeChildren` is enabled (default true).
        if (cascadeChildren) {
          const descendants = this.registry.subtreeIds(conversationId).filter(id => id !== conversationId).reverse();
          for (const cid of descendants) {
            await this.ensureDriver(cid).submitCancel(newRef(), true, undefined, true);
          }
        }

        // Cancel target conversation AND persist directive idempotency record in ONE atomic commit batch!
        let capturedOutcome: DirectiveResult | null = null;
        await this.ensureDriver(conversationId).submitCancel(
          requestId,
          closeConv,
          nextConv => {
            const res: DirectiveResult = {
              control,
              conversationId,
              requestId,
              branchId: nextConv.activeBranchId,
              accepted: true,
              lifecycle: nextConv.lifecycle,
              binding: nextConv.activeBinding,
            };
            capturedOutcome = res;
            return [{
              id: idemKey,
              value: { requestId, control, fingerprint, result: res, createdAt: now() },
            }];
          },
          reclaimQueued,
        );
        if (capturedOutcome !== null) return capturedOutcome;
        const latest = this.registry.get(conversationId)!;
        return {
          control,
          conversationId,
          requestId,
          branchId: latest.activeBranchId,
          accepted: true,
          lifecycle: latest.lifecycle,
          binding: latest.activeBinding,
        };
      }

      // Stage 2 + 3 (`followUp` / `steer` / `interrupt`): ONE single commitMutex acquisition & ONE atomic batch!
      return await this.commitMutex.run(async () => {
        this.requireOpen();
        const existing = this.branchRecords.get(idemKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            // P0-A: If a durably queued directive survived SIGKILL and has not yet been drained,
            // replaying the identical requestId while the conversation is idle wakes it cleanly!
            const pendingRec = this.branchRecords.get(pendingDirectiveKey(conversationId, requestId));
            const convRec = this.registry.peek(conversationId);
            if (isJsonObject(pendingRec) && pendingRec.status === 'queued' && convRec?.lifecycle === 'idle'
              && (this.implementationStatus()?.compatible ?? true)) {
              this.ensureDriver(conversationId).wakeForPendingWork('queued');
            }
            return { ...(clone(existing.result) as DirectiveResult), replayed: true };
          }
          throw new ServiceError('request-id-conflict', 409, { requestId, conversationId });
        }

        this.requireCompatible();

        const conv = this.registry.peek(conversationId);
        if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
        if (conv.lifecycle === 'closed') throw new ServiceError('conversation-closed', 409, { conversationId });
        if (options?.branchId !== undefined && options.branchId !== conv.activeBranchId) {
          throw new ServiceError('stale-branch', 409, {
            expected: conv.activeBranchId,
            actual: options.branchId,
          });
        }

        const existingDriver = this.drivers.get(conversationId);
        const surface = (control === 'steer' || control === 'interrupt') && existingDriver !== undefined
          ? existingDriver.effectiveTurnSurface()
          : this.deps.getSurface();
        const profile = surface.profiles.get(conv.profileKey);
        if (profile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

        const availableSkills = Object.keys(this.skillSnapshot.bodies).length === 0
          ? undefined
          : new Set(Object.keys(this.skillSnapshot.bodies));
        const checked = preflightDirectiveBinding({
          conversation: conv,
          profile,
          reduced,
          catalog: surface.modelCatalog,
          surface,
          availableSkillIds: availableSkills,
        });

        const persistedReduced = materializeDirectiveMessageParts(reduced, this.artifactsDir);
        const driver = this.ensureDriver(conversationId);
        const pendingItem = {
          requestId,
          control,
          reduced: persistedReduced,
          nextBinding: checked.nextBinding,
          nextMaxSessionTokens: checked.nextMaxSessionTokens,
          closeConversation: closeConv,
          reclaimQueuedInputs: reclaimQueued,
          cancelRunningTools,
          discardUncommittedDraft,
        };

        let outcome: DirectiveResult | null = null;
        const buildIdemChanges = (applied: {
          turnId?: string;
          lifecycle: ConversationRecord['lifecycle'];
          pauseReason?: PauseReason;
        }): readonly Change[] => {
          const res: DirectiveResult = {
            control,
            conversationId,
            requestId,
            branchId: conv.activeBranchId,
            accepted: true,
            ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
            lifecycle: applied.lifecycle,
            ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
            binding: checked.nextBinding,
          };
          outcome = res;
          return [{
            id: idemKey,
            value: { requestId, control, fingerprint, result: res, createdAt: now() },
          }];
        };

        const applied: {
          turnId?: string;
          lifecycle: ConversationRecord['lifecycle'];
          pauseReason?: PauseReason;
        } = control === 'followUp'
          ? driver.submitFollowUp(pendingItem, buildIdemChanges)
          : control === 'steer'
            ? driver.submitSteer(pendingItem, buildIdemChanges)
            : driver.submitInterrupt(pendingItem, buildIdemChanges);

        if (outcome !== null) return outcome;
        return {
          control,
          conversationId,
          requestId,
          branchId: conv.activeBranchId,
          accepted: true,
          ...(applied.turnId === undefined ? {} : { turnId: applied.turnId }),
          lifecycle: applied.lifecycle,
          ...(applied.pauseReason === undefined ? {} : { pauseReason: applied.pauseReason }),
          binding: checked.nextBinding,
        };
      });
    })();

    this.inFlightDirectives.set(idemKey, { fingerprint, promise: workPromise });
    try {
      return await workPromise;
    } finally {
      if (this.inFlightDirectives.get(idemKey)?.promise === workPromise) {
        this.inFlightDirectives.delete(idemKey);
      }
    }
  }

  private async executePostEvent(
    conversationId: string,
    options: PostEventOptions,
  ): Promise<PostEventResult> {
    this.requireOpen();
    const validated = validatePostEventInput(options);
    const fingerprint = canonicalJson({
      source: validated.source,
      content: validated.content,
      data: validated.data ?? null,
      artifactRefs: validated.artifactRefs ?? null,
      coalesceKey: validated.coalesceKey ?? null,
      wake: validated.wake,
    });
    const idemKey = validated.requestId === undefined
      ? undefined
      : `post-event:${conversationId}:${validated.requestId}`;

    if (idemKey !== undefined) {
      const inFlight = this.inFlightPostEvents.get(idemKey);
      if (inFlight !== undefined) {
        if (inFlight.fingerprint !== fingerprint) {
          throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
        }
        const res = await inFlight.promise;
        return { ...res, replayed: true };
      }
    }

    const workPromise = this.commitMutex.run(async (): Promise<PostEventResult> => {
      this.requireOpen();
      if (idemKey !== undefined) {
        const existing = this.branchRecords.get(idemKey);
        if (isJsonObject(existing)) {
          if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
            return { ...(clone(existing.result) as PostEventResult), replayed: true };
          }
          throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
        }
      }

      const conv = this.registry.peek(conversationId);
      if (conv === undefined) {
        throw new ServiceError('conversation-not-found', 404, { conversationId });
      }
      if (conv.lifecycle === 'closed') {
        throw new ServiceError('target-closed', 409, { conversationId });
      }
      this.requireCompatible();
      assertSessionArtifactRefsReachable(this.branchRecords, validated.artifactRefs);

      const hasPendingAskUser = this.interactionChannel
        .listPending({ conversationId })
        .some(item => item.kind === 'ask_user');
      const isProtectedHumanWait = conv.lifecycle === 'paused' || hasPendingAskUser;
      const driver = this.ensureDriver(conversationId);

      const stamp = now();
      const prepared = prepareHostPostEvent(this.branchRecords, conversationId, validated, stamp);
      const effectiveWake = prepared.record.wake ?? validated.wake;
      const predictedSeq = this.journal.seq + 1;

      if (conv.lifecycle === 'idle' && !driver.isRunning && !isProtectedHumanWait && effectiveWake === 'always') {
        let capturedResult: PostEventResult | null = null;
        const turnRequestId = validated.requestId ?? newRef();
        const wokenTurnId = driver.wakeForPendingWork('inbox', {
          requestId: turnRequestId,
          buildExtraChanges: turnId => {
            const res: PostEventResult = {
              conversationId,
              messageId: prepared.record.messageId,
              status: 'woken',
              delivery: 'woke_idle_turn',
              woke: true,
              coalesced: prepared.coalesced,
              coalesceCount: prepared.coalesceCount,
              commitSeq: predictedSeq,
              replayed: false,
              ...(validated.requestId === undefined ? {} : { requestId: validated.requestId }),
              turnId,
            };
            capturedResult = res;
            const extra: Change[] = [inboxChange(prepared.record)];
            if (idemKey !== undefined) {
              extra.push({
                id: idemKey,
                value: { requestId: validated.requestId, fingerprint, result: res, createdAt: stamp },
              });
            }
            return extra;
          },
        });
        if (capturedResult !== null) return capturedResult;
        return {
          conversationId,
          messageId: prepared.record.messageId,
          status: 'woken',
          delivery: 'woke_idle_turn',
          woke: true,
          coalesced: prepared.coalesced,
          coalesceCount: prepared.coalesceCount,
          commitSeq: this.journal.seq,
          replayed: false,
          ...(validated.requestId === undefined ? {} : { requestId: validated.requestId }),
          ...(wokenTurnId === null ? {} : { turnId: wokenTurnId }),
        };
      }

      const delivery: PostEventDelivery = conv.lifecycle === 'paused'
        ? 'queued_paused'
        : conv.lifecycle === 'idle' && !driver.isRunning
          ? 'queued_idle'
          : 'queued_active_turn';
      const woke = delivery === 'queued_active_turn' && !isProtectedHumanWait && effectiveWake !== 'never';
      const result: PostEventResult = {
        conversationId,
        messageId: prepared.record.messageId,
        status: woke ? 'woken' : 'queued',
        delivery,
        woke,
        coalesced: prepared.coalesced,
        coalesceCount: prepared.coalesceCount,
        commitSeq: predictedSeq,
        replayed: false,
        ...(validated.requestId === undefined ? {} : { requestId: validated.requestId }),
      };

      const changes: Change[] = [inboxChange(prepared.record)];
      if (idemKey !== undefined) {
        changes.push({
          id: idemKey,
          value: { requestId: validated.requestId, fingerprint, result, createdAt: stamp },
        });
      }
      this.commitInternal(changes);

      if (woke) {
        driver.notifyBoundary();
        this.registry.waitGraph.notify(conversationId);
      }

      return result;
    });

    if (idemKey === undefined) {
      return await workPromise;
    }
    this.inFlightPostEvents.set(idemKey, { fingerprint, promise: workPromise });
    try {
      return await workPromise;
    } finally {
      if (this.inFlightPostEvents.get(idemKey)?.promise === workPromise) {
        this.inFlightPostEvents.delete(idemKey);
      }
    }
  }

  private async spawnChildConversation(
    parentId: string,
    turnId: string,
    callRef: string,
    args: SpawnArguments,
    signal: AbortSignal,
  ): Promise<{ conversation: ConversationRecord; turnId: string }> {
    const childConversationId = args.conversationId ?? `conv_${newRef().slice(0, 12)}`;

    let reservationReleased = false;
    const releaseReservation = (): void => {
      if (reservationReleased) return;
      reservationReleased = true;
      this.pendingSpawnIds.delete(childConversationId);
      this.pendingSpawnProfiles.delete(childConversationId);
      const cur = this.pendingSpawnCountsByParent.get(parentId) ?? 0;
      if (cur <= 1) this.pendingSpawnCountsByParent.delete(parentId);
      else this.pendingSpawnCountsByParent.set(parentId, cur - 1);
    };

    // Pre-validate topology & delegation invariants AND reserve ID/slot under lock BEFORE running external `resolveSpawnMetadata`!
    const parentSnapshot = await this.commitMutex.run(async () => {
      this.requireOpen();
      if (signal.aborted) {
        throw new ServiceError('cancelled');
      }
      const parentConv = this.registry.peek(parentId);
      if (parentConv === undefined) {
        throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
      }
      if (parentConv.lifecycle !== 'active' || parentConv.activeTurnId !== turnId) {
        throw new ServiceError('cancelled');
      }
      // Dry-run validation via `prepareCreate` without committing so unauthorized/invalid spawns never invoke host hooks.
      this.registry.prepareCreate({
        conversationId: childConversationId,
        parentId,
        profileId: args.profileId,
        retention: args.retention,
        tools: args.tools,
        allowAskUser: args.allowAskUser,
        remainingDepth: args.remainingDepth,
        reservedIds: this.pendingSpawnIds,
        reservedChildCount: this.pendingSpawnCountsByParent.get(parentId) ?? 0,
        createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
        branchId: this.currentBranchId(),
      });
      this.pendingSpawnIds.add(childConversationId);
      this.pendingSpawnProfiles.set(childConversationId, args.profileId);
      this.pendingSpawnCountsByParent.set(parentId, (this.pendingSpawnCountsByParent.get(parentId) ?? 0) + 1);
      return clone(parentConv);
    });

    try {
      let childMetadata: Record<string, unknown> | undefined =
        parentSnapshot.metadata === undefined ? undefined : clone(parentSnapshot.metadata);
      if (this.deps.resolveSpawnMetadata !== undefined) {
        const resolved = await this.deps.resolveSpawnMetadata({
          sessionId: this.sessionId,
          parentConversationId: parentId,
          parentProfileId: parentSnapshot.profileKey,
          ...(parentSnapshot.metadata === undefined
            ? {}
            : { parentMetadata: Object.freeze(clone(parentSnapshot.metadata)) }),
          childConversationId,
          profileId: args.profileId,
        });
        if (resolved === null) {
          childMetadata = undefined;
        } else if (resolved !== undefined) {
          childMetadata = resolved;
        }
      }

      return await this.commitMutex.run(async () => {
        this.requireOpen();
        if (signal.aborted) {
          throw new ServiceError('cancelled');
        }
        const liveParent = this.registry.peek(parentId);
        if (liveParent === undefined || liveParent.lifecycle !== 'active' || liveParent.activeTurnId !== turnId) {
          throw new ServiceError('cancelled');
        }
        releaseReservation();
        const prepared = this.registry.prepareCreate({
          conversationId: childConversationId,
          parentId,
          profileId: args.profileId,
          retention: args.retention,
          tools: args.tools,
          allowAskUser: args.allowAskUser,
          remainingDepth: args.remainingDepth,
          reservedIds: this.pendingSpawnIds,
          reservedChildCount: this.pendingSpawnCountsByParent.get(parentId) ?? 0,
          commitSeq: this.journal.seq + 1,
          ...(childMetadata === undefined ? {} : { metadata: childMetadata }),
          createdBy: { kind: 'delegation', callerId: parentId, turnId, callRef },
          branchId: this.currentBranchId(),
        });
        const changes: Change[] = [...prepared.changes];
        if (this.deps.computeAvailableHash !== undefined) {
          const profileIds = new Set(this.registry.all().map(c => c.profileKey));
          profileIds.add(prepared.record.profileKey);
          const expandedHash = this.deps.computeAvailableHash(profileIds);
          if (expandedHash !== this.currentAvailableHash) {
            this.currentAvailableHash = expandedHash;
            changes.push({ id: BINDING_KEY, value: bindingRecord(expandedHash, now()) });
          }
        }
        this.commitInternal(changes);
        this.registry.adoptConversation(prepared.record);

        const childDriver = this.ensureDriver(prepared.record.conversationId);
        const reqId = newRef();
        const submitted = childDriver.submitFollowUp({
          requestId: reqId,
          control: 'followUp',
          reduced: { message: args.prompt },
          nextBinding: prepared.record.activeBinding,
        });

        return {
          conversation: this.registry.get(prepared.record.conversationId)!,
          turnId: submitted.turnId ?? newRef(),
        };
      });
    } finally {
      releaseReservation();
    }
  }

  private wakePeerConversation(targetId: string, mode: 'auto-wake' | 'notify'): void {
    const driver = this.ensureDriver(targetId);
    if (mode === 'auto-wake') {
      driver.wakeForPendingWork('inbox');
    } else {
      driver.notifyBoundary();
    }
    this.registry.waitGraph.notify(targetId);
  }

  private async cancelConversationSubtree(
    rootId: string,
    closeTarget: boolean,
  ): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }> {
    const subtree = this.registry.subtreeIds(rootId);
    // Cancel children bottom-up / in parallel so descendants stop before parent finishes.
    const reverseOrder = [...subtree].reverse();
    let totalInteractions = 0;
    for (const cid of reverseOrder) {
      const driver = this.ensureDriver(cid);
      const shouldClose = cid === rootId ? closeTarget : true;
      const res = await driver.submitCancel(newRef(), shouldClose);
      totalInteractions += res.cancelledInteractions;
    }
    return { cancelledIds: subtree, cancelledInteractions: totalInteractions };
  }

  private buildObserveItem(callerId: string, cid: string): ObserveItem | undefined {
    const rec = this.registry.peek(cid);
    if (rec === undefined) return undefined;
    const convTurns = projectTurns(this.branchRecords, cid);
    const lastTurn = convTurns.at(-1);
    const msgs = loadConversationMessages(this.branchRecords, cid);
    const lastAssistant = [...msgs].reverse().find(m => m.role === 'assistant' && m.content.trim().length > 0);
    const callerConv = this.registry.peek(callerId);
    const surface = this.deps.getSurface();
    const canSeeBoard = canReadConversationTaskBoard({
      callerId,
      targetId: cid,
      callerProfile: callerConv === undefined ? undefined : surface.profiles.get(callerConv.profileKey),
      targetProfile: surface.profiles.get(rec.profileKey),
      isDescendant: (anc, tgt) => this.registry.isDescendant(anc, tgt),
    });
    const board = canSeeBoard ? loadTaskBoard(this.branchRecords, cid) : null;
    return {
      conversationId: rec.conversationId,
      parentId: rec.parentId,
      profileKey: rec.profileKey,
      lifecycle: rec.lifecycle,
      ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
      ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
      activeTurnId: rec.activeTurnId,
      ...(lastTurn === undefined ? {} : { lastTurnStatus: lastTurn.status }),
      ...(lastTurn !== undefined && lastTurn.status === 'completed' ? { lastTurnOutput: lastTurn.output } : {}),
      ...(lastTurn !== undefined && lastTurn.status === 'failed'
        ? { lastTurnError: { code: lastTurn.code } }
        : {}),
      ...(lastAssistant === undefined ? {} : { lastAssistantPreview: lastAssistant.content.slice(0, 200) }),
      ...(board === null
        ? {}
        : {
            activeHeadline: board.activeHeadline,
            taskBoard: clone(board.summary),
          }),
    };
  }

  private createSidebandPort(conversationId: string): SidebandPort {
    const conv = this.registry.peek(conversationId);
    if (conv === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
    const initialSurface = this.deps.getSurface();
    const initialProfile = initialSurface.profiles.get(conv.profileKey);
    if (initialProfile === undefined) throw new ServiceError('profile-not-found', 404, { profileId: conv.profileKey });

    return {
      conversationId,
      protocol: this.deps.protocol,
      sessionSignal: this.sessionAbort.signal,
      artifactsDir: this.artifactsDir,
      streamIdleTimeoutMs: initialProfile.limits.streamIdleTimeoutMs,
      headroomTokens: initialProfile.context?.headroomTokens,
      captureSnapshot: () => this.ensureDriver(conversationId).captureSidebandSnapshot(),
      resolveModel: (overrideModel, overrideMaxOut, overrideEffort, kind) => {
        const liveConv = this.registry.peek(conversationId) ?? conv;
        const liveSurface = this.deps.getSurface();
        const profile = liveSurface.profiles.get(liveConv.profileKey) ?? initialProfile;
        const allowed = new Set<string>(profile.models.allowed ?? [profile.models.default]);
        if (kind === 'compaction' && profile.context?.compaction?.model !== undefined) {
          allowed.add(profile.context.compaction.model);
        }
        if (overrideModel !== undefined && !allowed.has(overrideModel)) {
          throw new ServiceError('model-not-allowed', 400, {
            model: overrideModel,
            allowed: [...allowed],
          });
        }
        const modelKey = overrideModel ?? liveConv.activeBinding.model;
        const binding = liveSurface.modelCatalog.get(modelKey);
        if (binding === undefined) throw new ServiceError('invalid-model', 400, { model: modelKey });
        const requestedMaxOut = overrideMaxOut !== undefined
          ? overrideMaxOut
          : kind === 'compaction'
            ? Math.min(4096, binding.entry.maxOutputTokens)
            : liveConv.activeBinding.maxOutputTokens;
        const maxOut = effectiveMaxOutputTokens(
          binding.entry,
          requestedMaxOut,
          binding.provider,
        );
        const effort = overrideEffort ?? liveConv.activeBinding.effort;
        if (overrideEffort !== undefined) {
          if (!isReasoningEffort(overrideEffort)) {
            throw new ServiceError('invalid-effort', 400, { effort: overrideEffort });
          }
          if (binding.entry.reasoningEfforts !== undefined && !binding.entry.reasoningEfforts.includes(overrideEffort)) {
            throw new ServiceError('effort-not-supported', 400, {
              model: modelKey,
              effort: overrideEffort,
              supported: binding.entry.reasoningEfforts,
            });
          }
        }
        return {
          model: binding.model,
          wireModel: binding.entry.wireModelId ?? binding.entry.id,
          provider: binding.provider,
          entry: binding.entry,
          maxOutputTokens: maxOut,
          ...(effort === undefined ? {} : { effort }),
        };
      },
      resolveSecret: async provider => await this.deps.resolveCredential(provider.auth.credentialRef),
      runWithCommitLock: fn => this.commitMutex.run(fn),
      currentConversation: () => this.registry.get(conversationId),
      currentBranchId: () => this.currentBranchId(),
      currentCompactionView: () => this.activeCompactionViewOf(conversationId),
      commitChanges: changes => this.commitInternal(changes),
      onSidebandStart: runId => {
        this.inFlightSidebands.add(runId);
      },
      onSidebandEnd: runId => {
        this.inFlightSidebands.delete(runId);
      },
      onCommitted: updatedConv => {
        if (updatedConv !== null) {
          this.registry.adoptConversation(updatedConv);
          this.drivers.get(conversationId)?.notifyBoundary();
        }
      },
    };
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
