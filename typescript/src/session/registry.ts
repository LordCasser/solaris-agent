/** Session-owned ConversationRegistry: multi-conversation tree topology, foreground pointer, and reparent (Layer 1). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import {
  DEFAULT_TASK_BOARD_MAX_ITEMS,
  type ProfileDefinition,
  type RetentionPolicy,
} from '../definitions/profile.js';
import {
  canonicalizeGroupPatterns,
  intersectGroupPatterns,
  isReservedToolName,
  TOOL_NAME,
} from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  assertSupportedSessionSchema,
  CONVERSATION_PREFIX,
  conversationChange,
  parseConversationRecord,
  parseConversationToolPool,
  ROOT_CONVERSATION_ID,
  sessionMetaChange,
  validateConversationMetadata,
  type ActiveBinding,
  type ConversationCreator,
  type ConversationLifecycle,
  type ConversationRecord,
  type ConversationToolPool,
  type SessionMetaRecord,
} from '../records/conversation.js';
import {
  buildInitialTaskBoard,
  taskBoardChange,
  type TaskBoardItemInput,
} from '../records/taskBoard.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import {
  conversationGroupPatterns,
  conversationPoolBoundaryTools,
  conversationStaticBoundary,
  intersectTools,
  profileCapTools,
} from '../surface/toolPool.js';
import { collectActiveDelegationMirrorEdges } from '../runtime/collaboration/delegationLifecycle.js';
import { DependencyWaitGraph } from '../runtime/collaboration/waitGraph.js';
import { resolveInitialBinding } from '../runtime/context/selection.js';
import type { Change } from '../storage/journal.js';
import { newRef } from '../util/ids.js';
import { clone } from '../util/json.js';
import { now } from '../util/time.js';

export type ConversationListFilter = {
  readonly parentId?: string | null;
  readonly lifecycle?: ConversationLifecycle | readonly ConversationLifecycle[];
  readonly profileKey?: string;
};

export type CreateConversationOptions = {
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
  readonly loadedSkills?: readonly string[];
  readonly instructionPreset?: string;
  readonly initialTasks?: readonly TaskBoardItemInput[];
  readonly reservedIds?: ReadonlySet<string>;
  readonly reservedChildCount?: number;
  readonly commitSeq?: number;
  readonly createdBy?: ConversationCreator;
  readonly branchId: string;
};

export type TopologyPolicy = {
  readonly allowReparent?: boolean;
};

const CONVERSATION_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/;

function validateHostCustomToolPool(raw: unknown): ConversationToolPool {
  const invalid = (): ServiceError => new ServiceError('invalid-profile', 400, { field: 'toolPool' });
  const parsed = parseConversationToolPool(raw, invalid);
  if (parsed.mode === 'locked') {
    const seen = new Set<string>();
    const tools: string[] = [];
    for (const name of parsed.tools) {
      if (!TOOL_NAME.test(name) || isReservedToolName(name)) throw invalid();
      if (!seen.has(name)) {
        seen.add(name);
        tools.push(name);
      }
    }
    return { mode: 'locked', tools };
  }
  let allowedTools: string[] | undefined;
  if (parsed.allowedTools !== undefined) {
    const seen = new Set<string>();
    allowedTools = [];
    for (const name of parsed.allowedTools) {
      if (!TOOL_NAME.test(name) || isReservedToolName(name)) throw invalid();
      if (!seen.has(name)) {
        seen.add(name);
        allowedTools.push(name);
      }
    }
  }
  const allowedGroups = parsed.allowedGroups === undefined
    ? undefined
    : canonicalizeGroupPatterns(parsed.allowedGroups);
  return {
    mode: 'dynamic',
    ...(allowedTools === undefined ? {} : { allowedTools }),
    ...(allowedGroups === undefined ? {} : { allowedGroups }),
  };
}

export class ConversationRegistry {
  private readonly map = new Map<string, ConversationRecord>();
  private readonly children = new Map<string | null, Set<string>>();
  private metaRecord!: SessionMetaRecord;
  readonly waitGraph: DependencyWaitGraph;

  constructor(
    private readonly getSurface: () => HostSurfaceSnapshot,
    private readonly topologyPolicy: TopologyPolicy = {},
  ) {
    this.waitGraph = new DependencyWaitGraph();
  }

  /** Rebuild the entire in-memory topology synchronously from journal records (checks schemaVersion === SESSION_SCHEMA_VERSION FIRST). */
  hydrate(records: ReadonlyMap<string, unknown>): void {
    this.map.clear();
    this.children.clear();
    this.metaRecord = assertSupportedSessionSchema(records);
    for (const key of records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      const record = parseConversationRecord(cid, records.get(key));
      this.insertInMemory(record);
    }
    if (!this.map.has(this.metaRecord.rootConversationId)) {
      throw new ServiceError('corrupt-session', 503);
    }
    this.waitGraph.syncDelegations(collectActiveDelegationMirrorEdges(records));
  }

  private insertInMemory(record: ConversationRecord): void {
    const existing = this.map.get(record.conversationId);
    if (existing !== undefined && existing.parentId !== record.parentId) {
      this.children.get(existing.parentId)?.delete(record.conversationId);
    }
    this.map.set(record.conversationId, clone(record));
    let siblings = this.children.get(record.parentId);
    if (siblings === undefined) {
      siblings = new Set();
      this.children.set(record.parentId, siblings);
    }
    siblings.add(record.conversationId);
  }

  /** Adopt committed changes into the live in-memory registry after `journal.append` succeeds. */
  adoptConversation(record: ConversationRecord): void {
    this.insertInMemory(record);
    this.waitGraph.notify(record.conversationId);
  }

  adoptMeta(meta: SessionMetaRecord): void {
    this.metaRecord = clone(meta);
  }

  get meta(): SessionMetaRecord {
    return clone(this.metaRecord);
  }

  get rootConversationId(): string {
    return this.metaRecord.rootConversationId;
  }

  get foregroundConversationId(): string {
    return this.metaRecord.foregroundConversationId;
  }

  get(conversationId: string): ConversationRecord | undefined {
    const rec = this.map.get(conversationId);
    return rec === undefined ? undefined : clone(rec);
  }

  /** Fast internal reference without cloning (callers must never mutate). */
  peek(conversationId: string): ConversationRecord | undefined {
    return this.map.get(conversationId);
  }

  all(): ConversationRecord[] {
    return [...this.map.values()].map(r => clone(r));
  }

  list(filter: ConversationListFilter = {}): ConversationRecord[] {
    const lifecycles = filter.lifecycle === undefined
      ? null
      : new Set(Array.isArray(filter.lifecycle) ? filter.lifecycle : [filter.lifecycle]);
    const out: ConversationRecord[] = [];
    for (const rec of this.map.values()) {
      if (filter.parentId !== undefined && rec.parentId !== filter.parentId) continue;
      if (lifecycles !== null && !lifecycles.has(rec.lifecycle)) continue;
      if (filter.profileKey !== undefined && rec.profileKey !== filter.profileKey) continue;
      out.push(clone(rec));
    }
    return out;
  }

  /** Direct children IDs of `parentId`. */
  childIds(parentId: string | null): string[] {
    return [...(this.children.get(parentId) ?? [])];
  }

  /** Direct children currently `lifecycle === 'active'`. */
  activeChildIds(parentId: string): string[] {
    const out: string[] = [];
    for (const cid of this.children.get(parentId) ?? []) {
      const rec = this.map.get(cid);
      if (rec !== undefined && rec.lifecycle === 'active') out.push(cid);
    }
    return out;
  }

  /** Count of direct non-closed children occupying `maxOpenChildren` (`idle`, `active`, or `paused`). */
  nonClosedChildCount(parentId: string): number {
    let count = 0;
    for (const cid of this.children.get(parentId) ?? []) {
      const rec = this.map.get(cid);
      if (rec !== undefined && rec.lifecycle !== 'closed') count += 1;
    }
    return count;
  }

  /** Whether `targetId` is a strict descendant of `ancestorId`. */
  isDescendant(ancestorId: string, targetId: string): boolean {
    if (ancestorId === targetId) return false;
    let cursor = this.map.get(targetId)?.parentId ?? null;
    let guard = this.map.size + 1;
    while (cursor !== null && guard > 0) {
      if (cursor === ancestorId) return true;
      cursor = this.map.get(cursor)?.parentId ?? null;
      guard -= 1;
    }
    return false;
  }

  /** All conversation IDs in the subtree rooted at `rootId` (in parent-before-child BFS order). */
  subtreeIds(rootId: string): string[] {
    if (!this.map.has(rootId)) return [];
    const out: string[] = [];
    const queue: string[] = [rootId];
    const seen = new Set<string>();
    while (queue.length > 0) {
      const current = queue.shift()!;
      if (seen.has(current)) continue;
      seen.add(current);
      out.push(current);
      for (const child of this.children.get(current) ?? []) {
        queue.push(child);
      }
    }
    return out;
  }

  /** Whether `conversationId` has at least one direct child on the active branch (including `closed`; O(1) zero-pread). */
  hasAnyDescendants(conversationId: string): boolean {
    return (this.children.get(conversationId)?.size ?? 0) > 0;
  }

  /** Build the initial root conversation + session metadata records for a brand-new session. */
  buildRootRecords(params: {
    readonly sessionId: string;
    readonly schemaVersion: number;
    readonly profileId: string;
    readonly model?: string;
    readonly effort?: ReasoningEffort | null;
    readonly maxOutputTokens?: number | null;
    readonly branchId: string;
    readonly metadata?: Record<string, unknown>;
    readonly loadedSkills?: readonly string[];
    readonly instructionPreset?: string;
    readonly initialTasks?: readonly TaskBoardItemInput[];
    readonly commitSeq?: number;
    readonly workspaceInstructions?: string;
    readonly maxSessionTokens?: number | null;
    readonly createdAt?: string;
  }): { meta: SessionMetaRecord; root: ConversationRecord; changes: Change[] } {
    const surface = this.getSurface();
    const profile = surface.profiles.get(params.profileId);
    if (profile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: params.profileId });
    }
    if (profile.retention === 'ephemeral') {
      throw new ServiceError('invalid-input', 400, {
        field: 'profile',
        reason: 'root-must-be-persistent',
      });
    }
    if (!surface.modelCatalog.has(profile.models.default)) {
      throw new ServiceError('invalid-model', 400, { model: profile.models.default });
    }
    if (params.instructionPreset !== undefined) {
      const presets = profile.instructionPresets;
      if (
        typeof params.instructionPreset !== 'string'
        || params.instructionPreset.length === 0
        || presets === undefined
        || !Object.hasOwn(presets, params.instructionPreset)
      ) {
        throw new ServiceError('invalid-instruction-preset', 400, { preset: params.instructionPreset });
      }
    }
    const createdAt = params.createdAt ?? now();
    const cleanMetadata = validateConversationMetadata(params.metadata);
    const maxDepth = profile.delegation?.maxDepth ?? 0;
    const binding = this.initialBindingFor({
      profile,
      surface,
      requestedModel: params.model,
      explicitEffort: params.effort,
      explicitMaxOutputTokens: params.maxOutputTokens,
      allowAskUser: profile.humanInteraction?.allowAskUser ?? false,
      loadedSkills: params.loadedSkills ?? [...(profile.knowledge?.defaultSkills ?? [])],
      instructionPreset: params.instructionPreset,
    });

    const poolMode = profile.toolPool?.mode ?? 'locked';
    const toolPool: ConversationToolPool = poolMode === 'dynamic'
      ? { mode: 'dynamic' }
      : { mode: 'locked', tools: profileCapTools(profile, surface) };

    const root: ConversationRecord = {
      conversationId: ROOT_CONVERSATION_ID,
      parentId: null,
      depth: 0,
      remainingDepth: maxDepth,
      maxDepthCeiling: maxDepth,
      profileKey: profile.id,
      createdBy: { kind: 'host' },
      toolPool,
      retention: profile.retention,
      activeBinding: binding,
      lifecycle: 'idle',
      activeTurnId: null,
      activeBranchId: params.branchId,
      messageCount: 0,
      stagedEvents: [],
      ...(cleanMetadata === undefined ? {} : { metadata: clone(cleanMetadata) }),
      createdAt,
    };

    // Omit `maxSessionTokens` unless explicitly passed so runtime quota checks inherit target profile defaults
    // while explicit `null` clears profile limits cleanly.
    const meta: SessionMetaRecord = {
      sessionId: params.sessionId,
      schemaVersion: params.schemaVersion,
      rootConversationId: ROOT_CONVERSATION_ID,
      foregroundConversationId: ROOT_CONVERSATION_ID,
      ...(cleanMetadata === undefined ? {} : { metadata: clone(cleanMetadata) }),
      ...(params.maxSessionTokens === undefined ? {} : { maxSessionTokens: params.maxSessionTokens }),
      ...(params.workspaceInstructions === undefined ? {} : { workspaceInstructions: params.workspaceInstructions }),
      createdAt,
    };

    if (profile.taskBoard === undefined && params.initialTasks !== undefined && params.initialTasks.length > 0) {
      throw new ServiceError('invalid-input', 400, { field: 'initialTasks', reason: 'task-board-disabled' });
    }
    const initialBoard = buildInitialTaskBoard({
      conversationId: ROOT_CONVERSATION_ID,
      initialTasks: params.initialTasks,
      maxItems: profile.taskBoard?.maxItems ?? DEFAULT_TASK_BOARD_MAX_ITEMS,
      commitSeq: params.commitSeq ?? 1,
      createdAt,
    });

    return {
      meta,
      root,
      changes: [
        sessionMetaChange(meta),
        conversationChange(root),
        ...(initialBoard === null ? [] : [taskBoardChange(initialBoard)]),
      ],
    };
  }

  /** Validate and build changes to create a new child conversation (host API or `conversation_spawn`). */
  prepareCreate(options: CreateConversationOptions): { record: ConversationRecord; changes: Change[] } {
    const surface = this.getSurface();
    const parentId = options.parentId ?? this.metaRecord.rootConversationId;
    const parent = this.map.get(parentId);
    if (parent === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: parentId });
    }
    if (parent.lifecycle === 'closed') {
      throw new ServiceError('conversation-closed', 409, { conversationId: parentId });
    }
    const parentProfile = surface.profiles.get(parent.profileKey);
    const childProfile = surface.profiles.get(options.profileId);
    if (childProfile === undefined) {
      throw new ServiceError('profile-not-found', 404, { profileId: options.profileId });
    }
    if (!surface.modelCatalog.has(childProfile.models.default)) {
      throw new ServiceError('invalid-model', 400, { model: childProfile.models.default });
    }

    const isDelegation = options.createdBy?.kind === 'delegation';
    const delegation = parentProfile?.delegation;
    if (isDelegation) {
      if (delegation === undefined) {
        throw new ServiceError('delegation-disabled', 403, { conversationId: parentId });
      }
      if (delegation.allowedProfiles !== undefined && !delegation.allowedProfiles.includes(childProfile.id)) {
        throw new ServiceError('profile-not-allowed', 403, { profileId: childProfile.id });
      }
    }
    if (isDelegation || delegation !== undefined) {
      if (parent.remainingDepth <= 0 || parent.depth + 1 > parent.maxDepthCeiling) {
        throw new ServiceError('max-depth-exceeded', 409, { depth: parent.depth + 1, ceiling: parent.maxDepthCeiling });
      }
      const inFlightChildren = options.reservedChildCount ?? 0;
      if (delegation !== undefined && this.nonClosedChildCount(parentId) + inFlightChildren >= delegation.maxOpenChildren) {
        throw new ServiceError('max-open-children', 409, {
          parentId,
          limit: delegation.maxOpenChildren,
        });
      }
    }

    const conversationId = options.conversationId ?? `conv_${newRef().slice(0, 12)}`;
    if (!CONVERSATION_ID_SHAPE.test(conversationId)) {
      throw new ServiceError('invalid-input', 400, { field: 'conversationId' });
    }
    if (this.map.has(conversationId) || options.reservedIds?.has(conversationId) === true) {
      throw new ServiceError('conversation-already-exists', 409, { conversationId });
    }

    const childDepth = parent.depth + 1;
    const childOwnMaxDepth = childProfile.delegation?.maxDepth ?? 0;
    const hasParentCap = isDelegation || delegation !== undefined;
    const parentRemainingAfter = Math.max(0, parent.remainingDepth - 1);
    const requestedRemaining = options.remainingDepth ?? childOwnMaxDepth;
    if (!Number.isSafeInteger(requestedRemaining) || requestedRemaining < 0) {
      throw new ServiceError('invalid-input', 400, { field: 'remainingDepth' });
    }
    const remainingDepth = hasParentCap
      ? Math.min(parentRemainingAfter, childOwnMaxDepth, requestedRemaining)
      : Math.min(childOwnMaxDepth, requestedRemaining);
    const maxDepthCeiling = hasParentCap
      ? Math.min(parent.maxDepthCeiling, childDepth + remainingDepth)
      : childDepth + remainingDepth;

    // Neutral ToolPool derivation (`design.md` §3.3):
    // - Host `conversations.create` may pass an explicit custom `toolPool` (validated via `400 invalid-profile`).
    // - Delegation (`conversation_spawn`) and host create without custom `toolPool` strictly converge from
    //   `parentBoundary` ONLY (NEVER overrides, activeBinding narrowing, or admitted state):
    //   1) locked parent OR locked child profile OR explicit `tools` narrowing -> forced `locked`
    //   2) dynamic parent AND dynamic child profile without explicit `tools` -> `dynamic` with materialized
    //      `allowedTools` AND canonical `intersectGroupPatterns(parentGroups, childProfile.toolPool.groups)`.
    let toolPool: ConversationToolPool;
    if (!isDelegation && options.toolPool !== undefined) {
      if (options.tools !== undefined) {
        throw new ServiceError('invalid-input', 400, { field: 'toolPool' });
      }
      toolPool = validateHostCustomToolPool(options.toolPool);
    } else {
      const childProfileMode = childProfile.toolPool?.mode ?? 'locked';
      if (parent.toolPool.mode === 'locked' || childProfileMode === 'locked' || options.tools !== undefined) {
        const parentBoundary = conversationPoolBoundaryTools(parent, surface);
        const childCap = profileCapTools(childProfile, surface);
        const parentBoundTools = intersectTools(parentBoundary, childCap);
        if (options.tools !== undefined) {
          const allowedSet = new Set(parentBoundTools);
          const unauthorized = options.tools.filter(t => !allowedSet.has(t));
          if (unauthorized.length > 0) {
            throw new ServiceError('tool-not-allowed', 400, { tools: unauthorized, allowed: parentBoundTools });
          }
        }
        const lockedTools = options.tools === undefined
          ? parentBoundTools
          : intersectTools(parentBoundTools, options.tools);
        toolPool = { mode: 'locked', tools: lockedTools };
      } else {
        const parentStatic = conversationStaticBoundary(parent, surface);
        const parentGroups = conversationGroupPatterns(parent, surface);
        const allowedTools = intersectTools(parentStatic, childProfile.tools);
        const allowedGroups = intersectGroupPatterns(parentGroups, childProfile.toolPool?.groups ?? []);
        toolPool = {
          mode: 'dynamic',
          allowedTools,
          allowedGroups,
        };
      }
    }

    const allowAskUser = options.allowAskUser !== undefined
      ? (options.allowAskUser && (childProfile.humanInteraction?.allowAskUser ?? false))
      : (childProfile.humanInteraction?.allowAskUser ?? false);

    const retention: RetentionPolicy = options.retention
      ?? (isDelegation ? parentProfile?.delegation?.defaultRetention : undefined)
      ?? childProfile.retention;
    const cleanMetadata = validateConversationMetadata(options.metadata);

    if (options.instructionPreset !== undefined) {
      const presets = childProfile.instructionPresets;
      if (
        typeof options.instructionPreset !== 'string'
        || options.instructionPreset.length === 0
        || presets === undefined
        || !Object.hasOwn(presets, options.instructionPreset)
      ) {
        throw new ServiceError('invalid-instruction-preset', 400, { preset: options.instructionPreset });
      }
    }

    const createdAt = now();
    const record: ConversationRecord = {
      conversationId,
      parentId,
      depth: childDepth,
      remainingDepth,
      maxDepthCeiling,
      profileKey: childProfile.id,
      createdBy: options.createdBy ?? { kind: 'host' },
      toolPool,
      retention,
      activeBinding: this.initialBindingFor({
        profile: childProfile,
        surface,
        requestedModel: options.model,
        explicitEffort: options.effort,
        explicitMaxOutputTokens: options.maxOutputTokens,
        allowAskUser,
        loadedSkills: options.loadedSkills ?? [...(childProfile.knowledge?.defaultSkills ?? [])],
        instructionPreset: options.instructionPreset,
      }),
      lifecycle: 'idle',
      activeTurnId: null,
      activeBranchId: options.branchId,
      messageCount: 0,
      stagedEvents: [],
      ...(cleanMetadata === undefined ? {} : { metadata: cleanMetadata }),
      createdAt,
    };

    if (childProfile.taskBoard === undefined && options.initialTasks !== undefined && options.initialTasks.length > 0) {
      throw new ServiceError('invalid-input', 400, { field: 'initialTasks', reason: 'task-board-disabled' });
    }
    const initialBoard = buildInitialTaskBoard({
      conversationId,
      initialTasks: options.initialTasks,
      maxItems: childProfile.taskBoard?.maxItems ?? DEFAULT_TASK_BOARD_MAX_ITEMS,
      commitSeq: options.commitSeq ?? 1,
      createdAt,
    });

    return {
      record,
      changes: [
        conversationChange(record),
        ...(initialBoard === null ? [] : [taskBoardChange(initialBoard)]),
      ],
    };
  }

  /** Prepare atomic foreground conversation switch (`session.setForeground`). */
  prepareSetForeground(conversationId: string): { meta: SessionMetaRecord; changes: Change[] } {
    const target = this.map.get(conversationId);
    if (target === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    if (target.lifecycle === 'closed') {
      throw new ServiceError('conversation-closed', 409, { conversationId });
    }
    const nextMeta: SessionMetaRecord = {
      ...this.metaRecord,
      foregroundConversationId: conversationId,
    };
    return { meta: nextMeta, changes: [sessionMetaChange(nextMeta)] };
  }

  /** Zero-await synchronous precheck and atomic changes for `reparent(cid, newParentId)`.
   *
   *  Enforces all 4 mandatory invariants:
   *  1. Target is non-root and neither target nor newParent is `'closed'` (`409 invalid-reparent`);
   *  2. Acyclicity (`newParentId` is neither `cid` nor in `cid`'s subtree -> `reparent-cycle`);
   *  3. Subtree depth bound (`max-depth-exceeded`) and `newParent` `maxOpenChildren`;
   *  4. `toolPool` NEVER widened or mutated (nor changed from `locked` to `dynamic`). */
  prepareReparent(
    conversationId: string,
    newParentId: string,
    reservedChildCount = 0,
  ): {
    oldParentId: string | null;
    updatedRecords: ConversationRecord[];
    changes: Change[];
  } {
    if (this.topologyPolicy.allowReparent === false) {
      throw new ServiceError('reparent-disabled', 403);
    }
    const target = this.map.get(conversationId);
    if (target === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    if (conversationId === this.metaRecord.rootConversationId || target.parentId === null) {
      throw new ServiceError('invalid-reparent', 409, { reason: 'cannot-reparent-root', conversationId });
    }
    if (target.lifecycle === 'closed') {
      throw new ServiceError('invalid-reparent', 409, { reason: 'conversation-closed', conversationId });
    }
    const newParent = this.map.get(newParentId);
    if (newParent === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: newParentId });
    }
    if (newParent.lifecycle === 'closed') {
      throw new ServiceError('invalid-reparent', 409, { reason: 'conversation-closed', conversationId: newParentId });
    }
    if (newParentId === conversationId || this.isDescendant(conversationId, newParentId)) {
      throw new ServiceError('reparent-cycle', 409, { conversationId, newParentId });
    }

    const subtree = this.subtreeIds(conversationId);
    for (const id of subtree) {
      if (id === conversationId) continue;
      const node = this.map.get(id)!;
      if (node.lifecycle === 'closed') {
        throw new ServiceError('invalid-reparent', 409, {
          conversationId,
          closedDescendantId: node.conversationId,
          reason: 'subtree-contains-closed',
        });
      }
    }

    // No-op reparent to same parent succeeds cleanly without mutating.
    if (target.parentId === newParentId) {
      return { oldParentId: target.parentId, updatedRecords: [], changes: [] };
    }

    // Invariant 3: Depth bound & maxOpenChildren (reparent never checks implicit parent->child wait edges
    // and never alters in-flight delegation delegatorConversationId/delegatorTurnId ownership).
    let maxRelativeDepth = 0;
    for (const id of subtree) {
      const node = this.map.get(id)!;
      maxRelativeDepth = Math.max(maxRelativeDepth, node.depth - target.depth);
    }
    const requiredAdditionalDepth = 1 + maxRelativeDepth;
    if (newParent.remainingDepth < requiredAdditionalDepth || newParent.depth + requiredAdditionalDepth > newParent.maxDepthCeiling) {
      throw new ServiceError('max-depth-exceeded', 409, {
        conversationId,
        newParentId,
        requiredAdditionalDepth,
        remainingDepth: newParent.remainingDepth,
      });
    }
    const surface = this.getSurface();
    const newParentProfile = surface.profiles.get(newParent.profileKey);
    if (newParentProfile?.delegation !== undefined) {
      if (this.nonClosedChildCount(newParentId) + reservedChildCount >= newParentProfile.delegation.maxOpenChildren) {
        throw new ServiceError('max-open-children', 409, {
          parentId: newParentId,
          limit: newParentProfile.delegation.maxOpenChildren,
        });
      }
    }

    // Recompute depths & monotonically tighten ceilings/remainingDepth across target's subtree (`toolPool` strictly untouched!).
    const oldParentId = target.parentId;
    const updatedRecords: ConversationRecord[] = [];
    const changes: Change[] = [];
    const depthDelta = (newParent.depth + 1) - target.depth;
    const nextRemainingMap = new Map<string, number>();
    const nextCeilingMap = new Map<string, number>();
    for (const id of subtree) {
      const node = this.map.get(id)!;
      const nextDepth = node.depth + depthDelta;
      const nodeProfile = surface.profiles.get(node.profileKey);
      const ownMax = nodeProfile?.delegation?.maxDepth ?? 0;
      const parentRem = id === conversationId ? newParent.remainingDepth : nextRemainingMap.get(node.parentId!)!;
      const parentCeil = id === conversationId ? newParent.maxDepthCeiling : nextCeilingMap.get(node.parentId!)!;
      // Monotonic non-widening: remainingDepth can only stay equal or tighten, NEVER expand on reparent!
      const remaining = Math.min(node.remainingDepth, Math.max(0, parentRem - 1), ownMax);
      const ceiling = Math.min(parentCeil, nextDepth + remaining);
      nextRemainingMap.set(id, remaining);
      nextCeilingMap.set(id, ceiling);
      const nextNode: ConversationRecord = {
        ...node,
        ...(id === conversationId ? { parentId: newParentId } : {}),
        depth: nextDepth,
        remainingDepth: remaining,
        maxDepthCeiling: ceiling,
      };
      updatedRecords.push(nextNode);
      changes.push(conversationChange(nextNode));
    }

    return { oldParentId, updatedRecords, changes };
  }

  private initialBindingFor(params: {
    readonly profile: ProfileDefinition;
    readonly surface: HostSurfaceSnapshot;
    readonly requestedModel?: string;
    readonly explicitEffort?: ReasoningEffort | null;
    readonly explicitMaxOutputTokens?: number | null;
    readonly allowAskUser: boolean;
    readonly loadedSkills: readonly string[];
    readonly instructionPreset?: string;
  }): ActiveBinding {
    const resolved = resolveInitialBinding({
      profile: params.profile,
      modelCatalog: params.surface.modelCatalog,
      requestedModel: params.requestedModel,
      explicitEffort: params.explicitEffort,
      explicitMaxOutputTokens: params.explicitMaxOutputTokens,
    });
    return {
      model: resolved.model,
      ...(resolved.effort === undefined ? {} : { effort: resolved.effort }),
      ...(resolved.maxOutputTokens === undefined ? {} : { maxOutputTokens: resolved.maxOutputTokens }),
      ...(params.instructionPreset === undefined ? {} : { instructionPreset: params.instructionPreset }),
      allowAskUser: params.allowAskUser,
      loadedSkills: [...params.loadedSkills],
      ...(params.profile.limits.turnDurationMs === undefined ? {} : { turnDurationMs: params.profile.limits.turnDurationMs }),
    };
  }
}
