/** Session Timeline commit decoration, safe points, rewind, rebind, and cross-branch referential scanning. */
import { ServiceError } from '../errors/serviceError.js';
import type { ImplementationView } from '../observation/views.js';
import { BINDING_KEY, bindingRecord, checkedBinding } from '../records/binding.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  compactionViewPrefixFor,
  CONVERSATION_PREFIX,
  conversationChange,
  hasActiveSubtreeCloseIntent,
  hasActiveSubtreeReparentIntent,
  loadQueuedPendingDirectives,
  parseConversationRecord,
  parseSessionMeta,
  SESSION_META_KEY,
  sessionMetaChange,
  type ActiveBinding,
  type CompactionViewRecord,
  type ConversationRecord,
  type PendingDirectiveRecord,
  type SessionMetaRecord,
} from '../records/conversation.js';
import { DELEGATION_PREFIX, isOpenDelegationStatus } from '../records/delegation.js';
import { OverlayRecords } from '../records/metaIndex.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  freeze,
  hasOpenWork,
  newBranch,
  newCurrent,
  newNode,
  newPoint,
  NODE_PREFIX,
  POINT_PREFIX,
  pointReady,
  resolveEffectiveCompactionView,
  REWIND_PREFIX,
  visible,
  withHead,
  type OpenWork,
  type PointKind,
  type TimelineBranch,
  type TimelineNode,
  type TimelinePoint,
} from '../records/timeline.js';
import { countQueuedInbox } from '../runtime/collaboration/inbox.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { Change, Journal } from '../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
} from '../surface/bindingFallback.js';
import {
  checkSessionReferentialIntegrity,
  extractActiveBranchImplementationSeeds,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { ConversationBindingChangedField, ConversationBindingWatchEvent } from '../observation/watch.js';
import type { CommitMutex } from '../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

export { pointReady };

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

function candidateOf(before: ReadonlyMap<string, unknown>, changes: readonly Change[]): ReadonlyMap<string, unknown> {
  return new OverlayRecords(before, changes);
}

/** Attach Timeline node + active branch head + optional quiescent safe point to a business commit. */
export function decorateTimeline(
  beforeTimelineRecords: ReadonlyMap<string, unknown>,
  beforeBranchRecords: ReadonlyMap<string, unknown>,
  nextSeq: number,
  changes: readonly Change[],
  pointKind?: PointKind,
  initialBranchId?: string,
): { readonly changes: Change[]; readonly branchId: string; readonly nodeId: string } {
  if (changes.length === 0) {
    throw new ServiceError('invalid-change');
  }
  const index = checkedTimeline(beforeTimelineRecords);
  const current = index.current;
  const nodeId = newRef();
  let branchId: string;
  let branch: TimelineBranch;
  let node: TimelineNode;

  if (current === null) {
    node = newNode(nodeId, null, nextSeq);
    branchId = initialBranchId ?? newRef();
    branch = newBranch(branchId, nodeId, nodeId, nextSeq);
  } else {
    const parent = index.nodes.get(current.head);
    const existing = index.branches.get(current.branchId);
    if (parent === undefined || existing === undefined) throw new ServiceError('corrupt-session', 503);
    node = newNode(nodeId, parent, nextSeq);
    branchId = current.branchId;
    branch = withHead(existing, nodeId);
  }

  const decorated: Change[] = [
    ...changes,
    { id: `${NODE_PREFIX}${nodeId}`, value: node },
    { id: `${BRANCH_PREFIX}${branchId}`, value: branch },
    { id: CURRENT_KEY, value: newCurrent(branchId, nodeId) },
  ];

  if (pointKind !== undefined && pointReady(candidateOf(beforeBranchRecords, changes))) {
    const point = newPoint(newRef(), nodeId, pointKind);
    decorated.push({ id: `${POINT_PREFIX}${point.pointId}`, value: point });
  }

  return { changes: decorated, branchId, nodeId };
}

function visibleForAnyBranch(timeline: ReturnType<typeof checkedTimeline>, nodeId: string): ReturnType<typeof visible> {
  for (const branch of timeline.branches.values()) {
    const range = visible(timeline, branch.branchId, nodeId);
    if (range !== null) return range;
  }
  return null;
}

/** Paginated list of quiescent timeline safe points with branch & commit metadata. */
export function listSessionSafePoints(
  journal: Journal,
  options: { readonly branchId?: string; readonly limit?: number; readonly cursor?: number } = {},
): SafePointsPage {
  const timeline = checkedTimeline(journal.records);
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
    return { items: [], branch: branchInfo, untilCommit: journal.seq };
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
    untilCommit: journal.seq,
    ...(nextCursor === undefined ? {} : { nextCursor }),
  };
}

/** Collect every profileId referenced on the current active branch (`session:meta` root + all visible conversations, including `closed`). Zero disk preads when index is attached. */
export function collectActiveBranchProfileIds(
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): Set<string> {
  const profileIds = new Set<string>();
  for (const conv of registry.all()) {
    profileIds.add(conv.profileKey);
  }
  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('conversation')) {
      if (slot.meta.profileKey !== undefined) profileIds.add(slot.meta.profileKey);
    }
    return profileIds;
  }
  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const raw = branchRecords.get(key);
    if (!isJsonObject(raw)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    profileIds.add(parseConversationRecord(cid, raw).profileKey);
  }
  return profileIds;
}

/** Collect every `(conversationId, profileKey, binding)` referenced on the current active branch
 *  (all visible conversations including `closed` + queued `pending-directive`s). Does NOT scan frozen branches. */
export function collectActiveBranchReferencedBindings(
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): Array<{ readonly conversationId: string; readonly profileKey: string; readonly binding: ActiveBinding }> {
  const seen = new Set<string>();
  const out: Array<{ readonly conversationId: string; readonly profileKey: string; readonly binding: ActiveBinding }> = [];
  const profileByCid = new Map<string, string>();
  const add = (conversationId: string, profileKey: string, binding: ActiveBinding): void => {
    const k = `${conversationId}\0${profileKey}\0${binding.model}\0${binding.effort ?? ''}\0${binding.maxOutputTokens ?? ''}`;
    if (!seen.has(k)) {
      seen.add(k);
      out.push({ conversationId, profileKey, binding });
    }
  };

  for (const conv of registry.all()) {
    profileByCid.set(conv.conversationId, conv.profileKey);
    add(conv.conversationId, conv.profileKey, conv.activeBinding);
  }

  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('conversation')) {
      if (slot.meta.profileKey !== undefined) {
        profileByCid.set(slot.meta.cid, slot.meta.profileKey);
        if (!registry.peek(slot.meta.cid)) {
          const raw = branchRecords.get(slot.meta.id);
          if (isJsonObject(raw)) {
            const rec = parseConversationRecord(slot.meta.cid, raw);
            add(slot.meta.cid, rec.profileKey, rec.activeBinding);
          }
        }
      }
    }
    for (const slot of metaView.lifecycleByKind('pending-directive')) {
      if (slot.meta.status !== 'queued') continue;
      const raw = branchRecords.get(slot.meta.id);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const profileKey = profileByCid.get(rec.conversationId) ?? registry.peek(rec.conversationId)?.profileKey;
      if (profileKey !== undefined && rec.nextBinding !== undefined && typeof rec.nextBinding.model === 'string') {
        add(rec.conversationId, profileKey, rec.nextBinding);
      }
    }
    return out;
  }

  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const raw = branchRecords.get(key);
    if (!isJsonObject(raw)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const rec = parseConversationRecord(cid, raw);
    profileByCid.set(cid, rec.profileKey);
    add(cid, rec.profileKey, rec.activeBinding);
  }
  for (const key of branchRecords.keys()) {
    if (!key.includes(':pending-directive:')) continue;
    const raw = branchRecords.get(key);
    if (!isJsonObject(raw) || raw.status !== 'queued') continue;
    const rec = raw as unknown as PendingDirectiveRecord;
    const profileKey = profileByCid.get(rec.conversationId) ?? registry.peek(rec.conversationId)?.profileKey;
    if (profileKey !== undefined && rec.nextBinding !== undefined && typeof rec.nextBinding.model === 'string') {
      add(rec.conversationId, profileKey, rec.nextBinding);
    }
  }
  return out;
}

/** Collect every `(conversationId, profileKey, model)` pair referenced on the current active branch
 *  (all visible conversations including `closed` + queued `pending-directive`s). Does NOT scan frozen branches. */
export function collectActiveBranchReferencedModels(
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }> {
  const seen = new Set<string>();
  const out: Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }> = [];
  for (const ref of collectActiveBranchReferencedBindings(branchRecords, registry)) {
    const k = `${ref.conversationId}\0${ref.profileKey}\0${ref.binding.model}`;
    if (!seen.has(k)) {
      seen.add(k);
      out.push({ conversationId: ref.conversationId, profileKey: ref.profileKey, model: ref.binding.model });
    }
  }
  return out;
}

/** Collect every `(conversationId, profileKey, preset)` instructionPreset and settlePreset referenced on the current active branch
 *  (all visible conversations including `closed` + queued `pending-directive`s). Does NOT scan frozen branches. */
export function collectActiveBranchReferencedPresets(
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): {
  readonly instructionPresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }>;
  readonly settlePresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }>;
} {
  const seenInst = new Set<string>();
  const instructionPresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }> = [];
  const seenSettle = new Set<string>();
  const settlePresets: Array<{ readonly conversationId: string; readonly profileKey: string; readonly preset: string }> = [];
  const profileByCid = new Map<string, string>();

  const addInst = (conversationId: string, profileKey: string, preset: string): void => {
    const k = `${conversationId}\0${profileKey}\0${preset}`;
    if (!seenInst.has(k)) {
      seenInst.add(k);
      instructionPresets.push({ conversationId, profileKey, preset });
    }
  };
  const addSettle = (conversationId: string, profileKey: string, preset: string): void => {
    const k = `${conversationId}\0${profileKey}\0${preset}`;
    if (!seenSettle.has(k)) {
      seenSettle.add(k);
      settlePresets.push({ conversationId, profileKey, preset });
    }
  };

  for (const conv of registry.all()) {
    profileByCid.set(conv.conversationId, conv.profileKey);
    if (conv.activeBinding.instructionPreset !== undefined) {
      addInst(conv.conversationId, conv.profileKey, conv.activeBinding.instructionPreset);
    }
    if (typeof conv.activeBinding.settlePreset === 'string') {
      addSettle(conv.conversationId, conv.profileKey, conv.activeBinding.settlePreset);
    }
  }

  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('conversation')) {
      if (slot.meta.profileKey === undefined) continue;
      profileByCid.set(slot.meta.cid, slot.meta.profileKey);
      if (slot.meta.instructionPreset !== undefined) {
        addInst(slot.meta.cid, slot.meta.profileKey, slot.meta.instructionPreset);
      }
      if (slot.meta.settlePreset !== undefined) {
        addSettle(slot.meta.cid, slot.meta.profileKey, slot.meta.settlePreset);
      }
    }
    for (const slot of metaView.lifecycleByKind('pending-directive')) {
      if (slot.meta.status !== 'queued') continue;
      const raw = branchRecords.get(slot.meta.id);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const profileKey = profileByCid.get(rec.conversationId) ?? registry.peek(rec.conversationId)?.profileKey;
      if (profileKey === undefined || rec.nextBinding === undefined) continue;
      if (typeof rec.nextBinding.instructionPreset === 'string') {
        addInst(rec.conversationId, profileKey, rec.nextBinding.instructionPreset);
      }
      if (typeof rec.nextBinding.settlePreset === 'string') {
        addSettle(rec.conversationId, profileKey, rec.nextBinding.settlePreset);
      }
    }
    return { instructionPresets, settlePresets };
  }

  for (const key of branchRecords.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const raw = branchRecords.get(key);
    if (!isJsonObject(raw)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const rec = parseConversationRecord(cid, raw);
    profileByCid.set(cid, rec.profileKey);
    if (rec.activeBinding.instructionPreset !== undefined) {
      addInst(cid, rec.profileKey, rec.activeBinding.instructionPreset);
    }
    if (typeof rec.activeBinding.settlePreset === 'string') {
      addSettle(cid, rec.profileKey, rec.activeBinding.settlePreset);
    }
  }
  for (const key of branchRecords.keys()) {
    if (!key.includes(':pending-directive:')) continue;
    const raw = branchRecords.get(key);
    if (!isJsonObject(raw) || raw.status !== 'queued') continue;
    const rec = raw as unknown as PendingDirectiveRecord;
    const profileKey = profileByCid.get(rec.conversationId) ?? registry.peek(rec.conversationId)?.profileKey;
    if (profileKey === undefined || rec.nextBinding === undefined) continue;
    if (typeof rec.nextBinding.instructionPreset === 'string') {
      addInst(rec.conversationId, profileKey, rec.nextBinding.instructionPreset);
    }
    if (typeof rec.nextBinding.settlePreset === 'string') {
      addSettle(rec.conversationId, profileKey, rec.nextBinding.settlePreset);
    }
  }
  return { instructionPresets, settlePresets };
}

export type SessionTimelineContext = {
  readonly sessionId: string;
  readonly journal: Journal;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly bindingFallback: BindingFallbackPolicy;
  requireOpen(): void;
  hasClosingConversations(): boolean;
  computeOpenWork(): OpenWork;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  getAvailableHash(): string;
  setAvailableHash(hash: string): void;
  clearColdOpenDrifted(): void;
  computeAvailableHash(seeds: ActiveBranchImplementationSeeds): string;
  implementationStatus(): ImplementationView | null;
  commitInternal(
    changes: readonly Change[],
    options?: {
      readonly safePoint?: boolean;
      readonly fallbackReasons?: ReadonlyMap<string, BindingFallbackReason>;
    },
  ): number;
  emitBindingEvents(events: readonly ConversationBindingWatchEvent[]): void;
  resetAndHydrateBranch(): void;
};

const REQUEST_ID_SHAPE = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

/** Rewind the Session to a quiescent `pointId`, forking a new branch with optional CAS & `operationId` idempotency. */
export async function executeSessionRewind(
  ctx: SessionTimelineContext,
  pointIdOrOptions: string | RewindOptions,
): Promise<RewindResult> {
  ctx.requireOpen();
  const opts: RewindOptions = typeof pointIdOrOptions === 'string'
    ? { pointId: pointIdOrOptions }
    : pointIdOrOptions;
  const { pointId, operationId, expectedHead } = opts;
  if (operationId !== undefined && (typeof operationId !== 'string' || !REQUEST_ID_SHAPE.test(operationId))) {
    throw new ServiceError('invalid-request-id', 400, { field: 'operationId' });
  }
  const opKey = operationId !== undefined ? `rewind-op:${operationId}` : undefined;
  const fingerprint = canonicalJson({ pointId, expectedHead: expectedHead ?? null });

  return await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    if (opKey !== undefined) {
      const existing = ctx.journal.records.get(opKey);
      if (isJsonObject(existing)) {
        if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
          const stored = existing.result as unknown as RewindResult;
          return { ...stored, replayed: true };
        }
        throw new ServiceError('request-id-conflict', 409, { operationId, pointId });
      }
    }

    // Entry compatibility guard: drifted sessions must explicitly `rebind()` before rewinding.
    const liveImpl = ctx.implementationStatus();
    if (liveImpl !== null && !liveImpl.compatible) {
      throw new ServiceError('implementation-incompatible', 409, liveImpl);
    }

    if (ctx.hasClosingConversations()) {
      throw new ServiceError('rewind-busy', 409, { reason: 'conversation-closing' });
    }
    const work = ctx.computeOpenWork();
    if (hasOpenWork(work)) {
      throw new ServiceError('rewind-busy', 409, { openWork: work });
    }
    const timeline = checkedTimeline(ctx.journal.records);
    const current = timeline.current;
    if (current === null) throw new ServiceError('corrupt-session', 503);
    if (expectedHead !== undefined && (current.branchId !== expectedHead.branchId || current.head !== expectedHead.head)) {
      throw new ServiceError('stale-branch', 409, {
        expected: expectedHead,
        actual: { branchId: current.branchId, head: current.head },
      });
    }
    const point = timeline.points.get(pointId);
    if (point === undefined) throw new ServiceError('rewind-point-not-found', 404, { pointId });
    const targetNode = timeline.nodes.get(point.nodeId);
    if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
    const oldBranch = timeline.branches.get(current.branchId);
    if (oldBranch === undefined) throw new ServiceError('corrupt-session', 503);

    const cutRange = visible(timeline, current.branchId, point.nodeId)
      ?? visibleForAnyBranch(timeline, point.nodeId);
    if (cutRange === null || cutRange.seqs === null) {
      throw new ServiceError('rewind-point-not-found', 404, { pointId });
    }
    const cutRecords = ctx.journal.branchView(cutRange.seqs);

    // Target branch referential integrity + v7 single-hash structural drift gate BEFORE committing `forkNode`.
    const surface = ctx.getSurface();
    const policy = ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK;
    const targetIntegrity = checkSessionReferentialIntegrity(cutRecords, surface, {
      policy,
      sessionId: ctx.sessionId,
      phase: 'rewind',
    });
    const liveSeeds = extractActiveBranchImplementationSeeds(ctx.getBranchRecords(), surface.defaultProfileId, {
      surface,
      policy,
      sessionId: ctx.sessionId,
      phase: 'rewind',
    });
    const targetSeeds = extractActiveBranchImplementationSeeds(cutRecords, surface.defaultProfileId, {
      surface,
      policy,
      sessionId: ctx.sessionId,
      phase: 'rewind',
    });

    const liveProfiles = new Set<string>([liveSeeds.rootProfileId, ...liveSeeds.seedProfileIds]);
    const liveModels = new Set<string>(liveSeeds.boundModelKeys);
    for (const pid of liveProfiles) {
      const prof = surface.profiles.get(pid);
      if (prof !== undefined) liveModels.add(prof.models.default);
    }

    const targetProfiles = new Set<string>([targetSeeds.rootProfileId, ...targetSeeds.seedProfileIds]);
    const targetModels = new Set<string>(targetSeeds.boundModelKeys);
    for (const pid of targetProfiles) {
      const prof = surface.profiles.get(pid);
      if (prof !== undefined) targetModels.add(prof.models.default);
    }

    let reintroducesEntity = false;
    for (const pid of targetProfiles) {
      if (!liveProfiles.has(pid)) {
        reintroducesEntity = true;
        break;
      }
    }
    if (!reintroducesEntity) {
      for (const m of targetModels) {
        if (!liveModels.has(m)) {
          reintroducesEntity = true;
          break;
        }
      }
    }

    const targetHash = ctx.computeAvailableHash(targetSeeds);
    const cutBindingRaw = cutRecords.get(BINDING_KEY);
    const cutBinding = cutBindingRaw !== undefined ? checkedBinding(cutBindingRaw) : undefined;
    const driftedOnReintroducedEntity =
      reintroducesEntity
      && cutBinding !== undefined
      && cutBinding.boundHash !== targetHash;

    if (!targetIntegrity.ok || driftedOnReintroducedEntity) {
      throw new ServiceError('implementation-incompatible', 409, {
        pointId,
        ...(cutBinding === undefined ? {} : { boundHash: cutBinding.boundHash }),
        availableHash: targetHash,
        compatible: false,
        ...(targetIntegrity.missingProfiles.length === 0 ? {} : { missingProfiles: targetIntegrity.missingProfiles }),
        ...(targetIntegrity.invalidModels.length === 0 ? {} : { invalidModels: targetIntegrity.invalidModels }),
        ...(targetIntegrity.invalidEfforts.length === 0 ? {} : { invalidEfforts: targetIntegrity.invalidEfforts }),
        ...(targetIntegrity.invalidFallbackBindings.length === 0 ? {} : { invalidFallbackBindings: targetIntegrity.invalidFallbackBindings }),
        ...(targetIntegrity.missingInstructionPresets.length === 0
          ? {}
          : { missingInstructionPresets: targetIntegrity.missingInstructionPresets }),
        ...(targetIntegrity.missingSettlePresets.length === 0
          ? {}
          : { missingSettlePresets: targetIntegrity.missingSettlePresets }),
        ...(driftedOnReintroducedEntity ? { reason: 'structural-drift' } : {}),
      });
    }

    const newBranchId = newRef();
    const forkNodeId = newRef();
    const nextSeq = ctx.journal.seq + 1;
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

    const rewindFallbackEvents: ConversationBindingWatchEvent[] = [];
    for (const key of cutRecords.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      const rec = parseConversationRecord(cid, cutRecords.get(key));
      // Materialize `bindingFallback` ONLY on `lifecycle !== 'closed'` conversations (closed remain immutable).
      const fb = rec.lifecycle !== 'closed' ? targetIntegrity.conversationFallbacks.get(cid) : undefined;
      if (fb !== undefined) {
        const prevEff = resolveEffectiveEffort(rec.activeBinding);
        const currEff = resolveEffectiveEffort(fb.binding);
        const prevMax = rec.activeBinding.maxOutputTokens ?? undefined;
        const currMax = fb.binding.maxOutputTokens ?? undefined;
        const changedFields: ConversationBindingChangedField[] = [];
        if (prevEff !== currEff) changedFields.push('effort');
        if (prevMax !== currMax) changedFields.push('maxOutputTokens');
        if (rec.activeBinding.model !== fb.binding.model) changedFields.push('model');
        if (changedFields.length > 0) {
          rewindFallbackEvents.push({
            type: 'conversation_binding',
            commitSeq: nextSeq,
            conversationId: cid,
            model: fb.binding.model,
            ...(currEff === null ? {} : { effort: currEff }),
            ...(currMax === undefined ? {} : { maxOutputTokens: currMax }),
            changedFields,
            fallbackReason: fb.reason,
          });
        }
        changes.push(conversationChange({ ...rec, activeBinding: fb.binding, activeBranchId: newBranchId }));
      } else {
        changes.push(conversationChange({ ...rec, activeBranchId: newBranchId }));
      }
    }

    // Preserve session-global mutable `session:meta.{metadata, updatedAt, maxSessionTokens}` in the `forkNode`
    // atomic commit batch while restoring target safe point's `foregroundConversationId`.
    const liveMeta = ctx.registry.meta;
    const cutMetaRaw = cutRecords.get(SESSION_META_KEY);
    if (cutMetaRaw !== undefined) {
      const cutMeta = parseSessionMeta(cutMetaRaw);
      const {
        metadata: _cutMetaObj,
        updatedAt: _cutUpdatedAt,
        maxSessionTokens: _cutMaxTokens,
        ...cutBase
      } = cutMeta;
      const preservedMeta: SessionMetaRecord = {
        ...cutBase,
        ...(liveMeta.metadata === undefined ? {} : { metadata: clone(liveMeta.metadata) }),
        ...(liveMeta.updatedAt === undefined ? {} : { updatedAt: liveMeta.updatedAt }),
        ...(liveMeta.maxSessionTokens === undefined ? {} : { maxSessionTokens: liveMeta.maxSessionTokens }),
      };
      changes.push(sessionMetaChange(preservedMeta));
    }

    // Target branch passed integrity & drift gate: reconcile `BINDING_KEY` to `targetHash`.
    if (cutBinding !== undefined) {
      changes.push({ id: BINDING_KEY, value: bindingRecord(targetHash, now()) });
    }

    ctx.journal.requestForcedPublication();
    ctx.journal.append(changes);
    ctx.setAvailableHash(targetHash);
    ctx.clearColdOpenDrifted();
    ctx.resetAndHydrateBranch();
    if (rewindFallbackEvents.length > 0) {
      ctx.emitBindingEvents(rewindFallbackEvents);
    }

    return result;
  });
}

/** Explicitly rebind this Session to the server's currently deployed implementation hash (requires quiescent session). */
export async function executeSessionRebind(
  ctx: SessionTimelineContext,
  options: RebindOptions = {},
): Promise<ImplementationView> {
  ctx.requireOpen();
  await ctx.commitMutex.run(async () => {
    ctx.requireOpen();
    if (ctx.hasClosingConversations()) {
      throw new ServiceError('session-busy', 409, { reason: 'conversation-closing' });
    }
    const work = ctx.computeOpenWork();
    if (hasOpenWork(work)) {
      throw new ServiceError('session-busy', 409, { openWork: work });
    }
    const surface = ctx.getSurface();
    const policy = ctx.bindingFallback ?? DEFAULT_BINDING_FALLBACK;
    const branchRecords = ctx.getBranchRecords();
    const integrity = checkSessionReferentialIntegrity(branchRecords, surface, {
      policy,
      sessionId: ctx.sessionId,
      phase: 'rebind',
    });
    if (integrity.missingProfiles.length > 0) {
      throw new ServiceError('profile-not-found', 404, { profileId: integrity.missingProfiles[0] });
    }
    if (integrity.invalidModels.length > 0) {
      throw new ServiceError('invalid-model', 400, integrity.invalidModels[0]);
    }
    if (integrity.invalidEfforts.length > 0) {
      throw new ServiceError('effort-not-allowed', 400, integrity.invalidEfforts[0]);
    }
    if (integrity.missingInstructionPresets.length > 0) {
      throw new ServiceError('invalid-instruction-preset', 400, integrity.missingInstructionPresets[0]);
    }
    if (integrity.missingSettlePresets.length > 0) {
      throw new ServiceError('invalid-settle-preset', 400, integrity.missingSettlePresets[0]);
    }
    if (options.expectedCommitSeq !== undefined && options.expectedCommitSeq !== ctx.journal.seq) {
      throw new ServiceError('stale-branch', 409, {
        expectedCommitSeq: options.expectedCommitSeq,
        actualCommitSeq: ctx.journal.seq,
      });
    }
    const seeds = extractActiveBranchImplementationSeeds(branchRecords, surface.defaultProfileId, {
      surface,
      policy,
      sessionId: ctx.sessionId,
      phase: 'rebind',
    });
    const availableHash = ctx.computeAvailableHash(seeds);
    if (options.expectedHash !== undefined && options.expectedHash !== availableHash) {
      throw new ServiceError('implementation-mismatch', 409, {
        expectedHash: options.expectedHash,
        availableHash,
      });
    }
    const changes: Change[] = [{ id: BINDING_KEY, value: bindingRecord(availableHash, now()) }];
    const updatedConvs: ConversationRecord[] = [];
    const fallbackReasons = new Map<string, BindingFallbackReason>();
    for (const [cid, fb] of integrity.conversationFallbacks) {
      const conv = ctx.registry.peek(cid);
      if (conv === undefined || conv.lifecycle === 'closed') continue;
      const updated: ConversationRecord = { ...conv, activeBinding: fb.binding };
      changes.push(conversationChange(updated));
      updatedConvs.push(updated);
      fallbackReasons.set(cid, fb.reason);
    }
    ctx.setAvailableHash(availableHash);
    ctx.clearColdOpenDrifted();
    ctx.commitInternal(changes, fallbackReasons.size > 0 ? { fallbackReasons } : undefined);
    for (const updated of updatedConvs) {
      ctx.registry.adoptConversation(updated);
    }
  });
  return ctx.implementationStatus()!;
}

/** Resolve the effective `CompactionViewRecord` on the current branch for one conversation. */
export function activeCompactionViewOnBranch(
  journal: Journal,
  branchRecords: ReadonlyMap<string, unknown>,
  cid: string,
): CompactionViewRecord | null {
  return resolveEffectiveCompactionView(
    branchRecords,
    cid,
    journal.seq,
    id => journal.firstCommitSeq(id),
  );
}

/** Return all `CompactionViewRecord`s on the current branch for one conversation ordered newest-first. */
export function allCompactionViewsOnBranch(
  branchRecords: ReadonlyMap<string, unknown>,
  cid: string,
): CompactionViewRecord[] {
  const prefix = compactionViewPrefixFor(cid);
  const out: CompactionViewRecord[] = [];
  for (const key of branchRecords.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = branchRecords.get(key);
    if (isJsonObject(value)) {
      out.push(value as unknown as CompactionViewRecord);
    }
  }
  out.sort((a, b) => b.coveredThroughSeq - a.coveredThroughSeq);
  return out;
}

/** Compute the live quiescence snapshot (`OpenWork`) across all conversations, drivers, calls, interactions, and sidebands. */
export function computeSessionOpenWork(params: {
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly interactionChannel: InteractionChannelImpl;
  readonly inFlightSidebands: ReadonlyMap<string, string>;
  readonly closed: boolean;
  readonly hasClosingConversations?: boolean;
}): OpenWork {
  const {
    registry,
    drivers,
    branchRecords,
    interactionChannel,
    inFlightSidebands,
    closed,
    hasClosingConversations = false,
  } = params;
  let activeConversations = 0;
  let queuedInputs = 0;
  let pendingEvents = 0;
  for (const conv of registry.all()) {
    if (conv.lifecycle === 'active') activeConversations += 1;
    pendingEvents += conv.stagedEvents.length;
    const driverQueued = drivers.get(conv.conversationId)?.queuedCount ?? 0;
    const durableQueued = loadQueuedPendingDirectives(branchRecords, conv.conversationId).length;
    queuedInputs += Math.max(driverQueued, durableQueued);
  }
  queuedInputs += countQueuedInbox(branchRecords);
  let unpairedCalls = 0;
  let openDelegations = 0;
  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.calls()) {
      if (slot.meta.status === 'running') unpairedCalls += 1;
    }
    for (const slot of metaView.lifecycleByKind('delegation')) {
      if (isOpenDelegationStatus(slot.meta.status)) openDelegations += 1;
    }
  } else {
    for (const key of branchRecords.keys()) {
      if (key.startsWith('call:')) {
        const value = branchRecords.get(key);
        if (isJsonObject(value) && value.status === 'running') unpairedCalls += 1;
      } else if (key.startsWith(DELEGATION_PREFIX)) {
        const value = branchRecords.get(key);
        if (isJsonObject(value) && typeof value.status === 'string' && isOpenDelegationStatus(value.status)) {
          openDelegations += 1;
        }
      }
    }
  }
  let inFlightCompactions = 0;
  for (const driver of drivers.values()) {
    if (driver.compaction.isInFlight()) inFlightCompactions += 1;
  }
  const reparenting = hasActiveSubtreeReparentIntent(branchRecords);
  return {
    activeConversations,
    unpairedCalls,
    queuedInputs,
    pendingInteractions: interactionChannel.pendingCount(),
    inFlightSidebands: inFlightSidebands.size + inFlightCompactions,
    pendingEvents,
    openDelegations,
    closing: closed || hasClosingConversations || hasActiveSubtreeCloseIntent(branchRecords),
    ...(reparenting ? { reparenting: true } : {}),
  };
}
