/** Session Timeline commit decoration, safe points, rewind, rebind, and cross-branch referential scanning. */
import { ServiceError } from '../errors/serviceError.js';
import type { ImplementationView } from '../observation/views.js';
import { BINDING_KEY, bindingRecord, checkedBinding } from '../records/binding.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  compactionViewPrefixFor,
  CONVERSATION_PREFIX,
  conversationChange,
  loadQueuedPendingDirectives,
  parseConversationRecord,
  type CompactionViewRecord,
  type PendingDirectiveRecord,
} from '../records/conversation.js';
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
  checkSessionReferentialIntegrity,
  extractActiveBranchImplementationSeeds,
  type ActiveBranchImplementationSeeds,
} from '../surface/implementation.js';
import type { CommitMutex, HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, isJsonObject } from '../util/json.js';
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

/** Collect every profileId referenced by any conversation version across all timeline branches. */
export function collectPersistedProfileIdsAllBranches(
  journal: Journal,
  registry: ConversationRegistry,
): Set<string> {
  const profileIds = new Set<string>();
  for (const conv of registry.all()) {
    profileIds.add(conv.profileKey);
  }
  const convRefs = journal.allPhysicalConversationRefs();
  if (convRefs.length > 0) {
    for (const slot of convRefs) {
      if (slot.meta.profileKey !== undefined) profileIds.add(slot.meta.profileKey);
    }
    return profileIds;
  }
  for (const key of journal.records.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    for (const ver of journal.versions(key)) {
      if (!isJsonObject(ver.value)) continue;
      profileIds.add(parseConversationRecord(cid, ver.value).profileKey);
    }
  }
  return profileIds;
}

/** Collect every `(conversationId, profileKey, model)` pair referenced across all branches & queued directives. */
export function collectReferencedModelsAllBranches(
  journal: Journal,
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }> {
  const seen = new Set<string>();
  const out: Array<{ readonly conversationId: string; readonly profileKey: string; readonly model: string }> = [];
  const add = (conversationId: string, profileKey: string, model: string): void => {
    const k = `${conversationId}\0${profileKey}\0${model}`;
    if (!seen.has(k)) {
      seen.add(k);
      out.push({ conversationId, profileKey, model });
    }
  };

  const convRefs = journal.allPhysicalConversationRefs();
  if (convRefs.length > 0) {
    for (const slot of convRefs) {
      if (slot.meta.profileKey !== undefined && slot.meta.model !== undefined) {
        add(slot.meta.cid, slot.meta.profileKey, slot.meta.model);
      }
    }
  } else {
    for (const key of journal.records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      for (const ver of journal.versions(key)) {
        if (!isJsonObject(ver.value)) continue;
        const rec = parseConversationRecord(cid, ver.value);
        add(cid, rec.profileKey, rec.activeBinding.model);
      }
    }
  }

  const scanQueuedDirectives = (snap: ReadonlyMap<string, unknown>): void => {
    const metaView = getBranchMetaView(snap);
    if (metaView !== undefined) {
      for (const slot of metaView.lifecycleByKind('pending-directive')) {
        if (slot.meta.status !== 'queued') continue;
        const raw = snap.get(slot.meta.id);
        if (!isJsonObject(raw) || raw.status !== 'queued') continue;
        const rec = raw as unknown as PendingDirectiveRecord;
        const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
        const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
          ? convRaw.profileKey
          : registry.peek(rec.conversationId)?.profileKey;
        if (profileKey !== undefined && typeof rec.nextBinding?.model === 'string') {
          add(rec.conversationId, profileKey, rec.nextBinding.model);
        }
      }
      return;
    }
    for (const key of snap.keys()) {
      if (!key.includes(':pending-directive:')) continue;
      const raw = snap.get(key);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
      const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
        ? convRaw.profileKey
        : registry.peek(rec.conversationId)?.profileKey;
      if (profileKey !== undefined && typeof rec.nextBinding?.model === 'string') {
        add(rec.conversationId, profileKey, rec.nextBinding.model);
      }
    }
  };

  scanQueuedDirectives(branchRecords);
  const timeline = checkedTimeline(journal.records);
  for (const branch of timeline.branches.values()) {
    const range = visible(timeline, branch.branchId);
    if (range === null) continue;
    const snap = journal.branchView(range.seqs);
    scanQueuedDirectives(snap);
  }

  return out;
}

/** Collect every `(conversationId, profileKey, preset)` instructionPreset and settlePreset referenced across all branches & queued directives. */
export function collectReferencedPresetsAllBranches(
  journal: Journal,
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

  const convRefs = journal.allPhysicalConversationRefs();
  if (convRefs.length > 0) {
    for (const slot of convRefs) {
      if (slot.meta.profileKey === undefined) continue;
      if (slot.meta.instructionPreset !== undefined) {
        addInst(slot.meta.cid, slot.meta.profileKey, slot.meta.instructionPreset);
      }
      if (slot.meta.settlePreset !== undefined) {
        addSettle(slot.meta.cid, slot.meta.profileKey, slot.meta.settlePreset);
      }
    }
  } else {
    for (const key of journal.records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      for (const ver of journal.versions(key)) {
        if (!isJsonObject(ver.value)) continue;
        const rec = parseConversationRecord(cid, ver.value);
        if (rec.activeBinding.instructionPreset !== undefined) {
          addInst(cid, rec.profileKey, rec.activeBinding.instructionPreset);
        }
        if (typeof rec.activeBinding.settlePreset === 'string') {
          addSettle(cid, rec.profileKey, rec.activeBinding.settlePreset);
        }
      }
    }
  }

  const scanQueued = (snap: ReadonlyMap<string, unknown>): void => {
    const metaView = getBranchMetaView(snap);
    if (metaView !== undefined) {
      for (const slot of metaView.lifecycleByKind('pending-directive')) {
        if (slot.meta.status !== 'queued') continue;
        const raw = snap.get(slot.meta.id);
        if (!isJsonObject(raw) || raw.status !== 'queued') continue;
        const rec = raw as unknown as PendingDirectiveRecord;
        const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
        const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
          ? convRaw.profileKey
          : registry.peek(rec.conversationId)?.profileKey;
        if (profileKey === undefined || rec.nextBinding === undefined) continue;
        if (typeof rec.nextBinding.instructionPreset === 'string') {
          addInst(rec.conversationId, profileKey, rec.nextBinding.instructionPreset);
        }
        if (typeof rec.nextBinding.settlePreset === 'string') {
          addSettle(rec.conversationId, profileKey, rec.nextBinding.settlePreset);
        }
      }
      return;
    }
    for (const key of snap.keys()) {
      if (!key.includes(':pending-directive:')) continue;
      const raw = snap.get(key);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
      const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
        ? convRaw.profileKey
        : registry.peek(rec.conversationId)?.profileKey;
      if (profileKey === undefined || rec.nextBinding === undefined) continue;
      if (typeof rec.nextBinding.instructionPreset === 'string') {
        addInst(rec.conversationId, profileKey, rec.nextBinding.instructionPreset);
      }
      if (typeof rec.nextBinding.settlePreset === 'string') {
        addSettle(rec.conversationId, profileKey, rec.nextBinding.settlePreset);
      }
    }
  };

  scanQueued(branchRecords);
  const timeline = checkedTimeline(journal.records);
  for (const branch of timeline.branches.values()) {
    const range = visible(timeline, branch.branchId);
    if (range === null) continue;
    const snap = journal.branchView(range.seqs);
    scanQueued(snap);
  }

  return { instructionPresets, settlePresets };
}

/** Collect every `(conversationId, profileKey, skillId)` pinned in `activeBinding.loadedSkills` across all branches & queued directives. */
export function collectReferencedSkillsAllBranches(
  journal: Journal,
  branchRecords: ReadonlyMap<string, unknown>,
  registry: ConversationRegistry,
): Array<{ readonly conversationId: string; readonly profileKey: string; readonly skillId: string }> {
  const seen = new Set<string>();
  const out: Array<{ readonly conversationId: string; readonly profileKey: string; readonly skillId: string }> = [];
  const add = (conversationId: string, profileKey: string, skillId: string): void => {
    const k = `${conversationId}\0${profileKey}\0${skillId}`;
    if (!seen.has(k)) {
      seen.add(k);
      out.push({ conversationId, profileKey, skillId });
    }
  };

  const convRefs = journal.allPhysicalConversationRefs();
  if (convRefs.length > 0) {
    for (const slot of convRefs) {
      if (slot.meta.profileKey === undefined || slot.meta.loadedSkills === undefined) continue;
      for (const sid of slot.meta.loadedSkills) {
        add(slot.meta.cid, slot.meta.profileKey, sid);
      }
    }
  } else {
    for (const key of journal.records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      for (const ver of journal.versions(key)) {
        if (!isJsonObject(ver.value)) continue;
        const rec = parseConversationRecord(cid, ver.value);
        for (const sid of rec.activeBinding.loadedSkills) {
          add(cid, rec.profileKey, sid);
        }
      }
    }
  }

  const scanQueued = (snap: ReadonlyMap<string, unknown>): void => {
    const metaView = getBranchMetaView(snap);
    if (metaView !== undefined) {
      for (const slot of metaView.lifecycleByKind('pending-directive')) {
        if (slot.meta.status !== 'queued') continue;
        const raw = snap.get(slot.meta.id);
        if (!isJsonObject(raw) || raw.status !== 'queued') continue;
        const rec = raw as unknown as PendingDirectiveRecord;
        const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
        const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
          ? convRaw.profileKey
          : registry.peek(rec.conversationId)?.profileKey;
        if (profileKey === undefined || rec.nextBinding === undefined) continue;
        if (Array.isArray(rec.nextBinding.loadedSkills)) {
          for (const sid of rec.nextBinding.loadedSkills) {
            if (typeof sid === 'string') add(rec.conversationId, profileKey, sid);
          }
        }
      }
      return;
    }
    for (const key of snap.keys()) {
      if (!key.includes(':pending-directive:')) continue;
      const raw = snap.get(key);
      if (!isJsonObject(raw) || raw.status !== 'queued') continue;
      const rec = raw as unknown as PendingDirectiveRecord;
      const convRaw = snap.get(`${CONVERSATION_PREFIX}${rec.conversationId}`);
      const profileKey = isJsonObject(convRaw) && typeof convRaw.profileKey === 'string'
        ? convRaw.profileKey
        : registry.peek(rec.conversationId)?.profileKey;
      if (profileKey === undefined || rec.nextBinding === undefined) continue;
      if (Array.isArray(rec.nextBinding.loadedSkills)) {
        for (const sid of rec.nextBinding.loadedSkills) {
          if (typeof sid === 'string') add(rec.conversationId, profileKey, sid);
        }
      }
    }
  };

  scanQueued(branchRecords);
  const timeline = checkedTimeline(journal.records);
  for (const branch of timeline.branches.values()) {
    const range = visible(timeline, branch.branchId);
    if (range === null) continue;
    const snap = journal.branchView(range.seqs);
    scanQueued(snap);
  }

  return out;
}

export type SessionTimelineContext = {
  readonly journal: Journal;
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  requireOpen(): void;
  computeOpenWork(): OpenWork;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  getSurface(): HostSurfaceSnapshot;
  getAvailableHash(): string;
  setAvailableHash(hash: string): void;
  computeAvailableHash(seeds: ActiveBranchImplementationSeeds): string;
  implementationStatus(): ImplementationView | null;
  commitInternal(changes: readonly Change[]): number;
  resetAndHydrateBranch(): void;
};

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

    const work = ctx.computeOpenWork();
    if (hasOpenWork(work)) {
      throw new ServiceError('session-busy', 409, { openWork: work });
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
    if (point === undefined) throw new ServiceError('point-not-found', 404, { pointId });
    const targetNode = timeline.nodes.get(point.nodeId);
    if (targetNode === undefined) throw new ServiceError('corrupt-session', 503);
    const oldBranch = timeline.branches.get(current.branchId);
    if (oldBranch === undefined) throw new ServiceError('corrupt-session', 503);

    const cutRange = visible(timeline, current.branchId, point.nodeId)
      ?? visibleForAnyBranch(timeline, point.nodeId);
    if (cutRange === null || cutRange.seqs === null) {
      throw new ServiceError('point-not-found', 404, { pointId });
    }
    const cutRecords = ctx.journal.branchView(cutRange.seqs);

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

    for (const key of cutRecords.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const cid = key.slice(CONVERSATION_PREFIX.length);
      const rec = parseConversationRecord(cid, cutRecords.get(key));
      changes.push(conversationChange({ ...rec, activeBranchId: newBranchId }));
    }

    // Reconcile `BINDING_KEY` and `currentAvailableHash` against the target branch's active-branch seeds.
    // Never launder an offline structurally drifted or referentially invalid frozen branch into `compatible: true`!
    const surface = ctx.getSurface();
    const targetSeeds = extractActiveBranchImplementationSeeds(cutRecords, surface.defaultProfileId);
    const targetHash = ctx.computeAvailableHash(targetSeeds);
    const targetIntegrity = checkSessionReferentialIntegrity(cutRecords, surface);
    const cutBindingRaw = cutRecords.get(BINDING_KEY);
    if (cutBindingRaw !== undefined) {
      const cutBinding = checkedBinding(cutBindingRaw);
      if (targetIntegrity.ok && cutBinding.boundHash === targetHash) {
        changes.push({ id: BINDING_KEY, value: bindingRecord(targetHash, now()) });
      } else {
        // Restore historical binding so structural/referential drift stays visible (`compatible: false`).
        changes.push({ id: BINDING_KEY, value: cutBinding });
      }
    }

    ctx.journal.requestForcedPublication();
    ctx.journal.append(changes);
    ctx.setAvailableHash(targetHash);
    ctx.resetAndHydrateBranch();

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
    const work = ctx.computeOpenWork();
    if (hasOpenWork(work)) {
      throw new ServiceError('session-busy', 409, { openWork: work });
    }
    const surface = ctx.getSurface();
    const branchRecords = ctx.getBranchRecords();
    const integrity = checkSessionReferentialIntegrity(branchRecords, surface);
    if (integrity.missingProfiles.length > 0) {
      throw new ServiceError('profile-not-found', 404, { profileId: integrity.missingProfiles[0] });
    }
    if (integrity.invalidModels.length > 0) {
      throw new ServiceError('invalid-model', 400, integrity.invalidModels[0]);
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
    const seeds = extractActiveBranchImplementationSeeds(branchRecords, surface.defaultProfileId);
    const availableHash = ctx.computeAvailableHash(seeds);
    if (options.expectedHash !== undefined && options.expectedHash !== availableHash) {
      throw new ServiceError('implementation-mismatch', 409, {
        expectedHash: options.expectedHash,
        availableHash,
      });
    }
    ctx.setAvailableHash(availableHash);
    ctx.commitInternal([{ id: BINDING_KEY, value: bindingRecord(availableHash, now()) }]);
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
  readonly inFlightSidebands: ReadonlySet<string>;
  readonly closed: boolean;
}): OpenWork {
  const { registry, drivers, branchRecords, interactionChannel, inFlightSidebands, closed } = params;
  let activeConversations = 0;
  let queuedInputs = 0;
  let pendingBackfills = 0;
  for (const conv of registry.all()) {
    if (conv.lifecycle === 'active') activeConversations += 1;
    pendingBackfills += conv.stagedBackfills.length;
    const driverQueued = drivers.get(conv.conversationId)?.queuedCount ?? 0;
    const durableQueued = loadQueuedPendingDirectives(branchRecords, conv.conversationId).length;
    queuedInputs += Math.max(driverQueued, durableQueued);
  }
  queuedInputs += countQueuedInbox(branchRecords);
  let unpairedCalls = 0;
  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    for (const slot of metaView.calls()) {
      if (slot.meta.status === 'running') unpairedCalls += 1;
    }
  } else {
    for (const key of branchRecords.keys()) {
      if (!key.startsWith('call:')) continue;
      const value = branchRecords.get(key);
      if (isJsonObject(value) && value.status === 'running') unpairedCalls += 1;
    }
  }
  let inFlightCompactions = 0;
  for (const driver of drivers.values()) {
    if (driver.compaction.isInFlight()) inFlightCompactions += 1;
  }
  return {
    activeConversations,
    unpairedCalls,
    queuedInputs,
    pendingInteractions: interactionChannel.pendingCount(),
    inFlightSidebands: inFlightSidebands.size + inFlightCompactions,
    pendingBackfills,
    closing: closed,
  };
}
