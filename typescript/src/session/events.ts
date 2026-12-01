/** Session external event ingestion (`postEvent` coalescing + 3-state wake) and committed WatchStream fan-out. */
import { ServiceError } from '../errors/serviceError.js';
import type { ActivityView } from '../observation/activity.js';
import type { DeltaBody } from '../observation/observation.js';
import { extractToolEvents } from '../observation/toolEvents.js';
import type { SessionWatchObserver } from '../observation/watch.js';
import { BINDING_KEY } from '../records/binding.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  CONV_PREFIX,
  CONVERSATION_PREFIX,
  inboxChange,
  parseConversationRecord,
  parseTurnKey,
  SESSION_META_KEY,
  SESSION_OVERRIDES_KEY,
  SIDEBAND_PREFIX,
  type ConversationRecord,
  type PauseReason,
  type ReActPhase,
  type TurnRecord,
} from '../records/conversation.js';
import { INTERACTION_PREFIX, parseInteraction } from '../records/interaction.js';
import { parseTaskBoardKey, parseTaskBoardRecord } from '../records/taskBoard.js';
import {
  assertSessionArtifactRefsReachable,
  prepareHostPostEvent,
  validatePostEventInput,
  type PostEventDelivery,
  type PostEventOptions,
  type PostEventResult,
} from '../runtime/collaboration/inbox.js';
import type { CompactionLifecycleEvent } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { Change } from '../storage/journal.js';
import type { CommitMutex } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

export type SessionPostEventOptions = PostEventOptions & {
  readonly conversationId?: string;
};

export type PostEventContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly interactionChannel: InteractionChannelImpl;
  readonly inFlightPostEvents: Map<string, { fingerprint: string; promise: Promise<PostEventResult> }>;
  requireOpen(): void;
  requireCompatible(): void;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  currentSeq(): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  commitInternal(changes: readonly Change[]): number;
};

/** Commit a non-human external asynchronous event into a conversation's durable Inbox with coalescing & 3-state wake. */
export async function executeSessionPostEvent(
  ctx: PostEventContext,
  conversationId: string,
  options: PostEventOptions,
): Promise<PostEventResult> {
  ctx.requireOpen();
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
    const inFlight = ctx.inFlightPostEvents.get(idemKey);
    if (inFlight !== undefined) {
      if (inFlight.fingerprint !== fingerprint) {
        throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
      }
      const res = await inFlight.promise;
      return { ...res, replayed: true };
    }
  }

  const workPromise = ctx.commitMutex.run(async (): Promise<PostEventResult> => {
    ctx.requireOpen();
    const branchRecords = ctx.getBranchRecords();
    if (idemKey !== undefined) {
      const existing = branchRecords.get(idemKey);
      if (isJsonObject(existing)) {
        if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
          return { ...(clone(existing.result) as PostEventResult), replayed: true };
        }
        throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
      }
    }

    const conv = ctx.registry.peek(conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    if (conv.lifecycle === 'closed') {
      throw new ServiceError('target-closed', 409, { conversationId });
    }
    ctx.requireCompatible();
    assertSessionArtifactRefsReachable(branchRecords, validated.artifactRefs);

    const hasPendingAskUser = ctx.interactionChannel
      .listPending({ conversationId })
      .some(item => item.kind === 'ask_user');
    const isProtectedHumanWait = conv.lifecycle === 'paused' || hasPendingAskUser;
    const driver = ctx.ensureDriver(conversationId);

    const stamp = now();
    const prepared = prepareHostPostEvent(branchRecords, conversationId, validated, stamp);
    const effectiveWake = prepared.record.wake ?? validated.wake;
    const predictedSeq = ctx.currentSeq() + 1;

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
        commitSeq: ctx.currentSeq(),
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
    ctx.commitInternal(changes);

    if (woke) {
      driver.notifyBoundary();
      ctx.registry.waitGraph.notify(conversationId);
    }

    return result;
  });

  if (idemKey === undefined) {
    return await workPromise;
  }
  ctx.inFlightPostEvents.set(idemKey, { fingerprint, promise: workPromise });
  try {
    return await workPromise;
  } finally {
    if (ctx.inFlightPostEvents.get(idemKey)?.promise === workPromise) {
      ctx.inFlightPostEvents.delete(idemKey);
    }
  }
}

/** Identify which conversations (or session-wide records) a committed change batch touched. */
export function collectTouchedConversationIds(
  branchRecords: ReadonlyMap<string, unknown>,
  changes: readonly Change[],
): { readonly touchedCids: Set<string>; readonly touchedSessionWide: boolean } {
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
      const metaView = getBranchMetaView(branchRecords);
      if (metaView !== undefined) {
        const reqCid = metaView.requestByRef(reqRef)?.meta.conversationId;
        if (typeof reqCid === 'string') touchedCids.add(reqCid);
        continue;
      }
      const req = branchRecords.get(`request:${reqRef}`);
      if (isJsonObject(req) && isJsonObject(req.owner) && typeof req.owner.conversationId === 'string') {
        touchedCids.add(req.owner.conversationId);
      }
    }
  }
  return { touchedCids, touchedSessionWide };
}

export function effectivePhaseOf(
  drivers: ReadonlyMap<string, ConversationTurnDriver>,
  cid: string,
  rec: ConversationRecord,
): ReActPhase {
  if (rec.lifecycle === 'closed') return 'Closed';
  if (rec.lifecycle === 'paused') return 'Paused';
  if (rec.lifecycle === 'idle') return 'Idle';
  const livePhase = drivers.get(cid)?.phase;
  if (livePhase === undefined || livePhase === 'Idle' || livePhase === 'Paused' || livePhase === 'Closed') {
    return 'Sampling';
  }
  return livePhase;
}

export type WatchPublishContext = {
  readonly watchers: ReadonlySet<SessionWatchObserver>;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly lastPublishedConvState: Map<string, string>;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  activity(conversationId?: string): ActivityView;
};

/** Publish committed activity, turn lifecycle, conversation state, tool, interaction, and task board WatchEvents. */
export function publishSessionWatchEvents(
  ctx: WatchPublishContext,
  seq: number,
  changes: readonly Change[],
): void {
  if (ctx.watchers.size === 0) return;
  const branchRecords = ctx.getBranchRecords();
  const changedIds = changes.map(c => c.id);
  const { touchedCids, touchedSessionWide } = collectTouchedConversationIds(branchRecords, changes);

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
    const rawConv = branchRecords.get(`${CONVERSATION_PREFIX}${cid}`);
    if (rawConv === undefined) continue;
    const rec = parseConversationRecord(cid, rawConv);
    const phase = effectivePhaseOf(ctx.drivers, cid, rec);
    const stateKey = JSON.stringify([rec.lifecycle, phase, rec.pauseReason ?? null, rec.pauseNote ?? null, rec.activeTurnId]);
    if (ctx.lastPublishedConvState.get(cid) !== stateKey) {
      ctx.lastPublishedConvState.set(cid, stateKey);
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

  for (const watcher of [...ctx.watchers]) {
    try {
      const matchesCid = (cid: string): boolean =>
        watcher.conversationId === undefined || watcher.conversationId === cid;

      if (watcher.conversationId === undefined || touchedSessionWide || touchedCids.has(watcher.conversationId)) {
        const view = ctx.activity(watcher.conversationId);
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

      for (const toolEvent of extractToolEvents(branchRecords, seq, changedIds, watcher.conversationId)) {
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

/** Fan out transient streaming `delta` preview events to matching session watchers. */
export function emitDeltaWatchEvent(
  watchers: ReadonlySet<SessionWatchObserver>,
  conversationId: string,
  turnId: string,
  delta: DeltaBody | null,
): void {
  if (delta === null || watchers.size === 0) return;
  for (const watcher of [...watchers]) {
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
}

/** Fan out transient `tool_progress` reports to matching session watchers. */
export function emitToolProgressWatchEvent(
  watchers: ReadonlySet<SessionWatchObserver>,
  conversationId: string,
  turnId: string,
  callRef: string,
  name: string,
  summary: string,
): void {
  if (watchers.size === 0) return;
  for (const watcher of [...watchers]) {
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
}

/** Fan out transient `compaction_started` / `compaction_settled` events to matching session watchers. */
export function emitCompactionWatchEvent(
  watchers: ReadonlySet<SessionWatchObserver>,
  ev: CompactionLifecycleEvent,
): void {
  if (watchers.size === 0) return;
  for (const watcher of [...watchers]) {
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
}
