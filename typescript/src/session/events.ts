/** Session external inbox ingestion (`postToInbox` coalescing + 3-state wake) and committed WatchStream fan-out. */
import { ServiceError } from '../errors/serviceError.js';
import type { Usage, UsageField } from '../llm/types.js';
import { usageFields } from '../llm/usage.js';
import type { ActivityView } from '../observation/activity.js';
import type { DeltaBody } from '../observation/observation.js';
import { extractToolEvents } from '../observation/toolEvents.js';
import type {
  AttemptRetryWatchEvent,
  ConversationBindingChangedField,
  ConversationBindingWatchEvent,
  SessionWatchObserver,
  UsageWatchEvent,
  WatchEvent,
  WatchUsageAttemptStatus,
} from '../observation/watch.js';
import { parseAttemptKey } from '../records/attempt.js';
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
  type ActiveBinding,
  type ConversationRecord,
  type PauseReason,
  type ReActPhase,
  type TurnRecord,
} from '../records/conversation.js';
import { DELEGATION_PREFIX } from '../records/delegation.js';
import { INTERACTION_PREFIX, parseInteraction } from '../records/interaction.js';
import { parseTaskBoardKey, parseTaskBoardRecord } from '../records/taskBoard.js';
import {
  assertSessionArtifactRefsReachable,
  prepareHostPostToInbox,
  validatePostToInboxInput,
  type PostToInboxDelivery,
  type PostToInboxOptions,
  type PostToInboxResult,
} from '../runtime/collaboration/inbox.js';
import type { RequestPurpose } from '../runtime/context/request.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { CompactionLifecycleEvent } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { Change } from '../storage/journal.js';
import type { BindingFallbackReason } from '../surface/bindingFallback.js';
import type { CommitMutex } from '../surface/concurrency.js';
import { newRef } from '../util/ids.js';
import { canonicalJson, clone, isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import type { ConversationRegistry } from './registry.js';

export type SessionPostToInboxOptions = PostToInboxOptions & {
  readonly conversationId?: string;
};

export type PostToInboxContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly interactionChannel: InteractionChannelImpl;
  readonly inFlightPostToInbox: Map<string, { fingerprint: string; promise: Promise<PostToInboxResult> }>;
  requireOpen(): void;
  requireCompatible(): void;
  isClosing(conversationId: string): boolean;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  currentSeq(): number;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  commitInternal(changes: readonly Change[]): number;
};

/** Commit a non-human external asynchronous inbox message into a conversation's durable Inbox with coalescing & 3-state wake. */
export async function executeSessionPostToInbox(
  ctx: PostToInboxContext,
  conversationId: string,
  options: PostToInboxOptions,
): Promise<PostToInboxResult> {
  ctx.requireOpen();
  const validated = validatePostToInboxInput(options);
  const fingerprint = canonicalJson({
    source: validated.source,
    content: validated.content,
    data: validated.data ?? null,
    artifactRefs: validated.artifactRefs ?? null,
    coalesceKey: validated.coalesceKey ?? null,
    wake: validated.wake,
  });
  // Preserve v7 journal idempotency key format `post-event:<cid>:<rid>` for seamless v7 volume compatibility.
  const idemKey = validated.requestId === undefined
    ? undefined
    : `post-event:${conversationId}:${validated.requestId}`;

  if (idemKey !== undefined) {
    const inFlight = ctx.inFlightPostToInbox.get(idemKey);
    if (inFlight !== undefined) {
      if (inFlight.fingerprint !== fingerprint) {
        throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
      }
      const res = await inFlight.promise;
      return { ...res, replayed: true };
    }
  }

  const workPromise = ctx.commitMutex.run(async (): Promise<PostToInboxResult> => {
    ctx.requireOpen();
    const branchRecords = ctx.getBranchRecords();
    if (idemKey !== undefined) {
      const existing = branchRecords.get(idemKey);
      if (isJsonObject(existing)) {
        if (existing.fingerprint === fingerprint && isJsonObject(existing.result)) {
          return { ...(clone(existing.result) as PostToInboxResult), replayed: true };
        }
        throw new ServiceError('request-id-conflict', 409, { requestId: validated.requestId, conversationId });
      }
    }

    const conv = ctx.registry.peek(conversationId);
    if (conv === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId });
    }
    if (conv.lifecycle === 'closed' || ctx.isClosing(conversationId)) {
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
    const prepared = prepareHostPostToInbox(branchRecords, conversationId, validated, stamp);
    const effectiveWake = prepared.record.wake ?? validated.wake;
    const predictedSeq = ctx.currentSeq() + 1;

    if (conv.lifecycle === 'idle' && !driver.isRunning && !isProtectedHumanWait && effectiveWake === 'always') {
      let capturedResult: PostToInboxResult | null = null;
      const turnRequestId = validated.requestId ?? newRef();
      const wokenTurnId = driver.wakeForPendingWork('inbox', {
        requestId: turnRequestId,
        buildExtraChanges: turnId => {
          const res: PostToInboxResult = {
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

    const delivery: PostToInboxDelivery = conv.lifecycle === 'paused'
      ? 'queued_paused'
      : conv.lifecycle === 'idle' && !driver.isRunning
        ? 'queued_idle'
        : 'queued_active_turn';
    const woke = delivery === 'queued_active_turn' && !isProtectedHumanWait && effectiveWake !== 'never';
    const result: PostToInboxResult = {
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
  ctx.inFlightPostToInbox.set(idemKey, { fingerprint, promise: workPromise });
  try {
    return await workPromise;
  } finally {
    if (ctx.inFlightPostToInbox.get(idemKey)?.promise === workPromise) {
      ctx.inFlightPostToInbox.delete(idemKey);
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
    if (id.startsWith(DELEGATION_PREFIX) && isJsonObject(change.value)) {
      if (typeof change.value.delegatorConversationId === 'string') {
        touchedCids.add(change.value.delegatorConversationId);
      }
      if (typeof change.value.targetConversationId === 'string') {
        touchedCids.add(change.value.targetConversationId);
      }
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

const TERMINAL_USAGE_STATUSES: ReadonlySet<WatchUsageAttemptStatus> = new Set([
  'succeeded',
  'failed',
  'cancelled',
]);

const VALID_USAGE_PURPOSES: ReadonlySet<RequestPurpose> = new Set([
  'turn',
  'sideband',
  'probe',
  'compaction',
  'recall',
]);

function extractUsageEvents(
  branchRecords: ReadonlyMap<string, unknown>,
  seq: number,
  changes: readonly Change[],
  prevAttemptStatuses?: ReadonlyMap<string, string | undefined>,
): UsageWatchEvent[] {
  const sameBatchRequests = new Map<
    string,
    { readonly conversationId: string; readonly turnId?: string; readonly model: string; readonly purpose: string }
  >();
  for (const ch of changes) {
    if (!ch.id.startsWith('request:') || !isJsonObject(ch.value)) continue;
    const reqRef = ch.id.slice('request:'.length);
    if (reqRef.length === 0) continue;
    const owner = isJsonObject(ch.value.owner) ? ch.value.owner : null;
    const cid = owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : '';
    const tid = owner !== null && typeof owner.turnId === 'string' && owner.turnId.length > 0 ? owner.turnId : undefined;
    const model = typeof ch.value.model === 'string' ? ch.value.model : '';
    const purpose = typeof ch.value.purpose === 'string' ? ch.value.purpose : '';
    sameBatchRequests.set(reqRef, {
      conversationId: cid,
      ...(tid === undefined ? {} : { turnId: tid }),
      model,
      purpose,
    });
  }

  const metaView = getBranchMetaView(branchRecords);
  const events: UsageWatchEvent[] = [];

  for (const ch of changes) {
    const identity = parseAttemptKey(ch.id);
    if (identity === null || !isJsonObject(ch.value)) continue;
    const status = ch.value.status;
    if (typeof status !== 'string' || !TERMINAL_USAGE_STATUSES.has(status as WatchUsageAttemptStatus)) continue;
    if (prevAttemptStatuses !== undefined && prevAttemptStatuses.get(ch.id) === status) continue;

    const attemptNum = identity.number ?? (typeof ch.value.number === 'number' ? ch.value.number : 0);
    if (!Number.isSafeInteger(attemptNum) || attemptNum < 1) continue;

    if (!isJsonObject(ch.value.usage)) continue;
    const filteredUsage: Record<string, number> = {};
    for (const field of usageFields) {
      const v = ch.value.usage[field];
      if (typeof v === 'number' && Number.isSafeInteger(v) && v >= 0) {
        filteredUsage[field] = v;
      }
    }
    if (Object.keys(filteredUsage).length === 0) continue;

    let filteredFinalFields: UsageField[] | undefined;
    if (Array.isArray(ch.value.finalFields)) {
      const seen = new Set<UsageField>();
      const validFinals: UsageField[] = [];
      for (const f of ch.value.finalFields) {
        if (
          typeof f === 'string'
          && (usageFields as readonly string[]).includes(f)
          && Object.hasOwn(filteredUsage, f)
          && !seen.has(f as UsageField)
        ) {
          seen.add(f as UsageField);
          validFinals.push(f as UsageField);
        }
      }
      if (validFinals.length > 0) filteredFinalFields = validFinals;
    }

    let conversationId = '';
    let turnId: string | undefined;
    let model = '';
    let purpose = '';

    const sameBatch = sameBatchRequests.get(identity.requestRef);
    if (sameBatch !== undefined) {
      conversationId = sameBatch.conversationId;
      turnId = sameBatch.turnId;
      model = sameBatch.model;
      purpose = sameBatch.purpose;
    } else if (metaView !== undefined) {
      const reqMeta = metaView.requestByRef(identity.requestRef)?.meta;
      if (reqMeta !== undefined) {
        conversationId = reqMeta.conversationId ?? '';
        turnId = typeof reqMeta.turnId === 'string' && reqMeta.turnId.length > 0 ? reqMeta.turnId : undefined;
        model = reqMeta.model;
        purpose = reqMeta.purpose;
      }
    } else {
      const reqRaw = branchRecords.get(`request:${identity.requestRef}`);
      if (isJsonObject(reqRaw)) {
        const owner = isJsonObject(reqRaw.owner) ? reqRaw.owner : null;
        conversationId = owner !== null && typeof owner.conversationId === 'string' ? owner.conversationId : '';
        turnId = owner !== null && typeof owner.turnId === 'string' && owner.turnId.length > 0 ? owner.turnId : undefined;
        model = typeof reqRaw.model === 'string' ? reqRaw.model : '';
        purpose = typeof reqRaw.purpose === 'string' ? reqRaw.purpose : '';
      }
    }

    if (
      conversationId.length === 0
      || model.length === 0
      || !VALID_USAGE_PURPOSES.has(purpose as RequestPurpose)
    ) {
      continue;
    }

    events.push({
      type: 'usage',
      commitSeq: seq,
      conversationId,
      ...(turnId === undefined ? {} : { turnId }),
      requestRef: identity.requestRef,
      attempt: attemptNum,
      purpose: purpose as RequestPurpose,
      model,
      status: status as WatchUsageAttemptStatus,
      usage: filteredUsage as Usage,
      ...(filteredFinalFields === undefined ? {} : { finalFields: filteredFinalFields }),
    });
  }

  return events;
}

/** Publish committed activity, turn_started, conversation_state, conversation_binding, usage, tool, interaction,
 *  task_board, and terminal turn lifecycle WatchEvents (strictly emitting `usage` BEFORE terminal `turn_*`). */
export function publishSessionWatchEvents(
  ctx: WatchPublishContext,
  seq: number,
  changes: readonly Change[],
  prevAttemptStatuses?: ReadonlyMap<string, string | undefined>,
  prevConvBindings?: ReadonlyMap<string, ActiveBinding | undefined>,
  fallbackReasons?: ReadonlyMap<string, BindingFallbackReason>,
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
  const bindingEvents: ConversationBindingWatchEvent[] = [];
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
    if (prevConvBindings !== undefined && prevConvBindings.has(cid)) {
      const prev = prevConvBindings.get(cid);
      if (prev !== undefined) {
        const prevEff = resolveEffectiveEffort(prev);
        const currEff = resolveEffectiveEffort(rec.activeBinding);
        const prevMax = prev.maxOutputTokens ?? undefined;
        const currMax = rec.activeBinding.maxOutputTokens ?? undefined;
        const changedFields: ConversationBindingChangedField[] = [];
        // ASCII order: 'effort' < 'maxOutputTokens' < 'model'
        if (prevEff !== currEff) changedFields.push('effort');
        if (prevMax !== currMax) changedFields.push('maxOutputTokens');
        if (prev.model !== rec.activeBinding.model) changedFields.push('model');
        if (changedFields.length > 0) {
          const fallbackReason = fallbackReasons?.get(cid);
          bindingEvents.push({
            type: 'conversation_binding',
            commitSeq: seq,
            conversationId: cid,
            model: rec.activeBinding.model,
            ...(currEff === null ? {} : { effort: currEff }),
            ...(currMax === undefined ? {} : { maxOutputTokens: currMax }),
            changedFields,
            ...(fallbackReason === undefined ? {} : { fallbackReason }),
          });
        }
      }
    }
  }

  const turnStartedEvents: Array<Extract<WatchEvent, { type: 'turn_started' }>> = [];
  const terminalTurnEvents: Array<Extract<WatchEvent, { type: 'turn_completed' | 'turn_failed' | 'turn_cancelled' }>> = [];
  const interactionEvents: Array<Extract<WatchEvent, { type: 'interaction' }>> = [];
  const taskBoardEvents: Array<Extract<WatchEvent, { type: 'task_board' }>> = [];

  for (const change of changes) {
    const turnMeta = parseTurnKey(change.id);
    if (turnMeta !== null && isJsonObject(change.value)) {
      const turn = change.value as unknown as TurnRecord;
      if (turn.status === 'running') {
        turnStartedEvents.push({
          type: 'turn_started',
          commitSeq: seq,
          conversationId: turn.conversationId,
          turnId: turn.turnId,
          requestId: turn.requestId,
          branchId: turn.branchId,
        });
      } else if (turn.status === 'completed') {
        terminalTurnEvents.push({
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
        terminalTurnEvents.push({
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
        terminalTurnEvents.push({
          type: 'turn_cancelled',
          commitSeq: seq,
          conversationId: turn.conversationId,
          turnId: turn.turnId,
          requestId: turn.requestId,
          branchId: turn.branchId,
        });
      }
      continue;
    }

    if (change.id.startsWith(INTERACTION_PREFIX)) {
      const inter = parseInteraction(change.id.slice(INTERACTION_PREFIX.length), change.value);
      interactionEvents.push({
        type: 'interaction',
        commitSeq: seq,
        conversationId: inter.conversationId,
        interaction: inter,
      });
      continue;
    }

    const boardMeta = parseTaskBoardKey(change.id);
    if (boardMeta !== null) {
      const board = parseTaskBoardRecord(boardMeta.conversationId, change.value);
      taskBoardEvents.push({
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

  const usageEvents = extractUsageEvents(branchRecords, seq, changes, prevAttemptStatuses);

  for (const watcher of [...ctx.watchers]) {
    try {
      const matchesCid = (cid: string): boolean =>
        watcher.conversationId === undefined || watcher.conversationId === cid;

      // Early phase: activity -> turn_started -> conversation_state -> usage -> tool -> interaction -> task_board
      if (watcher.conversationId === undefined || touchedSessionWide || touchedCids.has(watcher.conversationId)) {
        const view = ctx.activity(watcher.conversationId);
        watcher.push({ ...view, type: 'activity' });
      }

      for (const started of turnStartedEvents) {
        if (matchesCid(started.conversationId)) watcher.push(started);
      }

      for (const st of stateEvents) {
        if (matchesCid(st.conversationId)) watcher.push(st);
      }

      for (const bindingEvent of bindingEvents) {
        if (matchesCid(bindingEvent.conversationId)) watcher.push(bindingEvent);
      }

      for (const usageEvent of usageEvents) {
        if (matchesCid(usageEvent.conversationId)) watcher.push(usageEvent);
      }

      for (const toolEvent of extractToolEvents(branchRecords, seq, changedIds, watcher.conversationId)) {
        watcher.push(toolEvent);
      }

      for (const interEvent of interactionEvents) {
        if (matchesCid(interEvent.conversationId)) watcher.push(interEvent);
      }

      for (const boardEvent of taskBoardEvents) {
        if (matchesCid(boardEvent.conversationId)) watcher.push(boardEvent);
      }

      // Terminal phase: turn_completed / turn_failed / turn_cancelled strictly AFTER `usage` & other early events
      for (const terminal of terminalTurnEvents) {
        if (matchesCid(terminal.conversationId)) watcher.push(terminal);
      }
    } catch {
      // Never allow observer errors to break durable commits.
    }
  }
}

/** Fan out committed `conversation_binding` events (used by `rewind()` when materializing fallback bindings). */
export function emitConversationBindingEvents(
  watchers: ReadonlySet<SessionWatchObserver>,
  events: readonly ConversationBindingWatchEvent[],
): void {
  if (watchers.size === 0 || events.length === 0) return;
  for (const watcher of [...watchers]) {
    for (const ev of events) {
      if (watcher.conversationId === undefined || watcher.conversationId === ev.conversationId) {
        try {
          watcher.push(ev);
        } catch { /* isolate observer */ }
      }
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

/** Fan out transient `attempt_retry` notifications to matching session watchers. */
export function emitAttemptRetryWatchEvent(
  watchers: ReadonlySet<SessionWatchObserver>,
  event: AttemptRetryWatchEvent,
): void {
  if (watchers.size === 0) return;
  for (const watcher of [...watchers]) {
    if (watcher.conversationId === undefined || watcher.conversationId === event.conversationId) {
      try {
        watcher.push(event);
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
            ...(ev.stopReason === undefined ? {} : { stopReason: ev.stopReason }),
          });
        }
      } catch { /* isolate observer */ }
    }
  }
}
