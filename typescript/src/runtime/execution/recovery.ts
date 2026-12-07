/** Two-phase explicit crash recovery convergence (`Session.recover`). */
import { isDeepStrictEqual } from 'node:util';
import type { StoredMessagePart } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import {
  CLOSE_CHUNK_BUDGET_BYTES,
  compactReclaimedPendingDirective,
  conversationChange,
  estimateChangesBytes,
  loadActiveSubtreeCloseIntents,
  loadActiveSubtreeReparentIntents,
  loadConversationMessages,
  loadQueuedPendingDirectives,
  maybeResetForegroundOnClose,
  messageChange,
  messageKey,
  packChangeGroupsIntoChunks,
  parseStoredMessage,
  pendingDirectiveChange,
  sessionMetaChange,
  SIDEBAND_PREFIX,
  sidebandChange,
  subtreeCloseChange,
  subtreeReparentTombstoneChange,
  turnChange,
  type ConversationRecord,
  type SessionMetaRecord,
  type SidebandRunRecord,
  type StoredMessage,
  type TurnRecord,
} from '../../records/conversation.js';
import {
  buildDelegationOutcome,
  delegationChange,
  loadDelegations,
} from '../../records/delegation.js';
import type { InteractionRecord } from '../../records/interaction.js';
import { materializeRuntimeEvents } from '../../records/runtimeEvent.js';
import type { Change } from '../../storage/journal.js';
import type { HostSurfaceSnapshot } from '../../surface/snapshot.js';
import { isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import {
  settleClosedSubtreeDelegationsChanges,
  settleTargetPausedDelegationsChanges,
  settleTargetRunningDelegationChanges,
} from '../collaboration/delegationLifecycle.js';
import { cancelQueuedInboxChanges, hasIdleWakeableInbox } from '../collaboration/inbox.js';
import {
  approvalDeniedReceipt,
  approvalTimeoutReceipt,
  askUserFailTimeoutReceipt,
  askUserTimeoutReceipt,
  type InteractionChannelImpl,
} from '../interaction.js';
import { evidenceValue } from '../tools/evidence.js';
import { errorContent } from '../tools/projection.js';
import { callChange, isCallReplaySafe, parseCall, type CallRecord } from '../tools/records.js';
import {
  markScheduleDeliveredIfAcked,
  type RecoveredPendingInteraction,
} from './recoveryHitl.js';

export type { RecoveredPendingInteraction };

export type RecoveryReport = {
  readonly recoveredConversations: readonly string[];
  readonly settledCalls: number;
  readonly expiredInteractions: number;
  readonly pendingInteractions: number;
  readonly settledAttempts: number;
  readonly compatible: boolean;
};

export type SessionRecoveryContext = {
  readonly branchRecords: ReadonlyMap<string, unknown>;
  readonly artifactsDir: string;
  readonly interactionChannel: InteractionChannelImpl;
  readonly getSurface: () => HostSurfaceSnapshot;
  readonly allConversations: () => readonly ConversationRecord[];
  readonly peekConversation: (cid: string) => ConversationRecord | undefined;
  readonly adoptConversation: (conv: ConversationRecord) => void;
  readonly getSessionMeta: () => SessionMetaRecord;
  readonly adoptMeta: (meta: SessionMetaRecord) => void;
  readonly pendingAttemptChanges: () => Change[];
  readonly commitChanges: (changes: readonly Change[], options?: { readonly safePoint?: boolean }) => number;
  readonly syncAllDrivers: () => void;
  readonly syncWaitGraphDelegations?: () => void;
  readonly isCompatible: () => boolean;
  readonly resumeConversationPendingInteractions: (cid: string, items: readonly RecoveredPendingInteraction[]) => void;
  readonly drainIdleConversation?: (cid: string) => void;
};

/** Phase 1+2 explicit `Session.recover()` convergence (caller MUST hold `commitMutex`):
 *  - Settles offline-expired pending HITL interactions & re-arms unexpired timers
 *  - Settles interrupted pending attempts, running sidebands, and unpaired/running tool calls
 *  - Preserves `Paused` conversations untouched and resumes surviving unexpired pending HITL when compatible. */
export function recoverSessionState(ctx: SessionRecoveryContext): RecoveryReport {
  const changes: Change[] = [];
  const receiptGroups: Change[][] = [];
  const receiptGroupChangeIds = new Set<string>();
  const stamp = now();

  const metaView = getBranchMetaView(ctx.branchRecords);
  const allConvs = ctx.allConversations();

  // Discover interrupted multi-chunk `subtree-close:<root>` intents (strictly explicit closes;
  // NEVER sweeps `persistent` children left behind by an auto-closed `ephemeral` parent!).
  const activeCloseIntents = loadActiveSubtreeCloseIntents(ctx.branchRecords);
  const intentClosedIds = new Set<string>();
  if (activeCloseIntents.length > 0) {
    const childrenByParent = new Map<string, string[]>();
    const existingIds = new Set<string>();
    for (const conv of allConvs) {
      existingIds.add(conv.conversationId);
      if (conv.parentId !== null) {
        const list = childrenByParent.get(conv.parentId) ?? [];
        list.push(conv.conversationId);
        childrenByParent.set(conv.parentId, list);
      }
    }
    for (const intent of activeCloseIntents) {
      const queue: string[] = [intent.targetConversationId];
      while (queue.length > 0) {
        const cur = queue.shift()!;
        if (intentClosedIds.has(cur)) continue;
        if (existingIds.has(cur)) intentClosedIds.add(cur);
        for (const childId of childrenByParent.get(cur) ?? []) {
          queue.push(childId);
        }
      }
    }
  }

  const alreadyClosedIds = new Set<string>(intentClosedIds);
  for (const conv of allConvs) {
    if (conv.lifecycle === 'closed') alreadyClosedIds.add(conv.conversationId);
  }

  // 1. Offline-expired HITL interactions + any pending HITL left behind on already-`closed` conversations
  const expiry = ctx.interactionChannel.buildRecoveryExpiryChanges();
  changes.push(...expiry.changes);

  const expiredById = new Map<string, InteractionRecord>();
  for (const exp of expiry.expiredRecords) {
    expiredById.set(exp.interactionId, exp);
  }
  const closedHitlCancel = alreadyClosedIds.size > 0
    ? ctx.interactionChannel.prepareCancelForConversations(alreadyClosedIds, 'conversation-closed')
    : { changes: [], cancelled: [] };
  const closedHitlConvs = new Set<string>();
  for (const ch of closedHitlCancel.changes) {
    if (expiredById.has(ch.id.slice('interaction:'.length))) continue;
    changes.push(ch);
  }
  for (const item of closedHitlCancel.cancelled) {
    if (!expiredById.has(item.interactionId)) {
      closedHitlConvs.add(item.conversationId);
    }
  }
  const lookupInteraction = (interactionId: string): InteractionRecord | undefined => {
    return expiredById.get(interactionId) ?? ctx.interactionChannel.get(interactionId);
  };

  // 2. Pending model attempts -> interrupted-by-crash
  const attemptChanges = ctx.pendingAttemptChanges();
  changes.push(...attemptChanges);

  // 3. Running sidebands -> failed
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('sideband')) {
      if (slot.meta.status !== 'running') continue;
      const raw = ctx.branchRecords.get(slot.meta.id);
      if (!isJsonObject(raw) || raw.status !== 'running') continue;
      const run = raw as unknown as SidebandRunRecord;
      changes.push(sidebandChange({ ...run, status: 'failed', finishedAt: stamp }));
    }
  } else {
    for (const key of ctx.branchRecords.keys()) {
      if (!key.startsWith(SIDEBAND_PREFIX)) continue;
      const raw = ctx.branchRecords.get(key);
      if (!isJsonObject(raw) || raw.status !== 'running') continue;
      const run = raw as unknown as SidebandRunRecord;
      changes.push(sidebandChange({ ...run, status: 'failed', finishedAt: stamp }));
    }
  }

  // 4. Reconcile ALL unpaired assistant tool calls in exact declaration order + stray running calls
  let settledCalls = 0;
  const pendingInteractionConvs = new Set<string>();
  const pendingRecoveryByConv = new Map<string, RecoveredPendingInteraction[]>();
  const convUpdates = new Map<string, ConversationRecord>();
  const originalActiveTurnIds = new Map<string, string>();
  for (const conv of allConvs) {
    if (intentClosedIds.has(conv.conversationId) && conv.lifecycle !== 'closed') {
      if (conv.activeTurnId !== null) {
        originalActiveTurnIds.set(conv.conversationId, conv.activeTurnId);
      }
      convUpdates.set(conv.conversationId, {
        ...conv,
        lifecycle: 'closed',
        activeTurnId: null,
        pauseReason: undefined,
        pauseNote: undefined,
        stagedEvents: [],
        closedAt: conv.closedAt ?? stamp,
      });
    } else {
      convUpdates.set(conv.conversationId, conv);
    }
  }

  // Discover interrupted multi-chunk `subtree-reparent:<targetId>` intents and converge all open descendants idempotently via BFS.
  const activeReparentIntents = loadActiveSubtreeReparentIntents(ctx.branchRecords);
  const reparentRecoveredIds = new Set<string>();
  if (activeReparentIntents.length > 0) {
    const surface = ctx.getSurface();
    const childrenByParent = new Map<string, string[]>();
    for (const conv of convUpdates.values()) {
      if (conv.parentId !== null) {
        const list = childrenByParent.get(conv.parentId) ?? [];
        list.push(conv.conversationId);
        childrenByParent.set(conv.parentId, list);
      }
    }
    for (const intent of activeReparentIntents) {
      const targetConv = convUpdates.get(intent.targetId);
      if (targetConv === undefined || targetConv.lifecycle === 'closed') continue;
      const newParent = convUpdates.get(intent.newParentId);
      const targetDepth = intent.newDepth;
      const targetRemaining = intent.newRemainingDepth;
      const targetCeiling = intent.maxDepthCeiling
        ?? (newParent !== undefined ? Math.min(newParent.maxDepthCeiling, targetDepth + targetRemaining) : targetConv.maxDepthCeiling);

      if (
        targetConv.parentId !== intent.newParentId
        || targetConv.depth !== targetDepth
        || targetConv.remainingDepth !== targetRemaining
        || targetConv.maxDepthCeiling !== targetCeiling
      ) {
        convUpdates.set(intent.targetId, {
          ...targetConv,
          parentId: intent.newParentId,
          depth: targetDepth,
          remainingDepth: targetRemaining,
          maxDepthCeiling: targetCeiling,
        });
        reparentRecoveredIds.add(intent.targetId);
      }

      const depthById = new Map<string, number>([[intent.targetId, targetDepth]]);
      const remById = new Map<string, number>([[intent.targetId, targetRemaining]]);
      const ceilById = new Map<string, number>([[intent.targetId, targetCeiling]]);
      const seen = new Set<string>([intent.targetId]);
      const queue: string[] = [...(childrenByParent.get(intent.targetId) ?? [])];
      while (queue.length > 0) {
        const curId = queue.shift()!;
        if (seen.has(curId)) continue;
        seen.add(curId);
        const node = convUpdates.get(curId);
        if (node === undefined || node.parentId === null) continue;
        const parentDepth = depthById.get(node.parentId);
        const parentRem = remById.get(node.parentId);
        const parentCeil = ceilById.get(node.parentId);
        if (parentDepth === undefined || parentRem === undefined || parentCeil === undefined) continue;

        const nextDepth = parentDepth + 1;
        const nodeProfile = surface.profiles.get(node.profileKey);
        const ownMax = nodeProfile === undefined
          ? node.remainingDepth
          : (nodeProfile.delegation?.maxDepth ?? 0);
        const nextRemaining = Math.min(node.remainingDepth, Math.max(0, parentRem - 1), ownMax);
        const nextCeiling = Math.min(parentCeil, nextDepth + nextRemaining);
        depthById.set(curId, nextDepth);
        remById.set(curId, nextRemaining);
        ceilById.set(curId, nextCeiling);

        if (
          node.lifecycle !== 'closed'
          && (node.depth !== nextDepth || node.remainingDepth !== nextRemaining || node.maxDepthCeiling !== nextCeiling)
        ) {
          convUpdates.set(curId, {
            ...node,
            depth: nextDepth,
            remainingDepth: nextRemaining,
            maxDepthCeiling: nextCeiling,
          });
          reparentRecoveredIds.add(curId);
        }
        for (const childId of childrenByParent.get(curId) ?? []) {
          queue.push(childId);
        }
      }
    }
  }

  const pairedByConv = new Map<string, Set<string>>();
  const unpairedDeclByConv = new Map<
    string,
    Array<{ readonly callRef: string; readonly callId: string; readonly name: string; readonly turnId?: string; readonly requestId?: string }>
  >();
  const callIdByRef = new Map<string, string>();
  for (const conv of convUpdates.values()) {
    const paired = new Set<string>();
    const decls: Array<{ readonly callRef: string; readonly callId: string; readonly name: string; readonly turnId?: string; readonly requestId?: string }> = [];
    if (metaView !== undefined) {
      const slots = metaView.messagesForConversation(conv.conversationId);
      for (const slot of slots) {
        if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0) {
          paired.add(slot.meta.callRef);
        }
      }
      // Only pread assistant messages that actually declare at least one unpaired callRef (0 preads when clean!).
      for (const slot of slots) {
        const refs = slot.meta.assistantToolCallRefs;
        if (slot.meta.role !== 'assistant' || refs === undefined || refs.length === 0) continue;
        if (!refs.some(ref => !paired.has(ref))) continue;
        const key = messageKey(conv.conversationId, slot.meta.index);
        const raw = ctx.branchRecords.get(key);
        if (raw === undefined) continue;
        const msg = parseStoredMessage(key, conv.conversationId, raw);
        for (const tc of msg.toolCalls ?? []) {
          callIdByRef.set(tc.callRef, tc.id);
          if (!paired.has(tc.callRef)) {
            decls.push({
              callRef: tc.callRef,
              callId: tc.id,
              name: tc.name,
              turnId: msg.turnId,
              requestId: msg.requestId,
            });
          }
        }
      }
      pairedByConv.set(conv.conversationId, paired);
      unpairedDeclByConv.set(conv.conversationId, decls);
    } else {
      const msgs = loadConversationMessages(ctx.branchRecords, conv.conversationId);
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
    pairedCallChange?: Change,
  ): void => {
    const paired = pairedByConv.get(cid);
    const latestConv = convUpdates.get(cid);
    if (latestConv === undefined || paired?.has(callRef)) return;
    const msgCh = messageChange(cid, {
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
    });
    const nextConv: ConversationRecord = { ...latestConv, messageCount: latestConv.messageCount + 1 };
    changes.push(msgCh);
    convUpdates.set(cid, nextConv);
    paired?.add(callRef);
    const group: Change[] = [];
    if (pairedCallChange !== undefined) {
      group.push(pairedCallChange);
      receiptGroupChangeIds.add(pairedCallChange.id);
    }
    group.push(msgCh, conversationChange(nextConv));
    receiptGroupChangeIds.add(msgCh.id);
    receiptGroups.push(group);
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
        const val = evidenceValue(ctx.artifactsDir, call.evidence);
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
    // Only mark `schedule.delivered = true` when `appendRecoveredReceipt` will actually
    // emit a synchronous `role: 'tool'` receipt for this call. Pass 4b calls that were
    // already paired with an interim `{"status":"running"}` ACK in an earlier step MUST
    // keep `schedule.delivered` unset so a resumed turn (kept alive by a sibling pending
    // HITL interaction) delivers their `interrupted-unknown`/`interrupted-by-crash` error
    // via `tool_scheduling_results`.
    const willSynchronouslyPair = convUpdates.has(cid) && !pairedByConv.get(cid)?.has(call.callRef);
    const isClosedConv = convUpdates.get(cid)?.lifecycle === 'closed';
    if (!isClosedConv && call.interactionId !== undefined) {
      const inter = lookupInteraction(call.interactionId);
      if (inter !== undefined && inter.status === 'pending') {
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
        const cCh = callChange({
          ...call,
          ...(willSynchronouslyPair ? markScheduleDeliveredIfAcked(call) : {}),
          status: isError ? 'failed' : 'succeeded',
          receiptContent,
          receiptIsError: isError,
          ...(isError ? { error: { code: inter.kind === 'ask_user' ? 'ask-user-timed-out' : 'approval-timed-out' } } : {}),
        });
        changes.push(cCh);
        appendRecoveredReceipt(cid, call.callRef, callId, call.name, receiptContent, isError, call.turnId, call.requestId, undefined, cCh);
        settledCalls += 1;
        return;
      }
      if (inter !== undefined && inter.status === 'resolved') {
        let receiptContent: string;
        let isError: boolean;
        let status: CallRecord['status'];
        let errObj: CallRecord['error'];
        let isInterruptedUnknown = false;
        if (inter.kind === 'ask_user') {
          receiptContent = JSON.stringify({
            status: 'answered',
            interactionId: inter.interactionId,
            ...(inter.resolution ?? {}),
          });
          isError = false;
          status = 'succeeded';
        } else if (inter.resolution?.approved !== true) {
          const reason = typeof inter.resolution?.reason === 'string' ? inter.resolution.reason : undefined;
          receiptContent = approvalDeniedReceipt(reason);
          isError = true;
          status = 'failed';
          errObj = { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) };
        } else if (call.dispatchStarted !== true) {
          const notStartedMsg = `Tool "${call.name}" approval resolved before process crash, but execution had not started.`;
          receiptContent = errorContent('not-executed', notStartedMsg);
          isError = true;
          status = 'not-executed';
          errObj = { code: 'not-executed', message: notStartedMsg };
        } else if (isCallReplaySafe(call)) {
          const crashMsg = `Tool "${call.name}" interrupted by process restart.`;
          receiptContent = errorContent('interrupted-by-crash', crashMsg);
          isError = true;
          status = 'failed';
          errObj = { code: 'interrupted-by-crash', message: crashMsg };
        } else {
          const unknownMsg = 'Tool approval resolved before process crash; external effect is uncertain.';
          receiptContent = errorContent('interrupted-unknown', unknownMsg);
          isError = true;
          status = 'failed';
          isInterruptedUnknown = true;
          errObj = { code: 'interrupted-unknown', message: unknownMsg, effectUncertain: true };
        }
        const cCh = callChange({
          ...call,
          ...(willSynchronouslyPair ? markScheduleDeliveredIfAcked(call) : {}),
          status,
          ...(isInterruptedUnknown ? { effectUncertain: true } : {}),
          receiptContent,
          receiptIsError: isError,
          ...(errObj === undefined ? {} : { error: errObj }),
        });
        changes.push(cCh);
        appendRecoveredReceipt(cid, call.callRef, callId, call.name, receiptContent, isError, call.turnId, call.requestId, undefined, cCh);
        settledCalls += 1;
        return;
      }
    }

    const notStarted = call.dispatchStarted !== true;
    const code = notStarted
      ? 'not-executed'
      : isCallReplaySafe(call)
        ? 'interrupted-by-crash'
        : 'interrupted-unknown';
    const status: CallRecord['status'] = notStarted ? 'not-executed' : 'failed';
    const errMsg = `Tool "${call.name}" interrupted by process restart.`;
    const receipt = errorContent(code, errMsg);
    const cCh = callChange({
      ...call,
      ...(willSynchronouslyPair ? markScheduleDeliveredIfAcked(call) : {}),
      status,
      ...(code === 'interrupted-unknown' ? { effectUncertain: true } : {}),
      receiptContent: receipt,
      receiptIsError: true,
      error: {
        code,
        message: errMsg,
        ...(code === 'interrupted-unknown' ? { effectUncertain: true } : {}),
      },
    });
    changes.push(cCh);
    appendRecoveredReceipt(cid, call.callRef, callId, call.name, receipt, true, call.turnId, call.requestId, undefined, cCh);
    settledCalls += 1;
  };

  // Pass 4a: Walk EVERY unpaired `assistant.toolCalls` in original declaration order
  for (const [cid, decls] of unpairedDeclByConv) {
    for (const decl of decls) {
      processedCallRefs.add(decl.callRef);
      const raw = ctx.branchRecords.get(`call:${decl.callRef}`);
      if (!isJsonObject(raw)) {
        const receipt = errorContent('not-executed', `Tool "${decl.name}" call record missing after restart.`);
        appendRecoveredReceipt(cid, decl.callRef, decl.callId, decl.name, receipt, true, decl.turnId, decl.requestId);
        settledCalls += 1;
        continue;
      }
      const call = parseCall(decl.callRef, raw);
      if (call.status !== 'running') {
        const reconstructed = reconstructTerminalReceipt(call);
        const cCh = call.schedule?.ack !== undefined && call.schedule.delivered !== true
          ? callChange({ ...call, schedule: { ...call.schedule, delivered: true } })
          : undefined;
        if (cCh !== undefined) changes.push(cCh);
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
          cCh,
        );
        settledCalls += 1;
        continue;
      }
      settleRunningCall(call, decl.callId);
    }
  }

  // Pass 4b: Settle any stray `running` call records not covered by an unpaired assistant message
  if (metaView !== undefined) {
    for (const slot of metaView.calls()) {
      if (slot.meta.status !== 'running' || processedCallRefs.has(slot.meta.callRef)) continue;
      if (!convUpdates.has(slot.meta.conversationId)) continue;
      const raw = ctx.branchRecords.get(`call:${slot.meta.callRef}`);
      if (!isJsonObject(raw)) continue;
      const call = parseCall(slot.meta.callRef, raw);
      if (call.status !== 'running') continue;
      const callId = callIdByRef.get(slot.meta.callRef) ?? call.callId ?? call.schedule?.callId ?? slot.meta.callRef;
      settleRunningCall(call, callId);
    }
  } else {
    for (const key of ctx.branchRecords.keys()) {
      if (!key.startsWith('call:')) continue;
      const callRef = key.slice('call:'.length);
      if (processedCallRefs.has(callRef)) continue;
      const raw = ctx.branchRecords.get(key);
      if (!isJsonObject(raw)) continue;
      const call = parseCall(callRef, raw);
      if (call.status !== 'running') continue;
      if (!convUpdates.has(call.conversationId)) continue;
      const callId = callIdByRef.get(callRef) ?? call.callId ?? call.schedule?.callId ?? callRef;
      settleRunningCall(call, callId);
    }
  }

  // 5. Conversations left `active` (preserving `paused` untouched; parking incompatible pending HITL as `paused(implementation-drift)`).
  const compatible = ctx.isCompatible();
  const recoveredConversations: string[] = [];
  const closedByRecovery = new Set<string>();
  const driftedPausedConvs = new Set<string>();
  const failedTargetTurns: Array<{ readonly cid: string; readonly turnId: string }> = [];
  const reclaimedDirectiveKeys = new Set<string>();

  const rootConvId = ctx.getSessionMeta().rootConversationId;
  const stagedMatGroups: Change[][] = [];
  const stagedMatIds = new Set<string>();

  for (const [cid, conv] of convUpdates) {
    if (conv.lifecycle === 'active' && !pendingInteractionConvs.has(cid)) {
      const isEphemeral = conv.retention === 'ephemeral' && cid !== rootConvId;
      let msgCursor = conv.messageCount;
      const matMsgs: Change[] = [];
      if (isEphemeral) {
        closedByRecovery.add(cid);
        for (const rec of loadQueuedPendingDirectives(ctx.branchRecords, cid)) {
          const ch = pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp));
          if (!reclaimedDirectiveKeys.has(ch.id)) {
            reclaimedDirectiveKeys.add(ch.id);
            changes.push(ch);
          }
        }
        changes.push(...cancelQueuedInboxChanges(ctx.branchRecords, cid, stamp));
      } else if (conv.stagedEvents.length > 0) {
        // Enforce global invariant `lifecycle === 'idle' => stagedEvents.length === 0`.
        const materialized = materializeRuntimeEvents({
          events: conv.stagedEvents,
          startIndex: msgCursor,
          ...(conv.activeTurnId === null ? {} : { turnId: conv.activeTurnId }),
        });
        for (const msg of materialized) {
          const mCh = messageChange(cid, msg);
          changes.push(mCh);
          matMsgs.push(mCh);
          stagedMatIds.add(mCh.id);
        }
        msgCursor += materialized.length;
      }
      const nextConv: ConversationRecord = {
        ...conv,
        lifecycle: isEphemeral ? 'closed' : 'idle',
        activeTurnId: null,
        messageCount: msgCursor,
        stagedEvents: [],
        ...(isEphemeral ? { closedAt: stamp } : {}),
      };
      convUpdates.set(cid, nextConv);
      const convCh = conversationChange(nextConv);
      changes.push(convCh);
      if (matMsgs.length > 0) {
        stagedMatGroups.push([...matMsgs, convCh]);
        stagedMatIds.add(convCh.id);
      }
      recoveredConversations.push(cid);

      if (conv.activeTurnId !== null) {
        failedTargetTurns.push({ cid, turnId: conv.activeTurnId });
        const turnKeyId = `conv:${cid}:turn:${conv.activeTurnId}`;
        const rawTurn = ctx.branchRecords.get(turnKeyId);
        if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
          const turn = rawTurn as unknown as TurnRecord;
          changes.push(
            turnChange({
              ...turn,
              status: 'failed',
              error: { code: 'interrupted-by-crash' },
              finishedAt: stamp,
            }),
          );
        }
      }
    } else if (conv.lifecycle === 'active' && pendingInteractionConvs.has(cid) && !compatible) {
      // Drifted session with surviving pending HITL: park safely in `paused(implementation-drift)`.
      const pausedConv: ConversationRecord = {
        ...conv,
        lifecycle: 'paused',
        pauseReason: 'implementation-drift',
        pauseNote: undefined,
      };
      convUpdates.set(cid, pausedConv);
      changes.push(conversationChange(pausedConv));
      driftedPausedConvs.add(cid);
      recoveredConversations.push(cid);
    } else if (
      conv.lifecycle === 'paused'
      && conv.pauseReason === 'implementation-drift'
      && pendingInteractionConvs.has(cid)
      && compatible
    ) {
      // Compatible surface restored for a conversation parked in `paused(implementation-drift)` with surviving pending HITL:
      // transition back to `active` (clearing `pauseReason`) so outbound mirror edges & pending HITL resume cleanly.
      const resumedConv: ConversationRecord = {
        ...conv,
        lifecycle: 'active',
        pauseReason: undefined,
        pauseNote: undefined,
      };
      convUpdates.set(cid, resumedConv);
      changes.push(conversationChange(resumedConv));
      recoveredConversations.push(cid);
    } else if (conv.lifecycle === 'idle' && conv.stagedEvents.length > 0) {
      let msgCursor = conv.messageCount;
      const matMsgs: Change[] = [];
      const materialized = materializeRuntimeEvents({
        events: conv.stagedEvents,
        startIndex: msgCursor,
      });
      for (const msg of materialized) {
        const mCh = messageChange(cid, msg);
        changes.push(mCh);
        matMsgs.push(mCh);
        stagedMatIds.add(mCh.id);
      }
      msgCursor += materialized.length;
      const cleanIdle: ConversationRecord = {
        ...conv,
        messageCount: msgCursor,
        stagedEvents: [],
      };
      convUpdates.set(cid, cleanIdle);
      const convCh = conversationChange(cleanIdle);
      changes.push(convCh);
      stagedMatGroups.push([...matMsgs, convCh]);
      stagedMatIds.add(convCh.id);
    } else if (conv.lifecycle === 'closed') {
      // Crash recovery for already-`closed` conversations (e.g., interrupted mid-way through chunked close):
      // drain leftover queued directives/inboxes (compact tombstones), running turns, stagedEvents, & open delegations.
      let cleanedClosed = closedHitlConvs.has(cid);
      for (const rec of loadQueuedPendingDirectives(ctx.branchRecords, cid)) {
        const ch = pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp));
        if (!reclaimedDirectiveKeys.has(ch.id)) {
          reclaimedDirectiveKeys.add(ch.id);
          changes.push(ch);
          cleanedClosed = true;
        }
      }
      const inboxCancels = cancelQueuedInboxChanges(ctx.branchRecords, cid, stamp);
      if (inboxCancels.length > 0) {
        changes.push(...inboxCancels);
        cleanedClosed = true;
      }
      const settledClosedTurnIds = new Set<string>();
      const settleClosedTurn = (rawTurn: unknown): void => {
        if (!isJsonObject(rawTurn) || rawTurn.status !== 'running') return;
        const turn = rawTurn as unknown as TurnRecord;
        if (settledClosedTurnIds.has(turn.turnId)) return;
        settledClosedTurnIds.add(turn.turnId);
        changes.push(
          turnChange({
            ...turn,
            status: 'failed',
            error: { code: 'interrupted-by-crash' },
            finishedAt: stamp,
          }),
        );
        cleanedClosed = true;
      };
      const origTurnId = conv.activeTurnId ?? originalActiveTurnIds.get(cid) ?? null;
      if (origTurnId !== null) {
        settleClosedTurn(ctx.branchRecords.get(`conv:${cid}:turn:${origTurnId}`));
      }
      if (metaView !== undefined) {
        for (const slot of metaView.lifecycleByKind('turn', cid)) {
          if (slot.meta.status === 'running') {
            settleClosedTurn(ctx.branchRecords.get(slot.meta.id));
          }
        }
      } else {
        const turnPrefix = `conv:${cid}:turn:`;
        for (const key of ctx.branchRecords.keys()) {
          if (key.startsWith(turnPrefix)) settleClosedTurn(ctx.branchRecords.get(key));
        }
      }

      const cleanClosed: ConversationRecord = {
        ...conv,
        activeTurnId: null,
        pauseReason: undefined,
        pauseNote: undefined,
        stagedEvents: [],
      };
      if (!isDeepStrictEqual(cleanClosed, ctx.peekConversation(cid))) {
        convUpdates.set(cid, cleanClosed);
        changes.push(conversationChange(cleanClosed));
        cleanedClosed = true;
      }
      closedByRecovery.add(cid);
      if (cleanedClosed) {
        recoveredConversations.push(cid);
      }
    } else if (!isDeepStrictEqual(conv, ctx.peekConversation(cid))) {
      changes.push(conversationChange(conv));
      if (reparentRecoveredIds.has(cid) && !recoveredConversations.includes(cid)) {
        recoveredConversations.push(cid);
      }
    }
  }

  // 6. Settle all 4 categories of orphaned durable `delegation:*` records atomically:
  //    (a) running delegations on crashed/failed target turns -> `failed(interrupted-by-crash)`
  //    (b) remaining queued/running delegations on recovery-closed `ephemeral` targets -> `closed` (OTP DOWN)
  //    (c) running & queued delegations on `paused(implementation-drift)` targets -> `paused(implementation-drift)` (WUNTRACED)
  //    (d) remaining `queued` delegations whose delegator turn is no longer running -> `cancelled` + reclaim queued directive
  const settledDelegationRefs = new Set<string>();

  for (const { cid, turnId } of failedTargetTurns) {
    const res = settleTargetRunningDelegationChanges(
      ctx.branchRecords,
      cid,
      turnId,
      'failed',
      buildDelegationOutcome({ status: 'failed', error: { code: 'interrupted-by-crash' } }),
      stamp,
    );
    for (const ch of res.changes) changes.push(ch);
    for (const ref of res.settledCallRefs) settledDelegationRefs.add(ref);
  }

  if (closedByRecovery.size > 0) {
    const res = settleClosedSubtreeDelegationsChanges(
      ctx.branchRecords,
      closedByRecovery,
      settledDelegationRefs,
      stamp,
    );
    for (const ch of res.changes) changes.push(ch);
    for (const ref of res.settledCallRefs) settledDelegationRefs.add(ref);
  }

  for (const cid of driftedPausedConvs) {
    const res = settleTargetPausedDelegationsChanges(ctx.branchRecords, cid, 'implementation-drift', stamp);
    for (const ch of res.changes) {
      if (ch.id.startsWith('delegation:')) {
        const ref = ch.id.slice('delegation:'.length);
        if (settledDelegationRefs.has(ref)) continue;
        settledDelegationRefs.add(ref);
        changes.push(ch);
      } else if (!reclaimedDirectiveKeys.has(ch.id)) {
        reclaimedDirectiveKeys.add(ch.id);
        changes.push(ch);
      }
    }
  }

  for (const d of loadDelegations(ctx.branchRecords, meta => meta.status === 'queued')) {
    if (d.status !== 'queued' || settledDelegationRefs.has(d.delegationRef)) continue;
    const delegator = convUpdates.get(d.delegatorConversationId);
    const delegatorTurnRaw = delegator !== undefined && delegator.activeTurnId === d.delegatorTurnId
      ? ctx.branchRecords.get(`conv:${d.delegatorConversationId}:turn:${d.delegatorTurnId}`)
      : undefined;
    const delegatorTurnNonTerminal = !isJsonObject(delegatorTurnRaw) || delegatorTurnRaw.status === 'running';
    const delegatorTurnStillAlive =
      delegator !== undefined
      && (delegator.lifecycle === 'active' || delegator.lifecycle === 'paused')
      && delegator.activeTurnId === d.delegatorTurnId
      && delegatorTurnNonTerminal;
    if (delegatorTurnStillAlive) continue;

    settledDelegationRefs.add(d.delegationRef);
    changes.push(
      delegationChange({
        ...d,
        status: 'cancelled',
        settledAt: stamp,
        pauseReason: null,
        outcome: buildDelegationOutcome({ status: 'cancelled', error: { code: 'cancelled' } }),
      }),
    );
    for (const rec of loadQueuedPendingDirectives(ctx.branchRecords, d.targetConversationId)) {
      if (rec.delegation?.delegationRef !== d.delegationRef) continue;
      const ch = pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp));
      if (!reclaimedDirectiveKeys.has(ch.id)) {
        reclaimedDirectiveKeys.add(ch.id);
        changes.push(ch);
      }
    }
  }

  let nextMeta: SessionMetaRecord | null = null;
  if (closedByRecovery.size > 0) {
    nextMeta = maybeResetForegroundOnClose(ctx.getSessionMeta(), closedByRecovery);
    if (nextMeta !== null) {
      changes.push(sessionMetaChange(nextMeta));
    }
  }

  const intentDoneChanges: Change[] = [
    ...activeCloseIntents.map(intent =>
      subtreeCloseChange({
        ...intent,
        status: 'completed',
        completedAt: stamp,
      }),
    ),
    ...activeReparentIntents.map(intent => subtreeReparentTombstoneChange(intent.targetId)),
  ];

  const allSingleBatch: Change[] = [...changes, ...intentDoneChanges];
  if (allSingleBatch.length > 0) {
    if (estimateChangesBytes(allSingleBatch) <= CLOSE_CHUNK_BUDGET_BYTES) {
      ctx.commitChanges(allSingleBatch, { safePoint: true });
    } else {
      const remainingChanges = changes.filter(
        ch => !receiptGroupChangeIds.has(ch.id) && !stagedMatIds.has(ch.id),
      );
      const chunks: Change[][] = [
        ...packChangeGroupsIntoChunks(receiptGroups),
        ...packChangeGroupsIntoChunks(stagedMatGroups),
        ...packChangeGroupsIntoChunks(remainingChanges.map(ch => [ch])),
      ];
      if (intentDoneChanges.length > 0) {
        const last = chunks[chunks.length - 1];
        if (last !== undefined && estimateChangesBytes([...last, ...intentDoneChanges]) <= CLOSE_CHUNK_BUDGET_BYTES) {
          chunks[chunks.length - 1] = [...last, ...intentDoneChanges];
        } else {
          chunks.push(...packChangeGroupsIntoChunks(intentDoneChanges.map(ch => [ch])));
        }
      }
      for (let i = 0; i < chunks.length; i += 1) {
        const isFinal = i === chunks.length - 1;
        ctx.commitChanges(chunks[i]!, { safePoint: isFinal });
      }
    }
    if (nextMeta !== null) ctx.adoptMeta(nextMeta);
    for (const conv of convUpdates.values()) {
      ctx.adoptConversation(conv);
    }
  }

  if (closedHitlCancel.cancelled.length > 0) {
    ctx.interactionChannel.adoptCancelled(closedHitlCancel.cancelled);
  }
  ctx.interactionChannel.adoptRecovered(expiry.expiredRecords);
  ctx.syncWaitGraphDelegations?.();
  ctx.syncAllDrivers();

  if (compatible && pendingRecoveryByConv.size > 0) {
    for (const [cid, items] of pendingRecoveryByConv) {
      if (convUpdates.get(cid)?.lifecycle !== 'active') continue;
      ctx.resumeConversationPendingInteractions(cid, items);
    }
  }
  if (compatible && ctx.drainIdleConversation !== undefined) {
    for (const conv of ctx.allConversations()) {
      if (conv.lifecycle !== 'idle' || pendingRecoveryByConv.has(conv.conversationId)) continue;
      const hasQueuedDirectives = loadQueuedPendingDirectives(ctx.branchRecords, conv.conversationId).length > 0;
      const hasWakeableInbox = hasIdleWakeableInbox(ctx.branchRecords, conv.conversationId)
        && !ctx.interactionChannel
          .listPending({ conversationId: conv.conversationId })
          .some(item => item.kind === 'ask_user');
      if (hasQueuedDirectives || hasWakeableInbox) {
        ctx.drainIdleConversation(conv.conversationId);
      }
    }
  }

  return {
    recoveredConversations,
    settledCalls,
    expiredInteractions: expiry.expiredRecords.length,
    pendingInteractions: ctx.interactionChannel.pendingCount(),
    settledAttempts: attemptChanges.length,
    compatible,
  };
}
