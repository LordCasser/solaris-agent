/** Subtree cancellation and convergent, crash-recoverable subtree termination (`terminate()`) (Layer 5). */
import { ServiceError } from '../errors/serviceError.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  CLOSE_CHUNK_BUDGET_BYTES,
  compactReclaimedPendingDirective,
  conversationChange,
  estimateChangesBytes,
  loadActiveSubtreeCloseIntents,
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
  subtreeCloseKey,
  turnChange,
  type ConversationRecord,
  type SessionMetaRecord,
  type SidebandRunRecord,
  type SubtreeCloseIntentRecord,
  type TurnRecord,
} from '../records/conversation.js';
import { materializeTurnPartialOutput } from '../records/partialOutput.js';
import {
  collectDelegatorTurnOpenCallRefs,
  settleClosedSubtreeDelegationsChanges,
} from '../runtime/collaboration/delegationLifecycle.js';
import { cancelQueuedInboxChanges } from '../runtime/collaboration/inbox.js';
import type { TerminateSubtreeResult } from '../runtime/collaboration/terminate.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type { InteractionChannelImpl } from '../runtime/interaction.js';
import type { BackgroundTasks } from '../runtime/scheduler/background.js';
import { errorContent } from '../runtime/tools/projection.js';
import { callChange, isCallReplaySafe, parseCall, type CallRecord } from '../runtime/tools/records.js';
import type { Change } from '../storage/journal.js';
import type { CommitMutex } from '../surface/concurrency.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import { now } from '../util/time.js';
import { cancelledAttemptChangesForConversations } from './attempts.js';
import type { ConversationRegistry } from './registry.js';

/** Cancel active work on a conversation subtree bottom-up without permanently closing persistent targets/descendants.
 *  Verifies existence and optional `requiredAncestor` atomically inside `commitMutex` (eliminating `reparent` TOCTOU),
 *  penetrates already-closed intermediate nodes, and skips redundant writes on already-closed nodes. */
export async function cancelConversationSubtree(
  commitMutex: CommitMutex,
  registry: ConversationRegistry,
  ensureDriver: (cid: string) => ConversationTurnDriver,
  isClosing: (cid: string) => boolean,
  rootId: string,
  requiredAncestor?: string,
): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }> {
  const subtree = await commitMutex.run(async () => {
    if (registry.peek(rootId) === undefined) {
      throw new ServiceError('conversation-not-found', 404, { conversationId: rootId });
    }
    if (requiredAncestor !== undefined && !registry.isDescendant(requiredAncestor, rootId)) {
      throw new ServiceError('not-descendant', 403, {
        callerId: requiredAncestor,
        targetId: rootId,
      });
    }
    return registry.subtreeIds(rootId);
  });
  const reverseOrder = [...subtree].reverse();
  let totalInteractions = 0;
  for (const cid of reverseOrder) {
    const rec = registry.peek(cid);
    if (rec === undefined || rec.lifecycle === 'closed' || isClosing(cid)) continue;
    const driver = ensureDriver(cid);
    const res = await driver.submitCancel(newRef());
    totalInteractions += res.cancelledInteractions;
  }
  return { cancelledIds: subtree, cancelledInteractions: totalInteractions };
}

const CLOSE_SETTLED_ATTEMPT_PURPOSES: ReadonlySet<string> = new Set(['turn', 'compaction', 'recall']);
const CLOSE_SETTLED_SIDEBAND_PURPOSES: ReadonlySet<string> = new Set(['compaction', 'recall']);

export type TerminateSubtreeContext = {
  readonly commitMutex: CommitMutex;
  readonly registry: ConversationRegistry;
  readonly drivers: ReadonlyMap<string, ConversationTurnDriver>;
  readonly interactionChannel: InteractionChannelImpl;
  readonly backgroundTasks: BackgroundTasks;
  readonly closingConversations: Map<string, number>;
  requireOpen(): void;
  requireCompatible(): void;
  getSurface(): HostSurfaceSnapshot;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  commitInternal(changes: readonly Change[], options?: { readonly safePoint?: boolean }): number;
  onIdleChange?(): void;
};

export type TerminateSubtreeOptions = {
  readonly requiredAncestor?: string;
  readonly skipCompatibleCheck?: boolean;
  readonly buildExtraChanges?: (conv: ConversationRecord) => readonly Change[];
};

function registerClosingIds(
  closingMap: Map<string, number>,
  acquired: Set<string>,
  ids: readonly string[],
): void {
  for (const id of ids) {
    if (acquired.has(id)) continue;
    acquired.add(id);
    closingMap.set(id, (closingMap.get(id) ?? 0) + 1);
  }
}

function releaseClosingIds(closingMap: Map<string, number>, acquired: ReadonlySet<string>): void {
  for (const id of acquired) {
    const cur = closingMap.get(id) ?? 0;
    if (cur <= 1) closingMap.delete(id);
    else closingMap.set(id, cur - 1);
  }
}

/** Convergent, race-free, cancellation-safe subtree termination kernel shared by
 *  `session.conversations.terminate()`, `handle.terminate()`, and built-in `conversation_terminate`. */
export async function terminateConversationSubtree(
  ctx: TerminateSubtreeContext,
  targetId: string,
  options: TerminateSubtreeOptions = {},
): Promise<TerminateSubtreeResult> {
  ctx.requireOpen();
  if (options.skipCompatibleCheck !== true) {
    ctx.requireCompatible();
  }

  const acquiredClosing = new Set<string>();
  let finalAllSubtreeIds: string[] = [];

  try {
    while (true) {
      const step = await ctx.commitMutex.run(async () => {
        ctx.requireOpen();
        if (options.skipCompatibleCheck !== true) {
          ctx.requireCompatible();
        }
        const target = ctx.registry.peek(targetId);
        if (target === undefined) {
          throw new ServiceError('conversation-not-found', 404, { conversationId: targetId });
        }
        if (options.requiredAncestor !== undefined && !ctx.registry.isDescendant(options.requiredAncestor, targetId)) {
          throw new ServiceError('not-descendant', 403, {
            callerId: options.requiredAncestor,
            targetId,
          });
        }
        if (targetId === ctx.registry.rootConversationId) {
          throw new ServiceError('cannot-close-root', 409, { conversationId: targetId });
        }

        const allSubtreeIds = ctx.registry.subtreeIds(targetId);
        registerClosingIds(ctx.closingConversations, acquiredClosing, allSubtreeIds);
        finalAllSubtreeIds = allSubtreeIds;

        const busyDrivers: ConversationTurnDriver[] = [];
        for (const cid of allSubtreeIds) {
          const drv = ctx.drivers.get(cid);
          if (drv !== undefined && (drv.isRunning || drv.isDraining || drv.compaction.isInFlight())) {
            busyDrivers.push(drv);
          }
        }
        if (busyDrivers.length > 0) {
          return { kind: 'quiesce' as const, drivers: busyDrivers };
        }

        const branchRecords = ctx.getBranchRecords();
        const metaView = getBranchMetaView(branchRecords);
        const allSubtreeSet = new Set(allSubtreeIds);

        const lingeringIntentsById = new Map<string, SubtreeCloseIntentRecord>();
        for (const intent of loadActiveSubtreeCloseIntents(branchRecords)) {
          if (allSubtreeSet.has(intent.targetConversationId)) {
            lingeringIntentsById.set(intent.targetConversationId, intent);
          }
        }
        const lingeringIntentIds = [...lingeringIntentsById.keys()];

        const newlyClosedIds = allSubtreeIds.filter(id => ctx.registry.peek(id)?.lifecycle !== 'closed');
        const newlyClosedSet = new Set(newlyClosedIds);
        const nextMeta: SessionMetaRecord | null = maybeResetForegroundOnClose(
          ctx.registry.meta,
          allSubtreeSet,
        );
        if (
          newlyClosedIds.length === 0
          && lingeringIntentIds.length === 0
          && nextMeta === null
          && options.buildExtraChanges === undefined
        ) {
          return {
            kind: 'done' as const,
            affectedDelegatorIds: [] as string[],
            result: {
              conversationId: targetId,
              lifecycle: 'closed' as const,
              closedAt: target.closedAt ?? now(),
              closedSubtreeCount: 0,
              alreadyClosed: true,
            },
          };
        }

        const settlementSet = new Set<string>(newlyClosedIds);
        if (lingeringIntentIds.length > 0) {
          for (const cid of allSubtreeIds) {
            if (settlementSet.has(cid)) continue;
            for (const intentRootId of lingeringIntentIds) {
              if (cid === intentRootId || ctx.registry.isDescendant(intentRootId, cid)) {
                settlementSet.add(cid);
                break;
              }
            }
          }
        }
        const settlementIds = allSubtreeIds.filter(id => settlementSet.has(id));

        const stamp = now();
        const phase3Changes: Change[] = [];
        const phase2ReceiptGroups: Change[][] = [];
        const singleBatchReceiptChanges: Change[] = [];
        const initialClosedById = new Map<string, ConversationRecord>();
        let hasBusinessSettlement = false;

        // 1. Pending HITL interactions
        const preparedHitl = ctx.interactionChannel.prepareCancelForConversations(settlementSet, 'conversation-closed');
        if (preparedHitl.changes.length > 0) {
          phase3Changes.push(...preparedHitl.changes);
          hasBusinessSettlement = true;
        }

        // 2. Orphan pending `attempt:*` ONLY for `purpose ∈ {'turn', 'compaction', 'recall'}` (NEVER `sideband`/`probe`!)
        const attemptChanges = cancelledAttemptChangesForConversations(
          branchRecords,
          settlementSet,
          CLOSE_SETTLED_ATTEMPT_PURPOSES,
        );
        if (attemptChanges.length > 0) {
          phase3Changes.push(...attemptChanges);
          hasBusinessSettlement = true;
        }

        // 3. Orphan running `sideband:*` ONLY for `compaction` / `recall` (NEVER concurrent read-only `ask`/`probe`!)
        const shouldSettleSideband = (run: SidebandRunRecord): boolean => {
          if (run.status !== 'running' || !settlementSet.has(run.conversationId)) return false;
          if (metaView !== undefined) {
            const reqSlot = metaView.requestByRef(run.requestRef);
            if (reqSlot?.meta.purpose !== undefined) {
              return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(reqSlot.meta.purpose);
            }
          }
          const rawReq = branchRecords.get(`request:${run.requestRef}`);
          if (isJsonObject(rawReq) && typeof rawReq.purpose === 'string') {
            return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(rawReq.purpose);
          }
          return CLOSE_SETTLED_SIDEBAND_PURPOSES.has(run.kind);
        };
        if (metaView !== undefined) {
          for (const slot of metaView.lifecycleByKind('sideband')) {
            if (slot.meta.status !== 'running') continue;
            const raw = branchRecords.get(slot.meta.id);
            if (!isJsonObject(raw)) continue;
            const run = raw as unknown as SidebandRunRecord;
            if (!shouldSettleSideband(run)) continue;
            phase3Changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        } else {
          for (const key of branchRecords.keys()) {
            if (!key.startsWith(SIDEBAND_PREFIX)) continue;
            const raw = branchRecords.get(key);
            if (!isJsonObject(raw)) continue;
            const run = raw as unknown as SidebandRunRecord;
            if (!shouldSettleSideband(run)) continue;
            phase3Changes.push(sidebandChange({ ...run, status: 'cancelled', finishedAt: stamp }));
            hasBusinessSettlement = true;
          }
        }

        // 4. Per-conversation atomic settlement
        const buildCloseRunningCallSettlement = (call: CallRecord): {
          readonly status: CallRecord['status'];
          readonly code: string;
          readonly message: string;
          readonly isUncertain: boolean;
          readonly receipt: string;
        } => {
          const notStarted = call.dispatchStarted !== true;
          const isUncertain = !notStarted && !isCallReplaySafe(call);
          const code = isUncertain ? 'result-unknown' : 'cancelled';
          const status: CallRecord['status'] = notStarted ? 'not-executed' : 'failed';
          const message = isUncertain
            ? `Tool "${call.name}" cancelled because conversation closed after dispatch started; external effect is uncertain.`
            : `Tool "${call.name}" cancelled because conversation closed.`;
          return { status, code, message, isUncertain, receipt: errorContent(code, message) };
        };

        const updatedConvs: ConversationRecord[] = [];
        const closingOwnedOpenRefs: string[] = [];
        for (const tid of settlementIds) {
          const conv = ctx.registry.peek(tid)!;
          const isNewlyClosed = newlyClosedSet.has(tid);
          const alreadyClosedNeedsCleanup = !isNewlyClosed && (
            conv.stagedEvents.length > 0
            || conv.activeTurnId !== null
            || conv.pauseReason !== undefined
            || conv.pauseNote !== undefined
          );
          let msgCursor = conv.messageCount;
          const initialClosedConv: ConversationRecord = {
            ...conv,
            lifecycle: 'closed',
            pauseReason: undefined,
            pauseNote: undefined,
            activeTurnId: null,
            messageCount: conv.messageCount,
            stagedEvents: [],
            closedAt: isNewlyClosed ? stamp : (conv.closedAt ?? stamp),
          };
          if (isNewlyClosed || alreadyClosedNeedsCleanup) {
            initialClosedById.set(tid, initialClosedConv);
          }

          if (conv.activeTurnId !== null) {
            closingOwnedOpenRefs.push(...collectDelegatorTurnOpenCallRefs(branchRecords, tid, conv.activeTurnId));
          }

          for (const rec of loadQueuedPendingDirectives(branchRecords, tid)) {
            phase3Changes.push(pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp)));
            hasBusinessSettlement = true;
          }

          const inboxCancels = cancelQueuedInboxChanges(branchRecords, tid, stamp);
          if (inboxCancels.length > 0) {
            phase3Changes.push(...inboxCancels);
            hasBusinessSettlement = true;
          }

          const pairedRefs = new Set<string>();
          const callIdByRef = new Map<string, string>();
          const unpairedDecls: Array<{
            readonly callRef: string;
            readonly callId: string;
            readonly name: string;
            readonly turnId?: string;
            readonly requestId?: string;
          }> = [];
          if (metaView !== undefined) {
            const slots = metaView.messagesForConversation(tid);
            for (const slot of slots) {
              if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0) {
                pairedRefs.add(slot.meta.callRef);
              }
            }
            for (const slot of slots) {
              const refs = slot.meta.assistantToolCallRefs;
              if (slot.meta.role !== 'assistant' || refs === undefined || refs.length === 0) continue;
              if (!refs.some(ref => !pairedRefs.has(ref))) continue;
              const key = messageKey(tid, slot.meta.index);
              const rawMsg = branchRecords.get(key);
              if (rawMsg === undefined) continue;
              const msg = parseStoredMessage(key, tid, rawMsg);
              for (const tc of msg.toolCalls ?? []) {
                callIdByRef.set(tc.callRef, tc.id);
                if (!pairedRefs.has(tc.callRef)) {
                  unpairedDecls.push({
                    callRef: tc.callRef,
                    callId: tc.id,
                    name: tc.name,
                    ...(msg.turnId === undefined ? {} : { turnId: msg.turnId }),
                    ...(msg.requestId === undefined ? {} : { requestId: msg.requestId }),
                  });
                }
              }
            }
          } else {
            const msgs = loadConversationMessages(branchRecords, tid);
            for (const msg of msgs) {
              if (msg.role === 'tool' && msg.callRef) pairedRefs.add(msg.callRef);
            }
            for (const msg of msgs) {
              if (msg.role !== 'assistant' || msg.toolCalls === undefined) continue;
              for (const tc of msg.toolCalls) {
                callIdByRef.set(tc.callRef, tc.id);
                if (!pairedRefs.has(tc.callRef)) {
                  unpairedDecls.push({
                    callRef: tc.callRef,
                    callId: tc.id,
                    name: tc.name,
                    ...(msg.turnId === undefined ? {} : { turnId: msg.turnId }),
                    ...(msg.requestId === undefined ? {} : { requestId: msg.requestId }),
                  });
                }
              }
            }
          }

          const recordPairedReceipt = (optionalCallCh: Change | null, msgCh: Change, nextCount: number): void => {
            if (optionalCallCh !== null) singleBatchReceiptChanges.push(optionalCallCh);
            singleBatchReceiptChanges.push(msgCh);
            const atomicGroup: Change[] = [];
            if (optionalCallCh !== null) atomicGroup.push(optionalCallCh);
            atomicGroup.push(msgCh);
            atomicGroup.push(conversationChange({ ...initialClosedConv, messageCount: nextCount }));
            phase2ReceiptGroups.push(atomicGroup);
          };

          const processedCallRefs = new Set<string>();
          for (const decl of unpairedDecls) {
            processedCallRefs.add(decl.callRef);
            const rawCall = branchRecords.get(`call:${decl.callRef}`);
            if (!isJsonObject(rawCall)) {
              const receipt = errorContent('cancelled', `Tool "${decl.name}" cancelled because conversation closed.`);
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content: receipt,
                callRef: decl.callRef,
                callId: decl.callId,
                name: decl.name,
                isError: true,
                ...(decl.turnId === undefined ? {} : { turnId: decl.turnId }),
                ...(decl.requestId === undefined ? {} : { requestId: decl.requestId }),
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(null, msgCh, msgCursor);
              pairedRefs.add(decl.callRef);
              hasBusinessSettlement = true;
              continue;
            }
            const call = parseCall(decl.callRef, rawCall);
            if (call.status === 'running') {
              const settled = buildCloseRunningCallSettlement(call);
              const callCh = callChange({
                ...call,
                ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                  ? { schedule: { ...call.schedule, delivered: true } }
                  : {}),
                status: settled.status,
                ...(settled.isUncertain ? { effectUncertain: true } : {}),
                receiptContent: settled.receipt,
                receiptIsError: true,
                error: {
                  code: settled.code,
                  message: settled.message,
                  ...(settled.isUncertain ? { effectUncertain: true } : {}),
                },
              });
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content: settled.receipt,
                callRef: call.callRef,
                callId: decl.callId,
                name: call.name,
                isError: true,
                turnId: call.turnId,
                requestId: call.requestId,
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
            } else {
              const content = call.receiptContent ?? errorContent('cancelled', `Tool "${call.name}" cancelled because conversation closed.`);
              const isError = call.receiptIsError ?? (call.status !== 'succeeded');
              const callCh = call.schedule?.ack !== undefined && call.schedule.delivered !== true
                ? callChange({ ...call, schedule: { ...call.schedule, delivered: true } })
                : null;
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content,
                ...(call.receiptParts === undefined ? {} : { parts: call.receiptParts }),
                callRef: call.callRef,
                callId: decl.callId,
                name: call.name,
                isError,
                turnId: call.turnId,
                requestId: call.requestId,
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
            }
            pairedRefs.add(decl.callRef);
            hasBusinessSettlement = true;
          }

          const strayRunningCalls: CallRecord[] = [];
          if (metaView !== undefined) {
            for (const slot of metaView.calls(tid)) {
              if (slot.meta.status !== 'running' || processedCallRefs.has(slot.meta.callRef)) continue;
              const rawCall = branchRecords.get(`call:${slot.meta.callRef}`);
              if (!isJsonObject(rawCall)) continue;
              const call = parseCall(slot.meta.callRef, rawCall);
              if (call.status === 'running') strayRunningCalls.push(call);
            }
          } else {
            for (const key of branchRecords.keys()) {
              if (!key.startsWith('call:')) continue;
              const callRef = key.slice('call:'.length);
              if (processedCallRefs.has(callRef)) continue;
              const rawCall = branchRecords.get(key);
              if (!isJsonObject(rawCall)) continue;
              const call = parseCall(callRef, rawCall);
              if (call.conversationId === tid && call.status === 'running') strayRunningCalls.push(call);
            }
          }
          for (const call of strayRunningCalls) {
            const settled = buildCloseRunningCallSettlement(call);
            const callCh = callChange({
              ...call,
              ...(call.schedule?.ack !== undefined && call.schedule.delivered !== true
                ? { schedule: { ...call.schedule, delivered: true } }
                : {}),
              status: settled.status,
              ...(settled.isUncertain ? { effectUncertain: true } : {}),
              receiptContent: settled.receipt,
              receiptIsError: true,
              error: {
                code: settled.code,
                message: settled.message,
                ...(settled.isUncertain ? { effectUncertain: true } : {}),
              },
            });
            if (!pairedRefs.has(call.callRef)) {
              const callId = callIdByRef.get(call.callRef) ?? call.callId ?? call.schedule?.callId ?? call.callRef;
              const msgCh = messageChange(tid, {
                index: msgCursor,
                role: 'tool',
                content: settled.receipt,
                callRef: call.callRef,
                callId,
                name: call.name,
                isError: true,
                turnId: call.turnId,
                requestId: call.requestId,
                createdAt: stamp,
              });
              msgCursor += 1;
              recordPairedReceipt(callCh, msgCh, msgCursor);
              pairedRefs.add(call.callRef);
            } else {
              phase3Changes.push(callCh);
            }
            hasBusinessSettlement = true;
          }

          if (conv.stagedEvents.length > 0) {
            hasBusinessSettlement = true;
          }

          // Settle running turns AFTER `msgCursor` reaches its final post-receipt message count
          // so `partialOutput.afterMessageIndex` matches the exact closed conversation message count.
          const driver = ctx.drivers.get(tid);
          const settledTurnIds = new Set<string>();
          const settleRunningTurn = (turn: TurnRecord): void => {
            if (settledTurnIds.has(turn.turnId)) return;
            const draft = driver?.peekCancelledPartialOutput(turn.turnId);
            const partialOutput = draft === undefined
              ? undefined
              : materializeTurnPartialOutput(draft, msgCursor);
            phase3Changes.push(
              turnChange({
                ...turn,
                status: 'cancelled',
                error: { code: 'cancelled' },
                ...(partialOutput === undefined ? {} : { partialOutput }),
                finishedAt: stamp,
              }),
            );
            settledTurnIds.add(turn.turnId);
            hasBusinessSettlement = true;
          };
          if (conv.activeTurnId !== null) {
            const rawTurn = branchRecords.get(`conv:${tid}:turn:${conv.activeTurnId}`);
            if (isJsonObject(rawTurn) && rawTurn.status === 'running') {
              settleRunningTurn(rawTurn as unknown as TurnRecord);
            }
          }
          if (metaView !== undefined) {
            for (const slot of metaView.lifecycleByKind('turn')) {
              if (slot.meta.cid !== tid || slot.meta.status !== 'running') continue;
              const rawTurn = branchRecords.get(slot.meta.id);
              if (!isJsonObject(rawTurn) || rawTurn.status !== 'running') continue;
              settleRunningTurn(rawTurn as unknown as TurnRecord);
            }
          } else {
            const turnPrefix = `conv:${tid}:turn:`;
            for (const key of branchRecords.keys()) {
              if (!key.startsWith(turnPrefix)) continue;
              const rawTurn = branchRecords.get(key);
              if (!isJsonObject(rawTurn) || rawTurn.status !== 'running') continue;
              settleRunningTurn(rawTurn as unknown as TurnRecord);
            }
          }

          const closedConv: ConversationRecord = {
            ...initialClosedConv,
            messageCount: msgCursor,
          };
          const convMutated = isNewlyClosed
            || alreadyClosedNeedsCleanup
            || msgCursor !== conv.messageCount;
          if (convMutated) {
            updatedConvs.push(closedConv);
          }
        }

        // 5. OTP `DOWN`: settle all remaining open `delegation:*` targeting any settled conversation in subtree.
        const closedDels = settleClosedSubtreeDelegationsChanges(branchRecords, settlementSet, new Set(), stamp);
        if (closedDels.changes.length > 0) {
          phase3Changes.push(...closedDels.changes);
          hasBusinessSettlement = true;
        }

        const rootClosed = updatedConvs.find(c => c.conversationId === targetId) ?? target;
        const extraChanges = options.buildExtraChanges !== undefined
          ? options.buildExtraChanges(rootClosed)
          : [];

        const completedLingeringIntentChanges: Change[] = lingeringIntentIds.map(tid => {
          const existing = lingeringIntentsById.get(tid)!;
          return subtreeCloseChange({
            targetConversationId: tid,
            status: 'completed',
            startedAt: existing.startedAt,
            completedAt: stamp,
          });
        });
        const emitSafePoint = hasBusinessSettlement || lingeringIntentIds.length > 0;

        const singleBatchChanges: Change[] = [
          ...phase3Changes,
          ...singleBatchReceiptChanges,
          ...updatedConvs.map(c => conversationChange(c)),
          ...(nextMeta === null ? [] : [sessionMetaChange(nextMeta)]),
          ...extraChanges,
          ...completedLingeringIntentChanges,
        ];

        if (singleBatchChanges.length > 0) {
          if (estimateChangesBytes(singleBatchChanges) <= CLOSE_CHUNK_BUDGET_BYTES) {
            ctx.commitInternal(singleBatchChanges, { safePoint: emitSafePoint });
          } else {
            const existingTargetIntent = lingeringIntentsById.get(targetId);
            const intentStart: SubtreeCloseIntentRecord = {
              targetConversationId: targetId,
              status: 'closing',
              startedAt: existingTargetIntent !== undefined ? existingTargetIntent.startedAt : stamp,
            };

            const phase1Groups: Change[][] = [];
            const targetInit = initialClosedById.get(targetId);
            const firstBarrierGroup: Change[] = [subtreeCloseChange(intentStart)];
            if (targetInit !== undefined) firstBarrierGroup.push(conversationChange(targetInit));
            if (nextMeta !== null) firstBarrierGroup.push(sessionMetaChange(nextMeta));
            phase1Groups.push(firstBarrierGroup);
            for (const tid of settlementIds) {
              if (tid === targetId) continue;
              const initConv = initialClosedById.get(tid);
              if (initConv !== undefined) phase1Groups.push([conversationChange(initConv)]);
            }

            const chunks: Change[][] = [
              ...packChangeGroupsIntoChunks(phase1Groups),
              ...packChangeGroupsIntoChunks(phase2ReceiptGroups),
              ...packChangeGroupsIntoChunks(phase3Changes.map(ch => [ch])),
            ];
            const finalCompletedIntentIds = new Set<string>([...lingeringIntentIds, targetId]);
            const finalCompletedIntentChanges: Change[] = [...finalCompletedIntentIds].map(tid => {
              const existing = lingeringIntentsById.get(tid);
              return subtreeCloseChange({
                targetConversationId: tid,
                status: 'completed',
                startedAt: existing !== undefined ? existing.startedAt : stamp,
                completedAt: stamp,
              });
            });
            const finalTailChanges: Change[] = [
              ...extraChanges,
              ...finalCompletedIntentChanges,
            ];
            if (chunks.length === 1 && finalTailChanges.length > 0 && estimateChangesBytes([...chunks[0]!, ...finalTailChanges]) <= CLOSE_CHUNK_BUDGET_BYTES) {
              const collapsed = chunks[0]!.filter(ch => ch.id !== subtreeCloseKey(targetId));
              chunks[0] = [
                ...collapsed,
                ...extraChanges,
                ...completedLingeringIntentChanges,
              ];
            } else if (finalTailChanges.length > 0) {
              const last = chunks[chunks.length - 1];
              if (
                chunks.length > 1
                && last !== undefined
                && estimateChangesBytes([...last, ...finalTailChanges]) <= CLOSE_CHUNK_BUDGET_BYTES
              ) {
                chunks[chunks.length - 1] = [...last, ...finalTailChanges];
              } else {
                chunks.push(...packChangeGroupsIntoChunks(finalTailChanges.map(ch => [ch])));
              }
            }
            for (let i = 0; i < chunks.length; i += 1) {
              const chunk = chunks[i]!;
              const isFinal = i === chunks.length - 1;
              ctx.commitInternal(chunk, { safePoint: isFinal && emitSafePoint });
              for (const ch of chunk) {
                if (ch.id === 'session:meta' && nextMeta !== null) {
                  ctx.registry.adoptMeta(nextMeta);
                } else if (ch.id.startsWith('conversation:')) {
                  const adopted = ch.value as ConversationRecord;
                  ctx.registry.adoptConversation(adopted);
                  ctx.drivers.get(adopted.conversationId)?.markClosedSynchronized();
                }
              }
            }
          }
        }
        ctx.registry.waitGraph.removeDelegationEdges([...closedDels.settledCallRefs, ...closingOwnedOpenRefs]);
        if (nextMeta !== null) {
          ctx.registry.adoptMeta(nextMeta);
        }
        for (const updated of updatedConvs) {
          ctx.registry.adoptConversation(updated);
          ctx.drivers.get(updated.conversationId)?.markClosedSynchronized();
        }
        for (const tid of settlementIds) {
          ctx.drivers.get(tid)?.clearCancelledPartialOutput();
        }
        if (preparedHitl.cancelled.length > 0) {
          ctx.interactionChannel.adoptCancelled(preparedHitl.cancelled);
        }

        return {
          kind: 'done' as const,
          affectedDelegatorIds: [...closedDels.affectedDelegatorIds],
          result: {
            conversationId: targetId,
            lifecycle: 'closed' as const,
            closedAt: rootClosed.closedAt ?? stamp,
            closedSubtreeCount: newlyClosedIds.length,
            alreadyClosed: newlyClosedIds.length === 0,
          },
        };
      });

      if (step.kind === 'quiesce') {
        await Promise.all(step.drivers.map(d => d.abortForClose()));
        continue;
      }

      for (const cid of finalAllSubtreeIds) {
        ctx.registry.waitGraph.notify(cid);
        ctx.backgroundTasks.stopConversation(cid);
      }
      if ('affectedDelegatorIds' in step) {
        for (const delegatorId of step.affectedDelegatorIds) {
          ctx.registry.waitGraph.notify(delegatorId);
        }
      }
      return step.result;
    }
  } finally {
    releaseClosingIds(ctx.closingConversations, acquiredClosing);
    ctx.onIdleChange?.();
  }
}
