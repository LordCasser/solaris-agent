/** Surviving pending HITL collection, paused-resume HITL planning, and post-recovery HITL driver resumption. */
import { resolveToolOutputLimit } from '../../definitions/profile.js';
import type { ToolContext, ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { StoredMessagePart } from '../../llm/types.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import {
  conversationChange,
  loadConversationMessages,
  messageChange,
  messageKey,
  parseStoredMessage,
  type ConversationRecord,
  type StoredMessage,
} from '../../records/conversation.js';
import { interactionChange, type InteractionRecord } from '../../records/interaction.js';
import type { Change } from '../../storage/journal.js';
import {
  DEFAULT_BINDING_FALLBACK,
  resolveBindingWithFallback,
} from '../../surface/bindingFallback.js';
import { runDetachedFromCommitLock } from '../../surface/concurrency.js';
import { raceWithAbort } from '../../util/async.js';
import { clone, isJsonObject } from '../../util/json.js';
import { expired, now } from '../../util/time.js';
import {
  approvalDeniedReceipt,
  approvalTimeoutReceipt,
  askUserFailTimeoutReceipt,
  askUserTimeoutReceipt,
  type InteractionChannelImpl,
} from '../interaction.js';
import { originalPrepared } from '../tools/arguments.js';
import { storeEvidence } from '../tools/evidence.js';
import { errorContent, projectedToolReceipt } from '../tools/projection.js';
import { callChange, callReplayForDefinition, parseCall, type CallRecord } from '../tools/records.js';
import { recheckDomainToolBeforeDispatch } from './boundary.js';
import { createToolWatchdog } from './quotas.js';
import { finalizeCancelledTurn } from './settle.js';
import type { DriverExecutionContext } from './types.js';

export type RecoveredPendingInteraction = {
  readonly call: CallRecord;
  readonly callId: string;
  readonly interaction: InteractionRecord;
};

export function markScheduleDeliveredIfAcked(call: CallRecord): Pick<CallRecord, 'schedule'> | Record<string, never> {
  if (call.schedule !== undefined && call.schedule.ack !== undefined && call.schedule.delivered !== true) {
    return { schedule: { ...call.schedule, delivered: true } };
  }
  return {};
}

/** Collect all unpaired `running` HITL calls (`ask_user` / `tool_approval`) for one conversation
 *  whose `interaction:<id>` still needs settlement or receipt emission before the turn can call the model. */
export function collectUnpairedHitlCallsForConversation(
  records: ReadonlyMap<string, unknown>,
  interactionChannel: InteractionChannelImpl,
  cid: string,
): RecoveredPendingInteraction[] {
  const paired = new Set<string>();
  const unpaired: Array<{ readonly callRef: string; readonly callId: string }> = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const slots = metaView.messagesForConversation(cid);
    for (const slot of slots) {
      if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0) {
        paired.add(slot.meta.callRef);
      }
    }
    for (const slot of slots) {
      const refs = slot.meta.assistantToolCallRefs;
      if (slot.meta.role !== 'assistant' || refs === undefined || refs.length === 0) continue;
      if (!refs.some(ref => !paired.has(ref))) continue;
      const key = messageKey(cid, slot.meta.index);
      const raw = records.get(key);
      if (raw === undefined) continue;
      const msg = parseStoredMessage(key, cid, raw);
      for (const tc of msg.toolCalls ?? []) {
        if (!paired.has(tc.callRef)) {
          unpaired.push({ callRef: tc.callRef, callId: tc.id });
        }
      }
    }
  } else {
    const msgs = loadConversationMessages(records, cid);
    for (const msg of msgs) {
      if (msg.role === 'tool' && msg.callRef) paired.add(msg.callRef);
    }
    for (const msg of msgs) {
      if (msg.role !== 'assistant') continue;
      for (const tc of msg.toolCalls ?? []) {
        if (!paired.has(tc.callRef)) {
          unpaired.push({ callRef: tc.callRef, callId: tc.id });
        }
      }
    }
  }
  if (unpaired.length === 0) return [];
  const items: RecoveredPendingInteraction[] = [];
  for (const decl of unpaired) {
    const rawCall = records.get(`call:${decl.callRef}`);
    if (!isJsonObject(rawCall)) continue;
    const call = parseCall(decl.callRef, rawCall);
    if (call.status !== 'running' || call.interactionId === undefined) continue;
    const interaction = interactionChannel.get(call.interactionId);
    if (interaction === undefined) continue;
    items.push({ call, callId: decl.callId, interaction });
  }
  return items;
}

export type PausedUnpairedHitlPlan =
  | { readonly kind: 'none' }
  | {
      readonly kind: 'settled';
      readonly changes: Change[];
      readonly cancelledInteractions: readonly InteractionRecord[];
      readonly expiredInteractions: readonly InteractionRecord[];
      readonly nextMessageCount: number;
    }
  | {
      readonly kind: 'waiting';
      readonly preChanges: Change[];
      readonly waitingItems: readonly RecoveredPendingInteraction[];
      readonly expiredInteractions: readonly InteractionRecord[];
      readonly nextMessageCount: number;
    };

/** Inspect unpaired `running` HITL calls on a `paused` conversation before waking via `resume()` or `directive()`:
 *  - `cancelRunningTools: true` synchronously cancels pending interactions and emits paired `role: 'tool'` receipts BEFORE any new `user` message.
 *  - Offline-expired / already-resolved (`ask_user` / denied `tool_approval`) / already-cancelled calls are synchronously settled into paired `role: 'tool'` receipts BEFORE any new `user` message.
 *  - Surviving unexpired `pending` (or approved `tool_approval`) calls return `'waiting'` so callers queue directives and resume HITL without ever appending `role: 'user'` after an unpaired `assistant(toolCalls)`. */
export function preparePausedUnpairedHitlForResume(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly interactionChannel: InteractionChannelImpl;
  readonly conv: ConversationRecord;
  readonly cancelRunningTools: boolean;
  readonly stamp: string;
}): PausedUnpairedHitlPlan {
  const { records, interactionChannel, conv, cancelRunningTools, stamp } = params;
  const cid = conv.conversationId;
  const unpaired = collectUnpairedHitlCallsForConversation(records, interactionChannel, cid);
  if (unpaired.length === 0) return { kind: 'none' };

  const changes: Change[] = [];
  let msgCursor = conv.messageCount;

  const appendPaired = (
    call: CallRecord,
    callId: string,
    status: CallRecord['status'],
    content: string,
    isError: boolean,
    extra?: { readonly error?: CallRecord['error']; readonly evidence?: CallRecord['evidence']; readonly dispatchStarted?: boolean },
  ): void => {
    changes.push(
      callChange({
        ...call,
        ...markScheduleDeliveredIfAcked(call),
        status,
        receiptContent: content,
        receiptIsError: isError,
        ...(extra?.dispatchStarted === undefined ? {} : { dispatchStarted: extra.dispatchStarted }),
        ...(extra?.evidence === undefined ? {} : { evidence: extra.evidence }),
        ...(extra?.error === undefined ? {} : { error: extra.error }),
      }),
    );
    changes.push(
      messageChange(cid, {
        index: msgCursor,
        role: 'tool',
        content,
        callRef: call.callRef,
        callId,
        name: call.name,
        isError,
        turnId: call.turnId,
        requestId: call.requestId,
        createdAt: stamp,
      }),
    );
    msgCursor += 1;
  };

  if (cancelRunningTools) {
    const preparedCancel = interactionChannel.prepareCancelForConversations(new Set([cid]), 'directive-interrupted');
    changes.push(...preparedCancel.changes);
    for (const { call, callId } of unpaired) {
      const content = errorContent('cancelled', 'Interaction was cancelled.');
      appendPaired(call, callId, 'failed', content, true, {
        error: { code: 'cancelled' },
        dispatchStarted: call.dispatchStarted ?? false,
      });
    }
    return {
      kind: 'settled',
      changes,
      cancelledInteractions: preparedCancel.cancelled,
      expiredInteractions: [],
      nextMessageCount: msgCursor,
    };
  }

  const expiredInteractions: InteractionRecord[] = [];
  const waitingItems: RecoveredPendingInteraction[] = [];
  for (const item of unpaired) {
    const { call, callId, interaction } = item;
    if (interaction.status === 'pending' && expired(interaction.expiresAt)) {
      const settledInter: InteractionRecord = { ...interaction, status: 'expired', settledAt: stamp };
      changes.push(interactionChange(settledInter));
      expiredInteractions.push(settledInter);
      if (interaction.kind === 'ask_user') {
        const r = interaction.timeoutBehavior === 'fail_tool' ? askUserFailTimeoutReceipt() : askUserTimeoutReceipt();
        appendPaired(
          call,
          callId,
          r.isError ? 'failed' : 'succeeded',
          r.content,
          r.isError,
          r.isError
            ? { error: { code: 'ask-user-timed-out' }, dispatchStarted: true }
            : { evidence: { value: JSON.parse(r.content) }, dispatchStarted: true },
        );
      } else {
        appendPaired(call, callId, 'failed', approvalTimeoutReceipt(), true, {
          error: { code: 'approval-timed-out' },
          dispatchStarted: false,
        });
      }
      continue;
    }
    if (interaction.status === 'expired') {
      if (interaction.kind === 'ask_user') {
        const r = interaction.timeoutBehavior === 'fail_tool' ? askUserFailTimeoutReceipt() : askUserTimeoutReceipt();
        appendPaired(
          call,
          callId,
          r.isError ? 'failed' : 'succeeded',
          r.content,
          r.isError,
          r.isError
            ? { error: { code: 'ask-user-timed-out' }, dispatchStarted: true }
            : { evidence: { value: JSON.parse(r.content) }, dispatchStarted: true },
        );
      } else {
        appendPaired(call, callId, 'failed', approvalTimeoutReceipt(), true, {
          error: { code: 'approval-timed-out' },
          dispatchStarted: false,
        });
      }
      continue;
    }
    if (interaction.status === 'cancelled') {
      appendPaired(call, callId, 'failed', errorContent('cancelled', 'Interaction was cancelled.'), true, {
        error: { code: 'cancelled' },
        dispatchStarted: call.dispatchStarted ?? false,
      });
      continue;
    }
    if (interaction.status === 'resolved') {
      if (interaction.kind === 'ask_user') {
        const payload = {
          status: 'answered',
          interactionId: interaction.interactionId,
          ...(interaction.resolution ?? {}),
        };
        appendPaired(call, callId, 'succeeded', JSON.stringify(payload), false, {
          evidence: { value: payload },
          dispatchStarted: true,
        });
        continue;
      }
      if (interaction.resolution?.approved !== true) {
        const reason = typeof interaction.resolution?.reason === 'string' ? interaction.resolution.reason : undefined;
        appendPaired(call, callId, 'failed', approvalDeniedReceipt(reason), true, {
          error: { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) },
          dispatchStarted: false,
        });
        continue;
      }
    }
    waitingItems.push(item);
  }

  if (waitingItems.length === 0) {
    return {
      kind: 'settled',
      changes,
      cancelledInteractions: [],
      expiredInteractions,
      nextMessageCount: msgCursor,
    };
  }
  return {
    kind: 'waiting',
    preChanges: changes,
    waitingItems,
    expiredInteractions,
    nextMessageCount: msgCursor,
  };
}

/** Resume surviving unexpired `pending` HITL interactions restored after crash recovery (`Session.recover()`).
 *  Waits for host `interactions.resolve()` or re-armed timer expiry, runs Point-3 atomic pre-dispatch re-check,
 *  and seamlessly resumes the Turn's ReActLoop to completion. */
export function resumeDriverRecoveredPendingInteractions(
  ctx: DriverExecutionContext,
  items: readonly RecoveredPendingInteraction[],
): void {
  if (items.length === 0 || ctx.loopPromise !== null) return;
  const cid = ctx.host.conversationId;
  const conv = ctx.host.getConversation(cid);
  if (conv === undefined || conv.lifecycle !== 'active' || ctx.host.isClosing(cid)) return;

  const firstCall = items[0]!.call;
  const turnId = conv.activeTurnId ?? firstCall.turnId;
  const requestId = firstCall.requestId;
  ctx.pinnedCoreSurface = null;
  ctx.activeTurnId = turnId;
  ctx.activeRequestId = requestId;
  ctx.turnAbort = new AbortController();
  ctx.acceptedContractOutput = { hasOutput: false, value: undefined };
  ctx.pendingReplyCandidate = null;
  ctx.quotaTracker.resumeTurn();

  const signal = ctx.turnAbort.signal;
  const loop = runDetachedFromCommitLock(() => (async () => {
    const exitSuspend = ctx.enterSuspendPhase();
    const exitHitl = ctx.quotaTracker.enterHitlWait();
    const onSessionAbort = (): void => {
      ctx.streamAbort?.abort(new ServiceError('cancelled'));
      ctx.batchToolsAbort?.abort(new ServiceError('cancelled'));
      ctx.turnAbort?.abort(new ServiceError('cancelled'));
      ctx.schedulingTurn?.stop();
    };
    if (ctx.host.sessionSignal.aborted) {
      onSessionAbort();
    } else {
      ctx.host.sessionSignal.addEventListener('abort', onSessionAbort, { once: true });
    }

    try {
      const pinnedProfile = ctx.activeProfile();
      const maxConc = pinnedProfile.toolScheduling?.maxConcurrentTools ?? 1;
      const serialSet = new Set(pinnedProfile.toolScheduling?.serialTools ?? []);
      let activeApproved = 0;
      let serialActive = false;
      const slotWaiters: Array<() => void> = [];
      const acquireExecSlot = async (isSerial: boolean): Promise<() => void> => {
        while (serialActive || (isSerial ? activeApproved > 0 : activeApproved >= maxConc)) {
          await new Promise<void>(r => slotWaiters.push(r));
        }
        if (isSerial) serialActive = true;
        activeApproved += 1;
        return () => {
          activeApproved -= 1;
          if (isSerial) serialActive = false;
          for (const wake of slotWaiters.splice(0)) wake();
        };
      };

      await Promise.all(
        items.map(async ({ call, callId, interaction }) => {
          const outcome = await raceWithAbort(
            ctx.host.interactions.waitForSettlement(interaction.interactionId),
            signal,
          );
          if (ctx.host.sessionSignal.aborted && ctx.pendingCancel === null) {
            return;
          }
          const commitSettled = async (
            status: CallRecord['status'],
            content: string,
            isError: boolean,
            extra?: {
              evidence?: CallRecord['evidence'];
              continuation?: CallRecord['continuation'];
              error?: CallRecord['error'];
              dispatchStarted?: boolean;
              replay?: 'safe' | 'unsafe';
              effectUncertain?: boolean;
              parts?: readonly StoredMessagePart[];
            },
          ): Promise<void> => {
            await ctx.host.runWithCommitLock(async () => {
              const liveConv = ctx.host.getConversation(cid);
              if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid)) return;
              const stamp = now();
              const updatedCall: CallRecord = {
                ...call,
                ...markScheduleDeliveredIfAcked(call),
                status,
                receiptContent: content,
                ...(extra?.parts === undefined ? {} : { receiptParts: extra.parts }),
                receiptIsError: isError,
                ...(extra?.dispatchStarted === undefined ? {} : { dispatchStarted: extra.dispatchStarted }),
                ...(extra?.replay === undefined ? {} : { replay: extra.replay }),
                ...(extra?.effectUncertain === true ? { effectUncertain: true } : {}),
                ...(extra?.evidence === undefined ? {} : { evidence: extra.evidence }),
                ...(extra?.continuation === undefined ? {} : { continuation: extra.continuation }),
                ...(extra?.error === undefined ? {} : { error: extra.error }),
              };
              const receiptMsg: StoredMessage = {
                index: liveConv.messageCount,
                role: 'tool',
                content,
                ...(extra?.parts === undefined ? {} : { parts: extra.parts }),
                callRef: call.callRef,
                callId,
                name: call.name,
                isError,
                turnId,
                requestId,
                createdAt: stamp,
              };
              const nextConv: ConversationRecord = { ...liveConv, messageCount: liveConv.messageCount + 1 };
              ctx.host.commitChanges([
                callChange(updatedCall),
                messageChange(cid, receiptMsg),
                conversationChange(nextConv),
              ]);
              ctx.host.adoptConversation(nextConv);
            });
          };

          if (outcome === 'aborted' || outcome.status === 'cancelled') {
            await commitSettled('failed', errorContent('cancelled', 'Interaction was cancelled.'), true, {
              error: { code: 'cancelled' },
              dispatchStarted: call.dispatchStarted ?? false,
            });
            return;
          }

          if (interaction.kind === 'ask_user') {
            if (outcome.status === 'expired') {
              const receipt = interaction.timeoutBehavior === 'fail_tool'
                ? askUserFailTimeoutReceipt()
                : askUserTimeoutReceipt();
              await commitSettled(
                receipt.isError ? 'failed' : 'succeeded',
                receipt.content,
                receipt.isError,
                receipt.isError
                  ? { error: { code: 'ask-user-timed-out' }, dispatchStarted: true }
                  : { evidence: { value: JSON.parse(receipt.content) }, dispatchStarted: true },
              );
              return;
            }
            const payload = {
              status: 'answered',
              interactionId: interaction.interactionId,
              ...(outcome.resolution ?? {}),
            };
            await commitSettled('succeeded', JSON.stringify(payload), false, {
              evidence: { value: payload },
              dispatchStarted: true,
            });
            return;
          }

          if (outcome.status === 'expired') {
            await commitSettled('failed', approvalTimeoutReceipt(), true, {
              error: { code: 'approval-timed-out' },
              dispatchStarted: false,
            });
            return;
          }
          if (outcome.resolution?.approved !== true) {
            const reason = typeof outcome.resolution?.reason === 'string' ? outcome.resolution.reason : undefined;
            await commitSettled('failed', approvalDeniedReceipt(reason), true, {
              error: { code: 'approval-denied', ...(reason === undefined ? {} : { message: reason }) },
              dispatchStarted: false,
            });
            return;
          }

          const pendingDef = ctx.effectiveTurnSurface().allTools.get(call.name);
          let releasePendingLease: (() => void) | null = pendingDef !== undefined
            ? ctx.host.acquireToolLease(pendingDef)
            : null;
          const releasePending = (): void => {
            releasePendingLease?.();
            releasePendingLease = null;
          };
          let releaseSlot: (() => void) | null = null;
          const execLeaseBox: { release: (() => void) | null } = { release: null };
          try {
            releaseSlot = await acquireExecSlot(serialSet.has(call.name));
            let liveConv: ConversationRecord | undefined;
            let liveDef: ToolDefinition | undefined;
            let effectiveReplay: 'safe' | 'unsafe' = call.replay ?? 'unsafe';
            let blocked = false;
            await ctx.host.runWithCommitLock(async () => {
              liveConv = ctx.host.getConversation(cid);
              if (liveConv === undefined || liveConv.lifecycle === 'closed' || ctx.host.isClosing(cid) || signal.aborted) {
                blocked = true;
                return;
              }
              const checked = recheckDomainToolBeforeDispatch(ctx, liveConv, call.name, call.toolFingerprint);
              if (!checked.ok) {
                blocked = true;
                const stamp = now();
                const content = errorContent(checked.code, checked.message);
                const updatedCall: CallRecord = {
                  ...call,
                  ...markScheduleDeliveredIfAcked(call),
                  status: 'not-executed',
                  receiptContent: content,
                  receiptIsError: true,
                  dispatchStarted: false,
                  error: { code: checked.code, message: checked.message },
                };
                const receiptMsg: StoredMessage = {
                  index: liveConv.messageCount,
                  role: 'tool',
                  content,
                  callRef: call.callRef,
                  callId,
                  name: call.name,
                  isError: true,
                  turnId,
                  requestId,
                  createdAt: stamp,
                };
                const nextConv: ConversationRecord = { ...liveConv, messageCount: liveConv.messageCount + 1 };
                ctx.host.commitChanges([
                  callChange(updatedCall),
                  messageChange(cid, receiptMsg),
                  conversationChange(nextConv),
                ]);
                ctx.host.adoptConversation(nextConv);
                return;
              }
              liveDef = checked.def;
              effectiveReplay = call.replay ?? callReplayForDefinition(liveDef);
              execLeaseBox.release = ctx.host.acquireToolLease(liveDef);
              ctx.host.commitChanges([callChange({ ...call, dispatchStarted: true, replay: effectiveReplay })]);
            });
            releasePending();
            if (blocked || liveDef === undefined || liveConv === undefined) {
              return;
            }
            const preparedArgs = originalPrepared(call.prepared, ctx.host.artifactsDir);
            const watchdog = createToolWatchdog(ctx.activeProfile().limits.toolExecutionTimeoutMs, signal);
            try {
              const convMeta = ctx.frozenConversationMetadata(liveConv);
              const toolCtx: ToolContext = {
                sessionId: ctx.host.sessionId,
                conversationId: cid,
                parentConversationId: liveConv.parentId,
                depth: liveConv.depth,
                profileKey: liveConv.profileKey,
                turnId,
                callId,
                callRef: call.callRef,
                name: liveDef.name,
                signal: watchdog.signal,
                ...(convMeta === undefined ? {} : { conversationMetadata: convMeta }),
                heartbeat: () => watchdog.heartbeat(),
                reportProgress: ctx.makeProgressReporter(turnId, call.callRef, liveDef.name),
              };
              const execPromise = Promise.resolve(liveDef.execute(clone(preparedArgs), toolCtx));
              const abortedPromise = new Promise<never>((_, reject) => {
                if (watchdog.signal.aborted) {
                  reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
                  return;
                }
                watchdog.signal.addEventListener('abort', () => {
                  reject(watchdog.signal.reason ?? new ServiceError('cancelled'));
                }, { once: true });
              });
              const rawValue = await Promise.race([execPromise, abortedPromise]);
              const evidence = storeEvidence(rawValue, ctx.host.artifactsDir);
              const recoverySurface = ctx.effectiveTurnSurface();
              const recoveryProfile = ctx.activeProfile(recoverySurface);
              const resolvedRecBinding = resolveBindingWithFallback({
                surface: recoverySurface,
                policy: ctx.host.bindingFallback ?? DEFAULT_BINDING_FALLBACK,
                phase: 'execution',
                sessionId: ctx.host.sessionId,
                conversationId: cid,
                profileId: liveConv.profileKey,
                currentBinding: liveConv.activeBinding,
              });
              const recoveryContextTokens =
                resolvedRecBinding.kind === 'valid' || resolvedRecBinding.kind === 'fallback'
                  ? resolvedRecBinding.catalogBinding.entry.contextTokens
                  : recoverySurface.modelCatalog.get(liveConv.activeBinding.model)?.entry.contextTokens;
              const effectiveOutputLimit = resolveToolOutputLimit(
                recoveryContextTokens,
                recoveryProfile.context,
                items.length,
              );
              const projected = projectedToolReceipt(liveDef, evidence, rawValue, ctx.host.artifactsDir, {
                callRef: call.callRef,
                sessionId: () => ctx.host.sessionId,
              }, effectiveOutputLimit);
              await commitSettled('succeeded', projected.content, false, {
                evidence,
                continuation: projected.continuation,
                parts: projected.parts,
                dispatchStarted: true,
                replay: effectiveReplay,
              });
            } catch (err) {
              const isUncertainCancel = !watchdog.timedOut() && signal.aborted && effectiveReplay !== 'safe';
              const code = watchdog.timedOut()
                ? 'tool-timeout'
                : signal.aborted
                  ? (isUncertainCancel ? 'result-unknown' : 'cancelled')
                  : err instanceof ServiceError
                    ? err.code
                    : 'tool-error';
              const msg = watchdog.timedOut()
                ? `Tool "${liveDef.name}" exceeded toolExecutionTimeoutMs.`
                : isUncertainCancel
                  ? `Tool "${liveDef.name}" was cancelled after dispatch started; external effect is uncertain.`
                  : err instanceof Error && err.message
                    ? err.message
                    : `Tool "${liveDef.name}" failed.`;
              await commitSettled('failed', errorContent(code, msg), true, {
                error: { code, message: msg, ...(isUncertainCancel ? { effectUncertain: true } : {}) },
                dispatchStarted: true,
                replay: effectiveReplay,
                ...(isUncertainCancel ? { effectUncertain: true } : {}),
              });
            } finally {
              watchdog.dispose();
            }
          } finally {
            releasePending();
            execLeaseBox.release?.();
            releaseSlot?.();
          }
        }),
      );
    } finally {
      ctx.host.sessionSignal.removeEventListener('abort', onSessionAbort);
      exitHitl();
      exitSuspend();
    }

    if (ctx.host.sessionSignal.aborted && ctx.pendingCancel === null) {
      return;
    }
    if (signal.aborted || ctx.pendingCancel !== null) {
      await finalizeCancelledTurn(ctx, turnId, requestId);
      return;
    }
    ctx.pinnedCoreSurface = ctx.host.getSurface();
    await ctx.driveTurn(turnId, requestId, () => ctx.loopPromise === loop);
  })())
    .catch(() => undefined)
    .finally(() => {
      ctx.finishLoopCleanup(loop);
    });

  ctx.loopPromise = loop;
}
