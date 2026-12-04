/** Built-in `conversation_send` reliable 4-state fire-and-forget inbox delivery with auto-wake & artifactRefs handoff (Schema v7). */
import { ServiceError } from '../../errors/serviceError.js';
import { inboxChange, type ConversationRecord, type InboxMessageRecord } from '../../records/conversation.js';
import type { Change } from '../../storage/journal.js';
import { canPersist, isJsonObject, onlyKeys } from '../../util/json.js';
import { ARTIFACT_REF, CONTINUATION_REF } from '../tools/evidence.js';
import { createInboxMessage, resolveSessionArtifactProducer } from './inbox.js';

const SEND_ARGUMENT_KEYS = ['targetId', 'content', 'autoWake', 'artifactRefs'] as const;

export type SendArguments = {
  readonly targetId: string;
  readonly content: string;
  readonly autoWake: boolean;
  readonly artifactRefs?: readonly string[];
};

export function parseSendArguments(value: unknown): SendArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments', 400);
  onlyKeys(value, SEND_ARGUMENT_KEYS, 'invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.trim().length === 0) {
    throw new ServiceError('invalid-arguments', 400, { field: 'targetId' });
  }
  if (typeof value.content !== 'string' || value.content.trim().length === 0 || !canPersist(value.content)) {
    throw new ServiceError('invalid-arguments', 400, { field: 'content' });
  }
  if (value.autoWake !== undefined && typeof value.autoWake !== 'boolean') {
    throw new ServiceError('invalid-arguments', 400, { field: 'autoWake' });
  }
  let cleanArtifactRefs: string[] | undefined;
  if (value.artifactRefs !== undefined) {
    if (!Array.isArray(value.artifactRefs)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'artifactRefs' });
    }
    const seen = new Set<string>();
    const refs: string[] = [];
    for (const rawRef of value.artifactRefs) {
      if (typeof rawRef !== 'string' || !canPersist(rawRef)) {
        throw new ServiceError('invalid-input', 400, { field: 'artifactRefs' });
      }
      const trimmed = rawRef.trim();
      if (!ARTIFACT_REF.test(trimmed) && !CONTINUATION_REF.test(trimmed)) {
        throw new ServiceError('invalid-input', 400, { field: 'artifactRefs', artifactRef: rawRef });
      }
      if (!seen.has(trimmed)) {
        seen.add(trimmed);
        refs.push(trimmed);
      }
    }
    if (refs.length > 0) cleanArtifactRefs = refs;
  }
  return {
    targetId: value.targetId.trim(),
    content: value.content,
    autoWake: value.autoWake !== false,
    ...(cleanArtifactRefs === undefined ? {} : { artifactRefs: cleanArtifactRefs }),
  };
}

export type SendPort = {
  readonly callerId: string;
  readonly callRef: string;
  readonly records: ReadonlyMap<string, unknown>;
  getConversation(conversationId: string): ConversationRecord | undefined;
  isClosing?(conversationId: string): boolean;
  hasPendingAskUser?(conversationId: string): boolean;
  commitChanges(changes: readonly Change[]): number;
  wakeTarget(targetId: string, mode: 'auto-wake' | 'notify'): void;
};

/** Execute 4-state OTP cast inbox routing for `conversation_send` (NEVER creates `delegation:*` or wait edges):
 *  1. `closed` (or closing) -> reject with `ServiceError('target-closed', 409)` carrying pure structured details
 *  2. `idle` + `autoWake !== false` (and no pending `ask_user`) -> persist inbox (`wake: 'always'`) & auto-wake target driver
 *  3. `active` -> persist inbox & notify active target (wakes Coalescing/SuspendedWait/CompletionGate)
 *  4. `paused` (or `idle` with `autoWake === false`) -> persist inbox safely without auto-waking */
export function runConversationSend(args: SendArguments, port: SendPort): Record<string, unknown> {
  if (args.targetId === port.callerId) {
    throw new ServiceError('self-target-forbidden', 400, { conversationId: args.targetId });
  }
  const target = port.getConversation(args.targetId);
  if (target === undefined) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: args.targetId });
  }
  if (target.lifecycle === 'closed' || port.isClosing?.(args.targetId) === true) {
    throw new ServiceError('target-closed', 409, {
      conversationId: args.targetId,
      retention: target.retention,
      canAsk: true,
      ...(target.closedAt === undefined ? {} : { closedAt: target.closedAt }),
    });
  }

  let producerCallRefs: Record<string, string> | undefined;
  if (args.artifactRefs !== undefined && args.artifactRefs.length > 0) {
    producerCallRefs = {};
    for (const ref of args.artifactRefs) {
      producerCallRefs[ref] = resolveSessionArtifactProducer(port.records, ref, port.callerId);
    }
  }

  const inboxRecord: InboxMessageRecord = createInboxMessage({
    fromConversationId: port.callerId,
    toConversationId: args.targetId,
    senderCallRef: port.callRef,
    content: args.content,
    wake: args.autoWake ? 'always' : 'if_active',
    ...(args.artifactRefs === undefined ? {} : { artifactRefs: args.artifactRefs }),
    ...(producerCallRefs === undefined ? {} : { producerCallRefs }),
  });

  port.commitChanges([inboxChange(inboxRecord)]);

  let woke = false;
  const targetPendingAskUser = port.hasPendingAskUser?.(args.targetId) === true;
  if (target.lifecycle === 'idle' && args.autoWake && !targetPendingAskUser) {
    port.wakeTarget(args.targetId, 'auto-wake');
    woke = true;
  } else if (target.lifecycle === 'active') {
    port.wakeTarget(args.targetId, 'notify');
  }

  return {
    messageId: inboxRecord.messageId,
    targetId: args.targetId,
    targetLifecycle: target.lifecycle,
    status: 'queued',
    woke,
    ...(args.artifactRefs === undefined ? {} : { artifactRefs: [...args.artifactRefs] }),
  };
}
