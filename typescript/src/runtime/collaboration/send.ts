/** Built-in `conversation_send` reliable 4-state inbox delivery with auto-wake & artifact handoff (Layer 3). */
import { ServiceError } from '../../errors/serviceError.js';
import { inboxChange, type ConversationRecord, type InboxMessageRecord } from '../../records/conversation.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';
import { createInboxMessage, resolveSessionArtifactProducer } from './inbox.js';

export type SendArguments = {
  readonly targetId: string;
  readonly content: string;
  readonly autoWake: boolean;
  readonly artifactRef?: string;
};

export function parseSendArguments(value: unknown): SendArguments {
  if (!isJsonObject(value)) throw new ServiceError('invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (typeof value.content !== 'string' || value.content.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  if (value.autoWake !== undefined && typeof value.autoWake !== 'boolean') {
    throw new ServiceError('invalid-arguments');
  }
  if (value.artifactRef !== undefined && (typeof value.artifactRef !== 'string' || value.artifactRef.trim().length === 0)) {
    throw new ServiceError('invalid-arguments');
  }
  return {
    targetId: value.targetId.trim(),
    content: value.content,
    autoWake: value.autoWake !== false,
    ...(value.artifactRef === undefined ? {} : { artifactRef: value.artifactRef.trim() }),
  };
}

export type SendPort = {
  readonly callerId: string;
  readonly callRef: string;
  readonly records: ReadonlyMap<string, unknown>;
  getConversation(conversationId: string): ConversationRecord | undefined;
  isClosing?(conversationId: string): boolean;
  commitChanges(changes: readonly Change[]): number;
  wakeTarget(targetId: string, mode: 'auto-wake' | 'notify'): void;
};

/** Execute 4-state inbox routing for `conversation_send`:
 *  1. `closed` (or closing) -> reject with `ServiceError('target-closed', 409)` carrying pure structured details
 *  2. `idle` + `persistent` + `autoWake !== false` -> persist inbox & auto-wake target driver in same turn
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

  let producerCallRef: string | undefined;
  if (args.artifactRef !== undefined) {
    producerCallRef = resolveSessionArtifactProducer(port.records, args.artifactRef, port.callerId);
  }

  const inboxRecord: InboxMessageRecord = createInboxMessage({
    fromConversationId: port.callerId,
    toConversationId: args.targetId,
    senderCallRef: port.callRef,
    content: args.content,
    wake: args.autoWake ? 'always' : 'if_active',
    ...(args.artifactRef === undefined ? {} : { artifactRef: args.artifactRef, producerCallRef }),
  });

  port.commitChanges([inboxChange(inboxRecord)]);

  let woke = false;
  if (target.lifecycle === 'idle' && target.retention === 'persistent' && args.autoWake) {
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
    ...(args.artifactRef === undefined ? {} : { artifactRef: args.artifactRef }),
  };
}
