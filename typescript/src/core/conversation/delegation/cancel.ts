/** Built-in `conversation_cancel` strict-descendant subtree cancellation handler (Layer 3). */
import { ServiceError } from '../../../errors/serviceError.js';
import { isJsonObject } from '../../../util/json.js';

export type CancelArguments = {
  readonly targetId: string;
};

export function parseCancelArguments(value: unknown): CancelArguments {
  if (!isJsonObject(value) || typeof value.targetId !== 'string' || value.targetId.trim().length === 0) {
    throw new ServiceError('invalid-arguments');
  }
  return { targetId: value.targetId.trim() };
}

export type CancelPort = {
  readonly callerId: string;
  isDescendant(ancestorId: string, targetId: string): boolean;
  hasConversation(conversationId: string): boolean;
  cancelSubtree(targetId: string): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }>;
};

export async function runConversationCancel(args: CancelArguments, port: CancelPort): Promise<Record<string, unknown>> {
  if (!port.hasConversation(args.targetId)) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: args.targetId });
  }
  if (!port.isDescendant(port.callerId, args.targetId)) {
    throw new ServiceError('not-descendant', 403, {
      callerId: port.callerId,
      targetId: args.targetId,
    });
  }
  const result = await port.cancelSubtree(args.targetId);
  return {
    targetId: args.targetId,
    cancelledIds: result.cancelledIds,
    cancelledInteractions: result.cancelledInteractions,
  };
}
