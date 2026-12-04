/** Built-in `conversation_cancel` strict-descendant subtree cancellation handler (Layer 3). */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';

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
  cancelSubtree(
    targetId: string,
    requiredAncestor: string,
  ): Promise<{ readonly cancelledIds: readonly string[]; readonly cancelledInteractions: number }>;
};

export async function runConversationCancel(args: CancelArguments, port: CancelPort): Promise<Record<string, unknown>> {
  const result = await port.cancelSubtree(args.targetId, port.callerId);
  return {
    targetId: args.targetId,
    cancelledIds: result.cancelledIds,
    cancelledInteractions: result.cancelledInteractions,
  };
}
