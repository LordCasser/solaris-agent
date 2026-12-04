/** Built-in `conversation_terminate` strict-descendant convergent subtree termination handler (Layer 3). */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';

export type TerminateArguments = {
  readonly targetId: string;
};

/** Strictly validate `conversation_terminate` arguments (`{ targetId: non-empty string }`, `additionalProperties: false`, NO `.trim()`). */
export function parseTerminateArguments(value: unknown): TerminateArguments {
  if (!isJsonObject(value)) {
    throw new ServiceError('invalid-arguments', 400);
  }
  onlyKeys(value, ['targetId'], 'invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.length === 0) {
    throw new ServiceError('invalid-arguments', 400);
  }
  return { targetId: value.targetId };
}

export type TerminateSubtreeResult = {
  readonly conversationId: string;
  readonly lifecycle: 'closed';
  readonly closedAt: string;
  readonly closedSubtreeCount: number;
  readonly alreadyClosed: boolean;
};

export type TerminatePort = {
  readonly callerId: string;
  terminateSubtree(targetId: string, requiredAncestor: string): Promise<TerminateSubtreeResult>;
};

export async function runConversationTerminate(
  args: TerminateArguments,
  port: TerminatePort,
): Promise<TerminateSubtreeResult> {
  return await port.terminateSubtree(args.targetId, port.callerId);
}
