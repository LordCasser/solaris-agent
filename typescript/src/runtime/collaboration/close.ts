/** Built-in `conversation_close` strict-descendant convergent subtree close handler (Layer 3). */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';

export type CloseArguments = {
  readonly targetId: string;
};

/** Strictly validate `conversation_close` arguments (`{ targetId: non-empty string }`, `additionalProperties: false`, NO `.trim()`). */
export function parseCloseArguments(value: unknown): CloseArguments {
  if (!isJsonObject(value)) {
    throw new ServiceError('invalid-arguments', 400);
  }
  onlyKeys(value, ['targetId'], 'invalid-arguments');
  if (typeof value.targetId !== 'string' || value.targetId.length === 0) {
    throw new ServiceError('invalid-arguments', 400);
  }
  return { targetId: value.targetId };
}

export type CloseSubtreeResult = {
  readonly conversationId: string;
  readonly lifecycle: 'closed';
  readonly closedAt: string;
  readonly closedSubtreeCount: number;
  readonly alreadyClosed: boolean;
};

export type ClosePort = {
  readonly callerId: string;
  closeSubtree(targetId: string, requiredAncestor: string): Promise<CloseSubtreeResult>;
};

export async function runConversationClose(args: CloseArguments, port: ClosePort): Promise<CloseSubtreeResult> {
  return await port.closeSubtree(args.targetId, port.callerId);
}
