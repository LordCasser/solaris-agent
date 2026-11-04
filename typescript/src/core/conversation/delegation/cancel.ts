/** conversation_cancel: stop one direct child and its descendants. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { Caller, DelegationState } from './state.js';
import { childrenOf } from './state.js';
import type { Child } from './child.js';
import { closeSubtree } from './child.js';

/** Cancel one direct child subtree; the receipt reports its final status. */
export async function runCancel(state: DelegationState, caller: Caller, prepared: Record<string, unknown>): Promise<Record<string, unknown>> {
  const conversationId = prepared.conversationId;
  if (typeof conversationId !== 'string') throw new ServiceError('invalid-arguments');
  const target = directChild(state, caller.turnId, conversationId);
  if (target === undefined) throw new ServiceError('conversation-forbidden', 403);
  const status = target.record.status;
  if (status !== 'working') return { conversationId, status };
  closeSubtree(state, target, 'cancelled', 'cancelled');
  return { conversationId, status: 'cancelled' };
}

/** The direct child of one turn carrying one conversation id, when present. */
function directChild(state: DelegationState, turnId: string, conversationId: string): Child | undefined {
  return childrenOf(state, turnId).find(child => child.record.conversationId === conversationId);
}
