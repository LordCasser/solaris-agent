/** Coordination dispatch: validate one call, then route it to its handler.

    Failures of the tool contract become one failed receipt through the
    shared batch flow (the caller of `runCoordination` throws onward); only
    facts that belong to the whole input — a deadline, an undecided
    authorization, a failing journal — propagate past this boundary. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { Change } from '../../../storage/journal.js';
import type { ToolCallEntry } from '../conversation.js';
import { COORDINATION_TOOLS, prepareArguments } from './specs.js';
import type { Caller, DelegationState } from './state.js';
import { createChild } from './child.js';
import { runObserve } from './observe.js';
import { runCancel } from './cancel.js';
import type { CoordinationChain } from '../../tool/batch.js';
import { requireSameTree } from './state.js';
import type { SendPlan } from './message.js';
import { isAskReceipt, prepareSend, qualifyDelivery, receivedArtifact, runMessage } from './message.js';
import { notify } from './waitGraph.js';

/** What one coordination handler hands back to the tool batch. */
export type CoordinationOutcome = {
  value: unknown;
  prepared: unknown;
  staged: Change[];
  /** The material a successful result actually read, when the handler resolved it. */
  sources?: readonly string[];
  /** The actual adopted model request of a successful ask. */
  askRequestRef?: string;
  /** Runs once the receipt batch is durable (the child drive start). */
  start?: () => void;
};

/** Prepare and run one coordination system call inside its caller. */
export function coordinationChain(state: DelegationState, caller: Caller): CoordinationChain {
  return {
    run: (entry, plan) => runCoordination(state, caller, entry, plan),
    prepareSend: (target, ref, preceding) => prepareSend(state, caller, target, ref, preceding),
    handoffOwner: ref => receivedArtifact(state, caller, ref),
    qualifySend: (targetId, turnId) => {
      qualifyDelivery(state, caller);
      const target = requireSameTree(state, caller, targetId, false);
      if (target.status !== 'working' || target.turnId !== turnId) throw new ServiceError('target-finished');
    },
  };
}

export async function runCoordination(state: DelegationState, caller: Caller, entry: ToolCallEntry, plan?: SendPlan): Promise<CoordinationOutcome> {
  caller.qualify?.();
  const spec = COORDINATION_TOOLS.get(entry.name);
  if (spec === undefined) throw new ServiceError('internal-error', 500);
  const prepared = prepareArguments(spec, entry.arguments);
  caller.qualify?.();
  if (state.closing || !caller.live() || caller.signal?.aborted) throw new ServiceError('cancelled');
  const release = state.port.trackTool(entry.callRef);
  try {
    if (entry.name === 'conversation_create') {
      const created = createChild(state, caller, prepared);
      return { value: created.value, prepared, staged: created.staged, ...(created.start === undefined ? {} : { start: created.start }) };
    }
    if (entry.name === 'conversation_observe') {
      return { value: await runObserve(state, caller, entry, prepared), prepared, staged: [] };
    }
    if (entry.name === 'conversation_cancel') {
      return { value: await runCancel(state, caller, prepared), prepared, staged: [] };
    }
    // A send stages its inbox fact: it commits with the accepted receipt.
    const staged: Change[] = [];
    const value = await runMessage(state, caller, entry, prepared, staged, plan);
    if (isAskReceipt(value)) return { value: value.value, prepared, staged, sources: value.sources, askRequestRef: value.askRequestRef };
    return { value, prepared, staged, ...(acceptedSend(entry, prepared) ? { start: () => notify(state) } : {}) };
  } finally {
    release();
  }
}

/** Whether this handler outcome staged a next-step message for its target.

    Only a successful `send` returns here; a refused send throws before this
    outcome exists, so it produces no wakeup. It runs through `start`, i.e.
    only after the receipt batch carrying the inbox fact and the accepted
    receipt is durable. The wakeup asks a suspended observe to re-read
    committed facts; it neither advances the target nor consumes the message,
    which stays pending until the receiver's own boundary claims it. */
function acceptedSend(entry: ToolCallEntry, prepared: Record<string, unknown>): boolean {
  return entry.name === 'conversation_message' && prepared.mode === 'send';
}
