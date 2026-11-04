/** Supervised delegation: child conversations, waits, and same-tree messages. */
export { COORDINATION_TOOLS, offer, prepareArguments } from './specs.js';
export { DelegationState } from './state.js';
export type { Caller, ConversationEntry, ConversationStatus, ConversationSource, DelegationPort, InboxRecord, MainAdapter } from './state.js';
export { childKey, inboxKey, childrenOf, conversations, requireSameTree, summary, suspendedCall } from './state.js';
export { createChild, adoptChildren, resumeAfterRestart, closeChild, closeSubtree, stageTurnClosures } from './child.js';
export type { Child, ChildRecord } from './child.js';
export { runObserve, beforeRound } from './observe.js';
export { readyToFinish, notify } from './waitGraph.js';
export { consume } from './message.js';
export { stageOpenClosures } from './receipts.js';
export { runCoordination } from './tools.js';
