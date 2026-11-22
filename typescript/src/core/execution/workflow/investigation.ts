/** Isolated investigation conversations: records, carrier, replay rebuild, tool chain.

    An investigation owns its own conversation id and turn id, so its messages
    are keyed by the conversation id and never enter the main conversation's
    physical history. It is created by the program, locked to one configuration,
    and completes only through a validated `end` call. A channel that declares
    delegation makes every investigation a generation-0 parent of the same
    supervised tree an interactive main conversation drives. */
import type { ToolDefinition } from '../../../definitions/tool.js';
import type { WorkflowBinding } from '../../../definitions/workflowChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelTool } from '../../../llm/types.js';
import type { InvestigationEntry } from '../../../records/checkpoint.js';
import { INVESTIGATION_PREFIX as CHECKPOINT_PREFIX, WORKFLOW_KEY, investigationKey, scopeOf, withInvestigation } from '../../../records/checkpoint.js';
import type { Change } from '../../../storage/journal.js';
import { newRef } from '../../../util/ids.js';
import { isJsonObject } from '../../../util/json.js';
import { now } from '../../../util/time.js';
import { loadGuard } from '../../context/messages.js';
import type { ConversationMessage } from '../../conversation/conversation.js';
import { admittedCalls, checkPairing, parseMessage } from '../../conversation/conversation.js';
import type { TurnOutcome } from '../../conversation/turn.js';
import type { Caller, DelegationState } from '../../conversation/delegation/state.js';
import { beforeRound as resumeDelegation } from '../../conversation/delegation/observe.js';
import { readyToFinish } from '../../conversation/delegation/waitGraph.js';
import { discardPending } from '../../conversation/delegation/message.js';
import { coordinationChain } from '../../conversation/delegation/tools.js';
import { offer } from '../../conversation/delegation/specs.js';
import type { ToolChain } from '../../tool/batch.js';
import { END_OBLIGATION } from '../../tool/end.js';
import { artifactsDirOf } from '../../tool/evidence.js';
import { effectiveTools, lockedEndTool, modelTools } from '../../tool/registry.js';
import type { WorkflowPort } from './port.js';

/** Journal id prefix of one investigation conversation record. */
export const INVESTIGATION_PREFIX = CHECKPOINT_PREFIX;

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** The frozen system prefix: guard fence, instructions and the end obligation. */
function prefixText(instructions: string): string {
  const guard = loadGuard();
  const system = instructions ? `${guard}\n\n${instructions}` : guard;
  return `${system}\n\n${END_OBLIGATION}`;
}

/** One investigation conversation record: stable identity and locked configuration. */
export type InvestigationConversation = { conversationId: string; key: string; turnId: string; configuration: string };

/** One staged history append: its body, with an optional explicit model response. */
export type AppendedMessage = { role: 'system' | 'user' | 'assistant'; content: string } & Pick<ConversationMessage, 'blocks' | 'responseRef'>;

/** The journal id of one physically ordered message of an investigation. */
export function messageKey(conversationId: string, index: number): string {
  return `message:${conversationId}:${index}`;
}

/** Stage one consecutive history append; `index` is its physical position.

    `turnId` is the investigation turn whose processing produced the message.
    The frozen system prefix is written with the conversation record, before
    any processing, so it carries none — the same split Python's investigation
    keeps. */
export function appendChange(conversation: InvestigationConversation, index: number, message: AppendedMessage, requestId: string, turnId?: string): Change {
  const value: ConversationMessage = {
    role: message.role, content: message.content,
    ...(message.blocks === undefined ? {} : { blocks: message.blocks }),
    ...(message.responseRef === undefined ? {} : { responseRef: message.responseRef }),
    index, createdAt: now(), requestId,
  };
  if (turnId !== undefined) value.turnId = turnId;
  return { id: messageKey(conversation.conversationId, index), value };
}

/** Parse one replayed investigation conversation under its own journal id. */
export function parseConversation(key: string, value: unknown): InvestigationConversation {
  if (!isJsonObject(value) || value.key !== key) throw corrupt();
  if (typeof value.conversationId !== 'string' || typeof value.turnId !== 'string') throw corrupt();
  if (typeof value.configuration !== 'string') throw corrupt();
  return value as InvestigationConversation;
}

/** Rebuild one investigation's message list in physical order; positions must be contiguous.

    A coordination call admitted into a suspended wait keeps its unpaired
    position, exactly like a replayed child conversation. */
export function loadMessages(records: ReadonlyMap<string, unknown>, conversation: InvestigationConversation): ConversationMessage[] {
  const prefix = `message:${conversation.conversationId}:`;
  const messages = [...records.keys()]
    .filter(key => key.startsWith(prefix))
    .map(key => parseMessage(records.get(key)))
    .sort((left, right) => left.index - right.index);
  for (const [position, message] of messages.entries()) {
    if (message.index !== position) throw corrupt();
  }
  if (messages.length < 2) throw corrupt();
  // A replayed investigation must keep the same call/receipt pairing contract.
  checkPairing(messages, admittedCalls(records));
  return messages;
}

/** The locked end schema of one binding; a configuration without it cannot investigate. */
function endSchema(binding: WorkflowBinding): Record<string, unknown> {
  const end = binding.configuration.end;
  if (end === undefined) throw new ServiceError('missing-end-schema');
  return end;
}

/** The locked tool set of one investigation: its resolved user face plus system tools.

    The face is the configuration's declaration resolved against the registry
    at assembly (an omitted declaration inherits every registered user tool,
    `[]` selects none), so an inherited investigation offers what the
    deployment actually registered. A channel that declared delegation adds
    the four coordination tools at generation 0, so an investigation creates
    and supervises children of its own. */
function lockedTools(port: WorkflowPort, binding: WorkflowBinding): ReadonlyMap<string, ToolDefinition> {
  const base = effectiveTools(binding.tools.map(tool => tool.name), port.tools, lockedEndTool(endSchema(binding)));
  const state = port.delegation;
  if (state !== null) for (const tool of offer(state.maxGeneration, 0)) base.set(tool.name, tool);
  return base;
}

/** One isolated investigation: its conversation, its history and its locked tools. */
export class Investigation {
  readonly modelTools: readonly ModelTool[];

  constructor(readonly key: string, readonly binding: WorkflowBinding, readonly conversation: InvestigationConversation, readonly messages: ConversationMessage[], readonly definitions: ReadonlyMap<string, ToolDefinition>) {
    this.modelTools = modelTools(definitions);
  }

  /** Adopt one committed record of this investigation: a message of its history. */
  adopt(id: string, value: unknown): void {
    if (id !== messageKey(this.conversation.conversationId, this.messages.length)) {
      throw new ServiceError('corrupt-session', 503);
    }
    this.messages.push(parseMessage(value));
  }
}

/** The coordination caller view of one investigation's own conversation.

    The caller keeps the deadline the admitted input persisted, when it has one.
    An undeclared workflow still has none; a declared workflow and a loop round
    both keep the original admission deadline for coordination waits and tools. */
export function coordinationCaller(state: DelegationState, port: WorkflowPort, carrier: Investigation): Caller {
  return {
    conversationId: carrier.conversation.conversationId,
    journalKey: carrier.conversation.key,
    generation: 0,
    turnId: carrier.conversation.turnId,
    requestId: port.requestId,
    deadlineAt: port.deadline(),
    scope: carrier.conversation.conversationId,
    history: () => carrier.messages,
    live: () => !port.settled() && !state.closing,
    signal: port.signal,
    qualify: () => port.qualify(),
    cleanupTool: (batch, owner) => port.cleanupTool(batch, owner),
    recordCleanupAttempt: (ref, attempt) => port.recordCleanupAttempt(port.requestId, ref, attempt),
  };
}

/** Resume admitted observe waits and consume accepted messages before one round. */
export async function resumeCoordination(port: WorkflowPort, carrier: Investigation): Promise<void> {
  const state = port.delegation;
  if (state === null) return;
  await resumeDelegation(state, coordinationCaller(state, port, carrier));
}

/** The tool chain of one investigation: its own conversation, turn and history. */
export function chainOf(port: WorkflowPort, carrier: Investigation, settle: (outcome: TurnOutcome, extra?: readonly Change[]) => boolean | void): ToolChain {
  const chain: ToolChain = {
    trackTool: ref => port.trackTool(ref),
    definitions: carrier.definitions,
    registry: port.tools,
    ...(port.channel.limits.maxToolCalls === undefined ? {} : { maxToolCalls: port.channel.limits.maxToolCalls }),
    maxConcurrentTools: port.channel.limits.maxConcurrentTools,
    deadlineAt: port.deadline(),
    dispatchOpen: () => !port.settled() && !port.signal.aborted && !(port.delegation?.closing ?? false),
    qualify: () => port.qualify(),
    cleanup: batch => port.cleanupTool(batch, { conversationId: carrier.conversation.conversationId, turnId: carrier.conversation.turnId, messages: carrier.messages, adopt: (id, value) => carrier.adopt(id, value) }),
    artifactsDir: artifactsDirOf(port.journalPath),
    records: port.records,
    turnId: carrier.conversation.turnId,
    requestId: port.requestId,
    conversationId: carrier.conversation.conversationId,
    messages: () => carrier.messages,
    // One investigation carrier is its own physical history with no fork, so
    // artifact ownership resolves against that same committed history.
    artifactMessages: () => carrier.messages,
    authorize: action => port.toolDecision(action.action, action.tool, action.sources),
    readSources: sources => port.sourceDecision(sources),
    recall: execution => port.recall(execution),
    // Business facts require the original invocation. A rejected/closed batch
    // must not report success to coordination and start an uncommitted child;
    // its dedicated cleanup sink pairs already-admitted external facts instead.
    commit: changes => port.append(changes),
    recoveryBytes: pending => port.recoveryBytes(pending),
    tree: {
      admit: calls => port.admitTools(calls),
      ceiling: () => port.toolCeiling(),
      fail: code => port.failTree(code),
    },
    settle,
    completeEnd: async (candidate, extra) => {
      const state = port.delegation;
      if (state !== null) {
        const caller = coordinationCaller(state, port, carrier);
        let ready: boolean;
        try {
          // The completion gate's per-message read reenters the host; the
          // entry, the input and the deadline are read again inside it.
          ready = await readyToFinish(state, caller);
        } catch (error) {
          // A decided refusal leaves through the existing failure path, but
          // the accepted message is explicitly unprocessed in this turn.
          if (error instanceof ServiceError && error.code === 'conversation-forbidden') discardPendingMessages(port, state, carrier);
          throw error;
        }
        if (!ready) {
          // A carrier that moved during the gate keeps its own terminal: the
          // staged end has no conversation left to pair it with.
          if (caller.live()) retainEnd(port, carrier, extra);
          return false;
        }
      }
      port.qualify();
      return settle({ status: 'completed', output: candidate }, extra);
    },
  };
  const state = port.delegation;
  if (state !== null) {
    const caller = coordinationCaller(state, port, carrier);
    chain.coordination = coordinationChain(state, caller);
  }
  return chain;
}

/** Commit one deferred end at the conversation's current message count.

    The completion gate may already have claimed this conversation's pending
    messages into its history. The staged batch carries the index and count it
    saw before that claim, so committing it as staged would overwrite the
    claimed entries and move the count back. Its messages are re-appended under
    the conversation's own keys at the current length — one count owner — so
    they land after the material they were deferred for while the admitted end
    keeps its paired call. */
function retainEnd(port: WorkflowPort, carrier: Investigation, extra: readonly Change[]): void {
  if (extra.length === 0) return;
  const conversation = carrier.conversation;
  const prefix = `message:${conversation.conversationId}:`;
  const batch: Change[] = [];
  let index = carrier.messages.length;
  for (const change of extra) {
    if (!change.id.startsWith(prefix)) {
      if (change.id !== conversation.key) batch.push(change);
      continue;
    }
    const message = change.value as ConversationMessage;
    batch.push({ id: messageKey(conversation.conversationId, index), value: { ...message, index } });
    index += 1;
  }
  if (batch.length === 0) return;
  port.append(batch);
}

/** Mark this investigation's still-pending messages explicitly unprocessed. */
function discardPendingMessages(port: WorkflowPort, state: DelegationState, carrier: Investigation): void {
  const batch: Change[] = [];
  discardPending(state, batch, carrier.conversation.key);
  if (batch.length === 0) return;
  port.append(batch);
}

/** The creation batch of one investigation: its active checkpoint entry and its opening messages. */
function creationChanges(port: WorkflowPort, key: string, binding: WorkflowBinding, conversation: InvestigationConversation, material: string): Change[] {
  const system = prefixText(binding.configuration.instructions);
  const entry: InvestigationEntry = { conversationKey: conversation.key, status: 'active' };
  // Timestamp callbacks can open a sibling. Read the checkpoint only after
  // both opening messages have been staged, so its entry survives this batch.
  const changes: Change[] = [
    { id: conversation.key, value: conversation },
    appendChange(conversation, 0, { role: 'system', content: system }, port.requestId),
    appendChange(conversation, 1, { role: 'user', content: material }, port.requestId, conversation.turnId),
  ];
  changes.push({ id: WORKFLOW_KEY, value: withInvestigation(port.record(), key, entry) });
  return changes;
}

/** Build one fresh investigation carrier together with its creation batch.

    The conversation record id carries the round scope, so equal stable keys
    of different loop rounds address different conversations; the checkpoint
    map key stays the stable key an advance looks up. */
export function openInvestigation(port: WorkflowPort, binding: WorkflowBinding, key: string, material: string): { carrier: Investigation; changes: Change[] } {
  const conversation: InvestigationConversation = {
    conversationId: newRef(),
    key: investigationKey(key, scopeOf(port.record())),
    turnId: port.newTurnId(),
    configuration: binding.configuration.name,
  };
  const carrier = new Investigation(key, binding, conversation, [], lockedTools(port, binding));
  return { carrier, changes: creationChanges(port, key, binding, conversation, material) };
}

/** Rebuild one investigation carrier from its replayed conversation record. */
export function restoreInvestigation(port: WorkflowPort, binding: WorkflowBinding, key: string, value: unknown): Investigation {
  const conversation = parseConversation(investigationKey(key, scopeOf(port.record())), value);
  const messages = loadMessages(port.records, conversation);
  return new Investigation(key, binding, conversation, messages, lockedTools(port, binding));
}

/** The checkpoint entry of one completed investigation. */
export function completedEntry(carrier: Investigation, candidate: unknown): InvestigationEntry {
  return { conversationKey: carrier.conversation.key, status: 'completed', candidate };
}