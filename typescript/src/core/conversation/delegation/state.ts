/** Session-side delegation state: the conversation index and its snapshots.

    One session that declares delegation owns a tree of conversations: the
    interactive main conversation plus every created child. This module is
    the shared memory of that tree — the index, the bounded summaries, the
    same-tree resolution and the suspended-wait position — while the driving
    loops live in the sibling modules. */
import type { ToolAccess, ToolDefinition } from '../../../definitions/tool.js';
import type { Provider } from '../../../definitions/provider.js';
import type { Delegation } from '../../../definitions/delegation.js';
import type { WorkflowBinding, WorkflowChannel } from '../../../definitions/workflowChannel.js';
import type { InteractiveChannel } from '../../../definitions/interactiveChannel.js';
import type { LoopChannel } from '../../../definitions/loopChannel.js';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ProviderProtocol } from '../../../llm/types.js';
import type { ProviderModel } from '../../../definitions/provider.js';
import type { Sampling } from '../../../definitions/configOptions.js';
import type { ContextHistory } from '../../execution/compaction.js';
import type { RecallExecution, RecallOutcome } from '../../tool/batch.js';
import type { ObservationPort } from '../../model/observation.js';
import type { SelectionSource } from '../../model/selection.js';
import type { AttemptRecord } from '../../model/attempt.js';
import type { FrozenRequest } from '../../model/request.js';
import type { CallRecord } from '../../tool/records.js';
import type { TreeAdmission } from '../../execution/treeQuota.js';
import type { Change } from '../../../storage/journal.js';
import type { ConversationMessage, MessageMaterial } from '../conversation.js';
import { parseMessage } from '../conversation.js';
import { isJsonObject } from '../../../util/json.js';
import type { ToolCleanup, ToolCleanupOwner } from '../../tool/batch.js';
import type { BackgroundTasks } from '../../tool/background.js';
import type { Child } from './child.js';

/** Journal id prefix of one child conversation record. */
export const CHILD_PREFIX = 'conversation:child:';

/** Journal id prefix of one internal inbox message; the callRef is stable. */
export const INBOX_PREFIX = 'inbox:';

export type ConversationStatus = 'working' | 'completed' | 'failed' | 'cancelled';

/** The model facts one entry samples with; the target configuration decides. */
export type ConversationSource = {
  configuration: { model: string; sampling: Sampling };
  model: ProviderModel;
  provider: Provider;
};

/** One conversation of the session tree, as the coordination tools see it. */
export type ConversationEntry = {
  key: string;
  conversationId: string;
  generation: number;
  status: ConversationStatus;
  turnId: string | null;
  requestId: string | null;
  source: ConversationSource;
  history(): readonly ConversationMessage[];
  child?: Child;
};

/** The conversation a coordination call runs in. */
export type Caller = {
  readonly conversationId: string;
  readonly journalKey: string;
  readonly generation: number;
  readonly turnId: string;
  readonly requestId: string;
  readonly deadlineAt: string | undefined;
  /** The message-id scope; undefined keeps the main conversation's plain ids. */
  readonly scope: string | undefined;
  history(): readonly ConversationMessage[];
  /** Whether this conversation still accepts new committed facts. */
  live(): boolean;
  /** Only workflow invocations bind these; main/child retain their own lifecycle. */
  readonly signal?: AbortSignal;
  qualify?(): void;
  cleanupTool?(batch: ToolCleanup, owner: ToolCleanupOwner): void;
  recordCleanupAttempt?(ref: string, attempt: AttemptRecord): boolean;
};

/** The live adapter of the main conversation; the interactive session binds it. */
export type MainAdapter = {
  status(): ConversationStatus;
  turnId(): string | null;
  requestId(): string | null;
  history(): readonly ConversationMessage[];
  source(): ConversationSource;
};

/** What the delegation subsystem needs from its owning session. */
export type DelegationPort = ObservationPort & {
  trackTool(callRef: string): () => void;
  readonly channel: InteractiveChannel | WorkflowChannel | LoopChannel;
  readonly protocol: ProviderProtocol;
  registry: ReadonlyMap<string, ToolDefinition>;
  readonly journalPath: string;
  readonly records: ReadonlyMap<string, unknown>;
  /** The interactive main conversation; a workflow session has none. */
  readonly main: MainAdapter | null;
  /** The workflow investigations of this session, as tree entries. */
  investigations?(): readonly ConversationEntry[];
  /** Fixed-path history consumption; live carriers still own execution and indices. */
  historyConversations(entries: ReadonlyMap<string, ConversationEntry>): ReadonlyMap<string, ConversationEntry>;
  readHistory(conversationKey: string): readonly ConversationMessage[];
  /** The authorized fixed history, optionally through one closed physical boundary.

      Child answer rounds compact through the same projection the main turn uses.
      Ask still passes the closed physical index and reads only the prefix it needs. */
  readContext(conversationKey: string, throughIndex?: number): ContextHistory;
  /** System recall against one frozen child answer. */
  recall(execution: RecallExecution): Promise<RecallOutcome>;
  check(action: 'read' | 'execute', model?: string): void;
  toolDecision(action: 'execute' | 'read', tool: ToolAccess, sources: readonly string[]): boolean | null;
  /** The host's current read decision for one bare material source set. */
  sourceDecision(sources: readonly string[]): boolean | null;
  /** The Session's single background task table; absent or null keeps the experiment closed.

      Only an interactive channel that enabled it has one, and every child of
      that session shares it with the main conversation. */
  readonly background?: BackgroundTasks | null;
  /** The branch the session's current path is on; a child's tasks bind to it. */
  backgroundBranch?(): string;
  /** Discoverable catalog frozen with the session. */
  skillCatalog(): import('../../model/skillCatalog.js').SkillCatalogView;
  /** The selected ancestor path of a frozen ask. */
  readRecords(untilCommit: number, branchId?: string, head?: string): ReadonlyMap<string, unknown>;
  /** Current branch ancestry, captured without a host callback. */
  pathRecords(): ReadonlyMap<string, unknown>;
  secretFor(provider: Provider): string;
  signalFor(requestId: string): AbortSignal;
  deadlineFor(requestId: string): string | undefined;
  inputSettled(requestId: string): boolean;
  recordAttempt(requestId: string, requestRef: string, attempt: AttemptRecord): boolean;
  /** One admitted input's fixed selection, as its own dispatch copies it. */
  selectionFor(requestId: string): SelectionSource;
  /** Freeze logical model requests under that input's shared tree quota. */
  commitModel(requestId: string, changes: readonly Change[]): boolean;
  /** Admit one tool batch against the shared tool quota of that input. */
  admitTools(requestId: string, calls: readonly { readonly callRef: string }[]): TreeAdmission;
  /** The shared tool ceiling, or undefined when this input did not fix one. */
  toolCeiling(requestId: string): number | undefined;
  /** Fail the external input unless a stop reason is already saved. */
  failTree(requestId: string, code: string): void;
  /** Hand one child's unavailable completion decision to its admitting input.

      A child has no blocked checkpoint of its own, so the input that created it
      owns the position: this is the same block every other unavailable
      execution decision uses, with no child terminal and no discarded message. */
  blockOwner(requestId: string): void;
  /** Copy one frozen request for the provider, appending snapshot skill text. */
  outbound(request: FrozenRequest): FrozenRequest;
  /** Check the whole source set one frozen request is about to send. */
  authorizeSources(request: FrozenRequest): void;
  /** Bytes of the journal line `recover()` would append after `pending` commits. Pure. */
  recoveryBytes(pending: readonly Change[]): number;
};

/** One accepted internal message; `messageId` is the sending callRef.

    `sources` is the material closure the message froze at admission: the
    sender's committed tool receipts, the internal material it had consumed
    and the `skill:` sources its input selected. A receiver without current
    read of that set may not consume it, and every later ask/send keeps
    passing the same set instead of washing it. */
export type InboxRecord = MessageMaterial & {
  messageId: string;
  senderConversationId: string;
  targetKey: string;
  targetTurn: string;
  content: string;
  delivery: 'pending' | 'consumed' | 'discarded';
  sources: readonly string[];
};

export function childKey(parentTurnId: string, delegationKey: string): string {
  return `${CHILD_PREFIX}${parentTurnId}:${delegationKey}`;
}

export function inboxKey(messageId: string): string {
  return `${INBOX_PREFIX}${messageId}`;
}

/** Whether this session's conversations run under the tool-scheduling experiment.

    Only an interactive channel that declared `toolScheduling` opts in; the
    Session then wires the control table the scheduler's zero-sampling waits
    address. A workflow or loop channel has no such declaration, so its
    investigations and children keep the fixed-group batch contract. */
export function schedulingEnabled(state: DelegationState): boolean {
  return state.port.channel.kind === 'interactive' && state.port.channel.toolScheduling !== undefined;
}

/** Whether this interactive channel mounts the scheduling control tool.

    {@link schedulingEnabled} is the experiment itself and is true for both
    tiers. Only `control` — the tier when `mode` is omitted — has a control
    plane. `overlap` does not. */
export function schedulingControl(state: DelegationState): boolean {
  const channel = state.port.channel;
  return channel.kind === 'interactive' && channel.toolScheduling !== undefined && (channel.toolScheduling.mode ?? 'control') === 'control';
}

/** The live state of one session's delegation tree. */
export class DelegationState {
  readonly maxGeneration: number;
  readonly maxChildren: number;
  targets: ReadonlyMap<string, WorkflowBinding>;
  readonly children = new Map<string, Child>();
  readonly inbox = new Map<string, InboxRecord>();
  /** Registered wakeups; a notification only wakes, facts decide. */
  readonly waiters: (() => void)[] = [];
  /** Scheduled observes currently waiting in this process. These are never resumed from disk. */
  readonly activeScheduledObserves = new Set<string>();
  /** Set once the session begins closing: drives stop without writing. */
  closing = false;
  private boundary: ((changes: readonly Change[]) => void) | null = null;

  constructor(readonly port: DelegationPort, declaration: Delegation, targets: ReadonlyMap<string, WorkflowBinding>) {
    this.maxGeneration = declaration.maxGeneration;
    this.maxChildren = declaration.maxChildren;
    this.targets = targets;
  }

  /** Point future child creates at the refreshed targets and registry.

      Children already constructed keep the binding and definitions they
      captured. `port` itself stays; only the registry it reads is replaced. */
  replaceFace(targets: ReadonlyMap<string, WorkflowBinding>, registry: ReadonlyMap<string, ToolDefinition>): void {
    this.targets = targets;
    this.port.registry = registry;
  }

  /** Bind the session's single commit boundary once the session state exists. */
  bindBoundary(commit: (changes: readonly Change[]) => void): void {
    this.boundary = commit;
  }

  /** Begin the session close: wake every waiter, stop writing, keep facts.

      The closing flag is set first, so every dispatch and write gate a
      child's scheduler rechecks already observes the close before the
      scheduler is asked to stop its in-flight work. */
  beginClose(): void {
    this.closing = true;
    for (const child of this.children.values()) child.stopScheduling();
    for (const wake of [...this.waiters]) wake();
  }

  /** Append one batch through the owning session's commit boundary. */
  commit(changes: readonly Change[]): void {
    if (changes.length === 0) return;
    const boundary = this.boundary;
    if (boundary === null) throw new ServiceError('internal-error', 500);
    boundary(changes);
  }

  /** Route one committed batch into the live carriers of the tree.

      A child record that just left `working` also stops that child turn's
      background tasks and its tool scheduler: the terminal is already
      durable, so both are requests to terminate what the closed turn still
      runs, never a rewrite. The scheduler stops after the record is adopted,
      so a dispatch gate it wakes reads the terminal, not the working record. */
  adopt(changes: readonly Change[]): void {
    const closed: Child[] = [];
    for (const change of changes) this.adoptChange(change.id, change.value, closed);
    for (const child of closed) {
      child.stopScheduling();
      this.port.background?.stopTurn(child.record.key, child.record.turnId);
    }
  }

  private adoptChange(id: string, value: unknown, closed: Child[]): void {
    if (id.startsWith(CHILD_PREFIX)) {
      const child = this.children.get(id);
      if (child !== undefined) {
        const working = child.record.status === 'working';
        child.adoptRecord(value);
        // Abort callbacks can re-enter the host. Mirror the full terminal
        // batch first so every affected child already fails its dispatch gate.
        if (working && child.record.status !== 'working') closed.push(child);
      }
      return;
    }
    if (id.startsWith(INBOX_PREFIX)) {
      this.inbox.set(id.slice(INBOX_PREFIX.length), value as InboxRecord);
      return;
    }
    if (id.startsWith('message:')) this.adoptTreeMessage(id, value);
  }

  /** Adopt one child-history message routed by its conversation id scope. */
  private adoptTreeMessage(id: string, value: unknown): void {
    const child = childOfMessage(this, id);
    if (child !== undefined) child.adoptMessage(parseMessage(value));
  }

  /** The entry of the conversation one id addresses, when it exists. */
  find(conversationId: string): ConversationEntry | undefined {
    return entryById(conversations(this), conversationId);
  }

  /** The entry of one caller's own conversation. */
  entryOf(caller: Caller): ConversationEntry {
    const entry = this.find(caller.conversationId);
    if (entry === undefined) throw new ServiceError('corrupt-session', 503);
    return entry;
  }
}

/** Index every conversation of the session tree by its journal record key.

    An interactive session roots the tree at its main conversation; a
    workflow session roots each tree at one investigation, which its
    children address as their parent. */
export function conversations(state: DelegationState): Map<string, ConversationEntry> {
  const index = new Map<string, ConversationEntry>();
  const main = state.port.main;
  if (main !== null) {
    index.set('conversation', {
      key: 'conversation',
      conversationId: 'main',
      generation: 0,
      status: main.status(),
      turnId: main.turnId(),
      requestId: main.requestId(),
      source: main.source(),
      history: () => main.history(),
    });
  }
  for (const entry of state.port.investigations?.() ?? []) index.set(entry.key, entry);
  for (const child of state.children.values()) index.set(child.record.key, child.entry());
  return index;
}

/** The index entry carrying one conversation id. */
export function entryById(index: ReadonlyMap<string, ConversationEntry>, conversationId: string): ConversationEntry | undefined {
  for (const entry of index.values()) {
    if (entry.conversationId === conversationId) return entry;
  }
  return undefined;
}

/** The root conversation key of one entry, following parent links. */
function rootKey(state: DelegationState, entry: ConversationEntry): string {
  let current = entry;
  while (current.child !== undefined) {
    const parentKey = current.child.record.parent.conversationKey;
    const parent = state.children.get(parentKey);
    if (parent === undefined) return parentKey;
    current = parent.entry();
  }
  return current.key;
}

/** Resolve one observable target inside the caller's own conversation tree. */
export function requireSameTree(state: DelegationState, caller: Caller, conversationId: string, allowSelf: boolean): ConversationEntry {
  const index = state.port.historyConversations(conversations(state));
  const callerEntry = entryById(index, caller.conversationId);
  const target = entryById(index, conversationId);
  if (callerEntry === undefined || target === undefined) throw new ServiceError('conversation-forbidden', 403);
  if (target.conversationId === caller.conversationId && !allowSelf) throw new ServiceError('conversation-forbidden', 403);
  if (target.conversationId !== caller.conversationId && rootKey(state, target) !== rootKey(state, callerEntry)) {
    throw new ServiceError('conversation-forbidden', 403);
  }
  return target;
}

/** The child carriers created by one conversation turn. */
export function childrenOf(state: DelegationState, turnId: string): Child[] {
  return [...state.children.values()].filter(child => child.record.parent.turnId === turnId);
}

/** The child carrier whose message namespace one journal id belongs to. */
function childOfMessage(state: DelegationState, id: string): Child | undefined {
  for (const child of state.children.values()) {
    if (id.startsWith(`message:${child.record.conversationId}:`)) return child;
  }
  return undefined;
}

/** The bounded activity snapshot of one conversation; never its history. */
export function summary(entry: ConversationEntry): Record<string, unknown> {
  const messages = entry.history();
  return {
    conversationId: entry.conversationId,
    generation: entry.generation,
    status: entry.status,
    activity: activity(entry.status, messages),
    modelCalls: messages.filter(message => message.role === 'assistant').length,
    toolCalls: messages.filter(message => message.role === 'tool').length,
  };
}

/** What a working conversation is doing right now: tool, model, or terminal. */
function activity(status: ConversationStatus, messages: readonly ConversationMessage[]): string {
  if (status !== 'working') return status;
  const receipts = new Set(messages.filter(message => message.role === 'tool').map(message => message.callRef));
  for (const message of [...messages].reverse()) {
    if (message.role !== 'assistant' || message.toolCalls === undefined) continue;
    const open = message.toolCalls.some(call => !receipts.has(call.callRef));
    return open ? 'tool' : 'model';
  }
  return 'model';
}

/** One committed call record, resolved by its callRef. */
export function callRecord(state: DelegationState, callRef: string): CallRecord | undefined {
  const value = state.port.records.get(`call:${callRef}`);
  return isJsonObject(value) ? (value as CallRecord) : undefined;
}

/** The trailing legacy observe(wait) position that can resume after restart.

    A real admission has a prepared snapshot and crossed its dispatch point.
    Scheduled observes belong to their live scheduler; cold recovery closes
    them using their dispatch and terminal facts. */
export function suspendedCall(state: DelegationState, caller: Caller): CallRecord | undefined {
  for (const message of [...caller.history()].reverse()) {
    if (message.turnId !== undefined && message.turnId !== caller.turnId) continue;
    if (message.role !== 'assistant' || message.toolCalls === undefined) continue;
    for (const call of message.toolCalls) {
      if (call.name !== 'conversation_observe') continue;
      const record = callRecord(state, call.callRef);
      if (record !== undefined && record.schedule === undefined && admittedWait(record)) return record;
    }
    return undefined;
  }
  return undefined;
}

/** A live scheduled observe or the legacy admitted wait used by the wait graph. */
export function activeObserveCall(state: DelegationState, caller: Caller): CallRecord | undefined {
  for (const ref of state.activeScheduledObserves) {
    const record = callRecord(state, ref);
    if (record !== undefined && record.turnId === caller.turnId && admittedWait(record)) return record;
  }
  return suspendedCall(state, caller);
}

/** Whether one running call record is an admitted wait rather than a placeholder.

    A prepared snapshot is necessary but not sufficient: `dispatchStarted: false`
    means the call has not crossed its own linearization point. Admission
    replaces that placeholder and leaves the flag absent. */
function admittedWait(record: CallRecord): boolean {
  return record.status === 'running' && record.prepared !== null && record.prepared !== undefined && record.dispatchStarted !== false;
}
