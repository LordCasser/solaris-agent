/** Session-side coordination of a workflow input: checkpoint, investigations, port.

    The state owns the latest committed checkpoint and the live carriers of
    still-active investigations, and it *is* the structural port the workflow
    strategies drive: every write goes through the session's commit boundary,
    so a cold replay rebuilds the same state. Recovery closes interrupted
    investigations as `result-unknown` and keeps the checkpoint as its anchor.
    A channel that declared delegation binds this state as the delegation
    tree's commit boundary: investigations create children through it, and
    every input terminal cascades the closure over their subtrees. */
import type { Provider } from '../definitions/provider.js';
import type { WorkflowBinding } from '../definitions/workflowChannel.js';
import type { ToolAccess, ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  INVESTIGATION_PREFIX,
  WORKFLOW_KEY,
  checkedRecord,
  initialRecord,
  withInvestigations,
} from '../records/checkpoint.js';
import type { InvestigationEntry, WorkflowRecord } from '../records/checkpoint.js';
import type { Change } from '../storage/journal.js';
import { attemptKey } from '../records/attempt.js';
import { canPersist, isJsonObject, persistableReplacer } from '../util/json.js';
import { deadlineAfter, now } from '../util/time.js';
import { newRef } from '../util/ids.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import { authorizeRequestRead, skillOutbound } from '../core/model/skillText.js';
import type { RecallExecution, RecallOutcome } from '../core/tool/batch.js';
import { runRecall } from './recall.js';
import type { FrozenRequest } from '../core/model/request.js';
import type { CompactionContinuation } from '../core/execution/compaction.js';
import { WorkflowInvocation } from '../core/execution/workflow/context.js';
import type { CallRecord } from '../core/tool/records.js';
import type { RoundChannel, WorkflowPort } from '../core/execution/workflow/port.js';
import type { Investigation } from '../core/execution/workflow/investigation.js';
import { loadMessages, parseConversation, restoreInvestigation } from '../core/execution/workflow/investigation.js';
import type { ConversationEntry, ConversationSource, ConversationStatus, DelegationState } from '../core/conversation/delegation/state.js';
import { overlayMessages, PREVIEW_STAMP, stageOpenClosures, stageRunningClosures } from '../core/conversation/delegation/receipts.js';
import type { ClosureView } from '../core/conversation/delegation/receipts.js';
import { resumeAfterRestart, stageTurnClosures } from '../core/conversation/delegation/child.js';
import { CHILD_PREFIX } from '../core/conversation/delegation/state.js';
import { captureHistory, readContext, readHistory } from './history.js';
import type { SelectionSource } from '../core/model/selection.js';
import type { TreeAdmission } from '../core/execution/treeQuota.js';
import { requireCurrentBranch } from './branchControl.js';
import type { InputRecord, Session } from './session.js';
import { stopWaitMs } from './session.js';
import type { ToolCleanup, ToolCleanupOwner } from '../core/tool/batch.js';
import { toolReceiptMessage } from '../core/tool/records.js';
import { messageChange } from '../core/conversation/conversation.js';
import type { Submission } from './submission.js';
import { evaluateProgress } from './progress.js';

/** Run the host initial callback; its parsed value becomes the workflow state.

    A loop channel calls this once per round, so a round's state is always a
    fresh parse of the fixed input instead of a saved earlier round's state.
    `canPersist` judges the raw tree before it is spelled. A value that is
    illegal only after `toJSON` is judged by this one stringify. Either
    refusal is `invalid-input` and stages no input or checkpoint. */
export function parseInitial(channel: RoundChannel, content: string): unknown {
  try {
    const value = channel.initial(content);
    if (!canPersist(value)) throw new ServiceError('invalid-input');
    return JSON.parse(JSON.stringify(value, persistableReplacer)) as unknown;
  } catch (error) {
    if (error instanceof ServiceError) throw error;
    throw new ServiceError('invalid-input');
  }
}

/** Stage the workflow admission: the accepted input record and its first checkpoint.

    A loop round does not come through here. Its own `roundInput` already writes
    that round's deadline, so this function must not be given a loop admission
    or the same record would receive two deadlines. A declared `timeoutMs`
    starts this input's deadline at this acceptance. */
export function stageAdmission(channel: RoundChannel, requestId: string, content: string): { changes: Change[]; record: InputRecord } {
  const record: InputRecord = { requestId, content, status: 'accepted', acceptedAt: now() };
  const timeout = channel.limits.timeoutMs;
  if (typeof timeout === 'number') record.deadlineAt = deadlineAfter(timeout);
  const checkpoint = initialRecord(parseInitial(channel, content));
  if (channel.progress !== undefined) checkpoint.progress = evaluateProgress(channel, checkpoint);
  return {
    changes: [{ id: `input:${requestId}`, value: record }, { id: WORKFLOW_KEY, value: checkpoint }],
    record,
  };
}

/** The delegation-tree status of one checkpoint investigation entry.

    A failed entry keeps its cause code, so only a cancelled closure shows
    as `cancelled`; an active entry still describes unfinished work. */
function shownStatus(entry: InvestigationEntry): ConversationStatus {
  if (entry.status === 'active') return 'working';
  if (entry.status === 'failed' && entry.code === 'cancelled') return 'cancelled';
  return entry.status;
}

/** A fact's turn must root in this checkpoint, following only its original input's tree. */
function ownsCall(records: ReadonlyMap<string, unknown>, checkpoint: WorkflowRecord, call: CallRecord, requestId: string): boolean {
  if (call.requestId !== requestId) return false;
  const roots = new Set(Object.values(checkpoint.investigations).map(entry => entry.conversationKey));
  for (const key of roots) {
    const conversation = records.get(key);
    if (isJsonObject(conversation) && conversation.turnId === call.turnId) return true;
  }
  let child: Record<string, unknown> | undefined;
  for (const [key, value] of records) {
    if (key.startsWith(CHILD_PREFIX) && isJsonObject(value) && value.turnId === call.turnId) { child = value; break; }
  }
  const visited = new Set<string>();
  while (child !== undefined) {
    if (child.requestId !== requestId || !isJsonObject(child.parent) || typeof child.parent.conversationKey !== 'string') return false;
    const key = child.parent.conversationKey;
    if (!key.startsWith(CHILD_PREFIX)) return roots.has(key);
    if (visited.has(key)) return false;
    visited.add(key);
    const parent = records.get(key);
    child = isJsonObject(parent) ? parent : undefined;
  }
  return false;
}

/** The workflow state of one session: its checkpoint, carriers and commit port. */
export class WorkflowSession implements WorkflowPort {
  requestId = '';
  private checkpoint: WorkflowRecord | null = null;
  private readonly carriers = new Map<string, Investigation>();
  private submission: Submission | null = null;

  configurations: ReadonlyMap<string, WorkflowBinding>;

  constructor(readonly session: Session, readonly channel: RoundChannel, configurations: ReadonlyMap<string, WorkflowBinding>) {
    this.configurations = configurations;
    // A delegating channel drives its children through this same boundary.
    this.session.delegation?.bindBoundary(changes => this.append(changes));
  }

  /** Replace the configuration table after an MCP refresh.

      Investigations already running keep the binding they captured. The
      next `binding()` lookup reads this map. */
  replaceConfigurations(configurations: ReadonlyMap<string, WorkflowBinding>): void {
    this.configurations = configurations;
  }

  /** The session's delegation tree; null keeps the F6 semantics. */
  get delegation(): DelegationState | null {
    return this.session.delegation;
  }

  get protocol() {
    return this.session.protocol;
  }

  outbound(request: FrozenRequest): FrozenRequest {
    return skillOutbound(this.session, request);
  }

  /** Current read of every source one frozen request is about to send. */
  authorizeSources(request: FrozenRequest): void {
    authorizeRequestRead(this.session, request);
  }

  recall(execution: RecallExecution): Promise<RecallOutcome> {
    return runRecall(this.session, execution);
  }

  get tools(): ReadonlyMap<string, ToolDefinition> {
    return this.session.tools;
  }

  get journalPath(): string {
    return this.session.journal.path;
  }

  get records(): ReadonlyMap<string, unknown> {
    return this.session.journal.records;
  }

  get signal(): AbortSignal {
    return this.submission?.signal ?? new AbortController().signal;
  }

  /** The latest committed checkpoint of the bound input. */
  record(): WorkflowRecord {
    if (this.checkpoint === null) throw new ServiceError('corrupt-session', 503);
    return this.checkpoint;
  }

  /** Bind one admitted input and its just-committed checkpoint to this state. */
  bind(submission: Submission, record: InputRecord, value: unknown): void {
    this.submission = submission;
    this.requestId = record.requestId;
    this.checkpoint = checkedRecord(value);
  }

  /** Rebuild the checkpoint and the carriers of still-active investigations.

      A session created and never admitted keeps no checkpoint; the first
      admission writes revision 0. A present but malformed record stays
      session corruption. */
  restore(value: unknown): void {
    this.checkpoint = value === undefined ? null : checkedRecord(value);
    if (this.checkpoint === null) return;
    for (const [key, entry] of Object.entries(this.checkpoint.investigations)) {
      if (entry.status === 'active') this.carriers.set(key, this.reviveCarrier(key, entry));
    }
  }

  /** Rebuild one still-active investigation carrier from its replayed records. */
  private reviveCarrier(key: string, entry: InvestigationEntry): Investigation {
    const value = this.records.get(entry.conversationKey);
    parseConversation(entry.conversationKey, value);
    const name = (value as { configuration: string }).configuration;
    return restoreInvestigation(this, this.binding(name), key, value);
  }

  /** Adopt one committed batch: the checkpoint, its investigations and the delegation tree. */
  adopt(changes: readonly Change[]): void {
    const tree: Change[] = [];
    for (const change of changes) {
      if (!this.adoptOwned(change.id, change.value)) tree.push(change);
    }
    if (tree.length > 0) this.session.delegation?.adopt(tree);
  }

  /** Adopt one workflow-owned change; false leaves it to the delegation tree. */
  private adoptOwned(id: string, value: unknown): boolean {
    if (id === WORKFLOW_KEY) {
      this.checkpoint = checkedRecord(value);
      return true;
    }
    // A live carrier's conversation record is adopted when the carrier is
    // created or rebuilt; only its history messages follow it here.
    if (id.startsWith(INVESTIGATION_PREFIX)) return true;
    const carrier = this.carrierOf(id);
    if (carrier === undefined) return false;
    carrier.adopt(id, value);
    return true;
  }

  /** The live carrier owning one committed message record id, if any. */
  private carrierOf(id: string): Investigation | undefined {
    for (const carrier of this.carriers.values()) {
      if (id.startsWith(`message:${carrier.conversation.conversationId}:`)) return carrier;
    }
    return undefined;
  }

  /** Stage the closure of every still-active investigation as one checkpoint change.

    The caller merges it into its own batch, so an input terminal and the
    investigations it stops always commit together. A delegating channel
    also pairs each investigation's open calls and cancels the whole child
    subtree of its turn in the same batch. Only the reopened session closes
    the plain investigations' unpaired dispatch markers: a live stop must
    not, the tool batch closes its own dispatched calls after it. */
  closureChanges(code: string, recover = false, preview?: { records: ReadonlyMap<string, unknown>; pending: readonly Change[] }): Change[] {
    const current = this.checkpoint;
    if (current === null) return [];
    const delegation = this.session.delegation;
    const records = preview?.records ?? this.records;
    const changes: Change[] = [];
    const entries: Record<string, InvestigationEntry> = {};
    for (const [key, entry] of Object.entries(current.investigations)) {
      if (entry.status !== 'active') continue;
      const carrier = this.carriers.get(key);
      if (carrier === undefined) throw new ServiceError('corrupt-session', 503);
      const history = preview === undefined
        ? carrier.messages
        : overlayMessages(carrier.messages, carrier.conversation.conversationId, preview.pending);
      const caller = { requestId: this.requestId, turnId: carrier.conversation.turnId, scope: carrier.conversation.conversationId };
      // A preflight stamp is not `now()`: a hooked clock is a host callback,
      // and the measurement must not close the invocation it is sizing.
      const at = preview === undefined ? undefined : PREVIEW_STAMP;
      if (delegation !== null) {
        const view: ClosureView | undefined = preview === undefined ? undefined : {
          records,
          history: scope => {
            if (scope === undefined || scope === carrier.conversation.conversationId) return history;
            const child = [...delegation.children.values()].find(item => item.record.conversationId === scope);
            return child === undefined ? undefined : overlayMessages(child.messages, scope, preview.pending);
          },
        };
        stageOpenClosures(changes, delegation, history, caller, code, {}, view, at);
        stageTurnClosures(delegation, changes, carrier.conversation.turnId, code, view, at);
      } else if (recover) {
        stageRunningClosures(changes, history, records, caller, history.length, code, 'conversation closed', at);
      }
      entries[key] = { ...entry, status: 'failed', code };
    }
    if (Object.keys(entries).length === 0) return [];
    changes.push({ id: WORKFLOW_KEY, value: withInvestigations(current, entries) });
    return changes;
  }

  /** Bytes of the journal line `recover()` would append after `pending` commits. Pure. */
  recoveryBytes(pending: readonly Change[]): number {
    return this.session.previewRecoveryBytes(pending);
  }

  /** Rebase only this staged closure's investigation patches after qualification.
      Receipt facts are already staged; this path invokes no host callback. */
  refreshClosureCheckpoint(changes: readonly Change[], before: WorkflowRecord): Change[] {
    const current = this.record();
    return changes.flatMap(change => {
      if (change.id !== WORKFLOW_KEY) return [change];
      const staged = checkedRecord(change.value);
      const entries: Record<string, InvestigationEntry> = {};
      for (const [key, original] of Object.entries(before.investigations)) {
        const closed = staged.investigations[key];
        const latest = current.investigations[key];
        if (original.status === 'active' && closed?.status === 'failed' && closed.conversationKey === original.conversationKey && latest?.status === 'active' && latest.conversationKey === original.conversationKey) {
          entries[key] = closed;
        }
      }
      return Object.keys(entries).length === 0 ? [] : [{ id: WORKFLOW_KEY, value: withInvestigations(current, entries) }];
    });
  }

  /** Adopt a batch that closed this workflow's investigations; drops their carriers. */
  adoptClosures(changes: readonly Change[]): void {
    if (changes.length === 0) return;
    this.adopt(changes);
    for (const [key, entry] of Object.entries(this.record().investigations)) {
      if (entry.status !== 'active') this.carriers.delete(key);
    }
  }

  /** Continue one investigation from a replacement a compaction adopted before the interruption.

      The position names its own investigation conversation, so that carrier
      drives the replacement on the same conversation and turn and commits its
      end candidate into the same checkpoint entry — the checkpoint is not
      rebuilt and the answer is not sampled again. The caller has already bound
      the awaiting input and passed the `execute` gate; every write of this
      drive still rechecks that grant. */
  async continueInvestigation(position: CompactionContinuation | { readonly conversationKey: string; readonly replacement?: string; readonly replacementRequest?: FrozenRequest }): Promise<void> {
    const carrier = this.investigationByHistory(position.conversationKey);
    if (carrier === undefined) throw new ServiceError('corrupt-session', 503);
    // The investigation's own completion gate joins its children, so the
    // interrupted positions of that turn are rebuilt or closed first: a
    // suspended wait is re-driven, and a working child no driver would wake is
    // closed as `result-unknown` instead of blocking the join forever.
    const delegation = this.session.delegation;
    if (delegation !== null) resumeAfterRestart(delegation, carrier.conversation.turnId);
    const context = new WorkflowInvocation(this);
    try {
      await context.continueInvestigation(
        carrier,
        position.replacement === undefined ? undefined : { requestRef: position.replacement, record: position.replacementRequest! },
      );
    } finally {
      context.close();
      await context.drain();
    }
  }

  /** @internal Commit a recovered recall pairing batch onto an open investigation. */
  commitRecallPairing(changes: readonly Change[]): void {
    if (this.session.closing || this.settled()) throw new ServiceError('cancelled');
    if (this.channel.kind === 'workflow') requireCurrentBranch(this.records, this.session.inputs.get(this.requestId)?.branchId);
    this.append(changes);
  }

  /** Resolve one configuration name to its frozen runtime binding. */
  binding(name: unknown): WorkflowBinding {
    const binding = typeof name === 'string' ? this.configurations.get(name) : undefined;
    if (binding === undefined) throw new ServiceError('invalid-workflow-call');
    return binding;
  }

  /** The investigation conversations of this session, as delegation tree entries.

    An investigation is a generation-0 root of its own tree: the children it
    creates address it as their parent, and a caller inside it resolves
    targets through the same index an interactive main conversation uses. */
  delegationEntries(): ConversationEntry[] {
    if (this.session.delegation === null) return [];
    const entries: ConversationEntry[] = [];
    for (const [key, entry] of Object.entries(this.record().investigations)) {
      const value = this.records.get(entry.conversationKey);
      if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
      const conversation = parseConversation(entry.conversationKey, value);
      const carrier = this.carriers.get(key);
      const history = carrier === undefined ? loadMessages(this.records, conversation) : carrier.messages;
      entries.push({
        key: conversation.key,
        conversationId: conversation.conversationId,
        generation: 0,
        status: shownStatus(entry),
        turnId: conversation.turnId,
        requestId: history.find(message => message.requestId !== undefined)?.requestId ?? this.requestId,
        source: this.sourceOf(conversation.configuration),
        history: () => history,
      });
    }
    return entries;
  }

  /** The model facts of one investigation's locked configuration. */
  private sourceOf(name: string): ConversationSource {
    const binding = this.binding(name);
    return { configuration: binding.configuration, model: binding.model, provider: binding.provider };
  }

  /** A fresh turn id for a program-created investigation. */
  newTurnId(): string {
    return newRef();
  }

  carrier(key: string): Investigation | undefined {
    return this.carriers.get(key);
  }

  /** The live carrier of one investigation, by the History key its requests carry.

      `carrier` is keyed by the checkpoint entry name, while a frozen request
      names the conversation's own History key; recovery resolves that identity
      here instead of re-deriving the checkpoint's scope. */
  investigationByHistory(key: string): Investigation | undefined {
    for (const carrier of this.carriers.values()) {
      if (carrier.conversation.key === key) return carrier;
    }
    return undefined;
  }

  /** Register only after the creation batch committed; adopt its opening history. */
  registerInvestigation(carrier: Investigation): void {
    carrier.messages.push(...loadMessages(this.records, carrier.conversation));
    this.carriers.set(carrier.key, carrier);
  }

  dropInvestigation(key: string): void {
    this.carriers.delete(key);
  }

  /** Locate only this submission's tree or its explicitly inherited fixed prefix. */
  call(callRef: unknown): CallRecord | undefined {
    const call = this.session.callRecord(callRef);
    if (call === undefined) return undefined;
    if (ownsCall(this.records, this.record(), call, this.requestId)) return call;
    const input = this.session.inputs.get(this.requestId);
    if (input?.continuation === undefined || input.branchId === undefined) return undefined;
    const snapshot = captureHistory(this.session, { branchId: input.branchId, head: input.continuation.head });
    const inherited = snapshot.records.get(`call:${call.callRef}`);
    if (!isJsonObject(inherited)) return undefined;
    const original = inherited as CallRecord;
    return ownsCall(snapshot.records, checkedRecord(snapshot.records.get(WORKFLOW_KEY)), original, original.requestId) ? original : undefined;
  }

  /** A cached candidate is a fresh delivery over its original conversation closure. */
  readInvestigation(entry: InvestigationEntry): void {
    const input = this.session.inputs.get(this.requestId);
    if (input?.continuation !== undefined && input.branchId !== undefined) {
      const inherited = captureHistory(this.session, { branchId: input.branchId, head: input.continuation.head });
      if (inherited.records.has(entry.conversationKey)) {
        readHistory(this.session, inherited, entry.conversationKey);
        return;
      }
    }
    readHistory(this.session, captureHistory(this.session), entry.conversationKey);
  }

  /** Authorize and project one captured conversation version for its next round. */
  readContext(conversationKey: string) {
    return readContext(this.session, captureHistory(this.session), conversationKey);
  }

  /** The bound input's fixed selection; a phase never reads the current layer. */
  selection(): SelectionSource {
    return this.session.selectionFor(this.requestId);
  }

  /** Compaction never publishes into a stopped input or a different branch.

      A summary request in the batch spends the shared model quota. The check
      and this append do not wait; an over-quota summary is not frozen. */
  appendContext(changes: readonly Change[]): boolean {
    if (this.session.closing || this.settled() || this.signal.aborted) return false;
    if (this.channel.kind === 'workflow') requireCurrentBranch(this.records, this.session.inputs.get(this.requestId)?.branchId);
    return this.session.commitOwnedModel(this.requestId, changes, batch => this.append(batch));
  }

  /** Close an abandoned summary by its own request/attempt, even after cancellation. */
  recordSummaryAttempt(ref: string, attempt: AttemptRecord): boolean {
    if (this.session.closing) return false;
    if (attempt.status !== 'failed' || attempt.error.code !== 'stop-unknown') return this.recordAttempt(ref, attempt);
    const id = attemptKey(ref, attempt.number);
    const pending = this.records.get(id);
    if (!isJsonObject(pending) || pending.status !== 'pending') return false;
    this.append([{ id, value: attempt }]);
    return true;
  }

  /** Report whether the bound input already reached a terminal or checkpoint state. */
  settled(): boolean {
    return this.session.inputSettled(this.requestId);
  }

  /** Pure final eligibility for an invocation-bound view. */
  qualify(): void {
    const input = this.session.inputs.get(this.requestId);
    if (input === undefined || this.settled() || this.session.closing || this.signal.aborted || this.session.stopAddresses(this.requestId)) throw new ServiceError('invalid-workflow-call');
    if (this.channel.kind === 'workflow') requireCurrentBranch(this.records, input.branchId);
  }

  stopWait(): number { return stopWaitMs(this.deadline()); }

  /** A stopped invocation only closes its original pending attempt identity. */
  recordCleanupAttempt(requestId: string, ref: string, attempt: AttemptRecord): boolean {
    if (this.session.closing || attempt.status !== 'failed') return false;
    const request = this.records.get(`request:${ref}`);
    const pending = this.records.get(attemptKey(ref, attempt.number));
    if (!isJsonObject(request) || !isJsonObject(request.owner) || request.owner.submissionId !== requestId || !isJsonObject(pending) || pending.status !== 'pending') return false;
    this.append([{ id: attemptKey(ref, attempt.number), value: attempt }]);
    return true;
  }

  /** Pair only the admitted original tool batch; no business result survives revoke. */
  cleanupTool(batch: ToolCleanup, carrier: ToolCleanupOwner): void {
    if (this.session.closing) return;
    const declaration = batch.declaration.value;
    if (!isJsonObject(declaration) || declaration.turnId !== carrier.turnId || typeof declaration.requestId !== 'string' || !Array.isArray(declaration.toolCalls)) throw new ServiceError('invalid-workflow-call');
    const requestId = declaration.requestId;
    const changes: Change[] = [];
    const historyLength = carrier.messages.length;
    const recorded = this.records.has(batch.declaration.id);
    let index = carrier.messages.length;
    if (!recorded) {
      // Safe calls may first persist their original declaration with stop pairs.
      if (batch.entered.size === 0) return;
      if (declaration.index !== index) throw new ServiceError('invalid-workflow-call');
      changes.push(batch.declaration);
      index += 1;
    }
    for (const entry of batch.entries) {
      if (!declaration.toolCalls.some(call => isJsonObject(call) && call.callRef === entry.callRef && call.name === entry.name)) throw new ServiceError('invalid-workflow-call');
      const previous = this.records.get(`call:${entry.callRef}`);
      if (isJsonObject(previous) && previous.status !== 'running') continue;
      if (isJsonObject(previous) && (previous.turnId !== carrier.turnId || previous.requestId !== requestId)) throw new ServiceError('invalid-workflow-call');
      if (carrier.messages.some(message => message.role === 'tool' && message.callRef === entry.callRef)) continue;
      const entered = batch.entered.has(entry.callRef);
      const code = entered ? 'result-unknown' : 'cancelled';
      const error = { code, message: entered ? 'stopped before the outcome was confirmed' : 'the batch was stopped before this call ran' };
      // entries are the original referenced declaration; entered snapshots were
      // fixed before execute. Revoked cleanup performs no parameter materialization.
      const record = { callRef: entry.callRef, name: entry.name, rawArguments: isJsonObject(previous) ? previous.rawArguments : entry.arguments, prepared: isJsonObject(previous) ? previous.prepared : batch.entered.get(entry.callRef) ?? null, turnId: carrier.turnId, requestId, status: entered ? 'failed' : 'not-executed', error };
      const receipt = toolReceiptMessage(index++, entry.callRef, entry.name, JSON.stringify({ error }), true, now(), requestId, carrier.turnId);
      changes.push({ id: `call:${entry.callRef}`, value: record }, messageChange(receipt, carrier.conversationId));
    }
    // A receipt timestamp can synchronously stop/close the Session. Preserve
    // any terminal and pairing that callback committed instead of overwriting it.
    if (carrier.messages.length !== historyLength || changes.some(change => change.id.startsWith('call:') && isJsonObject(this.records.get(change.id)) && (this.records.get(change.id) as { status: string }).status !== 'running')) return;
    if (!this.session.closing && changes.length > 0) {
      this.session.appendWorkflow(changes);
      // A parent terminal may have dropped the carrier before local pairing.
      for (const change of changes) {
        if (change.id.startsWith(`message:${carrier.conversationId}:`)) carrier.adopt(change.id, change.value);
      }
      this.session.delegation?.adopt(changes.filter(change => !change.id.startsWith(`message:${carrier.conversationId}:`)));
    }
  }

  /** The absolute deadline the bound input persisted at admission, if any. */
  deadline(): string | undefined {
    return this.session.inputs.get(this.requestId)?.deadlineAt;
  }

  check(action: 'read' | 'execute', model?: string): void {
    this.session.check(action, model);
  }

  toolDecision(action: 'execute' | 'read', tool: ToolAccess, sources: readonly string[]): boolean | null {
    return this.session.toolDecision(action, tool, sources);
  }

  sourceDecision(sources: readonly string[]): boolean | null {
    return this.session.sourceDecision(sources);
  }

  skillCatalog(): { readonly entries: readonly { readonly id: string; readonly description: string; readonly whenToUse: string }[]; readonly catalogBudgetTokens: number } {
    return this.session.skillCatalog;
  }

  checkTool(action: 'read' | 'execute', tool: ToolAccess, extraSources?: readonly string[]): void {
    if (extraSources === undefined || extraSources.length === 0) {
      this.session.checkTool(action, tool);
      return;
    }
    const merged = [...this.session.sourcesOf(tool.name)];
    for (const source of extraSources) {
      if (!merged.includes(source)) merged.push(source);
    }
    this.session.checkTool(action, tool, merged);
  }

  secretFor(provider: Provider): string {
    return this.session.secretFor(provider);
  }

  trackTool(callRef: string): () => void {
    return this.session.trackTool(callRef);
  }

  attemptObservation(ref: string, number: number) {
    return this.session.attemptObservation(ref, number);
  }

  recordAttempt(requestRef: string, attempt: AttemptRecord): boolean {
    return this.session.recordWorkflowAttempt(this.requestId, requestRef, attempt);
  }

  /** Commit a direct request's succeeded attempt and its cache as one fact.

      The stable-key cache and the attempt that produced it are one fact: a
      crash between them would let the next phase re-sample a request the
      journal already shows as answered, so both land in one batch. A settled
      input rejects the write, exactly like the separate attempt registration. */
  commitSample(requestRef: string, attempt: AttemptRecord, record: WorkflowRecord): void {
    if (this.settled()) return;
    this.session.commitAttempt(this.requestId, requestRef, attempt, [{ id: WORKFLOW_KEY, value: record }], changes => this.append(changes));
  }

  persistRequest(ref: string, record: FrozenRequest): boolean {
    return this.session.commitOwnedModel(this.requestId, [{ id: `request:${ref}`, value: record }], changes => {
      this.session.appendWorkflow(changes);
    });
  }

  admitTools(calls: readonly { readonly callRef: string }[]): TreeAdmission {
    return this.session.admitOwnedTools(this.requestId, calls);
  }

  toolCeiling(): number | undefined {
    return this.session.ownedToolCeiling(this.requestId);
  }

  failTree(code: string): void {
    this.session.failOwnedTree(this.requestId, code);
  }

  /** Append one auxiliary batch and adopt it into the live state. */
  append(changes: readonly Change[]): void {
    this.session.appendWorkflow(changes);
    this.adopt(changes);
  }

  /** Commit one explicit phase save and request its qualified checkpoint point. */
  save(revise: (latest: WorkflowRecord) => WorkflowRecord, qualify: () => void): void {
    const requestId = this.requestId;
    const record = this.session.commitWorkflow(revise, () => this.qualifyPhase(requestId, qualify));
    this.adopt([{ id: WORKFLOW_KEY, value: record }]);
  }

  complete(output: unknown, qualify: () => void): void {
    if (this.submission === null) throw new ServiceError('invalid-workflow-call');
    const requestId = this.requestId;
    this.session.completeInput(this.submission, this.boundRecord(), output, () => this.qualifyPhase(requestId, qualify));
  }

  /** Session-owned facts are checked after the invocation's deadline callback. */
  private qualifyPhase(requestId: string, qualify: () => void): void {
    qualify();
    const input = this.session.inputs.get(requestId);
    if (this.requestId !== requestId || input === undefined || this.session.inputSettled(requestId) || this.session.closing || this.signal.aborted || this.session.stopAddresses(requestId)) {
      throw new ServiceError('invalid-workflow-call');
    }
    if (this.channel.kind === 'workflow') requireCurrentBranch(this.records, input.branchId);
  }

  fail(code: string, details?: unknown): void {
    if (this.submission === null) return;
    this.session.failInput(this.submission, this.boundRecord(), code, details);
  }

  block(code: string): void {
    if (this.submission === null) return;
    this.session.blockInput(this.submission, this.boundRecord(), code);
  }

  /** The accepted record of the bound input, as its terminal commits require. */
  private boundRecord(): InputRecord {
    return this.session.inputRecord ?? { requestId: this.requestId, content: '', status: 'accepted', acceptedAt: now() };
  }
}