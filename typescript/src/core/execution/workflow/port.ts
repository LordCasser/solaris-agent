/** What the workflow strategies need from the session that owns the input.

    core never imports session: the owning session satisfies this structural
    port at the call site. Every write goes through the same commit boundary
    the rest of the SDK uses, so a cold replay rebuilds the same state. */
import type { ToolAccess, ToolDefinition } from '../../../definitions/tool.js';
import type { WorkflowBinding, WorkflowChannel } from '../../../definitions/workflowChannel.js';
import type { LoopChannel } from '../../../definitions/loopChannel.js';
import type { ProviderProtocol } from '../../../llm/types.js';
import type { Provider } from '../../../definitions/provider.js';
import type { DelegationState } from '../../conversation/delegation/state.js';
import type { InvestigationEntry, WorkflowRecord } from '../../../records/checkpoint.js';
import type { Change } from '../../../storage/journal.js';
import type { AttemptRecord } from '../../model/attempt.js';
import type { ObservationPort } from '../../model/observation.js';
import type { SelectionSource } from '../../model/selection.js';
import type { FrozenRequest } from '../../model/request.js';
import type { SkillCatalogView } from '../../model/skillCatalog.js';
import type { CallRecord } from '../../tool/records.js';
import type { RecallExecution, RecallOutcome } from '../../tool/batch.js';
import type { Investigation } from './investigation.js';
import type { ToolCleanup, ToolCleanupOwner } from '../../tool/batch.js';
import type { ContextHistory } from '../compaction.js';

/** A channel whose work runs as workflow rounds: a workflow or one loop round. */
export type RoundChannel = WorkflowChannel | LoopChannel;

export type WorkflowPort = ObservationPort & {
  trackTool(callRef: string): () => void;
  /** The admitted input this phase works for. */
  readonly requestId: string;
  /** That same input's fixed selection, plus the host facts it resolves against. */
  selection(): SelectionSource;
  readonly channel: RoundChannel;
  /** The session's delegation tree when the channel declared one; null otherwise. */
  readonly delegation: DelegationState | null;
  readonly protocol: ProviderProtocol;
  /** The server-level tool registry of the session. */
  readonly tools: ReadonlyMap<string, ToolDefinition>;
  /** The journal path of the session; artifact references resolve under it. */
  readonly journalPath: string;
  /** The committed records of the session, replayed from its journal. */
  readonly records: ReadonlyMap<string, unknown>;
  /** Cooperative cancellation of the admitted input. */
  readonly signal: AbortSignal;
  /** Pure current input/session eligibility, separate from authorization. */
  qualify(): void;
  /** Existing Session stopping bound for the original input. */
  stopWait(): number;
  /** Close only this original batch's admitted positions after revocation. */
  cleanupTool(batch: ToolCleanup, owner: ToolCleanupOwner): void;
  recordCleanupAttempt(requestId: string, ref: string, attempt: AttemptRecord): boolean;
  /** Fixed original history and its adopted model projection, captured once. */
  readContext(conversationKey: string): ContextHistory;
  appendContext(changes: readonly Change[]): boolean;
  recordSummaryAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  /** The latest committed checkpoint; the anchor recovery resumes from. */
  record(): WorkflowRecord;
  /** Append one auxiliary batch and mirror it into the live projections. */
  append(changes: readonly Change[]): void;
  /** Bytes of the journal line `recover()` would append after `pending` commits. Pure. */
  recoveryBytes(pending: readonly Change[]): number;
  /** Qualify at the final append, then derive the save from the latest checkpoint. */
  save(revise: (latest: WorkflowRecord) => WorkflowRecord, qualify: () => void): void;
  /** Resolve one configuration name to its frozen runtime binding. */
  binding(name: unknown): WorkflowBinding;
  /** The live carrier of one still-active investigation, if any. */
  carrier(key: string): Investigation | undefined;
  /** Register one live investigation carrier. */
  registerInvestigation(carrier: Investigation): void;
  /** Drop the live carrier of one investigation that reached its terminal. */
  dropInvestigation(key: string): void;
  /** A fresh turn id for a program-created investigation. */
  newTurnId(): string;
  /** One call owned by this submission's tree or explicitly inherited fixed prefix. */
  call(callRef: unknown): CallRecord | undefined;
  /** Recheck current read authority over a cached candidate's original history closure. */
  readInvestigation(entry: InvestigationEntry): void;
  /** Current read of every source one frozen request is about to send. */
  authorizeSources(request: FrozenRequest): void;
  /** System recall against one frozen answer. The session owns history, synthesis and authorization. */
  recall(execution: RecallExecution): Promise<RecallOutcome>;
  /** Report whether the admitted input already reached a terminal or checkpoint state. */
  settled(): boolean;
  /** The absolute deadline this input persisted at admission, when one was declared. */
  deadline(): string | undefined;
  check(action: 'read' | 'execute', model?: string): void;
  toolDecision(action: 'execute' | 'read', tool: ToolAccess, sources: readonly string[]): boolean | null;
  /** The host's current read decision for one bare material source set. */
  sourceDecision(sources: readonly string[]): boolean | null;
  /** Discoverable catalog frozen with the session. */
  skillCatalog(): SkillCatalogView;
  /** Require an allowing decision for one committed call's fact read. */
  checkTool(action: 'read' | 'execute', tool: ToolAccess, extraSources?: readonly string[]): void;
  secretFor(provider: Provider): string;
  /** Copy one frozen request for the provider, appending snapshot skill text. */
  outbound(request: FrozenRequest): FrozenRequest;
  recordAttempt(requestRef: string, attempt: AttemptRecord): boolean;
  /** Commit a direct request's attempt result and its stable-key cache as one fact. */
  commitSample(requestRef: string, attempt: AttemptRecord, record: WorkflowRecord): void;
  /** Freeze one logical model request under the shared input quota.

      False means the request was not written: the input already settled, or
      the new logical call did not fit and the input failed closed. */
  persistRequest(ref: string, record: FrozenRequest): boolean;
  /** Admit one not-yet-running tool batch against the shared tool quota. */
  admitTools(calls: readonly { readonly callRef: string }[]): 'execute' | 'settled' | 'over';
  /** The shared tool ceiling, or undefined when this input did not fix one. */
  toolCeiling(): number | undefined;
  /** Fail the external input unless a stop reason is already saved. */
  failTree(code: string): void;
  complete(output: unknown, qualify: () => void): void;
  /** Fail the external input, keeping only the diagnostic the gate allows. */
  fail(code: string, details?: unknown): void;
  block(code: string): void;
};