/** The host-facing session and submission contracts.

    A host receives these handles from `createAgentServer().createSession()`,
    `openSession()` and their own `submit()` calls. They declare the operations
    a host may call; the internal classes in [session.ts](session.ts) and
    [submission.ts](submission.ts) own the implementation and everything else —
    the journal, the admitted-input and submission registries, and the commit
    paths the execution layers drive. Keeping this file the only place the
    public shape is written means a method added for internal wiring does not
    silently become a host capability. */
import type { ActivityView } from '../core/surface/activity.js';
import type { ContextBudgetView } from '../core/surface/context.js';
import type { InputView } from '../core/surface/inputs.js';
import type { ResponseView } from '../core/surface/response.js';
import type { UsageQuery, UsageView } from '../core/surface/usage.js';
import type { SessionView, SubmissionResult } from '../core/surface/views.js';
import type { ConfigurationView } from '../definitions/configuration.js';
import type { CompactRequest, CompactReceipt } from './summaryResume.js';
import type { ActivityQuery } from './activity.js';
import type { ToolFactPage, ToolFactsQuery } from './facts.js';
import type { MessagePage, MessageQuery } from './history.js';
import type { InputPage, InputQuery } from './inputList.js';
import type { SubmitOptions } from './input.js';
import type { BackgroundTaskListing, CancelOptions, ConfigureOptions, SessionStopReceipt } from './session.js';
import type { RewindReceipt, RewindRequest, SafePointPage, SafePointQuery } from './timeline.js';
import type { ToolValuePage, ToolValueQuery } from './toolValue.js';
import type { WatchActivityQuery, WatchInputStream, WatchInputQuery, WatchStream } from './watch.js';

/** One accepted input, as the caller of `submit` holds it.

    The handle carries the admission identity and the awaitable terminal. Every
    other transition belongs to the session that admitted it: cancellation is
    `SessionHandle.cancel` — a saved stop decision — and a submission's own
    attempt signal is internal, so no second cancellation meaning exists here. */
export interface SubmissionHandle {
  readonly requestId: string;
  /** Wait for the current projection and return it. */
  wait(): Promise<SubmissionResult>;
}

/** One session as its host may use it.

    Reads (`view`, `usage`, `context`, `response`, `findInput`, `listInputs`,
    `toolFacts`, `readToolValue`, `activity`, `watch`, `messages`,
    `safePoints`, `configuration`) project committed facts under the caller's
    current authorization; commands (`submit`, `continueWorkflow`,
    `interruptAndSend`, `cancel`, `recover`, `rewind`, `configure`) commit one
    decision; `close` ends the host's use of the session. */
export interface SessionHandle {
  readonly sessionId: string;
  /** Commit one business input and return its handle. */
  submit(requestId: string, content: string, options?: SubmitOptions): Promise<SubmissionHandle>;
  /** Admit one continuation of an existing workflow on a fork branch. */
  continueWorkflow(requestId: string, options: { branchId: string }): Promise<SubmissionHandle>;
  /** Save the stop decision that interrupts the open work, then cancel it. */
  cancel(turnId?: string, options?: CancelOptions): Promise<SubmissionResult | SessionStopReceipt>;
  /** Admit one input and the stop decision that interrupts the open turn, in one batch. */
  interruptAndSend(requestId: string, content: string, options?: CancelOptions & { turnId?: string }): Promise<SubmissionHandle>;
  /** Return once no committed fact is still open and no driver is still running. */
  whenIdle(): Promise<void>;
  /** List same-branch main-conversation background tasks. The host may call this when no turn is active. */
  listBackgroundTasks(): BackgroundTaskListing[];
  /** Ask one of those tasks to stop. The host may call this when no turn is active. The listing never includes its raw result. */
  cancelBackgroundTask(taskId: string): BackgroundTaskListing;
  /** Settle interrupted work that this process may resume under current authority. */
  recover(): boolean;
  /** End this host's use of the session: cancel in-flight work, then close the journal. */
  close(): Promise<void>;
  /** Project the committed session summary. */
  view(): SessionView;
  /** Read numeric usage from one physical snapshot. */
  usage(options?: UsageQuery): UsageView;
  /** Read the original frozen request budget of one request. */
  context(requestRef: string): ContextBudgetView;
  /** Read one attempt's complete response with current model/material authority. */
  response(requestRef: string): ResponseView;
  /** Read one original input without starting or recovering its execution. */
  findInput(requestId: string): InputView | null;
  /** Read a fixed page in physical input admission order. */
  listInputs(query?: InputQuery): InputPage;
  /** Read one bounded page of this input's committed tool facts. */
  toolFacts(query: ToolFactsQuery): ToolFactPage;
  /** Read a UTF-8 slice of one saved tool value. */
  readToolValue(query: ToolValueQuery): ToolValuePage;
  /** Read activity from one selected path. */
  activity(options?: ActivityQuery): ActivityView;
  /** Observe this session's, or one conversation's, committed activity. */
  watch(options: WatchInputQuery): WatchInputStream;
  watch(options?: WatchActivityQuery): WatchStream;
  /** Return one bounded page of interactive history. */
  messages(options?: MessageQuery): MessagePage;
  /** List persisted fork points from one fixed branch snapshot. */
  safePoints(options?: SafePointQuery): SafePointPage;
  /** Fork a new branch at one safe point and select it, in one commit. */
  rewind(request: RewindRequest): RewindReceipt;
  /** Summarize a closed prefix of the current idle interactive branch. */
  compact(request: CompactRequest): Promise<CompactReceipt>;
  /** Project the saved configuration surface over the current explicit layer. */
  configuration(): ConfigurationView;
  /** Replace the sparse explicit configuration layer. */
  configure(values: unknown, options?: ConfigureOptions): ConfigurationView;
}
