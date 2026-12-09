/** ConversationHandle facade (unified 5 verbs + `terminate` + `postToInbox` + zero-polling `whenIdle`) and peer observe projection (Layer 5). */
import { ServiceError } from '../errors/serviceError.js';
import type { InputContentPart } from '../llm/types.js';
import type { ActivityView } from '../observation/activity.js';
import type { ContextView } from '../observation/context.js';
import type { ToolFactsByRefsOptions, ToolFactsByRefsResult } from '../observation/facts.js';
import { projectTurns, type TurnListEntry } from '../observation/inputs.js';
import type {
  ConversationMessagesPageOptions,
  ConversationMessageSummariesOptions,
  MessagePage,
  MessagesPage,
  MessageSummaryPage,
} from '../observation/views.js';
import type { ConversationWatchOptions, WatchStream } from '../observation/watch.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  loadConversationMessages,
  messageKey,
  parseStoredMessage,
  type CompactionViewRecord,
  type ConversationRecord,
  type ReActPhase,
  type StoredMessage,
} from '../records/conversation.js';
import { loadTaskBoard, type TaskBoardRecord } from '../records/taskBoard.js';
import type { PostToInboxOptions, PostToInboxResult } from '../runtime/collaboration/inbox.js';
import type { ObserveItem } from '../runtime/collaboration/observe.js';
import type { ContextBudgetSnapshot } from '../runtime/context/request.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import type { CompactionOutcome, CompactionRunOptions } from '../runtime/execution/compaction.js';
import type { ConversationTurnDriver } from '../runtime/execution/turnDriver.js';
import type {
  ProbeOptions,
  ProbeResult,
  SidebandOutcome,
  SidebandSpec,
} from '../runtime/sideband.js';
import { canReadConversationTaskBoard } from '../runtime/taskboard.js';
import type { HostSurfaceSnapshot } from '../surface/snapshot.js';
import type { ListToolsFilter, SessionToolView } from '../surface/toolPool.js';
import { clone } from '../util/json.js';
import type {
  ConfigureConversationPatch,
  ConfigureConversationResult,
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
} from './directiveValidation.js';
import type { ConversationRegistry } from './registry.js';

export type ResumeResult =
  | { readonly conversationId: string; readonly turnId: string; readonly status: 'resumed' }
  | { readonly conversationId: string; readonly status: 'draining' };

export type ConversationHandle = {
  readonly id: string;
  record(): ConversationRecord;
  phase(): ReActPhase;
  directive(control: DirectiveControl, behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  submit(content: string | readonly InputContentPart[], options?: DirectiveOptions): Promise<DirectiveResult>;
  steer(messageOrBehaviors: string | readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  interrupt(behaviors?: readonly DirectiveBehavior[], options?: DirectiveOptions): Promise<DirectiveResult>;
  cancel(options?: DirectiveOptions): Promise<DirectiveResult>;
  configure(patch: ConfigureConversationPatch): Promise<ConfigureConversationResult>;
  postToInbox(options: PostToInboxOptions): Promise<PostToInboxResult>;
  sideband<TOutput = string>(spec: SidebandSpec<TOutput>): Promise<SidebandOutcome<TOutput>>;
  probe<TOutput = string>(options: ProbeOptions): Promise<ProbeResult<TOutput>>;
  compact(options?: CompactionRunOptions): Promise<CompactionOutcome>;
  messages(options?: { readonly limit?: number; readonly cursor?: number }): MessagePage;
  messagesPage(options?: ConversationMessagesPageOptions): MessagesPage;
  messageSummaries(options?: ConversationMessageSummariesOptions): MessageSummaryPage;
  toolFactsByRefs(callRefs: readonly string[], options?: ToolFactsByRefsOptions): ToolFactsByRefsResult;
  rawMessages(): StoredMessage[];
  turns(): TurnListEntry[];
  activity(): ActivityView;
  watch(options?: ConversationWatchOptions): WatchStream;
  taskBoard(): TaskBoardRecord | null;
  contextBudget(): ContextBudgetSnapshot;
  context(): ContextView;
  listTools(filter?: ListToolsFilter): SessionToolView[];
  activeCompactionView(): CompactionViewRecord | null;
  whenIdle(): Promise<void>;
  resume(): Promise<ResumeResult>;
  terminate(): Promise<ConversationRecord>;
};

export type ConversationHandleContext = {
  readonly registry: ConversationRegistry;
  requireOpen(): void;
  getBranchRecords(): ReadonlyMap<string, unknown>;
  ensureDriver(conversationId: string): ConversationTurnDriver;
  executeDirective(
    conversationId: string,
    control: DirectiveControl,
    behaviors?: readonly DirectiveBehavior[],
    options?: DirectiveOptions,
  ): Promise<DirectiveResult>;
  configureConversation(
    conversationId: string,
    patch: ConfigureConversationPatch,
  ): Promise<ConfigureConversationResult>;
  executePostToInbox(conversationId: string, options: PostToInboxOptions): Promise<PostToInboxResult>;
  runSidebandOn<TOutput = string>(conversationId: string, spec: SidebandSpec<TOutput>): Promise<SidebandOutcome<TOutput>>;
  runProbeOn<TOutput = string>(conversationId: string, options: ProbeOptions): Promise<ProbeResult<TOutput>>;
  messages(options: { readonly conversationId: string; readonly limit?: number; readonly cursor?: number }): MessagePage;
  messagesPage(conversationId: string, options?: ConversationMessagesPageOptions): MessagesPage;
  messageSummaries(conversationId: string, options?: ConversationMessageSummariesOptions): MessageSummaryPage;
  toolFactsByRefs(
    conversationId: string,
    callRefs: readonly string[],
    options?: ToolFactsByRefsOptions,
  ): ToolFactsByRefsResult;
  turns(conversationId: string): TurnListEntry[];
  activity(conversationId: string): ActivityView;
  watch(conversationId: string, options?: ConversationWatchOptions): WatchStream;
  taskBoard(conversationId: string): TaskBoardRecord | null;
  context(conversationId: string): ContextView;
  listTools(conversationId: string, filter?: ListToolsFilter): SessionToolView[];
  activeCompactionViewOf(conversationId: string): CompactionViewRecord | null;
  waitConversationIdle(conversationId: string): Promise<void>;
  resume(conversationId: string): Promise<ResumeResult>;
  terminateConversation(conversationId: string): Promise<ConversationRecord>;
};

/** Create a thin `ConversationHandle` bound to one conversation id. */
export function createConversationHandle(
  ctx: ConversationHandleContext,
  conversationId: string,
): ConversationHandle {
  const toSteerBehaviors = (input: string | readonly DirectiveBehavior[]): readonly DirectiveBehavior[] =>
    typeof input === 'string' ? [{ type: 'message', content: input }] : input;

  return {
    id: conversationId,
    record: () => {
      ctx.requireOpen();
      const rec = ctx.registry.get(conversationId);
      if (rec === undefined) throw new ServiceError('conversation-not-found', 404, { conversationId });
      return rec;
    },
    phase: () => {
      ctx.requireOpen();
      return ctx.ensureDriver(conversationId).phase;
    },
    directive: (control, behaviors, options) => ctx.executeDirective(conversationId, control, behaviors, options),
    submit: (content, options) => ctx.executeDirective(conversationId, 'followUp', [{ type: 'message', content }], options),
    steer: (input, options) => ctx.executeDirective(conversationId, 'steer', toSteerBehaviors(input), options),
    interrupt: (behaviors, options) => ctx.executeDirective(conversationId, 'interrupt', behaviors ?? [], options),
    cancel: options => ctx.executeDirective(conversationId, 'cancel', [], options),
    configure: patch => ctx.configureConversation(conversationId, patch),
    postToInbox: options => ctx.executePostToInbox(conversationId, options),
    sideband: spec => ctx.runSidebandOn(conversationId, spec),
    probe: options => ctx.runProbeOn(conversationId, options),
    compact: options => ctx.ensureDriver(conversationId).compactNow(options),
    messages: options => ctx.messages({ conversationId, ...options }),
    messagesPage: options => ctx.messagesPage(conversationId, options),
    messageSummaries: options => ctx.messageSummaries(conversationId, options),
    toolFactsByRefs: (callRefs, options) => ctx.toolFactsByRefs(conversationId, callRefs, options),
    rawMessages: () => {
      ctx.requireOpen();
      return clone(loadConversationMessages(ctx.getBranchRecords(), conversationId));
    },
    turns: () => ctx.turns(conversationId),
    activity: () => ctx.activity(conversationId),
    watch: options => ctx.watch(conversationId, options),
    taskBoard: () => ctx.taskBoard(conversationId),
    contextBudget: () => {
      ctx.requireOpen();
      return ctx.ensureDriver(conversationId).currentContextBudget();
    },
    context: () => ctx.context(conversationId),
    listTools: filter => ctx.listTools(conversationId, filter),
    activeCompactionView: () => {
      ctx.requireOpen();
      const view = ctx.activeCompactionViewOf(conversationId);
      return view === null ? null : clone(view);
    },
    whenIdle: () => ctx.waitConversationIdle(conversationId),
    resume: () => ctx.resume(conversationId),
    terminate: () => ctx.terminateConversation(conversationId),
  };
}

/** Build a peer observation snapshot for `conversation_observe`, respecting TaskBoard visibility rules. */
export function buildObserveItem(
  params: {
    readonly registry: ConversationRegistry;
    readonly branchRecords: ReadonlyMap<string, unknown>;
    readonly surface: HostSurfaceSnapshot;
    readonly isClosing?: (cid: string) => boolean;
  },
  callerId: string,
  cid: string,
): ObserveItem | undefined {
  const { registry, branchRecords, surface, isClosing } = params;
  const rec = registry.peek(cid);
  if (rec === undefined) return undefined;
  const convTurns = projectTurns(branchRecords, cid);
  const lastTurn = convTurns.at(-1);
  let lastAssistantContent: string | undefined;
  const metaView = getBranchMetaView(branchRecords);
  if (metaView !== undefined) {
    const slots = metaView.messagesForConversation(cid);
    for (let i = slots.length - 1; i >= 0; i -= 1) {
      const slot = slots[i]!;
      if (slot.meta.role !== 'assistant' || slot.meta.contentBytes === 0) continue;
      const key = messageKey(cid, slot.meta.index);
      const raw = branchRecords.get(key);
      if (raw === undefined) continue;
      const parsed = parseStoredMessage(key, cid, raw);
      if (parsed.content.trim().length > 0) {
        lastAssistantContent = parsed.content;
        break;
      }
    }
  } else {
    const msgs = loadConversationMessages(branchRecords, cid);
    const lastAssistant = [...msgs].reverse().find(m => m.role === 'assistant' && m.content.trim().length > 0);
    lastAssistantContent = lastAssistant?.content;
  }
  const callerConv = registry.peek(callerId);
  const canSeeBoard = canReadConversationTaskBoard({
    callerId,
    targetId: cid,
    callerProfile: callerConv === undefined ? undefined : surface.profiles.get(callerConv.profileKey),
    targetProfile: surface.profiles.get(rec.profileKey),
    isDescendant: (anc, tgt) => registry.isDescendant(anc, tgt),
  });
  const effectiveEffort = resolveEffectiveEffort(rec.activeBinding);
  const board = canSeeBoard ? loadTaskBoard(branchRecords, cid) : null;
  return {
    conversationId: rec.conversationId,
    parentId: rec.parentId,
    profileKey: rec.profileKey,
    model: rec.activeBinding.model,
    ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
    lifecycle: rec.lifecycle,
    acceptsSend: rec.lifecycle !== 'closed' && !(isClosing?.(cid) ?? false),
    ...(rec.closedAt === undefined ? {} : { closedAt: rec.closedAt }),
    ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
    ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
    activeTurnId: rec.activeTurnId,
    ...(lastTurn === undefined ? {} : { lastTurnId: lastTurn.turnId, lastTurnStatus: lastTurn.status }),
    ...(lastTurn !== undefined && lastTurn.status === 'completed' ? { lastTurnOutput: lastTurn.output } : {}),
    ...(lastTurn !== undefined && lastTurn.status === 'failed'
      ? { lastTurnError: { code: lastTurn.code } }
      : {}),
    ...(lastAssistantContent === undefined ? {} : { lastAssistantPreview: lastAssistantContent.slice(0, 200) }),
    ...(board === null
      ? {}
      : {
          activeHeadline: board.activeHeadline,
          taskBoard: clone(board.summary),
        }),
  };
}
