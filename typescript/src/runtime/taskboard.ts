/** Conversation TaskBoard runtime: Lane 1 `task_board` tool, visibility guard, Layer 7 notice projection, and settle guard. */
import type { ProfileDefinition, TaskBoardVisibility } from '../definitions/profile.js';
import type { ToolDefinition } from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import type { CompactionViewRecord, StoredMessage } from '../records/conversation.js';
import {
  loadTaskBoard,
  TASK_BOARD_STATUSES,
  type TaskBoardNoticeProjection,
  type TaskBoardRecord,
} from '../records/taskBoard.js';
import { isJsonObject, onlyKeys } from '../util/json.js';

export const TASK_BOARD_TOOL_NAME = 'task_board';

export const TASK_BOARD_TOOL: ToolDefinition = {
  name: TASK_BOARD_TOOL_NAME,
  description:
    'Update this conversation\'s structured task board (`action: "update"`, supplying the full `items` list) '
    + 'or read your own / another authorized conversation\'s task board (`action: "read"`, optional `conversationId`). '
    + 'Runs in the zero-slot ImmediateControl lane and can be called in the same batch as domain tools.',
  parameters: {
    type: 'object',
    properties: {
      action: { type: 'string', enum: ['update', 'read'] },
      items: {
        type: 'array',
        items: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            status: { type: 'string', enum: [...TASK_BOARD_STATUSES] },
            note: { type: 'string' },
          },
          required: ['id', 'title', 'status'],
          additionalProperties: false,
        },
      },
      conversationId: { type: 'string' },
    },
    required: ['action'],
    additionalProperties: false,
  },
  system: 'task-board',
  execute: () => {
    throw new ServiceError('internal-error', 500);
  },
  replay: 'unsafe',
  idempotent: false,
};

export type TaskBoardToolArgs =
  | {
      readonly action: 'update';
      readonly items: readonly unknown[];
      readonly conversationId?: string;
    }
  | {
      readonly action: 'read';
      readonly conversationId?: string;
    };

export function parseTaskBoardArguments(raw: unknown): TaskBoardToolArgs {
  if (!isJsonObject(raw)) throw new ServiceError('invalid-arguments');
  onlyKeys(raw, ['action', 'items', 'conversationId'], 'invalid-arguments');
  if (raw.action === 'update') {
    if (!Array.isArray(raw.items)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'items' });
    }
    if (raw.conversationId !== undefined && (typeof raw.conversationId !== 'string' || raw.conversationId.trim().length === 0)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'conversationId' });
    }
    return {
      action: 'update',
      items: raw.items,
      ...(raw.conversationId === undefined ? {} : { conversationId: raw.conversationId.trim() }),
    };
  }
  if (raw.action === 'read') {
    if (raw.items !== undefined) {
      throw new ServiceError('invalid-arguments', 400, { reason: 'items-not-allowed-on-read' });
    }
    if (raw.conversationId !== undefined && (typeof raw.conversationId !== 'string' || raw.conversationId.trim().length === 0)) {
      throw new ServiceError('invalid-arguments', 400, { field: 'conversationId' });
    }
    return {
      action: 'read',
      ...(raw.conversationId === undefined ? {} : { conversationId: raw.conversationId.trim() }),
    };
  }
  throw new ServiceError('invalid-arguments', 400, { field: 'action' });
}

/** Pure topological cross-conversation read authorization for `TaskBoard`. */
export function canReadConversationTaskBoard(params: {
  readonly callerId: string;
  readonly targetId: string;
  readonly callerProfile?: ProfileDefinition;
  readonly targetProfile?: ProfileDefinition;
  readonly isDescendant: (ancestorId: string, targetId: string) => boolean;
}): boolean {
  const { callerId, targetId, callerProfile, targetProfile, isDescendant } = params;
  if (callerId === targetId) return true;
  const visibility: TaskBoardVisibility = targetProfile?.taskBoard?.visibility ?? 'tree';
  if (visibility === 'self') return false;
  if (visibility === 'ancestors') {
    return isDescendant(callerId, targetId);
  }
  if (callerProfile?.delegation?.allowCommunication === false && !isDescendant(callerId, targetId)) {
    return false;
  }
  return true;
}

const XML_ENTITIES: Readonly<Record<string, string>> = {
  '&': '&amp;',
  '<': '&lt;',
  '>': '&gt;',
  '"': '&quot;',
  "'": '&apos;',
};

function escapeXml(text: string): string {
  return text.replace(/[&<>"']/g, ch => XML_ENTITIES[ch] ?? ch);
}

export function formatTaskBoardXml(board: TaskBoardRecord): string {
  const activeAttr = board.activeHeadline === null ? '' : ` active="${escapeXml(board.activeHeadline)}"`;
  if (board.items.length === 0) {
    return `<task_board rev="${board.rev}"/>`;
  }
  const rows = board.items.map(item => {
    const noteAttr = item.note === undefined ? '' : ` note="${escapeXml(item.note)}"`;
    return `  <item id="${escapeXml(item.id)}" status="${item.status}"${noteAttr}>${escapeXml(item.title)}</item>`;
  });
  return `<task_board rev="${board.rev}"${activeAttr}>\n${rows.join('\n')}\n</task_board>`;
}

export function formatTaskBoardStaleNoticeXml(board: TaskBoardRecord, stepsSinceUpdate: number): string {
  const activeAttr = board.activeHeadline === null ? '' : ` active="${escapeXml(board.activeHeadline)}"`;
  return `<task_board_notice reason="stale" rev="${board.rev}" steps="${stepsSinceUpdate}"${activeAttr}>Update task_board when task status changes or before finishing in-progress work.</task_board_notice>`;
}

/** Minimal message header needed by `computeTaskBoardNotice` (satisfied by both `StoredMessage` and `MessageMeta`). */
export type TaskBoardMessageSummary = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly name?: string;
  readonly synthetic?: boolean;
  readonly toolCalls?: readonly unknown[];
  readonly hasToolCalls?: boolean;
};

/** Pure deterministic Layer 7 notice evaluation (100% Prefix KV Cache safe). */
export function computeTaskBoardNotice(params: {
  readonly board: TaskBoardRecord | null;
  readonly rawMessages: readonly TaskBoardMessageSummary[];
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly staleStepsReminder: number;
}): TaskBoardNoticeProjection | undefined {
  const { board, rawMessages, activeCompactionView, staleStepsReminder } = params;
  if (board === null || board.items.length === 0) return undefined;

  let staleNotice: string | undefined;
  let stepsSinceUpdate = 0;
  if (staleStepsReminder > 0 && board.summary.inProgress > 0) {
    const tailRaw = rawMessages.at(-1);
    const justReminded = tailRaw?.role === 'tool' && tailRaw.name === 'completion_gate_reminder';
    if (!justReminded) {
      for (const msg of rawMessages) {
        if (msg.index <= board.lastUpdatedMsgIndex) continue;
        const hasTools = msg.hasToolCalls ?? ((msg.toolCalls?.length ?? 0) > 0);
        if (msg.role === 'assistant' && msg.synthetic !== true && hasTools) {
          stepsSinceUpdate += 1;
        }
      }
      if (stepsSinceUpdate >= staleStepsReminder) {
        staleNotice = formatTaskBoardStaleNoticeXml(board, stepsSinceUpdate);
      }
    }
  }

  if (board.lastUpdatedMsgIndex < 0) {
    const base = formatTaskBoardXml(board);
    return {
      callId: staleNotice === undefined
        ? `syn_board_init_r${board.rev}`
        : `syn_board_init_r${board.rev}_s${stepsSinceUpdate}`,
      reason: 'initial',
      rev: board.rev,
      content: staleNotice === undefined ? base : `${base}\n${staleNotice}`,
    };
  }

  if (
    activeCompactionView !== null
    && (
      activeCompactionView.coveredThroughMsgIndex >= board.lastUpdatedMsgIndex
      || activeCompactionView.coveredThroughSeq >= board.lastUpdatedCommitSeq
    )
  ) {
    const base = formatTaskBoardXml(board);
    return {
      callId: staleNotice === undefined
        ? `syn_board_cmp_r${board.rev}_${activeCompactionView.viewId.slice(0, 8)}`
        : `syn_board_cmp_r${board.rev}_${activeCompactionView.viewId.slice(0, 8)}_s${stepsSinceUpdate}`,
      reason: 'compacted',
      rev: board.rev,
      content: staleNotice === undefined ? base : `${base}\n${staleNotice}`,
    };
  }

  if (staleNotice !== undefined) {
    return {
      callId: `syn_board_stale_r${board.rev}_s${stepsSinceUpdate}`,
      reason: 'stale',
      rev: board.rev,
      content: staleNotice,
    };
  }

  return undefined;
}

/** Evaluate whether `requireCleanOnSettle` needs to bounce the turn once for the current board revision. */
export function checkTaskBoardCleanOnSettle(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  lastRemindedRev: number | null,
): { readonly rev: number; readonly inProgressIds: readonly string[]; readonly message: string } | null {
  const board = loadTaskBoard(records, conversationId);
  if (board === null || lastRemindedRev === board.rev) return null;
  const inProgressIds = board.items.filter(item => item.status === 'in_progress').map(item => item.id);
  if (inProgressIds.length === 0) return null;
  return {
    rev: board.rev,
    inProgressIds,
    message:
      `Task board still has in_progress item(s) (${inProgressIds.join(', ')}). `
      + 'Update task_board to mark completed/blocked/skipped items before finishing this turn, or finish the remaining work.',
  };
}
