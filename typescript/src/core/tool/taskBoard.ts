/** Built-in Lane 1 (`ImmediateControl`) `task_board` tool (`update | read`) and topology visibility guard. */
import type { ProfileDefinition, TaskBoardVisibility } from '../../definitions/profile.js';
import type { ToolDefinition } from '../../definitions/tool.js';
import { ServiceError } from '../../errors/serviceError.js';
import { TASK_BOARD_STATUSES } from '../../records/taskBoard.js';
import { isJsonObject, onlyKeys } from '../../util/json.js';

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
  // `visibility === 'tree'`: allow any conversation in the same session tree unless the caller explicitly disabled cross-conversation communication for non-descendants.
  if (callerProfile?.delegation?.allowCommunication === false && !isDescendant(callerId, targetId)) {
    return false;
  }
  return true;
}
