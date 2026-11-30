/** Durable per-conversation `TaskBoard` (`conv:<cid>:board`), schema validation, and summary computation. */
import type {
  TaskBoardItem,
  TaskBoardItemInput,
  TaskBoardNoticeProjection,
  TaskBoardRecord,
  TaskBoardStatus,
  TaskBoardSummary,
} from '../definitions/taskBoard.js';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';
import type { Change } from './change.js';
import { CONV_PREFIX } from './conversation.js';

export type {
  TaskBoardItem,
  TaskBoardItemInput,
  TaskBoardNoticeProjection,
  TaskBoardRecord,
  TaskBoardStatus,
  TaskBoardSummary,
};

export const TASK_BOARD_STATUSES: readonly TaskBoardStatus[] = [
  'pending',
  'in_progress',
  'done',
  'blocked',
  'skipped',
];

export const MAX_TASK_ID_CHARS = 64;
export const MAX_TASK_TITLE_CHARS = 240;
export const MAX_TASK_NOTE_CHARS = 1000;
export const MAX_HEADLINE_CHARS = 240;

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function taskBoardKey(cid: string): string {
  return `${CONV_PREFIX}${cid}:board`;
}

export function parseTaskBoardKey(key: string): { conversationId: string } | null {
  if (!key.startsWith(CONV_PREFIX) || !key.endsWith(':board')) return null;
  const cid = key.slice(CONV_PREFIX.length, -':board'.length);
  if (cid === '' || cid.includes(':')) return null;
  return { conversationId: cid };
}

export function taskBoardChange(record: TaskBoardRecord): Change {
  return { id: taskBoardKey(record.conversationId), value: record };
}

export function emptyTaskBoardSummary(rev = 0): TaskBoardSummary {
  return {
    rev,
    total: 0,
    pending: 0,
    inProgress: 0,
    done: 0,
    blocked: 0,
    skipped: 0,
  };
}

export function computeTaskBoardSummary(rev: number, items: readonly TaskBoardItem[]): {
  readonly summary: TaskBoardSummary;
  readonly activeHeadline: string | null;
} {
  let pending = 0;
  let inProgress = 0;
  let done = 0;
  let blocked = 0;
  let skipped = 0;
  const activeTitles: string[] = [];

  for (const item of items) {
    switch (item.status) {
      case 'pending':
        pending += 1;
        break;
      case 'in_progress':
        inProgress += 1;
        activeTitles.push(item.title);
        break;
      case 'done':
        done += 1;
        break;
      case 'blocked':
        blocked += 1;
        break;
      case 'skipped':
        skipped += 1;
        break;
    }
  }

  let activeHeadline: string | null = null;
  if (activeTitles.length > 0) {
    const joined = activeTitles.join(' · ');
    activeHeadline = joined.length <= MAX_HEADLINE_CHARS
      ? joined
      : `${joined.slice(0, MAX_HEADLINE_CHARS - 1)}…`;
  }

  return {
    summary: {
      rev,
      total: items.length,
      pending,
      inProgress,
      done,
      blocked,
      skipped,
    },
    activeHeadline,
  };
}

function validateTaskItemCommon(
  raw: unknown,
  index: number,
  requireExplicitIdAndStatus: boolean,
  errorCode: string,
): { id: string; title: string; status: TaskBoardStatus; note?: string } {
  if (!isJsonObject(raw)) {
    throw new ServiceError(errorCode, 400, { field: `items[${index}]` });
  }
  onlyKeys(raw, ['id', 'title', 'status', 'note'], errorCode);

  let id: string;
  if (raw.id === undefined) {
    if (requireExplicitIdAndStatus) {
      throw new ServiceError(errorCode, 400, { field: `items[${index}].id` });
    }
    id = `t${index + 1}`;
  } else {
    if (typeof raw.id !== 'string' || raw.id.trim().length === 0 || raw.id.trim().length > MAX_TASK_ID_CHARS) {
      throw new ServiceError(errorCode, 400, { field: `items[${index}].id` });
    }
    id = raw.id.trim();
  }

  if (typeof raw.title !== 'string' || raw.title.trim().length === 0 || raw.title.trim().length > MAX_TASK_TITLE_CHARS) {
    throw new ServiceError(errorCode, 400, { field: `items[${index}].title` });
  }
  const title = raw.title.trim();

  let status: TaskBoardStatus;
  if (raw.status === undefined) {
    if (requireExplicitIdAndStatus) {
      throw new ServiceError(errorCode, 400, { field: `items[${index}].status` });
    }
    status = 'pending';
  } else {
    if (typeof raw.status !== 'string' || !(TASK_BOARD_STATUSES as readonly string[]).includes(raw.status)) {
      throw new ServiceError(errorCode, 400, { field: `items[${index}].status` });
    }
    status = raw.status as TaskBoardStatus;
  }

  let note: string | undefined;
  if (raw.note !== undefined) {
    if (typeof raw.note !== 'string' || raw.note.trim().length > MAX_TASK_NOTE_CHARS) {
      throw new ServiceError(errorCode, 400, { field: `items[${index}].note` });
    }
    const trimmed = raw.note.trim();
    if (trimmed.length > 0) note = trimmed;
  }

  return {
    id,
    title,
    status,
    ...(note === undefined ? {} : { note }),
  };
}

/** Validate host-supplied `initialTasks` on session/conversation creation and build `rev = 1` `TaskBoardRecord` (or `null` if empty/omitted). */
export function buildInitialTaskBoard(params: {
  readonly conversationId: string;
  readonly initialTasks: readonly TaskBoardItemInput[] | undefined;
  readonly maxItems: number;
  readonly commitSeq: number;
  readonly createdAt: string;
}): TaskBoardRecord | null {
  const { conversationId, initialTasks, maxItems, commitSeq, createdAt } = params;
  if (initialTasks === undefined) return null;
  if (!Array.isArray(initialTasks)) {
    throw new ServiceError('invalid-input', 400, { field: 'initialTasks' });
  }
  if (initialTasks.length === 0) return null;
  if (initialTasks.length > maxItems) {
    throw new ServiceError('invalid-input', 400, { field: 'initialTasks', maxItems });
  }
  const seenIds = new Set<string>();
  const items: TaskBoardItem[] = [];
  for (let i = 0; i < initialTasks.length; i += 1) {
    const clean = validateTaskItemCommon(initialTasks[i], i, false, 'invalid-input');
    if (seenIds.has(clean.id)) {
      throw new ServiceError('invalid-input', 400, { field: `initialTasks[${i}].id`, duplicateId: clean.id });
    }
    seenIds.add(clean.id);
    items.push({
      id: clean.id,
      title: clean.title,
      status: clean.status,
      ...(clean.note === undefined ? {} : { note: clean.note }),
      updatedAt: createdAt,
    });
  }
  const { summary, activeHeadline } = computeTaskBoardSummary(1, items);
  return {
    conversationId,
    rev: 1,
    updatedAt: createdAt,
    lastUpdatedStep: 0,
    lastUpdatedCommitSeq: commitSeq,
    lastUpdatedMsgIndex: -1,
    activeHeadline,
    summary,
    items,
  };
}

/** Validate model-supplied `task_board({ action: 'update', items })` and produce next `TaskBoardRecord`. */
export function applyTaskBoardUpdate(params: {
  readonly conversationId: string;
  readonly existing: TaskBoardRecord | null;
  readonly rawItems: unknown;
  readonly maxItems: number;
  readonly step: number;
  readonly commitSeq: number;
  readonly msgIndex: number;
  readonly updatedAt: string;
}): TaskBoardRecord {
  const { conversationId, existing, rawItems, maxItems, step, commitSeq, msgIndex, updatedAt } = params;
  if (!Array.isArray(rawItems) || rawItems.length > maxItems) {
    throw new ServiceError('invalid-arguments', 400, { field: 'items', maxItems });
  }
  const prevById = new Map<string, TaskBoardItem>();
  for (const prev of existing?.items ?? []) {
    prevById.set(prev.id, prev);
  }
  const seenIds = new Set<string>();
  const items: TaskBoardItem[] = [];
  for (let i = 0; i < rawItems.length; i += 1) {
    const clean = validateTaskItemCommon(rawItems[i], i, true, 'invalid-arguments');
    if (seenIds.has(clean.id)) {
      throw new ServiceError('invalid-arguments', 400, { field: `items[${i}].id`, duplicateId: clean.id });
    }
    seenIds.add(clean.id);
    const prev = prevById.get(clean.id);
    const unchanged = prev !== undefined
      && prev.title === clean.title
      && prev.status === clean.status
      && prev.note === clean.note;
    items.push({
      id: clean.id,
      title: clean.title,
      status: clean.status,
      ...(clean.note === undefined ? {} : { note: clean.note }),
      updatedAt: unchanged ? prev.updatedAt : updatedAt,
    });
  }

  const nextRev = (existing?.rev ?? 0) + 1;
  const { summary, activeHeadline } = computeTaskBoardSummary(nextRev, items);
  return {
    conversationId,
    rev: nextRev,
    updatedAt,
    lastUpdatedStep: step,
    lastUpdatedCommitSeq: commitSeq,
    lastUpdatedMsgIndex: msgIndex,
    activeHeadline,
    summary,
    items,
  };
}

export function parseTaskBoardRecord(cid: string, value: unknown): TaskBoardRecord {
  if (!isJsonObject(value) || value.conversationId !== cid) throw corrupt();
  if (typeof value.rev !== 'number' || !Number.isSafeInteger(value.rev) || value.rev < 1) throw corrupt();
  if (typeof value.updatedAt !== 'string' || value.updatedAt === '') throw corrupt();
  if (typeof value.lastUpdatedStep !== 'number' || !Number.isSafeInteger(value.lastUpdatedStep) || value.lastUpdatedStep < 0) {
    throw corrupt();
  }
  if (typeof value.lastUpdatedCommitSeq !== 'number' || !Number.isSafeInteger(value.lastUpdatedCommitSeq) || value.lastUpdatedCommitSeq < 1) {
    throw corrupt();
  }
  if (typeof value.lastUpdatedMsgIndex !== 'number' || !Number.isSafeInteger(value.lastUpdatedMsgIndex) || value.lastUpdatedMsgIndex < -1) {
    throw corrupt();
  }
  if (value.activeHeadline !== null && typeof value.activeHeadline !== 'string') throw corrupt();
  if (!isJsonObject(value.summary) || !Array.isArray(value.items)) throw corrupt();
  for (const item of value.items) {
    if (!isJsonObject(item)
      || typeof item.id !== 'string'
      || typeof item.title !== 'string'
      || typeof item.status !== 'string'
      || !(TASK_BOARD_STATUSES as readonly string[]).includes(item.status)
      || typeof item.updatedAt !== 'string') {
      throw corrupt();
    }
    if (item.note !== undefined && typeof item.note !== 'string') throw corrupt();
  }
  return clone(value) as unknown as TaskBoardRecord;
}

export function loadTaskBoard(records: ReadonlyMap<string, unknown>, cid: string): TaskBoardRecord | null {
  const raw = records.get(taskBoardKey(cid));
  if (raw === undefined) return null;
  return parseTaskBoardRecord(cid, raw);
}
