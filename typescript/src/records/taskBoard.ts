/** Durable per-conversation `TaskBoard` (`conv:<cid>:board`), summary computation, and KV-cache-safe Layer 7 notice builder. */
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject, onlyKeys } from '../util/json.js';
import type { Change } from '../storage/journal.js';
import { CONV_PREFIX, type CompactionViewRecord, type StoredMessage } from './conversation.js';

export type TaskBoardStatus = 'pending' | 'in_progress' | 'done' | 'blocked' | 'skipped';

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

export type TaskBoardItemInput = {
  readonly id?: string;
  readonly title: string;
  readonly status?: TaskBoardStatus;
  readonly note?: string;
};

export type TaskBoardItem = {
  readonly id: string;
  readonly title: string;
  readonly status: TaskBoardStatus;
  readonly note?: string;
  readonly updatedAt: string;
};

export type TaskBoardSummary = {
  readonly rev: number;
  readonly total: number;
  readonly pending: number;
  readonly inProgress: number;
  readonly done: number;
  readonly blocked: number;
  readonly skipped: number;
};

export type TaskBoardRecord = {
  readonly conversationId: string;
  readonly rev: number;
  readonly updatedAt: string;
  readonly lastUpdatedStep: number;
  readonly lastUpdatedCommitSeq: number;
  readonly lastUpdatedMsgIndex: number;
  readonly activeHeadline: string | null;
  readonly summary: TaskBoardSummary;
  readonly items: readonly TaskBoardItem[];
};

export type TaskBoardNoticeProjection = {
  readonly callId: string;
  readonly reason: 'initial' | 'compacted' | 'stale';
  readonly rev: number;
  readonly content: string;
};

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

/** Pure deterministic Layer 7 notice evaluation (100% Prefix KV Cache safe):
 *  - Returns `'initial'` snapshot when `initialTasks` has not yet been updated via a visible `task_board` tool call;
 *  - Returns `'compacted'` snapshot when `activeCompactionView` folded the last `task_board` tool call;
 *  - Returns `'stale'` single-line notice when `in_progress` items exist and `>= staleStepsReminder` tool steps elapsed;
 *  - Returns `undefined` (zero bytes!) when the board is already visible and fresh. */
export function computeTaskBoardNotice(params: {
  readonly board: TaskBoardRecord | null;
  readonly rawMessages: readonly StoredMessage[];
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
        if (msg.role === 'assistant' && msg.synthetic !== true && (msg.toolCalls?.length ?? 0) > 0) {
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
