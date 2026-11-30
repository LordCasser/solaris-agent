/** Pure TaskBoard DTO types shared between declarative `Profile` callbacks and durable `records/taskBoard` (L1 leaf). */

export type TaskBoardStatus = 'pending' | 'in_progress' | 'done' | 'blocked' | 'skipped';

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
