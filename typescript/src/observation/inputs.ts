/** Turn & request status views for a Session or Conversation (zero IAM). */
import { getBranchMetaView } from '../records/branchMetaView.js';
import { parseTurnKey, type TurnRecord } from '../records/conversation.js';
import { isJsonObject } from '../util/json.js';
import { projectTurnView, resolveBranchConversationId, type TurnResultView } from './views.js';

export type TurnsQueryOptions = {
  readonly conversationId?: string;
  readonly branchId?: string;
};

export type TurnListEntry = TurnResultView & {
  readonly conversationId: string;
  readonly requestId: string;
  readonly branchId: string;
  readonly startedAt: string;
  readonly finishedAt?: string;
};

export function projectTurns(
  records: ReadonlyMap<string, unknown>,
  conversationId?: string,
): TurnListEntry[] {
  const cid = resolveBranchConversationId(records, conversationId);
  const metaView = getBranchMetaView(records);
  const rows: Array<{ readonly seq: number; readonly entry: TurnListEntry }> = [];

  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('turn', cid)) {
      const value = records.get(slot.meta.id);
      if (!isJsonObject(value)) continue;
      const turn = value as unknown as TurnRecord;
      const view = projectTurnView(turn);
      rows.push({
        seq: metaView.firstCommitSeq(slot.meta.id) ?? slot.seq,
        entry: {
          ...view,
          conversationId: turn.conversationId,
          requestId: turn.requestId,
          branchId: turn.branchId,
          startedAt: turn.startedAt,
          ...(turn.finishedAt === undefined ? {} : { finishedAt: turn.finishedAt }),
        },
      });
    }
  } else {
    for (const key of records.keys()) {
      const parsed = parseTurnKey(key);
      if (parsed === null || parsed.conversationId !== cid) continue;
      const value = records.get(key);
      if (!isJsonObject(value)) continue;
      const turn = value as unknown as TurnRecord;
      const view = projectTurnView(turn);
      rows.push({
        seq: Number.MAX_SAFE_INTEGER,
        entry: {
          ...view,
          conversationId: turn.conversationId,
          requestId: turn.requestId,
          branchId: turn.branchId,
          startedAt: turn.startedAt,
          ...(turn.finishedAt === undefined ? {} : { finishedAt: turn.finishedAt }),
        },
      });
    }
  }

  rows.sort((a, b) => {
    if (a.seq !== b.seq) return a.seq - b.seq;
    const tsCmp = a.entry.startedAt < b.entry.startedAt ? -1 : a.entry.startedAt > b.entry.startedAt ? 1 : 0;
    if (tsCmp !== 0) return tsCmp;
    return a.entry.turnId < b.entry.turnId ? -1 : a.entry.turnId > b.entry.turnId ? 1 : 0;
  });
  return rows.map(r => r.entry);
}
