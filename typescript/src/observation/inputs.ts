/** Turn & request status views for a Session or Conversation (zero IAM). */
import { parseTurnKey, type TurnRecord } from '../records/conversation.js';
import { isJsonObject } from '../util/json.js';
import { projectTurnView, type TurnResultView } from './views.js';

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
  const out: TurnListEntry[] = [];
  for (const key of records.keys()) {
    const parsed = parseTurnKey(key);
    if (parsed === null) continue;
    if (conversationId !== undefined && parsed.conversationId !== conversationId) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    const turn = value as unknown as TurnRecord;
    const view = projectTurnView(turn);
    out.push({
      ...view,
      conversationId: turn.conversationId,
      requestId: turn.requestId,
      branchId: turn.branchId,
      startedAt: turn.startedAt,
      ...(turn.finishedAt === undefined ? {} : { finishedAt: turn.finishedAt }),
    });
  }
  out.sort((a, b) => a.startedAt.localeCompare(b.startedAt));
  return out;
}
