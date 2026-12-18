/** Context projection combining budget snapshot, active CompactionView, and derived closed units. */
import type { CompactionViewRecord, StoredMessage } from '../records/conversation.js';
import { deriveContextUnits, type ContextUnit } from '../runtime/context/units.js';
import type { ContextBudgetSnapshot } from '../runtime/context/request.js';
import { clone } from '../util/json.js';

export type ContextView = {
  readonly conversationId: string;
  readonly commitSeq: number;
  readonly budget: ContextBudgetSnapshot;
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly closedUnits: readonly ContextUnit[];
};

export function projectContextView(params: {
  readonly conversationId: string;
  readonly commitSeq: number;
  readonly budget: ContextBudgetSnapshot;
  readonly rawMessages: readonly StoredMessage[];
  readonly activeCompactionView: CompactionViewRecord | null;
  readonly spineMaxBytes?: number;
}): ContextView {
  const snapshot = deriveContextUnits(
    params.rawMessages,
    params.activeCompactionView,
    undefined,
    params.spineMaxBytes === undefined ? undefined : { spineMaxBytes: params.spineMaxBytes },
  );
  return {
    conversationId: params.conversationId,
    commitSeq: params.commitSeq,
    budget: params.budget,
    activeCompactionView: params.activeCompactionView === null ? null : clone(params.activeCompactionView),
    closedUnits: clone(snapshot.units),
  };
}
