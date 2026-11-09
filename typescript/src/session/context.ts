/** One original request's numeric budget metadata at a fixed physical commit. */
import { contextBudgetView, contextScope } from '../core/surface/context.js';
import type { ContextBudgetView } from '../core/surface/context.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

export function readContextBudget(session: Session, requestRef: string): ContextBudgetView {
  const selected = contextScope(requestRef);
  requireMetadataOpen(session);
  const commitSeq = session.journal.seq;
  const records = session.journal.snapshot({ untilSeq: commitSeq });
  checkMetadataRead(session, records);
  const view = contextBudgetView(records, commitSeq, selected);
  checkMetadataRead(session, records);
  return view;
}
