/** Selected-path activity, copied synchronously before current metadata authorization. */
import { sessionActivity } from '../core/surface/activity.js';
import { attemptsOf } from '../core/surface/activity.js';
import type { ActivityRuntime, ActivityView } from '../core/surface/activity.js';
import type { ContentBlock } from '../llm/types.js';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject } from '../util/json.js';
import { captureHistory } from './history.js';
import { FactRead } from './factRead.js';
import { authorizePreview } from './requestMaterial.js';
import type { Session } from './session.js';
import { checkMetadataRead, metadataOwnerOf, requireMetadataOpen } from './usage.js';

export type ActivityQuery = { conversationId?: string; branchId?: string; head?: string };

/** One runtime preview entry; the projection binds it to committed identities. */
export type PreviewDraft = { requestRef: string; attempt: number; blocks: readonly ContentBlock[] };

/** No await or host callback separates the records and local dispatch captures. */
export function readActivity(session: Session, options?: ActivityQuery): ActivityView {
  requireMetadataOpen(session);
  const query = activityQuery(options);
  if ((session.channel.kind === 'generation' || session.channel.kind === 'loop')
    && (query.branchId !== undefined || query.head !== undefined)) throw new ServiceError('unsupported-capability');
  const snapshot = captureHistory(session, query);
  const runtime = captureActivityRuntime(session, snapshot.records);
  checkMetadataRead(session, snapshot.records);
  const view = sessionActivity(snapshot.records, snapshot.untilCommit, runtime, query.conversationId);
  authorizePartials(session, view, snapshot.records);
  checkMetadataRead(session, snapshot.records);
  return view;
}

/** Per-item current authorization of the drafts this read delivers.

    A live draft is process state, so its material closure reads the current
    journal boundary — an explicit old-head activity read must not fail
    because the streaming request committed after that head. */
function authorizePartials(session: Session, view: ActivityView, records: ReadonlyMap<string, unknown>): void {
  const partials = view.partials;
  if (partials === undefined || partials.length === 0) return;
  const commitSeq = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: commitSeq });
  const owner = metadataOwnerOf(records);
  const material = new FactRead(session, physical);
  for (const preview of partials) {
    authorizePreview(session, preview.requestRef, commitSeq, physical, owner, material);
  }
}

/** Copy the exact local drivers that belong to one fixed records boundary.

    No await or host callback may separate this capture from the caller's own
    records capture: the identity it reports is the one that held while those
    records were fixed, and it authorizes nothing by itself. The preview
    entries name only the drafts this process decided to keep; the projection
    binds them to committed identities. */
export function captureActivityRuntime(session: Session, records: ReadonlyMap<string, unknown>): ActivityRuntime {
  return {
    activeRequests: session.activeRequestRefs(records),
    activeToolCalls: [...session.activeToolCalls],
    activeTurns: activeTurns(session, records),
    partials: previewRuntime(session, records),
  };
}

/** The preview drafts this process still holds at this boundary.

    Retention is the holding handle's own qualification: a discarded or empty
    handle shows nothing, and a handle whose attempt is no longer this
    snapshot's latest record is a superseded candidate. A sealed handle that
    kept a conversation answer's draft stays listed until the settle scan
    drops it — the pure projection does not judge dispatch liveness. */
function previewRuntime(session: Session, records: ReadonlyMap<string, unknown>): readonly PreviewDraft[] {
  const observations = session.previewObservations();
  if (observations.length === 0) return [];
  const attempts = attemptsOf(records);
  const partials: PreviewDraft[] = [];
  for (const { requestRef, number, observation } of observations) {
    const preview = observation.preview;
    if (observation.discarded || preview === null || preview.length === 0) continue;
    const last = attempts.get(requestRef)?.at(-1);
    if (last === undefined || last.number !== number) continue;
    partials.push({ requestRef, attempt: number, blocks: clone(preview) });
  }
  return partials;
}

/** Copy own query values before authorization can mutate the caller's object. */
function activityQuery(value: unknown): ActivityQuery {
  if (value === undefined) return {};
  if (!isJsonObject(value)) throw new ServiceError('invalid-activity-scope');
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) throw new ServiceError('invalid-activity-scope');
  const query: ActivityQuery = {};
  for (const key of Reflect.ownKeys(value)) {
    if (key !== 'conversationId' && key !== 'branchId' && key !== 'head') throw new ServiceError('invalid-activity-scope');
    const field = value[key];
    if (field === undefined) continue;
    if (typeof field !== 'string' || field === '') throw new ServiceError(key === 'branchId' ? 'invalid-branch-id' : key === 'head' ? 'invalid-head' : 'invalid-activity-scope');
    query[key] = field;
  }
  return query;
}

/** Match only live carriers to identities committed in the selected snapshot. */
function activeTurns(session: Session, records: ReadonlyMap<string, unknown>): readonly string[] {
  const turns: string[] = [];
  const interactive = session.interactive;
  const main = interactive?.currentTurn();
  if (main !== null && main !== undefined && main.status === 'running'
    && interactive?.active === main.requestId && session.submissions.get(main.requestId)?.settling() === true) {
    const fixed = records.get(`turn:${main.turnId}`);
    const conversation = records.get('conversation');
    const liveConversation = session.journal.records.get('conversation');
    if (isJsonObject(fixed) && fixed.turnId === main.turnId && fixed.requestId === main.requestId && fixed.status === 'running'
      && isJsonObject(conversation) && isJsonObject(liveConversation) && conversation.conversationId === liveConversation.conversationId) turns.push(main.turnId);
  }
  const workflow = session.workflow;
  const checkpoint = records.get('workflow');
  if (workflow !== null && session.submissions.get(workflow.requestId)?.settling() === true
    && isJsonObject(checkpoint) && isJsonObject(checkpoint.investigations)) {
    const input = records.get(`input:${workflow.requestId}`);
    const liveInput = session.journal.records.get(`input:${workflow.requestId}`);
    const liveCheckpoint = session.journal.records.get('workflow');
    if (isJsonObject(input) && input.status === 'accepted' && isJsonObject(liveInput) && liveInput.status === 'accepted'
      && isJsonObject(liveCheckpoint) && isJsonObject(liveCheckpoint.investigations)) {
      for (const [key, entry] of Object.entries(checkpoint.investigations)) {
        const liveEntry = liveCheckpoint.investigations[key];
        if (!isJsonObject(entry) || entry.status !== 'active' || typeof entry.conversationKey !== 'string'
          || !isJsonObject(liveEntry) || liveEntry.status !== 'active' || liveEntry.conversationKey !== entry.conversationKey) continue;
        const carrier = workflow.carrier(key);
        const fixed = records.get(entry.conversationKey);
        const live = session.journal.records.get(entry.conversationKey);
        if (carrier !== undefined && isJsonObject(fixed) && isJsonObject(live)
          && fixed.conversationId === carrier.conversation.conversationId && fixed.turnId === carrier.conversation.turnId
          && live.conversationId === fixed.conversationId && live.turnId === fixed.turnId) turns.push(carrier.conversation.turnId);
      }
    }
  }
  for (const [key, child] of session.delegation?.children ?? []) {
    const fixed = records.get(key);
    if (child.isDriving && child.record.status === 'working' && isJsonObject(fixed) && fixed.status === 'working'
      && fixed.conversationId === child.record.conversationId && fixed.turnId === child.record.turnId
      && fixed.requestId === child.record.requestId) turns.push(child.record.turnId);
  }
  return turns;
}
