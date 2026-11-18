/** Explicit workflow continuation: stage a fixed rewind checkpoint, then use session admission. */
import { deliver } from '../core/conversation/inbox.js';
import { ServiceError } from '../errors/serviceError.js';
import { bindInput, checkedRecord, WORKFLOW_KEY } from '../records/checkpoint.js';
import { checkedTimeline } from '../records/timeline.js';
import { newRef } from '../util/ids.js';
import { clone, isJsonObject } from '../util/json.js';
import { deadlineAfter, now } from '../util/time.js';
import { captureHistory, readHistory } from './history.js';
import type { HistorySnapshot } from './history.js';
import { validateInput } from './input.js';
import type { InputRecord, Session } from './session.js';
import type { Submission } from './submission.js';

type Location = { branchId: string; head: string; snapshot: HistorySnapshot; source: InputRecord };

/** Current, untouched rewind branches have exactly one continuation slot. */
function assertTarget(session: Session, branchId: string, head?: string): string {
  const timeline = checkedTimeline(session.journal.records);
  const current = timeline.current;
  if (current === null) throw new ServiceError('corrupt-session', 503);
  if (current.branchId !== branchId) throw new ServiceError('stale-branch', 409);
  const branch = timeline.branches.get(branchId);
  if (branch === undefined) throw new ServiceError('corrupt-session', 503);
  const base = timeline.nodes.get(branch.baseHead);
  if (base === undefined) throw new ServiceError('corrupt-session', 503);
  if (base.parent === null && branch.createdSeq === base.seq) throw new ServiceError('invalid-input');
  for (const [key, value] of session.journal.records) {
    if (key.startsWith('input:') && isJsonObject(value) && value.branchId === branchId) throw new ServiceError('input-limit', 409);
  }
  if (current.head !== branch.baseHead || branch.head !== branch.baseHead || (head !== undefined && head !== branch.baseHead)) {
    throw new ServiceError('stale-branch', 409);
  }
  return branch.baseHead;
}

/** Select the last visible input by physical first insertion, never snapshot-map order. */
function locate(session: Session, branchId: string): Location {
  const head = assertTarget(session, branchId);
  const snapshot = captureHistory(session, { branchId, head });
  let source: InputRecord | undefined;
  for (const key of session.journal.records.keys()) {
    if (!key.startsWith('input:') || !snapshot.records.has(key)) continue;
    source = snapshot.records.get(key) as InputRecord;
  }
  if (source === undefined) throw new ServiceError('invalid-input');
  return { branchId, head, snapshot, source };
}

/** Idempotency and final commit stay owned by the session; delivery only stages. */
export function continueWorkflow(session: Session, requestId: string, options: { branchId: string }): Submission {
  const existing = session.submissions.get(requestId);
  if (existing !== undefined) {
    session.check('read');
    return existing;
  }
  if (!isJsonObject(options)) throw new ServiceError('invalid-input');
  validateInput(requestId, 'continuation');
  // design-f12 D1: the new continuation input is authorized at the shared
  // admission boundary — after the idempotency lookup and format check,
  // before any staging callback — so a refusal costs no admission; the
  // replay above keeps its plain `read`.
  session.check('submit');
  if (session.channel.kind !== 'workflow') throw new ServiceError('unsupported-capability');
  const branchId = options.branchId;
  if (typeof branchId !== 'string' || branchId === '') throw new ServiceError('invalid-branch-id');
  // The staged History reads retain their original authorization; execution
  // remains the workflow driver's decision after persistent admission.
  const staged = deliver('next-turn', () => locate(session, branchId), () => undefined, location => {
    let checkpoint = clone(checkedRecord(location.snapshot.records.get(WORKFLOW_KEY)));
    if (Object.keys(checkpoint.investigations).length === 0) session.check('read');
    for (const entry of Object.values(checkpoint.investigations)) readHistory(session, location.snapshot, entry.conversationKey);
    validateInput(requestId, location.source.content);
    checkpoint = bindInput(checkpoint, requestId, location.source.requestId);
    checkpoint.scope = newRef();
    const record: InputRecord = {
      requestId, content: location.source.content, status: 'accepted', acceptedAt: now(), branchId,
      continuation: { requestId: location.source.requestId, head: location.head },
    };
    // The continuation's own acceptance, not the source input's deadline.
    const timeout = session.channel.limits.timeoutMs;
    if (typeof timeout === 'number') record.deadlineAt = deadlineAfter(timeout);
    return { changes: [{ id: `input:${requestId}`, value: record }, { id: WORKFLOW_KEY, value: checkpoint }], record };
  });
  // Every host callback has returned. Reentrant admission may have claimed this
  // id or branch; none of the staged facts or handles are published yet.
  const accepted = session.submissions.get(requestId);
  if (accepted !== undefined) {
    session.check('read');
    return accepted;
  }
  assertTarget(session, branchId, staged.record.continuation?.head);
  // History reads may have configured; the continuation fixes what it sees now.
  session.stampSelection(staged.record, staged.changes);
  session.admitChanges(staged.changes, staged.record);
  const submission = session.registerSubmission(requestId);
  if (staged.wakeup) session.launchWorkflowRound(submission, staged.record, staged.changes);
  return submission;
}
