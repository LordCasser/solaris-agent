/** Resolve one `taskId` for the background system tools against the caller's fixed facts.

    The batch asks this for every `taskId` of a control call before it asks
    the host anything about the task; the caller then authorizes the
    `background_task` operation and re-decides the original producer's read
    over `origin`'s prepared snapshot and `sources`. Nothing here asks the
    host. A `taskId` is the callRef of a paired `backgrounded` handoff, and
    it resolves only when this conversation committed that handoff on this
    branch's path: the creating turn reads its own task directly, any later
    turn needs the main conversation's committed `detach` from that same
    creating turn. Every other id — unknown, never handed off, another
    conversation's, another branch's, never detached — is the same
    `background-task-not-found`, so the answer never reveals which of those
    it was. Inconsistency inside the committed facts stays `corrupt-session`.
    A task whose handoff is proven but whose live task is gone (cold open,
    expiry, reclaim) resolves with no view; the caller alone decides that
    this is `result-unknown`. */
import { ServiceError } from '../../errors/serviceError.js';
import { isJsonObject } from '../../util/json.js';
import { CONVERSATION_KEY, type ConversationMessage } from '../conversation/conversation.js';
import type { BackgroundTasks, BackgroundTaskView } from './background.js';
import { backgroundOrigin, backgroundOrigins, backgroundOriginSources } from './backgroundMaterial.js';
import { BACKGROUND_TASK_TOOL } from './backgroundSpec.js';
import { parseCall, type CallRecord } from './records.js';

/** What the batch fixes for one control call: the Session's task owner, the records it runs on, and this conversation's committed path. */
export type BackgroundTargetPort = {
  /** The Session task owner: one published task by id, or undefined once it is gone. */
  readonly tasks: Pick<BackgroundTasks, 'get'>;
  /** The record set the batch runs on. It may be journal-wide, so it can hold
      facts of other branches; `messages` alone says what this path committed. */
  readonly records: ReadonlyMap<string, unknown>;
  /** This conversation's complete committed history on the selected branch's path. */
  readonly messages: readonly ConversationMessage[];
  /** The branch the caller's input was admitted on. */
  readonly branchId: string;
  /** `conversation` for the main conversation; a child's own key otherwise. */
  readonly conversationKey: string;
  readonly turnId: string;
};

/** One task as the caller's facts resolve it: the exact original-tool read material, and the live view when there is one. */
export type BackgroundTargetMaterial = {
  /** The paired `backgrounded` handoff the taskId names, with its dispatch-time `prepared`. */
  readonly origin: CallRecord;
  /** The original call's frozen material sources. */
  readonly sources: readonly string[];
  /** The Session's live task, or undefined after a cold open, expiry or reclaim. */
  readonly view: BackgroundTaskView | undefined;
};

const CONTROL = BACKGROUND_TASK_TOOL.name;

const notFound = (): ServiceError => new ServiceError('background-task-not-found', 404);
const corrupt = (): ServiceError => new ServiceError('corrupt-session', 503);

export function requireBackgroundTarget(port: BackgroundTargetPort, taskId: string): BackgroundTargetMaterial {
  const origin = handoff(port, taskId);
  requireCreatingBranch(port, origin);
  if (origin.turnId !== port.turnId) requireDetach(port, origin);
  return { origin, sources: backgroundOriginSources(origin), view: liveView(port, origin) };
}

/** The paired handoff `taskId` names on this conversation's own committed path.

    A model-supplied id is answered before the strict check: no record, a call
    that never handed off, or a handoff whose receipt this path's history does
    not hold (another conversation's, or another branch's) is simply not this
    caller's task. What is left — a declaration without its receipt, a
    duplicate, a mismatched identity — is damage. */
function handoff(port: BackgroundTargetPort, taskId: string): CallRecord {
  const record = port.records.get(`call:${taskId}`);
  // A record whose status cannot be read is damage, not an absent task.
  if (record === undefined || (isJsonObject(record) && typeof record.status === 'string' && record.status !== 'backgrounded')) throw notFound();
  if (!port.messages.some(message => message.role === 'tool' && message.callRef === taskId)) throw notFound();
  return backgroundOrigin(port.records, port.messages, taskId);
}

/** The resource stays on the branch that admitted the creating input.

    The record at `origin.requestId` is that admitted input itself — for a
    child, the parent input that created it. A forked branch still shows the
    handoff on its ancestor path, but the path lends nothing to the new
    branch: only the input's own branch does. */
function requireCreatingBranch(port: BackgroundTargetPort, origin: CallRecord): void {
  const input = port.records.get(`input:${origin.requestId}`);
  if (!isJsonObject(input) || input.requestId !== origin.requestId || typeof input.branchId !== 'string' || input.branchId === '') throw corrupt();
  if (input.branchId !== port.branchId) throw notFound();
  // The main conversation's turn is driven by one included input; a child's
  // turn belongs to its own record, not to the parent input it names.
  if (port.conversationKey === CONVERSATION_KEY && input.turnId !== origin.turnId) throw corrupt();
}

/** A later turn reads a task only through the main conversation's own committed `detach` from the creating turn.

    Only the main conversation may hand a task to the Session, and only in the
    turn that created it; a child never crosses its turn. The detach must be
    a succeeded control call whose own receipt this conversation's path holds,
    whose frozen target is this handoff, and that `backgroundOrigins` places
    after the handoff it names. */
function requireDetach(port: BackgroundTargetPort, origin: CallRecord): void {
  if (port.conversationKey !== CONVERSATION_KEY) throw notFound();
  for (const [key, value] of port.records) {
    if (!key.startsWith('call:') || !isJsonObject(value) || value.name !== CONTROL || value.status !== 'succeeded') continue;
    const prepared = value.prepared;
    if (!isJsonObject(prepared) || prepared.action !== 'detach' || prepared.taskId !== origin.callRef || Object.keys(prepared).length !== 2) continue;
    const detach = parseCall(key.slice('call:'.length), value);
    // A detach another turn made, one that froze no target, or one whose
    // receipt only another conversation's history holds is not this proof.
    if (detach.turnId !== origin.turnId || detach.backgroundOriginRefs === undefined) continue;
    if (!port.messages.some(message => message.role === 'tool' && message.callRef === detach.callRef)) continue;
    if (backgroundOrigins(port.records, port.messages, detach).some(target => target.callRef === origin.callRef)) return;
  }
  throw notFound();
}

/** The live task, checked against the committed handoff and the caller it claims to belong to. */
function liveView(port: BackgroundTargetPort, origin: CallRecord): BackgroundTaskView | undefined {
  const view = port.tasks.get(origin.callRef);
  if (view === undefined) return undefined;
  const claimed = view.origin;
  if (claimed.taskId !== origin.callRef || claimed.turnId !== origin.turnId || claimed.requestId !== origin.requestId
    || claimed.toolName !== origin.name || claimed.conversationKey !== port.conversationKey || claimed.branchId !== port.branchId) throw corrupt();
  return view;
}
