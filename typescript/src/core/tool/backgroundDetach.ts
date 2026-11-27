/** `background_task(detach)`: the detach-specific judgement and its receipt plan.

    The upper layers have already admitted the call itself: the system action
    passed the current-operation gate and the task's identity and visibility
    were resolved for this caller. What remains here is what only detach
    must answer — the caller must be the task's original owner, the task and
    the channel must both still admit the transfer, and the task must still
    be running. The returned value is the receipt the batch commits; only
    `commit`, invoked at the same serial boundary once that receipt is
    durable, performs the ownership mutation. The manager's `detach` is
    idempotent, so a repeated successful detach plans the same receipt and
    changes nothing. A refusal throws a typed code and carries nothing else. */
import { ServiceError } from '../../errors/serviceError.js';
import type { BackgroundTasks, BackgroundTaskView } from './background.js';

/** Everything one detach judgement reads: the manager the commit mutates,
    the resolved task view, and the caller's current branch, conversation,
    original turn and channel grant. */
export type BackgroundDetachContext = {
  readonly tasks: BackgroundTasks;
  readonly view: BackgroundTaskView;
  readonly branchId: string;
  readonly conversationKey: string;
  readonly turnId: string;
  readonly allowDetach: boolean;
};

/** The receipt of one accepted detach and its post-commit effect. */
export type BackgroundDetachPlan = {
  readonly value: {
    readonly taskId: string;
    readonly status: 'running';
    readonly retention: 'session';
    /** The task's existing lifetime, kept unchanged by the transfer. */
    readonly expiresAt: string;
  };
  /** Runs synchronously once the receipt is committed; a failed receipt never runs it. */
  readonly commit: () => void;
};

/** Judge one detach and plan its receipt without touching the manager.

    The owner is judged first: only the task's own branch, creating
    conversation and original turn qualify, so a later turn keeps no
    escalation path. The policy follows: the task's own declaration and the
    channel's current grant must both admit the transfer. Only then may the
    status be `running` — a `stopping` or terminal task is refused. The plan
    itself is pure: the old retention and `expiresAt` stay until the batch
    invokes `commit`. */
export function planBackgroundDetach(taskId: string, context: BackgroundDetachContext): BackgroundDetachPlan {
  const origin = context.view.origin;
  if (origin.branchId !== context.branchId || origin.conversationKey !== context.conversationKey
    || origin.turnId !== context.turnId) {
    throw new ServiceError('background-detach-not-allowed');
  }
  if (origin.allowDetach !== true || context.allowDetach !== true) {
    throw new ServiceError('background-detach-not-allowed');
  }
  if (context.view.status !== 'running') throw new ServiceError('background-task-not-running');
  return {
    value: { taskId, status: 'running', retention: 'session', expiresAt: context.view.expiresAt },
    commit: () => { context.tasks.detach(taskId); },
  };
}
