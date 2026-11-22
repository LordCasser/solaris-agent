/** Idle wait: return once no committed fact is still open.

    The judgement is the one `safePoints` and `rewind` already use — `openWork`
    — read here as its third consumer instead of keeping a second state owner.
    The wait is write-free by construction: it records nothing, dispatches
    nothing, recovers nothing, and keeps no waiter list of its own; it only
    joins the driving work the session already holds.
*/
import { hasOpenWork } from '../records/timeline.js';
import type { Session } from './session.js';
import type { Submission } from './submission.js';
import { openWork } from './timeline.js';

/** The submissions whose driving work is attached and not yet settled.

    A submission without attached work is a replayed delivery, and one whose
    work already finished wrote its terminal: neither is in-flight work, so
    neither is something this entry could wait for. */
function settling(session: Session): Submission[] {
  return [...session.submissions.values()].filter(submission => submission.settling());
}

/** Wait until this session has no open work, then return.

    The counts read committed facts, so every round re-counts after the tasks
    settle instead of trusting the flag that started the wait. `bound` is the
    session's own stop-wait bound for one input, passed in so this module does
    not reach into its owner's private deadline lookup.

    Two shapes end the wait:

    * the counts reach zero: the session is idle and the caller may rewind,
      fold or report;
    * the counts stay non-zero while no attached driving task is still
      running. A `blocked` checkpoint, a started close, and a pending attempt
      whose dispatch already saved its local closure are committed facts with
      no task behind them; waiting for a blocked turn to resume is `recover`'s
      job, not this entry's, and an abandoned late call must not hang the
      caller. Returning there is what keeps the wait from re-counting work that
      nothing is going to settle.

    A driving task that is still running is real in-flight work: its turn or
    input is still open, so the wait takes another round, joining again within
    the bound. A provider that ignores cancellation delays this entry exactly
    the way it delays `cancel`, and the counts only close when it does. */
export async function whenIdle(session: Session, bound: (requestId: string) => number): Promise<void> {
  while (true) {
    if (!hasOpenWork(openWork(session))) return;
    const pending = settling(session);
    const joins = pending.map(submission => submission.join(bound(submission.requestId)));
    if (session.manualDriver?.settling()) joins.push(session.manualDriver.join());
    if (joins.length === 0) return;
    await Promise.all(joins);
  }
}
