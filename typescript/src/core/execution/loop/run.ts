/** Loop execution: one scheduled round driven as an ordinary workflow input. */
import { runWorkflow } from '../workflow/run.js';
import type { WorkflowPort } from '../workflow/port.js';

/**
 * Drive one loop round to its persisted terminal.
 *
 * A round owns its own submission, checkpoint and conversation scope, so it is
 * an ordinary workflow input and is driven unchanged. The schedule moves in the
 * same batch as the round's terminal (see `session/loop.ts`), so nothing here
 * remembers a timer: a settled, failed or blocked round already carries the
 * next point it leaves behind. A failed round is not retried in place — the
 * next round is simply the next fixed point.
 */
export async function runLoop(port: WorkflowPort): Promise<void> {
  await runWorkflow(port);
}