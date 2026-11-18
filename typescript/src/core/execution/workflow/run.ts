/** Driving one admitted workflow input: the advance loop to its terminal.

    Each `advance` invocation reads the latest committed checkpoint and drives
    one phase through a fresh WorkflowInvocation; phases persist through `save`,
    the terminal through `finish`. An advance that persists nothing cannot loop
    forever: the input fails with `workflow-no-progress`. A saved stop decision
    or a hosting close ends the loop without writing anything — the decision
    already won, and a close keeps the checkpoint recoverable. A declared
    deadline (the admitted input's own) bounds the whole input: once it passed,
    no further phase starts and the input closes with `deadline`. */
import { ServiceError } from '../../../errors/serviceError.js';
import { callbackView } from '../../../records/checkpoint.js';
import { expired } from '../../../util/time.js';
import { WorkflowInvocation } from './context.js';
import type { WorkflowPort } from './port.js';

/** Wait for one promise, but end the wait when the input is stopped. */
async function bounded(work: Promise<void>, signal: AbortSignal): Promise<'done' | 'stopped'> {
  if (signal.aborted) return 'stopped';
  const stopped = Promise.withResolvers<'stopped'>();
  const relay = (): void => stopped.resolve('stopped');
  signal.addEventListener('abort', relay, { once: true });
  try {
    return await Promise.race([work.then(() => 'done' as const), stopped.promise]);
  } finally {
    signal.removeEventListener('abort', relay);
  }
}

/** Invoke the host advance once; a rejection and a thrown error are the same failure. */
async function invoke(port: WorkflowPort, context: WorkflowInvocation): Promise<void> {
  if (context.signal.aborted) throw new ServiceError(typeof context.signal.reason === 'string' ? context.signal.reason : 'cancelled');
  // The host gets an independent copy: progress is committed facts, so a host
  // that mutates its argument cannot rewrite the live checkpoint.
  const outcome = port.channel.advance(callbackView(port.record()), context);
  const work = Promise.resolve(outcome);
  // A host callback may park on its own await; the stop bound ends that wait.
  work.catch(() => undefined);
  if ((await bounded(work, context.signal)) === 'stopped') throw new ServiceError(typeof context.signal.reason === 'string' ? context.signal.reason : 'cancelled');
}

/** Close one failed phase; an unknown authorization stays a blocked checkpoint.

    A cause that carried a diagnostic — the workflow context maps a model
    failure onto a service error — keeps it into the input terminal, where the
    same narrow gate the attempt record used decides what may be written. */
function failWith(port: WorkflowPort, error: unknown): void {
  const code = error instanceof ServiceError ? error.code : 'internal-error';
  const details = error instanceof ServiceError ? error.details : undefined;
  if (code === 'authorization-unavailable') port.block(code);
  else port.fail(code, details);
}

/** Report whether the admitted input's own deadline already passed. */
function outOfTime(port: WorkflowPort): boolean {
  return expired(port.deadline());
}

/** Run one advance invocation; true means another phase may start. */
async function phase(port: WorkflowPort): Promise<boolean> {
  if (outOfTime(port)) {
    port.fail('deadline');
    return false;
  }
  const context = new WorkflowInvocation(port);
  try {
    await invoke(port, context);
  } catch (error) {
    context.close();
    await context.drain();
    if (!port.signal.aborted && !port.settled()) failWith(port, error);
    return false;
  }
  const active = context.close();
  await context.drain();
  if (port.settled() || port.signal.aborted) return false;
  if (active.length > 0) {
    port.fail('invalid-workflow-call');
    return false;
  }
  if (!context.changed) {
    port.fail('workflow-no-progress');
    return false;
  }
  return true;
}

/** Drive one accepted workflow input from its checkpoint to a terminal. */
export async function runWorkflow(port: WorkflowPort): Promise<void> {
  while (!port.settled() && !port.signal.aborted) {
    if (!(await phase(port))) return;
  }
}