/** Current authorization and receipt planning for the system background_task actions. */
import { ServiceError } from '../../errors/serviceError.js';
import { clone } from '../../util/json.js';
import { expired } from '../../util/time.js';
import type { ConversationMessage } from '../conversation/conversation.js';
import type { BackgroundTasks } from './background.js';
import { runBackgroundWait, type BackgroundControlOutcome, type BackgroundTarget } from './backgroundControl.js';
import { planBackgroundDetach } from './backgroundDetach.js';
import { backgroundOriginPrepared } from './backgroundMaterial.js';
import { BACKGROUND_TASK_TOOL, type BackgroundArguments } from './backgroundSpec.js';
import { requireBackgroundTarget } from './backgroundTarget.js';

type BackgroundAccess = {
  action: 'execute' | 'read';
  tool: { name: string; arguments: unknown };
  sources: readonly string[];
};

export type BackgroundOperationScope = {
  readonly tasks: BackgroundTasks;
  readonly records: ReadonlyMap<string, unknown>;
  readonly messages: () => readonly ConversationMessage[];
  readonly branchId: string;
  readonly conversationKey: string;
  readonly turnId: string;
  readonly allowDetach: boolean;
  readonly artifactsDir: string;
  readonly signal: AbortSignal;
  readonly deadlineAt?: string;
  authorize(input: BackgroundAccess): boolean | null;
  onBoundary?(wake: () => void): () => void;
  hasBoundary?(): boolean;
};

type AuthorizedOperation = {
  readonly targets: readonly { readonly taskId: string; readonly target: BackgroundTarget }[];
  readonly originRefs: readonly string[];
  readonly sources: readonly string[];
};

function requireOpen(scope: BackgroundOperationScope): void {
  if (scope.signal.aborted) throw new ServiceError('cancelled');
  const deadline = expired(scope.deadlineAt);
  // The owner's clock can re-enter and stop the turn while checking its deadline.
  if (scope.signal.aborted) throw new ServiceError('cancelled');
  if (deadline) throw new ServiceError('deadline');
}

function requireAccess(scope: BackgroundOperationScope, access: BackgroundAccess): void {
  requireOpen(scope);
  let decision: boolean | null;
  try {
    decision = scope.authorize({ ...access, sources: [...access.sources] });
  } finally {
    // A host decision can synchronously stop the turn or move its deadline.
    requireOpen(scope);
  }
  if (decision === false) throw new ServiceError('forbidden', 403);
  if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
}

/** Resolve the current targets and recheck both gates before any material can be delivered. */
export function authorizeBackgroundOperation(args: BackgroundArguments, scope: BackgroundOperationScope): AuthorizedOperation {
  requireOpen(scope);
  const targetScope = {
    tasks: scope.tasks, records: scope.records, messages: scope.messages(),
    branchId: scope.branchId, conversationKey: scope.conversationKey, turnId: scope.turnId,
  };
  const taskIds = args.action === 'wait' ? args.taskIds : [args.taskId];
  const resolved = taskIds.map(taskId => ({ taskId, ...requireBackgroundTarget(targetScope, taskId) }));
  const sources = [...new Set(resolved.flatMap(target => target.sources))];
  requireAccess(scope, {
    action: args.action === 'status' || args.action === 'wait' ? 'read' : 'execute',
    tool: { name: BACKGROUND_TASK_TOOL.name, arguments: clone(args) },
    sources,
  });

  for (const target of resolved) {
    requireAccess(scope, {
      action: 'read',
      tool: { name: target.origin.name, arguments: backgroundOriginPrepared(scope.artifactsDir, target.origin) },
      sources: target.sources,
    });
  }

  // Absence from the live table is observable only after both decisions allow it.
  const targets = resolved.map(({ taskId, origin, sources, view }) => {
    if (view === undefined) throw new ServiceError('result-unknown');
    return { taskId, target: { view, sources, originRef: origin.callRef } };
  });
  return { targets, originRefs: targets.map(({ target }) => target.originRef), sources };
}

/** Plan the receipt and a post-commit effect, if any, for an already parsed action. */
export async function runBackgroundOperation(args: BackgroundArguments, scope: BackgroundOperationScope): Promise<BackgroundControlOutcome> {
  if (args.action === 'wait') {
    return runBackgroundWait(args, {
      tasks: scope.tasks,
      signal: scope.signal,
      get deadlineAt() { return scope.deadlineAt; },
      onBoundary: scope.onBoundary?.bind(scope),
      hasBoundary: scope.hasBoundary?.bind(scope),
      resolveTargets: () => authorizeBackgroundOperation(args, scope).targets,
    });
  }

  const { targets, originRefs, sources } = authorizeBackgroundOperation(args, scope);
  const { taskId } = args;
  const { view } = targets[0].target;
  if (args.action === 'detach') {
    return {
      ...planBackgroundDetach(taskId, {
        tasks: scope.tasks, view, branchId: scope.branchId, conversationKey: scope.conversationKey,
        turnId: scope.turnId, allowDetach: scope.allowDetach,
      }),
      originRefs,
      sources,
    };
  }

  const cancel = args.action === 'cancel' && view.status === 'running';
  const terminal = view.status !== 'running' && view.status !== 'stopping';
  const commit = cancel ? () => scope.tasks.cancel(taskId)
    : terminal ? () => scope.tasks.markNotified(taskId)
    : undefined;
  return {
    value: {
      taskId,
      status: cancel ? 'stopping' : view.status,
      ...(view.progress === undefined ? {} : { progress: view.progress }),
      ...(view.stopUnconfirmed === true ? { code: 'stop-unconfirmed' } : {}),
    },
    originRefs,
    sources,
    ...(commit === undefined ? {} : { commit }),
  };
}
