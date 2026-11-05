/** Ordinary input admission: current-branch binding and the workflow root limit. */
import type { Channel } from '../definitions/channel.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedTimeline } from '../records/timeline.js';
import { isJsonObject } from '../util/json.js';

/** Capture the committed current branch; branching sessions always have one. */
export function currentBranch(records: ReadonlyMap<string, unknown>): string {
  const current = checkedTimeline(records).current;
  if (current === null) throw new ServiceError('corrupt-session', 503);
  return current.branchId;
}

/** Resolve a new submit's options without introducing another admission path. */
export function branchForSubmit(
  kind: Channel['kind'],
  records: ReadonlyMap<string, unknown>,
  options: { branchId?: string },
): string | undefined {
  if (!isJsonObject(options)) throw new ServiceError('invalid-input');
  const branchId = options.branchId;
  if (kind === 'generation' || kind === 'loop') {
    if (branchId !== undefined) throw new ServiceError('unsupported-capability');
    return undefined;
  }
  if (branchId !== undefined && (typeof branchId !== 'string' || branchId === '')) {
    throw new ServiceError('invalid-branch-id');
  }
  const target = branchId ?? currentBranch(records);
  assertAdmissionBranch(kind, records, target);
  return target;
}

/** Recheck the captured branch immediately before the original synchronous commit.

    Workflow initial and timestamp callbacks can reenter the session. They may
    not move an admission to another branch or consume its one root input slot. */
export function assertAdmissionBranch(
  kind: Channel['kind'],
  records: ReadonlyMap<string, unknown>,
  branchId: string | undefined,
): void {
  if (branchId === undefined) return;
  const timeline = checkedTimeline(records);
  const current = timeline.current;
  if (current === null) throw new ServiceError('corrupt-session', 503);
  if (current.branchId !== branchId) throw new ServiceError('stale-branch', 409);
  if (kind !== 'workflow') return;
  const branch = timeline.branches.get(branchId);
  const root = branch === undefined ? undefined : timeline.nodes.get(branch.baseHead);
  if (branch === undefined || root === undefined) throw new ServiceError('corrupt-session', 503);
  if (root.parent !== null || branch.createdSeq !== root.seq) throw new ServiceError('invalid-input');
  for (const key of records.keys()) {
    if (key.startsWith('input:')) throw new ServiceError('input-limit', 409);
  }
}
