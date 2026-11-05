/** Cancellation targets: capture once before authorization and compare at commit. */
import type { Channel } from '../definitions/channel.js';
import { ServiceError } from '../errors/serviceError.js';
import { currentBranch } from './branchAdmission.js';

/** Resolve the target without requiring current: closed exact turns may be frozen. */
export function captureControlBranch(
  kind: Channel['kind'],
  records: ReadonlyMap<string, unknown>,
  options: { branchId?: string },
): string | undefined {
  const branchId = options.branchId;
  if (kind === 'generation' || kind === 'loop') {
    if (branchId !== undefined) throw new ServiceError('unsupported-capability');
    return undefined;
  }
  if (branchId !== undefined && (typeof branchId !== 'string' || branchId === '')) {
    throw new ServiceError('invalid-branch-id');
  }
  return branchId ?? currentBranch(records);
}

/** Recheck after host callbacks, immediately before the original stop append. */
export function requireCurrentBranch(records: ReadonlyMap<string, unknown>, branchId: string | undefined): void {
  if (branchId !== undefined && currentBranch(records) !== branchId) {
    throw new ServiceError('stale-branch', 409);
  }
}
