/** Shared synchronous delivery staging; callers retain their commit and lifecycle. */
import type { Change } from '../../storage/journal.js';

/** Next-turn input requests advancement; next-step material waits for a boundary. */
export type TargetKind = 'next-turn' | 'next-step';

/** The original staged facts and accepted record, with a post-commit wakeup decision. */
export type Delivery<R> = { changes: Change[]; record: R; wakeup: boolean };

/** Locate, apply the caller's existing authorization, then stage without committing. */
export function deliver<L, R>(target: TargetKind, locate: () => L, authorize: () => void, stage: (location: L) => { changes: Change[]; record: R }): Delivery<R> {
  const location = locate();
  authorize();
  const { changes, record } = stage(location);
  return { changes, record, wakeup: target === 'next-turn' };
}

/** Combine one definite pending set's revisions and original messages in commit order. */
export function claim(marks: readonly Change[], entries: readonly Change[]): Change[] {
  if (marks.length === 0) return [];
  return [...marks, ...entries];
}
