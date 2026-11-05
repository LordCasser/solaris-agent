import { parseTurn } from '../core/conversation/turn.js';
import type { TurnRecord } from '../core/conversation/turn.js';
import type { Channel } from '../definitions/channel.js';
import { isJsonObject } from '../util/json.js';

export type SessionBranch = { branchId: string; head: string };
export type BranchSessionKind = Extract<Channel['kind'], 'interactive' | 'workflow'>;
export type BranchSessionView = { branch: SessionBranch | null; status: string; active: boolean };

type BranchInput = { requestId: string; status: string; turnId?: string };

/** Derive the summary from one fixed current-branch record snapshot. */
export function branchSessionView(
  records: ReadonlyMap<string, unknown>,
  kind: BranchSessionKind,
  current: SessionBranch | null,
): BranchSessionView {
  if (current === null) return { branch: null, status: 'open', active: false };

  const inputs = new Map<string, BranchInput>();
  for (const [key, value] of records) {
    if (!key.startsWith('input:') || !isJsonObject(value)) continue;
    const requestId = key.slice('input:'.length);
    if (value.requestId !== requestId || value.branchId !== current.branchId || typeof value.status !== 'string') continue;
    if (value.turnId !== undefined && typeof value.turnId !== 'string') continue;
    inputs.set(requestId, {
      requestId,
      status: value.status,
      ...(typeof value.turnId === 'string' ? { turnId: value.turnId } : {}),
    });
  }

  let status = 'open';
  let active = false;
  if (kind === 'interactive') {
    const turns = new Map<string, TurnRecord>();
    for (const [key, value] of records) {
      if (!key.startsWith('turn:') || key.slice('turn:'.length).includes(':')) continue;
      const turn = parseTurn(value);
      if (key !== `turn:${turn.turnId}`) continue;
      const input = inputs.get(turn.requestId);
      if (input?.turnId === turn.turnId) turns.set(turn.turnId, turn);
    }

    let latest: TurnRecord | undefined;
    let open: TurnRecord | undefined;
    for (const turn of turns.values()) {
      latest = turn;
      if (turn.status === 'running' || turn.status === 'blocked') open = turn;
    }
    const queued = [...inputs.values()].some(input => input.status === 'queued');
    status = open?.status ?? (queued ? 'queued' : latest?.status ?? 'open');
    active = open !== undefined || queued;
  } else {
    let unfinished: BranchInput | undefined;
    let latest: BranchInput | undefined;
    for (const input of inputs.values()) {
      if (unfinished === undefined && (input.status === 'accepted' || input.status === 'blocked')) unfinished = input;
      if (input.status !== 'discarded') latest = input;
    }
    status = unfinished?.status ?? latest?.status ?? 'open';
    active = unfinished !== undefined;
  }

  return { branch: { branchId: current.branchId, head: current.head }, status, active };
}
