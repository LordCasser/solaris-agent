/** Durable first-class `delegation:<callRef>` records, bounded outcome builders, and branch-scoped queries (Schema v7). */
import { ServiceError } from '../errors/serviceError.js';
import { alignUtf8Down, canPersist, clone, isJsonObject } from '../util/json.js';
import { getBranchMetaView, type LifecycleMeta } from './branchMetaView.js';
import type { Change } from './change.js';
import type { PauseReason } from './conversation.js';

export const DELEGATION_PREFIX = 'delegation:';

/** Hard UTF-8 byte ceiling for `DelegationOutcome.summary` and `error.message` (4,096 bytes). */
export const DELEGATION_SUMMARY_MAX_BYTES = 4_096;

/** Hard serialized UTF-8 byte ceiling for `DelegationOutcome.output` on contract turns (8,192 bytes). */
export const DELEGATION_OUTPUT_MAX_BYTES = 8_192;

export type DelegationKind = 'spawn' | 'delegate';

export type DelegationSettledStatus =
  | 'completed'
  | 'failed'
  | 'cancelled'
  | 'closed'
  | 'paused';

export type DelegationStatus = 'queued' | 'running' | DelegationSettledStatus;

export type DelegationOutcome = {
  readonly status: DelegationSettledStatus;
  readonly summary?: string;
  readonly output?: unknown;
  readonly error?: { readonly code: string; readonly message?: string };
  readonly pauseReason?: PauseReason;
};

export type DelegationRecord = {
  readonly delegationRef: string;
  readonly kind: DelegationKind;
  readonly delegatorConversationId: string;
  readonly delegatorTurnId: string;
  readonly targetConversationId: string;
  readonly targetTurnId: string | null;
  readonly status: DelegationStatus;
  readonly artifactRefs?: readonly string[];
  readonly producerCallRefs?: Readonly<Record<string, string>>;
  readonly createdAt: string;
  readonly settledAt: string | null;
  readonly pauseReason: PauseReason | null;
  readonly outcome: DelegationOutcome | null;
  readonly deliveredToDelegator: boolean;
  readonly observedByDelegator: boolean;
};

const DELEGATION_KINDS: ReadonlySet<string> = new Set(['spawn', 'delegate']);
const DELEGATION_STATUSES: ReadonlySet<string> = new Set([
  'queued',
  'running',
  'completed',
  'failed',
  'cancelled',
  'closed',
  'paused',
]);
const SETTLED_STATUSES: ReadonlySet<string> = new Set([
  'completed',
  'failed',
  'cancelled',
  'closed',
  'paused',
]);
const ABNORMAL_OR_PAUSED_STATUSES: ReadonlySet<string> = new Set([
  'failed',
  'cancelled',
  'closed',
  'paused',
]);
const VALID_PAUSE_REASONS: ReadonlySet<string> = new Set([
  'user_interrupt',
  'quota_paused',
  'host_pause',
  'implementation-drift',
]);

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function delegationKey(callRef: string): string {
  return `${DELEGATION_PREFIX}${callRef}`;
}

export function delegationChange(record: DelegationRecord): Change {
  return { id: delegationKey(record.delegationRef), value: record };
}

export function isOpenDelegationStatus(status: string): status is 'queued' | 'running' {
  return status === 'queued' || status === 'running';
}

export function isAbnormalOrPausedDelegationStatus(status: string): boolean {
  return ABNORMAL_OR_PAUSED_STATUSES.has(status);
}

/** Clamp a string strictly to `<= maxBytes` UTF-8 bytes along a valid UTF-8 code-point boundary. */
export function clampUtf8String(text: string, maxBytes = DELEGATION_SUMMARY_MAX_BYTES): string {
  const clean = canPersist(text) ? text : '';
  const bytes = Buffer.from(clean, 'utf8');
  if (bytes.length <= maxBytes) return clean;
  const suffix = '…';
  const suffixBytes = Buffer.byteLength(suffix, 'utf8');
  const budget = Math.max(0, maxBytes - suffixBytes);
  const cut = alignUtf8Down(bytes, budget);
  return `${bytes.subarray(0, cut).toString('utf8')}${suffix}`;
}

/** Build a deterministic bounded `DelegationOutcome` for any terminal or paused settlement. */
export function buildDelegationOutcome(params: {
  readonly status: DelegationSettledStatus;
  readonly outputKind?: 'reply' | 'contract';
  readonly output?: unknown;
  readonly assistantSummary?: string;
  readonly error?: { readonly code: string; readonly message?: string };
  readonly pauseReason?: PauseReason;
}): DelegationOutcome {
  const { status, outputKind, output, assistantSummary, error, pauseReason } = params;
  if (status === 'completed') {
    if (outputKind === 'contract') {
      let boundedOutput: unknown;
      if (output !== undefined) {
        const encoded = JSON.stringify(output);
        const bytes = Buffer.byteLength(encoded ?? 'null', 'utf8');
        boundedOutput = bytes <= DELEGATION_OUTPUT_MAX_BYTES
          ? clone(output)
          : { _truncated: true, bytes };
      }
      const trimmedSummary = typeof assistantSummary === 'string' && assistantSummary.length > 0
        ? clampUtf8String(assistantSummary, DELEGATION_SUMMARY_MAX_BYTES)
        : undefined;
      return {
        status: 'completed',
        ...(trimmedSummary === undefined ? {} : { summary: trimmedSummary }),
        ...(boundedOutput === undefined ? {} : { output: boundedOutput }),
      };
    }
    const text = typeof output === 'string'
      ? output
      : typeof assistantSummary === 'string'
        ? assistantSummary
        : '';
    return {
      status: 'completed',
      summary: clampUtf8String(text, DELEGATION_SUMMARY_MAX_BYTES),
    };
  }
  if (status === 'paused') {
    return {
      status: 'paused',
      ...(pauseReason === undefined ? {} : { pauseReason }),
    };
  }
  if (status === 'closed') {
    return { status: 'closed' };
  }
  // 'failed' | 'cancelled'
  const code = typeof error?.code === 'string' && error.code.length > 0
    ? clampUtf8String(error.code, 256)
    : status === 'cancelled'
      ? 'cancelled'
      : 'turn-failed';
  const msg = typeof error?.message === 'string' && error.message.length > 0
    ? clampUtf8String(error.message, DELEGATION_SUMMARY_MAX_BYTES)
    : undefined;
  return {
    status,
    error: {
      code,
      ...(msg === undefined ? {} : { message: msg }),
    },
  };
}

export function parseDelegationRecord(delegationRef: string, value: unknown): DelegationRecord {
  if (!isJsonObject(value) || value.delegationRef !== delegationRef) throw corrupt();
  if (typeof value.kind !== 'string' || !DELEGATION_KINDS.has(value.kind)) throw corrupt();
  if (typeof value.delegatorConversationId !== 'string' || value.delegatorConversationId.length === 0) throw corrupt();
  if (typeof value.delegatorTurnId !== 'string' || value.delegatorTurnId.length === 0) throw corrupt();
  if (typeof value.targetConversationId !== 'string' || value.targetConversationId.length === 0) throw corrupt();
  if (value.targetTurnId !== null && (typeof value.targetTurnId !== 'string' || value.targetTurnId.length === 0)) {
    throw corrupt();
  }
  if (typeof value.status !== 'string' || !DELEGATION_STATUSES.has(value.status)) throw corrupt();
  if (value.artifactRefs !== undefined) {
    if (!Array.isArray(value.artifactRefs) || value.artifactRefs.some(r => typeof r !== 'string' || r.length === 0)) {
      throw corrupt();
    }
  }
  if (value.producerCallRefs !== undefined) {
    if (!isJsonObject(value.producerCallRefs)) throw corrupt();
    for (const v of Object.values(value.producerCallRefs)) {
      if (typeof v !== 'string' || v.length === 0) throw corrupt();
    }
  }
  if (typeof value.createdAt !== 'string' || value.createdAt.length === 0) throw corrupt();
  if (value.settledAt !== null && (typeof value.settledAt !== 'string' || value.settledAt.length === 0)) throw corrupt();
  if (value.pauseReason !== null && (typeof value.pauseReason !== 'string' || !VALID_PAUSE_REASONS.has(value.pauseReason))) {
    throw corrupt();
  }
  if (value.outcome !== null) {
    if (!isJsonObject(value.outcome) || typeof value.outcome.status !== 'string' || !SETTLED_STATUSES.has(value.outcome.status)) {
      throw corrupt();
    }
  }
  if (typeof value.deliveredToDelegator !== 'boolean') throw corrupt();
  if (typeof value.observedByDelegator !== 'boolean') throw corrupt();
  return value as unknown as DelegationRecord;
}

/** Load visible `delegation:*` records on the target branch (O(delegations) via `BranchMetaView`).
 *  When `metaFilter` is supplied, skips `records.get(id)` (disk `pread`) for slots whose `LifecycleMeta` fails the filter. */
export function loadDelegations(
  records: ReadonlyMap<string, unknown>,
  metaFilter?: (meta: LifecycleMeta) => boolean,
): DelegationRecord[] {
  const out: DelegationRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('delegation')) {
      if (metaFilter !== undefined && !metaFilter(slot.meta)) continue;
      const ref = slot.meta.id.slice(DELEGATION_PREFIX.length);
      const raw = records.get(slot.meta.id);
      if (raw !== undefined) {
        out.push(parseDelegationRecord(ref, raw));
      }
    }
  } else {
    for (const key of records.keys()) {
      if (!key.startsWith(DELEGATION_PREFIX)) continue;
      const ref = key.slice(DELEGATION_PREFIX.length);
      const raw = records.get(key);
      if (raw !== undefined) {
        out.push(parseDelegationRecord(ref, raw));
      }
    }
  }
  out.sort((a, b) => (a.createdAt < b.createdAt ? -1 : a.createdAt > b.createdAt ? 1 : a.delegationRef < b.delegationRef ? -1 : a.delegationRef > b.delegationRef ? 1 : 0));
  return out;
}

/** Load visible `delegation:*` records owned by a specific `(delegatorConversationId, delegatorTurnId)`.
 *  Uses O(turn delegations) `BranchMetaView.delegationsForTurn` when backed by `SecondaryMetaIndex` / `OverlayRecords`,
 *  performing ZERO scans or `pread`s on historical turns' closed delegations. */
export function loadDelegationsForTurn(
  records: ReadonlyMap<string, unknown>,
  delegatorConversationId: string,
  delegatorTurnId: string,
  metaFilter?: (meta: LifecycleMeta) => boolean,
): DelegationRecord[] {
  const out: DelegationRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const slots = metaView.delegationsForTurn !== undefined
      ? metaView.delegationsForTurn(delegatorConversationId, delegatorTurnId)
      : metaView.lifecycleByKind('delegation');
    for (const slot of slots) {
      if (slot.meta.delegatorCid !== undefined && slot.meta.delegatorCid !== delegatorConversationId) continue;
      if (slot.meta.delegatorTurnId !== undefined && slot.meta.delegatorTurnId !== delegatorTurnId) continue;
      if (metaFilter !== undefined && !metaFilter(slot.meta)) continue;
      const ref = slot.meta.id.slice(DELEGATION_PREFIX.length);
      const raw = records.get(slot.meta.id);
      if (raw === undefined) continue;
      const rec = parseDelegationRecord(ref, raw);
      if (rec.delegatorConversationId === delegatorConversationId && rec.delegatorTurnId === delegatorTurnId) {
        out.push(rec);
      }
    }
  } else {
    for (const key of records.keys()) {
      if (!key.startsWith(DELEGATION_PREFIX)) continue;
      const ref = key.slice(DELEGATION_PREFIX.length);
      const raw = records.get(key);
      if (raw === undefined) continue;
      const rec = parseDelegationRecord(ref, raw);
      if (rec.delegatorConversationId === delegatorConversationId && rec.delegatorTurnId === delegatorTurnId) {
        out.push(rec);
      }
    }
  }
  out.sort((a, b) => (a.createdAt < b.createdAt ? -1 : a.createdAt > b.createdAt ? 1 : a.delegationRef < b.delegationRef ? -1 : a.delegationRef > b.delegationRef ? 1 : 0));
  return out;
}

/** Load visible `delegation:*` records targeting a specific `targetConversationId`. */
export function loadDelegationsForTarget(
  records: ReadonlyMap<string, unknown>,
  targetConversationId: string,
  onlyOpen = false,
): DelegationRecord[] {
  const out: DelegationRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('delegation', targetConversationId)) {
      if (onlyOpen && !isOpenDelegationStatus(slot.meta.status)) continue;
      const ref = slot.meta.id.slice(DELEGATION_PREFIX.length);
      const raw = records.get(slot.meta.id);
      if (raw === undefined) continue;
      const rec = parseDelegationRecord(ref, raw);
      if (!onlyOpen || isOpenDelegationStatus(rec.status)) {
        out.push(rec);
      }
    }
  } else {
    for (const key of records.keys()) {
      if (!key.startsWith(DELEGATION_PREFIX)) continue;
      const ref = key.slice(DELEGATION_PREFIX.length);
      const raw = records.get(key);
      if (raw === undefined) continue;
      const rec = parseDelegationRecord(ref, raw);
      if (rec.targetConversationId !== targetConversationId) continue;
      if (onlyOpen && !isOpenDelegationStatus(rec.status)) continue;
      out.push(rec);
    }
  }
  out.sort((a, b) => (a.createdAt < b.createdAt ? -1 : a.createdAt > b.createdAt ? 1 : a.delegationRef < b.delegationRef ? -1 : a.delegationRef > b.delegationRef ? 1 : 0));
  return out;
}

/** Load one `delegation:<callRef>` record if present on the target branch. */
export function loadDelegationByRef(records: ReadonlyMap<string, unknown>, delegationRef: string): DelegationRecord | null {
  const raw = records.get(delegationKey(delegationRef));
  if (raw === undefined) return null;
  return parseDelegationRecord(delegationRef, raw);
}
