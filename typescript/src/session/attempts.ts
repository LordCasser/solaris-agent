/** Session-owned exact attempt observations, ordinals, and append boundary settlement. */
import type { Usage, UsageField } from '../llm/types.js';
import { AttemptObservation } from '../observation/observation.js';
import { attemptKey, parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import { parseMessageKey, parseTurnKey } from '../records/conversation.js';
import { failedAttempt, stoppedUnknownAttempt, type AttemptRecord } from '../llm/attempt.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';

export function pendingAttemptChanges(records: ReadonlyMap<string, unknown>, requestRef?: string): Change[] {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    // Only pread attempt records for (requestRef, number) identities that actually have a pending slot.
    const pendingIdentities = new Set<string>();
    const allSlots = metaView.attempts();
    for (const slot of allSlots) {
      if (requestRef !== undefined && slot.meta.ref !== requestRef) continue;
      if (slot.meta.status === 'pending' && slot.meta.number >= 1) {
        pendingIdentities.add(JSON.stringify([slot.meta.ref, slot.meta.number]));
      }
    }
    if (pendingIdentities.size === 0) return [];
    const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
    for (const slot of allSlots) {
      if (requestRef !== undefined && slot.meta.ref !== requestRef) continue;
      if (slot.meta.number < 1) continue;
      if (!pendingIdentities.has(JSON.stringify([slot.meta.ref, slot.meta.number]))) continue;
      const value = records.get(slot.meta.key);
      if (!isJsonObject(value)) continue;
      forms.push({
        id: slot.meta.key,
        value: value as AttemptRecord,
        requestRef: slot.meta.ref,
        number: slot.meta.number,
      });
    }
    return uniqueAttemptForms(forms)
      .filter(form => form.value.status === 'pending')
      .map(form => ({ id: form.id, value: stoppedUnknownAttempt(form.value) }));
  }

  const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
  for (const id of records.keys()) {
    const parsed = parseAttemptKey(id);
    if (parsed === null) continue;
    if (requestRef !== undefined && parsed.requestRef !== requestRef) continue;
    const value = records.get(id);
    if (!isJsonObject(value)) continue;
    const number = parsed.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value: value as AttemptRecord, requestRef: parsed.requestRef, number });
  }
  return uniqueAttemptForms(forms)
    .filter(form => form.value.status === 'pending')
    .map(form => ({ id: form.id, value: stoppedUnknownAttempt(form.value) }));
}

/** Build cancelled-attempt settlement changes ONLY for pending attempts whose companion `request:<ref>`
 *  belongs to `targetIds` AND has `purpose ∈ allowedPurposes` (NEVER touches concurrent read-only `sideband`/`probe`). */
export function cancelledAttemptChangesForConversations(
  records: ReadonlyMap<string, unknown>,
  targetIds: ReadonlySet<string>,
  allowedPurposes: ReadonlySet<string>,
): Change[] {
  if (targetIds.size === 0 || allowedPurposes.size === 0) return [];
  const metaView = getBranchMetaView(records);

  const matchesOwner = (requestRef: string): boolean => {
    if (metaView !== undefined) {
      const reqSlot = metaView.requestByRef(requestRef);
      if (reqSlot !== undefined) {
        const cid = reqSlot.meta.conversationId;
        const purpose = reqSlot.meta.purpose;
        if (typeof cid === 'string' && typeof purpose === 'string') {
          return targetIds.has(cid) && allowedPurposes.has(purpose);
        }
      }
    }
    const rawReq = records.get(`request:${requestRef}`);
    if (!isJsonObject(rawReq) || !isJsonObject(rawReq.owner)) return false;
    const cid = rawReq.owner.conversationId;
    const purpose = rawReq.purpose;
    return typeof cid === 'string' && targetIds.has(cid)
      && typeof purpose === 'string' && allowedPurposes.has(purpose);
  };

  if (metaView !== undefined) {
    const pendingIdentities = new Set<string>();
    const allSlots = metaView.attempts();
    for (const slot of allSlots) {
      if (slot.meta.status === 'pending' && slot.meta.number >= 1 && matchesOwner(slot.meta.ref)) {
        pendingIdentities.add(JSON.stringify([slot.meta.ref, slot.meta.number]));
      }
    }
    if (pendingIdentities.size === 0) return [];
    const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
    for (const slot of allSlots) {
      if (slot.meta.number < 1) continue;
      if (!pendingIdentities.has(JSON.stringify([slot.meta.ref, slot.meta.number]))) continue;
      const value = records.get(slot.meta.key);
      if (!isJsonObject(value)) continue;
      forms.push({
        id: slot.meta.key,
        value: value as AttemptRecord,
        requestRef: slot.meta.ref,
        number: slot.meta.number,
      });
    }
    return uniqueAttemptForms(forms)
      .filter(form => form.value.status === 'pending')
      .map(form => ({
        id: form.id,
        value: failedAttempt('cancelled', form.value.startedAt, undefined, form.value.number),
      }));
  }

  const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
  for (const id of records.keys()) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || !matchesOwner(parsed.requestRef)) continue;
    const value = records.get(id);
    if (!isJsonObject(value)) continue;
    const number = parsed.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value: value as AttemptRecord, requestRef: parsed.requestRef, number });
  }
  return uniqueAttemptForms(forms)
    .filter(form => form.value.status === 'pending')
    .map(form => ({
      id: form.id,
      value: failedAttempt('cancelled', form.value.startedAt, undefined, form.value.number),
    }));
}

export class AttemptObservations {
  private readonly observations = new Map<string, AttemptObservation>();

  handle(ref: string, number: number): AttemptObservation {
    const key = attemptKey(ref, number);
    let observation = this.observations.get(key);
    if (observation === undefined) {
      observation = new AttemptObservation();
      this.observations.set(key, observation);
    }
    return observation;
  }

  register(ref: string, number: number, observation: AttemptObservation): void {
    this.observations.set(attemptKey(ref, number), observation);
  }

  find(ref: string, number: number): AttemptObservation | undefined {
    return this.observations.get(attemptKey(ref, number));
  }

  activeRefs(records: ReadonlyMap<string, unknown>): Set<string> {
    const active = new Set<string>();
    for (const [key, observation] of this.observations) {
      if (!observation.isActive) continue;
      const identity = parseAttemptKey(key);
      if (identity === null) continue;
      if (records.has(`request:${identity.requestRef}`)) active.add(identity.requestRef);
    }
    return active;
  }

  append(changes: readonly Change[], append: (batch: readonly Change[]) => void): void {
    const batch = changes.map(change => {
      const identity = parseAttemptKey(change.id);
      if (identity === null || !isJsonObject(change.value) || change.value.status === 'pending') return change;
      const attempt = change.value as AttemptRecord;
      const key = attemptKey(identity.requestRef, identity.number ?? attempt.number);
      const handle = this.observations.get(key);
      if (handle === undefined) return change;
      const observed = handle.snapshot();
      const original = attempt as { usage?: Usage; finalFields?: readonly UsageField[] };
      const usage = { ...original.usage, ...observed.usage };
      const finalFields = [...new Set([...original.finalFields ?? [], ...observed.finalFields])];
      return {
        ...change,
        value: {
          ...attempt,
          ...(Object.keys(usage).length === 0 ? {} : { usage }),
          ...(finalFields.length === 0 ? {} : { finalFields }),
        },
      };
    });
    append(batch);
  }

  settle(batch: readonly Change[], records: ReadonlyMap<string, unknown>): void {
    for (const change of batch) {
      if ((change.id.startsWith('interrupt:') || change.id.startsWith('directive-interrupt:')) && isJsonObject(change.value)) {
        const { requestRef, attempt } = change.value;
        if (typeof requestRef === 'string' && typeof attempt === 'number') {
          this.find(requestRef, attempt)?.invalidate();
        }
      }
      const identity = parseAttemptKey(change.id);
      if (identity !== null) {
        if (!isJsonObject(change.value) || change.value.status === 'pending') continue;
        const attempt = change.value;
        const number = identity.number ?? (typeof attempt.number === 'number' ? attempt.number : undefined);
        if (number === undefined || number < 1) continue;
        const key = attemptKey(identity.requestRef, number);
        const observation = this.observations.get(key);
        if (observation === undefined) continue;
        observation.seal();
        if (attempt.status === 'succeeded') {
          const metaView = getBranchMetaView(records);
          const isTurn = metaView !== undefined
            ? metaView.requestByRef(identity.requestRef)?.meta.purpose === 'turn'
            : (() => {
                const request = records.get(`request:${identity.requestRef}`);
                return isJsonObject(request) && request.purpose === 'turn';
              })();
          if (isTurn) {
            observation.retained = true;
            continue;
          }
        }
        observation.discard();
        this.observations.delete(key);
      } else if (parseMessageKey(change.id) !== null && isJsonObject(change.value)
        && typeof change.value.responseRef === 'string' && change.value.responseRef !== '') {
        this.dropRetained(change.value.responseRef);
      } else if (parseTurnKey(change.id) !== null && isJsonObject(change.value)
        && (change.value.status === 'failed' || change.value.status === 'cancelled')) {
        this.dropRetainedByTurn(String(change.value.turnId ?? ''), records);
      }
    }
  }

  private dropRetained(requestRef: string): void {
    for (const [key, obs] of [...this.observations]) {
      const id = parseAttemptKey(key);
      if (id !== null && id.requestRef === requestRef && obs.retained) {
        obs.discard();
        this.observations.delete(key);
      }
    }
  }

  private dropRetainedByTurn(turnId: string, records: ReadonlyMap<string, unknown>): void {
    if (!turnId) return;
    const metaView = getBranchMetaView(records);
    for (const [key, obs] of [...this.observations]) {
      const id = parseAttemptKey(key);
      if (id === null || !obs.retained) continue;
      const matches = metaView !== undefined
        ? metaView.requestByRef(id.requestRef)?.meta.turnId === turnId
        : (() => {
            const req = records.get(`request:${id.requestRef}`);
            return isJsonObject(req) && isJsonObject(req.owner) && req.owner.turnId === turnId;
          })();
      if (matches) {
        obs.discard();
        this.observations.delete(key);
      }
    }
  }
}
