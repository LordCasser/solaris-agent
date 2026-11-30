/** Session-owned exact attempt observations, ordinals, and append boundary settlement. */
import { AttemptObservation } from '../core/model/observation.js';
import { stoppedUnknownAttempt, type AttemptRecord } from '../core/model/attempt.js';
import type { Usage, UsageField } from '../llm/types.js';
import { attemptKey, parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import { parseMessageKey, parseTurnKey } from '../records/conversation.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';

export function nextAttemptNumber(records: ReadonlyMap<string, unknown>, requestRef: string): number {
  let highest = 0;
  for (const [key, value] of records) {
    const parsed = parseAttemptKey(key);
    if (parsed === null || parsed.requestRef !== requestRef || !isJsonObject(value)) continue;
    const ordinal = parsed.number ?? (typeof value.number === 'number' ? value.number : 0);
    if (ordinal > highest) highest = ordinal;
  }
  return highest + 1;
}

export function pendingAttemptChanges(records: ReadonlyMap<string, unknown>, requestRef?: string): Change[] {
  const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
  for (const [id, value] of records) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || !isJsonObject(value)) continue;
    if (requestRef !== undefined && parsed.requestRef !== requestRef) continue;
    const number = parsed.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value: value as AttemptRecord, requestRef: parsed.requestRef, number });
  }
  return uniqueAttemptForms(forms)
    .filter(form => form.value.status === 'pending')
    .map(form => ({ id: form.id, value: stoppedUnknownAttempt(form.value) }));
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
          const request = records.get(`request:${identity.requestRef}`);
          if (isJsonObject(request) && request.purpose === 'turn') {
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
    for (const [key, obs] of [...this.observations]) {
      const id = parseAttemptKey(key);
      if (id === null || !obs.retained) continue;
      const req = records.get(`request:${id.requestRef}`);
      if (isJsonObject(req) && isJsonObject(req.owner) && req.owner.turnId === turnId) {
        obs.discard();
        this.observations.delete(key);
      }
    }
  }
}
