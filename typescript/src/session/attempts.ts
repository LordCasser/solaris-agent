/** Session-owned exact attempt observations, their ordinals and their append boundary. */
import { AttemptObservation } from '../core/model/observation.js';
import { stoppedUnknownAttempt } from '../core/model/attempt.js';
import type { AttemptRecord } from '../core/model/attempt.js';
import type { Usage, UsageField } from '../llm/types.js';
import { attemptKey, parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';

/** The next ordinal of one frozen request: its highest committed attempt plus one.

    A retry, a blocked resume and an interrupted summary's resend all continue
    the same frozen request, so the ordinal is read off its committed attempts
    and never resets to one. */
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

/** The stop-unknown terminal of every attempt one request left pending.

    A dispatch that died with its process never wrote its own terminal, so the
    record keeps its number, start, observed usage and confirmations and only
    its outcome becomes `stop-unknown`. Settling it first is what makes the
    next send a new ordinal instead of a second send under the same identity. */
export function pendingAttemptChanges(records: ReadonlyMap<string, unknown>, requestRef: string): Change[] {
  const forms: Array<{ id: string; value: AttemptRecord; requestRef: string; number: number }> = [];
  for (const [id, value] of records) {
    const parsed = parseAttemptKey(id);
    if (parsed === null || parsed.requestRef !== requestRef || !isJsonObject(value)) continue;
    const number = parsed.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1) continue;
    forms.push({ id, value: value as AttemptRecord, requestRef, number });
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

  /** One existing observation without registering a new one. */
  find(ref: string, number: number): AttemptObservation | undefined {
    return this.observations.get(attemptKey(ref, number));
  }

  /** The registry's entries with their identities, in registration order. */
  previews(): readonly { requestRef: string; number: number; observation: AttemptObservation }[] {
    const entries: { requestRef: string; number: number; observation: AttemptObservation }[] = [];
    for (const [key, observation] of this.observations) {
      const identity = parseAttemptKey(key);
      if (identity === null || identity.number === null) continue;
      entries.push({ requestRef: identity.requestRef, number: identity.number, observation });
    }
    return entries;
  }

  /** Read existing observations against this snapshot's authoritative latest attempt. */
  activeRefs(records: ReadonlyMap<string, unknown>): readonly string[] {
    const forms: Array<{ id: string; requestRef: string; number: number; value: Record<string, unknown> }> = [];
    for (const [id, value] of records) {
      const identity = parseAttemptKey(id);
      if (identity === null || !isJsonObject(value) || typeof value.number !== 'number') continue;
      forms.push({ id, requestRef: identity.requestRef, number: identity.number ?? value.number, value });
    }
    const latest = new Map<string, typeof forms[number]>();
    for (const form of uniqueAttemptForms(forms)) {
      if ((latest.get(form.requestRef)?.number ?? 0) < form.number) latest.set(form.requestRef, form);
    }
    return [...latest.values()].filter(form => form.value.status === 'pending'
      && records.has(`request:${form.requestRef}`)
      && this.observations.get(attemptKey(form.requestRef, form.number))?.isActive === true)
      .map(form => form.requestRef);
  }

  /** Snapshot into the existing batch; settlement happens inside the append.

      The committed metrics travel with the terminal records as one batch; the
      preview registry settles the drafts in the session's commit boundary,
      after the append succeeded and before the notifications publish. */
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
      return { ...change, value: { ...attempt,
        ...(Object.keys(usage).length === 0 ? {} : { usage }),
        ...(finalFields.length === 0 ? {} : { finalFields }),
      } };
    });
    append(batch);
  }

  /** Resolve the preview drafts this committed batch decides about.

      A terminal attempt record freezes its candidate: a conversation answer
      keeps its draft until its assistant message commits, while every other
      path (direct, generation, summary, ask) and every failed terminal drops
      the draft here. A committed assistant message clears the draft of its
      responseRef, and a failed or cancelled turn discards the drafts its
      answer candidates held. No host callback runs and nothing reaches the
      notifications this batch queues, so every notification of this commit
      already sees the settled draft state. */
  settle(batch: readonly Change[], records: ReadonlyMap<string, unknown>): void {
    for (const change of batch) {
      if (change.id.startsWith('interrupt:') && isJsonObject(change.value)) {
        const { requestRef, attempt } = change.value;
        if (typeof requestRef === 'string' && typeof attempt === 'number') {
          const observation = this.find(requestRef, attempt);
          observation?.invalidate();
        }
      }
      const identity = parseAttemptKey(change.id);
      if (identity !== null) {
        if (!isJsonObject(change.value) || change.value.status === 'pending') continue;
        const attempt = change.value;
        const number = identity.number ?? (typeof attempt.number === 'number' ? attempt.number : undefined);
        if (number === undefined || number < 1) continue;
        const observation = this.observations.get(attemptKey(identity.requestRef, number));
        if (observation?.discarded) {
          observation.seal();
          this.observations.delete(attemptKey(identity.requestRef, number));
        }
        if (observation === undefined || observation.retained || observation.discarded) continue;
        if (attempt.status === 'succeeded') {
          const request = records.get(`request:${identity.requestRef}`);
          if (isJsonObject(request) && isJsonObject(request.owner)
            && request.purpose === 'answer' && typeof request.owner.conversationKey === 'string') {
            // 保留资格:conversation answer 留到同 ref 消息提交。
            observation.seal();
            observation.retained = true;
            continue;
          }
        }
        observation.seal();
        observation.discard();
        this.observations.delete(attemptKey(identity.requestRef, number));
      } else if (change.id.startsWith('message:') && isJsonObject(change.value)
          && typeof change.value.responseRef === 'string' && change.value.responseRef !== '') {
        this.dropRetained({ reference: change.value.responseRef }, records);
      } else if (change.id.startsWith('input:') && isJsonObject(change.value)
          && change.value.delivery === 'claimed') {
        // 有效 steer 接纳使原 plain/end 完成候选失效:同批丢弃其草稿。
        this.dropRetained({ turnId: change.value.turnId as string | null | undefined }, records);
      } else if (change.id.startsWith('turn:') && isJsonObject(change.value)
          && (change.value.status === 'failed' || change.value.status === 'cancelled')) {
        this.dropRetained({ turnId: change.value.turnId as string | null | undefined }, records);
      }
    }
  }

  /** Discard retained drafts whose candidate this commit invalidated. */
  dropRetained(filter: { reference?: string; turnId?: string | null }, records: ReadonlyMap<string, unknown>): void {
    for (const [key, observation] of [...this.observations]) {
      if (!observation.retained) continue;
      const identity = parseAttemptKey(key);
      if (identity === null || identity.number === null) continue;
      if (filter.reference !== undefined && identity.requestRef !== filter.reference) continue;
      if (filter.turnId !== undefined && filter.turnId !== null) {
        const request = records.get(`request:${identity.requestRef}`);
        const owner = isJsonObject(request) && isJsonObject(request.owner) ? request.owner : undefined;
        if (owner === undefined || owner.turnId !== filter.turnId) continue;
      }
      observation.discard();
      this.observations.delete(key);
    }
  }
}
