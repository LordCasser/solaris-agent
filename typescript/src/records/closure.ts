/** Closed answer-step boundaries derived only from one committed history snapshot. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { parseAttemptKey, uniqueAttemptForms } from './attempt.js';
import type { IdentifiedAttempt } from './attempt.js';

/** The already-checked physical message fields needed to interpret closure. */
export type ClosureMessage = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly turnId?: string;
  readonly toolCalls?: readonly { readonly callRef: string; readonly id: string }[];
  readonly callRef?: string;
};

/**
 * Return physical exclusive ends of the closed answer prefix of a conversation.
 *
 * `records` retains physical first-insertion order; `messages` is the same
 * snapshot's checked original history, ordered by its possibly sparse index.
 * Requests alone never create steps, and an open decision blocks later cuts.
 */
export function closedStepEnds(records: ReadonlyMap<string, unknown>, conversationKey: string, messages: readonly ClosureMessage[]): readonly number[] {
  const { families, owners } = answerOwners(records, conversationKey, messages);
  const pending = pendingFamilies(records, families);
  const open = new Map<string, string | undefined>();
  const ends: number[] = [];
  let blocked = false;

  for (const message of messages) {
    if (message.role === 'assistant') {
      const family = owners.get(message.index);
      if (family === undefined || pending.has(family)) blocked = true;
      for (const call of message.toolCalls ?? []) {
        if (open.has(call.callRef)) throw corrupt();
        open.set(call.callRef, message.turnId);
      }
      if (!blocked && open.size === 0) ends.push(message.index + 1);
    } else if (message.role === 'tool') {
      // Receipts store no provider id: only the original turn and callRef pair.
      const ref = message.callRef;
      if (ref === undefined || !open.has(ref) || message.turnId === undefined || open.get(ref) !== message.turnId) throw corrupt();
      open.delete(ref);
      if (!blocked && open.size === 0) ends.push(message.index + 1);
    }
  }
  return ends;
}

/** Associate assistant decisions in physical record order, independently per turn. */
function answerOwners(records: ReadonlyMap<string, unknown>, conversationKey: string, messages: readonly ClosureMessage[]): { families: Map<string, string>; owners: Map<number, string> } {
  const prefix = messagePrefix(records, conversationKey);
  const assistants = new Map(messages.filter(message => message.role === 'assistant').map(message => [`${prefix}${message.index}`, message]));
  const families = new Map<string, string>();
  const latest = new Map<string, string>();
  const owners = new Map<number, string>();
  for (const [id, value] of records) {
    if (id.startsWith('request:') && isJsonObject(value) && value.purpose === 'answer') {
      const owner = value.owner;
      if (isJsonObject(owner) && owner.conversationKey === conversationKey && typeof owner.turnId === 'string') {
        const ref = id.slice('request:'.length);
        // A compression replacement belongs to its original preparation;
        // replacements are not compressed again and need no replacement graph.
        const family = typeof value.replaces === 'string' ? families.get(value.replaces) ?? value.replaces : ref;
        families.set(ref, family);
        latest.set(owner.turnId, family);
      }
    }
    const message = assistants.get(id);
    if (message?.turnId !== undefined) {
      const family = latest.get(message.turnId);
      if (family !== undefined) owners.set(message.index, family);
    }
  }
  return { families, owners };
}

/** Main messages use bare indices; investigations and children use their stored id. */
function messagePrefix(records: ReadonlyMap<string, unknown>, conversationKey: string): string {
  if (conversationKey === 'conversation') return 'message:';
  const conversation = records.get(conversationKey);
  if (!isJsonObject(conversation) || typeof conversation.conversationId !== 'string') throw corrupt();
  return `message:${conversation.conversationId}:`;
}

/** Pending is local to an answer request family, using the existing mixed-key rule. */
function pendingFamilies(records: ReadonlyMap<string, unknown>, families: ReadonlyMap<string, string>): Set<string> {
  const forms: IdentifiedAttempt<Record<string, unknown>>[] = [];
  for (const [id, value] of records) {
    const key = parseAttemptKey(id);
    if (key === null || !families.has(key.requestRef)) continue;
    if (!isJsonObject(value)) throw corrupt();
    const number = key.number ?? value.number;
    if (typeof number !== 'number' || !Number.isSafeInteger(number) || number < 1 || value.number !== number) throw corrupt();
    forms.push({ id, requestRef: key.requestRef, number, value });
  }
  const pending = new Set<string>();
  for (const form of uniqueAttemptForms(forms)) {
    if (form.value.status === 'pending') {
      const family = families.get(form.requestRef);
      if (family !== undefined) pending.add(family);
    }
  }
  return pending;
}

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}
