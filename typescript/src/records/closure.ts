/** Closed answer-step boundaries derived purely from one committed conversation history snapshot. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { parseAttemptKey, uniqueAttemptForms, type IdentifiedAttempt } from './attempt.js';
import { messagePrefixFor } from './conversation.js';

export type ClosureMessage = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly turnId?: string;
  readonly synthetic?: true;
  readonly toolCalls?: readonly { readonly callRef: string; readonly id: string }[];
  readonly callRef?: string;
};

/** Return physical exclusive ends of the closed answer prefix of a conversation.
 *
 *  An open tool batch (unpaired tool_calls) or a pending answer attempt blocks
 *  later closure cuts so `sideband` and `ContextManager` never split a tool pair. */
export function closedStepEnds(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  messages: readonly ClosureMessage[],
): readonly number[] {
  const { families, owners } = answerOwners(records, conversationId, messages);
  const pending = pendingFamilies(records, families);
  const open = new Map<string, string | undefined>();
  const ends: number[] = [];
  let blocked = false;

  for (const message of messages) {
    if (message.role === 'user') {
      if (!blocked && open.size === 0) ends.push(message.index + 1);
      continue;
    }
    if (message.role === 'assistant') {
      if (message.synthetic !== true) {
        const family = owners.get(message.index);
        if (family !== undefined && pending.has(family)) blocked = true;
      }
      for (const call of message.toolCalls ?? []) {
        if (open.has(call.callRef)) throw corrupt();
        open.set(call.callRef, message.turnId);
      }
      if (!blocked && open.size === 0) ends.push(message.index + 1);
    } else if (message.role === 'tool') {
      const ref = message.callRef;
      if (ref === undefined || !open.has(ref)) throw corrupt();
      const expectedTurn = open.get(ref);
      if (expectedTurn !== undefined && message.turnId !== undefined && expectedTurn !== message.turnId) {
        throw corrupt();
      }
      open.delete(ref);
      if (!blocked && open.size === 0) ends.push(message.index + 1);
    }
  }
  return ends;
}

/** Highest message index (inclusive) belonging to a closed prefix, or -1 if none. */
export function latestClosedMessageIndex(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  messages: readonly ClosureMessage[],
): number {
  const ends = closedStepEnds(records, conversationId, messages);
  if (ends.length === 0) return -1;
  return ends[ends.length - 1] - 1;
}

function answerOwners(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  messages: readonly ClosureMessage[],
): { families: Map<string, string>; owners: Map<number, string> } {
  const prefix = messagePrefixFor(conversationId);
  const assistants = new Map(
    messages.filter(message => message.role === 'assistant').map(message => [`${prefix}${message.index}`, message]),
  );
  const families = new Map<string, string>();
  const latest = new Map<string, string>();
  const owners = new Map<number, string>();
  for (const [id, value] of records) {
    if (id.startsWith('request:') && isJsonObject(value) && value.purpose === 'turn') {
      const owner = value.owner;
      if (isJsonObject(owner) && owner.conversationId === conversationId && typeof owner.turnId === 'string') {
        const ref = id.slice('request:'.length);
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
