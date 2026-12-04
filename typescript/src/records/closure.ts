/** Closed answer-step boundaries derived purely from one committed conversation history snapshot. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import { parseAttemptKey, uniqueAttemptForms, type IdentifiedAttempt } from './attempt.js';
import { getBranchMetaView } from './branchMetaView.js';
import { messagePrefixFor } from './conversation.js';

export type ClosureMessage = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool' | 'event';
  readonly turnId?: string;
  readonly toolCalls?: readonly { readonly callRef: string; readonly id: string }[];
  readonly callRef?: string;
};

/** Return physical exclusive ends of the closed answer prefix of a conversation.
 *
 *  An open tool batch (unpaired tool_calls) or a pending answer attempt blocks
 *  later closure cuts so `sideband` and `ContextManager` never split a tool pair.
 *  Native `role: 'event'` messages are standalone closed boundaries when no tool call is open. */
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
    if (message.role === 'user' || message.role === 'event') {
      if (!blocked && open.size === 0) ends.push(message.index + 1);
      continue;
    }
    if (message.role === 'assistant') {
      const family = owners.get(message.index);
      if (family !== undefined && pending.has(family)) blocked = true;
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
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    // Reconstruct family + latest per turnId in commit seq order without reading request:* or conv:*:msg:* bodies.
    const families = new Map<string, string>();
    const latest = new Map<string, string>();
    const owners = new Map<number, string>();
    const turnRequests = metaView.requests(conversationId)
      .filter(slot => slot.meta.purpose === 'turn' && slot.meta.turnId !== null);
    const msgSlots = metaView.messagesForConversation(conversationId);
    const assistantsByIdx = new Map<number, ClosureMessage>();
    for (const m of messages) {
      if (m.role === 'assistant') assistantsByIdx.set(m.index, m);
    }
    type Event =
      | { kind: 'req'; seq: number; ref: string; replaces?: string; turnId: string }
      | { kind: 'msg'; seq: number; msg: ClosureMessage };
    const events: Event[] = [];
    for (const r of turnRequests) {
      events.push({
        kind: 'req',
        seq: r.seq,
        ref: r.meta.requestRef,
        ...(r.meta.replaces === undefined ? {} : { replaces: r.meta.replaces }),
        turnId: r.meta.turnId!,
      });
    }
    for (const m of msgSlots) {
      const assistant = assistantsByIdx.get(m.meta.index);
      if (assistant !== undefined) {
        events.push({ kind: 'msg', seq: m.seq, msg: assistant });
      }
    }
    // Sort by seq ascending; within the same seq, requests precede messages (matching commit order).
    events.sort((a, b) => a.seq - b.seq || (a.kind === b.kind ? 0 : a.kind === 'req' ? -1 : 1));
    for (const ev of events) {
      if (ev.kind === 'req') {
        const family = ev.replaces !== undefined ? (families.get(ev.replaces) ?? ev.replaces) : ev.ref;
        families.set(ev.ref, family);
        latest.set(ev.turnId, family);
      } else if (ev.msg.turnId !== undefined) {
        const family = latest.get(ev.msg.turnId);
        if (family !== undefined) owners.set(ev.msg.index, family);
      }
    }
    return { families, owners };
  }

  const prefix = messagePrefixFor(conversationId);
  const assistants = new Map(
    messages.filter(message => message.role === 'assistant').map(message => [`${prefix}${message.index}`, message]),
  );
  const families = new Map<string, string>();
  const latest = new Map<string, string>();
  const owners = new Map<number, string>();
  for (const id of records.keys()) {
    if (id.startsWith('request:')) {
      const value = records.get(id);
      if (isJsonObject(value) && value.purpose === 'turn') {
        const owner = value.owner;
        if (isJsonObject(owner) && owner.conversationId === conversationId && typeof owner.turnId === 'string') {
          const ref = id.slice('request:'.length);
          const family = typeof value.replaces === 'string' ? families.get(value.replaces) ?? value.replaces : ref;
          families.set(ref, family);
          latest.set(owner.turnId, family);
        }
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
  if (families.size === 0) return new Set<string>();
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const forms: IdentifiedAttempt<{ status: string; digest: string }>[] = [];
    for (const slot of metaView.attempts()) {
      if (!families.has(slot.meta.ref)) continue;
      if (slot.meta.malformed || slot.meta.number < 1) throw corrupt();
      forms.push({
        id: slot.meta.key,
        requestRef: slot.meta.ref,
        number: slot.meta.number,
        value: { status: slot.meta.status, digest: slot.digest },
      });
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

  const forms: IdentifiedAttempt<Record<string, unknown>>[] = [];
  for (const id of records.keys()) {
    const key = parseAttemptKey(id);
    if (key === null || !families.has(key.requestRef)) continue;
    const value = records.get(id);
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
