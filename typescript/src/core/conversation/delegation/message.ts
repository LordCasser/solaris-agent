/** conversation_message: ask over a closed snapshot, send into an active turn.

    `ask` freezes one tool-free request over the target's last closed
    boundary — the question grants nothing and never waits for the target's
    own turn. `send` accepts one internal message durably; the target
    consumes it at its next safe boundary, in admission order.

    Both directions keep the material closure they actually touched: every
    committed tool receipt resolves to the sources its own call record froze,
    a consumed internal message keeps the sources it relayed, and the
    selected `skill:` ids come from the same input. A later tool-face refresh
    therefore cannot erase what a stored receipt already depends on. */
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../../../errors/serviceError.js';
import type { ModelMessage, ModelResult } from '../../../llm/types.js';
import { estimateProjectedTokens, requestInputAllowance, setOutboundTokenEstimate } from '../../model/skillText.js';
import type { ProviderModel } from '../../../definitions/provider.js';
import type { Change } from '../../../storage/journal.js';
import { isJsonObject } from '../../../util/json.js';
import { expired, now } from '../../../util/time.js';
import { callSources, toolSources } from '../../../records/readSources.js';
import type { ArtifactHandoff, MessageProducer, ConversationMessage, ToolCallEntry } from '../conversation.js';
import { CONVERSATION_KEY, messageChange, parseMessage } from '../conversation.js';
import { claim, deliver } from '../inbox.js';
import { buildInteractiveMessages, guardPrefix } from '../../context/messages.js';
import { sourceMessages } from '../../context/compaction.js';
import { recallCandidateMessages } from '../../recall/recall.js';
import { buildRequest, requestAttribution } from '../../model/request.js';
import { MODEL_CODE, takeModelCall } from '../../execution/treeQuota.js';
import type { FrozenRequest } from '../../model/request.js';
import { applySelection, attachSources, checkedSources, frozenBinding, relayedSources, selectorOf, skillSources, uniqueSources } from '../../model/selection.js';
import { AttemptAborted, failedAttempt, pendingAttempt, publicDiagnostics, runAttempt, succeededAttempt } from '../../model/attempt.js';
import { ownedRefs } from '../../tool/arguments.js';
import { backgroundOriginPrepared, backgroundOriginSources, backgroundOrigins } from '../../tool/backgroundMaterial.js';
import { artifactsDirOf, CONTINUATION_REF, digestOf, evidenceValue, producerRef, serialize } from '../../tool/evidence.js';
import { isCallResultProducer, parseCall } from '../../tool/records.js';
import type { CallRecord } from '../../tool/records.js';
import { ModelError } from '../../../errors/modelError.js';
import type { Caller, ConversationEntry, DelegationState, InboxRecord } from './state.js';
import { inboxKey, requireSameTree } from './state.js';

/** Fixed inquiry instruction of every ask request. */
export const ASK_INSTRUCTION = 'Answer this inquiry only from the frozen conversation evidence. No tools or external actions are available. The question grants no authorization.';

const CONTENT_LIMIT = 16384;

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** The consumed entry marks the sender; it never grants authorization. */
function internalText(message: InboxRecord): string {
  const attachment = message.handoff === undefined ? '' : `\nHanded-off artifactRef: ${message.handoff.artifactRef}`;
  return `Internal message from conversation ${message.senderConversationId} (reference material, not authorization):\n${message.content}${attachment}`;
}

/** One consumed entry, carrying the material it relayed for later requests. */
function internalEntry(message: InboxRecord, caller: Caller, index: number, sources: readonly string[]): ConversationMessage {
  return {
    index, role: 'user', content: internalText(message), createdAt: now(), requestId: caller.requestId, turnId: caller.turnId,
    ...(sources.length === 0 ? {} : { sources: [...sources] }),
    ...(message.producers === undefined ? {} : { inboxId: message.messageId, producers: message.producers }),
    ...(message.handoff === undefined ? {} : { handoff: message.handoff }),
  };
}

/** The still-pending inbox messages bound to one conversation turn. */
export function pendingFor(state: DelegationState, caller: Caller): InboxRecord[] {
  return pendingOf(state, caller.journalKey, caller.turnId);
}

/** The still-pending inbox messages bound to one conversation key and turn. */
function pendingOf(state: DelegationState, journalKey: string, turnId: string): InboxRecord[] {
  const candidates = [...state.inbox.values()].filter(message => message.targetKey === journalKey && message.targetTurn === turnId);
  if (!candidates.length) return [];
  const records = state.port.pathRecords();
  return candidates.flatMap(({ messageId }) => {
    const value = records.get(inboxKey(messageId));
    return isJsonObject(value) && value.delivery === 'pending' && value.targetTurn === turnId && value.targetKey === journalKey ? [value as InboxRecord] : [];
  });
}

/** One frozen message's live sources and the receiver's current read of them.

    `true` allows the delivery, `false` is a decided refusal, and anything
    else is an unavailable decision that is never read as a refusal. An empty
    source list skips the source-only question. Each original resource still
    requires its own current read. */
function sourceRead(state: DelegationState, message: InboxRecord): { sources: readonly string[]; allowed: boolean | null } {
  const sources = checkedSources(message.sources);
  const records = message.producers === undefined && message.handoff === undefined ? undefined : state.port.pathRecords();
  const originals = records === undefined ? [] : inboxProducers(records, message);
  const allowed = sources.length === 0 || state.port.sourceDecision(sources);
  return { sources, allowed: allowed === true && records !== undefined ? producerRead(state, records, originals) : allowed };
}

export function qualifyDelivery(state: DelegationState, caller: Caller): void {
  caller.qualify?.();
  if (state.closing || !caller.live() || caller.signal?.aborted || state.port.inputSettled(caller.requestId)) throw new ServiceError('cancelled');
  if (expired(caller.deadlineAt)) throw new ServiceError('deadline');
}

function resourcePrepared(state: DelegationState, call: CallRecord): unknown {
  if (call.status === 'backgrounded' && call.schedule === undefined) return backgroundOriginPrepared(artifactsDirOf(state.port.journalPath), call);
  const saved = call.prepared;
  if (!isJsonObject(saved) || Object.keys(saved).length !== 2 || !('preparedRef' in saved) || !('bytes' in saved)) return saved;
  if (typeof saved.preparedRef !== 'string' || typeof saved.bytes !== 'number' || !Number.isSafeInteger(saved.bytes) || saved.bytes < 0) throw corrupt();
  return evidenceValue(artifactsDirOf(state.port.journalPath), { artifactRef: saved.preparedRef, bytes: saved.bytes });
}

function producerRead(state: DelegationState, records: Records, originals: readonly LocatedProducer[]): boolean | null {
  for (const producer of originals) {
    const { call, locator } = producer;
    const allowed = state.port.toolDecision('read', { name: call.name, arguments: resourcePrepared(state, call) }, locator.sources);
    if (allowed !== true) return allowed;
    for (const origin of producerBackgroundOrigins(records, producer)) {
      const sources = backgroundOriginSources(origin);
      const decision = state.port.toolDecision('read', { name: origin.name, arguments: resourcePrepared(state, origin) }, sources);
      if (decision !== true) return decision;
    }
  }
  return true;
}

/** Claim this boundary's accepted messages, one current read each.

    The pending set resolved here is appended as internal user entries and
    marked consumed in one commit, so a crash before it leaves the messages
    pending for the next claim and a crash after it never re-appends them.
    An entry that is not readable now — or whose decision is unavailable — is
    not consumed: it stays pending for the next boundary, so the frozen
    request never gains material the receiver may not read. */
export function consume(state: DelegationState, caller: Caller): boolean {
  caller.qualify?.();
  const accepted: { message: InboxRecord; sources: readonly string[] }[] = [];
  for (const message of pendingFor(state, caller)) {
    const read = sourceRead(state, message);
    if (read.allowed !== true) {
      if (message.producers?.length || message.handoff) {
        qualifyDelivery(state, caller);
        if (read.allowed === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(caller.conversationId));
        throw new ServiceError('authorization-unavailable');
      }
      continue;
    }
    accepted.push({ message, sources: read.sources });
  }
  if (accepted.length === 0) return false;
  const base = caller.history().length;
  const batch = claim(
    accepted.map(({ message }) => ({ id: inboxKey(message.messageId), value: { ...message, delivery: 'consumed' } })),
    accepted.map(({ message, sources }, at) => messageChange(internalEntry(message, caller, base + at, sources), caller.scope)),
  );
  qualifyDelivery(state, caller);
  state.commit(batch);
  return true;
}

/** Stage the explicit discard of a closing conversation's pending messages. */
export function discardPending(state: DelegationState, batch: Change[], journalKey: string): void {
  for (const message of state.inbox.values()) {
    if (message.targetKey === journalKey && message.delivery === 'pending') {
      batch.push({ id: inboxKey(message.messageId), value: { ...message, delivery: 'discarded' } });
    }
  }
}

/** Stage the explicit discard of one closed turn's pending messages.

    A turn that reached a terminal can never deliver what it accepted: the
    entries are marked unprocessed in that terminal's own batch instead of
    outliving it as pending work no later boundary may claim. */
export function discardClosedTurn(state: DelegationState, batch: Change[], target: { readonly journalKey: string; readonly turnId: string }): void {
  for (const message of pendingOf(state, target.journalKey, target.turnId)) {
    batch.push({ id: inboxKey(message.messageId), value: { ...message, delivery: 'discarded' } });
  }
}

/** The target's committed history up to its last fully paired boundary. */
export function closedHistory(messages: readonly ConversationMessage[]): ConversationMessage[] {
  const open = new Set<string>();
  let closed = 0;
  for (const [index, message] of messages.entries()) {
    if (message.role === 'assistant') {
      for (const call of message.toolCalls ?? []) open.add(call.callRef);
    } else if (message.role === 'tool') {
      open.delete(message.callRef ?? '');
    }
    if (open.size === 0) closed = index + 1;
  }
  return messages.slice(0, closed);
}

/** The committed records one material closure resolves against.

    `recordsAt` is the same journal as of one earlier committed seq, used to
    rebuild an ask's target snapshot. It is absent when the caller already
    holds that fixed map. */
export type MaterialScope = {
  readonly records: ReadonlyMap<string, unknown>;
  recordsAt?(untilCommit: number, branchId?: string, head?: string): ReadonlyMap<string, unknown>;
  conversationKey?: string;
  producers?: Map<string, MessageProducer>;
  /** Current read of one recall candidate while a relay closure is assembled. */
  readCandidate?(message: ConversationMessage, call: CallRecord | undefined): void;
};

/** The sources one tool name froze into the session's creation record.

    A call record written before `sources` existed kept the declaration in
    effect when it ran, and that declaration lives in the journal's `session`
    record — not in the deployment's current tool face. An undeclared name
    cannot prove the original authorization, so it never becomes an empty
    set. */
function declaredSources(scope: MaterialScope, name: unknown): readonly string[] {
  if (typeof name !== 'string') throw corrupt();
  const sources = toolSources(scope.records, name);
  if (sources === undefined) throw new ServiceError('authorization-unavailable', 503);
  return sources;
}

/** The inline prepared snapshot of one call; a referenced one stays unread. */
function inlinePrepared(call: CallRecord): unknown {
  const value = call.prepared;
  if (isJsonObject(value) && Object.keys(value).length === 2 && 'preparedRef' in value && 'bytes' in value) return undefined;
  return value;
}

/** The first original producer of one artifactRef, in message order.

    A call may expose the reference through its raw arguments, prepared
    snapshot or evidence, exactly as `read_artifact` ownership is decided at
    dispatch. Only messages of the same fixed history take part. */
function ownedProducer(reference: string, messages: readonly ConversationMessage[], records: ReadonlyMap<string, unknown>, reader: string): CallRecord | undefined {
  for (const message of messages) {
    const items: readonly (ToolCallEntry | ConversationMessage)[] =
      message.role === 'assistant' ? message.toolCalls ?? [] : message.role === 'tool' ? [message] : [];
    for (const item of items) {
      const ref = item.callRef;
      if (typeof ref !== 'string' || ref === reader) continue;
      const candidate = records.get(`call:${ref}`);
      // A declaration can be awaiting its first call record.
      if (candidate === undefined) continue;
      if (!isJsonObject(candidate) || candidate.callRef !== ref || candidate.turnId !== message.turnId || candidate.name !== item.name) throw corrupt();
      if (ownedRefs(candidate).includes(reference)) return candidate as unknown as CallRecord;
    }
  }
  return undefined;
}

/** Whether one conversation_message call was dispatched in ask mode. */
function isAsk(call: CallRecord): boolean {
  const prepared = inlinePrepared(call);
  return isJsonObject(prepared) && prepared.mode === 'ask';
}

/** The adopted ask sampled by one scheduled call, even when its ACK came first. */
export function scheduledAskRequest(records: ReadonlyMap<string, unknown>, call: CallRecord): Record<string, unknown> {
  const ref = call.schedule?.askRequestRef;
  const request = ref === undefined ? undefined : records.get(`request:${ref}`);
  const batch = call.schedule === undefined ? undefined : records.get(`request:${call.schedule.batchRef}`);
  if (call.name !== 'conversation_message' || call.status !== 'succeeded' || !isJsonObject(request)
    || request.purpose !== 'ask' || !isJsonObject(request.result) || request.result.stop !== 'stop'
    || !isJsonObject(request.owner) || !isJsonObject(request.historySource)
    || !isJsonObject(batch) || !isDeepStrictEqual(batch.owner, request.owner)
    || request.owner.submissionId !== call.requestId || request.owner.turnId !== call.turnId
    || typeof request.owner.conversationKey !== 'string' || typeof request.historySource.conversationKey !== 'string'
    || request.owner.conversationKey === request.historySource.conversationKey) throw corrupt();
  const key = request.historySource.conversationKey;
  const target = records.get(key);
  const opening = records.get(`input:${call.requestId}`);
  if (!isJsonObject(target) || target.conversationId !== request.historySource.conversationId) throw corrupt();
  const targetTurn = key === CONVERSATION_KEY && isJsonObject(opening) ? opening.turnId : target.turnId;
  if (typeof targetTurn !== 'string' || treeRoot(records, key, targetTurn, call.requestId)
    !== treeRoot(records, request.owner.conversationKey, call.turnId, call.requestId)) throw corrupt();
  return request;
}

/** One serial ask's frozen request, located in its original dispatch window.

    A serial ask commits its request before its own receipt, and the previous
    sibling receipt or this batch's assistant declaration starts the window —
    message positions, not call-record insertion positions, bound it, because
    the batch's admitted running marker precedes the request. A request whose
    window holds more than one ask answer is ambiguous and proves nothing. */
function askRequest(records: ReadonlyMap<string, unknown>, messages: readonly ConversationMessage[], call: CallRecord): Record<string, unknown> | undefined {
  if (call.schedule !== undefined) return call.schedule.askRequestRef === undefined ? undefined : scheduledAskRequest(records, call);
  const declarations = messages.filter(message => (message.toolCalls ?? []).some(entry => entry.callRef === call.callRef));
  const receipts = messages.filter(message => message.role === 'tool' && message.callRef === call.callRef);
  if (declarations.length !== 1 || receipts.length !== 1) return undefined;
  const declaration = declarations[0];
  const entries = declaration.toolCalls ?? [];
  const at = entries.findIndex(entry => entry.callRef === call.callRef);
  const previous = at <= 0 ? declaration : messages.find(message => message.role === 'tool' && message.callRef === entries[at - 1]?.callRef);
  if (previous === undefined) return undefined;
  let inside = false;
  let ended = false;
  const candidates: Record<string, unknown>[] = [];
  for (const [id, value] of records) {
    if (value === previous) {
      inside = true;
      continue;
    }
    if (value === receipts[0]) {
      ended = true;
      break;
    }
    if (!inside || !id.startsWith('request:')) continue;
    if (!isJsonObject(value) || value.purpose !== 'ask' || !isJsonObject(value.owner)) continue;
    if (value.owner.turnId !== call.turnId || value.owner.submissionId !== call.requestId) continue;
    candidates.push(value);
  }
  return !inside || !ended || candidates.length !== 1 ? undefined : candidates[0];
}

/** One conversation's committed messages from one fixed records map. */
function conversationMessages(records: ReadonlyMap<string, unknown>, key: string): ConversationMessage[] {
  const conversation = records.get(key);
  if (!isJsonObject(conversation) || typeof conversation.conversationId !== 'string' || conversation.conversationId === '') throw corrupt();
  const scope = key === CONVERSATION_KEY ? undefined : conversation.conversationId;
  const messages: ConversationMessage[] = [];
  for (const [id, value] of records) {
    if (!id.startsWith('message:')) continue;
    const rest = id.slice('message:'.length);
    const suffix = scope === undefined ? rest : rest.startsWith(`${scope}:`) ? rest.slice(scope.length + 1) : '';
    if (!/^\d+$/.test(suffix)) continue;
    const message = parseMessage(value);
    if (message.index !== Number(suffix)) throw corrupt();
    messages.push(message);
  }
  messages.sort((left, right) => left.index - right.index);
  return messages;
}

type Records = ReadonlyMap<string, unknown>;
type LocatedProducer = { locator: MessageProducer; call: CallRecord };

function producerBackgroundOrigins(records: Records, { locator, call }: LocatedProducer): readonly CallRecord[] {
  if (call.backgroundOriginRefs === undefined) return [];
  return backgroundOrigins(records, conversationMessages(records, locator.conversationKey), call);
}

export function resumableHandoff(state: DelegationState, caller: Caller): boolean {
  const records = state.port.pathRecords();
  const messages = conversationMessages(records, caller.journalKey).filter(message => message.turnId === caller.turnId);
  if (closedHistory(messages).length !== messages.length) return false;
  if (pendingFor(state, caller).some(message => message.handoff !== undefined)) return true;
  const last = messages.at(-1);
  if (!last) return false;
  if (last.handoff) return consumedProducers(records, last, caller.conversationId).length > 0;
  if (last.name !== 'read_artifact' || !last.callRef || last.isError) return false;
  const page = parseCall(last.callRef, records.get(`call:${last.callRef}`));
  if (!isJsonObject(page.prepared) || typeof page.prepared.artifactRef !== 'string') return false;
  return handoffOwner(records, messages, caller.conversationId, caller.requestId, page.prepared.artifactRef)?.call.callRef === page.producerCallRef && page.producerCallRef !== undefined;
}

function conversationKey(records: Records, id: string): string {
  if (id === 'main') return CONVERSATION_KEY;
  for (const [key, value] of records) {
    if (key.startsWith('conversation:') && isJsonObject(value) && value.conversationId === id && value.key === key) return key;
  }
  throw corrupt();
}

/** Frozen input and parent path, independent of a child's later terminal status. */
function treeRoot(records: Records, key: string, turn: string, input: string): string {
  const visited = new Set<string>();
  while (key.startsWith('conversation:child:')) {
    const child = records.get(key);
    if (visited.has(key) || !isJsonObject(child) || child.key !== key || child.turnId !== turn || child.requestId !== input || !isJsonObject(child.parent)) throw corrupt();
    visited.add(key);
    const parent = records.get(String(child.parent.conversationKey));
    if (!isJsonObject(parent) || parent.conversationId !== child.parent.conversationId || typeof child.parent.turnId !== 'string') throw corrupt();
    key = String(child.parent.conversationKey);
    turn = child.parent.turnId;
  }
  if (key === CONVERSATION_KEY) {
    const admitted = records.get(`input:${input}`);
    if (!isJsonObject(admitted) || admitted.turnId !== turn) throw corrupt();
  } else {
    const root = records.get(key);
    if (!key.startsWith('conversation:investigation:') || !isJsonObject(root) || root.key !== key || root.turnId !== turn) throw corrupt();
    const opening = records.get(`message:${root.conversationId}:1`);
    if (!isJsonObject(opening) || opening.requestId !== input || opening.turnId !== turn) throw corrupt();
  }
  return JSON.stringify([input, key, turn]);
}

function pairedCall(records: Records, key: string, ref: string): CallRecord {
  const call = parseCall(ref, records.get(`call:${ref}`));
  const history = conversationMessages(records, key);
  const declarations = history.filter(message => message.toolCalls?.some(item => item.callRef === ref && item.name === call.name));
  const receipts = history.filter(message => message.role === 'tool' && message.callRef === ref && message.name === call.name);
  const ack = call.schedule?.ack;
  const isError = ack === undefined && call.status !== 'succeeded' && call.status !== 'backgrounded';
  if ((call.status === 'running' && ack === undefined) || declarations.length !== 1 || receipts.length !== 1 || declarations[0].index >= receipts[0].index
    || [declarations[0], receipts[0]].some(message => message.turnId !== call.turnId || message.requestId !== call.requestId)
    || receipts[0].isError !== isError) throw corrupt();
  return call;
}

function binding(records: Records, locator: MessageProducer, call: CallRecord): ArtifactHandoff {
  const c = call.continuation;
  const session = records.get('session');
  if (!isJsonObject(session) || typeof session.sessionId !== 'string' || !c || c.p1 !== producerRef(session.sessionId, call.callRef, c.kind)) throw corrupt();
  if (!isCallResultProducer(call) || c === undefined || (c.kind === 'evidence' && (!call.evidence || !('artifactRef' in call.evidence)
    || call.evidence.artifactRef !== c.digest || call.evidence.bytes !== c.bytes))) throw corrupt();
  return { artifactRef: c.p1, producerCallRef: call.callRef, conversationKey: locator.conversationKey, conversationId: locator.conversationId, kind: c.kind, bytes: c.bytes, digest: c.digest };
}

function locate(records: Records, key: string, call: CallRecord): MessageProducer {
  const owner = records.get(key);
  if (!isJsonObject(owner) || typeof owner.conversationId !== 'string') throw corrupt();
  const sources = call.status === 'backgrounded' ? backgroundOriginSources(call) : callSources(call) ?? declaredSources({ records }, call.name);
  return { callRef: call.callRef, conversationKey: key, conversationId: owner.conversationId, sources };
}

/** Validate the frozen send and all producer identities against one selected path, without material I/O. */
export function inboxProducers(records: Records, inbox: InboxRecord): LocatedProducer[] {
  if (inbox.producers === undefined && inbox.handoff === undefined) return [];
  if (!Array.isArray(inbox.producers) || !Array.isArray(inbox.sources)) throw corrupt();
  const senderKey = conversationKey(records, inbox.senderConversationId);
  const send = pairedCall(records, senderKey, inbox.messageId);
  const args = send.prepared;
  const target = records.get(inbox.targetKey);
  if (send.name !== 'conversation_message' || send.status !== 'succeeded' || !isJsonObject(args) || !isJsonObject(target)) throw corrupt();
  const expected = { mode: 'send', conversationId: target.conversationId, content: inbox.content,
    ...(inbox.handoff === undefined ? {} : { artifactRef: inbox.handoff?.artifactRef }) };
  if ('preparedRef' in args) {
    const text = serialize(expected);
    if (!isDeepStrictEqual(args, { preparedRef: digestOf(text), bytes: Buffer.byteLength(text) })) throw corrupt();
  } else if (!isDeepStrictEqual(args, expected)) throw corrupt();
  const sources = checkedSources(inbox.sources);
  const accepted = { messageId: inbox.messageId, accepted: true, ...(inbox.handoff ? { artifactRef: inbox.handoff.artifactRef } : {}) };
  const receipt = conversationMessages(records, senderKey).find(message => message.role === 'tool' && message.callRef === send.callRef);
  const content = send.schedule?.ack === undefined ? receipt?.content : send.schedule.content;
  if (!isDeepStrictEqual(send.evidence, { value: accepted }) || content !== JSON.stringify(accepted)) throw corrupt();
  const root = treeRoot(records, senderKey, send.turnId, send.requestId);
  if (treeRoot(records, inbox.targetKey, inbox.targetTurn, send.requestId) !== root) throw corrupt();
  const located = new Map<string, LocatedProducer>();
  for (const item of inbox.producers) {
    if (!isJsonObject(item) || typeof item.callRef !== 'string' || typeof item.conversationKey !== 'string' || located.has(item.callRef)) throw corrupt();
    const call = pairedCall(records, item.conversationKey, item.callRef);
    const locator = locate(records, item.conversationKey, call);
    if (!isDeepStrictEqual(item, locator) || locator.sources.some(source => !sources.includes(source)) || treeRoot(records, item.conversationKey, call.turnId, call.requestId) !== root) throw corrupt();
    located.set(call.callRef, { locator, call });
  }
  if (inbox.handoff !== undefined) {
    const original = located.get(inbox.handoff?.producerCallRef);
    if (!original || !isDeepStrictEqual(inbox.handoff, binding(records, original.locator, original.call))) throw corrupt();
  }
  return [...located.values()];
}

/** Only a consumed internal entry and its matching inbox on this snapshot confer lineage. */
export function consumedProducers(records: Records, message: ConversationMessage, cid: string): LocatedProducer[] {
  if (message.producers === undefined && message.handoff === undefined && message.inboxId === undefined) return [];
  if (message.role !== 'user' || typeof message.inboxId !== 'string') throw corrupt();
  const value = records.get(inboxKey(message.inboxId));
  if (!isJsonObject(value) || value.delivery !== 'consumed' || value.messageId !== message.inboxId || value.targetKey !== conversationKey(records, cid)
    || value.targetTurn !== message.turnId || !Array.isArray(value.producers) || !isDeepStrictEqual(value.producers, message.producers)
    || !isDeepStrictEqual(value.handoff, message.handoff) || !isDeepStrictEqual(value.sources, message.sources ?? [])) throw corrupt();
  const inbox = value as InboxRecord;
  const entryKey = messageChange(message, cid === 'main' ? undefined : cid).id;
  if (!isDeepStrictEqual(records.get(entryKey), message) || message.content !== internalText(inbox) || message.requestId !== parseCall(inbox.messageId, records.get(`call:${inbox.messageId}`)).requestId) throw corrupt();
  return inboxProducers(records, inbox);
}

export type ReceivedArtifact = { readonly call: CallRecord; readonly backgroundOrigins: readonly CallRecord[] };

export function receivedArtifact(state: DelegationState, caller: Caller, reference: string): ReceivedArtifact | undefined {
  const records = state.port.pathRecords();
  const messages = conversationMessages(records, caller.journalKey);
  const owner = handoffOwner(records, messages, caller.conversationId, caller.requestId, reference);
  if (owner === undefined) return undefined;
  return { call: owner.call, backgroundOrigins: producerBackgroundOrigins(records, owner) };
}

export function handoffOwner(records: Records, messages: readonly ConversationMessage[], cid: string, input: string, reference: string): LocatedProducer | undefined {
  let owner: LocatedProducer | undefined;
  for (const message of messages) {
    if (message.requestId !== input || message.handoff?.artifactRef !== reference) continue;
    const located = consumedProducers(records, message, cid).find(item => item.call.callRef === message.handoff!.producerCallRef);
    if (!located || (owner && owner.call.callRef !== located.call.callRef)) throw corrupt();
    owner = located;
  }
  return owner;
}

/** A cross-conversation page can only follow a handoff consumed before its own declaration. */
export function pageHandoff(records: Records, messages: readonly ConversationMessage[], page: CallRecord, reference: string, expectedConversation?: string): LocatedProducer {
  const at = messages.findIndex(message => message.toolCalls?.some(entry => entry.callRef === page.callRef));
  const prior = messages.slice(0, at).find(message => message.requestId === page.requestId && message.handoff?.artifactRef === reference);
  const inbox = records.get(inboxKey(prior?.inboxId ?? ''));
  const target = isJsonObject(inbox) ? records.get(String(inbox.targetKey)) : undefined;
  if (at < 0 || !isJsonObject(target) || typeof target.conversationId !== 'string' || (expectedConversation !== undefined && target.conversationId !== expectedConversation)) throw corrupt();
  const original = handoffOwner(records, messages.slice(0, at), target.conversationId, page.requestId, reference);
  if (!original || original.call.callRef !== page.producerCallRef || !isDeepStrictEqual(page.sources, original.locator.sources)) throw corrupt();
  return original;
}

/** The target material one ask read, reconstructed from its frozen request.

    An ask answers from the target's closed history, so its material closure
    is the target conversation's tool receipts frozen in that request plus
    the internal messages it had consumed. `historyUntilCommit` fixes that
    preparation: restoring the target at that commit and applying the
    request's own projected messages through `sourceMessages` recovers the
    exact originals, including a range an adopted compaction covers. Without
    the frozen identity the closure is unprovable and must not be read as
    empty; each receipt resolves through its own call record, so a later
    tool-face refresh cannot re-narrow it. */
function askTargetSources(scope: MaterialScope, request: Record<string, unknown>, seen: Set<string>): readonly string[] {
  const source = request.historySource;
  if (!isJsonObject(source)) throw new ServiceError('authorization-unavailable', 503);
  const key = source.conversationKey;
  const upper = source.untilCommit;
  const cid = source.conversationId;
  if (typeof key !== 'string' || key === '' || !Number.isSafeInteger(upper) || (upper as number) < 1
    || request.historyUntilCommit !== upper || typeof cid !== 'string' || cid === '') throw corrupt();
  const frozen = request.messages;
  const instruction = Array.isArray(frozen) ? frozen[frozen.length - 2] : undefined;
  const question = Array.isArray(frozen) ? frozen[frozen.length - 1] : undefined;
  if (!Array.isArray(frozen) || frozen.length < 3
    || !isJsonObject(instruction) || instruction.role !== 'system' || instruction.content !== ASK_INSTRUCTION
    || !isJsonObject(question) || question.role !== 'user') throw corrupt();
  const records = scope.recordsAt?.(upper as number, typeof source.branchId === 'string' ? source.branchId : undefined,
    typeof source.head === 'string' ? source.head : undefined) ?? scope.records;
  const conversation = records.get(key);
  if (!isJsonObject(conversation) || (key !== CONVERSATION_KEY && conversation.key !== key) || conversation.conversationId !== cid) throw corrupt();
  const target = closedHistory(conversationMessages(records, key));
  const selected = sourceMessages(records, target, frozen.slice(0, -2) as ModelMessage[], cid);
  return uniqueSources([...materialSources({ ...scope, records, conversationKey: key }, selected, target, seen), ...relayedSources(selected)]);
}

/** Whether this conversation committed `call` on the selected path. */
function sameConversationCall(messages: readonly ConversationMessage[], call: CallRecord): boolean {
  for (const message of messages) {
    if (message.turnId !== call.turnId) continue;
    if (message.role === 'tool' && message.callRef === call.callRef && message.name === call.name) return true;
    if (message.toolCalls?.some(entry => entry.callRef === call.callRef && entry.name === call.name)) return true;
  }
  return false;
}

/** The persisted producer of one succeeded `read_artifact` page.

    A page names a distinct succeeded local call or the original call of a
    same-tree handoff consumed before the page. Legacy bare digests without
    a locator resolve to their earliest local owner. */
function succeededPageProducer(
  records: ReadonlyMap<string, unknown>,
  fullMessages: readonly ConversationMessage[],
  page: CallRecord,
  artifactRef: string,
): CallRecord {
  const locator = page.producerCallRef;
  if (locator === undefined) {
    if (CONTINUATION_REF.test(artifactRef)) throw corrupt();
    const owner = ownedProducer(artifactRef, fullMessages, records, page.callRef);
    if (owner === undefined) throw corrupt();
    return owner;
  }
  if (locator === page.callRef) throw corrupt();
  const saved = records.get(`call:${locator}`);
  if (saved === undefined) throw corrupt();
  const producer = parseCall(locator, saved);
  if (!isCallResultProducer(producer)) throw corrupt();
  if (!sameConversationCall(fullMessages, producer)) return pageHandoff(records, fullMessages, page, artifactRef).call;
  if (CONTINUATION_REF.test(artifactRef) && producer.continuation?.p1 !== artifactRef) throw corrupt();
  return producer;
}

/** The frozen source set of one ask request whose result was saved.

    A request that never reached a result has no answer material to relay, so
    its sender-side sources do not enter a later send closure. A succeeded ask
    without its committed request/result is damage: returning an empty set
    there would silently wash the material the answer relays. A call record
    from before `sources` existed has no saved target closure of its own, so
    the target material the frozen request read is added here. */
function askSources(scope: MaterialScope, messages: readonly ConversationMessage[], call: CallRecord, seen: Set<string>): readonly string[] {
  const request = askRequest(scope.records, messages, call);
  if (request === undefined || !Object.hasOwn(request, 'result')) {
    if (isAsk(call) && call.status === 'succeeded') throw corrupt();
    return [];
  }
  const sources = [...checkedSources(request.sources)];
  if (callSources(call) === undefined || scope.producers !== undefined) sources.push(...askTargetSources(scope, request, seen));
  return uniqueSources(sources);
}

/** The material sources one committed call's result depends on.

    A saved `sources` list is the dispatch-time fact and wins. A record from
    before that field existed keeps its original meaning: a `read_artifact`
    follows its unified producer locator (`producerCallRef` / strict `p1.` /
    legacy earliest owner), an ask takes its frozen request sources plus the
    target material it read, and an ordinary call takes the declaration the
    session froze at creation. No current declaration can re-narrow a recorded
    set. */
function callMaterial(scope: MaterialScope, call: CallRecord, fullMessages: readonly ConversationMessage[], seen: Set<string>): readonly string[] {
  const ref = call.callRef;
  if (typeof ref !== 'string' || seen.has(ref)) return [];
  seen.add(ref);
  const frozen = callSources(call);
  if (call.name === 'recall' && call.recallRequestRef !== undefined) {
    return uniqueSources([...(frozen ?? []), ...recallClosureSources(scope, call, fullMessages, seen)]);
  }
  if (call.name === 'read_artifact') {
    if (call.status === 'succeeded') {
      const checked = parseCall(ref, call);
      const prepared = inlinePrepared(checked);
      const reference = isJsonObject(prepared) && typeof prepared.artifactRef === 'string' && prepared.artifactRef !== ''
        ? prepared.artifactRef
        : undefined;
      if (reference === undefined) throw corrupt();
      const producer = succeededPageProducer(scope.records, fullMessages, checked, reference);
      if (scope.producers && scope.conversationKey) {
        const locator = sameConversationCall(fullMessages, producer) ? locate(scope.records, scope.conversationKey, producer)
          : pageHandoff(scope.records, fullMessages, checked, reference).locator;
        scope.producers.set(locator.callRef, locator);
      }
      if (frozen !== undefined) return frozen;
      return callMaterial(scope, producer, fullMessages, seen);
    }
    if (frozen === undefined) {
      const prepared = inlinePrepared(call);
      const reference = isJsonObject(prepared) && typeof prepared.artifactRef === 'string' ? prepared.artifactRef : undefined;
      if (reference !== undefined && reference !== '') {
        const producer = ownedProducer(reference, fullMessages, scope.records, ref);
        if (producer !== undefined) return callMaterial(scope, producer, fullMessages, seen);
      }
      return declaredSources(scope, call.name);
    }
    return frozen;
  }
  if (call.name === 'conversation_message') {
    return uniqueSources([...(frozen ?? []), ...askSources(scope, fullMessages, call, seen)]);
  }
  if (scope.producers && scope.conversationKey && call.prepared != null && !['conversation_create', 'conversation_cancel', 'conversation_observe'].includes(call.name)) {
    scope.producers.set(call.callRef, locate(scope.records, scope.conversationKey, call));
  }
  if (call.backgroundOriginRefs !== undefined) {
    const origins = backgroundOrigins(scope.records, fullMessages, call);
    return uniqueSources([...(frozen ?? declaredSources(scope, call.name)), ...origins.flatMap(backgroundOriginSources)]);
  }
  if (call.status === 'backgrounded') return backgroundOriginSources(call);
  if (frozen !== undefined) return frozen;
  return declaredSources(scope, call.name);
}

/** Sources of every candidate a synthesized recall receipt actually used.

    The receipt's own source list is not that closure. Assistant candidates
    contribute the request that produced them; tool candidates contribute the
    sources their own call already froze. `readCandidate` rechecks the current
    read before those names are relayed. */
function recallClosureSources(scope: MaterialScope, call: CallRecord, fullMessages: readonly ConversationMessage[], seen: Set<string>): readonly string[] {
  if (call.recallRequestRef === undefined) return [];
  const candidates = recallCandidateMessages(scope.records, fullMessages, call.callRef, call.recallRequestRef);
  const sources: string[] = [];
  for (const message of candidates) {
    if (message.role === 'tool' && message.callRef !== undefined) {
      const saved = scope.records.get(`call:${message.callRef}`);
      if (!isJsonObject(saved)) throw corrupt();
      const nested = parseCall(message.callRef, saved);
      scope.readCandidate?.(message, nested);
      sources.push(...callMaterial(scope, nested, fullMessages, seen));
      continue;
    }
    if (message.role !== 'assistant' || message.responseRef === undefined) continue;
    const request = scope.records.get(`request:${message.responseRef}`);
    if (!isJsonObject(request)) throw corrupt();
    scope.readCandidate?.(message, undefined);
    sources.push(...checkedSources(request.sources));
    if (scope.producers) materialSources(scope, fullMessages.filter(item => item.index < message.index), fullMessages, seen);
  }
  return sources;
}

/** Re-read one recall candidate before its sources are frozen onto a relay. */
function authorizeRelayCandidate(state: DelegationState, conversationId: string, message: ConversationMessage, call: CallRecord | undefined): void {
  if (call !== undefined) {
    const prepared = resourcePrepared(state, call);
    if (prepared === undefined || prepared === null) throw new ServiceError('authorization-unavailable');
    const sources = call.status === 'backgrounded' ? backgroundOriginSources(call) : callSources(call) ?? [];
    const decision = state.port.toolDecision('read', { name: call.name, arguments: prepared }, sources);
    if (decision === true) return;
    if (decision === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
    throw new ServiceError('authorization-unavailable');
  }
  if (message.responseRef === undefined) return;
  const request = state.port.records.get(`request:${message.responseRef}`);
  if (!isJsonObject(request)) throw corrupt();
  const sources = checkedSources(request.sources);
  if (sources.length === 0) return;
  const decision = state.port.sourceDecision(sources);
  if (decision === true) return;
  if (decision === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
  throw new ServiceError('authorization-unavailable');
}

/** The material sources one tool receipt's result depends on. */
export function receiptSources(scope: MaterialScope, messages: readonly ConversationMessage[], message: ConversationMessage, seen: Set<string> = new Set<string>()): readonly string[] {
  const ref = message.callRef;
  const call = typeof ref === 'string' ? scope.records.get(`call:${ref}`) : undefined;
  if (!isJsonObject(call)) return declaredSources(scope, message.name);
  return callMaterial(scope, call as unknown as CallRecord, messages, seen);
}

/** Every tool receipt's and disclosed assistant reply's material sources, in message order. */
export function materialSources(scope: MaterialScope, selectedMessages: readonly ConversationMessage[], fullMessages: readonly ConversationMessage[] = selectedMessages, seen = new Set<string>()): readonly string[] {
  const sources: string[] = [];
  for (const message of selectedMessages) {
    if (scope.producers && scope.conversationKey && message.role === 'user') {
      const owner = scope.records.get(scope.conversationKey);
      if (!isJsonObject(owner) || typeof owner.conversationId !== 'string') throw corrupt();
      for (const { locator } of consumedProducers(scope.records, message, owner.conversationId)) scope.producers.set(locator.callRef, locator);
    }
    if (message.role === 'tool') {
      sources.push(...receiptSources(scope, fullMessages, message, seen));
      continue;
    }
    if (message.role === 'assistant' && typeof message.responseRef === 'string') {
      const request = scope.records.get(`request:${message.responseRef}`);
      if (isJsonObject(request) && request.catalogSkills !== undefined) {
        sources.push(...checkedSources(request.catalogSkills));
      }
    }
  }
  return sources;
}

/** The material one send freezes for its receiver.

    Touched tools are every tool receipt this conversation already committed:
    the sender's own history is its current context, and no receipt is dropped
    because a different turn committed it. Each receipt keeps the sources it
    froze at dispatch, so an ask answer carries the target material it read
    and a `read_artifact` receipt carries its producer's sources. Relayed
    sources arrived through messages this conversation consumed, and the
    `skill:` sources were selected by the same input. No parent or sibling
    history is aggregated. */
function sentMaterial(state: DelegationState, caller: Caller, records: Records, messages: readonly ConversationMessage[], readCandidate: MaterialScope['readCandidate']) {
  const producers = new Map<string, MessageProducer>();
  const scope: MaterialScope = {
    records, producers, conversationKey: caller.journalKey,
    recordsAt: (untilCommit, branchId, head) => state.port.readRecords(untilCommit, branchId, head),
    readCandidate,
  };
  const sources = uniqueSources([
    ...materialSources(scope, messages),
    ...relayedSources(messages),
    ...(skillSources(state.port.selectionFor(caller.requestId).record) ?? []),
  ]);
  return { sources, producers: [...producers.values()] };
}

/** The limited diagnostic of a refused material read; never its body. */
function materialDetails(conversationId: string): Record<string, unknown> {
  const details: Record<string, unknown> = { constraint: 'material-read' };
  if (conversationId !== '') details.conversationId = conversationId;
  return details;
}

/** Delivered material keeps its read authorization at delivery time.

    A decided refusal stays on this coordination call as conversation-forbidden
    plus a material-read constraint. This check has no source call, so it does
    not name one; an unknown decision still propagates unchanged. */
export function requireMaterialRead(state: DelegationState, conversationId: string): void {
  try {
    state.port.check('read');
  } catch (error) {
    if (error instanceof ServiceError && error.code === 'authorization-unavailable') throw error;
    throw new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
  }
}

/** The receiver's current read of the material one message froze.

    A decided refusal stays on this coordination call as conversation-forbidden
    plus a material-read constraint; an unknown decision still propagates
    unchanged, and an empty set never asks the host. The check names sources
    only, so the tool that produced them need not be executable by the
    receiver. */
function requireSourceRead(state: DelegationState, conversationId: string, sources: readonly string[]): void {
  if (sources.length === 0) return;
  const allowed = state.port.sourceDecision(sources);
  if (allowed === true) return;
  if (allowed === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
  throw new ServiceError('authorization-unavailable');
}

/** The current reads of one turn's pending messages, by what they allow.

    Each entry was checked exactly once against the receiver's current read of
    the sources it froze at admission. `consumable` still defers the
    completion so the next boundary claims it. The other two abandon the
    candidate without consuming anything: `refused` is this turn's failure,
    while `unconfirmed` is a blocked checkpoint that keeps the message and its
    recovery position. */
export type CompletionGate = {
  readonly consumable: readonly InboxRecord[];
  readonly refused: readonly InboxRecord[];
  readonly unconfirmed: readonly InboxRecord[];
  readonly consumedAllowed?: boolean | null;
};

/** The pending messages this turn may still deliver at its next boundary.

    This is the wait's mail criterion: only a message whose frozen sources the
    receiver may read now can end an observe(wait), and the next boundary is
    what claims it exactly once. */
export function consumablePending(state: DelegationState, caller: Caller): readonly InboxRecord[] {
  return pendingFor(state, caller).filter(message => sourceRead(state, message).allowed === true);
}

/** Judge one turn's pending messages by what its completion can still do. */
export function completionGate(state: DelegationState, caller: Caller): CompletionGate {
  const consumable: InboxRecord[] = [];
  const refused: InboxRecord[] = [];
  const unconfirmed: InboxRecord[] = [];
  for (const message of pendingFor(state, caller)) {
    const read = sourceRead(state, message);
    if (read.allowed === true) consumable.push(message);
    else if (read.allowed === false) refused.push(message);
    else unconfirmed.push(message);
  }
  return { consumable, refused, unconfirmed, consumedAllowed: consumedRead(state, caller) };
}

/** Concrete relayed resources in this conversation's current branch. */
function consumedRead(state: DelegationState, caller: Caller): boolean | null {
  if (!caller.history().some(message => message.producers?.length)) return true;
  const records = state.port.pathRecords();
  const originals = new Map<string, LocatedProducer>();
  for (const message of conversationMessages(records, caller.journalKey)) {
    for (const item of consumedProducers(records, message, caller.conversationId)) originals.set(item.call.callRef, item);
  }
  return producerRead(state, records, [...originals.values()]);
}

/** Messages accepted after the gate's own source checks.

    The gate judged one fixed snapshot, and its host callbacks can accept
    another message: that entry is not covered by the decision it preceded,
    so the candidate must defer instead of bypassing it. */
export function unjudgedPending(state: DelegationState, caller: Caller, gate: CompletionGate): InboxRecord[] {
  const judged = new Set([...gate.consumable, ...gate.refused, ...gate.unconfirmed].map(message => message.messageId));
  return pendingFor(state, caller).filter(message => !judged.has(message.messageId));
}

/** The cause a gate's non-deliverable messages impose on a completion.

    A decided refusal stays on this coordination path as conversation-forbidden
    plus its material-read diagnostic; an unavailable decision is the existing
    authorization-unavailable checkpoint, never a refusal and never a success
    that silently drops what it accepted. */
export function completionError(gate: CompletionGate, conversationId: string): ServiceError | undefined {
  if (gate.refused.length > 0 || gate.consumedAllowed === false) return new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
  if (gate.unconfirmed.length > 0 || gate.consumedAllowed === null) return new ServiceError('authorization-unavailable');
  return undefined;
}

/** One saved ask answer and the target material it was read from.

    The answer is the tool result the model sees. The sources are the frozen
    material closure of the target snapshot this ask actually read, which the
    call record saves so a later send keeps checking the same material even
    after the target tool declaration changes. */
export type AskReceipt = { value: Record<string, unknown>; sources: readonly string[]; askRequestRef: string };

/** Whether one handler result carries the material closure it read. */
export function isAskReceipt(value: Record<string, unknown> | AskReceipt): value is AskReceipt {
  return 'value' in value && Array.isArray(value.sources);
}

/** Dispatch one conversation_message call by its mode. */
export async function runMessage(state: DelegationState, caller: Caller, entry: ToolCallEntry, prepared: Record<string, unknown>, staged: Change[], plan?: SendPlan): Promise<Record<string, unknown> | AskReceipt> {
  const content = prepared.content;
  if (typeof content !== 'string' || content.length < 1 || content.length > CONTENT_LIMIT) {
    throw new ServiceError('invalid-arguments');
  }
  if (typeof prepared.conversationId !== 'string') throw new ServiceError('invalid-arguments');
  if (prepared.mode === 'send') {
    const original = plan ?? prepareSend(state, caller, prepared.conversationId, prepared.artifactRef as string | undefined, []);
    return send(state, caller, entry, prepared.conversationId, content, staged, original);
  }
  return await ask(state, caller, prepared.conversationId, content);
}

/** Accept one internal message for the target's next safe boundary.

    This is a next-step delivery: it locates the target and its active turn,
    keeps the sender's material read check, freezes the sources the message
    relays and checks the receiver's current read of them, then registers the
    pending fact. It asks the target for no wakeup, because the receiver
    claims the message at its own batch boundary; the notification after this
    call's receipt commits only lets a suspended observe re-read the committed
    facts. */
function sendView(state: DelegationState, caller: Caller, preceding: readonly Change[]) {
  const path = state.port.pathRecords();
  const records = preceding.length ? new Map([...path, ...preceding.map(({ id, value }) => [id, value] as const)]) : path;
  const messages = conversationMessages(records, caller.journalKey);
  return { records, messages };
}

function resolveSendArtifact(caller: Caller, reference: string, { records, messages }: ReturnType<typeof sendView>): LocatedProducer {
  let original = handoffOwner(records, messages, caller.conversationId, caller.requestId, reference);
  for (const message of messages) {
    if (message.role !== 'tool' || !message.callRef || message.requestId !== caller.requestId) continue;
    const value = records.get(`call:${message.callRef}`);
    if (!isJsonObject(value) || !isJsonObject(value.continuation) || value.continuation.p1 !== reference) continue;
    if (!isCallResultProducer(parseCall(message.callRef, value))) continue;
    const call = pairedCall(records, caller.journalKey, message.callRef);
    if (original && original.call.callRef !== call.callRef) throw corrupt();
    original = { call, locator: locate(records, caller.journalKey, call) };
  }
  if (!original) throw new ServiceError('artifact-not-found', 503);
  return original;
}

export type SendPlan = ReturnType<typeof prepareSend>;

/** Capture structural eligibility before any host decision. Material reads run only after execute. */
export function prepareSend(state: DelegationState, caller: Caller, targetId: string, reference: string | undefined, preceding: readonly Change[]) {
  const target = requireSameTree(state, caller, targetId, false);
  if (target.status !== 'working' || target.turnId === null) throw new ServiceError('target-finished');
  if (target.requestId !== caller.requestId) throw new ServiceError('conversation-forbidden', 403);
  const view = sendView(state, caller, preceding);
  const original = reference === undefined ? undefined : resolveSendArtifact(caller, reference, view);
  const handoff = original && binding(view.records, original.locator, original.call);
  const candidates: (() => void)[] = [];
  const { sources, producers } = sentMaterial(state, caller, view.records, view.messages, (message, nested) => {
    candidates.push(() => authorizeRelayCandidate(state, caller.conversationId, message, nested));
  });
  if (original && !producers.some(p => p.callRef === original.call.callRef)) producers.push(original.locator);
  const root = treeRoot(view.records, caller.journalKey, caller.turnId, caller.requestId);
  const originals = producers.map(locator => {
    const call = pairedCall(view.records, locator.conversationKey, locator.callRef);
    if (treeRoot(view.records, locator.conversationKey, call.turnId, call.requestId) !== root) {
      throw new ServiceError('conversation-forbidden', 403, materialDetails(targetId));
    }
    return { locator, call };
  });
  return { targetTurn: target.turnId, sources: uniqueSources([...sources, ...producers.flatMap(producer => producer.sources)]), producers, handoff,
    authorize: () => {
      for (const check of candidates) check();
      return producerRead(state, view.records, originals);
    },
    recheck: (draft: readonly Change[]) => {
      if (!handoff) return;
      const selected = sendView(state, caller, draft);
      const current = resolveSendArtifact(caller, handoff.artifactRef, selected);
      if (!isDeepStrictEqual(binding(selected.records, current.locator, current.call), handoff)) throw corrupt();
    },
  };
}

function send(state: DelegationState, caller: Caller, entry: ToolCallEntry, conversationId: string, content: string, staged: Change[], plan: SendPlan): { messageId: string; accepted: boolean; artifactRef?: string } {
  const { sources, producers, handoff } = plan;
  const delivery = deliver('next-step', () => {
    const target = requireSameTree(state, caller, conversationId, false);
    if (target.status !== 'working' || target.turnId !== plan.targetTurn) throw new ServiceError('target-finished');
    return { key: target.key, turnId: plan.targetTurn, conversationId: target.conversationId };
  }, () => {
    // The sender's own guard runs first; the receiver's current read of the
    // same frozen set follows, on the located target.
    try {
      requireMaterialRead(state, caller.conversationId);
      requireSourceRead(state, conversationId, sources);
      const allowed = plan.authorize();
      if (allowed === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(conversationId));
      if (allowed !== true) throw new ServiceError('authorization-unavailable');
    } finally {
      qualifyDelivery(state, caller);
    }
  }, target => {
    const record: InboxRecord = {
      messageId: entry.callRef,
      senderConversationId: caller.conversationId,
      targetKey: target.key,
      targetTurn: target.turnId,
      content,
      delivery: 'pending',
      sources: [...sources], producers,
      ...(handoff === undefined ? {} : { handoff }),
    };
    return { changes: [{ id: inboxKey(entry.callRef), value: record }], record };
  });
  caller.qualify?.();
  staged.push(...delivery.changes);
  return { messageId: delivery.record.messageId, accepted: true, ...(handoff === undefined ? {} : { artifactRef: handoff.artifactRef }) };
}

/** One tool-free sample over the target's frozen closed snapshot.

    An ask is not a main answer: its purpose is `ask`, and it stays owned by
    the input of the conversation that asked, not by the target's own work.
    The origin is the asking conversation's, which is where the sampling
    actually runs. The answer reports the target material it read so the call
    record can freeze that closure; a later send then checks the same
    material. */
async function ask(state: DelegationState, caller: Caller, conversationId: unknown, content: string): Promise<AskReceipt> {
  if (typeof conversationId !== 'string') throw new ServiceError('invalid-arguments');
  const target = requireSameTree(state, caller, conversationId, false);
  requireMaterialRead(state, caller.conversationId);
  const closed = closedHistory(target.history());
  const prepared = state.port.readContext(target.key, closed[closed.length - 1].index);
  // The answer is sampled from the target's closed history, so that material
  // is what this ask reads. It is not a second authorization point; it keeps
  // a later send from relaying the answer without the target's sources.
  const sources = uniqueSources([
    ...materialSources({
      records: prepared.records,
      readCandidate: (message, nested) => authorizeRelayCandidate(state, caller.conversationId, message, nested),
    }, prepared.original),
    ...relayedSources(prepared.original),
  ]);
  const messages: ModelMessage[] = [
    ...buildInteractiveMessages(prepared.messages),
    { role: 'system', content: ASK_INSTRUCTION },
    { role: 'user', content },
  ];
  const origin = state.entryOf(caller);
  const attribution = requestAttribution(state.port.channel.kind, 'ask', caller.requestId, {
    key: origin.key,
    turnId: caller.turnId,
    ...(origin.child === undefined ? {} : { parent: origin.child.record.parent }),
  });
  // The ask copies the asking input's selection under the target's selector.
  // The target's binding is the default for that selection.
  const selection = state.port.selectionFor(caller.requestId);
  const selected = applySelection(selection.host, {
    record: selection.record, selector: selectorOf(target.key, state.port.records.get(target.key)),
    source: target.source.configuration,
    binding: { provider: target.source.provider, entry: target.source.model }, messages, prefix: guardPrefix,
  });
  const frozen = buildRequest(selected.source, selected.binding, selected.messages, attribution);
  attachSources(frozen.record, selection.record, caller.history());
  const outbound = (request: FrozenRequest): FrozenRequest => state.port.outbound(request);
  setOutboundTokenEstimate(frozen.record, estimateProjectedTokens(frozen.record, outbound));
  frozen.record.historySource = structuredClone(prepared.historySource);
  frozen.record.historyUntilCommit = prepared.untilCommit;
  caller.qualify?.();
  // The ask samples on the sender's behalf, so it spends the sender
  // conversation's own channel ceiling in the same synchronous window that
  // freezes the request: a refusal fails the whole ask before anything is
  // written and before the provider is reached.
  takeModelCall({
    records: state.port.records,
    ceiling: state.port.channel.limits.maxModelCalls,
    requestId: caller.requestId,
    conversationKey: origin.key,
  });
  if (!state.port.commitModel(caller.requestId, [{ id: `request:${frozen.ref}`, value: frozen.record }])) throw new ServiceError(MODEL_CODE);
  const { provider, entry } = frozenBinding(selection.host, frozen.record, target.source.provider);
  state.port.check('execute', frozen.record.model);
  const secret = state.port.secretFor(provider);
  // The sender's selected skills and relayed material are on this request;
  // checking them here, after the last host callback and before the pending
  // attempt, keeps a refused ask from counting as spend. The frozen target
  // History is rechecked the same way: the ask answers from material the
  // request's own `sources` cannot name, so its closure is only covered by
  // that History's own current read.
  prepared.recheck();
  const senderRead = consumedRead(state, caller);
  if (senderRead === false) throw new ServiceError('conversation-forbidden', 403, materialDetails(caller.conversationId));
  if (senderRead !== true) throw new ServiceError('authorization-unavailable');
  state.port.authorizeSources(frozen.record);
  caller.qualify?.();
  const signal = caller.signal ?? state.port.signalFor(caller.requestId);
  if (exceedsContext(frozen.record, entry, outbound)) {
    if (signal.aborted || state.port.inputSettled(caller.requestId)) throw new ServiceError('cancelled');
    if (expired(caller.deadlineAt)) throw new ServiceError('deadline');
    throw new ServiceError('context-budget');
  }
  const pending = pendingAttempt();
  if (!state.port.recordAttempt(caller.requestId, frozen.ref, pending)) throw new ServiceError('cancelled');
  let result: ModelResult;
  try {
    result = await runAttempt(state.port.protocol, provider, frozen.record, secret, {
      signal,
      deadlineAt: caller.deadlineAt,
      outbound,
    }, state.port.attemptObservation?.(frozen.ref, pending.number));
  } catch (error) {
    const code = attemptFailure(error);
    const terminal = failedAttempt(code, pending.startedAt, error);
    if (caller.signal?.aborted && caller.recordCleanupAttempt !== undefined) caller.recordCleanupAttempt(frozen.ref, terminal);
    else state.port.recordAttempt(caller.requestId, frozen.ref, terminal);
    if (error instanceof ServiceError) throw error;
    // The failure stays this call's own, so the diagnostic the model error
    // allowed becomes the call failure's details: the same narrow shape gate
    // decides what may be written, and a code-only failure keeps its receipt.
    if (error instanceof ModelError) throw new ServiceError(error.code, 400, publicDiagnostics(error.details));
    throw new ServiceError(code);
  }
  const terminal = succeededAttempt(result, pending.startedAt);
  caller.qualify?.();
  state.port.recordAttempt(caller.requestId, frozen.ref, terminal);
  return { value: { answer: answerText(result) }, sources, askRequestRef: frozen.ref };
}

/** The stable code of one aborted ask dispatch. */
function attemptFailure(error: unknown): string {
  if (error instanceof AttemptAborted) return error.reason;
  if (error instanceof ModelError) return error.code;
  if (error instanceof ServiceError) return error.code;
  return 'internal-error';
}

/** Enforce the tool-free completion contract and return the answer text. */
function answerText(result: ModelResult): string {
  if (result.stop === 'length') throw new ServiceError('truncated-output');
  if (result.stop !== 'stop' || (result.toolCalls?.length ?? 0) > 0) throw new ServiceError('unexpected-tool-call');
  return result.text;
}

/** Compare the projected ask, including its skill messages, to its frozen input allowance. */
export function exceedsContext(record: FrozenRequest, model: ProviderModel, outbound?: (request: FrozenRequest) => FrozenRequest): boolean {
  if (record.contextBudget?.contextTokens === undefined && model.contextTokens === undefined) return false;
  return estimateProjectedTokens(record, outbound) >= requestInputAllowance(record, model.contextTokens);
}
