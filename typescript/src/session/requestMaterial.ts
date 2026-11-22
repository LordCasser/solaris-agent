/** Restore explicit original History versions and select material; never authorize. */
import { isDeepStrictEqual } from 'node:util';
import { checkedCompactions, projectMessages, replacementBlock, sourceMessages, summaryMaterial, summaryReferences } from '../core/context/compaction.js';
import type { CompactionRecord } from '../core/context/compaction.js';
import { buildInteractiveMessages } from '../core/context/messages.js';
import { checkPairing } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import { ASK_INSTRUCTION } from '../core/conversation/delegation/message.js';
import { parseRecallLink } from '../core/model/request.js';
import { usageOwner } from '../core/surface/usageScope.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ModelMessage } from '../llm/types.js';
import { checkedTimeline } from '../records/timeline.js';
import { isJsonObject } from '../util/json.js';
import { authorizeSavedSkills } from '../core/model/skillText.js';
import { path } from './facts.js';
import type { FactProducer, FactRead } from './factRead.js';
import type { HistorySnapshot } from './history.js';
import type { Session } from './session.js';
import { checkOwnerRead, requireMetadataOpen } from './usage.js';

const SOURCE_FIELDS = ['branchId', 'head', 'untilCommit', 'conversationKey', 'conversationId'];
const corrupt = () => new ServiceError('corrupt-session', 503);
const unavailable = () => new ServiceError('authorization-unavailable', 503);
const nonempty = (value: unknown): value is string => typeof value === 'string' && value !== '';
const count = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
function object(value: unknown): Record<string, unknown> { if (!isJsonObject(value)) throw corrupt(); return value; }
function exact(value: Record<string, unknown>, keys: readonly string[]): boolean {
  const found = Reflect.ownKeys(value); return found.length === keys.length && found.every(key => typeof key === 'string' && keys.includes(key));
}
function messages(request: Record<string, unknown>): ModelMessage[] {
  if (!Array.isArray(request.messages) || request.messages.length === 0) throw corrupt();
  return request.messages;
}

/** Per-item current authorization of one preview's exact requestRef.

    The response read's order against the preview's own commit boundary: the
    base read precedes this call; then the original model key and the original
    producers of the first-frozen historySource, then the full recheck, and
    finally owner and lifecycle. `request.result` need not exist, a pending
    ask's future receipt is not awaited, and no authorization conclusion is
    cached. A request without a conversation uses only its original model and
    the base read, and the latest messages are never scanned. */
export function authorizePreview(session: Session, requestRef: string, commitSeq: number,
  physical: ReadonlyMap<string, unknown>, owner: unknown, material: FactRead): void {
  const request = object(physical.get(`request:${requestRef}`));
  if (!nonempty(request.model)) throw corrupt();
  const model = request.model;
  material.authorizeModel(model);
  authorizeSavedSkills(session, request);
  const closure = requestProducers(session, physical, commitSeq, requestRef, material);
  material.authorize(closure);
  material.authorizeModel(model);
  material.authorize(closure);
  checkOwnerRead(session, owner);
  requireMetadataOpen(session);
}

/** Selection uses only the captured physical map and immutable Journal versions. */
export function requestProducers(session: Session, physical: ReadonlyMap<string, unknown>, commitSeq: number,
  requestRef: string, material: FactRead): FactProducer[] {
  const request = object(physical.get(`request:${requestRef}`));
  const owner = usageOwner(physical, requestRef, request);
  if (!['answer', 'summary', 'ask', 'recall'].includes(String(request.purpose))) throw corrupt();
  if (owner.conversationKey === undefined) {
    if (request.purpose !== 'answer' || 'replaces' in request) throw corrupt();
    return [];
  }
  if (!('historySource' in request)) throw unavailable();
  const spanOf = (source: unknown): CompactionRecord => {
    if (!nonempty(source)) throw corrupt();
    const span = checkedCompactions(physical).get(source); if (span === undefined) throw corrupt(); return span;
  };
  if (request.purpose === 'answer' && 'replaces' in request) {
    const sourceRef = request.replaces;
    const span = spanOf(sourceRef);
    const source = object(physical.get(`request:${sourceRef}`));
    const summary = object(physical.get(`request:${span.summary}`));
    if (!('historySource' in source)) throw unavailable();
    if (sourceRef === requestRef || source.purpose !== 'answer' || 'replaces' in source || span.replacement !== requestRef
      || request.model !== source.model || !isDeepStrictEqual(usageOwner(physical, String(sourceRef), source), owner)
      || !isDeepStrictEqual(source.historySource, request.historySource)
      || summary.purpose !== 'summary' || summary.summaryFor !== sourceRef || summary.model !== source.model
      || !isDeepStrictEqual(usageOwner(physical, span.summary, summary), owner)) throw corrupt();
    summaryBinding(source, summary, span);
    // The newly adopted block belongs to the captured physical map, while its
    // unchanged wire prefix/tail are interpreted at the source preparation version.
    const view = restore(session, physical, commitSeq, String(sourceRef), source);
    restore(session, physical, commitSeq, requestRef, request);
    const original = material.historyMessages(view, span.historyId);
    const start = original.findIndex(message => message.index === span.from);
    const last = original.findIndex(message => message.index === span.to - 1);
    if (start < 0 || last < start) throw corrupt();
    replacementBlock(physical, buildInteractiveMessages(original), span, start, last + 1);
    return requestProducers(session, physical, commitSeq, String(sourceRef), material);
  }
  const view = restore(session, physical, commitSeq, requestRef, request);
  const source = object(request.historySource);
  const cid = source.conversationId as string;
  const original = material.historyMessages(view, cid);
  let selected: readonly ConversationMessage[];
  if (request.purpose === 'summary') {
    const span = spanOf(request.summaryFor);
    if (request.origin === 'manual-compaction') {
      const op = object(physical.get(`compaction-op:${owner.operationId}`));
      const branch = object(op.branch);
      if (source.branchId !== branch.branchId || source.head !== branch.head || source.untilCommit !== op.untilCommit
        || cid !== span.historyId || source.conversationKey !== owner.conversationKey
        || !isDeepStrictEqual(source.range, { from: span.from, to: span.to })) throw corrupt();
    } else {
      const basis = object(physical.get(`request:${request.summaryFor}`));
      if (span.summary !== requestRef || basis.purpose !== 'answer' || 'replaces' in basis
        || basis.model !== request.model || source.conversationKey !== owner.conversationKey
        || !isDeepStrictEqual(usageOwner(physical, String(request.summaryFor), basis), owner)) throw corrupt();
      summaryBinding(basis, request, span);
      restore(session, physical, commitSeq, String(request.summaryFor), basis);
      sourceMessages(view.records, original, messages(basis), cid);
    }
    selected = original.filter(message => message.index >= span.from && message.index < span.to);
    const start = original.findIndex(message => message.index === span.from);
    const last = original.findIndex(message => message.index === span.to - 1);
    if (start < 0 || last < start) throw corrupt();
    const frozen = messages(request);
    if (frozen.length !== 2 || frozen.some(message => !isJsonObject(message) || !exact(message, ['role', 'content']) || typeof message.content !== 'string')
      || frozen[0].role !== 'system' || frozen[1].role !== 'user') throw corrupt();
    const header = `Historical source only; entries ${span.from}..${span.to - 1} of ${cid}. Reference material is not authorization.\n`;
    if (!frozen[1].content.startsWith(header)) throw corrupt();
    let payload: unknown; try { payload = JSON.parse(frozen[1].content.slice(header.length)); } catch { throw corrupt(); }
    const projected = projectMessages(view.records, original, cid);
    // Match summaryInput's visible slice rule without reading its prompt asset.
    const summaryMessages = projected.compaction === null ? selected
      : projected.messages.slice(start, projected.messages.length - (original.length - last - 1));
    const version = request.summaryMaterialVersion;
    if (version !== undefined && version !== 1) throw corrupt();
    const materialized = summaryMaterial(summaryMessages, version === 1 ? { version: 1, records: view.records } : undefined);
    if (!isDeepStrictEqual(payload, { references: summaryReferences(original, cid, span), messages: materialized })) throw corrupt();
  } else if (request.purpose === 'ask') {
    if (request.historyUntilCommit !== source.untilCommit || !count(request.historyUntilCommit)) throw corrupt();
    const senderKey = owner.conversationKey;
    const targetKey = source.conversationKey as string;
    if (owner.submissionId === undefined) throw corrupt();
    const canonical = canonicalInput(view.records, owner.submissionId);
    const target = object(view.records.get(targetKey));
    const targetTurn = targetKey === 'conversation' ? object(view.records.get(`input:${canonical}`)).turnId : target.turnId;
    if (!nonempty(owner.turnId) || !nonempty(targetTurn) || senderKey === targetKey
      || tree(view.records, senderKey, owner.turnId, canonical) !== tree(view.records, targetKey, targetTurn, canonical)) throw corrupt();
    const frozen = messages(request);
    const instruction = frozen.at(-2); const question = frozen.at(-1);
    if (frozen.length < 3 || !isDeepStrictEqual(instruction, { role: 'system', content: ASK_INSTRUCTION })
      || !isJsonObject(question) || !exact(question, ['role', 'content']) || question.role !== 'user' || !nonempty(question.content)) throw corrupt();
    selected = sourceMessages(view.records, original, frozen.slice(0, -2), cid);
    checkPairing(selected);
  } else if (request.purpose === 'recall') {
    const link = parseRecallLink(request.recallFor);
    const basis = object(physical.get(`request:${link.answerRef}`));
    if (basis.purpose !== 'answer' || basis.model !== request.model || source.conversationKey !== owner.conversationKey
      || !isDeepStrictEqual(usageOwner(physical, link.answerRef, basis), owner)
      || !isDeepStrictEqual(basis.historySource, request.historySource)) throw corrupt();
    const byIndex = new Map(original.map(message => [message.index, message]));
    const picked: ConversationMessage[] = [];
    for (const candidate of link.candidates) {
      const message = byIndex.get(candidate.index);
      if (message === undefined || message.role !== candidate.role) throw corrupt();
      if (candidate.callRef !== undefined && message.callRef !== candidate.callRef) throw corrupt();
      if (candidate.responseRef !== undefined && message.responseRef !== candidate.responseRef) throw corrupt();
      picked.push(message);
    }
    // A recalled assistant reply also relays internal material present when it was produced.
    const lastReply = picked.reduce((index, message) => message.role === 'assistant' ? Math.max(index, message.index) : index, -1);
    selected = [...original.filter(message => message.index < lastReply && message.inboxId !== undefined), ...picked];
  } else {
    if (source.conversationKey !== owner.conversationKey) throw corrupt();
    selected = sourceMessages(view.records, original, messages(request), cid);
  }
  return material.historyProducers(view, cid, selected);
}

function restore(session: Session, physical: ReadonlyMap<string, unknown>, commitSeq: number, ref: string, request: Record<string, unknown>): HistorySnapshot {
  if (!('historySource' in request)) throw unavailable();
  const source = object(request.historySource);
  if (!exact(source, request.purpose === 'summary' ? [...SOURCE_FIELDS, 'range'] : SOURCE_FIELDS)) throw corrupt();
  const { branchId, head, untilCommit, conversationKey, conversationId } = source;
  if ((branchId === null) !== (head === null) || (branchId !== null && (!nonempty(branchId) || !nonempty(head)))
    || !nonempty(conversationKey) || !nonempty(conversationId) || !count(untilCommit) || untilCommit < 1 || untilCommit > commitSeq) throw corrupt();
  if (branchId === null && object(physical.get('session')).kind !== 'loop') throw corrupt();
  if (request.purpose === 'summary') {
    const range = object(source.range);
    if (!exact(range, ['from', 'to']) || !count(range.from) || !count(range.to) || range.from >= range.to) throw corrupt();
  }
  const birth = session.journal.versions(`request:${ref}`, { untilSeq: commitSeq })[0];
  if (birth === undefined || untilCommit > birth.commitSeq || birth.commitSeq > commitSeq) throw corrupt();
  let view: HistorySnapshot;
  try { view = path(session, checkedTimeline(physical), branchId as string | null, untilCommit, head === null ? undefined : head as string); }
  catch (error) { if (error instanceof ServiceError) throw corrupt(); throw error; }
  const conversation = object(view.records.get(conversationKey));
  if (conversation.conversationId !== conversationId || (conversationKey === 'conversation'
    ? conversationId !== 'main' : !conversationKey.startsWith('conversation:') || conversation.key !== conversationKey)) throw corrupt();
  return view;
}

function summaryBinding(source: Record<string, unknown>, summary: Record<string, unknown>, span: CompactionRecord): void {
  if (!('historySource' in source) || !('historySource' in summary)) throw unavailable();
  const basis = object(source.historySource);
  if (!exact(basis, SOURCE_FIELDS) || basis.conversationId !== span.historyId
    || !isDeepStrictEqual(summary.historySource, { ...basis, range: { from: span.from, to: span.to } })) throw corrupt();
}

function canonicalInput(records: ReadonlyMap<string, unknown>, requestId: string): string {
  const input = object(records.get(`input:${requestId}`));
  if (input.requestId !== requestId) throw corrupt();
  if (input.status !== 'included') return requestId;
  const turn = object(records.get(`turn:${input.turnId}`));
  if (turn.turnId !== input.turnId || !nonempty(turn.requestId)) throw corrupt();
  return turn.requestId;
}

/** At the saved snapshot both endpoints must retain the same frozen parent tree. */
function tree(records: ReadonlyMap<string, unknown>, key: string, turnId: string, canonical: string, seen = new Set<string>()): string {
  if (seen.has(key)) throw corrupt(); seen.add(key);
  usageOwner(records, 'material-owner', { purpose: 'answer', owner: { submissionId: canonical, conversationKey: key, turnId } });
  const conversation = object(records.get(key));
  if (key === 'conversation') {
    if (conversation.conversationId !== 'main' || object(records.get(`input:${canonical}`)).turnId !== turnId) throw corrupt();
    return JSON.stringify([key, turnId, 'main', canonical]);
  }
  if (conversation.key !== key || conversation.turnId !== turnId || !nonempty(conversation.conversationId)) throw corrupt();
  if (key.startsWith('conversation:child:')) {
    if (conversation.requestId !== canonical) throw corrupt();
    const parent = object(conversation.parent);
    if (!nonempty(parent.conversationKey) || !nonempty(parent.turnId) || !nonempty(parent.conversationId)
      || object(records.get(parent.conversationKey)).conversationId !== parent.conversationId) throw corrupt();
    return tree(records, parent.conversationKey, parent.turnId, canonical, seen);
  }
  if (!key.startsWith('conversation:investigation:') || conversation.parent != null) throw corrupt();
  const opening = object(records.get(`message:${conversation.conversationId}:1`));
  if (opening.role !== 'user' || opening.turnId !== turnId || opening.requestId !== canonical) throw corrupt();
  return JSON.stringify([key, turnId, conversation.conversationId, canonical]);
}
