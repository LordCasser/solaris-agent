/** Fixed timeline history: version selection, message cursors and material reads. */
import { creatorsOn } from './timeline.js';
import { projectMessages, sourceMessages } from '../core/context/compaction.js';
import { authorizeRequestRead, authorizeSourceRead, skillSourceNames } from '../core/model/skillText.js';
import { recallCandidateMessages } from '../core/recall/recall.js';
import type { CompactionRecord } from '../core/context/compaction.js';
import { isInterruptNote, withoutInterruptNotes, type HistoryMessage } from '../core/context/messages.js';
import { CONVERSATION_ID, CONVERSATION_KEY, checkPairing, loadMessages, parseMessage } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import type { ConversationEntry } from '../core/conversation/delegation/state.js';
import { ASK_INSTRUCTION, consumedProducers, pageHandoff } from '../core/conversation/delegation/message.js';
import { messageViews } from '../core/surface/views.js';
import type { MessageView } from '../core/surface/views.js';
import { ownedRefs } from '../core/tool/arguments.js';
import { backgroundOriginPrepared, backgroundOriginSources, backgroundOrigins, frozenCallSources } from '../core/tool/backgroundMaterial.js';
import { CONTINUATION_REF, artifactsDirOf, evidenceValue } from '../core/tool/evidence.js';
import { isCallResultProducer, mayAwaitToolReceipt, parseCall } from '../core/tool/records.js';
import type { CallRecord } from '../core/tool/records.js';
import { ServiceError } from '../errors/serviceError.js';
import { toolSources } from '../records/readSources.js';
import { chain, checkedTimeline, visible } from '../records/timeline.js';
import { isJsonObject } from '../util/json.js';
import { FactRead } from './factRead.js';
import type { FactProducer } from './factRead.js';
import { hasSchedulingMaterial } from './requestMaterial.js';
import type { Session } from './session.js';

export type HistoryOptions = { branchId?: string; head?: string; untilCommit?: number };
export type HistorySnapshot = {
  branchId: string | null;
  head: string | null;
  untilCommit: number;
  seqs: ReadonlySet<number> | null;
  records: ReadonlyMap<string, unknown>;
};
export type ContextHistory = {
  historySource: { branchId: string | null; head: string | null; untilCommit: number; conversationKey: string; conversationId: string };
  records: ReadonlyMap<string, unknown>;
  original: readonly ConversationMessage[];
  messages: readonly HistoryMessage[];
  compaction: CompactionRecord | null;
  untilCommit: number;
  recheck(): void;
};
export type MessageQuery = HistoryOptions & { cursor?: string; limit?: number };
export type MessagePage = {
  messages: MessageView[];
  nextCursor: string | null;
  branchId: string | null;
  head: string | null;
  untilCommit: number;
};

/** Both established timeline reads share bindings; each kind owns its position. */
export type HistoryCursor = {
  channel: string;
  sessionId: string;
  kind: 'messages' | 'safe-points';
  conversationId: string | null;
  branchId: string | null;
  head: string | null;
  untilCommit: number;
  nextPosition: number;
};
const CURSOR_FIELDS = ['channel', 'sessionId', 'kind', 'conversationId', 'branchId', 'head', 'untilCommit', 'nextPosition'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Sources the session log froze for one tool name.

    A call written before `sources` existed falls back here. An undeclared name
    is not an empty grant: the host must not be asked as if the call touched no
    material. A missing or corrupt snapshot keeps the errors `toolSources`
    already raises. */
export function loggedToolSources(records: ReadonlyMap<string, unknown>, name: string): readonly string[] {
  const sources = toolSources(records, name);
  if (sources === undefined) throw new ServiceError('authorization-unavailable', 503);
  return sources;
}

export { frozenCallSources };

/** Whether this conversation committed `call` on the selected path. */
function sameConversationCall(messages: readonly ConversationMessage[], call: CallRecord): boolean {
  for (const message of messages) {
    if (message.turnId !== call.turnId) continue;
    if (message.role === 'tool' && message.callRef === call.callRef && message.name === call.name) return true;
    if (message.toolCalls?.some(entry => entry.callRef === call.callRef && entry.name === call.name)) return true;
  }
  return false;
}

/** The persisted producer of one succeeded page, or undefined for a legacy bare digest.

    `producerCallRef` is resolved in the selected path's records and must be a
    succeeded call this conversation committed or received through a consumed
    handoff before the page declaration. A `p1.` page with no locator, or a locator whose
    continuation is not that `p1`, is corrupt and is not reread as the earliest
    `ownedRefs` owner. A bare digest written before the field returns undefined
    so the caller keeps that walk. */
export function committedPageProducer(
  records: ReadonlyMap<string, unknown>,
  messages: readonly ConversationMessage[],
  page: CallRecord,
  artifactRef: string,
  conversationId: string,
): { call: CallRecord; conversationId: string } | undefined {
  const locator = page.producerCallRef;
  if (locator === undefined) {
    if (CONTINUATION_REF.test(artifactRef)) throw corrupt();
    return undefined;
  }
  const saved = records.get(`call:${locator}`);
  if (saved === undefined) throw corrupt();
  const producer = parseCall(locator, saved);
  if (!isCallResultProducer(producer)) throw corrupt();
  if (CONTINUATION_REF.test(artifactRef) && producer.continuation?.p1 !== artifactRef) throw corrupt();
  if (sameConversationCall(messages, producer)) return { call: producer, conversationId };
  const owner = pageHandoff(records, messages, page, artifactRef, conversationId);
  return { call: owner.call, conversationId: owner.locator.conversationId };
}

function invalidCursor(): ServiceError {
  return new ServiceError('invalid-cursor');
}
function nonempty(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}
function count(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

/** Validate bare parameters before resolving any cursor or branch. */
function requireOptions(options: HistoryOptions): void {
  if (!isJsonObject(options)) throw new ServiceError('invalid-input');
  if (options.branchId !== undefined && !nonempty(options.branchId)) throw new ServiceError('invalid-branch-id');
  if (options.head !== undefined && !nonempty(options.head)) throw new ServiceError('invalid-head');
  if (options.untilCommit !== undefined && !count(options.untilCommit)) throw new ServiceError('invalid-input');
}

/** Capture synchronously, before authorization callbacks; storage has no branches. */
export function captureHistory(session: Session, options: HistoryOptions = {}): HistorySnapshot {
  requireOptions(options);
  const untilCommit = options.untilCommit ?? session.journal.seq;
  if (untilCommit > session.journal.seq) throw new ServiceError('invalid-input');
  const index = checkedTimeline(session.journal.records);
  const branchId = options.branchId ?? index.current?.branchId;
  const branch = branchId === undefined ? undefined : index.branches.get(branchId);
  if (branchId !== undefined && branch === undefined) throw new ServiceError('invalid-branch-id');
  if (branch === undefined && (session.channel.kind === 'interactive' || session.channel.kind === 'workflow')) throw corrupt();
  if (branch !== undefined && untilCommit < branch.createdSeq) throw new ServiceError('invalid-input');
  let head = options.head;
  if (branch !== undefined && head === undefined) {
    head = chain(index, branch.head).filter(id => (index.nodes.get(id)?.seq ?? Infinity) <= untilCommit).at(-1);
    if (head === undefined) throw new ServiceError('invalid-input');
  }
  if (branch === undefined && head !== undefined) throw new ServiceError('invalid-head');
  const range = visible(index, branchId, head);
  if (range === null) throw new ServiceError('invalid-head');
  if (range.untilSeq !== null && range.untilSeq > untilCommit) throw new ServiceError('invalid-input');
  const seqs = range.seqs === null ? null : historySeqs(session, index, range.nodes, range.branchId!, untilCommit);
  const records = session.journal.snapshot({ ...(seqs === null ? {} : { seqs }), untilSeq: untilCommit });
  return { branchId: range.branchId, head: range.head, untilCommit, seqs, records };
}

/** A non-node operation at a fork point follows only the branch that performed it. */
export function historySeqs(session: Session, index: ReturnType<typeof checkedTimeline>, nodes: readonly string[], branchId: string, untilCommit: number): Set<number> {
  const seqs = new Set(nodes.map(id => index.nodes.get(id)!.seq));
  let creators: ReturnType<typeof creatorsOn> | undefined;
  for (const key of session.journal.records.keys()) {
    if (!key.startsWith('compaction-op:')) continue;
    const op = session.journal.records.get(key);
    if (!isJsonObject(op) || !isJsonObject(op.branch) || typeof op.branch.head !== 'string') throw corrupt();
    const at = nodes.indexOf(op.branch.head);
    if (at < 0) continue;
    const next = nodes[at + 1];
    let owner = branchId;
    if (next !== undefined) {
      creators ??= creatorsOn(index, nodes.at(-1)!);
      const creator = creators.get(next);
      if (creator === undefined) throw corrupt();
      owner = creator.branchId;
    }
    if (owner === op.branch.branchId) {
      for (const version of session.journal.versions(key, { untilSeq: untilCommit })) seqs.add(version.commitSeq);
    }
  }
  return seqs;
}

export function encodeHistoryCursor(cursor: HistoryCursor): string {
  return Buffer.from(JSON.stringify(cursor), 'utf8').toString('base64url');
}

/** Decode only the fixed token shape; callers compare explicit bindings next. */
export function decodeHistoryCursor(token: string): HistoryCursor {
  if (typeof token !== 'string' || !/^[A-Za-z0-9_-]+$/.test(token)) throw invalidCursor();
  let value: unknown;
  try {
    const bytes = Buffer.from(token, 'base64url');
    if (bytes.toString('base64url') !== token) throw invalidCursor();
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch {
    throw invalidCursor();
  }
  if (!isJsonObject(value) || Object.keys(value).length !== CURSOR_FIELDS.length || !CURSOR_FIELDS.every(field => field in value)) throw invalidCursor();
  if (!nonempty(value.channel) || !nonempty(value.sessionId)) throw invalidCursor();
  if (value.kind !== 'messages' && value.kind !== 'safe-points') throw invalidCursor();
  if (value.conversationId !== null && !nonempty(value.conversationId)) throw invalidCursor();
  if ((value.branchId === null) !== (value.head === null)) throw invalidCursor();
  if (value.branchId !== null && (!nonempty(value.branchId) || !nonempty(value.head))) throw invalidCursor();
  if (!count(value.untilCommit) || !count(value.nextPosition)) throw invalidCursor();
  return value as HistoryCursor;
}

/** Resolve the bound snapshot without looking up a contradictory explicit branch. */
function messageSnapshot(session: Session, options: MessageQuery): { snapshot: HistorySnapshot; nextPosition: number } {
  if (options.cursor === undefined) return { snapshot: captureHistory(session, options), nextPosition: 1 };
  const cursor = decodeHistoryCursor(options.cursor);
  if (cursor.channel !== session.channel.name || cursor.sessionId !== session.sessionId || cursor.kind !== 'messages' || cursor.conversationId !== CONVERSATION_ID) throw invalidCursor();
  if (cursor.nextPosition < 1) throw invalidCursor();
  for (const field of ['branchId', 'head', 'untilCommit'] as const) {
    if (options[field] !== undefined && options[field] !== cursor[field]) throw invalidCursor();
  }
  let snapshot: HistorySnapshot;
  try {
    snapshot = captureHistory(session, {
      ...(cursor.branchId === null ? {} : { branchId: cursor.branchId }),
      ...(cursor.head === null ? {} : { head: cursor.head }),
      untilCommit: cursor.untilCommit,
    });
  } catch (error) {
    if (error instanceof ServiceError && ['invalid-branch-id', 'invalid-head', 'invalid-input'].includes(error.code)) throw invalidCursor();
    throw error;
  }
  if (snapshot.branchId !== cursor.branchId || snapshot.head !== cursor.head) throw invalidCursor();
  return { snapshot, nextPosition: cursor.nextPosition };
}

/** Public history is a sparse physical-index page over one fixed path. */
export function messages(session: Session, options: MessageQuery = {}): MessagePage {
  requireOptions(options);
  const limit = options.limit === undefined ? 50 : options.limit;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > 200) throw new ServiceError('invalid-input');
  const { snapshot, nextPosition } = messageSnapshot(session, options);
  const history = readHistory(session, snapshot);
  for (const message of history) {
    if (message.role === 'user' && message.sources?.length) authorizeSourceRead(session, message.sources);
  }
  const views = messageViews(history).filter((view): view is MessageView => view !== null && view.index >= nextPosition);
  const page = views.slice(0, limit);
  const nextCursor = views.length <= limit ? null : encodeHistoryCursor({
    channel: session.channel.name,
    sessionId: session.sessionId,
    kind: 'messages',
    conversationId: CONVERSATION_ID,
    branchId: snapshot.branchId,
    head: snapshot.head,
    untilCommit: snapshot.untilCommit,
    nextPosition: page[page.length - 1].index + 1,
  });
  return { messages: page, nextCursor, branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit };
}

/** Read only one conversation's actual message keys, preserving physical gaps. */
function conversationMessages(records: ReadonlyMap<string, unknown>, key: string): ConversationMessage[] {
  const conversation = records.get(key);
  if (!isJsonObject(conversation) || !nonempty(conversation.conversationId)) throw new ServiceError('conversation-forbidden', 403);
  const prefix = key === CONVERSATION_KEY ? 'message:' : `message:${conversation.conversationId}:`;
  const messages: ConversationMessage[] = [];
  for (const [id, value] of records) {
    if (!id.startsWith(prefix) || !/^\d+$/.test(id.slice(prefix.length))) continue;
    const message = parseMessage(value);
    if (id !== `${prefix}${message.index}`) throw corrupt();
    messages.push(message);
  }
  messages.sort((left, right) => left.index - right.index);
  if (messages[0]?.index !== 0) throw corrupt();
  const admitted = new Set<string>();
  for (const message of messages) {
    for (const call of message.toolCalls ?? []) {
      if (mayAwaitToolReceipt(call.callRef, records.get(`call:${call.callRef}`))) admitted.add(call.callRef);
    }
  }
  checkPairing(messages, admitted);
  return messages;
}

/** Full-log integrity stays dense; only the selected branch projection is sparse. */
export function checkedMessages(session: Session, snapshot: HistorySnapshot, key: string): ConversationMessage[] {
  const selected = conversationMessages(snapshot.records, key);
  if (key === CONVERSATION_KEY) loadMessages(session.journal.records);
  else {
    const physical = conversationMessages(session.journal.records, key);
    if (physical.some((message, at) => message.index !== at)) throw corrupt();
  }
  return selected;
}

/** Restore a reference marker through the existing content-addressed artifact reader. */
function preparedValue(session: Session, call: CallRecord): unknown {
  const prepared = call.prepared;
  if (isJsonObject(prepared) && Object.keys(prepared).length === 2 && 'preparedRef' in prepared && 'bytes' in prepared) {
    if (typeof prepared.preparedRef !== 'string' || !count(prepared.bytes)) throw corrupt();
    return evidenceValue(artifactsDirOf(session.journal.path), { artifactRef: prepared.preparedRef, bytes: prepared.bytes });
  }
  return prepared;
}

/** Resolve only inside the selected path; knowing a sibling id grants no read. */
function conversationKey(snapshot: HistorySnapshot, conversationId: unknown): string {
  if (!nonempty(conversationId)) throw corrupt();
  const target = [...snapshot.records].find(([key, value]) =>
    (key === CONVERSATION_KEY || key.startsWith('conversation:')) && isJsonObject(value) && value.conversationId === conversationId);
  if (target === undefined) throw new ServiceError('conversation-forbidden', 403);
  return target[0];
}

/** Observe counts are the original consumed prefix, including an open declaration. */
export function observedMessages(history: readonly ConversationMessage[], item: Record<string, unknown>): ConversationMessage[] {
  if (!count(item.modelCalls) || !count(item.toolCalls)) throw corrupt();
  if (item.modelCalls === 0 && item.toolCalls === 0) return [];
  let models = 0;
  let tools = 0;
  for (const [at, message] of history.entries()) {
    if (message.role === 'assistant') models += 1;
    if (message.role === 'tool') tools += 1;
    if (models > item.modelCalls || tools > item.toolCalls) throw corrupt();
    if (models === item.modelCalls && tools === item.toolCalls) return history.slice(0, at + 1);
  }
  throw corrupt();
}

function messageKey(key: string, index: number): string {
  return key === CONVERSATION_KEY ? `message:${index}` : `message:${key}:${index}`;
}

/** Ask calls serialize, committing each receipt before the next call starts.
 * Their batch's running markers precede every request, so receipt positions,
 * not call-record insertion positions, bound the original frozen request.
 */
function askMessages(session: Session, snapshot: HistorySnapshot, key: string, history: readonly ConversationMessage[], call: CallRecord, prepared: Record<string, unknown>): { snapshot: HistorySnapshot; key: string; history: readonly ConversationMessage[] } {
  const declarations = history.filter(message => message.toolCalls?.some(entry => entry.callRef === call.callRef));
  const receipts = history.filter(message => message.role === 'tool' && message.callRef === call.callRef);
  if (declarations.length !== 1 || receipts.length !== 1) throw corrupt();
  const declaration = declarations[0];
  const entries = declaration.toolCalls ?? [];
  const at = entries.findIndex(entry => entry.callRef === call.callRef);
  const previous = at === 0 ? declaration : history.find(message => message.role === 'tool' && message.callRef === entries[at - 1].callRef);
  if (previous === undefined) throw corrupt();
  const record = snapshot.records.get(key);
  if (!isJsonObject(record) || typeof record.conversationId !== 'string') throw corrupt();
  const scope = key === CONVERSATION_KEY ? key : record.conversationId;
  const lower = messageKey(scope, previous.index);
  const upper = messageKey(scope, receipts[0].index);
  const requests: Record<string, unknown>[] = [];
  let inside = false;
  let ended = false;
  for (const id of session.journal.records.keys()) {
    if (!snapshot.records.has(id)) continue;
    if (id === lower) { inside = true; continue; }
    if (id === upper) { ended = true; break; }
    if (!inside || !id.startsWith('request:')) continue;
    const request = snapshot.records.get(id);
    if (!isJsonObject(request) || request.purpose !== 'ask' || !isJsonObject(request.owner)) continue;
    if (request.owner.turnId === call.turnId && request.owner.conversationKey === key && request.owner.submissionId === call.requestId) requests.push(request);
  }
  if (!inside || !ended || requests.length !== 1) throw corrupt();
  const messages = requests[0].messages;
  if (!Array.isArray(messages) || messages.length < 3) throw corrupt();
  const instruction = messages.at(-2);
  const question = messages.at(-1);
  if (!isJsonObject(instruction) || instruction.role !== 'system' || instruction.content !== ASK_INSTRUCTION) throw corrupt();
  if (!isJsonObject(question) || question.role !== 'user' || question.content !== prepared.content) throw corrupt();
  const untilCommit = requests[0].historyUntilCommit;
  if (!count(untilCommit) || untilCommit < 1 || untilCommit > snapshot.untilCommit) throw corrupt();
  // Rebuild inside the selected ancestry; never resolve the current branch again.
  const seqs = snapshot.seqs === null ? null : new Set([...snapshot.seqs].filter(seq => seq <= untilCommit));
  const original: HistorySnapshot = {
    ...snapshot, untilCommit, seqs,
    records: session.journal.snapshot({ ...(seqs === null ? {} : { seqs }), untilSeq: untilCommit }),
  };
  const targetKey = conversationKey(original, prepared.conversationId);
  const conversation = original.records.get(targetKey) as { conversationId: string };
  const target = sourceMessages(original.records, checkedMessages(session, original, targetKey), messages.slice(0, -2), conversation.conversationId);
  checkPairing(target);
  return { snapshot: original, key: targetKey, history: target };
}

/** Authorize only the message facts each original receipt actually consumed. */
export function readHistory(session: Session, snapshot: HistorySnapshot, key = CONVERSATION_KEY, throughIndex?: number): ConversationMessage[] {
  session.check('read');
  const untilSeq = snapshot.untilCommit;
  let scheduleReader: FactRead | undefined;
  const schedulingRead = () => scheduleReader ??= new FactRead(session, session.journal.sharedSnapshot({ untilSeq }));
  const seenCalls = new Set<string>();
  const read = (snapshot: HistorySnapshot, conversation: string, history: readonly ConversationMessage[], receiptsOnly: boolean, originalSources?: readonly string[]): void => {
    const receipted = new Set(history.filter(message => message.role === 'tool' && !isInterruptNote(message)).map(message => message.callRef));
    const calls = new Map<string, CallRecord>();
    const scheduling: FactProducer[] = [];
    for (const message of history) {
      // Control slots stay in the returned physical history. They are not
      // material: authorizing them would treat a sampling note as a source.
      if (isInterruptNote(message)) continue;
      const refs = [...(message.toolCalls ?? []).map(call => call.callRef), ...(message.callRef === undefined ? [] : [message.callRef])];
      for (const ref of refs) {
        if ((!receiptsOnly || receipted.has(ref)) && !calls.has(ref)) calls.set(ref, parseCall(ref, snapshot.records.get(`call:${ref}`)));
      }
    }
    // Ask the operation gate before restoring any prepared material it relays.
    const deferred = new Set<string>();
    for (const call of calls.values()) {
      if (call.name === 'read_artifact' && call.status === 'succeeded' && call.producerCallRef !== undefined) deferred.add(call.producerCallRef);
      for (const ref of call.backgroundOriginRefs ?? []) deferred.add(ref);
    }
    const full = checkedMessages(session, snapshot, conversation);
    const owner = snapshot.records.get(conversation);
    if (!isJsonObject(owner) || typeof owner.conversationId !== 'string') throw corrupt();
    const cid = owner.conversationId;
    const readOriginal = (call: CallRecord, origin: string, sources?: readonly string[]): void => {
      if (seenCalls.has(call.callRef)) return;
      if (origin === cid) { authorize(call, true, sources); return; }
      const key = conversationKey(snapshot, origin);
      const receipts = checkedMessages(session, snapshot, key).filter(message => message.role === 'tool' && message.callRef === call.callRef);
      if (receipts.length !== 1) throw corrupt();
      read(snapshot, key, receipts, true, sources);
    };
    const authorize = (call: CallRecord, dependency = false, gateSources?: readonly string[]): void => {
      if (seenCalls.has(call.callRef)) return;
      if (!dependency && deferred.has(call.callRef)) return;
      seenCalls.add(call.callRef);
      if (call.schedule !== undefined) {
        scheduling.push({ snapshot, call, conversationId: cid });
        return;
      }
      const backgrounded = call.status === 'backgrounded';
      const prepared = backgrounded ? backgroundOriginPrepared(artifactsDirOf(session.journal.path), call) : preparedValue(session, call);
      // Uninterpreted calls have no prepared value or tool source to check.
      // A background origin keeps its exact dispatch sources even when a page
      // or inbox forwards the receipt that consumed it.
      let sources = backgrounded ? backgroundOriginSources(call) : gateSources;
      if (prepared !== undefined && prepared !== null) {
        sources ??= frozenCallSources(snapshot.records, call);
        session.checkTool('read', { name: call.name, arguments: prepared }, sources);
      }
      for (const origin of backgroundOrigins(snapshot.records, full, call)) readOriginal(origin, cid);
      if (call.name === 'read_artifact' && call.status === 'succeeded') {
        if (!isJsonObject(prepared) || typeof prepared.artifactRef !== 'string') throw corrupt();
        const artifactRef = prepared.artifactRef;
        const located = call.producerCallRef !== undefined || CONTINUATION_REF.test(artifactRef)
          ? committedPageProducer(snapshot.records, full, call, artifactRef, cid)
          : undefined;
        const source = located?.call ?? [...calls.values()].find(candidate => candidate.callRef !== call.callRef && ownedRefs(candidate).includes(artifactRef));
        if (source === undefined) throw new ServiceError('artifact-not-found', 503);
        const relay = call.producerCallRef === source.callRef ? (sources ?? frozenCallSources(snapshot.records, call)) : undefined;
        readOriginal(source, located?.conversationId ?? cid, relay);
      }
      if (call.name === 'recall' && call.recallRequestRef !== undefined) {
        const candidates = recallCandidateMessages(snapshot.records, full, call.callRef, call.recallRequestRef);
        for (const candidate of candidates) {
          if (candidate.role === 'tool' && candidate.callRef !== undefined && candidate.callRef !== call.callRef) {
            authorize(parseCall(candidate.callRef, snapshot.records.get(`call:${candidate.callRef}`)));
          } else if (candidate.role === 'assistant' && candidate.responseRef !== undefined) {
            const producing = snapshot.records.get(`request:${candidate.responseRef}`);
            if (!isJsonObject(producing)) throw corrupt();
            authorizeRequestRead(session, producing);
          }
        }
      }
      if (call.evidence === undefined) return;
      if (call.name === 'conversation_observe') {
        const evidence = evidenceValue(artifactsDirOf(session.journal.path), call.evidence);
        if (!isJsonObject(evidence) || !Array.isArray(evidence.items)) throw corrupt();
        for (const item of evidence.items) {
          if (!isJsonObject(item)) throw corrupt();
          const targetKey = conversationKey(snapshot, item.conversationId);
          const prefix = observedMessages(checkedMessages(session, snapshot, targetKey), item);
          read(snapshot, targetKey, prefix, true);
        }
      } else if (call.name === 'conversation_message' && isJsonObject(prepared) && prepared.mode === 'ask') {
        const target = askMessages(session, snapshot, conversation, full, call, prepared);
        read(target.snapshot, target.key, target.history, true);
      }
    };
    for (const call of calls.values()) authorize(call, false, originalSources);
    const catalogSources: string[] = [];
    for (const message of history) {
      if (isInterruptNote(message)) continue;
      for (const original of consumedProducers(snapshot.records, message, cid)) readOriginal(original.call, original.locator.conversationId, original.locator.sources);
      if (message.role !== 'assistant' || message.responseRef === undefined) continue;
      const request = snapshot.records.get(`request:${message.responseRef}`);
      if (!isJsonObject(request)) continue;
      if (hasSchedulingMaterial(request)) {
        scheduling.push(...schedulingRead().historySchedulingProducers(snapshot, cid, [message]));
      }
      for (const source of skillSourceNames(request.catalogSkills)) {
        if (!catalogSources.includes(source)) catalogSources.push(source);
      }
    }
    if (catalogSources.length > 0) authorizeSourceRead(session, catalogSources);
    if (scheduling.length > 0) schedulingRead().authorize(scheduling);
  };
  const checked = checkedMessages(session, snapshot, key);
  const history = throughIndex === undefined ? checked : checked.filter(message => message.index <= throughIndex);
  read(snapshot, key, history, false);
  return history;
}

/** Authorize the fixed original history before projecting its adopted summary. */
export function readContext(session: Session, snapshot: HistorySnapshot, key = CONVERSATION_KEY, throughIndex?: number): ContextHistory {
  const conversation = snapshot.records.get(key);
  if (!isJsonObject(conversation) || !nonempty(conversation.conversationId)) throw new ServiceError('conversation-forbidden', 403);
  // Capture identity before readHistory invokes any host authorization callback.
  const historySource = {
    branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit,
    conversationKey: key, conversationId: conversation.conversationId,
  };
  const original = withoutInterruptNotes(readHistory(session, snapshot, key, throughIndex));
  const { messages, compaction } = projectMessages(snapshot.records, original, historySource.conversationId);
  return {
    historySource,
    records: snapshot.records, original, messages, compaction, untilCommit: snapshot.untilCommit,
    recheck: () => { readHistory(session, snapshot, key, throughIndex); },
  };
}

/** Narrow only history consumers' addressable tree, leaving scheduling carriers intact. */
export function historyConversations(session: Session, entries: ReadonlyMap<string, ConversationEntry>): ReadonlyMap<string, ConversationEntry> {
  const snapshot = captureHistory(session);
  const visible = new Map<string, ConversationEntry>();
  for (const [key, entry] of entries) {
    const record = snapshot.records.get(key);
    if (!isJsonObject(record) || record.conversationId !== entry.conversationId) continue;
    visible.set(key, {
      ...entry,
      ...(['working', 'completed', 'failed', 'cancelled'].includes(String(record.status)) ? { status: record.status as ConversationEntry['status'] } : {}),
      history: () => withoutInterruptNotes(readHistory(session, snapshot, key)),
    });
  }
  return visible;
}
