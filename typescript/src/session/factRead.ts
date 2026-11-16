/** Current read qualification for one fixed page's original material closure. */
import { artifactBytes, artifactsDirOf, serialize } from '../core/tool/evidence.js';
import { ownedRefs } from '../core/tool/arguments.js';
import { parseCall } from '../core/tool/records.js';
import type { CallRecord, CallEvidence } from '../core/tool/records.js';
import { parseMessage, checkPairing } from '../core/conversation/conversation.js';
import type { ConversationMessage, ToolCallEntry } from '../core/conversation/conversation.js';
import { ASK_INSTRUCTION } from '../core/conversation/delegation/message.js';
import { sourceMessages } from '../core/context/compaction.js';
import { ServiceError } from '../errors/serviceError.js';
import { clone, isJsonObject } from '../util/json.js';
import { loggedToolSources, observedMessages } from './history.js';
import type { HistorySnapshot } from './history.js';
import { authorityDecision } from './session.js';
import type { Session } from './session.js';
import { requireMetadataOpen } from './usage.js';

export type FactProducer = { snapshot: HistorySnapshot; call: CallRecord; conversationId: string };
const corrupt = () => new ServiceError('corrupt-session', 503);
const count = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;

/** Verified message lists kept per journal. Eviction only recomputes. */
export const HISTORY_LOCATION_CAPACITY = 256;
/** Target prefixes kept per journal. Eviction only recomputes; one authorize still shares. */
export const ASK_SNAPSHOT_CAPACITY = 8;

type SessionJournal = Session['journal'];
/** Conversation id → message ids on one map. Values stay in the map. */
type MessageGroups = Map<string, string[]>;
type LocatedCall = {
  declarations: { message: ConversationMessage; entry: ToolCallEntry }[];
  receipts: ConversationMessage[];
};
type LocatedConversation = {
  messages: ConversationMessage[];
  pairs: Map<string, LocatedCall>;
};
export type HistoryLocationWork = { entries: number; bytes: number; hits: number; misses: number };
export type AskSnapshotWork = { maps: number; hits: number; misses: number };

class Lru<K, V> {
  private readonly items = new Map<K, V>();
  constructor(private readonly cap: number) {}
  get size(): number { return this.items.size; }
  get(key: K): V | undefined {
    const value = this.items.get(key);
    if (value === undefined) return undefined;
    this.items.delete(key);
    this.items.set(key, value);
    return value;
  }
  set(key: K, value: V): void {
    if (this.items.has(key)) this.items.delete(key);
    this.items.set(key, value);
    while (this.items.size > this.cap) {
      const oldest = this.items.keys().next().value;
      if (oldest === undefined) break;
      this.items.delete(oldest);
    }
  }
}

const mapTokens = new WeakMap<object, number>();
let nextMapToken = 1;
const messageLocations = new WeakMap<SessionJournal, Lru<string, LocatedConversation>>();
const askSnapshots = new WeakMap<SessionJournal, Lru<string, Map<string, unknown>>>();
const locationWork = new WeakMap<SessionJournal, HistoryLocationWork>();
const askWork = new WeakMap<SessionJournal, AskSnapshotWork>();

function emptyWork(): HistoryLocationWork {
  return { entries: 0, bytes: 0, hits: 0, misses: 0 };
}

function tally(journal: SessionJournal): HistoryLocationWork {
  let current = locationWork.get(journal);
  if (current === undefined) {
    current = emptyWork();
    locationWork.set(journal, current);
  }
  return current;
}

function askTally(journal: SessionJournal): AskSnapshotWork {
  let current = askWork.get(journal);
  if (current === undefined) {
    current = { maps: 0, hits: 0, misses: 0 };
    askWork.set(journal, current);
  }
  return current;
}

/** Filtered ancestor seqs plus the ask upper bound.

    Committed batches are immutable, so this is the version of that prefix.
    Later appends do not change it. A null seq set is the unfiltered prefix;
    it is not the same key as an explicit set. Members are sorted so two Set
    objects of the same commits match. Branch, head and conversation do not. */
function askSelectionKey(seqs: ReadonlySet<number> | null, untilCommit: number): string {
  if (seqs === null) return `${untilCommit}*`;
  const ordered = [...seqs].sort((left, right) => left - right);
  return `${untilCommit}:${ordered.join(',')}`;
}

function bucket<K, V>(store: WeakMap<SessionJournal, Lru<K, V>>, journal: SessionJournal, cap: number): Lru<K, V> {
  let lru = store.get(journal);
  if (lru === undefined) {
    lru = new Lru(cap);
    store.set(journal, lru);
  }
  return lru;
}

/** Identity of one captured map for the location cache.

    The live journal map is rewritten in place, including by rewind, so it is
    not a fixed selection and is never cached. No other map that reaches here
    is written after construction, so identity plus size cannot go stale:

    * `snapshot` returns a new map of isolated clones the journal keeps no
      reference to; `sharedSnapshot` returns a copy and never the retained
      base itself, so extending that base for a later bound cannot touch a
      map already handed out.
    * The maps reused across reads are the content-keyed memoized ones — the
      input selection maps (`snapshotAt`, held by the active bounds) and the
      ask target prefixes — and no caller writes a captured records map.
    * Committed batches are immutable, so one content key always rebuilds the
      same entries; a same-size rewrite of a captured map would need a caller
      mutation no production path performs. The size suffix only makes a
      size-changing rewrite of a caller-held map miss as well.

    Grouping does not keep this name after the read. */
function mapKey(journal: SessionJournal, map: ReadonlyMap<string, unknown>): string | undefined {
  if (map === journal.records) return undefined;
  let token = mapTokens.get(map);
  if (token === undefined) {
    token = nextMapToken;
    nextMapToken += 1;
    mapTokens.set(map, token);
  }
  return `fixed:${token}:${map.size}`;
}

/** Fixed selection, not the snapshot object's identity. Seq content is sorted so two sets of the same commits match. */
function selectionKey(snapshot: HistorySnapshot, cid: string): string {
  const seqs = snapshot.seqs === null ? null : [...snapshot.seqs].sort((left, right) => left - right);
  return JSON.stringify([snapshot.branchId, snapshot.head, snapshot.untilCommit, seqs, cid]);
}

/**
 * Main messages are only `message:<index>`. Any other `message:<cid>:<index>`
 * belongs to that cid, including an empty cid (`message::<index>`). A key
 * whose suffix is not a pure index is not a message of any conversation.
 */
function messageConversation(id: string): string | undefined {
  if (!id.startsWith('message:')) return undefined;
  const rest = id.slice('message:'.length);
  if (/^\d+$/.test(rest)) return 'main';
  const cut = rest.lastIndexOf(':');
  if (cut < 0) return undefined;
  const cid = rest.slice(0, cut);
  if (cid === 'main' || !/^\d+$/.test(rest.slice(cut + 1))) return undefined;
  return cid;
}

function groupMessages(journal: SessionJournal, records: ReadonlyMap<string, unknown>): MessageGroups {
  const grouped: MessageGroups = new Map();
  const work = tally(journal);
  for (const [id] of records) {
    work.entries += 1;
    const cid = messageConversation(id);
    if (cid === undefined) continue;
    let bucketForCid = grouped.get(cid);
    if (bucketForCid === undefined) {
      bucketForCid = [];
      grouped.set(cid, bucketForCid);
    }
    bucketForCid.push(id);
  }
  return grouped;
}

/** Group one captured map for this read only.

    The id list stays on the caller's staged map and is dropped when that
    read returns, so a later call cannot reuse ids after the map's keys
    change. Two lookups of one map in the same read share the staged
    grouping, and that map is still scanned once. Values are read from the
    map when a group is consumed. The live journal map has no key and is
    never staged. */
function groupsOf(journal: SessionJournal, records: ReadonlyMap<string, unknown>, staged: Map<string, MessageGroups>): MessageGroups {
  const key = mapKey(journal, records);
  if (key === undefined) return groupMessages(journal, records);
  const pending = staged.get(key);
  if (pending !== undefined) return pending;
  const grouped = groupMessages(journal, records);
  staged.set(key, grouped);
  return grouped;
}

function materialize(records: ReadonlyMap<string, unknown>, ids: readonly string[], cid: string): ConversationMessage[] {
  const prefix = cid === 'main' ? 'message:' : `message:${cid}:`;
  const messages: ConversationMessage[] = [];
  for (const id of ids) {
    const message = parseMessage(records.get(id));
    if (id !== `${prefix}${message.index}`) throw corrupt();
    messages.push(message);
  }
  messages.sort((left, right) => left.index - right.index);
  return messages;
}

function sameBody(journal: SessionJournal, message: ConversationMessage, counterpart: ConversationMessage): boolean {
  if (message === counterpart) return true;
  const left = serialize(message);
  const right = serialize(counterpart);
  tally(journal).bytes += Buffer.byteLength(left, 'utf8') + Buffer.byteLength(right, 'utf8');
  return left === right;
}

function pairIndex(messages: readonly ConversationMessage[]): Map<string, LocatedCall> {
  const pairs = new Map<string, LocatedCall>();
  const row = (ref: string): LocatedCall => {
    let found = pairs.get(ref);
    if (found === undefined) {
      found = { declarations: [], receipts: [] };
      pairs.set(ref, found);
    }
    return found;
  };
  for (const message of messages) {
    for (const entry of message.toolCalls ?? []) row(entry.callRef).declarations.push({ message, entry });
    if (message.role === 'tool' && message.callRef !== undefined) row(message.callRef).receipts.push(message);
  }
  return pairs;
}

/** One conversation inside one physical capture and one history selection.

    `staged` is the grouping for this whole read, shared by every conversation
    located before the read returns. Each captured map is therefore scanned
    once. The grouping is not retained after that. The verified list is shared
    by every producer of this conversation. Grants are not stored. A corrupt
    selection is not stored, so the next read tries again. */
function locateConversation(journal: SessionJournal, physical: ReadonlyMap<string, unknown>, snapshot: HistorySnapshot, cid: string, staged: Map<string, MessageGroups>): LocatedConversation {
  const physicalKey = mapKey(journal, physical);
  const snapshotKey = mapKey(journal, snapshot.records);
  const key = physicalKey === undefined || snapshotKey === undefined
    ? undefined
    : `${physicalKey}\0${snapshotKey}\0${selectionKey(snapshot, cid)}`;
  const lru = key === undefined ? undefined : bucket(messageLocations, journal, HISTORY_LOCATION_CAPACITY);
  const hit = key === undefined || lru === undefined ? undefined : lru.get(key);
  if (hit !== undefined) {
    tally(journal).hits += 1;
    return hit;
  }
  const physicalMessages = materialize(physical, groupsOf(journal, physical, staged).get(cid) ?? [], cid);
  if (physicalMessages.length === 0 || physicalMessages.some((message, at) => message.index !== at)) throw corrupt();
  const selected: ConversationMessage[] = [];
  const prefix = cid === 'main' ? 'message:' : `message:${cid}:`;
  for (const id of groupsOf(journal, snapshot.records, staged).get(cid) ?? []) {
    const message = parseMessage(snapshot.records.get(id));
    const counterpart = physicalMessages[message.index];
    if (id !== `${prefix}${message.index}` || counterpart === undefined || !sameBody(journal, message, counterpart)) throw corrupt();
    selected.push(message);
  }
  selected.sort((left, right) => left.index - right.index);
  if (selected[0]?.index !== 0) throw corrupt();
  const located = { messages: selected, pairs: pairIndex(selected) };
  if (key !== undefined && lru !== undefined) lru.set(key, located);
  tally(journal).misses += 1;
  return located;
}

/** Copy and clear the location counters. An idle journal reports zeros. */
export function takeHistoryLocationWork(journal: SessionJournal): HistoryLocationWork {
  const current = tally(journal);
  const snapshot = { ...current };
  current.entries = 0;
  current.bytes = 0;
  current.hits = 0;
  current.misses = 0;
  return snapshot;
}

/** Retained locations. Grouping is not kept after a read, so `indexes` stays 0. Not a package API. */
export function historyLocationRetained(journal: SessionJournal): { locations: number; indexes: number } {
  return {
    locations: messageLocations.get(journal)?.size ?? 0,
    indexes: 0,
  };
}

/** Drop retained locations for one journal. The next read recomputes them. */
export function clearHistoryLocations(journal: SessionJournal): void {
  messageLocations.delete(journal);
}

/** Copy and clear the ask-snapshot counters. An idle journal reports zeros. */
export function takeAskSnapshotWork(journal: SessionJournal): AskSnapshotWork {
  const current = askTally(journal);
  const snapshot = { ...current };
  current.maps = 0;
  current.hits = 0;
  current.misses = 0;
  return snapshot;
}

/** Retained target prefixes. Eviction lowers this. Not a package API. */
export function askSnapshotRetained(journal: SessionJournal): number {
  return askSnapshots.get(journal)?.size ?? 0;
}

/** Drop retained ask prefixes for one journal. The next ask recomputes them. */
export function clearAskSnapshots(journal: SessionJournal): void {
  askSnapshots.delete(journal);
}

/** Parsed values, dependencies and verified message locations are retained. Authorization decisions are not.

    Message locations are remembered per journal for one fixed physical capture
    and history selection. Ask target prefixes are remembered per journal for
    one filtered ancestor set and `historyUntilCommit`. Neither reuse includes
    the grant: every visit still asks the host. A bounded consumer (the input
    observation) subclasses this reader to charge the temporary copies it
    retains and to stop the remaining grants of one closure once it has ended;
    the source, prepared and closure rules stay exactly the accepted ones. */
export class FactRead {
  private readonly prepared = new Map<string, unknown>();
  private readonly dependencies = new Map<string, readonly FactProducer[]>();
  private readonly artifacts = new Map<string, Buffer>();
  /** Artifact values already decoded for this reader, by reference and size. */
  private readonly decoded = new Map<string, unknown>();
  /** Target maps this authorize already built. Released when the batch ends. */
  private askHold: Map<string, Map<string, unknown>> | null = null;
  /** Message id groups for the read in progress. Dropped when that read returns. */
  private grouping: Map<string, MessageGroups> | null = null;
  constructor(private readonly session: Session, private readonly physical: ReadonlyMap<string, unknown>) {}

  checkOpenOwner(): void {
    requireMetadataOpen(this.session);
    const fixed = this.physical.get('session');
    if (!isJsonObject(fixed) || !isJsonObject(fixed.owner) || typeof fixed.owner.namespace !== 'string' || typeof fixed.owner.id !== 'string') throw corrupt();
    const principal = this.session.principal;
    if (!isJsonObject(principal) || principal.namespace !== fixed.owner.namespace || principal.id !== fixed.owner.id) throw new ServiceError('forbidden', 403);
  }

  authorize(producers: readonly FactProducer[]): void {
    this.withGrouping(() => {
      const opened = this.askHold === null;
      if (opened) this.askHold = new Map();
      try {
        const done = new Set<string>();
        for (const producer of producers) this.visit(producer, new Set(), done);
      } finally {
        if (opened) this.askHold = null;
      }
    });
  }

  /** Share message grouping for this read only.

      A nested history read joins the grouping authorize already opened.
      The map is dropped when the outermost read returns, so a later call
      cannot reuse an id list. */
  private withGrouping<T>(body: () => T): T {
    if (this.grouping !== null) return body();
    this.grouping = new Map();
    try {
      return body();
    } finally {
      this.grouping = null;
    }
  }

  private visit(producer: FactProducer, visiting: Set<string>, done: Set<string>): void {
    const { snapshot, call } = producer;
    if (visiting.has(call.callRef)) throw corrupt();
    const identity = serialize([snapshot.branchId, snapshot.head, snapshot.untilCommit, call.callRef]);
    if (done.has(identity)) return;
    this.checkPair(producer);
    if (call.prepared == null && call.evidence == null) { done.add(identity); return; }
    const sources = loggedToolSources(snapshot.records, call.name);
    if (call.prepared == null) throw corrupt();
    if (!this.prepared.has(identity)) {
      let value: unknown = call.prepared;
      if (isJsonObject(value) && 'preparedRef' in value) {
        if (Object.keys(value).length !== 2 || !('bytes' in value)) throw corrupt();
        this.read(sources);
        value = this.artifact(value.preparedRef, value.bytes);
      }
      this.prepared.set(identity, value);
    }
    const prepared = this.prepared.get(identity);
    this.read(sources, { name: call.name, arguments: prepared });
    if (!this.dependencies.has(identity)) this.dependencies.set(identity, this.materials(producer, prepared));
    visiting.add(call.callRef);
    for (const dependency of this.dependencies.get(identity)!) this.visit(dependency, visiting, done);
    visiting.delete(call.callRef);
    done.add(identity);
  }

  authorizeModel(model: string): void {
    this.read([], undefined, model);
  }

  private read(sources: readonly string[], tool?: { name: string; arguments: unknown }, model?: string): void {
    // One closure may ask for several grants in a row; a bounded consumer that
    // ended stops the remaining ones instead of only the final delivery.
    this.guard();
    try {
      this.checkOpenOwner();
      const decision = authorityDecision(this.session.authorize, {
        action: 'read', channel: this.session.channel.name, sessionId: this.session.sessionId,
        principal: this.session.principal, sources: [...sources], ...(tool === undefined ? {} : { tool: clone(tool) }),
        ...(model === undefined ? {} : { model }),
      });
      this.checkOpenOwner();
      if (decision === false) throw new ServiceError('forbidden', 403);
      if (decision !== true) throw new ServiceError('authorization-unavailable', 503);
    } finally {
      this.guard();
    }
  }

  /** Called before and after every grant; a bounded consumer overrides it. */
  protected guard(): void {}

  /** Count one retained temporary copy; only a bounded consumer overrides it. */
  protected retain(_bytes: number): void {}

  /** Interpret one captured main-history prefix without making an authority decision. */
  historyProducers(snapshot: HistorySnapshot, conversationId: string, selected?: readonly ConversationMessage[]): FactProducer[] {
    const producers = new Map<string, FactProducer>();
    for (const message of selected ?? this.historyMessages(snapshot, conversationId)) {
      const refs = [...(message.toolCalls ?? []).map(entry => entry.callRef), ...(message.callRef === undefined ? [] : [message.callRef])];
      for (const ref of refs) {
        const saved = snapshot.records.get(`call:${ref}`);
        if (saved === undefined && message.role === 'assistant') continue;
        const call = parseCall(ref, saved);
        if (call.turnId !== message.turnId) throw corrupt();
        producers.set(ref, { snapshot, call, conversationId });
      }
    }
    return [...producers.values()];
  }

  /** Read only after authorize() has qualified this exact producer and closure. */
  valueBytes(producer: FactProducer, field: 'arguments' | 'evidence'): Buffer {
    const call = producer.call;
    const saved = field === 'arguments' ? call.prepared : call.evidence;
    if (saved == null) throw new ServiceError('tool-value-not-found', 404);
    if (field === 'arguments') {
      if (isJsonObject(saved) && 'preparedRef' in saved) return this.artifactData(saved.preparedRef, saved.bytes);
      return this.inlineBytes(saved);
    }
    if (!isJsonObject(saved)) throw corrupt();
    if (Object.keys(saved).length === 1 && 'value' in saved) return this.inlineBytes(saved.value);
    if (Object.keys(saved).length === 2 && 'artifactRef' in saved && 'bytes' in saved) return this.artifactData(saved.artifactRef, saved.bytes);
    throw corrupt();
  }

  private inlineBytes(value: unknown): Buffer {
    try { return Buffer.from(serialize(value), 'utf8'); } catch { throw corrupt(); }
  }

  /** Retain original JSON bytes; decoding is only for prepared authorization/closure. */
  private artifactData(ref: unknown, bytes: unknown): Buffer {
    if (typeof ref !== 'string' || !/^[0-9a-f]{64}$/.test(ref) || !count(bytes)) throw corrupt();
    const held = this.artifacts.get(ref);
    if (held !== undefined) {
      if (held.length !== bytes) throw corrupt();
      return held;
    }
    let data: Buffer;
    try {
      data = artifactBytes(artifactsDirOf(this.session.journal.path), ref);
      JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(data));
    } catch { throw corrupt(); }
    if (data.length !== bytes) throw corrupt();
    // Only a copy this reader actually adds is charged; a reference read again
    // by another callRef borrows the retained bytes instead. The charge sits
    // outside the read's own normalization: a bounded consumer's verdict on
    // this copy (over budget) is not corruption of the saved body.
    this.retain(data.length);
    this.artifacts.set(ref, data);
    return data;
  }

  private artifact(ref: unknown, bytes: unknown): unknown {
    if (typeof ref !== 'string' || !count(bytes)) throw corrupt();
    const identity = `${ref}:${String(bytes)}`;
    if (this.decoded.has(identity)) return this.decoded.get(identity);
    const value: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(this.artifactData(ref, bytes))) as unknown;
    // One saved body decodes to one retained value: a later callRef or
    // evidence read of the same artifact borrows this parsed value.
    this.retain(bytes);
    this.decoded.set(identity, value);
    return value;
  }

  private evidence(saved: CallEvidence): unknown {
    if (!isJsonObject(saved)) throw corrupt();
    if (Object.keys(saved).length === 1 && 'value' in saved) return saved.value;
    if (Object.keys(saved).length === 2 && 'artifactRef' in saved && 'bytes' in saved) return this.artifact(saved.artifactRef, saved.bytes);
    throw corrupt();
  }

  private materials(producer: FactProducer, prepared: unknown): readonly FactProducer[] {
    const { snapshot, call } = producer;
    if (call.name === 'read_artifact') return this.artifactProducer(producer, prepared);
    if (call.evidence == null) return [];
    if (call.name === 'conversation_observe') {
      const evidence = this.evidence(call.evidence);
      if (!isJsonObject(evidence) || !Array.isArray(evidence.items)) throw corrupt();
      return evidence.items.flatMap(item => {
        if (!isJsonObject(item) || typeof item.conversationId !== 'string' || item.conversationId === '') throw corrupt();
        const messages = observedMessages(this.historyMessages(snapshot, item.conversationId), item);
        return this.receiptProducers(snapshot, messages, item.conversationId);
      });
    }
    if (call.name === 'conversation_message' && isJsonObject(prepared) && prepared.mode === 'ask') return this.ask(producer, prepared);
    return [];
  }

  /** Original message keys, checked against the pre-callback physical capture.

      The array is a shallow copy of the cached location. Callers may reorder
      that copy; they must not treat it as a private mutable buffer of record
      objects, which still alias the captured maps. */
  historyMessages(snapshot: HistorySnapshot, cid: string): ConversationMessage[] {
    return this.withGrouping(() => [...this.locate(snapshot, cid).messages]);
  }

  private locate(snapshot: HistorySnapshot, cid: string): LocatedConversation {
    const staged = this.grouping;
    if (staged === null) throw new Error('message grouping is only available during a read');
    return locateConversation(this.session.journal, this.physical, snapshot, cid, staged);
  }

  /** Check dependency declarations/receipts without requiring a succeeded pairing.

      The declaration and receipt positions come from the cached location.
      This still compares them to the call in hand, and it does not walk the
      conversation again. */
  private checkPair(producer: FactProducer): void {
    const { call } = producer;
    const pair = this.locate(producer.snapshot, producer.conversationId).pairs.get(call.callRef);
    const declarations = pair?.declarations ?? [];
    const receipts = pair?.receipts ?? [];
    if (declarations.length > 1 || receipts.length > 1) throw corrupt();
    for (const { message, entry } of declarations) if (message.turnId !== call.turnId || entry.name !== call.name) throw corrupt();
    for (const message of receipts) if (message.turnId !== call.turnId || message.name !== call.name || typeof message.isError !== 'boolean') throw corrupt();
    if (declarations.length > 0 && receipts.length > 0 && declarations[0].message.index >= receipts[0].index) throw corrupt();
  }

  /** Observe/ask material is the actually consumed receipt prefix, not later calls. */
  private receiptProducers(snapshot: HistorySnapshot, messages: readonly ConversationMessage[], cid: string): FactProducer[] {
    const producers: FactProducer[] = [];
    for (const message of messages) {
      if (message.role !== 'tool' || message.callRef === undefined) continue;
      const call = parseCall(message.callRef, snapshot.records.get(`call:${message.callRef}`));
      if (call.turnId !== message.turnId || call.name !== message.name) throw corrupt();
      producers.push({ snapshot, call, conversationId: cid });
    }
    return producers;
  }

  /** Earliest physical declaration/receipt owns the reference, before this call. */
  private artifactProducer(producer: FactProducer, prepared: unknown): FactProducer[] {
    const { snapshot, call, conversationId } = producer;
    if (!isJsonObject(prepared) || typeof prepared.artifactRef !== 'string') throw corrupt();
    const seen = new Set<string>();
    for (const message of this.historyMessages(snapshot, conversationId)) {
      const refs = [...(message.toolCalls ?? []).map(entry => entry.callRef), ...(message.callRef === undefined ? [] : [message.callRef])];
      for (const ref of refs) {
        if (ref === call.callRef) {
          if (call.evidence == null) return [];
          throw corrupt();
        }
        if (seen.has(ref)) continue;
        seen.add(ref);
        const saved = snapshot.records.get(`call:${ref}`);
        // A declaration may be committed before any call has been interpreted.
        if (saved === undefined && message.role === 'assistant') continue;
        const candidate = parseCall(ref, saved);
        if (candidate.turnId !== message.turnId) throw corrupt();
        if (ownedRefs(candidate).includes(prepared.artifactRef)) return [{ snapshot, call: candidate, conversationId }];
      }
    }
    if (call.evidence == null) return [];
    throw corrupt();
  }

  /** The serial dispatch window identifies exactly one original frozen ask. */
  private ask(producer: FactProducer, prepared: Record<string, unknown>): FactProducer[] {
    const { snapshot, call, conversationId } = producer;
    const history = this.historyMessages(snapshot, conversationId);
    const declaration = history.filter(message => message.toolCalls?.some(entry => entry.callRef === call.callRef));
    const receipts = history.filter(message => message.role === 'tool' && message.callRef === call.callRef);
    if (declaration.length !== 1 || receipts.length !== 1) throw corrupt();
    const entries = declaration[0].toolCalls!;
    const at = entries.findIndex(entry => entry.callRef === call.callRef);
    const previous = at === 0 ? declaration[0] : history.find(message => message.role === 'tool' && message.callRef === entries[at - 1].callRef);
    if (previous === undefined) throw corrupt();
    const ownerKeys = new Set<string>();
    for (const [id, request] of snapshot.records) {
      if (id.startsWith('request:') && isJsonObject(request) && request.purpose === 'answer' && isJsonObject(request.owner)
        && request.owner.turnId === call.turnId && request.owner.submissionId === call.requestId
        && typeof request.owner.conversationKey === 'string') ownerKeys.add(request.owner.conversationKey);
    }
    if (ownerKeys.size !== 1) throw corrupt();
    const senderKey = [...ownerKeys][0];
    const prefix = conversationId === 'main' ? 'message:' : `message:${conversationId}:`;
    const requests: Record<string, unknown>[] = [];
    let inside = false;
    let ended = false;
    for (const [id, request] of snapshot.records) {
      if (id === `${prefix}${previous.index}`) { inside = true; continue; }
      if (id === `${prefix}${receipts[0].index}`) { ended = true; break; }
      if (!inside || !id.startsWith('request:') || !isJsonObject(request) || request.purpose !== 'ask' || !isJsonObject(request.owner)) continue;
      if (request.owner.turnId === call.turnId && request.owner.submissionId === call.requestId
        && request.owner.conversationKey === senderKey) requests.push(request);
    }
    if (!inside || !ended || requests.length !== 1) throw corrupt();
    const request = requests[0];
    const frozen = request.messages;
    if (!Array.isArray(frozen) || frozen.length < 3) throw corrupt();
    const instruction = frozen.at(-2);
    const question = frozen.at(-1);
    if (!isJsonObject(instruction) || instruction.role !== 'system' || instruction.content !== ASK_INSTRUCTION
      || !isJsonObject(question) || question.role !== 'user' || question.content !== prepared.content) throw corrupt();
    const untilCommit = request.historyUntilCommit;
    if (!count(untilCommit) || untilCommit < 1 || untilCommit > snapshot.untilCommit || typeof prepared.conversationId !== 'string') throw corrupt();
    const seqs = snapshot.seqs === null ? null : new Set([...snapshot.seqs].filter(seq => seq <= untilCommit));
    const original: HistorySnapshot = { ...snapshot, untilCommit, seqs, records: this.targetHistory(seqs, untilCommit) };
    const target = sourceMessages(original.records, this.historyMessages(original, prepared.conversationId), frozen.slice(0, -2), prepared.conversationId);
    checkPairing(target);
    return this.receiptProducers(original, target, prepared.conversationId);
  }

  /** One cloned prefix for this journal, seq set and upper bound.

      The hold outlives LRU eviction for the rest of this authorize, so a
      page that repeats a selection still shares one map after the bounded
      cache has turned over. A different journal never sees it. The map is
      read in place; ask does not copy it again. */
  private targetHistory(seqs: ReadonlySet<number> | null, untilCommit: number): Map<string, unknown> {
    const journal = this.session.journal;
    const key = askSelectionKey(seqs, untilCommit);
    const lru = bucket(askSnapshots, journal, ASK_SNAPSHOT_CAPACITY);
    const held = this.askHold?.get(key);
    if (held !== undefined) {
      askTally(journal).hits += 1;
      lru.set(key, held);
      return held;
    }
    const hit = lru.get(key);
    if (hit !== undefined) {
      askTally(journal).hits += 1;
      this.askHold?.set(key, hit);
      return hit;
    }
    const records = journal.snapshot({ ...(seqs === null ? {} : { seqs }), untilSeq: untilCommit });
    const work = askTally(journal);
    work.maps += 1;
    work.misses += 1;
    lru.set(key, records);
    this.askHold?.set(key, records);
    return records;
  }
}
