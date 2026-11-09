/** Current read qualification for one fixed page's original material closure. */
import { artifactBytes, artifactsDirOf, serialize } from '../core/tool/evidence.js';
import { ownedRefs } from '../core/tool/arguments.js';
import { parseCall } from '../core/tool/records.js';
import type { CallRecord, CallEvidence } from '../core/tool/records.js';
import { parseMessage, checkPairing } from '../core/conversation/conversation.js';
import type { ConversationMessage } from '../core/conversation/conversation.js';
import { ASK_INSTRUCTION } from '../core/conversation/delegation/message.js';
import { sourceMessages } from '../core/context/compaction.js';
import { ServiceError } from '../errors/serviceError.js';
import { toolSources } from '../records/readSources.js';
import { clone, isJsonObject } from '../util/json.js';
import { observedMessages } from './history.js';
import type { HistorySnapshot } from './history.js';
import { authorityDecision } from './session.js';
import type { Session } from './session.js';
import { requireMetadataOpen } from './usage.js';

export type FactProducer = { snapshot: HistorySnapshot; call: CallRecord; conversationId: string };
const corrupt = () => new ServiceError('corrupt-session', 503);
const count = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;

/** Only parsed values/dependencies are retained, never authorization decisions.

    A bounded consumer (the input observation) subclasses this reader to charge
    the temporary copies it retains and to stop the remaining grants of one
    closure once it has ended; the source, prepared and closure rules stay
    exactly the accepted ones. */
export class FactRead {
  private readonly prepared = new Map<string, unknown>();
  private readonly dependencies = new Map<string, readonly FactProducer[]>();
  private readonly artifacts = new Map<string, Buffer>();
  /** Artifact values already decoded for this reader, by reference and size. */
  private readonly decoded = new Map<string, unknown>();
  constructor(private readonly session: Session, private readonly physical: ReadonlyMap<string, unknown>) {}

  checkOpenOwner(): void {
    requireMetadataOpen(this.session);
    const fixed = this.physical.get('session');
    if (!isJsonObject(fixed) || !isJsonObject(fixed.owner) || typeof fixed.owner.namespace !== 'string' || typeof fixed.owner.id !== 'string') throw corrupt();
    const principal = this.session.principal;
    if (!isJsonObject(principal) || principal.namespace !== fixed.owner.namespace || principal.id !== fixed.owner.id) throw new ServiceError('forbidden', 403);
  }

  authorize(producers: readonly FactProducer[]): void {
    const done = new Set<string>();
    for (const producer of producers) this.visit(producer, new Set(), done);
  }

  private visit(producer: FactProducer, visiting: Set<string>, done: Set<string>): void {
    const { snapshot, call } = producer;
    if (visiting.has(call.callRef)) throw corrupt();
    const identity = serialize([snapshot.branchId, snapshot.head, snapshot.untilCommit, call.callRef]);
    if (done.has(identity)) return;
    this.checkPair(producer);
    if (call.prepared == null && call.evidence == null) { done.add(identity); return; }
    const sources = toolSources(snapshot.records, call.name);
    if (sources === undefined) throw new ServiceError('authorization-unavailable', 503);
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

  /** Original message keys, checked against the pre-callback physical capture. */
  historyMessages(snapshot: HistorySnapshot, cid: string): ConversationMessage[] {
    const prefix = cid === 'main' ? 'message:' : `message:${cid}:`;
    const selected: ConversationMessage[] = [];
    const physical: ConversationMessage[] = [];
    for (const [id, value] of this.physical) {
      if (!id.startsWith(prefix) || !/^\d+$/.test(id.slice(prefix.length))) continue;
      const message = parseMessage(value);
      if (id !== `${prefix}${message.index}`) throw corrupt();
      physical.push(message);
    }
    physical.sort((a, b) => a.index - b.index);
    if (physical.length === 0 || physical.some((message, at) => message.index !== at)) throw corrupt();
    for (const [id, value] of snapshot.records) {
      if (!id.startsWith(prefix) || !/^\d+$/.test(id.slice(prefix.length))) continue;
      const message = parseMessage(value);
      if (id !== `${prefix}${message.index}` || physical[message.index] === undefined
        || serialize(message) !== serialize(physical[message.index])) throw corrupt();
      selected.push(message);
    }
    selected.sort((a, b) => a.index - b.index);
    if (selected[0]?.index !== 0) throw corrupt();
    return selected;
  }

  /** Check dependency declarations/receipts without requiring a succeeded pairing. */
  private checkPair(producer: FactProducer): void {
    const { snapshot, call, conversationId } = producer;
    const history = this.historyMessages(snapshot, conversationId);
    const declarations = history.flatMap(message => (message.toolCalls ?? []).filter(entry => entry.callRef === call.callRef).map(entry => ({ message, entry })));
    const receipts = history.filter(message => message.role === 'tool' && message.callRef === call.callRef);
    if (declarations.length > 1 || receipts.length > 1) throw corrupt();
    for (const { message, entry } of declarations) if (message.turnId !== call.turnId || entry.name !== call.name) throw corrupt();
    for (const message of receipts) if (message.turnId !== call.turnId || message.name !== call.name || typeof message.isError !== 'boolean') throw corrupt();
    if (declarations.length && receipts.length && declarations[0].message.index >= receipts[0].index) throw corrupt();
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
    const original: HistorySnapshot = { ...snapshot, untilCommit, seqs,
      records: this.session.journal.snapshot({ ...(seqs === null ? {} : { seqs }), untilSeq: untilCommit }) };
    const target = sourceMessages(original.records, this.historyMessages(original, prepared.conversationId), frozen.slice(0, -2), prepared.conversationId);
    checkPairing(target);
    return this.receiptProducers(original, target, prepared.conversationId);
  }
}
