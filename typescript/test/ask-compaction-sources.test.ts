/** Real asks keep their target's adopted projection and original source version. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { LoopChannel } from '../src/definitions/loopChannel.js';
import type { WorkflowChannel, WorkflowChannelInput } from '../src/definitions/workflowChannel.js';
import {
  HEADINGS, NOTE, adopted, checkSummary, closedRange, compactionKey,
  newCompaction, replacementMessages, summaryInput,
} from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest, RequestPurpose } from '../src/core/model/request.js';
import type { ModelEvent, ModelMessage, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { closedStepEnds } from '../src/records/closure.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { captureHistory, readContext, readHistory } from '../src/session/history.js';
import type { ContextHistory } from '../src/session/history.js';
import type { Access, Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const PARENT = 'Investigate the frozen sources.';
const CHILD = 'Read the frozen parent.';
const QUESTION = 'What was already established?';
const MATERIAL = 'Keep this original question verbatim.';
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

type Step = {
  started?: () => void;
  gate?: Promise<void>;
  result: ModelEvent | ((request: ModelRequest) => ModelEvent);
};

function tool(name: string, args: Record<string, unknown>): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'provider-reused', name, arguments: JSON.stringify(args) }] };
}

class Lane {
  constructor(private readonly steps: Step[]) {}

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const step = this.steps.shift();
    assert.ok(step !== undefined, 'unexpected dispatch on a spent conversation lane');
    step.started?.();
    if (step.gate !== undefined) {
      const cancelled = Promise.withResolvers<void>();
      const abort = () => cancelled.resolve();
      signal.addEventListener('abort', abort, { once: true });
      try {
        if (!signal.aborted) await Promise.race([step.gate, cancelled.promise]);
        if (signal.aborted) return;
      } finally { signal.removeEventListener('abort', abort); }
    }
    yield typeof step.result === 'function' ? step.result(request) : step.result;
  }
}

class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  readonly askSeen = Promise.withResolvers<void>();

  constructor(private readonly parent: Lane, private readonly child: Lane) {}

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    if (request.payload.messages.at(-2)?.content === ASK_INSTRUCTION) {
      this.askSeen.resolve();
      yield { type: 'result', text: 'The frozen evidence is established.', stop: 'stop' };
      return;
    }
    const prefix = request.payload.messages[0]?.content ?? '';
    assert.ok(prefix.includes(PARENT) || prefix.includes(CHILD));
    yield* (prefix.includes(CHILD) ? this.child : this.parent).stream(request, signal);
  }
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-ask-sources-'));
  readonly servers: AgentServer[] = [];
  readonly reads: Access[] = [];
  readonly denied = new Set<string>();
  readonly unavailable = new Set<string>();

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await bounded(server.close());
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(channel: WorkflowChannel | LoopChannel, protocol: ProviderProtocol, sessionId: string = randomUUID()) {
    const fetch = defineTool({
      name: 'fetch', description: 'Read original material.', sources: ['notes'],
      parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] },
      execute: args => args,
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [fetch], protocol,
      authorize: access => {
        if (access.action === 'read' && access.tool?.name === 'fetch') {
          this.reads.push(access);
          const resource = (access.tool.arguments as { resource: string }).resource;
          return this.unavailable.has(resource) ? null : !this.denied.has(resource);
        }
        return true;
      },
      resolveCredential: () => 'secret',
    }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  }

  resources(): string[] {
    return this.reads.map(access => (access.tool?.arguments as { resource: string }).resource);
  }
}

function channelFor(kind: 'workflow' | 'loop'): WorkflowChannel | LoopChannel {
  const common: WorkflowChannelInput = {
    name: 'probe', version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: PARENT, tools: ['fetch'], end: END } } },
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { reader: { model: 'prov/text', instructions: CHILD, end: END } } },
    initial: content => ({ question: content }),
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save(await ctx.investigate('work', 'probe', MATERIAL));
      else ctx.finish(progress.saved['1']);
    },
  };
  return kind === 'loop' ? defineLoopChannel({ ...common, intervalMs: 3_600_000 }) : defineWorkflowChannel(common);
}

async function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([Promise.resolve(promise), new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('ask source test exceeded 3s bound')), 3_000);
    })]);
  } finally { clearTimeout(timer); }
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

/** Equivalent adoption boundary: real originals/closure/context helpers and Journal batches. */
function adoptRange(session: Session, key: string, to: number, label: string) {
  const snapshot = captureHistory(session);
  const prepared = readContext(session, snapshot, key);
  const conversation = snapshot.records.get(key);
  assert.ok(isJsonObject(conversation) && typeof conversation.conversationId === 'string');
  const conversationId = conversation.conversationId;
  const ends = closedStepEnds(prepared.records, key, prepared.original).filter(end => end <= to);
  const span = closedRange(conversationId, {
    messages: prepared.original, closedEnds: new Set(ends), keepRecent: 1,
    ...(prepared.compaction === null ? {} : { previous: prepared.compaction }),
  });
  assert.ok(span !== null);
  assert.equal(span.to, to);
  const template = [...snapshot.records].findLast(([id, value]) => id.startsWith('request:') && isJsonObject(value) && value.purpose === 'answer' && isJsonObject(value.owner) && value.owner.conversationKey === key)?.[1] as FrozenRequest | undefined;
  assert.ok(template !== undefined);
  const freeze = (purpose: RequestPurpose, messages: ModelMessage[], tools?: FrozenRequest['tools']) => buildRequest(
    { model: template.model, sampling: { maxOutputTokens: template.maxOutputTokens } },
    { provider: session.provider, entry: session.model }, messages,
    { origin: template.origin, purpose, owner: template.owner }, tools,
  );
  // The real writers clone the actual History preparation source before dispatch:
  // source and replacement keep its five fields, the summary adds its own range.
  // Frozen payloads carry assistants that name their original answer, and the
  // codec resolves those identities through this saved source.
  const source = freeze('answer', buildInteractiveMessages(prepared.messages), template.tools);
  source.record.historySource = structuredClone(prepared.historySource);
  const input = summaryInput(prepared.original, conversationId, span, prepared.messages);
  const summary = freeze('summary', input.messages);
  summary.record.historySource = { ...structuredClone(prepared.historySource), range: { from: span.from, to: span.to } };
  const text = HEADINGS.map(heading => `${heading}\n${label}`).join('\n');
  assert.equal(checkSummary({ text, stop: 'stop', toolCalls: [] }, input.references).accepted, true);
  const record = newCompaction(source.ref, summary.ref, span, prepared.compaction === null ? {} : { previous: prepared.compaction.source });
  const replacement = freeze('answer', buildInteractiveMessages(replacementMessages(prepared.original, record, text)), template.tools);
  replacement.record.historySource = structuredClone(prepared.historySource);
  const adoption = adopted(record, replacement.ref);
  session.appendBusiness([
    { id: `request:${source.ref}`, value: { ...source.record, compactionAttempted: true } },
    { id: compactionKey(source.ref), value: record },
    { id: `request:${summary.ref}`, value: { ...summary.record, summaryFor: source.ref } },
  ]);
  session.appendBusiness([
    { id: compactionKey(source.ref), value: adoption },
    { id: `request:${replacement.ref}`, value: { ...replacement.record, replaces: source.ref, compactionAttempted: true } },
  ]);
  return adoption;
}

function contextValue(prepared: ContextHistory): Omit<ContextHistory, 'recheck'> {
  const { recheck: _recheck, ...value } = prepared;
  return value;
}

function originalMessages(session: Session) {
  // 片 4 hydrate：先翻转恢复窗口（一次公开读），再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return structuredClone(new Map([...session.journal.records].filter(([id]) => id.startsWith('message:'))));
}

function frozenRequests(session: Session) {
  session.journal.snapshot();
  return structuredClone(new Map([...session.journal.records].filter(([id]) => id.startsWith('request:'))));
}

for (const kind of ['loop', 'workflow'] as const) {
  test(`${kind} asks keep the prepared summary and original source rights through rolling adoption and cold replay`, async t => {
    const parentReady = Promise.withResolvers<void>();
    const childReady = Promise.withResolvers<void>();
    const askDone = Promise.withResolvers<void>();
    const expandedReady = Promise.withResolvers<void>();
    const parentRelease = Promise.withResolvers<void>();
    const askRelease = Promise.withResolvers<void>();
    const parentFinish = Promise.withResolvers<void>();
    const childFinish = Promise.withResolvers<void>();
    const parent = new Lane([
      { result: tool('fetch', { resource: 'prefix' }) },
      { result: tool('conversation_create', { key: 'reader', target: 'reader', material: 'Ask the parent about its evidence.' }) },
      { started: parentReady.resolve, gate: parentRelease.promise, result: tool('fetch', { resource: 'future' }) },
      { started: expandedReady.resolve, gate: parentFinish.promise, result: tool('end', { answer: 'parent done' }) },
    ]);
    const child = new Lane([
      { started: childReady.resolve, gate: askRelease.promise, result: request => {
        const match = /your parent conversation ID is ([^.;\s]+)/.exec(request.payload.messages[0].content);
        assert.ok(match !== null);
        return tool('conversation_message', { mode: 'ask', conversationId: match[1], content: QUESTION });
      } },
      { started: askDone.resolve, gate: childFinish.promise, result: tool('end', { answer: 'child done' }) },
    ]);
    const protocol = new Script(parent, child);
    const space = new Workspace(t);
    const channel = channelFor(kind);
    const first = space.open(channel, protocol);
    const session = first.session;
    const submission = await session.submit('r1', 'investigate');
    await bounded(Promise.all([parentReady.promise, childReady.promise]));
    const target = [...session.journal.records].find(([id]) => id.startsWith('conversation:investigation:'));
    assert.ok(target !== undefined);
    const [targetKey] = target;
    const reader = [...(session.delegation?.children.values() ?? [])][0];
    assert.ok(reader !== undefined);
    const readerKey = reader.record.key;
    const firstAdoption = adoptRange(session, targetKey, 4, 'first summary');
    const targetContext = readContext(session, captureHistory(session), targetKey);
    const expectedWire = buildInteractiveMessages(targetContext.messages);
    assert.equal(expectedWire.filter(message => message.content.startsWith(NOTE)).length, 1);
    assert.ok(expectedWire[1].content.includes('first summary'));

    askRelease.resolve();
    await bounded(protocol.askSeen.promise);
    const askEntry = [...session.journal.records].find(([id, value]) => id.startsWith('request:') && isJsonObject(value) && value.purpose === 'ask');
    assert.ok(askEntry !== undefined);
    const [askKey] = askEntry;
    const ask = structuredClone(askEntry[1]) as FrozenRequest;
    assert.deepEqual(ask.messages.slice(0, -2), expectedWire, 'ask samples the adopted projection, including complete wire fields');
    assert.equal(ask.tools, undefined);
    assert.deepEqual(ask.messages.slice(-2), [{ role: 'system', content: ASK_INSTRUCTION }, { role: 'user', content: QUESTION }]);
    assert.equal(ask.owner.conversationKey, readerKey);
    const declaration = expectedWire.find(message => message.role === 'assistant');
    const receipt = expectedWire.find(message => message.role === 'tool');
    assert.ok(declaration?.role === 'assistant' && declaration.toolCalls !== undefined && receipt?.role === 'tool');
    assert.equal(receipt.callId, declaration.toolCalls[0].id, 'the kept tool receipt preserves its provider identity');
    const rows = readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { seq: number; changes: { id: string }[] });
    const askCommit = rows.find(row => row.changes.some(change => change.id === askKey));
    assert.ok(askCommit !== undefined);
    assert.equal(ask.historyUntilCommit, askCommit.seq - 1, 'the real ask writer freezes the authorized physical upper bound');
    assert.ok(reader.drive !== null);
    const next = await bounded(Promise.race([
      askDone.promise.then(() => 'ready'),
      reader.drive.then(() => reader.record.code ?? reader.record.status),
    ]));
    assert.equal(next, 'ready', 'the ask reader must prepare its next request after committing the receipt');
    const askVersions = session.journal.versions(askKey);
    assert.equal(askVersions.length, 2);
    assert.deepEqual(askVersions[0].value, ask);
    const adoptedAsk = structuredClone(session.journal.records.get(askKey));
    assert.ok(isJsonObject(adoptedAsk));
    const { result: askResult, ...askMetadata } = adoptedAsk;
    assert.deepEqual(askMetadata, ask, 'ask adoption preserves its original metadata and frozen history upper bound');
    assert.deepEqual(askResult, {
      text: 'The frozen evidence is established.',
      blocks: [{ type: 'text', text: 'The frozen evidence is established.' }], stop: 'stop',
    });
    const askAttempts = [...session.journal.records.keys()]
      .filter(id => id.startsWith(`attempt:${askKey.slice('request:'.length)}:`))
      .flatMap(id => session.journal.versions(id))
      .filter(version => version.commitSeq === askVersions[1].commitSeq && isJsonObject(version.value) && version.value.status === 'succeeded');
    assert.equal(askAttempts.length, 1);
    const askAttempt = askAttempts[0].value;
    assert.ok(isJsonObject(askAttempt));
    assert.equal(askAttempt.responseRef, askKey.slice('request:'.length));
    assert.deepEqual(askResult, { text: askAttempt.text, blocks: askAttempt.blocks, stop: askAttempt.stop });
    assert.deepEqual(askVersions[1].value, adoptedAsk);
    space.reads.length = 0;
    const before = readContext(session, captureHistory(session), readerKey);
    assert.deepEqual(space.resources(), ['prefix']);
    const preparedState = structuredClone(contextValue(before));
    const originalPrefix = originalMessages(session);
    const originalRequests = frozenRequests(session);
    const originalRequestsSeq = session.journal.seq;

    parentRelease.resolve();
    await bounded(expandedReady.promise);
    space.denied.add('future');
    const prefixSnapshot = captureHistory(session);
    space.reads.length = 0;
    const prefix = readContext(session, prefixSnapshot, targetKey, 5);
    assert.equal(prefix.original.at(-1)?.index, 5);
    assert.deepEqual(space.resources(), ['prefix'], 'throughIndex limits only the initial target authorization');
    assert.throws(() => readContext(session, prefixSnapshot, targetKey), code('forbidden'));
    space.denied.delete('future');
    const secondAdoption = adoptRange(session, targetKey, 8, 'second summary');
    assert.equal(secondAdoption.previous, firstAdoption.source);
    assert.ok(readContext(session, captureHistory(session), targetKey).messages[1].content.includes('second summary'));
    const allOriginals = originalMessages(session);
    for (const [id, value] of originalPrefix) assert.deepEqual(allOriginals.get(id), value);
    let adoptedOriginals = 0;
    for (const [id, value] of originalRequests) {
      assert.ok(isJsonObject(value));
      const { result: originalResult, ...originalMetadata } = value;
      const revisions = session.journal.versions(id);
      assert.deepEqual(revisions.findLast(version => version.commitSeq <= originalRequestsSeq)?.value, value);
      for (const revision of revisions.filter(version => version.commitSeq > originalRequestsSeq)) {
        assert.ok(isJsonObject(revision.value));
        const { result, ...metadata } = revision.value;
        assert.deepEqual(metadata, originalMetadata, 'result adoption preserves every frozen request metadata field');
        if (originalResult !== undefined) assert.deepEqual(result, originalResult);
        else {
          assert.deepEqual(result, { text: '', blocks: [], stop: 'tools' });
          const ref = id.slice('request:'.length);
          const successes = [...session.journal.records.keys()]
            .filter(key => key.startsWith(`attempt:${ref}:`))
            .flatMap(key => session.journal.versions(key))
            .filter(version => version.commitSeq === revision.commitSeq && isJsonObject(version.value) && version.value.status === 'succeeded');
          assert.equal(successes.length, 1, 'new result shares exactly one original succeeded attempt batch');
          const attempt = successes[0].value;
          assert.ok(isJsonObject(attempt));
          assert.equal(attempt.responseRef, ref);
          assert.deepEqual(result, { text: attempt.text, blocks: attempt.blocks, stop: attempt.stop });
          adoptedOriginals += 1;
        }
      }
      const latest = revisions.at(-1)?.value;
      assert.deepEqual(session.journal.records.get(id), latest);
      if (revisions.every(version => version.commitSeq <= originalRequestsSeq)) assert.deepEqual(latest, value);
    }
    assert.equal(adoptedOriginals, 1, 'only the released parent request gains its protocol result');
    const requests = frozenRequests(session);
    space.denied.add('future');
    const bytes = readFileSync(session.journal.path);
    const calls = protocol.requests.length;
    const seq = session.journal.seq;

    for (const read of [() => before.recheck(), () => readContext(session, captureHistory(session), readerKey), () => prefix.recheck()]) {
      space.reads.length = 0;
      read();
      assert.deepEqual(space.resources(), ['prefix']);
      assert.ok(space.reads.every(access => access.sources?.length === 1 && access.sources[0] === 'notes'));
    }
    assert.deepEqual(readContext(session, captureHistory(session), readerKey).messages, before.messages);
    assert.deepEqual(contextValue(before), preparedState);
    for (const [rights, expected] of [[space.denied, 'forbidden'], [space.unavailable, 'authorization-unavailable']] as const) {
      rights.add('prefix');
      assert.throws(() => before.recheck(), code(expected));
      assert.throws(() => readContext(session, captureHistory(session), readerKey), code(expected));
      rights.delete('prefix');
    }

    if (kind === 'workflow') {
      const snapshot = captureHistory(session);
      for (const bound of [undefined, null, true, '1', 0, -1, 1.5, snapshot.untilCommit + 1]) {
        const records = new Map(snapshot.records);
        records.set(askKey, { ...ask, historyUntilCommit: bound });
        assert.throws(() => readHistory(session, { ...snapshot, records }, readerKey), code('corrupt-session'));
      }
      const unreachable = new Map(snapshot.records);
      unreachable.set(askKey, { ...ask, historyUntilCommit: 1 });
      assert.throws(() => readHistory(session, { ...snapshot, records: unreachable }, readerKey), code('conversation-forbidden'), 'the target must exist on the original bounded path');
      const changedWire = new Map(snapshot.records);
      changedWire.set(askKey, { ...ask, messages: ask.messages.map(message => message.role === 'tool' ? { ...message, callId: 'wrong-provider-id' } : message) });
      assert.throws(() => readHistory(session, { ...snapshot, records: changedWire }, readerKey), code('corrupt-session'));
    }
    assert.equal(session.journal.seq, seq);
    assert.equal(protocol.requests.length, calls);
    assert.deepEqual(readFileSync(session.journal.path), bytes);
    assert.deepEqual(session.journal.records.get(askKey), adoptedAsk);
    assert.deepEqual(frozenRequests(session), requests);
    assert.deepEqual(originalMessages(session), allOriginals);
    assert.throws(() => session.messages(), code('unsupported-capability'));

    let coldMessages = before.messages;
    let coldOriginals = allOriginals;
    if (kind === 'workflow') {
      space.denied.delete('future');
      childFinish.resolve();
      parentFinish.resolve();
      assert.equal((await bounded(submission.wait())).status, 'completed');
      await bounded(session.whenIdle());
      const points = session.safePoints();
      assert.ok(points.branch !== null);
      const checkpoint = points.items.findLast(point => point.kind === 'workflow-checkpoint');
      assert.ok(checkpoint !== undefined);
      const sibling = adoptRange(session, targetKey, 10, 'later sibling summary');
      const current = session.safePoints().branch;
      assert.ok(current !== null);
      const receipt = session.rewind({ operationId: 'fork-ask', pointId: checkpoint.pointId, expectedHead: current });
      const fork = captureHistory(session);
      assert.equal(fork.branchId, receipt.branch.branchId);
      assert.equal(fork.records.has(compactionKey(sibling.source)), false, 'the selected path excludes the later sibling adoption');
      assert.equal(readContext(session, fork, targetKey).compaction?.source, secondAdoption.source);
      coldMessages = readContext(session, fork, readerKey).messages;
      coldOriginals = originalMessages(session);
      space.denied.add('future');
      space.reads.length = 0;
      assert.deepEqual(readContext(session, captureHistory(session), readerKey).messages, coldMessages);
      assert.deepEqual(space.resources(), ['prefix'], 'inherited asks retain the earlier prepared source version');
    }
    await bounded(first.server.close());
    const coldProtocol = new Script(new Lane([]), new Lane([]));
    const cold = space.open(channel, coldProtocol, session.sessionId).session;
    const coldRequests = frozenRequests(cold);
    const coldBytes = readFileSync(cold.journal.path);
    space.reads.length = 0;
    assert.deepEqual(readContext(cold, captureHistory(cold), readerKey).messages, coldMessages);
    assert.deepEqual(space.resources(), ['prefix']);
    assert.deepEqual(cold.journal.records.get(askKey), adoptedAsk);
    assert.deepEqual(originalMessages(cold), coldOriginals);
    space.denied.add('prefix');
    assert.throws(() => readContext(cold, captureHistory(cold), readerKey), code('forbidden'));
    space.denied.delete('prefix');
    space.unavailable.add('prefix');
    assert.throws(() => readContext(cold, captureHistory(cold), readerKey), code('authorization-unavailable'));
    space.unavailable.delete('prefix');
    assert.deepEqual(readFileSync(cold.journal.path), coldBytes);
    assert.deepEqual(frozenRequests(cold), coldRequests);
    assert.equal(coldProtocol.requests.length, 0);
  });
}
