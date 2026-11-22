/** S4 History preparation over real sessions and Journal compaction batches.
 * Summary sampling and execution adoption remain consumer integration coverage;
 * these fixtures use the real context rules and atomic business commit boundary.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import {
  HEADINGS, NOTE, adopted, checkSummary, closedRange, compactionKey,
  newCompaction, projectMessages, replacementMessages, summaryInput,
} from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { CONVERSATION_KEY } from '../src/core/conversation/conversation.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest, RequestPurpose } from '../src/core/model/request.js';
import type { ModelMessage, ProviderProtocol } from '../src/llm/types.js';
import { closedStepEnds } from '../src/records/closure.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { captureHistory, readContext, readHistory } from '../src/session/history.js';
import type { ContextHistory } from '../src/session/history.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { PRINCIPAL, PROVIDER, ScriptProtocol, ScriptedProtocol } from './fakes.js';

function bounded<T>(promise: PromiseLike<T>): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('history compaction test exceeded 3s bound')), 3_000);
    void Promise.resolve(promise).then(value => { clearTimeout(timer); resolve(value); }, error => { clearTimeout(timer); reject(error); });
  });
}

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-history-compaction-'));
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await bounded(server.close());
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ProviderProtocol, options: { channel?: Channel; sessionId?: string; authorize?: Authorize; tools?: readonly ToolDefinition[] } = {}): { server: AgentServer; session: Session } {
    const channel = options.channel ?? defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.',
      sampling: { maxOutputTokens: 256 }, tools: (options.tools ?? []).map(tool => tool.name),
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: options.tools ?? [],
      protocol, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret',
    }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId: options.sessionId ?? randomUUID(), principal: PRINCIPAL }) };
  }
}

async function completed(session: Session, content: string): Promise<void> {
  assert.equal((await bounded((await session.submit(content, content)).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

/** Prepare real frozen requests and an unadopted fact, then expose its atomic adoption. */
function stageCompaction(session: Session, to: number, label: string, key = CONVERSATION_KEY) {
  const snapshot = captureHistory(session);
  const original = readHistory(session, snapshot, key);
  const conversation = snapshot.records.get(key);
  assert.ok(isJsonObject(conversation) && typeof conversation.conversationId === 'string');
  const conversationId = conversation.conversationId;
  const projection = projectMessages(snapshot.records, original, conversationId);
  const ends = closedStepEnds(snapshot.records, key, original).filter(end => end <= to);
  const span = closedRange(conversationId, {
    messages: original, closedEnds: new Set(ends), keepRecent: 1,
    ...(projection.compaction === null ? {} : { previous: projection.compaction }),
  });
  assert.ok(span !== null);
  assert.equal(span.to, to, 'the fixture must use a legal closed physical boundary');
  const entry = [...snapshot.records].findLast(([id, value]) => id.startsWith('request:') && isJsonObject(value) && value.purpose === 'answer' && isJsonObject(value.owner) && value.owner.conversationKey === key);
  assert.ok(entry !== undefined);
  const template = entry[1] as FrozenRequest;
  const freeze = (purpose: RequestPurpose, messages: ModelMessage[], tools?: FrozenRequest['tools']) => buildRequest(
    { model: template.model, sampling: { maxOutputTokens: template.maxOutputTokens } },
    { provider: session.provider, entry: session.model }, messages,
    { origin: template.origin, purpose, owner: template.owner }, tools,
  );
  // The real answer/summary writers clone the actual History preparation source
  // before dispatch. Frozen payloads may carry assistants that name their original
  // answer, and the codec resolves their identity through this saved source.
  const historySource = {
    branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit,
    conversationKey: key, conversationId,
  };
  const source = freeze('answer', buildInteractiveMessages(projection.messages), template.tools);
  source.record.historySource = structuredClone(historySource);
  const input = summaryInput(original, conversationId, span);
  const summary = freeze('summary', input.messages);
  summary.record.historySource = { ...structuredClone(historySource), range: { from: span.from, to: span.to } };
  const text = HEADINGS.map(heading => `${heading}\n${label}`).join('\n') + `\n[ref:${span.fromMessage}]`;
  const verdict = checkSummary({ text, stop: 'stop', toolCalls: [] }, input.references);
  assert.equal(verdict.accepted, true);
  const record = newCompaction(source.ref, summary.ref, span, projection.compaction === null ? {} : { previous: projection.compaction.source });
  session.appendBusiness([
    { id: `request:${source.ref}`, value: { ...source.record, compactionAttempted: true } },
    { id: compactionKey(source.ref), value: record },
    { id: `request:${summary.ref}`, value: { ...summary.record, summaryFor: source.ref } },
  ]);
  return {
    record,
    text,
    adopt(): CompactionRecord {
      const replacement = freeze('answer', buildInteractiveMessages(replacementMessages(original, record, text)), template.tools);
      // The real replacement writer deep-copies the source answer's own source
      // and adds no summary range.
      replacement.record.historySource = structuredClone(historySource);
      const adoption = adopted(record, replacement.ref);
      session.appendBusiness([
        { id: compactionKey(source.ref), value: adoption },
        { id: `request:${replacement.ref}`, value: { ...replacement.record, replaces: source.ref, compactionAttempted: true } },
      ]);
      return adoption;
    },
  };
}

function blocks(messages: readonly { content: string }[]) {
  return messages.filter(message => message.content.startsWith(NOTE + '\n\n'));
}

function contextValue(context: ContextHistory): Omit<ContextHistory, 'recheck'> {
  const { recheck, ...value } = context;
  assert.equal(typeof recheck, 'function');
  return value;
}

test('one preparation fixes records, original and one adopted block while public pages retain raw messages', async t => {
  let duringRead: (() => void) | undefined;
  const protocol = new ScriptProtocol();
  const { session } = new Workspace(t).open(protocol, { authorize: access => {
    if (access.action === 'read' && access.tool === undefined) {
      const effect = duringRead;
      duringRead = undefined;
      effect?.();
    }
    return true;
  } });
  for (const input of ['A1', 'A2', 'A3']) await completed(session, input);
  const raw = session.messages().messages;
  const originalRequests = structuredClone([...session.journal.records].filter(([id]) => id.startsWith('request:')));
  const first = stageCompaction(session, 3, 'first summary');
  const beforeAdoption = captureHistory(session);
  let adoptedFirst: CompactionRecord | undefined;
  duringRead = () => { adoptedFirst = first.adopt(); };
  const unadopted = readContext(session, beforeAdoption);
  assert.ok(adoptedFirst !== undefined, 'the current read callback really committed a later adoption');
  assert.deepEqual(Object.keys(unadopted).sort(), ['compaction', 'historySource', 'messages', 'original', 'recheck', 'records', 'untilCommit']);
  assert.equal(unadopted.records, beforeAdoption.records);
  assert.equal(unadopted.untilCommit, beforeAdoption.untilCommit);
  assert.equal(unadopted.compaction, null);
  assert.deepEqual(unadopted.messages, unadopted.original, 'authorization cannot make preparation recapture the latest adoption');

  const fixed = captureHistory(session);
  const prepared = readContext(session, fixed);
  assert.equal(prepared.records, fixed.records);
  assert.deepEqual(prepared.original, readHistory(session, fixed));
  assert.deepEqual(prepared.compaction, adoptedFirst);
  assert.equal(prepared.compaction?.historyId, 'main', 'main uses the record id, not its conversation key');
  assert.equal(blocks(prepared.messages).length, 1);
  assert.ok(blocks(prepared.messages)[0].content.includes(first.text));
  assert.ok(blocks(prepared.messages)[0].content.includes('[ref:message:1]'));
  assert.ok(blocks(prepared.messages)[0].content.endsWith('\nA1'));
  assert.deepEqual(prepared.messages.slice(2), prepared.original.slice(3));

  const second = stageCompaction(session, 5, 'rolled summary');
  const adoptedSecond = second.adopt();
  const rolled = readContext(session, captureHistory(session));
  assert.deepEqual(rolled.compaction, adoptedSecond);
  assert.equal(blocks(rolled.messages).length, 1);
  assert.ok(blocks(rolled.messages)[0].content.includes(second.text));
  assert.ok(rolled.messages.every(message => !message.content.includes(first.text)));
  assert.deepEqual(contextValue(readContext(session, fixed)), contextValue(prepared), 'later rolling adoption leaves the fixed preparation unchanged');
  assert.deepEqual(contextValue(readContext(session, beforeAdoption)), contextValue(unadopted));
  assert.deepEqual(session.messages().messages, raw);
  assert.deepEqual(originalRequests.map(([id]) => session.journal.records.get(id)), originalRequests.map(([, value]) => value));
  const seq = session.journal.seq;
  readContext(session, fixed);
  session.messages();
  assert.equal(session.journal.seq, seq, 'history preparation and public pages write nothing');
  assert.equal(protocol.requests.length, 3, 'module-level adoption does not claim summary execution');
});

test('fixed preparations and sparse fork projections exclude later and sibling adoptions', async t => {
  const { session } = new Workspace(t).open(new ScriptProtocol());
  for (const input of ['A1', 'A2', 'A3']) await completed(session, input);
  const base = captureHistory(session);
  const baseContext = readContext(session, base);
  await completed(session, 'A4');
  const summaryA = stageCompaction(session, 7, 'summary from A');
  summaryA.adopt();
  const fixedA = captureHistory(session);
  const contextA = readContext(session, fixedA);
  const rawA = session.messages().messages;
  const points = session.safePoints();
  assert.ok(points.branch !== null);
  session.rewind({ operationId: 'fork-A3', pointId: points.items[3].pointId, expectedHead: points.branch });
  assert.equal(readContext(session, captureHistory(session)).compaction, null, 'an adoption after A3 is not inherited even when its range ends at A3');
  await completed(session, 'B4');
  const summaryB = stageCompaction(session, 7, 'summary from B');
  const adoptedB = summaryB.adopt();
  const contextB = readContext(session, captureHistory(session));
  assert.deepEqual(contextB.original.map(message => message.index), [0, 1, 2, 3, 4, 5, 6, 9, 10]);
  assert.deepEqual(contextB.compaction, adoptedB);
  assert.equal(contextB.records.has(compactionKey(summaryA.record.source)), false);
  assert.equal(blocks(contextB.messages).length, 1);
  assert.ok(contextB.messages.every(message => !message.content.includes('A4') && !message.content.includes(summaryA.text)));
  assert.deepEqual(contextB.messages.slice(2), contextB.original.slice(-2));
  assert.deepEqual(contextValue(readContext(session, fixedA)), contextValue(contextA));
  assert.deepEqual(contextValue(readContext(session, base)), contextValue(baseContext));
  assert.deepEqual(session.messages({ branchId: fixedA.branchId ?? '' }).messages, rawA);
  assert.deepEqual(session.messages().messages.map(message => message.index), [1, 2, 3, 4, 5, 6, 9, 10]);
});

test('an adopted summary and its recheck still require original prepared resources current read rights', async t => {
  const blob = 'x'.repeat(70_000);
  let resourceRight: boolean | null = true;
  let laterRight = true;
  let sessionRight = true;
  const accesses: Access[] = [];
  const lookup = defineTool({
    name: 'lookup', description: 'Read a resource.', sources: ['records'],
    parameters: { type: 'object', properties: { resource: { type: 'string' }, blob: { type: 'string' } }, required: ['resource'] },
    parse: args => ({ ...(args as { resource: string; blob?: string }), resource: (args as { resource: string }).resource.trim() }),
    execute: () => { throw new ServiceError('result-unknown'); },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'lookup-1', name: 'lookup', arguments: JSON.stringify({ resource: ' prefix ', blob }) }] },
    { text: 'A1 finished' }, { text: 'A2 finished' },
    { toolCalls: [{ id: 'lookup-2', name: 'lookup', arguments: '{"resource":"later"}' }] }, { text: 'A3 finished' },
  ]);
  const { session } = new Workspace(t).open(protocol, { tools: [lookup], authorize: access => {
    accesses.push(access);
    if (access.action !== 'read') return true;
    if (access.tool?.name !== 'lookup') return sessionRight;
    return (access.tool.arguments as { resource: string }).resource === 'prefix' ? resourceRight : laterRight;
  } });
  for (const input of ['A1', 'A2']) await completed(session, input);
  const failed = [...session.journal.records.values()].find(value => isJsonObject(value) && value.name === 'lookup' && value.status === 'failed');
  assert.ok(isJsonObject(failed) && isJsonObject(failed.prepared) && typeof failed.prepared.preparedRef === 'string');
  assert.equal(failed.evidence, undefined);
  const summary = stageCompaction(session, 5, 'historical outcome');
  summary.adopt();
  const snapshot = captureHistory(session);
  accesses.length = 0;
  const prepared = readContext(session, snapshot);
  assert.equal(accesses.filter(access => access.action === 'read' && access.tool === undefined).length, 1);
  assert.equal(accesses.filter(access => access.action === 'read' && access.tool?.name === 'lookup').length, 1, 'initial preparation does not call recheck again');
  assert.ok(prepared.original.some(message => message.role === 'tool'));
  assert.ok(prepared.messages.every(message => message.role !== 'tool'), 'the failed receipt really is covered by the adopted block');
  const fixedValue = structuredClone(contextValue(prepared));
  await completed(session, 'A3');
  laterRight = false;
  prepared.recheck();
  assert.throws(() => readContext(session, captureHistory(session)), code('forbidden'), 'the later source is required only by a later preparation');
  assert.deepEqual(contextValue(prepared), fixedValue, 'recheck keeps the original fixed result');
  const seq = session.journal.seq;
  for (const [right, expected] of [[false, 'forbidden'], [null, 'authorization-unavailable']] as const) {
    resourceRight = right;
    for (const read of [() => readContext(session, snapshot), () => prepared.recheck()]) {
      accesses.length = 0;
      assert.throws(read, code(expected));
      const reads = accesses.filter(access => access.action === 'read' && access.tool?.name === 'lookup');
      assert.equal(reads.length, 1);
      assert.deepEqual(reads[0].tool?.arguments, { resource: 'prefix', blob });
      assert.deepEqual(reads[0].sources, ['records']);
      assert.deepEqual(contextValue(prepared), fixedValue);
    }
  }
  resourceRight = true;
  sessionRight = false;
  accesses.length = 0;
  assert.throws(() => prepared.recheck(), code('forbidden'));
  assert.equal(accesses.length, 1, 'session read is checked before source material or projection');
  assert.equal(session.journal.seq, seq);
  assert.equal(protocol.calls, 5);
});

test('a new answer recalls an original tool receipt and reads its p1 attachment after idle adoption', async t => {
  const evidence = 'original-needle ' + 'x'.repeat(9900) + ' end-of-evidence';
  const lookup = defineTool({ name: 'lookup', description: 'Fetch the original.', parameters: { type: 'object' }, execute: () => evidence, toModel: v => String(v) });
  const actions: string[] = [];
  const call = (name: string, args: object) => {
    actions.push(name);
    return { type: 'result' as const, stop: 'tools' as const, text: '', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] };
  };
  const protocol: ProviderProtocol = { async *stream({ payload }) {
    const last = payload.messages.at(-1)!;
    if (last.content.startsWith('Historical source only;')) {
      yield { type: 'result', stop: 'stop', text: HEADINGS.map(h => `${h}\n简`).join('\n') };
    } else if (last.role === 'user' && last.content === 'seed') yield call('lookup', {});
    else if (last.role === 'user' && last.content === 'recent') yield { type: 'result', stop: 'stop', text: 'b'.repeat(6400) };
    else if (last.role === 'user' && last.content === 'retrieve') yield call('recall', { query: 'original-needle' });
    else if (last.role === 'tool' && last.content.includes('"synthesis"')) {
      const found = JSON.parse(last.content).evidence[0];
      assert.equal(found.role, 'tool'); yield call('recall', { ref: found.ref, offset: 7600, limit: 1024 });
    } else if (last.role === 'tool' && last.content.includes('"ref"') && last.content.includes('read_artifact')) {
      const locator = String(JSON.parse(last.content).text).match(/read_artifact\((\{.*\})\)/);
      assert.ok(locator); yield call('read_artifact', JSON.parse(locator[1]));
    } else {
      yield { type: 'result', stop: 'stop', text: last.content.includes('end-of-evidence') ? 'verified original tail' : 'done' };
    }
  } };
  const { session } = new Workspace(t).open(protocol, { tools: [lookup] });
  await completed(session, 'seed'); await completed(session, 'recent');
  const adopted = await session.compact({ operationId: 'manual', expectedHead: session.safePoints().branch! });
  assert.equal(adopted.status, 'adopted');
  assert.deepEqual(await bounded((await session.submit('retrieve', 'retrieve')).wait()), { status: 'completed', output: 'verified original tail' });
  assert.deepEqual(actions, ['lookup', 'recall', 'recall', 'read_artifact']);
});

test('manual summary checks the covered tool’s original prepared resource at send and adoption', async t => {
  const lookup = defineTool({ name: 'lookup', description: 'Read', sources: ['records'], parameters: { type: 'object' },
    parse: (arg: unknown) => ({ resource: (arg as { resource: string }).resource.trim() }), execute: () => 'material' });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'call1', name: 'lookup', arguments: '{"resource":" private "}' }] },
    { text: 'a'.repeat(7000) }, { text: 'b'.repeat(7000) }, { text: HEADINGS.map(h => `${h}\n简`).join('\n') },
  ]);
  let gate: 'open' | 'deny' | 'block-after-send' = 'open';
  const reads: Access[] = [];
  const { session } = new Workspace(t).open(protocol, { tools: [lookup], authorize: access => {
    if (access.action !== 'read' || access.tool?.name !== 'lookup') return true;
    reads.push(access);
    if (gate === 'deny') return false;
    return gate === 'block-after-send' && protocol.calls === 4 ? null : true;
  } });
  await completed(session, 'first'); await completed(session, 'second');
  const expectedHead = session.safePoints().branch!;
  reads.length = 0; gate = 'deny';
  const denied = await session.compact({ operationId: 'denied', expectedHead });
  assert.equal(denied.status, 'failed'); assert.equal(denied.reason, 'forbidden'); assert.equal(protocol.calls, 3);
  assert.deepEqual(reads.at(-1)?.tool?.arguments, { resource: 'private' });
  assert.deepEqual(reads.at(-1)?.sources, ['records']);
  gate = 'block-after-send';
  const op = { operationId: 'blocked', expectedHead };
  const blocked = await session.compact(op);
  assert.equal(blocked.status, 'blocked'); assert.equal(protocol.calls, 4);
  gate = 'deny'; assert.equal(session.recover(), true); await session.whenIdle();
  assert.equal((await session.compact(op)).reason, 'forbidden'); assert.equal(protocol.calls, 4);
  gate = 'open'; assert.equal(readContext(session, captureHistory(session)).compaction, null);
});

test('non-main preparation uses its stored conversation id and survives real cold replay', async t => {
  const lookup = defineTool({ name: 'lookup', description: 'Read.', parameters: { type: 'object' }, execute: () => ({ fact: 'found' }) });
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: { probe: {
      model: 'prov/text', instructions: 'Probe.', tools: ['lookup'],
      end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] },
    } } },
    initial: content => content,
    advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('scan', 'probe', 'original material')); },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'lookup-1', name: 'lookup', arguments: '{}' }] },
    { toolCalls: [{ id: 'end-1', name: 'end', arguments: '{"answer":"done"}' }] },
  ]);
  const space = new Workspace(t);
  const first = space.open(protocol, { channel, tools: [lookup] });
  await completed(first.session, 'job');
  const key = 'conversation:investigation:scan';
  const summary = stageCompaction(first.session, 4, 'investigation evidence', key);
  const adoption = summary.adopt();
  const snapshot = captureHistory(first.session);
  const prepared = readContext(first.session, snapshot, key);
  const conversation = snapshot.records.get(key);
  assert.ok(isJsonObject(conversation));
  assert.equal(prepared.compaction?.historyId, conversation.conversationId);
  assert.deepEqual(prepared.compaction, adoption);
  assert.equal(prepared.records, snapshot.records);
  assert.equal(blocks(prepared.messages).length, 1);
  assert.deepEqual(prepared.messages.slice(2), prepared.original.slice(4));
  assert.throws(() => readContext(first.session, snapshot, 'conversation:investigation:missing'), code('conversation-forbidden'));
  assert.throws(() => first.session.messages(), code('unsupported-capability'));
  await bounded(first.server.close());
  const replay = new ScriptedProtocol([]);
  const second = space.open(replay, { channel, tools: [lookup], sessionId: first.session.sessionId });
  assert.deepEqual(contextValue(readContext(second.session, captureHistory(second.session), key)), contextValue(prepared));
  assert.equal(replay.calls, 0, 'cold history preparation never resumes execution');
});
