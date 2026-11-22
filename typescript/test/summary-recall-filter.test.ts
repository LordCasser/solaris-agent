/** Versioned summary filtering and recall-closure redelivery.

    New summaries and `requestMaterial` share one filter: a mixed batch loses
    only the system recall call and its receipt. An old summary with no
    version replays the unfiltered body. Revoking one candidate blocks history,
    tool facts, cold open, and relay closure together. Skill bodies still
    expand only from the input's own preselection. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { HEADINGS, projectMessages, summaryInput, summaryMaterial, SUMMARY_MATERIAL_VERSION } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { materialSources } from '../src/core/conversation/delegation/message.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { providerRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { skillOutbound } from '../src/core/model/skillText.js';
import { recallSchema, recallUnits } from '../src/core/recall/recall.js';
import { RECALL_TOOL } from '../src/core/tool/registry.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SHORT = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);
const SYSTEM_RECALL = recallSchema(RECALL_TOOL);
const BUSINESS_RECALL = { name: 'recall', description: 'Host namesake.', parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] } };

function text(value: string): ModelResult {
  return { text: value, stop: 'stop' };
}

function summaryPayload(content: string): { references: string[]; messages: Record<string, unknown>[] } {
  const header = content.indexOf('\n');
  return JSON.parse(content.slice(header + 1)) as { references: string[]; messages: Record<string, unknown>[] };
}

function toolNames(message: Record<string, unknown>): string[] {
  const calls = message.toolCalls;
  if (!Array.isArray(calls)) return [];
  return calls.map(call => (call as { name?: string }).name ?? '');
}

test('version 1 drops a proved system recall pair and keeps the ordinary pair and assistant text', () => {
  const recallRequest = 'answer-recall';
  const businessRequest = 'answer-business';
  const messages = [
    { index: 1, role: 'user', content: 'q', createdAt: 't' },
    {
      index: 2, role: 'assistant', content: 'mixed-body', createdAt: 't', responseRef: recallRequest, requestId: 'r', turnId: 'turn',
      toolCalls: [
        { callRef: 'recall-call', id: 'prov-recall', name: 'recall', arguments: '{"query":"q"}' },
        { callRef: 'fetch-call', id: 'prov-fetch', name: 'fetch', arguments: '{"q":"keep"}' },
      ],
    },
    { index: 3, role: 'tool', content: '{"evidence":true}', callRef: 'recall-call', name: 'recall', createdAt: 't' },
    { index: 4, role: 'tool', content: 'kept-receipt', callRef: 'fetch-call', name: 'fetch', createdAt: 't' },
    {
      index: 5, role: 'assistant', content: '', createdAt: 't', responseRef: recallRequest, requestId: 'r', turnId: 'turn',
      toolCalls: [{ callRef: 'only-recall', id: 'prov-only', name: 'recall', arguments: '{"query":"only"}' }],
    },
    { index: 6, role: 'tool', content: '{"evidence":"page"}', callRef: 'only-recall', name: 'recall', createdAt: 't' },
    {
      index: 7, role: 'assistant', content: 'namesake-body', createdAt: 't', responseRef: businessRequest, requestId: 'r', turnId: 'turn',
      toolCalls: [{ callRef: 'host-recall', id: 'prov-host', name: 'recall', arguments: '{"q":"host"}' }],
    },
    { index: 8, role: 'tool', content: 'host-receipt', callRef: 'host-recall', name: 'recall', createdAt: 't' },
  ] as ConversationMessage[];
  const records = new Map<string, unknown>([
    [`request:${recallRequest}`, { tools: [SYSTEM_RECALL, { name: 'fetch', description: 'Fetch.', parameters: { type: 'object' } }] }],
    [`request:${businessRequest}`, { tools: [BUSINESS_RECALL] }],
  ]);
  const before = structuredClone(messages);
  const legacy = summaryMaterial(messages);
  const filtered = summaryMaterial(messages, { version: SUMMARY_MATERIAL_VERSION, records });
  assert.deepEqual(messages, before);
  assert.equal(legacy.length, messages.length);
  const mixed = filtered.find(message => message.role === 'assistant' && message.content === 'mixed-body');
  assert.ok(mixed);
  assert.deepEqual(toolNames(mixed), ['fetch']);
  assert.equal(filtered.some(message => message.callRef === 'recall-call' || message.callRef === 'only-recall'), false);
  assert.equal(filtered.some(message => message.callRef === 'fetch-call' && message.content === 'kept-receipt'), true);
  assert.equal(filtered.some(message => Array.isArray(message.toolCalls) && (message.toolCalls as { callRef: string }[]).some(call => call.callRef === 'only-recall')), false);
  assert.equal(filtered.filter(message => message.role === 'assistant').length, 2);
  const named = filtered.find(message => message.role === 'assistant' && toolNames(message).includes('recall'));
  assert.ok(named);
  assert.equal(named.content, 'namesake-body');
  const host = filtered.find(message => message.callRef === 'host-recall');
  assert.equal(host?.content, 'host-receipt');
  const span = { historyId: 'main', from: 1, to: 9, fromMessage: 'message:1', toMessage: 'message:8' };
  const versioned = summaryPayload(summaryInput([{ index: 0, role: 'system', content: 's', createdAt: 't' }, ...messages] as ConversationMessage[], 'main', span, undefined, records).messages[1].content);
  const unversioned = summaryPayload(summaryInput([{ index: 0, role: 'system', content: 's', createdAt: 't' }, ...messages] as ConversationMessage[], 'main', span).messages[1].content);
  assert.deepEqual(versioned.messages.map(message => message.callRef ?? toolNames(message).join(',')), filtered.map(message => message.callRef ?? toolNames(message).join(',')));
  assert.equal(unversioned.messages.length, messages.length);
  assert.throws(() => summaryMaterial([messages[4]] as ConversationMessage[], { version: SUMMARY_MATERIAL_VERSION, records }), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  const adopted = { historyId: 'main', from: 1, to: 9, fromMessage: 'message:1', toMessage: 'message:8', source: 'src', summary: 'sum' };
  const units = recallUnits([{ index: 0, role: 'system', content: 's', createdAt: 't' }, ...messages] as ConversationMessage[], adopted, {
    instance: 'i', branch: 'b', conversation: 'main', adoption: 'a',
  }, records);
  const texts = units.flatMap(unit => unit.items).map(item => item.text);
  assert.ok(texts.includes('mixed-body'));
  assert.ok(texts.includes('kept-receipt'));
  assert.ok(texts.includes('namesake-body'));
  assert.ok(texts.includes('host-receipt'));
  assert.equal(texts.some(value => value.includes('evidence')), false);
});

function harness(t: TestContext, protocol: ProviderProtocol, options: { authorize?: Authorize; toolName?: string; description?: string } = {}): {
  session: Session;
  reopen: (protocol: ProviderProtocol) => Session;
} {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-summary-filter-'));
  const servers: AgentServer[] = [];
  const name = options.toolName ?? 'fetch';
  const tool = defineTool({
    name,
    description: options.description ?? 'Fetch material.',
    parameters: name === 'recall' ? BUSINESS_RECALL.parameters : { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
    sources: ['vault'],
    execute: (args: unknown) => (args as { q?: string }).q === 'keep' ? 'kept-receipt' : 'seed-receipt',
    toModel: value => value,
  });
  const channel = defineInteractiveChannel({
    name: 'interactive', version: '1', model: 'prov/text', instructions: 'Chat briefly.', tools: [name],
  });
  const open = (injected: ProviderProtocol) => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
      registeredTools: [tool],
      authorize: options.authorize ?? (() => true),
      resolveCredential: () => 'secret',
      protocol: injected,
    }) as AgentServer;
    servers.push(server);
    return server.createSession({ channel: 'interactive', sessionId: randomUUID(), principal: PRINCIPAL });
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const sessionId = randomUUID();
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
    registeredTools: [tool],
    authorize: options.authorize ?? (() => true),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  servers.push(server);
  return {
    session: server.createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }),
    reopen: injected => {
      const next = open(injected);
      return next;
    },
  };
}

function requests(session: Session): Map<string, FrozenRequest> {
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice('request:'.length), value as FrozenRequest]));
}

test('a later summary drops the system recall pair, keeps the ordinary pair, and does not move the span', async t => {
  let phase: 'seed' | 'mixed' | 'after' = 'seed';
  const sent: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      sent.push(structuredClone(request));
      if (request.payload.messages.some(message => message.role === 'user' && message.content.startsWith('Historical source only'))) {
        yield { type: 'result', text: SHORT, stop: 'stop' };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall' && tool.description === SYSTEM_RECALL.description)) {
        const recalled = request.payload.messages.some(message => message.role === 'tool' && message.content.includes('"evidence"'));
        if (!recalled && phase === 'mixed') {
          phase = 'after';
          yield {
            type: 'result', text: 'mixed-body', stop: 'tools', toolCalls: [
              { id: 'prov-recall', name: 'recall', arguments: '{"query":"seed"}' },
              { id: 'prov-fetch', name: 'fetch', arguments: '{"q":"keep"}' },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'settled', stop: 'stop' };
        return;
      }
      if (phase === 'seed' && !request.payload.messages.some(message => message.role === 'tool')) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'prov-seed', name: 'fetch', arguments: '{"q":"seed"}' }] };
        return;
      }
      if (phase === 'seed') {
        phase = 'mixed';
        yield { type: 'result', text: REPLY, stop: 'stop' };
        return;
      }
      yield { type: 'result', text: 'tail', stop: 'stop' };
    },
  };
  const h = harness(t, protocol);
  assert.equal((await (await h.session.submit('r1', 'q1')).wait()).status, 'completed');
  assert.equal((await (await h.session.submit('r2', QUESTION)).wait()).status, 'completed');
  const third = await (await h.session.submit('r3', 'u'.repeat(10000))).wait();
  assert.ok(third.status === 'completed' || (third.status === 'failed' && third.code === 'context-budget'), JSON.stringify(third));
  await h.session.whenIdle();
  const summaries = [...requests(h.session).values()].filter(request => request.purpose === 'summary');
  assert.ok(summaries.length >= 2, `expected a rolling summary, saw ${summaries.length}`);
  for (const summary of summaries) {
    assert.equal(summary.summaryMaterialVersion, 1);
    assert.equal(providerRequest(summary).summaryMaterialVersion, undefined);
  }
  const filtered = summaries.map(summary => summaryPayload(summary.messages[1].content)).find(body =>
    body.messages.some(message => message.role === 'tool' && message.content === 'kept-receipt')
    && body.messages.some(message => message.role === 'assistant' && JSON.stringify(message).includes('mixed-body')));
  assert.ok(filtered, `no filtered mixed summary in ${JSON.stringify(summaries.map(summary => summary.messages[1].content.slice(0, 180)))}`);
  assert.equal(JSON.stringify(filtered.messages).includes('prov-recall'), false);
  assert.equal(filtered.messages.some(message => message.role === 'tool' && message.name === 'recall'), false);
  assert.equal(filtered.messages.some(message => message.role === 'tool' && message.content === 'kept-receipt'), true);
  const compactions = [...h.session.journal.records.values()].filter(value => typeof value === 'object' && value !== null && 'summary' in (value as object)) as CompactionRecord[];
  const span = compactions.find(record => {
    const covered = [...h.session.journal.records].filter(([id]) => /^message:\d+$/.test(id)).map(([, value]) => value as ConversationMessage)
      .filter(message => message.index >= record.from && message.index < record.to);
    return covered.some(message => message.role === 'tool' && message.name === 'recall') && covered.some(message => message.role === 'tool' && message.content === 'kept-receipt');
  });
  assert.ok(span, 'the physical span must still cover the recall receipt');
  assert.equal(sent.some(request => request.payload.messages.some(message => message.role === 'user' && message.content.includes('summaryMaterialVersion'))), false);
});

test('a summary without summaryMaterialVersion replays the unfiltered body and a mismatched version does not', async t => {
  let phase: 'seed' | 'mixed' | 'after' = 'seed';
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (request.payload.messages.some(message => message.role === 'user' && message.content.startsWith('Historical source only'))) {
        yield { type: 'result', text: SHORT, stop: 'stop' };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall' && tool.description === SYSTEM_RECALL.description)) {
        const recalled = request.payload.messages.some(message => message.role === 'tool' && message.content.includes('"evidence"'));
        if (!recalled && phase === 'mixed') {
          phase = 'after';
          yield {
            type: 'result', text: 'mixed-body', stop: 'tools', toolCalls: [
              { id: 'prov-recall', name: 'recall', arguments: '{"query":"seed"}' },
              { id: 'prov-fetch', name: 'fetch', arguments: '{"q":"keep"}' },
            ],
          };
          return;
        }
        yield { type: 'result', text: 'settled', stop: 'stop' };
        return;
      }
      if (phase === 'seed' && !request.payload.messages.some(message => message.role === 'tool')) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'prov-seed', name: 'fetch', arguments: '{"q":"seed"}' }] };
        return;
      }
      if (phase === 'seed') {
        phase = 'mixed';
        yield { type: 'result', text: REPLY, stop: 'stop' };
        return;
      }
      yield { type: 'result', text: 'tail', stop: 'stop' };
    },
  };
  const h = harness(t, protocol);
  assert.equal((await (await h.session.submit('r1', 'q1')).wait()).status, 'completed');
  assert.equal((await (await h.session.submit('r2', QUESTION)).wait()).status, 'completed');
  const third = await (await h.session.submit('r3', 'u'.repeat(10000))).wait();
  assert.ok(third.status === 'completed' || (third.status === 'failed' && third.code === 'context-budget'), JSON.stringify(third));
  await h.session.whenIdle();
  const stored = [...h.session.journal.records].find(([, value]) => (value as FrozenRequest).purpose === 'summary' && (value as FrozenRequest).messages?.[1]?.content.includes('mixed-body'));
  assert.ok(stored);
  const [id, frozen] = stored as [string, FrozenRequest];
  assert.equal((await Promise.resolve(h.session.response(id.slice('request:'.length)))).text.length > 0, true);
  const legacy = structuredClone(frozen) as FrozenRequest;
  delete legacy.summaryMaterialVersion;
  h.session.journal.append([{ id, value: legacy }]);
  assert.throws(() => h.session.response(id.slice('request:'.length)), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  const span = [...h.session.journal.records.values()].find(value => (value as CompactionRecord).summary === id.slice('request:'.length)) as CompactionRecord;
  const historySource = frozen.historySource as { untilCommit: number; conversationId: string };
  const snapshot = h.session.journal.snapshot({ untilSeq: historySource.untilCommit });
  const original = [...snapshot].filter(([key]) => /^message:\d+$/.test(key)).map(([, value]) => value as ConversationMessage).sort((left, right) => left.index - right.index);
  const projected = projectMessages(snapshot, original, historySource.conversationId);
  const start = original.findIndex(message => message.index === span.from);
  const last = original.findIndex(message => message.index === span.to - 1);
  const visible = projected.compaction === null ? original.filter(message => message.index >= span.from && message.index < span.to)
    : projected.messages.slice(start, projected.messages.length - (original.length - last - 1));
  const unfiltered = summaryMaterial(visible);
  const header = legacy.messages[1].content.slice(0, legacy.messages[1].content.indexOf('\n') + 1);
  const references = summaryPayload(frozen.messages[1].content).references;
  legacy.messages = [{ ...legacy.messages[0] }, { role: 'user', content: header + JSON.stringify({ references, messages: unfiltered }) }];
  h.session.journal.append([{ id, value: legacy }]);
  assert.equal((h.session.response(id.slice('request:'.length))).text.length > 0, true);
  const versioned = structuredClone(legacy) as FrozenRequest;
  versioned.summaryMaterialVersion = 1;
  h.session.journal.append([{ id, value: versioned }]);
  assert.throws(() => h.session.response(id.slice('request:'.length)), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  h.session.journal.append([{ id, value: frozen }]);
  assert.equal(h.session.response(id.slice('request:'.length)).text.length > 0, true);
});

test('revoking an uncited recall candidate blocks history, facts, cold open, and relay', async t => {
  let revoke = false;
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (request.payload.messages.some(message => message.role === 'system' && message.content.startsWith('You synthesize'))) {
        const user = request.payload.messages.find(message => message.role === 'user');
        assert.ok(user);
        assert.equal(user.content.includes('SKILLBODY'), false);
        const payload = JSON.parse(user.content.slice(user.content.indexOf('\n') + 1)) as { candidates: { ref: string }[] };
        yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'cited only', citations: [payload.candidates[0].ref] }), stop: 'stop' };
        return;
      }
      if (request.payload.messages.some(message => message.role === 'user' && message.content.startsWith('Historical source only'))) {
        yield { type: 'result', text: SHORT, stop: 'stop' };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('"synthesis"'));
        if (prior === undefined) {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'prov-recall', name: 'recall', arguments: '{"query":"耗时"}' }] };
          return;
        }
        yield { type: 'result', text: 'done', stop: 'stop' };
        return;
      }
      if (!request.payload.messages.some(message => message.role === 'tool')) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'p1', name: 'fetch', arguments: '{"q":"cited"}' }] };
        return;
      }
      if (!request.payload.messages.some(message => message.role === 'tool' && message.content.includes('uncited'))) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'p2', name: 'fetch', arguments: '{"q":"uncited"}' }] };
        return;
      }
      if (!request.payload.messages.some(message => message.role === 'assistant' && message.content === REPLY)) {
        yield { type: 'result', text: REPLY, stop: 'stop' };
        return;
      }
      yield { type: 'result', text: 'tail', stop: 'stop' };
    },
  };
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-revoke-'));
  const servers: AgentServer[] = [];
  const sessionId = randomUUID();
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] },
    sources: ['vault'],
    execute: (args: unknown) => (args as { q?: string }).q === 'uncited' ? 'uncited 耗时5秒' : 'cited 耗时17秒',
    toModel: value => value,
  });
  const channel = defineInteractiveChannel({
    name: 'interactive', version: '1', model: 'prov/text', instructions: 'Chat briefly.', tools: ['fetch'], recall: { synthesis: true },
  });
  const open = (injected: ProviderProtocol) => {
    const server = createAgentServer({
      dataDir, channels: [channel], providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
      registeredTools: [fetch], resolveCredential: () => 'secret', protocol: injected,
      authorize: access => {
        if (revoke && access.action === 'read' && access.tool?.name === 'fetch' && (access.tool.arguments as { q?: string }).q === 'uncited') return false;
        return true;
      },
    }) as AgentServer;
    servers.push(server);
    return server.openSession({ channel: 'interactive', sessionId, principal: PRINCIPAL });
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
    registeredTools: [fetch], resolveCredential: () => 'secret', protocol,
    authorize: access => {
      if (revoke && access.action === 'read' && access.tool?.name === 'fetch' && (access.tool.arguments as { q?: string }).q === 'uncited') return false;
      return true;
    },
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL });
  assert.equal((await (await session.submit('r1', 'q1')).wait()).status, 'completed');
  assert.equal((await (await session.submit('r2', QUESTION)).wait()).status, 'completed');
  await session.whenIdle();
  const recall = [...session.journal.records].find(([id, value]) => id.startsWith('call:') && (value as { name?: string }).name === 'recall')?.[1] as { callRef: string; recallRequestRef?: string };
  assert.ok(recall?.recallRequestRef);
  const forbidden = (error: unknown): boolean => error instanceof ServiceError && error.code === 'forbidden';
  revoke = true;
  assert.throws(() => session.messages(), forbidden);
  assert.throws(() => session.readToolValue({ requestId: 'r2', conversationId: 'main', callRef: recall.callRef, field: 'evidence' }), forbidden);
  servers.splice(servers.indexOf(server), 1);
  await server.close();
  const cold = open({ async *stream() { throw new Error('cold open must not sample'); } });
  assert.throws(() => cold.messages(), forbidden);
  assert.throws(() => cold.readToolValue({ requestId: 'r2', conversationId: 'main', callRef: recall.callRef, field: 'evidence' }), forbidden);
});

test('relay closure rechecks every recall candidate, and skill text expands only a preselected id', () => {
  const messages = [
    { index: 2, role: 'assistant', content: 'skill note', responseRef: 'producer', createdAt: 't', requestId: 'r', turnId: 't' },
    { index: 4, role: 'tool', content: 'uncited-body', callRef: 'fetch-u', name: 'fetch', createdAt: 't', requestId: 'r', turnId: 't' },
    { index: 8, role: 'tool', content: '{"synthesis":"answered"}', callRef: 'recall-1', name: 'recall', createdAt: 't', requestId: 'r', turnId: 't' },
  ] as ConversationMessage[];
  const records = new Map<string, unknown>([
    ['call:fetch-u', { callRef: 'fetch-u', name: 'fetch', rawArguments: '{"q":"uncited"}', prepared: { q: 'uncited' }, status: 'succeeded', sources: ['vault-uncited'], turnId: 't', requestId: 'r' }],
    ['call:recall-1', { callRef: 'recall-1', name: 'recall', rawArguments: '{"query":"q"}', prepared: { query: 'q' }, status: 'succeeded', sources: ['recall-marker'], recallRequestRef: 'aux', turnId: 't', requestId: 'r' }],
    ['request:producer', { purpose: 'answer', sources: ['skill:secret'], owner: { submissionId: 'r1' } }],
    ['request:aux', {
      purpose: 'recall',
      recallFor: {
        callRef: 'recall-1', answerRef: 'producer', query: 'q', status: 'matches', next: null, cap: 100,
        candidates: [
          { ref: 'a', messageId: 'message:2', role: 'assistant', index: 2, responseRef: 'producer' },
          { ref: 'u', messageId: 'message:4', role: 'tool', index: 4, callRef: 'fetch-u' },
        ],
      },
    }],
  ]);
  const read: string[] = [];
  const sources = materialSources({
    records,
    readCandidate: (_message, call) => { if (call !== undefined) read.push(call.callRef); },
  }, messages);
  assert.deepEqual(read, ['fetch-u']);
  assert.ok(sources.includes('vault-uncited'));
  assert.ok(sources.includes('skill:secret'));
  assert.throws(() => materialSources({
    records,
    readCandidate: (_message, call) => { if (call?.callRef === 'fetch-u') throw new ServiceError('conversation-forbidden', 403); },
  }, messages), (error: unknown) => error instanceof ServiceError && error.code === 'conversation-forbidden');

  const request = {
    model: 'prov/text', wireModel: 'text', maxOutputTokens: 20, origin: 'interactive-turn', purpose: 'answer',
    owner: { submissionId: 'r1' }, messages: [{ role: 'user', content: 'q' }], sources: ['skill:secret', 'skill:doc'], frozenAt: 't',
  } as FrozenRequest;
  const snapshot = { secret: 'SKILLBODY_SECRET', doc: 'SKILLBODY_DOC' };
  const directoryOnly = skillOutbound({
    channel: { name: 'interactive' }, sessionId: 's', principal: PRINCIPAL, authorize: () => true, skillSnapshot: snapshot,
    inputRecordOf: () => ({ selection: { knowledge: ['doc'] } }),
  }, request);
  assert.equal(directoryOnly.messages.some(message => message.content.includes('SKILLBODY_SECRET')), false);
  assert.equal(directoryOnly.messages.some(message => message.content === 'skill:doc\nSKILLBODY_DOC'), true);
  const unlabeled = skillOutbound({
    channel: { name: 'interactive' }, sessionId: 's', principal: PRINCIPAL, authorize: () => true, skillSnapshot: snapshot,
    inputRecordOf: () => ({ selection: {} }),
  }, request);
  assert.equal(unlabeled.messages.length, request.messages.length);
});
