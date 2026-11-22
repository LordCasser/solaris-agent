/** Adopted-range recall: frozen declaration, lexical lookup, and current read. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool, defineWorkflowChannel, ModelError, ServiceError } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { Provider } from '../src/definitions/provider.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { AgentServer } from '../src/server/agentServer.js';
import { HEADINGS, replacementMessages } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import { buildInteractiveMessages } from '../src/core/context/messages.js';
import { RECALL_HINT, RECALL_PAGE_UNITS, recallPage, recallQuery } from '../src/core/recall/recall.js';
import { RECALL_SYNTHESIS_HEADER, RECALL_SYNTHESIS_INSTRUCTION } from '../src/core/recall/synthesis.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { executeRecall } from '../src/session/recall.js';
import type { ConversationMessage } from '../src/core/conversation/conversation.js';
import { READ_ARTIFACT_TOOL, RECALL_TOOL } from '../src/core/tool/registry.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import { parseAttemptKey } from '../src/records/attempt.js';
import { PRINCIPAL } from './fakes.js';

const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const FIRST = '初测耗时17秒';
const CORRECTED = '更正耗时5秒';
const REPLY = 'a'.repeat(12000);
const QUESTION = 'u'.repeat(6000);

function isSummary(request: ModelRequest): boolean {
  return request.payload.messages.some(message => message.role === 'user' && message.content.startsWith('Historical source only'));
}

function text(value: string): ModelResult { return { text: value, stop: 'stop' }; }
function call(name: string, args: unknown, id = 'provider-reused'): ModelResult {
  return { text: '', stop: 'tools', toolCalls: [{ id, name, arguments: JSON.stringify(args) }] };
}

class Drive implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  constructor(private readonly answer: (request: ModelRequest) => ModelResult) {}
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    yield { type: 'result', ...this.answer(request) };
  }
}

async function bounded<T>(promise: Promise<T>, ms = 8000): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), ms); })]);
  } finally { clearTimeout(timer); }
}

type Harness = {
  server: AgentServer; session: Session; sessionId: string; executed: string[];
  reopen: (protocol: ProviderProtocol) => Session;
};
function harness(t: TestContext, protocol: ProviderProtocol, options: {
  authorize?: Authorize; contextTokens?: number; tools?: boolean; toolText?: (args: unknown) => string; sources?: readonly string[];
} = {}): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-'));
  const servers: AgentServer[] = [];
  const executed: string[] = [];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    ...(options.sources === undefined ? {} : { sources: options.sources }),
    execute: (args: unknown, context: { callRef: string }) => { executed.push(context.callRef); return options.toolText?.(args) ?? 'fetched'; },
    toModel: value => value,
  });
  const channel = defineInteractiveChannel({
    name: 'interactive', version: '1', model: 'prov/text', instructions: 'Chat briefly.',
    ...(options.tools === false ? {} : { tools: ['fetch'] as const }),
  });
  const open = (injected: ProviderProtocol) => {
    const provider = { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens: options.contextTokens ?? 6000 }] };
    const server = createAgentServer({
      dataDir, channels: [channel], providers: [provider], registeredTools: [fetch],
      authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret', protocol: injected,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const sessionId = randomUUID();
  const server = open(protocol);
  return {
    server, session: server.createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }), sessionId, executed,
    reopen: injected => open(injected).createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }),
  };
}

function requests(session: Session): Map<string, { tools?: { name: string }[]; purpose?: string; replaces?: string; maxOutputTokens: number; messages: { role: string; content: string }[] }> {
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice(8), value as never]));
}
function compactions(session: Session): CompactionRecord[] {
  return [...session.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
}
function toolMessages(session: Session): { name?: string; content: string; isError?: boolean }[] {
  return session.messages().messages.filter(message => message.role === 'tool') as { name?: string; content: string; isError?: boolean }[];
}
function recallReceipts(session: Session): unknown[] {
  return toolMessages(session).filter(message => message.name === 'recall' && message.isError !== true).map(message => JSON.parse(message.content) as unknown);
}
function failedRecall(session: Session, code: string): { error?: { code?: string; message?: string; details?: { hint?: string } } }[] {
  return [...session.journal.records.values()].filter(value => {
    const call = value as { name?: string; status?: string; error?: { code?: string } };
    return call.name === 'recall' && call.status === 'failed' && call.error?.code === code;
  }) as { error?: { code?: string; message?: string; details?: { hint?: string } } }[];
}

test('the first replacement can recall immediately and a generation channel cannot declare it', async t => {
  assert.throws(() => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.', recall: { synthesis: false } } as never), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-channel');
  let stage = 'fetch';
  const protocol = new Drive(request => {
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool');
      if (prior !== undefined && prior.content.includes('"evidence"')) {
        const found = JSON.parse(prior.content) as { evidence: { ref: string; text: string }[] };
        return call('recall', { ref: found.evidence[0].ref, offset: 0 });
      }
      if (prior !== undefined && prior.content.includes('"role"')) return text('done');
      return call('recall', { query: '耗时' });
    }
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (stage === 'fetch') { stage = 'correct'; return call('fetch', { q: '初测' }, 'same-provider'); }
    if (stage === 'correct') { stage = 'stop'; return call('fetch', { q: '更正' }, 'same-provider'); }
    if (stage === 'stop') { stage = 'done'; return text(REPLY); }
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: args => (args as { q: string }).q === '初测' ? FIRST : CORRECTED });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal(h.executed.length, 2);
  const before = requests(h.session).get([...requests(h.session).keys()][0]);
  assert.equal(before?.tools?.some(tool => tool.name === 'recall'), false);
  assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');
  await bounded(h.session.whenIdle());
  const [span] = compactions(h.session);
  assert.ok(span?.replacement !== undefined);
  const stored = requests(h.session);
  assert.equal(stored.get(span.summary)?.tools, undefined);
  assert.equal(stored.get(span.summary)?.purpose, 'summary');
  const replacement = stored.get(span.replacement)!;
  assert.ok(replacement.tools?.some(tool => tool.name === 'recall'));
  assert.ok(replacement.tools?.some(tool => tool.name === 'read_artifact'));
  assert.ok(replacement.messages.some(message => message.content.includes(RECALL_HINT)));
  const sourceVersions = h.session.journal.versions(`request:${span.source}`);
  assert.equal((sourceVersions[0].value as { tools?: { name: string }[] }).tools?.some(tool => tool.name === 'recall'), false);
  const pages = recallReceipts(h.session);
  const found = pages.find(page => page !== null && typeof page === 'object' && 'evidence' in page) as { evidence: { ref: string; role: string; text: string; offset: number }[]; synthesis: string; answer: null; citations: unknown[]; status: string };
  assert.equal(found.synthesis, 'off');
  assert.equal(found.answer, null);
  assert.deepEqual(found.citations, []);
  assert.deepEqual(found.evidence.map(item => item.text), ['耗时17秒', '耗时5秒']);
  assert.deepEqual(found.evidence.map(item => item.role), ['tool', 'tool']);
  assert.deepEqual(found.evidence.map(item => item.offset), [Buffer.byteLength('初测', 'utf8'), Buffer.byteLength('更正', 'utf8')]);
  const precise = pages.find(page => page !== null && typeof page === 'object' && 'done' in page) as { ref: string; text: string; offset: number; done: boolean };
  assert.equal(precise.ref, found.evidence[0].ref);
  assert.equal(precise.offset, 0);
  assert.equal(precise.text, FIRST);
  assert.equal(precise.done, true);
  assert.equal(h.executed.length, 2);
  assert.ok(failedRecall(h.session, 'recall-not-found').length === 0);
});

test('an otherwise valid summary is not adopted when recall makes the replacement exceed its budget', async t => {
  const tools = [RECALL_TOOL, READ_ARTIFACT_TOOL].map(tool => ({ name: tool.name, description: tool.description, parameters: tool.parameters }));
  const observed: { contextTokens: number; adopted: boolean; summaryTokens: number; without: number; withTools: number; allowance: number }[] = [];
  for (const contextTokens of [3000, 3200, 3400, 3600, 3800]) {
    const protocol = new Drive(request => isSummary(request) ? text(SHORT_SUMMARY) : text('a'.repeat(1800)));
    const h = harness(t, protocol, { contextTokens, tools: false });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    await bounded((await h.session.submit('r2', 'u'.repeat(7500))).wait());
    const [span] = compactions(h.session);
    if (span === undefined) continue;
    const attempt = h.session.journal.records.get(`attempt:${span.summary}:1`) as { text?: string; status?: string } | undefined;
    if (attempt?.status !== 'succeeded' || attempt.text === undefined) continue;
    const originals = [...h.session.journal.records].filter(([id]) => id.startsWith('message:') && /^\d+$/.test(id.slice('message:'.length))).map(([, value]) => value as ConversationMessage).sort((left, right) => left.index - right.index);
    const rebuilt = replacementMessages(originals, span, attempt.text);
    const hinted = rebuilt.map(message => message.content.startsWith('此摘要') ? { ...message, content: `${message.content}\n\n${RECALL_HINT}` } : message);
    const payload = { model: 'prov/text', maxOutputTokens: 200, messages: buildInteractiveMessages(hinted) as never, tools };
    const bare = { model: 'prov/text', maxOutputTokens: 200, messages: buildInteractiveMessages(rebuilt) as never };
    const summary = requests(h.session).get(span.summary)!;
    observed.push({
      contextTokens, adopted: span.replacement !== undefined,
      summaryTokens: estimateInputTokens(summary as never),
      without: estimateInputTokens(bare), withTools: estimateInputTokens(payload), allowance: contextTokens - 200,
    });
  }
  const crossing = observed.find(item => !item.adopted && item.summaryTokens < item.allowance && item.without < item.allowance && item.withTools >= item.allowance);
  assert.ok(crossing, `no window where only the recall addition crosses the budget: ${JSON.stringify(observed)}`);
});

test('a duplicated provider call id or a conversation id is not a precise-read alias', async t => {
  let stage = 'first';
  const protocol = new Drive(request => {
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      const tried = request.payload.messages.flatMap(message => message.role === 'assistant' ? message.toolCalls ?? [] : []).filter(call => call.name === 'recall').length;
      if (tried === 0) return call('recall', { ref: 'same-provider' });
      if (tried === 1) return call('recall', { ref: 'main' });
      return text('done');
    }
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (stage === 'first') { stage = 'second'; return call('fetch', { q: 'one' }, 'same-provider'); }
    if (stage === 'second') { stage = 'stop'; return call('fetch', { q: 'two' }, 'same-provider'); }
    if (stage === 'stop') { stage = 'done'; return text(REPLY); }
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: () => 'body' });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait())).status, 'completed');
  const misses = failedRecall(h.session, 'recall-not-found');
  assert.equal(misses.length, 2);
  assert.ok(misses.every(call => call.error?.details?.hint === '按问题检索已压缩历史'));
  assert.equal(recallReceipts(h.session).length, 0);
});

test('revoking one prepared resource fails the whole recall without leaking the body', async t => {
  for (const decision of [false, null] as const) {
    let deny = false;
    const protocol = new Drive(request => {
      const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool')?.content ?? '';
      if (prior.includes('forbidden')) return text('done');
      if (request.payload.tools?.some(tool => tool.name === 'recall')) { deny = true; return call('recall', { query: '机密' }); }
      if (isSummary(request)) return text(SHORT_SUMMARY);
      if (!request.payload.messages.some(message => message.role === 'tool')) return call('fetch', { q: 'secret' });
      if (!request.payload.messages.some(message => message.role === 'assistant' && message.content === REPLY)) return text(REPLY);
      return text('done');
    });
    const h = harness(t, protocol, {
      contextTokens: 6000,
      sources: ['vault'],
      toolText: () => '机密正文不可泄露',
      authorize: access => {
        if (!deny || access.action !== 'read' || access.tool?.name !== 'fetch') return true;
        const args = access.tool.arguments as { q?: string };
        if (args?.q !== 'secret') return true;
        return decision;
      },
    });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    const outcome = await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait());
    deny = false;
    const recallFacts = [...h.session.journal.records].filter(([id, value]) => id.startsWith('call:') && (value as { name?: string }).name === 'recall');
    assert.equal(JSON.stringify(recallFacts).includes('机密正文不可泄露'), false);
    assert.equal(recallReceipts(h.session).length, 0);
    if (decision === false) {
      assert.equal(outcome.status, 'failed', JSON.stringify(outcome));
      assert.equal((outcome as { code?: string }).code, 'forbidden');
    } else {
      assert.equal(outcome.status, 'blocked', JSON.stringify(outcome));
      assert.equal((outcome as { code?: string }).code, 'authorization-unavailable');
    }
  }
});

test('a mixed batch keeps recall and the ordinary tool paired in declaration order', async t => {
  let mixed = false;
  const protocol = new Drive(request => {
    const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool')?.content ?? '';
    if (prior.includes('after')) return text('done');
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      mixed = true;
      return { text: '', stop: 'tools', toolCalls: [
        { id: 'recall-1', name: 'recall', arguments: JSON.stringify({ query: '耗时' }) },
        { id: 'fetch-after', name: 'fetch', arguments: JSON.stringify({ q: 'after' }) },
      ] };
    }
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (!request.payload.messages.some(message => message.role === 'tool')) return call('fetch', { q: '初测' });
    if (!request.payload.messages.some(message => message.role === 'tool' && message.content === CORRECTED)) return call('fetch', { q: '更正' });
    if (!request.payload.messages.some(message => message.role === 'assistant' && message.content === REPLY)) return text(REPLY);
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: args => (args as { q: string }).q === '初测' ? FIRST : (args as { q: string }).q === '更正' ? CORRECTED : 'after' });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait())).status, 'completed');
  assert.equal(mixed, true);
  const names = toolMessages(h.session).map(message => message.name);
  const recallAt = names.lastIndexOf('recall');
  const afterAt = names.lastIndexOf('fetch');
  assert.ok(recallAt >= 0 && afterAt === recallAt + 1);
  assert.equal(h.executed.length, 3);
  const declaration = toolMessages(h.session).length;
  assert.ok(declaration >= 4);
});

test('two recall searches in one batch run in declaration order', async t => {
  const protocol = new Drive(request => {
    const recallCount = request.payload.messages.filter(message => message.role === 'tool' && message.content.includes('"evidence"')).length;
    if (recallCount >= 2) return text('done');
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      return { text: '', stop: 'tools', toolCalls: [
        { id: 'first-search', name: 'recall', arguments: JSON.stringify({ query: '初测' }) },
        { id: 'second-search', name: 'recall', arguments: JSON.stringify({ query: '更正' }) },
      ] };
    }
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (!request.payload.messages.some(message => message.role === 'tool')) return call('fetch', { q: '初测' });
    if (!request.payload.messages.some(message => message.role === 'tool' && message.content === CORRECTED)) return call('fetch', { q: '更正' });
    if (!request.payload.messages.some(message => message.role === 'assistant' && message.content === REPLY)) return text(REPLY);
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: args => (args as { q: string }).q === '初测' ? FIRST : CORRECTED });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait())).status, 'completed');
  const found = recallReceipts(h.session) as { evidence: { text: string }[] }[];
  assert.equal(found.length, 2);
  assert.equal(found[0].evidence[0].text.startsWith('初测'), true);
  assert.equal(found[1].evidence[0].text.startsWith('更正'), true);
  assert.equal(h.executed.length, 2);
});

test('an escape-dense precise page stays within 4096 bytes and concatenates', async t => {
  const body = `${'"'.repeat(3000)}中文`;
  let stage = 'fetch';
  const protocol = new Drive(request => {
    if (request.payload.tools?.some(tool => tool.name === 'recall')) return text('done');
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (stage === 'fetch') { stage = 'reply'; return call('fetch', { q: 'quoted' }); }
    if (stage === 'reply') { stage = 'done'; return text('logged'); }
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 7000, toolText: () => body });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(15000))).wait())).status, 'completed');
  const span = compactions(h.session).find(item => item.replacement !== undefined);
  assert.ok(span?.replacement !== undefined);
  const record = h.session.journal.records.get(`request:${span.replacement}`) as FrozenRequest;
  const found = JSON.parse(executeRecall(h.session, { query: '中文' }, span.replacement, record)) as { evidence: { ref: string }[] };
  assert.ok(found.evidence.length > 0);
  let offset = 0;
  let restored = '';
  let pages = 0;
  let done = false;
  do {
    const content = executeRecall(h.session, { ref: found.evidence[0].ref, offset, limit: 4096 }, span.replacement, record);
    assert.ok(Buffer.byteLength(content, 'utf8') <= 4096);
    const page = JSON.parse(content) as { offset: number; text: string; nextOffset: number; done: boolean };
    assert.equal(page.offset, offset);
    assert.ok(page.done || page.nextOffset > offset);
    restored += page.text;
    offset = page.nextOffset;
    done = page.done;
    pages += 1;
  } while (!done && pages < 8);
  assert.ok(pages >= 2);
  assert.equal(done, true);
  assert.equal(restored, body);
});

test('the 129th newest-to-oldest unit is reached only through partial.next', () => {
  const units = Array.from({ length: RECALL_PAGE_UNITS + 1 }, (_, index) => ({
    items: [{
      ref: `r${index}`, messageId: `message:${index}`, role: 'tool' as const, index,
      text: index === 0 ? '唯一证据ALPHA129' : `noise-${index}`, providerIds: [], message: {} as ConversationMessage,
    }],
  }));
  let authorized = -1;
  const first = recallQuery(units, 'ALPHA129', 'scope', undefined, 4096, items => { authorized = items.length; });
  const page = first.result;
  assert.equal(authorized, RECALL_PAGE_UNITS);
  assert.equal(page.status, 'partial');
  assert.deepEqual(page.evidence, []);
  assert.equal(page.next?.query, 'ALPHA129');
  const second = recallQuery(units, page.next!.query, 'scope', page.next!.cursor, 4096, () => {});
  assert.equal(second.result.status, 'matches');
  assert.equal(second.result.evidence[0].text, 'ALPHA129');
  assert.equal(second.result.evidence[0].offset, Buffer.byteLength('唯一证据', 'utf8'));
  assert.equal(second.result.next, null);
  assert.throws(() => recallQuery(units, '其他问题', 'scope', page.next!.cursor, 4096, () => {}), (error: unknown) => error instanceof ServiceError && error.code === 'recall-not-found');
});

test('precise pages shrink on a code-point boundary and restore the original text', () => {
  const text = `${'"'.repeat(3000)}中文`;
  const item = { ref: 'r', messageId: 'message:1', role: 'tool' as const, index: 1, text, providerIds: [], message: {} as ConversationMessage };
  let offset = 0;
  let restored = '';
  do {
    const page = recallPage(item, offset, 4096, 4096);
    assert.ok(page.content.length === 0 || Buffer.byteLength(page.content, 'utf8') <= 4096);
    assert.doesNotThrow(() => JSON.parse(page.content));
    assert.equal(page.page.offset, offset);
    restored += page.page.text;
    assert.ok(page.page.done || page.page.nextOffset > offset);
    offset = page.page.nextOffset;
    if (page.page.done) break;
  } while (offset < Buffer.byteLength(text, 'utf8'));
  assert.equal(restored, text);
});

test('a cold reopen keeps the adopted precise ref, and the next adoption rejects it', async t => {
  let ref = '';
  const protocol = new Drive(request => {
    const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('"done"') && !message.content.includes('"evidence"'))?.content;
    if (prior !== undefined) { ref = (JSON.parse(prior) as { ref: string }).ref; return text('done'); }
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      const found = [...request.payload.messages].reverse().find(message => message.role === 'tool' && message.content.includes('"evidence"'))?.content;
      if (found === undefined) return call('recall', { query: '耗时' });
      const evidence = (JSON.parse(found) as { evidence: { ref: string }[] }).evidence[0];
      return call('recall', { ref: evidence.ref, offset: 0 });
    }
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (!request.payload.messages.some(message => message.role === 'tool')) return call('fetch', { q: '初测' });
    if (!request.payload.messages.some(message => message.content === REPLY)) return text(REPLY);
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: () => FIRST });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait())).status, 'completed');
  assert.ok(ref !== '');
  await h.server.close();
  let mode: 'read' | 'reject' = 'read';
  let coldStep = 0;
  const coldProtocol = new Drive(request => {
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (!request.payload.tools?.some(tool => tool.name === 'recall')) return text('again');
    const latest = [...request.payload.messages].reverse().find(message => message.role === 'tool')?.content ?? '';
    if (mode === 'read') {
      if (coldStep === 0) { coldStep = 1; return call('recall', { ref, offset: 0 }); }
      return text('stable');
    }
    if (latest.includes('recall-not-found')) return call('recall', { query: '耗时' });
    if (coldStep === 1) { coldStep = 2; return call('recall', { ref, offset: 0 }); }
    return text('done');
  });
  const cold = h.reopen(coldProtocol);
  mode = 'read';
  const rereadOutcome = await bounded((await cold.submit('r3', 'ping')).wait());
  assert.equal(rereadOutcome.status, 'completed', JSON.stringify(rereadOutcome));
  const reread = recallReceipts(cold).at(-1) as { text?: string; ref?: string };
  assert.equal(reread.text, FIRST);
  assert.equal(reread.ref, ref);
  mode = 'reject';
  const rolled = await bounded((await cold.submit('r4', 'v'.repeat(8000))).wait());
  assert.ok(rolled.status === 'completed' || (rolled.status === 'failed' && (rolled as { code?: string }).code === 'context-budget'), JSON.stringify(rolled));
  assert.ok(compactions(cold).length >= 2);
  assert.ok(failedRecall(cold, 'recall-not-found').length >= 1);
  const refreshed = recallReceipts(cold).filter(page => page !== null && typeof page === 'object' && 'evidence' in (page as object)) as { evidence: { ref: string; text: string }[] }[];
  assert.ok(refreshed.at(-1)?.evidence.some(item => item.text.includes('耗时') && item.ref !== ref));
});

test('a forked branch cannot use the other branch ref but can rediscover the shared adoption', async t => {
  let ref = '';
  let onBranch = false;
  let branchStep = 0;
  const protocol = new Drive(request => {
    const prior = [...request.payload.messages].reverse().find(message => message.role === 'tool')?.content ?? '';
    if (isSummary(request)) return text(SHORT_SUMMARY);
    if (request.payload.tools?.some(tool => tool.name === 'recall')) {
      if (onBranch) {
        if (branchStep === 0) { branchStep = 1; return call('recall', { ref }); }
        if (prior.includes('recall-not-found')) return call('recall', { query: '耗时' });
        return text('found');
      }
      if (prior.includes('"evidence"') && ref === '') {
        ref = (JSON.parse(prior) as { evidence: { ref: string }[] }).evidence[0].ref;
        return text('noted');
      }
      if (ref !== '' && !prior.includes('recall-not-found') && !prior.includes('"evidence"')) return call('recall', { ref });
      if (prior.includes('recall-not-found')) return call('recall', { query: '耗时' });
      if (prior.includes('"evidence"')) return text('found');
      return call('recall', { query: '耗时' });
    }
    if (!request.payload.messages.some(message => message.role === 'tool')) return call('fetch', { q: '初测' });
    if (!request.payload.messages.some(message => message.content === REPLY)) return text(REPLY);
    return text('done');
  });
  const h = harness(t, protocol, { contextTokens: 6000, toolText: () => FIRST });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', 'u'.repeat(6000))).wait())).status, 'completed');
  assert.ok(ref !== '');
  const points = h.session.safePoints();
  assert.ok(points.branch !== null && points.items.length > 0);
  const forked = h.session.rewind({ operationId: 'fork-recall', pointId: points.items.at(-1)!.pointId, expectedHead: points.branch });
  onBranch = true;
  const branched = await bounded((await h.session.submit('b1', 'on-branch', { branchId: forked.branch.branchId })).wait());
  assert.equal(branched.status, 'completed', JSON.stringify(branched));
  assert.ok(failedRecall(h.session, 'recall-not-found').length > 0, JSON.stringify(recallReceipts(h.session)));
  const found = recallReceipts(h.session).filter(page => page !== null && typeof page === 'object' && 'evidence' in (page as object)) as { evidence: { ref: string; text: string }[] }[];
  assert.ok(found.some(page => page.evidence.some(item => item.text.includes('耗时') && item.ref !== ref)));
});

// ---------------------------------------------------------------------------
// Phase 2: Optional host-enabled synthesis, purpose=recall usage, and recovery
// ---------------------------------------------------------------------------

function isRecallSynthesis(request: ModelRequest): boolean {
  return request.payload.messages.some(message => message.role === 'system' && message.content === RECALL_SYNTHESIS_INSTRUCTION);
}

function synthesisCandidates(request: ModelRequest): { ref: string; role: string; index: number; text: string }[] {
  const user = request.payload.messages.find(message => message.role === 'user');
  assert.ok(user !== undefined && user.content.startsWith(RECALL_SYNTHESIS_HEADER));
  const payload = JSON.parse(user.content.slice(RECALL_SYNTHESIS_HEADER.length)) as {
    question: string;
    candidates: { ref: string; role: string; index: number; text: string }[];
  };
  return payload.candidates;
}

function recallRequests(session: Session): [string, FrozenRequest][] {
  return [...session.journal.records]
    .filter(([id, value]) => id.startsWith('request:') && (value as FrozenRequest).purpose === 'recall')
    .map(([id, value]) => [id.slice('request:'.length), value as FrozenRequest]);
}

function recallAttempts(session: Session): { id: string; requestRef: string; value: Record<string, unknown> }[] {
  const refs = new Set(recallRequests(session).map(([ref]) => ref));
  const found: { id: string; requestRef: string; value: Record<string, unknown> }[] = [];
  for (const [id, value] of session.journal.records) {
    const parsed = parseAttemptKey(id);
    if (parsed !== null && refs.has(parsed.requestRef)) {
      found.push({ id, requestRef: parsed.requestRef, value: value as Record<string, unknown> });
    }
  }
  return found;
}

function crashCopy(t: TestContext, session: Session): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-recall-crash-'));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  const src = session.journal.path;
  const dst = join(dir, basename(dirname(src)), basename(src));
  mkdirSync(dirname(dst), { recursive: true });
  copyFileSync(src, dst);
  const artifacts = src.replace(/\.jsonl$/, '.artifacts');
  if (existsSync(artifacts)) cpSync(artifacts, dst.replace(/\.jsonl$/, '.artifacts'), { recursive: true });
  return dir;
}

function synthesisHarness(t: TestContext, protocol: ProviderProtocol, options: {
  authorize?: Authorize;
  resolveCredential?: () => string;
  contextTokens?: number;
  maxOutputTokens?: number;
  synthesis?: boolean;
  maxConcurrentTools?: number;
  maxModelCallsConfigurable?: boolean;
  toolText?: (args: unknown) => string;
  sources?: readonly string[];
  providerOverride?: Partial<Provider>;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-synth-'));
  const servers: AgentServer[] = [];
  const executed: string[] = [];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    ...(options.sources === undefined ? {} : { sources: options.sources }),
    execute: (args: unknown, context: { callRef: string }) => { executed.push(context.callRef); return options.toolText?.(args) ?? 'fetched'; },
    toModel: value => value,
  });
  const makeChannel = (synthesis: boolean | undefined) => defineInteractiveChannel({
    name: 'interactive', version: '1', model: 'prov/text', instructions: 'Chat briefly.',
    tools: ['fetch'] as const,
    ...(synthesis === undefined ? {} : { recall: { synthesis } }),
    ...(options.maxConcurrentTools === undefined ? {} : { limits: { maxConcurrentTools: options.maxConcurrentTools } }),
    ...(options.maxModelCallsConfigurable ? { configuration: { limits: { maxModelCalls: { min: 1, max: 10 } } } } : {}),
  });
  const open = (injected: ProviderProtocol, overrides: {
    dataDir?: string; synthesis?: boolean; authorize?: Authorize; resolveCredential?: () => string; baseUrl?: string;
  } = {}) => {
    const provider: Provider = {
      id: PROVIDER.id,
      type: 'chat-completions',
      baseUrl: overrides.baseUrl ?? 'https://example.invalid/v1',
      auth: PROVIDER.auth,
      models: [{
        id: 'text',
        contextTokens: options.contextTokens ?? 6000,
        maxOutputTokens: options.maxOutputTokens ?? 200,
      }],
    };
    const server = createAgentServer({
      dataDir: overrides.dataDir ?? dataDir,
      channels: [makeChannel(overrides.synthesis === undefined ? (options.synthesis ?? true) : overrides.synthesis)],
      providers: [provider],
      registeredTools: [fetch],
      authorize: overrides.authorize ?? options.authorize ?? (() => true),
      resolveCredential: overrides.resolveCredential ?? options.resolveCredential ?? (() => 'secret'),
      protocol: injected,
    }) as AgentServer;
    servers.push(server);
    return server;
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const sessionId = randomUUID();
  const server = open(protocol);
  const session = server.createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session;
  return {
    dataDir, server, session, sessionId, executed,
    reopen: (injected: ProviderProtocol, overrides?: Parameters<typeof open>[1]) => {
      const next = open(injected, overrides);
      return next.openSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session;
    },
    reopenWithServer: (injected: ProviderProtocol, overrides?: Parameters<typeof open>[1]) => {
      const next = open(injected, overrides);
      return { server: next, session: next.openSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session };
    },
  };
}

test('recall synthesis: answered/ambiguous happy path, ref read & zero-hit spend zero quota, and session snapshot freezes synthesis=true', async t => {
  let step = 0;
  let capturedRef = '';
  const synthRequests: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isRecallSynthesis(request)) {
        synthRequests.push(structuredClone(request));
        assert.equal(request.payload.tools, undefined, 'synthesis request must have zero tools');
        const raw = request.payload as unknown as Record<string, unknown>;
        assert.equal('recallFor' in raw, false, 'private recallFor must be stripped from provider request');
        assert.equal('recallSynthesis' in raw, false, 'private recallSynthesis must be stripped from provider request');
        assert.equal('modelBindingHash' in raw, false, 'private modelBindingHash must be stripped from provider request');
        const candidates = synthesisCandidates(request);
        assert.equal(candidates.length, 2);
        const mode = synthRequests.length === 1 ? 'answered' : 'ambiguous';
        const answer = mode === 'answered' ? '初测17秒，后更正为5秒' : '存在17秒与5秒两个数值';
        yield {
          type: 'result',
          text: JSON.stringify({ status: mode, answer, citations: candidates.map(c => c.ref) }),
          stop: 'stop',
          usage: { input: 45, output: 18, cacheRead: 10 },
          finalFields: ['input', 'output', 'cacheRead'],
        };
        return;
      }
      if (isSummary(request)) {
        yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop', usage: { input: 30, output: 12 }, finalFields: ['input', 'output'] };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        step += 1;
        if (step === 1) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
        if (step === 2) {
          const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool')!.content;
          const parsed = JSON.parse(prior) as { evidence: { ref: string }[]; synthesis: string; answer: string; citations: string[] };
          assert.equal(parsed.synthesis, 'answered');
          assert.equal(parsed.answer, '初测17秒，后更正为5秒');
          assert.equal(parsed.citations.length, 2);
          capturedRef = parsed.evidence[0].ref;
          // Precise read by ref must NOT trigger auxiliary sampling.
          yield { type: 'result', ...call('recall', { ref: capturedRef, offset: 0 }) };
          return;
        }
        if (step === 3) {
          // Zero-hit query must NOT trigger auxiliary sampling and must return synthesis='skipped'.
          yield { type: 'result', ...call('recall', { query: '完全不存在的词条XYZ' }) };
          return;
        }
        if (step === 4) {
          // Second query returns 'ambiguous'.
          yield { type: 'result', ...call('recall', { query: '耗时' }) };
          return;
        }
        yield { type: 'result', text: 'final answer', stop: 'stop', usage: { input: 20, output: 5 }, finalFields: ['input', 'output'] };
        return;
      }
      if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'p1') }; return; }
      if (!request.payload.messages.some(m => m.role === 'tool' && m.content === CORRECTED)) { yield { type: 'result', ...call('fetch', { q: '更正' }, 'p2') }; return; }
      if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };
  const h = synthesisHarness(t, protocol, {
    synthesis: true,
    toolText: args => (args as { q: string }).q === '初测' ? FIRST : CORRECTED,
  });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');
  await bounded(h.session.whenIdle());

  // Exactly 2 auxiliary requests (the 2 hit queries); ref read and zero-hit spent 0 auxiliary requests!
  assert.equal(synthRequests.length, 2);
  assert.equal(recallRequests(h.session).length, 2);
  assert.equal(recallAttempts(h.session).length, 2);
  const receipts = recallReceipts(h.session) as Record<string, unknown>[];
  const zeroHit = receipts.find(r => r.status === 'no-match');
  assert.deepEqual(zeroHit, { status: 'no-match', evidence: [], synthesis: 'skipped', answer: null, citations: [], next: null });
  const ambiguous = receipts.find(r => r.synthesis === 'ambiguous');
  assert.ok(ambiguous !== undefined && ambiguous.answer === '存在17秒与5秒两个数值');

  // Verify usage metering: byPurpose.recall has exact 2 attempts, no duplicate counting.
  const usageAll = h.session.usage();
  const usageR2 = h.session.usage({ requestId: 'r2' });
  const recallGroup = usageR2.byPurpose.find(g => g.purpose === 'recall');
  assert.ok(recallGroup !== undefined);
  assert.equal(recallGroup.usage.attempts, 2);
  assert.equal(recallGroup.usage.tokens.input.observed, 90);
  assert.equal(recallGroup.usage.tokens.output.observed, 36);
  assert.equal(recallGroup.usage.tokens.cacheRead.observed, 20);
  assert.equal(usageAll.byPurpose.find(g => g.purpose === 'recall')?.usage.attempts, 2);
  assert.equal(usageR2.byPurpose.find(g => g.purpose === 'summary')?.usage.attempts, 1);

  // Cold reopen with channel redeployed to synthesis=false: session snapshot keeps synthesis=true,
  // and reading committed usage/facts dispatches zero requests.
  await h.server.close();
  let coldCalls = 0;
  const cold = h.reopen({ async *stream() { coldCalls += 1; throw new Error('must not dispatch on cold read'); } }, { synthesis: false });
  assert.equal((cold.channel as { recall?: { synthesis: boolean } }).recall?.synthesis, true);
  assert.deepEqual(cold.usage({ requestId: 'r2' }), usageR2);
  assert.equal(coldCalls, 0);
});

test('recall synthesis: invalid outputs (fabricated, duplicate, tool-call, truncated, oversized) and definite ModelError degrade to unavailable once with preserved usage', async t => {
  const cases = ['fabricated', 'duplicate', 'tool-call', 'truncated', 'oversized', 'model-error'] as const;
  for (const mode of cases) {
    let synthCount = 0;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          synthCount += 1;
          const candidates = synthesisCandidates(request);
          yield { type: 'usage', usage: { input: 55, output: 11 }, finalFields: ['input', 'output'] };
          if (mode === 'model-error') throw new ModelError('upstream-error', false);
          if (mode === 'fabricated') {
            yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'bad', citations: ['forged-ref'] }), stop: 'stop' };
            return;
          }
          if (mode === 'duplicate') {
            yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'dup', citations: [candidates[0].ref, candidates[0].ref] }), stop: 'stop' };
            return;
          }
          if (mode === 'tool-call') {
            yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 't1', name: 'fetch', arguments: '{"q":"x"}' }] };
            return;
          }
          if (mode === 'truncated') {
            yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'cut', citations: [candidates[0].ref] }), stop: 'length' };
            return;
          }
          yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'x'.repeat(4500), citations: [candidates[0].ref] }), stop: 'stop' };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('"synthesis"'));
          if (prior === undefined) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
          yield { type: 'result', text: 'handled unavailable', stop: 'stop' };
          return;
        }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, { synthesis: true, toolText: () => FIRST });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');

    // Never retried automatically!
    assert.equal(synthCount, 1, `mode=${mode} must not auto-retry`);
    assert.equal(recallAttempts(h.session).length, 1, `mode=${mode}`);
    const receipt = recallReceipts(h.session)[0] as { synthesis: string; answer: null; citations: unknown[]; evidence: { text: string }[] };
    assert.equal(receipt.synthesis, 'unavailable', `mode=${mode}`);
    assert.equal(receipt.answer, null, `mode=${mode}`);
    assert.deepEqual(receipt.citations, [], `mode=${mode}`);
    assert.ok(receipt.evidence.length === 1 && receipt.evidence[0].text.includes('耗时17秒'), `mode=${mode}`);

    // Actual attempt usage preserved in byPurpose.recall!
    const recallUsage = h.session.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall');
    assert.ok(recallUsage !== undefined, `mode=${mode} must record recall usage`);
    assert.equal(recallUsage.usage.attempts, 1, `mode=${mode}`);
    assert.equal(recallUsage.usage.tokens.input.observed, 55, `mode=${mode}`);
    assert.equal(recallUsage.usage.tokens.output.observed, 11, `mode=${mode}`);
  }
});

test('recall synthesis: policy skips when budget only covers next main answer, and shared quota contention fails with model-call-limit', async t => {
  const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
  const makeFlow = (t: TestContext, protocol: ProviderProtocol, options: { maxModelCalls: number; authorize?: Authorize }) => {
    const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-quota-'));
    const servers: AgentServer[] = [];
    t.after(async () => {
      for (const server of servers) await server.close();
      rmSync(dataDir, { recursive: true, force: true });
    });
    const fetch = defineTool({
      name: 'fetch', description: 'Fetch.', parameters: FETCH,
      execute: () => FIRST,
      toModel: value => value,
    });
    const channel = defineWorkflowChannel({
      name: 'flow', version: '1', recall: { synthesis: true },
      limits: { maxModelCalls: 10 },
      configuration: { limits: { maxModelCalls: { min: 1, max: 10 } } },
      execute: {
        configurations: {
          probe: { model: 'prov/text', instructions: 'Investigate.', tools: ['fetch'], end: END },
        },
      },
      initial: () => ({}),
      advance: async (_progress, ctx) => {
        ctx.finish(await ctx.investigate('scan', 'probe', 'start'));
      },
    });
    const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };
    const server = createAgentServer({
      dataDir, channels: [channel], providers: [provider], registeredTools: [fetch],
      authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    servers.push(server);
    const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
    const branchId = session.configuration().branchId;
    assert.equal(typeof branchId, 'string');
    session.configure({ limits: { maxModelCalls: options.maxModelCalls } }, { branchId: branchId as string });
    return session;
  };

  // Part A: workflow investigation compacts after 2 REPLY rounds (used=5 logical calls before recall).
  // With maxModelCalls=6, remaining=1 (only enough for next main answer) ->
  // policy skips synthesis with synthesis='skipped' and zero auxiliary requests, and the final answer completes!
  {
    let round = 0;
    let synthCount = 0;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) { synthCount += 1; yield { type: 'result', text: 'must not run', stop: 'stop' }; return; }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('"synthesis"'));
          if (prior === undefined) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
          const parsed = JSON.parse(prior.content) as { synthesis: string; answer: null; citations: unknown[] };
          assert.equal(parsed.synthesis, 'skipped');
          assert.equal(parsed.answer, null);
          assert.deepEqual(parsed.citations, []);
          yield { type: 'result', ...call('end', { answer: 'completed-after-skip' }, 'e1') };
          return;
        }
        round += 1;
        if (round === 1) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'f1') }; return; }
        yield { type: 'result', text: REPLY, stop: 'stop' };
      },
    };
    const session = makeFlow(t, protocol, { maxModelCalls: 6 });
    const outcome = await bounded((await session.submit('w1', 'go')).wait());
    assert.equal(outcome.status, 'completed', JSON.stringify(outcome));
    assert.equal(synthCount, 0);
    assert.equal(recallRequests(session).length, 0);
    assert.equal(session.usage({ requestId: 'w1' }).byPurpose.find(g => g.purpose === 'recall'), undefined);
  }

  // Part B: with maxModelCalls=7 (remaining=2), pre-check passes; a concurrent child consumes the remaining
  // shared slots right before recall's atomic commitModel -> fails input tree with model-call-limit!
  {
    let round = 0;
    let injected = false;
    let synthCount = 0;
    let sessionRef: Session | null = null;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) { synthCount += 1; yield { type: 'result', text: 'must not dispatch', stop: 'stop' }; return; }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          yield { type: 'result', ...call('recall', { query: '耗时' }) };
          return;
        }
        round += 1;
        if (round === 1) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'f1') }; return; }
        yield { type: 'result', text: REPLY, stop: 'stop' };
      },
    };
    const session = makeFlow(t, protocol, {
      maxModelCalls: 7,
      authorize: access => {
        if (!injected && access.action === 'execute' && access.model === 'prov/text' && sessionRef !== null
          && [...sessionRef.journal.records.values()].some(v => typeof v === 'object' && v !== null && (v as { name?: string; status?: string }).name === 'recall' && (v as { status?: string }).status === 'running')) {
          injected = true;
          sessionRef.journal.append([
            { id: 'request:concurrent-1', value: { model: 'prov/text', wireModel: 'text', maxOutputTokens: 200, origin: 'child-workflow', purpose: 'answer', owner: { submissionId: 'w1' }, messages: [], frozenAt: '2026-01-01T00:00:00.000Z' } },
            { id: 'request:concurrent-2', value: { model: 'prov/text', wireModel: 'text', maxOutputTokens: 200, origin: 'child-workflow', purpose: 'answer', owner: { submissionId: 'w1' }, messages: [], frozenAt: '2026-01-01T00:00:00.000Z' } },
          ]);
        }
        return true;
      },
    });
    sessionRef = session;
    const outcome = await bounded((await session.submit('w1', 'contend')).wait());
    assert.deepEqual(outcome, { status: 'failed', code: 'model-call-limit' });
    assert.equal(synthCount, 0);
    assert.equal(recallRequests(session).length, 0);
  }
});

test('recall synthesis: attempt/request persists all candidate locators (including uncited) and revoking an uncited candidate delivers zero answer and zero excerpts', async t => {
  // Part A: revoke uncited candidate's original resource during live synthesis -> zero answer & zero excerpts delivered.
  {
    let revokeUncited = false;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          const candidates = synthesisCandidates(request);
          assert.equal(candidates.length, 2);
          // Model cites ONLY the first candidate; the second candidate is uncited!
          revokeUncited = true;
          yield {
            type: 'result',
            text: JSON.stringify({ status: 'answered', answer: '仅引用首条：17秒', citations: [candidates[0].ref] }),
            stop: 'stop',
            usage: { input: 40, output: 10 },
            finalFields: ['input', 'output'],
          };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          yield { type: 'result', ...call('recall', { query: '耗时' }) };
          return;
        }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: 'cited' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'tool' && m.content === CORRECTED)) { yield { type: 'result', ...call('fetch', { q: 'uncited' }, 'p2') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, {
      synthesis: true,
      sources: ['vault'],
      toolText: args => (args as { q: string }).q === 'cited' ? FIRST : CORRECTED,
      authorize: access => {
        if (revokeUncited && access.action === 'read' && access.tool?.name === 'fetch') {
          const args = access.tool.arguments as { q?: string };
          if (args?.q === 'uncited') return false;
        }
        return true;
      },
    });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    const r2 = await bounded((await h.session.submit('r2', QUESTION)).wait());
    assert.equal(r2.status, 'failed', JSON.stringify(r2));
    assert.equal((r2 as { code?: string }).code, 'forbidden');
    revokeUncited = false;

    // Zero answer and zero excerpts delivered!
    assert.equal(recallReceipts(h.session).length, 0);
    const callRecords = [...h.session.journal.records]
      .filter(([id, v]) => id.startsWith('call:') && (v as { name?: string }).name === 'recall')
      .map(([, v]) => v);
    assert.equal(JSON.stringify(callRecords).includes('仅引用首条'), false);
    assert.equal(JSON.stringify(callRecords).includes(FIRST), false);
    assert.equal(JSON.stringify(callRecords).includes(CORRECTED), false);

    // Persisted recall request (linked by attempt:<ref>:1) recorded BOTH cited and uncited candidates!
    const [[recallRef, recallReq]] = recallRequests(h.session);
    assert.equal(recallReq.recallFor?.candidates.length, 2);
    const [attempt] = recallAttempts(h.session);
    assert.equal(attempt.requestRef, recallRef);
  }

  // Part B (Row 5): after synthesis commits, revoking uncited candidate blocks reading committed tool fact/history.
  {
    let revokeUncited = false;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          const candidates = synthesisCandidates(request);
          yield {
            type: 'result',
            text: JSON.stringify({ status: 'answered', answer: '仅引用首条：17秒', citations: [candidates[0].ref] }),
            stop: 'stop',
            usage: { input: 40, output: 10 },
            finalFields: ['input', 'output'],
          };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('"synthesis"'));
          if (prior === undefined) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
          yield { type: 'result', text: 'done-ok', stop: 'stop' };
          return;
        }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: 'cited' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'tool' && m.content === CORRECTED)) { yield { type: 'result', ...call('fetch', { q: 'uncited' }, 'p2') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, {
      synthesis: true,
      sources: ['vault'],
      toolText: args => (args as { q: string }).q === 'cited' ? FIRST : CORRECTED,
      authorize: access => {
        if (revokeUncited && access.action === 'read' && access.tool?.name === 'fetch') {
          const args = access.tool.arguments as { q?: string };
          if (args?.q === 'uncited') return false;
        }
        return true;
      },
    });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');
    const recallCall = [...h.session.journal.records]
      .find(([id, v]) => id.startsWith('call:') && (v as { name?: string }).name === 'recall')?.[1] as { callRef: string; recallRequestRef?: string };
    assert.ok(recallCall?.recallRequestRef !== undefined);

    revokeUncited = true;
    assert.throws(() => h.session.readToolValue({ requestId: 'r2', conversationId: 'main', callRef: recallCall.callRef, field: 'evidence' }), (e: unknown) => e instanceof ServiceError && e.code === 'forbidden');
  }
});

test('recall synthesis: stop committed before late synthesis result rejects late result and preserves pre-stop usage', async t => {
  const parked = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const done = Promise.withResolvers<void>();
  t.after(() => release.resolve());

  let synthCalls = 0;
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isRecallSynthesis(request)) {
        synthCalls += 1;
        const candidates = synthesisCandidates(request);
        try {
          yield { type: 'usage', usage: { input: 80, cacheRead: 30 }, finalFields: ['input', 'cacheRead'] };
          yield { type: 'usage', usage: { output: 5 } };
          parked.resolve();
          await release.promise;
          yield { type: 'usage', usage: { input: 999, output: 999 }, finalFields: ['input', 'output'] };
          yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'late answer', citations: [candidates[0].ref] }), stop: 'stop' };
        } finally {
          done.resolve();
        }
        return;
      }
      if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
      if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'p1') }; return; }
      if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };
  const h = synthesisHarness(t, protocol, { synthesis: true, toolText: () => FIRST });
  assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
  const r2 = await h.session.submit('r2', QUESTION);
  await bounded(parked.promise);

  assert.deepEqual(await bounded(h.session.cancel()), { status: 'cancelled' });
  assert.deepEqual(await bounded(r2.wait()), { status: 'cancelled' });
  const bytesAfterCancel = readFileSync(h.session.journal.path);

  release.resolve();
  await bounded(done.promise);
  await new Promise<void>(resolve => setImmediate(resolve));

  // Late result must NOT write to the journal or deliver a synthesis receipt.
  assert.deepEqual(readFileSync(h.session.journal.path), bytesAfterCancel);
  assert.equal(recallReceipts(h.session).length, 0);
  assert.equal(synthCalls, 1);

  const [attempt] = recallAttempts(h.session);
  assert.equal(attempt.value.status, 'failed');
  assert.deepEqual(attempt.value.error, { code: 'stop-unknown' });
  assert.deepEqual(attempt.value.usage, { input: 80, cacheRead: 30, output: 5 });
  assert.deepEqual(attempt.value.finalFields, ['input', 'cacheRead']);

  const liveUsage = h.session.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')!;
  assert.equal(liveUsage.usage.attempts, 1);
  assert.equal(liveUsage.usage.incompleteAttempts, 1);
  assert.equal(liveUsage.usage.tokens.input.observed, 80);
  assert.equal(liveUsage.usage.tokens.output.observed, 5);
  assert.equal(liveUsage.usage.tokens.total, null);

  await h.server.close();
  const cold = h.reopen({ async *stream() { throw new Error('must not dispatch on cold read'); } });
  assert.deepEqual(cold.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall'), liveUsage);
});

test('recall synthesis recovery: design §5 rows 1, 2, 3, 4 (candidate & definite failure & revoked uncited), and 5', async t => {
  // Helper: run up to the moment synthesis is entered, capturing crash images at:
  // - Row 2: after request:<recallRef> commits, inside resolveCredential (0 attempts!)
  // - Row 3: after attempt:<recallRef>:1 commits pending
  // - Row 4a: after attempt:<recallRef>:1 commits succeeded, before call:<callRef> pairs
  // - Row 4b: after attempt:<recallRef>:1 commits failed (definite ModelError), before call:<callRef> pairs

  // --- Row 2: frozen request with 0 attempts -> drift triggers implementation-incompatible; recover completes 1st dispatch & pairs once ---
  {
    let crashDir = '';
    let sessionRef: Session | null = null;
    const gate = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    t.after(() => release.resolve());

    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          await release.promise;
          const candidates = synthesisCandidates(request);
          yield { type: 'result', text: JSON.stringify({ status: 'answered', answer: 'live', citations: [candidates[0].ref] }), stop: 'stop' };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, {
      synthesis: true,
      toolText: () => FIRST,
      resolveCredential: () => {
        if (sessionRef !== null && recallRequests(sessionRef).length === 1 && recallAttempts(sessionRef).length === 0 && crashDir === '') {
          crashDir = crashCopy(t, sessionRef);
          gate.resolve();
        }
        return 'secret';
      },
    });
    sessionRef = h.session;
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    const r2 = await h.session.submit('r2', QUESTION);
    await bounded(gate.promise);
    await h.server.close();
    release.resolve();
    await bounded(r2.wait());
    assert.ok(crashDir !== '');

    // Check route drift -> implementation-incompatible (409) preserving committed work!
    const drifted = h.reopenWithServer(
      { async *stream() { throw new Error('must not dispatch on drift'); } },
      { dataDir: crashDir, baseUrl: 'https://drifted.invalid/v1' },
    );
    assert.throws(() => drifted.session.recover(), (e: unknown) => e instanceof ServiceError && e.code === 'implementation-incompatible' && e.status === 409);
    assert.equal(recallAttempts(drifted.session).length, 0);
    await drifted.server.close();

    // Reopen with original binding -> Row 2 recovery dispatches attempt #1 once, pairs callRef once, and finishes turn!
    let recoveredSynthCalls = 0;
    const recoveredProtocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          recoveredSynthCalls += 1;
          const candidates = synthesisCandidates(request);
          yield {
            type: 'result',
            text: JSON.stringify({ status: 'answered', answer: 'recovered-row2: 17秒', citations: [candidates[0].ref] }),
            stop: 'stop',
            usage: { input: 33, output: 9 },
            finalFields: ['input', 'output'],
          };
          return;
        }
        const toolMsg = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('recovered-row2'));
        assert.ok(toolMsg !== undefined, 'main model must receive the recovered recall receipt');
        yield { type: 'result', text: 'turn-completed-row2', stop: 'stop' };
      },
    };
    const recovered = h.reopen(recoveredProtocol, { dataDir: crashDir });
    assert.equal(recovered.recover(), true);
    await bounded(recovered.whenIdle());
    assert.equal(recoveredSynthCalls, 1);
    assert.equal(recallAttempts(recovered).length, 1);
    const receipts = recallReceipts(recovered) as { synthesis: string; answer: string }[];
    assert.equal(receipts.length, 1);
    assert.equal(receipts[0].synthesis, 'answered');
    assert.equal(receipts[0].answer, 'recovered-row2: 17秒');
    const usage = recovered.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')!;
    assert.equal(usage.usage.attempts, 1);
    assert.equal(usage.usage.tokens.input.observed, 33);
  }

  // --- Row 3: attempt registered as pending -> cold recover settles as result-unknown, preserves usage, zero extra sampling ---
  {
    const parked = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    t.after(() => release.resolve());
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          yield { type: 'usage', usage: { input: 61 }, finalFields: ['input'] };
          parked.resolve();
          await release.promise;
          yield { type: 'result', text: 'late', stop: 'stop' };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, { synthesis: true, toolText: () => FIRST });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    const r2 = await h.session.submit('r2', QUESTION);
    await bounded(parked.promise);
    // Snapshot the journal while attempt:1 is strictly pending on disk (before close settles it!).
    const crashDir = crashCopy(t, h.session);
    await h.server.close();
    release.resolve();
    await bounded(r2.wait());

    let coldDispatches = 0;
    const cold = h.reopen({ async *stream() { coldDispatches += 1; throw new Error('Row 3 must NEVER resample'); } }, { dataDir: crashDir });
    const [pendingBefore] = recallAttempts(cold);
    assert.equal(pendingBefore.value.status, 'pending');
    assert.equal(cold.recover(), true);
    await bounded(cold.whenIdle());
    assert.equal(coldDispatches, 0);
    assert.equal(recallAttempts(cold).length, 1);
    const turn = [...cold.journal.records.values()].find(v => typeof v === 'object' && v !== null && (v as { requestId?: string; turnId?: string }).requestId === 'r2' && 'turnId' in (v as object)) as { status: string; code?: string };
    assert.equal(turn.status, 'failed');
    assert.equal(turn.code, 'result-unknown');
    assert.equal(cold.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')?.usage.attempts, 1);
  }

  // --- Row 4a & 4b & 4c: saved candidate / definite failure before tool pairing -> zero re-sampling, pairs once; revoked uncited refuses ---
  for (const mode of ['candidate', 'failed-definite', 'revoked-uncited'] as const) {
    let crashDir = '';
    let sessionRef: Session | null = null;
    const protocol: ProviderProtocol = {
      async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
        if (isRecallSynthesis(request)) {
          const candidates = synthesisCandidates(request);
          yield { type: 'usage', usage: { input: 70, output: 14 }, finalFields: ['input', 'output'] };
          if (mode === 'failed-definite') throw new ModelError('upstream-error', false);
          yield {
            type: 'result',
            text: JSON.stringify({ status: 'answered', answer: 'saved-row4: 17秒', citations: [candidates[0].ref] }),
            stop: 'stop',
          };
          return;
        }
        if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
        if (request.payload.tools?.some(tool => tool.name === 'recall')) {
          const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('"synthesis"'));
          if (prior === undefined) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
          yield { type: 'result', text: 'live-done', stop: 'stop' };
          return;
        }
        if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: 'cited' }, 'p1') }; return; }
        if (!request.payload.messages.some(m => m.role === 'tool' && m.content === CORRECTED)) { yield { type: 'result', ...call('fetch', { q: 'uncited' }, 'p2') }; return; }
        if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
        yield { type: 'result', text: 'done', stop: 'stop' };
      },
    };
    const h = synthesisHarness(t, protocol, {
      synthesis: true,
      sources: ['vault'],
      toolText: args => (args as { q: string }).q === 'cited' ? FIRST : CORRECTED,
      authorize: access => {
        // Capture crash image right after attempt:<recallRef>:1 has its terminal on disk, BEFORE call:<callRef> pairs!
        if (sessionRef !== null && crashDir === '' && access.action === 'read') {
          const atts = recallAttempts(sessionRef);
          const calls = [...sessionRef.journal.records.values()].filter(v => typeof v === 'object' && v !== null && (v as { name?: string; status?: string }).name === 'recall' && (v as { status?: string }).status === 'running');
          if (atts.length === 1 && atts[0].value.status !== 'pending' && calls.length === 1) {
            crashDir = crashCopy(t, sessionRef);
          }
        }
        return true;
      },
    });
    sessionRef = h.session;
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');
    await h.server.close();
    assert.ok(crashDir !== '', `failed to capture Row 4 crash image for mode=${mode}`);

    let synthResampled = 0;
    let mainContinued = 0;
    let denyUncited = mode === 'revoked-uncited';
    const cold = h.reopen(
      {
        async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
          if (isRecallSynthesis(request)) { synthResampled += 1; throw new Error('Row 4 must NEVER resample'); }
          mainContinued += 1;
          yield { type: 'result', text: `row4-continued-${mode}`, stop: 'stop' };
        },
      },
      {
        dataDir: crashDir,
        authorize: access => {
          if (denyUncited && access.action === 'read' && access.tool?.name === 'fetch') {
            const args = access.tool.arguments as { q?: string };
            if (args?.q === 'uncited') return false;
          }
          return true;
        },
      },
    );
    assert.equal(cold.recover(), true);
    await bounded(cold.whenIdle());
    assert.equal(synthResampled, 0, `Row 4 (${mode}) must never resample`);
    assert.equal(recallAttempts(cold).length, 1, `Row 4 (${mode}) keeps single attempt`);

    if (mode === 'revoked-uncited') {
      denyUncited = false;
      assert.equal(mainContinued, 0);
      assert.equal(recallReceipts(cold).length, 0);
      const turn = [...cold.journal.records.values()].find(v => typeof v === 'object' && v !== null && (v as { requestId?: string; turnId?: string }).requestId === 'r2' && 'turnId' in (v as object)) as { status: string; code?: string };
      assert.equal(turn.status, 'failed');
      assert.equal(turn.code, 'forbidden');
    } else {
      assert.equal(mainContinued, 1);
      const receipts = recallReceipts(cold) as { synthesis: string; answer: string | null; citations: string[]; evidence: unknown[] }[];
      assert.equal(receipts.length, 1);
      if (mode === 'candidate') {
        assert.equal(receipts[0].synthesis, 'answered');
        assert.equal(receipts[0].answer, 'saved-row4: 17秒');
        assert.equal(receipts[0].citations.length, 1);
      } else {
        assert.equal(receipts[0].synthesis, 'unavailable');
        assert.equal(receipts[0].answer, null);
        assert.deepEqual(receipts[0].citations, []);
        assert.equal(receipts[0].evidence.length, 2);
      }
      const usage = cold.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')!;
      assert.equal(usage.usage.attempts, 1);
      assert.equal(usage.usage.tokens.input.observed, 70);
      assert.equal(usage.usage.tokens.output.observed, 14);
    }
  }

  // --- Row 1: declaration committed with dispatchStarted=false (not past dispatch) -> closes not-executed, 0 synthesis ---
  {
    const protocol = new Drive(request => {
      if (isSummary(request)) return text(SHORT_SUMMARY);
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool');
        if (prior === undefined) return call('recall', { query: '耗时' });
        return text('done');
      }
      if (!request.payload.messages.some(m => m.role === 'tool')) return call('fetch', { q: '初测' }, 'p1');
      if (!request.payload.messages.some(m => m.role === 'assistant' && m.content === REPLY)) return text(REPLY);
      return text('done');
    });
    const h = synthesisHarness(t, protocol, { synthesis: true, maxConcurrentTools: 2, toolText: () => FIRST });
    assert.equal((await bounded((await h.session.submit('r1', 'q1')).wait())).status, 'completed');
    assert.equal((await bounded((await h.session.submit('r2', QUESTION)).wait())).status, 'completed');
    // Truncate journal to the exact line where parallel declaration committed `dispatchStarted: false` before recall ran.
    const lines = readFileSync(h.session.journal.path, 'utf8').trimEnd().split('\n');
    const declLineIndex = lines.findIndex(line => line.includes('"name":"recall"') && line.includes('"dispatchStarted":false'));
    assert.ok(declLineIndex > 0, 'expected parallel declaration line with dispatchStarted:false');
    const row1Dir = crashCopy(t, h.session);
    const dst = join(row1Dir, basename(dirname(h.session.journal.path)), basename(h.session.journal.path));
    writeFileSync(dst, lines.slice(0, declLineIndex + 1).join('\n') + '\n', 'utf8');
    await h.server.close();

    let calls = 0;
    const cold = h.reopen({ async *stream() { calls += 1; throw new Error('Row 1 must not dispatch'); } }, { dataDir: row1Dir });
    assert.equal(cold.recover(), true);
    await bounded(cold.whenIdle());
    assert.equal(calls, 0);
    assert.equal(recallRequests(cold).length, 0);
    const recallCall = [...cold.journal.records.values()].find(v => typeof v === 'object' && v !== null && (v as { name?: string }).name === 'recall') as { status: string };
    assert.equal(recallCall.status, 'not-executed');
  }
});

test('recall synthesis in workflow investigation attributes purpose=recall to session, input, and investigation scopes', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-wf-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch.', parameters: FETCH,
    execute: (args: unknown) => (args as { q: string }).q === '初测' ? FIRST : CORRECTED,
    toModel: value => value,
  });
  const END = { type: 'object', properties: { summary: { type: 'string' } }, required: ['summary'] };
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', recall: { synthesis: true },
    execute: {
      configurations: {
        probe: { model: 'prov/text', instructions: 'Investigate.', tools: ['fetch'], end: END },
      },
    },
    initial: () => ({}),
    advance: async (_progress, ctx) => {
      const out = await ctx.investigate('scan', 'probe', 'start');
      ctx.finish(out);
    },
  });
  let round = 0;
  let synthCalls = 0;
  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isRecallSynthesis(request)) {
        synthCalls += 1;
        const candidates = synthesisCandidates(request);
        yield {
          type: 'result',
          text: JSON.stringify({ status: 'answered', answer: '调查召回结果：17秒', citations: [candidates[0].ref] }),
          stop: 'stop',
          usage: { input: 50, output: 15 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      if (isSummary(request)) {
        yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop', usage: { input: 20, output: 8 }, finalFields: ['input', 'output'] };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const prior = [...request.payload.messages].reverse().find(m => m.role === 'tool' && m.content.includes('"synthesis"'));
        if (prior === undefined) { yield { type: 'result', ...call('recall', { query: '耗时' }) }; return; }
        const parsed = JSON.parse(prior.content) as { synthesis: string; answer: string };
        assert.equal(parsed.synthesis, 'answered');
        yield { type: 'result', ...call('end', { summary: parsed.answer }, 'end-1') };
        return;
      }
      round += 1;
      if (round === 1) { yield { type: 'result', ...call('fetch', { q: '初测' }, 'f1') }; return; }
      if (round === 2) { yield { type: 'result', text: REPLY, stop: 'stop' }; return; }
      yield { type: 'result', text: REPLY, stop: 'stop' };
    },
  };
  const provider = { ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] };
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [provider], registeredTools: [fetch],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  const outcome = await bounded((await session.submit('w1', 'investigate')).wait());
  assert.equal(outcome.status, 'completed', JSON.stringify(outcome));
  assert.equal(synthCalls, 1);

  const rootRef = 'conversation:investigation:scan';
  const sessionUsage = session.usage();
  const inputUsage = session.usage({ requestId: 'w1' });
  const invUsage = session.usage({ requestId: 'w1', investigationRef: rootRef });
  for (const view of [sessionUsage, inputUsage, invUsage]) {
    const recallGroup = view.byPurpose.find(g => g.purpose === 'recall');
    assert.ok(recallGroup !== undefined);
    assert.equal(recallGroup.usage.attempts, 1);
    assert.equal(recallGroup.usage.tokens.input.observed, 50);
    assert.equal(recallGroup.usage.tokens.output.observed, 15);
    assert.equal(view.byPurpose.find(g => g.purpose === 'summary')?.usage.attempts, 1);
  }
});

test('milestone main chain (tasks.md 3.4): long business tool -> W-05 -> first replacement Chinese recall -> precise read -> read_artifact(p1) -> cold reopen -> revoke uncited zero delivery', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-recall-chain-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });

  const escapeUnit = 'A"\\中\n😀';
  const fullReport = `初测耗时17秒：${escapeUnit.repeat(1800)}REPORT_TAIL_END_99`;
  const correctionBody = '更正耗时5秒，替代初测17秒';
  const markerPattern = /^(?<prefix>[\s\S]*)\n\[truncated model text; source=(?<kind>evidence|projection)]\nread_artifact\(\{"artifactRef":"(?<ref>p1\.[0-9a-f]{64})","offset":(?<offset>\d+),"limit":8192\}\)$/;
  const END = { type: 'object', properties: { summary: { type: 'string' } }, required: ['summary'] };

  let reportExecutions = 0;
  let amendExecutions = 0;
  let revokeUncited = false;
  let postRevokeMainDispatches = 0;
  let askModelDispatches = 0;
  let synthesisDispatches = 0;

  const fetchReport = defineTool({
    name: 'fetch_report',
    description: 'Fetch long latency report.',
    parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    sources: ['reports'],
    execute: () => {
      reportExecutions += 1;
      return fullReport;
    },
    toModel: value => value as string,
  });
  const amendNote = defineTool({
    name: 'amend_note',
    description: 'Fetch latency correction note.',
    parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    sources: ['corrections'],
    execute: () => {
      amendExecutions += 1;
      return correctionBody;
    },
    toModel: value => value as string,
  });

  const channel = defineInteractiveChannel({
    name: 'interactive',
    version: '1',
    model: 'prov/text',
    instructions: 'Main milestone chain.',
    tools: ['fetch_report', 'amend_note'],
    recall: { synthesis: true },
    delegation: {
      maxGeneration: 1,
      maxChildren: 2,
      targets: {
        helper: { model: 'prov/text', instructions: 'Child helper.', end: END },
      },
    },
  });
  const provider: Provider = {
    ...PROVIDER,
    models: [{ id: 'text', contextTokens: 30000, maxOutputTokens: 200 }],
  };
  const authorize: Authorize = access => {
    if (revokeUncited && access.action === 'read') {
      if (access.tool?.name === 'amend_note') return false;
      if (access.sources?.includes('corrections')) return false;
    }
    return true;
  };
  const openServer = (protocol: ProviderProtocol) => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [provider],
      registeredTools: [fetchReport, amendNote],
      authorize,
      resolveCredential: () => 'secret',
      protocol,
    }) as AgentServer;
    servers.push(server);
    return server;
  };

  let r1Stage = 0;
  let initialRef = '';
  let correctionRef = '';
  let preciseOffset = 0;
  let precisePages = 0;
  let reassembledReceipt = '';
  let p1Ref = '';
  let p1Prefix = '';
  let p1Collected = '';
  let p1NextOffset = 0;
  let p1Done = false;
  let p1Pages = 0;

  const liveProtocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isRecallSynthesis(request)) {
        synthesisDispatches += 1;
        const candidates = synthesisCandidates(request);
        assert.equal(candidates.length, 2, 'synthesis must receive both initial and correction candidates');
        // Cite ONLY the first candidate (fetch_report); leave amend_note (corrections) uncited!
        yield {
          type: 'result',
          text: JSON.stringify({ status: 'answered', answer: '初测报告记录17秒', citations: [candidates[0].ref] }),
          stop: 'stop',
          usage: { input: 60, output: 16 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      if (isSummary(request)) {
        yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const last = request.payload.messages.at(-1);
        if (initialRef === '') {
          if (last?.role === 'user') {
            yield { type: 'result', ...call('recall', { query: '耗时' }, 'rc-q1') };
            return;
          }
          assert.equal(last?.role, 'tool');
          const found = JSON.parse(last.content) as {
            status: string;
            synthesis: string;
            answer: string;
            citations: string[];
            evidence: { ref: string; role: string; text: string }[];
          };
          assert.equal(found.status, 'matches');
          assert.equal(found.synthesis, 'answered');
          assert.equal(found.evidence.length, 2);
          assert.ok(found.evidence[0].text.includes('17秒'));
          assert.ok(found.evidence[1].text.includes('5秒'));
          assert.deepEqual(found.citations, [found.evidence[0].ref]);
          initialRef = found.evidence[0].ref;
          correctionRef = found.evidence[1].ref;
          yield { type: 'result', ...call('recall', { ref: initialRef, offset: 0, limit: 1500 }, 'rc-p0') };
          return;
        }
        if (p1Ref === '') {
          assert.equal(last?.role, 'tool');
          assert.ok(Buffer.byteLength(last.content, 'utf8') <= 4096);
          const page = JSON.parse(last.content) as { ref: string; offset: number; text: string; nextOffset: number; done: boolean };
          assert.equal(page.ref, initialRef);
          assert.equal(page.offset, preciseOffset);
          reassembledReceipt += page.text;
          preciseOffset = page.nextOffset;
          precisePages += 1;
          if (!page.done) {
            yield { type: 'result', ...call('recall', { ref: initialRef, offset: preciseOffset, limit: 1500 }, `rc-p${precisePages}`) };
            return;
          }
          const matched = markerPattern.exec(reassembledReceipt);
          assert.ok(matched?.groups, `reassembled recall receipt must carry p1 marker, got tail: ${reassembledReceipt.slice(-180)}`);
          p1Prefix = matched.groups.prefix;
          p1Ref = matched.groups.ref;
          p1NextOffset = Number(matched.groups.offset);
          assert.equal(Buffer.byteLength(p1Prefix, 'utf8'), p1NextOffset);
          yield { type: 'result', ...call('read_artifact', { artifactRef: p1Ref, offset: p1NextOffset, limit: 8192 }, 'art-0') };
          return;
        }
        assert.equal(last?.role, 'tool');
        assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192);
        const art = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
        assert.equal(art.artifactRef, p1Ref);
        p1Collected += art.text;
        p1NextOffset = art.nextOffset;
        p1Done = art.done;
        p1Pages += 1;
        assert.equal(p1Done, false, 'long escape-dense report must span multiple read_artifact pages across cold reopen');
        yield { type: 'result', text: 'r2-paused-for-cold-reopen', stop: 'stop' };
        return;
      }
      r1Stage += 1;
      if (r1Stage === 1) { yield { type: 'result', ...call('fetch_report', { id: 'rep-1' }, 'b1') }; return; }
      if (r1Stage === 2) { yield { type: 'result', ...call('amend_note', { id: 'amd-1' }, 'b2') }; return; }
      yield { type: 'result', text: 'a'.repeat(66000), stop: 'stop' };
    },
  };

  const sessionId = randomUUID();
  const server1 = openServer(liveProtocol);
  const session1 = server1.createSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session;
  assert.equal((await bounded((await session1.submit('r1', 'q1')).wait())).status, 'completed');
  const r2Result = await bounded((await session1.submit('r2', 'u'.repeat(27000))).wait());
  assert.equal(r2Result.status, 'completed', JSON.stringify(r2Result));
  assert.equal(compactions(session1).filter(c => c.replacement !== undefined).length, 1);
  assert.ok(precisePages >= 2);
  assert.equal(p1Pages, 1);
  assert.equal(p1Done, false);
  assert.equal(reportExecutions, 1);
  assert.equal(amendExecutions, 1);
  assert.equal(synthesisDispatches, 1);

  const recallCallEntry = [...session1.journal.records].find(
    ([id, value]) => id.startsWith('call:') && (value as { name?: string; recallRequestRef?: string }).name === 'recall' && typeof (value as { recallRequestRef?: string }).recallRequestRef === 'string',
  );
  assert.ok(recallCallEntry !== undefined);
  const recallCallRef = (recallCallEntry[1] as { callRef: string }).callRef;
  const mainCid = session1.activity().conversations.find(c => c.parentConversationId === null)?.conversationId;
  assert.ok(typeof mainCid === 'string' && mainCid.length > 0);

  // Cold close and reopen: continue recall(ref) AND read_artifact(p1) to done, then test revoke + relay zero delivery!
  servers.splice(servers.indexOf(server1), 1);
  await server1.close();

  let coldReadCorrection = false;
  let childAsked = false;
  let childSawForbidden = false;
  let childLastSeen = '';
  let r4Created = false;
  const observeDispatched = Promise.withResolvers<void>();
  t.after(() => observeDispatched.resolve());

  const coldProtocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      const firstSys = request.payload.messages[0]?.content ?? '';
      const isChild = firstSys.includes('Child helper.');
      const isAsk = request.payload.tools === undefined && !isSummary(request) && !isRecallSynthesis(request);
      if (isAsk) {
        askModelDispatches += 1;
        yield { type: 'result', text: 'must-not-ask', stop: 'stop' };
        return;
      }
      if (isChild) {
        const last = request.payload.messages.at(-1);
        if (!childAsked) {
          await bounded(observeDispatched.promise);
          childAsked = true;
          revokeUncited = true;
          yield { type: 'result', ...call('conversation_message', { mode: 'ask', conversationId: mainCid, content: '请转述耗时结论' }, 'ch-ask') };
          return;
        }
        childLastSeen = JSON.stringify(last);
        if (last?.role === 'tool' && last.content.includes('forbidden') && !last.content.includes('17秒') && !last.content.includes('5秒')) {
          childSawForbidden = true;
        }
        yield { type: 'result', ...call('end', { summary: 'ask-denied' }, 'ch-end') };
        return;
      }
      if (revokeUncited) {
        postRevokeMainDispatches += 1;
        yield { type: 'result', text: 'must-not-dispatch-main', stop: 'stop' };
        return;
      }
      const last = request.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'spawn-relay') {
        r4Created = true;
        yield { type: 'result', ...call('conversation_create', { key: 'relay-check', target: 'helper', material: 'ask main' }, 'cr-1') };
        return;
      }
      if (r4Created) {
        assert.equal(last?.role, 'tool');
        const created = JSON.parse(last.content) as { conversationId: string };
        observeDispatched.resolve();
        yield { type: 'result', ...call('conversation_observe', { conversationIds: [created.conversationId], wait: true }, 'obs-1') };
        return;
      }
      if (!coldReadCorrection) {
        if (last?.role === 'user') {
          yield { type: 'result', ...call('recall', { ref: correctionRef, offset: 0 }, 'cold-rc') };
          return;
        }
        assert.equal(last?.role, 'tool');
        const page = JSON.parse(last.content) as { ref: string; text: string; done: boolean };
        assert.equal(page.ref, correctionRef);
        assert.equal(page.text, correctionBody);
        assert.equal(page.done, true);
        coldReadCorrection = true;
        yield { type: 'result', ...call('read_artifact', { artifactRef: p1Ref, offset: p1NextOffset, limit: 8192 }, `art-${p1Pages}`) };
        return;
      }
      assert.equal(last?.role, 'tool');
      assert.ok(Buffer.byteLength(last.content, 'utf8') <= 8192);
      const art = JSON.parse(last.content) as { artifactRef: string; text: string; nextOffset: number; done: boolean };
      assert.equal(art.artifactRef, p1Ref);
      p1Collected += art.text;
      p1NextOffset = art.nextOffset;
      p1Done = art.done;
      p1Pages += 1;
      if (!p1Done) {
        yield { type: 'result', ...call('read_artifact', { artifactRef: p1Ref, offset: p1NextOffset, limit: 8192 }, `art-${p1Pages}`) };
        return;
      }
      yield { type: 'result', text: 'cold-continued-to-done', stop: 'stop' };
    },
  };

  const server2 = openServer(coldProtocol);
  const session2 = server2.openSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session;
  const r3 = await bounded((await session2.submit('r3', 'continue-after-reopen')).wait());
  assert.deepEqual(r3, { status: 'completed', output: 'cold-continued-to-done' });
  assert.equal(coldReadCorrection, true);
  assert.equal(p1Done, true);
  assert.ok(p1Pages >= 2);
  assert.equal(p1Prefix + p1Collected, fullReport);
  assert.ok(fullReport.endsWith('REPORT_TAIL_END_99'));

  // r4 spawns child, child revokes uncited candidate and attempts ask relay -> conversation-forbidden + main outbound forbidden!
  const r4 = await bounded((await session2.submit('r4', 'spawn-relay')).wait());
  assert.equal(r4Created, true);
  assert.equal(childSawForbidden, true, `r4=${JSON.stringify(r4)} childAsked=${childAsked} childLastSeen=${childLastSeen} askModelDispatches=${askModelDispatches}`);
  assert.deepEqual(r4, { status: 'failed', code: 'forbidden' });
  assert.equal(askModelDispatches, 0);
  assert.equal(postRevokeMainDispatches, 0);

  const forbidden = (error: unknown): boolean => error instanceof ServiceError && error.code === 'forbidden';
  assert.throws(() => session2.messages(), forbidden);
  assert.throws(() => session2.toolFacts({ requestId: 'r2', conversationId: mainCid }), forbidden);
  assert.throws(() => session2.readToolValue({ requestId: 'r2', conversationId: mainCid, callRef: recallCallRef, field: 'evidence' }), forbidden);

  // Cold reopen while uncited candidate stays revoked: zero delivery, zero model calls.
  servers.splice(servers.indexOf(server2), 1);
  await server2.close();
  let finalColdCalls = 0;
  const server3 = openServer({ async *stream() { finalColdCalls += 1; throw new Error('must not dispatch'); } });
  const session3 = server3.openSession({ channel: 'interactive', sessionId, principal: PRINCIPAL }) as Session;
  assert.throws(() => session3.messages(), forbidden);
  assert.throws(() => session3.toolFacts({ requestId: 'r2', conversationId: mainCid }), forbidden);
  assert.throws(() => session3.readToolValue({ requestId: 'r2', conversationId: mainCid, callRef: recallCallRef, field: 'evidence' }), forbidden);
  assert.equal(finalColdCalls, 0);
  assert.equal(session3.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')?.usage.attempts, 1);
  assert.equal(reportExecutions, 1);
  assert.equal(amendExecutions, 1);
});

test('129-unit partial query end-to-end: unique evidence in unit 129 and partial synthesis grounded only in searched window', async t => {
  let step = 0;
  let queryPhase = 0;
  let extraMode: 'none' | 'append' | 'fork' | 'roll-pad' | 'roll-check' = 'none';
  let uniqueNext: { query: string; cursor: string } | null = null;
  let partialNext: { query: string; cursor: string } | null = null;
  const synthPayloads: { query: string; texts: string[] }[] = [];

  const protocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isRecallSynthesis(request)) {
        const candidates = synthesisCandidates(request);
        synthPayloads.push({ query: String(synthPayloads.length), texts: candidates.map(c => c.text) });
        yield {
          type: 'result',
          text: JSON.stringify({
            status: 'answered',
            answer: `基于当前批:${candidates.map(c => c.text).join('|')}`,
            citations: [candidates[0].ref],
          }),
          stop: 'stop',
          usage: { input: 35, output: 12 },
          finalFields: ['input', 'output'],
        };
        return;
      }
      if (isSummary(request)) {
        yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' };
        return;
      }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const last = request.payload.messages.at(-1);
        if (extraMode === 'append') {
          if (last?.role === 'user') {
            yield { type: 'result', ...call('recall', uniqueNext!, 'q-append') };
            return;
          }
          assert.equal(last?.role, 'tool');
          const res = JSON.parse(last.content) as { status: string; evidence: { text: string }[]; next: unknown };
          assert.equal(res.status, 'matches');
          assert.ok(res.evidence.some(e => e.text.includes('ALPHA129')));
          assert.equal(res.next, null);
          yield { type: 'result', text: 'append-cursor-ok', stop: 'stop' };
          return;
        }
        if (extraMode === 'fork') {
          if (last?.role === 'user') {
            yield { type: 'result', ...call('recall', uniqueNext!, 'q-fork') };
            return;
          }
          assert.equal(last?.role, 'tool');
          assert.ok(last.content.includes('recall-not-found'), `forked branch must reject old cursor, got: ${last.content}`);
          yield { type: 'result', text: 'fork-cursor-rejected', stop: 'stop' };
          return;
        }
        if (extraMode === 'roll-pad') {
          yield { type: 'result', text: 'p'.repeat(24000), stop: 'stop' };
          return;
        }
        if (extraMode === 'roll-check') {
          if (last?.role === 'user') {
            yield { type: 'result', ...call('recall', uniqueNext!, 'q-roll') };
            return;
          }
          assert.equal(last?.role, 'tool');
          assert.ok(last.content.includes('recall-not-found'), `rolling adoption must reject old cursor, got: ${last.content}`);
          yield { type: 'result', text: 'roll-cursor-rejected', stop: 'stop' };
          return;
        }
        if (queryPhase === 0) {
          queryPhase = 1;
          yield { type: 'result', ...call('recall', { query: 'ALPHA129' }, 'q-129-1') };
          return;
        }
        if (queryPhase === 1) {
          assert.equal(last?.role, 'tool');
          const p1 = JSON.parse(last.content) as {
            status: string; evidence: unknown[]; synthesis: string; answer: unknown; citations: unknown[];
            next: { query: string; cursor: string } | null;
          };
          assert.equal(p1.status, 'partial');
          assert.deepEqual(p1.evidence, []);
          assert.equal(p1.synthesis, 'skipped');
          assert.equal(p1.answer, null);
          assert.deepEqual(p1.citations, []);
          assert.ok(p1.next !== null && p1.next.query === 'ALPHA129');
          assert.equal(synthPayloads.length, 0, 'zero-hit partial page must not invoke synthesis');
          uniqueNext = p1.next;
          queryPhase = 2;
          yield { type: 'result', ...call('recall', uniqueNext, 'q-129-2') };
          return;
        }
        if (queryPhase === 2) {
          assert.equal(last?.role, 'tool');
          const p2 = JSON.parse(last.content) as {
            status: string; evidence: { text: string }[]; synthesis: string; answer: string; next: unknown;
          };
          assert.equal(p2.status, 'matches');
          assert.equal(p2.synthesis, 'answered');
          assert.equal(p2.next, null);
          assert.ok(p2.evidence.some(e => e.text.includes('ALPHA129')));
          assert.equal(synthPayloads.length, 1);
          queryPhase = 3;
          // Query matching BOTH first-128 unit (ALPHA_RECENT) AND 129th unit (ALPHA129):
          // first partial page synthesis must ONLY see searched window (no ALPHA129).
          yield { type: 'result', ...call('recall', { query: 'ALPHA' }, 'q-alpha-1') };
          return;
        }
        if (queryPhase === 3) {
          assert.equal(last?.role, 'tool');
          const p1 = JSON.parse(last.content) as {
            status: string; evidence: { text: string }[]; synthesis: string; answer: string;
            next: { query: string; cursor: string } | null;
          };
          assert.equal(p1.status, 'partial');
          assert.equal(p1.synthesis, 'answered');
          assert.ok(p1.next !== null && p1.next.query === 'ALPHA');
          assert.ok(p1.evidence.some(e => e.text.includes('ALPHA_RECENT')));
          assert.equal(p1.evidence.some(e => e.text.includes('ALPHA129')), false);
          assert.equal(synthPayloads.length, 2);
          assert.ok(synthPayloads[1].texts.some(text => text.includes('ALPHA_RECENT')));
          assert.equal(synthPayloads[1].texts.some(text => text.includes('ALPHA129')), false, 'partial synthesis must ground ONLY in searched 128 units');
          partialNext = p1.next;
          queryPhase = 4;
          // Wrong query with valid cursor must fail with recall-not-found.
          yield { type: 'result', ...call('recall', { query: '其他问题', cursor: partialNext.cursor }, 'q-alpha-bad') };
          return;
        }
        if (queryPhase === 4) {
          assert.equal(last?.role, 'tool');
          assert.ok(last.content.includes('recall-not-found'));
          queryPhase = 5;
          yield { type: 'result', ...call('recall', partialNext!, 'q-alpha-2') };
          return;
        }
        assert.equal(last?.role, 'tool');
        const p2 = JSON.parse(last.content) as {
          status: string; evidence: { text: string }[]; synthesis: string; next: unknown;
        };
        assert.equal(p2.status, 'matches');
        assert.equal(p2.synthesis, 'answered');
        assert.equal(p2.next, null);
        assert.ok(p2.evidence.some(e => e.text.includes('ALPHA129')));
        assert.equal(synthPayloads.length, 3);
        assert.ok(synthPayloads[2].texts.some(text => text.includes('ALPHA129')));
        assert.equal(synthPayloads[2].texts.some(text => text.includes('ALPHA_RECENT')), false);
        yield { type: 'result', text: 'partial-129-done', stop: 'stop' };
        return;
      }
      // Build exactly 129 closed units in r1: 128 sequential fetch calls (u0..u127) + 1 final assistant reply.
      if (step < RECALL_PAGE_UNITS) {
        const index = step;
        step += 1;
        yield { type: 'result', ...call('fetch', { q: `u${index}` }, `c-${index}`) };
        return;
      }
      yield { type: 'result', text: `汇总完成${'a'.repeat(54000)}`, stop: 'stop' };
    },
  };

  const h = synthesisHarness(t, protocol, {
    synthesis: true,
    contextTokens: 64000,
    toolText: args => {
      const q = (args as { q: string }).q;
      if (q === 'u0') return '唯一证据ALPHA129：最终阈值99';
      if (q === `u${RECALL_PAGE_UNITS - 1}`) return '近窗线索ALPHA_RECENT：阶段值42';
      return `噪声${q}`;
    },
  });
  assert.equal((await bounded((await h.session.submit('r1', 'seed-129')).wait(), 20000)).status, 'completed');
  assert.equal(h.executed.length, RECALL_PAGE_UNITS);
  const r2 = await bounded((await h.session.submit('r2', 'u'.repeat(114000))).wait(), 20000);
  assert.deepEqual(r2, { status: 'completed', output: 'partial-129-done' });
  assert.equal(synthPayloads.length, 3);
  assert.equal(h.session.usage({ requestId: 'r2' }).byPurpose.find(g => g.purpose === 'recall')?.usage.attempts, 3);
  assert.ok(uniqueNext !== null);

  // Positive: same adoption after normal append (new turn r3) keeps partial.next.cursor valid.
  extraMode = 'append';
  const r3 = await bounded((await h.session.submit('r3', 'after-normal-append')).wait(), 20000);
  assert.deepEqual(r3, { status: 'completed', output: 'append-cursor-ok' });

  // Negative 1: forked branch rejects old branch's partial.next.cursor with recall-not-found.
  const points = h.session.safePoints();
  assert.ok(points.branch !== null && points.items.length > 0);
  const forked = h.session.rewind({ operationId: 'fork-129', pointId: points.items.at(-1)!.pointId, expectedHead: points.branch });
  extraMode = 'fork';
  const b1 = await bounded((await h.session.submit('b1', 'on-fork', { branchId: forked.branch.branchId })).wait(), 20000);
  assert.deepEqual(b1, { status: 'completed', output: 'fork-cursor-rejected' });

  // Negative 2: rolling adoption changing span endpoints rejects old cursor with recall-not-found.
  extraMode = 'roll-check';
  const b3 = await bounded((await h.session.submit('b3', 'w'.repeat(72000), { branchId: forked.branch.branchId })).wait(), 20000);
  assert.deepEqual(b3, { status: 'completed', output: 'roll-cursor-rejected' });
  assert.ok(compactions(h.session).filter(c => c.replacement !== undefined).length >= 2);

  // Negative 3: deleted & recreated session with identical sessionId rejects old instance cursor.
  const savedSessionId = h.sessionId;
  const savedCursor = uniqueNext!;
  await h.server.close();
  let recreatedRejected = false;
  const recreateProtocol: ProviderProtocol = {
    async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
      if (isSummary(request)) { yield { type: 'result', text: SHORT_SUMMARY, stop: 'stop' }; return; }
      if (request.payload.tools?.some(tool => tool.name === 'recall')) {
        const last = request.payload.messages.at(-1);
        if (last?.role === 'user') {
          yield { type: 'result', ...call('recall', savedCursor, 'q-recreate') };
          return;
        }
        assert.equal(last?.role, 'tool');
        assert.ok(last.content.includes('recall-not-found'), `recreated instance must reject old cursor, got: ${last.content}`);
        recreatedRejected = true;
        yield { type: 'result', text: 'recreate-cursor-rejected', stop: 'stop' };
        return;
      }
      if (!request.payload.messages.some(m => m.role === 'tool')) { yield { type: 'result', ...call('fetch', { q: 'u0' }, 'rc-f1') }; return; }
      yield { type: 'result', text: REPLY, stop: 'stop' };
    },
  };
  const recreatedServer = createAgentServer({
    dataDir: h.dataDir,
    channels: [defineInteractiveChannel({ name: 'interactive', version: '1', model: 'prov/text', instructions: 'Chat briefly.', tools: ['fetch'] })],
    providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }] }],
    registeredTools: [defineTool({ name: 'fetch', description: 'Fetch.', parameters: FETCH, execute: () => '唯一证据ALPHA129', toModel: v => v as string })],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: recreateProtocol,
  }) as AgentServer;
  t.after(async () => { await recreatedServer.close(); });
  await recreatedServer.deleteSession({ channel: 'interactive', sessionId: savedSessionId });
  const recreated = recreatedServer.createSession({ channel: 'interactive', sessionId: savedSessionId, principal: PRINCIPAL }) as Session;
  assert.equal((await bounded((await recreated.submit('n1', 'seed')).wait())).status, 'completed');
  const n2 = await bounded((await recreated.submit('n2', QUESTION)).wait());
  assert.deepEqual(n2, { status: 'completed', output: 'recreate-cursor-rejected' });
  assert.equal(recreatedRejected, true);
});



