/** Original adopted response bodies require current model and actual material reads. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { HEADINGS } from '../src/core/context/compaction.js';
import { ASK_INSTRUCTION } from '../src/core/conversation/delegation/message.js';
import { useClock } from '../src/util/time.js';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel, defineLoopChannel, defineTool, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { ModelResult, ProviderProtocol } from '../src/llm/types.js';
import type { ResponseView } from '../src/core/surface/response.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const root = { model: 'prov/text', instructions: 'Root.', end: END };
const gen = () => defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Main.' });
const chat = (tools: string[] = []) => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools });
const text = (value = '界😀answer'): ModelResult => ({ text: value, stop: 'stop', blocks: [{ type: 'reasoning', text: 'private😀' }, { type: 'text', text: value }] });
const call = (name: string, args: unknown = {}): ModelResult => ({ text: '', stop: 'tools', toolCalls: [{ id: randomUUID(), name, arguments: JSON.stringify(args) }] });
class Script implements ProviderProtocol {
  calls = 0;
  constructor(private readonly outcomes: ModelResult[]) {}
  async *stream() { this.calls++; const result = this.outcomes.shift(); assert.ok(result); yield { type: 'result' as const, ...result }; }
}
function workspace(t: TestContext, channel: Channel = gen(), protocol: ProviderProtocol = new Script([text()]), authorize: Authorize = () => true,
  tools: ReturnType<typeof defineTool>[] = []) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-response-')); const servers: ReturnType<typeof createAgentServer>[] = [];
  const sessionId = randomUUID(); const principal = { ...PRINCIPAL };
  const open = (nextChannel = channel, nextProtocol = protocol, nextTools = tools, modelId = 'text') => {
    const server = createAgentServer({ dataDir, channels: [nextChannel], registeredTools: nextTools, providers: [{ ...PROVIDER, models: [{ id: modelId, contextTokens: 6000, maxOutputTokens: 200 }] }],
      protocol: nextProtocol, authorize, resolveCredential: () => 'secret' }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: nextChannel.name, sessionId, principal }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, principal, bytes: (session: Session) => readFileSync(session.journal.path) };
}
async function complete(session: Session, id = 'r1', content = 'go') { const result = await (await session.submit(id, content)).wait(); assert.equal(result.status, 'completed', JSON.stringify(result)); await session.whenIdle(); }
const refs = (session: Session) => session.activity().requests.map(request => request.requestRef)
  .sort((a, b) => session.journal.versions(`request:${a}`)[0].commitSeq - session.journal.versions(`request:${b}`)[0].commitSeq);
const response = (session: Session, ref: unknown): ResponseView => (session as Session & { response(ref: unknown): ResponseView }).response(ref);
const original = (session: Session, ref: string) => structuredClone(session.journal.snapshot().get(`request:${ref}`)) as Record<string, unknown>;

/** Malformed logical fixtures exercise reader checks without asking the codec to emit damage. */
function captured(t: TestContext, session: Session, change: (records: Map<string, unknown>) => void, read: () => void) {
  const snapshot = session.journal.snapshot.bind(session.journal); const seq = session.journal.seq;
  const mock = t.mock.method(session.journal, 'snapshot', (options?: Parameters<Session['journal']['snapshot']>[0]) => {
    const records = snapshot(options); if (options?.untilSeq === seq && options?.seqs === undefined) change(records); return records;
  });
  try { read(); } finally { mock.mock.restore(); }
}
function tool(name = 'work', sources = ['original']) { return defineTool({ name, description: 'Work.', sources, parameters: { type: 'object' }, execute: args => args }); }

for (const mode of ['model', 'producer', 'principal', 'close'] as const) {
  test(`delivery second pass ${mode} refuses the buffered response without business writes`, async t => {
    let reading = false; let models = 0; let producers = 0;
    const space = workspace(t, chat(['work']), new Script([call('work', { value: 'private' }), text()]), access => {
      if (!reading || access.action !== 'read') return true;
      if (access.model && ++models === 2 && mode === 'model') return false;
      if (access.tool && ++producers === 2) {
        if (mode === 'producer') return null;
        if (mode === 'principal') space.principal.id = 'changed';
        if (mode === 'close') void space.session.close();
      }
      return true;
    }, [tool()]);
    await complete(space.session); const ref = refs(space.session).at(-1)!; const before = space.bytes(space.session); const terminal = space.session.journal.snapshot().get('turn:' + (original(space.session, ref).owner as { turnId: string }).turnId);
    reading = true;
    assert.throws(() => response(space.session, ref), error(mode === 'producer' ? 'authorization-unavailable' : mode === 'close' ? 'session-closed' : 'forbidden', mode === 'model' || mode === 'principal' ? 403 : 503));
    space.principal.id = PRINCIPAL.id; assert.deepEqual(space.bytes(space.session), before);
    assert.deepEqual(space.session.journal.snapshot().get('turn:' + (original(space.session, ref).owner as { turnId: string }).turnId), terminal);
  });
}

test('metadata permission alone never releases a body and current model rejection precedes materials', async t => {
  let decision: boolean | null = true; let reading = false; let producerReads = 0;
  const { session } = workspace(t, chat(['work']), new Script([call('work'), text()]), access => {
    if (!reading || access.action !== 'read') return true;
    if (access.tool) producerReads++;
    return access.model ? decision : true;
  }, [tool()]);
  await complete(session); const ref = refs(session).at(-1)!; reading = true;
  for (const next of [false, null]) { decision = next; assert.throws(() => response(session, ref), error(next === false ? 'forbidden' : 'authorization-unavailable', next === false ? 403 : 503)); }
  assert.equal(producerReads, 0); assert.ok(session.context(ref));
});

test('original producer window excludes later tools and still authorizes earlier original prepared values', async t => {
  let reading = false; const seen: string[] = [];
  const { session } = workspace(t, chat(['first', 'later']), new Script([call('first', { value: 1 }), call('later', { value: 2 }), text()]), access => {
    if (reading && access.tool) { seen.push(access.tool.name); if (access.tool.name === 'later') return false; }
    return true;
  }, [tool('first', ['old']), tool('later', ['future'])]);
  await complete(session); const known = refs(session); reading = true;
  assert.equal(response(session, known[1]).stop, 'tools'); assert.deepEqual(seen, ['first', 'first']);
  seen.length = 0; assert.throws(() => response(session, known[2]), error('forbidden', 403)); assert.deepEqual(seen, ['first', 'later']);
});

test('preparedRef source-only read precedes artifact IO and exact original resource read', async t => {
  let reading = false; let deny = true; const accesses: Access[] = []; const value = '界😀'.repeat(12000);
  const { session } = workspace(t, chat(['work']), new Script([call('work', { value }), text()]), access => {
    if (reading) { accesses.push(structuredClone(access)); if (access.sources?.includes('original') && !access.tool && deny) return false; } return true;
  }, [tool()]);
  await complete(session); const ref = refs(session).at(-1)!; let artifactReads = 0; const originalRead = fs.readFileSync;
  t.mock.method(fs, 'readFileSync', (...args: Parameters<typeof fs.readFileSync>) => { if (String(args[0]).includes('/artifacts/')) artifactReads++; return originalRead(...args); }); syncBuiltinESMExports();
  try {
    reading = true; assert.throws(() => response(session, ref), error('forbidden', 403)); assert.equal(artifactReads, 0);
    deny = false; accesses.length = 0; assert.equal(response(session, ref).text, '界😀answer'); assert.equal(artifactReads, 1);
    assert.deepEqual(accesses.filter(access => access.tool).map(access => access.tool?.arguments), [{ value }, { value }]);
    assert.deepEqual(accesses.map(access => access.model ? 'model' : access.tool ? 'producer' : access.sources?.length ? 'source' : 'base'), ['base', 'model', 'source', 'producer', 'base', 'model', 'producer']);
  } finally { t.mock.restoreAll(); syncBuiltinESMExports(); }
});

test('absent/null result is 404, malformed known results are 503, no attempts or valid budget are required', async t => {
  const { session } = workspace(t); await complete(session); const ref = refs(session)[0]; const expected = response(session, ref);
  for (const result of [undefined, null, false, {}, { text: 'wrong', stop: 'stop', blocks: [] }]) {
    captured(t, session, records => { const request = original(session, ref); if (result === undefined) delete request.result; else request.result = result; records.set(`request:${ref}`, request); }, () => {
      assert.throws(() => response(session, ref), error(result == null ? 'response-not-found' : 'corrupt-session', result == null ? 404 : 503));
    });
  }
  captured(t, session, records => {
    for (const key of records.keys()) if (key.startsWith('attempt:')) records.delete(key);
    const request = records.get(`request:${ref}`) as Record<string, unknown>; request.contextBudget = false; request.maxOutputTokens = 'broken';
  }, () => assert.deepEqual(response(session, ref), expected));
});

test('saved source absent is unavailable while malformed, future upper, wrong CID and conflicting payload are corrupt', async t => {
  const { session } = workspace(t, chat()); await complete(session); const ref = refs(session)[0]; const request = original(session, ref); const source = request.historySource as Record<string, unknown>;
  const patches: Record<string, unknown>[] = [{ historySource: undefined }, { historySource: null }, { historySource: { ...source, extra: true } }, { historySource: { ...source, untilCommit: session.journal.seq } },
    { historySource: { ...source, branchId: null, head: null } }, { historySource: { ...source, conversationId: 'wrong' } }, { historySource: { ...source, head: 'missing' } }, { messages: [{ role: 'system', content: 'different' }] }];
  for (const patch of patches) captured(t, session, records => {
    const changed = { ...request, ...patch }; if (patch.historySource === undefined && Object.hasOwn(patch, 'historySource')) delete changed.historySource;
    records.set(`request:${ref}`, changed);
  }, () => assert.throws(() => response(session, ref), error(Object.hasOwn(patch, 'historySource') && patch.historySource === undefined ? 'authorization-unavailable' : 'corrupt-session')));
  const generation = workspace(t); await complete(generation.session); const directRef = refs(generation.session)[0];
  for (const patch of [{ purpose: 'ask' }, { replaces: 'missing' }, { purpose: 'summary', summaryFor: directRef }]) captured(t, generation.session,
    records => records.set(`request:${directRef}`, { ...(records.get(`request:${directRef}`) as object), ...patch }), () => assert.throws(() => response(generation.session, directRef), error('corrupt-session')));
});

test('read callback append and rewind keep the captured response seq and original old-head material', async t => {
  let hook: (() => void) | undefined;
  const space = workspace(t, chat(), new Script([text('old'), text('new'), text('branch')]), access => { if (access.action === 'read' && hook) { const run = hook; hook = undefined; run(); } return true; });
  const { session } = space; await complete(session); const ref = refs(session)[0]; const expected = response(session, ref);
  let submitted: ReturnType<Session['submit']> | undefined; hook = () => { submitted = session.submit('new', 'later'); };
  assert.deepEqual(response(session, ref), expected); await (await submitted!).wait(); await session.whenIdle();
  const points = session.safePoints(); const before = response(session, ref);
  hook = () => { session.rewind({ operationId: 'fork', pointId: points.items[0].pointId, expectedHead: points.branch! }); };
  assert.deepEqual(response(session, ref), before); await complete(session, 'branch');
  assert.deepEqual({ ...response(session, ref), commitSeq: expected.commitSeq }, expected);
});

test('summary selects only its actual half-open range; replacement retains the whole original answer material', async t => {
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n'); let reading = false; let deny = ''; const seen: string[] = [];
  const space = workspace(t, chat(['first', 'tail']), new Script([call('first'), text('a'.repeat(12000)), text(summary), call('tail'), text('b'.repeat(8000)), text(summary), text('done')]), access => {
    if (reading && access.tool) { seen.push(access.tool.name); if (access.tool.name === deny) return false; } return true;
  }, [tool('first'), tool('tail')]);
  const { session } = space; await complete(session, 'first'); await complete(session, 'second', 'u'.repeat(6000));
  const requests = session.activity().requests; const summaryRef = requests.find(request => request.purpose === 'summary')!.requestRef;
  const saved = original(session, summaryRef); const sourceRef = saved.summaryFor as string;
  const replacementRef = requests.find(request => original(session, request.requestRef).replaces === sourceRef)!.requestRef;
  reading = true; deny = 'tail'; assert.equal(response(session, summaryRef).text, summary); assert.deepEqual(seen, ['first', 'first']); seen.length = 0;
  assert.equal(response(session, replacementRef).stop, 'tools'); assert.deepEqual(seen, ['first', 'first']);
  deny = 'first'; assert.throws(() => response(session, summaryRef), error('forbidden', 403)); assert.throws(() => response(session, replacementRef), error('forbidden', 403));
  deny = ''; const source = saved.historySource as Record<string, unknown>;
  for (const patch of [{ historySource: { ...source, range: { from: 0, to: 1 } } }, { messages: [{ role: 'system', content: 's' }, { role: 'user', content: 'bad payload' }] }]) captured(t, session,
    records => records.set(`request:${summaryRef}`, { ...saved, ...patch }), () => assert.throws(() => response(session, summaryRef), error('corrupt-session')));
  captured(t, session, records => { const source = records.get(`request:${sourceRef}`) as Record<string, unknown>; delete source.historySource; },
    () => assert.throws(() => response(session, replacementRef), error('authorization-unavailable')));
  captured(t, session, records => { const replacement = records.get(`request:${replacementRef}`) as Record<string, unknown>; replacement.replaces = replacementRef; },
    () => assert.throws(() => response(session, replacementRef), error('corrupt-session')));
  reading = false; await complete(session, 'third', 'v'.repeat(6000));
  const rolling = session.activity().requests.filter(request => request.purpose === 'summary' && request.requestRef !== summaryRef); assert.equal(rolling.length, 1);
  const rollingRef = rolling[0].requestRef; const rollingSource = original(session, rollingRef).summaryFor as string;
  const rollingReplacement = session.activity().requests.find(request => original(session, request.requestRef).replaces === rollingSource)!.requestRef;
  seen.length = 0; reading = true; assert.equal(response(session, rollingRef).text, summary); assert.deepEqual(seen, ['first', 'tail', 'first', 'tail']);
  seen.length = 0; assert.equal(response(session, rollingReplacement).text, 'done'); assert.deepEqual(seen, ['first', 'tail', 'first', 'tail']);
});

test('ask response reads its target closed prefix before its own receipt exists, and validates sender tree', async t => {
  const active = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>(); t.after(() => release.resolve());
  let parent = 0; let child = 0; let during: ResponseView | undefined; let reading = false; const seen: string[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    if (request.payload.messages.at(-2)?.content === ASK_INSTRUCTION) { yield { type: 'result', ...text('ask answer') }; return; }
    if (request.payload.messages[0].content.includes('Child probe.')) {
      if (child++ === 0) { await active.promise; const cid = /your parent conversation ID is ([^.;\s]+)/.exec(request.payload.messages[0].content)![1]; yield { type: 'result', ...call('conversation_message', { mode: 'ask', conversationId: cid, content: 'question?' }) }; }
      else yield { type: 'result', ...call('end', { answer: 'child done' }) }; return;
    }
    yield { type: 'result', ...(parent++ === 0 ? call('conversation_create', { key: 'reader', target: 'reader' }) : parent === 2 ? call('fetch') : text('done')) };
  } };
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Parent.', tools: ['fetch'], delegation: {
    maxGeneration: 1, maxChildren: 1, targets: { reader: { model: 'prov/text', instructions: 'Child probe.', end: END } },
  } });
  const fetch = defineTool({ name: 'fetch', description: 'Future.', parameters: { type: 'object' }, sources: ['future'], execute: async () => { active.resolve(); await release.promise; return 'future'; } });
  const { session } = workspace(t, channel, protocol, access => { if (reading && access.tool) { seen.push(access.tool.name); if (access.tool.name === 'fetch') return false; } return true; }, [fetch]);
  const commit = session.commitAttempt.bind(session);
  t.mock.method(session, 'commitAttempt', (...args: Parameters<Session['commitAttempt']>) => {
    const adopted = commit(...args); const request = session.journal.records.get(`request:${args[1]}`) as Record<string, unknown>;
    if (adopted && args[2].status === 'succeeded' && request.purpose === 'ask') {
      const ownCall = [...session.journal.records.values()].find(value => value && typeof value === 'object' && (value as { name?: string }).name === 'conversation_message') as { evidence?: unknown };
      assert.ok(ownCall); assert.equal(ownCall.evidence == null, true);
      const ref = session.activity().requests.find(request => request.purpose === 'ask')!.requestRef;
      reading = true; try { during = response(session, ref); } finally { reading = false; release.resolve(); }
    }
    return adopted;
  });
  await complete(session); assert.equal(during?.text, 'ask answer'); assert.deepEqual(seen, ['conversation_create', 'conversation_create']);
  const ref = session.activity().requests.find(request => request.purpose === 'ask')!.requestRef; reading = true;
  assert.equal(response(session, ref).text, 'ask answer');
  const childAnswers = session.activity().requests.filter(request => request.origin === 'child-interactive' && request.purpose === 'answer');
  assert.equal(childAnswers.length, 2); for (const request of childAnswers) assert.equal(response(session, request.requestRef).stop, 'tools');
  assert.equal(seen.includes('fetch'), false);
  const saved = original(session, ref);
  for (const patch of [{ historyUntilCommit: 0 }, { historySource: { ...(saved.historySource as object), conversationKey: (saved.owner as { conversationKey: string }).conversationKey } },
    { messages: (saved.messages as unknown[]).slice(0, -1) }]) captured(t, session,
    records => records.set(`request:${ref}`, { ...saved, ...patch }), () => assert.throws(() => response(session, ref), error('corrupt-session')));
});

test('cold removed tools/models still read original model and sources with no execution, clock or writes', async t => {
  let reading = false; const reads: Access[] = [];
  const space = workspace(t, chat(['work']), new Script([call('work', { value: 'kept' }), text()]), access => { if (reading) reads.push(structuredClone(access)); return true; }, [tool()]);
  await complete(space.session); const ref = refs(space.session).at(-1)!; const expected = response(space.session, ref); await space.server.close();
  const nextChannel = defineInteractiveChannel({ name: 'chat', version: '2', model: 'prov/new', instructions: 'Changed.' });
  const cold = space.open(nextChannel, { async *stream() { throw new Error('unexpected model'); } }, [], 'new'); const before = space.bytes(cold.session);
  t.mock.method(cold.session, 'recover', () => { throw new Error('unexpected recovery'); });
  t.mock.method(cold.session, 'secretFor', () => { throw new Error('unexpected credentials'); });
  reading = true; const prior = useClock({ now() { throw new Error('unexpected clock'); }, callLater() { throw new Error('unexpected timer'); } });
  try { assert.deepEqual(response(cold.session, ref), expected); } finally { useClock(prior); }
  assert.deepEqual(reads.filter(access => access.model).map(access => access.model), ['prov/text', 'prov/text']);
  assert.deepEqual(reads.filter(access => access.tool).map(access => [access.tool, access.sources]), [[{ name: 'work', arguments: { value: 'kept' } }, ['original']], [{ name: 'work', arguments: { value: 'kept' } }, ['original']]]);
  assert.deepEqual(space.bytes(cold.session), before);
});

test('recovery replacing a scoped key with new CID preserves old response source and old physical namespace', async t => {
  let step = 0; const held = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = { async *stream(_request, signal) {
    if (step++ === 0) yield { type: 'result', ...text('old body') };
    else { held.resolve(); await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true })); throw new Error('closed'); }
  } };
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { probe: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
  const space = workspace(t, channel, protocol); const { session } = space;
  await session.submit('r1', 'go'); await held.promise; const ref = refs(session)[0]; const expected = response(session, ref);
  const source = original(session, ref).historySource as { conversationKey: string; conversationId: string };
  await space.server.close();
  const cold = space.open(channel, new Script([call('end', { answer: 'recovered' })]));
  cold.server.recover(); await (await cold.session.submit('r1', 'ignored')).wait(); await cold.session.whenIdle();
  const current = cold.session.journal.records.get(source.conversationKey) as { conversationId: string };
  assert.notEqual(current.conversationId, source.conversationId);
  assert.deepEqual({ ...response(cold.session, ref), commitSeq: expected.commitSeq }, expected);
});

for (const kind of ['generation', 'interactive', 'workflow', 'loop'] as const) {
  test(`public ${kind} opaque requestRef returns canonical ordered blocks and checks original model twice`, async t => {
    let reading = false; const reads: Access[] = [];
    const channel = kind === 'generation' ? gen() : kind === 'interactive' ? chat()
      : kind === 'workflow' ? defineWorkflowChannel({ name: 'flow', version: '1', execute: { configurations: { direct: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.request('direct', 'direct', 'go')) })
      : defineLoopChannel({ name: 'loop', version: '1', intervalMs: 3600000, execute: { configurations: { probe: root } }, initial: () => ({}), advance: async (_p, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'go')) });
    const protocol = new Script([kind === 'loop' ? call('end', { answer: 'done' }) : text('界😀'.repeat(10000))]);
    const space = workspace(t, channel, protocol, access => { if (reading) reads.push(structuredClone(access)); return true; });
    await complete(space.session); const ref = refs(space.session)[0]; const saved = original(space.session, ref); const seq = space.session.journal.seq; const before = space.bytes(space.session);
    reading = true; const view = response(space.session, ref);
    assert.deepEqual(view, { sessionId: space.session.sessionId, requestRef: ref, commitSeq: seq, model: saved.model, ...(saved.result as object) });
    assert.deepEqual(reads.map(read => ({ model: (read as Access & { model?: string }).model, tool: read.tool, sources: read.sources })),
      [{ model: undefined, tool: undefined, sources: [] }, { model: 'prov/text', tool: undefined, sources: [] }, { model: undefined, tool: undefined, sources: [] }, { model: 'prov/text', tool: undefined, sources: [] }]);
    view.blocks.push({ type: 'text', text: 'mutated' }); if (view.blocks[0]) view.blocks[0].text = 'changed';
    assert.deepEqual(response(space.session, ref).blocks, (saved.result as ResponseView).blocks);
    assert.deepEqual(space.bytes(space.session), before); assert.equal(protocol.calls, 1);
  });
}

test('invalid refs precede lifecycle with zero auth; base read precedes existence', async t => {
  let decision: boolean | null = true; let reads = 0;
  const { session } = workspace(t, gen(), new Script([text()]), access => { if (access.action === 'read') { reads++; return decision; } return true; });
  for (const ref of ['', null, undefined, 1, {}, []]) assert.throws(() => response(session, ref), error('response-not-found', 404));
  assert.equal(reads, 0); await complete(session); const known = refs(session)[0];
  for (const next of [false, null]) { decision = next; for (const ref of [known, 'opaque / absent']) assert.throws(() => response(session, ref), error(next === false ? 'forbidden' : 'authorization-unavailable', next === false ? 403 : 503)); }
  decision = true; assert.throws(() => response(session, 'opaque / absent'), error('response-not-found', 404)); session.journal.close(); reads = 0;
  for (const ref of ['', null, undefined, 1, {}, []]) assert.throws(() => response(session, ref), error('response-not-found', 404));
  for (const ref of [known, 'unknown']) assert.throws(() => response(session, ref), error('session-closed')); assert.equal(reads, 0);
});
