/** Actual tool work stays on the original Session until its own wait exits. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const PARAMETERS = { type: 'object', properties: { n: { type: 'number' } }, required: ['n'] };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const call = (name: string, argumentsValue = '{}', id = name): ModelToolCall => ({ id, name, arguments: argumentsValue });
const event = (...toolCalls: ModelToolCall[]): ModelEvent => ({ type: 'result', text: '', stop: 'tools', toolCalls });
const end = () => event(call('end', '{"answer":"done"}'));
const chat = () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'] });
type Channel = ReturnType<typeof defineInteractiveChannel | typeof defineWorkflowChannel>;

class Workspace {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-tool-activity-'));
  readonly servers: AgentServer[] = [];
  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }
  open(protocol: ProviderProtocol, channel: Channel, tools: readonly ToolDefinition[], authorize: Authorize = () => true, sessionId: string = randomUUID()) {
    const server = createAgentServer({ dataDir: this.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: tools, authorize, resolveCredential: () => 'secret', protocol }) as AgentServer;
    this.servers.push(server);
    return { server, session: server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL }) };
  }
}

function calls(session: Session): CallRecord[] {
  return [...session.journal.records].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord);
}
async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 3000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('expected tool lifecycle was not reached');
    await delay(2);
  }
}

// These tests inspect the owner's internal Set directly: the activity reader is
// a separate increment and must not supply dispatch or liveness for this one.
test('main safe tool is visible synchronously before execute reenters, with its dispatch fact already durable', { timeout: 5000 }, async t => {
  const gate = Promise.withResolvers<void>();
  t.after(() => gate.resolve());
  let session: Session;
  let ref = '';
  const tool = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, replay: 'safe', execute: (_args, context) => {
    ref = context.callRef;
    assert.deepEqual([...session.activeToolCalls], [ref]);
    const marked = session.journal.records.get(`call:${ref}`) as CallRecord | undefined;
    assert.equal(marked?.status, 'running', 'entry commits the dispatch before the host callback');
    assert.deepEqual(marked?.prepared, { n: 0 });
    // A synchronous Session read reenters before execute returns its Promise.
    session.view();
    assert.ok(session.activeToolCalls.has(ref));
    return gate.promise.then(() => ({ done: true }));
  } });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('work', '{"n":0}')] }, { text: 'done' }]);
  ({ session } = new Workspace(t).open(protocol, chat(), [tool]));
  const originalSet = session.activeToolCalls;
  const submission = await session.submit('r1', 'go');
  await until(() => ref !== '');
  assert.deepEqual([...originalSet], [ref]);
  gate.resolve();
  assert.equal((await submission.wait()).status, 'completed');
  assert.equal(session.activeToolCalls, originalSet);
  assert.equal(originalSet.size, 0);
  assert.equal(calls(session)[0].callRef, ref);
  const release = session.trackTool('local-only');
  release(); release();
  assert.equal(originalSet.size, 0);
});

test('investigation N=2 releases each original ref when that worker settles, before group receipts', { timeout: 5000 }, async t => {
  const gates = [Promise.withResolvers<void>(), Promise.withResolvers<void>()];
  t.after(() => gates.forEach(gate => gate.resolve()));
  const refs: string[] = [];
  let session: Session;
  const tool = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: (args, context) => {
    const n = (args as { n: number }).n;
    refs[n] = context.callRef;
    assert.ok(session.activeToolCalls.has(context.callRef));
    return gates[n].promise.then(() => ({ n }));
  } });
  const channel = defineWorkflowChannel({ name: 'flow', version: '1', limits: { maxConcurrentTools: 2 }, execute: { configurations: { probe: { model: 'prov/text', instructions: 'Investigate.', tools: ['work'], end: END } } }, initial: content => content, advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')) });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('work', '{"n":0}', 'a'), call('work', '{"n":1}', 'b')] }, { toolCalls: [call('end', '{"answer":"done"}')] }]);
  ({ session } = new Workspace(t).open(protocol, channel, [tool]));
  const submission = await session.submit('r1', 'go');
  await until(() => refs.length === 2);
  assert.deepEqual(new Set(session.activeToolCalls), new Set(refs));
  gates[1].resolve();
  await until(() => !session.activeToolCalls.has(refs[1]));
  assert.deepEqual([...session.activeToolCalls], [refs[0]]);
  assert.ok(calls(session).every(record => record.status === 'running'));
  gates[0].resolve();
  assert.equal((await submission.wait()).status, 'completed');
  assert.equal(session.activeToolCalls.size, 0);
});

for (const action of ['cancel', 'close'] as const) {
  test(`${action} may abandon an ordinary host wait, but its ref survives until real rejection`, { timeout: 5000 }, async t => {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    let ref = '';
    const tool = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: (_args, context) => {
      ref = context.callRef;
      return gate.promise.then(() => { throw new Error('late host failure'); });
    } });
    const { server, session } = new Workspace(t).open(new ScriptedProtocol([{ toolCalls: [call('work', '{"n":0}')] }]), chat(), [tool]);
    await session.submit('r1', 'go');
    await until(() => ref !== '');
    if (action === 'cancel') await session.cancel();
    else await server.close();
    assert.deepEqual([...session.activeToolCalls], [ref]);
    gate.resolve();
    await until(() => session.activeToolCalls.size === 0);
  });
}

for (const scenario of ['parse', 'deny', 'unknown', 'missing', 'throw'] as const) {
  test(`${scenario} leaves no active calls; refused work never registers`, { timeout: 5000 }, async t => {
    let session: Session;
    const entered: string[] = [];
    let executed = 0;
    const tool = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: (_args, context) => {
      executed += 1;
      assert.ok(session.activeToolCalls.has(context.callRef));
      throw new Error('host error');
    } });
    const name = scenario === 'missing' ? 'absent' : 'work';
    const args = scenario === 'parse' ? '{"n":"bad"}' : '{"n":0}';
    const authorize: Authorize = access => {
      if (access.tool?.name === 'work' && access.action === 'execute') {
        assert.equal(session.activeToolCalls.size, 0, 'authorization is before actual entry');
        if (scenario === 'deny') return false;
        if (scenario === 'unknown') return null;
      }
      return true;
    };
    ({ session } = new Workspace(t).open(new ScriptedProtocol([{ toolCalls: [call(name, args)] }, { text: 'done' }]), chat(), [tool], authorize));
    const track = session.trackTool.bind(session);
    session.trackTool = ref => { entered.push(ref); return track(ref); };
    const result = await (await session.submit('r1', 'go')).wait();
    assert.equal(result.status, scenario === 'unknown' ? 'blocked' : 'completed');
    assert.equal(session.activeToolCalls.size, 0);
    assert.equal(entered.length, scenario === 'throw' ? 1 : 0);
    assert.equal(executed, scenario === 'throw' ? 1 : 0);
  });
}

test('read_artifact and end register only their actual operations after current authorization', { timeout: 5000 }, async t => {
  let session: Session;
  const entries: string[] = [];
  const released: string[] = [];
  const tool = defineTool({ name: 'work', description: 'Large evidence.', parameters: PARAMETERS, execute: () => 'x'.repeat(10000) });
  let round = 0;
  const protocol: ProviderProtocol = { stream() {
    if (round++ === 0) return yieldEvent(event(call('work', '{"n":0}')));
    if (round === 2) {
      const evidence = calls(session)[0].evidence;
      assert.ok(evidence !== undefined && 'artifactRef' in evidence);
      return yieldEvent(event(call('read_artifact', JSON.stringify({ artifactRef: evidence.artifactRef, offset: 0, limit: 32 }))));
    }
    return yieldEvent({ type: 'result', text: 'done', stop: 'stop' });
  } };
  ({ session } = new Workspace(t).open(protocol, chat(), [tool], access => {
    if (access.tool !== undefined) assert.equal(session.activeToolCalls.size, 0, 'authorization never observes a not-yet-entered call');
    return true;
  }));
  const track = session.trackTool.bind(session);
  session.trackTool = ref => {
    entries.push(ref);
    const release = track(ref);
    return () => { released.push(ref); release(); };
  };
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  const actual = calls(session);
  assert.deepEqual(actual.map(record => record.name), ['work', 'read_artifact']);
  assert.deepEqual(entries, actual.map(record => record.callRef));
  assert.deepEqual(released, entries);
  assert.equal(session.activeToolCalls.size, 0);
});

test('a stop reentered from allowing authorization never registers ordinary work', { timeout: 5000 }, async t => {
  let session: Session;
  const entered: string[] = [];
  const tool = defineTool({ name: 'work', description: 'Must not run.', parameters: PARAMETERS, execute: () => assert.fail('stopped work dispatched') });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('work', '{"n":0}')] }]);
  ({ session } = new Workspace(t).open(protocol, chat(), [tool], access => {
    if (access.action === 'execute' && access.tool?.name === 'work') void session.cancel();
    return true;
  }));
  const track = session.trackTool.bind(session);
  session.trackTool = ref => { entered.push(ref); return track(ref); };
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'cancelled');
  assert.deepEqual(entered, []);
  assert.equal(session.activeToolCalls.size, 0);
});

test('an uninvited end is not registered work', { timeout: 5000 }, async t => {
  const entered: string[] = [];
  const tool = defineTool({ name: 'work', description: 'Must not run.', parameters: PARAMETERS, execute: () => assert.fail('end dispatched work') });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('end', '{"answer":"done"}')] }, { text: 'done' }]);
  const { session } = new Workspace(t).open(protocol, chat(), [tool]);
  const track = session.trackTool.bind(session);
  session.trackTool = ref => { entered.push(ref); return track(ref); };
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  assert.deepEqual(entered, []);
  assert.equal(calls(session).find(record => record.name === 'end')?.status, 'not-executed');
});

function delegationChat() {
  return defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['work'], delegation: { maxGeneration: 2, maxChildren: 4, targets: { probe: { model: 'prov/text', instructions: 'Child.', tools: ['work'], end: END } } } });
}
async function* yieldEvent(value: ModelEvent): AsyncGenerator<ModelEvent> { yield value; }
const create = () => event(call('conversation_create', '{"key":"child","target":"probe"}'));
const observe = () => event(call('conversation_observe', '{"wait":true}'));
function childId(request: ModelRequest): string {
  for (const message of [...request.payload.messages].reverse()) {
    if (message.role !== 'tool') continue;
    const value = JSON.parse(message.content) as { conversationId?: string };
    if (value.conversationId !== undefined) return value.conversationId;
  }
  throw new Error('missing create receipt');
}

for (const action of ['complete', 'cancel', 'close'] as const) {
  test(`actual coordination wait and child use the same Session port through ${action}`, { timeout: 5000 }, async t => {
    const gate = Promise.withResolvers<void>();
    t.after(() => gate.resolve());
    let ref = '';
    let session: Session;
    const tool = defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, execute: (_args, context) => {
      ref = context.callRef;
      assert.ok(session.activeToolCalls.has(ref));
      return gate.promise.then(() => ({ done: true }));
    } });
    let mainRound = 0;
    let childRound = 0;
    const protocol: ProviderProtocol = { stream(request) {
      if (request.payload.messages[0].content.includes('Child.')) return yieldEvent(childRound++ === 0 ? event(call('work', '{"n":0}')) : end());
      return yieldEvent([create(), observe(), { type: 'result', text: 'done', stop: 'stop' } as ModelEvent][mainRound++]);
    } };
    const opened = new Workspace(t).open(protocol, delegationChat(), [tool]);
    session = opened.session;
    const entries: string[] = [];
    const track = session.trackTool.bind(session);
    session.trackTool = callRef => { entries.push(callRef); return track(callRef); };
    const submission = await session.submit('r1', 'go');
    await until(() => calls(session).some(record => record.name === 'conversation_observe' && session.activeToolCalls.has(record.callRef)) && ref !== '');
    const waitRef = calls(session).find(record => record.name === 'conversation_observe')!.callRef;
    assert.deepEqual(new Set(session.activeToolCalls), new Set([ref, waitRef]));
    assert.equal(entries.filter(value => value === waitRef).length, 1, 'coordination registers at only one layer');
    if (action === 'complete') {
      gate.resolve();
      assert.equal((await submission.wait()).status, 'completed');
    } else {
      if (action === 'cancel') await session.cancel();
      else await opened.server.close();
      await until(() => !session.activeToolCalls.has(waitRef));
      assert.deepEqual([...session.activeToolCalls], [ref], 'an abandoned child host Promise remains active');
      gate.resolve();
    }
    await until(() => session.activeToolCalls.size === 0);
  });
}

test('cold open has no tool liveness; explicit recovery registers the admitted observe original ref', { timeout: 5000 }, async t => {
  const space = new Workspace(t);
  const deepGate = Promise.withResolvers<void>();
  t.after(() => deepGate.resolve());
  let mainRound = 0;
  const protocol: ProviderProtocol = { stream(request) {
    const marker = request.payload.messages[0].content;
    if (!marker.includes('Child.')) return yieldEvent(mainRound++ === 0 ? create() : observe());
    const parent = /your parent conversation ID is ([^.;\s]+)/.exec(marker)?.[1];
    if (parent !== 'main') return (async function* () { await deepGate.promise; yield end(); })();
    const hasReceipt = request.payload.messages.some(message => message.role === 'tool');
    return yieldEvent(hasReceipt ? event(call('conversation_observe', JSON.stringify({ conversationIds: [childId(request)], wait: true }))) : create());
  } };
  const tool = defineTool({ name: 'work', description: 'Unused in recovery.', parameters: PARAMETERS, execute: () => assert.fail('recovery must not execute work') });
  const first = space.open(protocol, delegationChat(), [tool]);
  await first.session.submit('r1', 'go');
  await until(() => calls(first.session).filter(record => record.name === 'conversation_observe' && first.session.activeToolCalls.has(record.callRef)).length === 2);
  const originalRefs = calls(first.session).filter(record => record.name === 'conversation_observe').map(record => record.callRef);
  await first.server.close();
  assert.equal(first.session.activeToolCalls.size, 0);
  const resumed = space.open({ stream: request => yieldEvent(request.payload.messages[0].content.includes('Child.') ? end() : { type: 'result', text: 'resumed', stop: 'stop' }) }, delegationChat(), [tool], () => true, first.session.sessionId);
  assert.equal(resumed.session.activeToolCalls.size, 0);
  const registered: string[] = [];
  const track = resumed.session.trackTool.bind(resumed.session);
  resumed.session.trackTool = ref => { registered.push(ref); const release = track(ref); assert.ok(resumed.session.activeToolCalls.has(ref)); return release; };
  assert.equal(resumed.session.recover(), true);
  assert.equal((await (await resumed.session.submit('r1', 'ignored')).wait()).status, 'completed');
  assert.ok(originalRefs.every(ref => registered.includes(ref)), 'both admitted waits retain their original identities');
  assert.equal(resumed.session.activeToolCalls.size, 0);
});
