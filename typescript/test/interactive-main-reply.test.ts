/** Interactive main turns finish on a plain assistant reply, not system end. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel,
} from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelToolCall } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const WORK = { type: 'object', properties: { n: { type: 'number' } }, required: ['n'] };
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

function call(id: string, name: string, args: string): ModelToolCall {
  return { id, name, arguments: args };
}

function workTool(seen: string[]): ToolDefinition {
  return defineTool({
    name: 'work',
    description: 'Independent work.',
    parameters: WORK,
    execute: args => {
      seen.push(JSON.stringify(args));
      return { ok: true };
    },
  });
}

class Space {
  readonly dataDir = mkdtempSync(join(tmpdir(), 'solaris-main-reply-'));
  readonly servers: AgentServer[] = [];

  constructor(t: TestContext) {
    t.after(async () => {
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  open(protocol: ScriptedProtocol, tools: readonly ToolDefinition[], parallel = false): Session {
    const channel = defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use tools.', tools: ['work'],
      limits: parallel ? { maxConcurrentTools: 4 } : {},
    });
    const server = createAgentServer({
      dataDir: this.dataDir, channels: [channel], providers: [PROVIDER],
      registeredTools: tools, authorize: () => true, resolveCredential: () => 'secret', protocol,
    }) as AgentServer;
    this.servers.push(server);
    return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  }
}

function callsOf(session: Session): CallRecord[] {
  return [...session.journal.records.entries()].filter(([id]) => id.startsWith('call:')).map(([, value]) => value as CallRecord);
}

test('main tool face omits end and a plain reply is the committed output', async t => {
  const seen: string[] = [];
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('w', 'work', '{"n":1}')] },
    { text: 'final body' },
  ]);
  const session = new Space(t).open(protocol, [workTool(seen)]);
  const result = await (await session.submit('r1', 'hello')).wait();
  assert.deepEqual(result, { status: 'completed', output: 'final body' });
  assert.deepEqual(seen, ['{"n":1}']);
  for (const request of protocol.requests) {
    const names = request.payload.tools?.map(tool => tool.name) ?? [];
    assert.deepEqual(names, ['work', 'read_artifact']);
  }
});

test('an uninvited end is paired as unknown and does not become the output', async t => {
  for (const parallel of [false, true]) {
    const seen: string[] = [];
    const protocol = new ScriptedProtocol([
      { toolCalls: [call('e', 'end', '{"answer":"stolen"}'), call('w', 'work', '{"n":2}')] },
      { text: 'kept' },
    ]);
    const session = new Space(t).open(protocol, [workTool(seen)], parallel);
    assert.deepEqual(await (await session.submit(`r-${parallel}`, 'hello')).wait(), { status: 'completed', output: 'kept' });
    assert.deepEqual(seen, ['{"n":2}']);
    const end = callsOf(session).find(record => record.name === 'end');
    assert.equal(end?.status, 'not-executed');
    assert.equal(end?.error?.code, 'tool-not-allowed');
    const work = callsOf(session).find(record => record.name === 'work');
    assert.equal(work?.status, 'succeeded');
  }
});

test('a lone uninvited end waits for the plain reply', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [call('e', 'end', '{"answer":"stolen"}')] },
    { text: 'after' },
  ]);
  const session = new Space(t).open(protocol, [workTool([])]);
  assert.deepEqual(await (await session.submit('r1', 'hello')).wait(), { status: 'completed', output: 'after' });
  const end = callsOf(session)[0];
  assert.equal(end.name, 'end');
  assert.equal(end.status, 'not-executed');
  assert.equal(end.error?.code, 'tool-not-allowed');
});

test('a workflow investigation still completes through locked end', async t => {
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', tools: ['work'], end: END } } },
    initial: content => content,
    advance: async (_progress, ctx) => ctx.finish(await ctx.investigate('probe', 'probe', 'material')),
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-main-reply-flow-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const protocol = new ScriptedProtocol([{ toolCalls: [call('e', 'end', '{"answer":"locked"}')] }]);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER],
    registeredTools: [workTool([])], authorize: () => true, resolveCredential: () => 'secret', protocol,
  });
  t.after(async () => { await server.close(); });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await session.submit('r1', 'go')).wait(), { status: 'completed', output: { answer: 'locked' } });
  assert.ok(protocol.requests[0].payload.tools?.some(tool => tool.name === 'end'));
});
