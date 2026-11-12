/** One compaction opportunity for local budget and endpoint overflow.

    Workflow investigations and delegated children use that same entry.
    Summary attempts spend the investigation's existing model ceiling.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel, ModelError } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { Provider } from '../src/definitions/provider.js';
import { NOTE, HEADINGS } from '../src/core/context/compaction.js';
import type { CompactionRecord } from '../src/core/context/compaction.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL } from './fakes.js';

const PROVIDER: Provider = {
  id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid/v1', auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 200 }],
};
const QUESTION = 'u'.repeat(6000);
const REPLY = 'a'.repeat(12000);
const TAIL = 'z'.repeat(7000);
const TOOL_TEXT = 'x'.repeat(6000);
const MATERIAL = 'Keep this original investigation constraint verbatim.';
const SHORT_SUMMARY = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
const OVERFLOW = new ModelError('context-overflow');
const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const PARENT_MARKER = 'Chat briefly.';
const CHILD_MARKER = 'Probe deeply.';
const DELEGATION: DelegationInput = {
  maxGeneration: 2, maxChildren: 4,
  targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END } },
};

type Outcome = { text: string; stop: 'stop' | 'tools'; toolCalls?: { id: string; name: string; arguments: string }[] } | ModelError;

function text(value: string): Outcome {
  return { text: value, stop: 'stop' };
}

function tool(name: string, args: string): Outcome {
  return { text: '', stop: 'tools', toolCalls: [{ id: 'provider-reused', name, arguments: args }] };
}

class Script implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  constructor(private readonly outcomes: Outcome[]) {}
  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.requests.push(structuredClone(request));
    const outcome = this.outcomes.shift();
    assert.ok(outcome !== undefined, 'unexpected extra dispatch');
    if (outcome instanceof ModelError) throw outcome;
    yield { type: 'result', ...outcome };
  }
}

class Lane implements ProviderProtocol {
  streams = 0;
  constructor(private readonly steps: Outcome[]) {}
  async *stream(_request: ModelRequest, _signal: AbortSignal): AsyncGenerator<ModelEvent> {
    this.streams += 1;
    const outcome = this.steps.shift();
    assert.ok(outcome !== undefined, 'unexpected model request on a spent lane');
    if (outcome instanceof ModelError) throw outcome;
    yield { type: 'result', text: outcome.text, stop: outcome.stop, ...(outcome.toolCalls === undefined ? {} : { toolCalls: outcome.toolCalls }) };
  }
}

class Router implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  constructor(private readonly lanes: ReadonlyMap<string, Lane>) {}
  stream(request: ModelRequest, signal: AbortSignal): AsyncIterable<ModelEvent> {
    this.requests.push(structuredClone(request));
    const marker = request.payload.messages[0]?.content ?? '';
    if (marker.startsWith('<summary_task>')) {
      const child = this.lanes.get(CHILD_MARKER);
      assert.ok(child !== undefined);
      return child.stream(request, signal);
    }
    for (const [key, lane] of this.lanes) {
      if (marker.includes(key)) return lane.stream(request, signal);
    }
    throw new Error(`unknown conversation lane: ${marker.slice(0, 40)}`);
  }
}

type Harness = { session: Session; protocol: Script };

function harness(t: TestContext, protocol: Script, kind: 'interactive' | 'workflow', options?: { limits?: { maxModelCalls: number }; bodies?: readonly string[] }): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-compaction-triggers-'));
  const servers: AgentServer[] = [];
  const bodies = [...(options?.bodies ?? [])];
  const fetch = defineTool({
    name: 'fetch', description: 'Fetch material.', parameters: FETCH,
    execute: () => bodies.length > 0 ? bodies.shift()! : TOOL_TEXT,
    toModel: value => value,
  });
  const channel = kind === 'interactive'
    ? defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER })
    : defineWorkflowChannel({
      name: 'workflow', version: '1',
      execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe briefly.', tools: ['fetch'], end: END } } },
      initial: (content: string) => ({ question: content }),
      advance: async (_progress, ctx) => { ctx.finish(await ctx.investigate('lookup', 'probe', MATERIAL)); },
      ...(options?.limits === undefined ? {} : { limits: options.limits }),
    });
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [fetch],
    authorize: (() => true) as Authorize, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  return { session, protocol };
}

function requests(session: Session): Map<string, FrozenRequest> {
  return new Map([...session.journal.records].filter(([id]) => id.startsWith('request:')).map(([id, value]) => [id.slice('request:'.length), value as FrozenRequest]));
}

function summaries(session: Session, origin?: string): FrozenRequest[] {
  return [...requests(session).values()].filter(request => request.purpose === 'summary' && (origin === undefined || request.origin === origin));
}

function compactions(session: Session): CompactionRecord[] {
  return [...session.journal.records].filter(([id]) => id.startsWith('compaction:')).map(([, value]) => value as CompactionRecord);
}

async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('test timeout')), 3000); })]);
  } finally { clearTimeout(timer); }
}

test('endpoint overflow compacts once then succeeds', async t => {
  const protocol = new Script([text('ok'), OVERFLOW, text(SHORT_SUMMARY), text('done')]);
  const { session } = harness(t, protocol, 'interactive');
  assert.deepEqual(await bounded((await session.submit('r1', 'q1')).wait()), { status: 'completed', output: 'ok' });
  assert.deepEqual(await bounded((await session.submit('r2', QUESTION)).wait()), { status: 'completed', output: 'done' });
  assert.equal(protocol.requests.length, 4);
  assert.equal(summaries(session).length, 1);
  assert.equal(compactions(session).length, 1);
  assert.ok(protocol.requests.at(-1)!.payload.messages[1].content.startsWith(NOTE));
});

test('second overflow is context-budget without another summary', async t => {
  const protocol = new Script([text('ok'), OVERFLOW, text(SHORT_SUMMARY), OVERFLOW]);
  const { session } = harness(t, protocol, 'interactive');
  await bounded((await session.submit('r1', 'q1')).wait());
  assert.deepEqual(await bounded((await session.submit('r2', QUESTION)).wait()), { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(protocol.requests.length, 4);
  assert.equal(summaries(session).length, 1);
  assert.equal(compactions(session).length, 1);
  const adopted = compactions(session).filter(record => record.replacement !== undefined);
  assert.equal(adopted.length, 1);
  const replacement = requests(session).get(adopted[0].replacement!)!;
  assert.equal(replacement.compactionAttempted, true);
  const failed = [...session.journal.records].filter(([id, value]) => id.startsWith(`attempt:${adopted[0].replacement}`) && (value as { status: string }).status === 'failed');
  assert.deepEqual(failed.map(([, value]) => (value as { error: { code: string } }).error.code), ['context-overflow']);
});

test('budget and overflow share one summary', async t => {
  const protocol = new Script([text(REPLY), text(SHORT_SUMMARY), OVERFLOW]);
  const { session } = harness(t, protocol, 'interactive');
  await bounded((await session.submit('r1', 'q1')).wait());
  assert.deepEqual(await bounded((await session.submit('r2', QUESTION)).wait()), { status: 'failed', code: 'context-budget', retryable: false });
  assert.equal(protocol.requests.length, 3);
  assert.equal(summaries(session).length, 1);
  assert.equal(compactions(session).length, 1);
});

test('investigation overflow uses the same compaction', async t => {
  const protocol = new Script([
    tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), OVERFLOW, text(SHORT_SUMMARY), tool('end', '{"answer":"found"}'),
  ]);
  const { session } = harness(t, protocol, 'workflow', { bodies: ['note', TAIL] });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'completed', output: { answer: 'found' } });
  assert.equal(summaries(session, 'investigation').length, 1);
  assert.equal(compactions(session).length, 1);
  assert.equal(protocol.requests.filter(request => request.payload.tools === undefined).length, 1);
});

test('child overflow uses the same compaction', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-compaction-triggers-'));
  const parent = new Lane([tool('conversation_create', JSON.stringify({ key: 'a', target: 'probe', material: 'find it' })), tool('conversation_observe', '{"wait": true}'), text('done')]);
  const child = new Lane([text('ok'), text(TAIL), OVERFLOW, text(SHORT_SUMMARY), tool('end', '{"answer":"found"}')]);
  const protocol = new Router(new Map([[PARENT_MARKER, parent], [CHILD_MARKER, child]]));
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER, delegation: DELEGATION,
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await bounded((await session.submit('r1', 'go')).wait()), { status: 'completed', output: 'done' });
  assert.equal(summaries(session, 'child-interactive').length, 1);
  assert.equal(compactions(session).length, 1);
  assert.equal(child.streams, 5);
});

test('summary attempt spends the investigation ceiling', async t => {
  const protocol = new Script([
    tool('fetch', '{"q":"0"}'), tool('fetch', '{"q":"1"}'), tool('fetch', '{"q":"2"}'), text(SHORT_SUMMARY), tool('fetch', '{"q":"tail"}'),
  ]);
  const { session } = harness(t, protocol, 'workflow', { limits: { maxModelCalls: 5 } });
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait()), { status: 'failed', code: 'model-limit' });
  assert.equal(summaries(session, 'investigation').length, 1);
  assert.equal(protocol.requests.length, 5);
});
