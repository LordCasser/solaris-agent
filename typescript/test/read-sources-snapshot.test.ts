/** Original tool sources commit with initialization and survive deployment changes. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import {
  createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineWorkflowChannel,
  defineLoopChannel, defineTool, ServiceError,
} from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { toolSources } from '../src/records/readSources.js';
import { Journal } from '../src/storage/journal.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const RESERVED = ['end', 'read_artifact', 'recall', 'search_tools', 'conversation_create', 'conversation_observe', 'conversation_cancel', 'conversation_message', 'search_skills', 'load_skill', 'background_task'];
const END = { type: 'object' };
const configuration = (tools: readonly string[]) => ({ model: 'prov/text', instructions: 'Probe.', tools, end: END });
const delegation = { maxGeneration: 2, maxChildren: 2, targets: { child: configuration(['childTool']) } };
const unusedCallback = () => { throw new Error('unexpected business callback'); };
const error = (code: string, status = 503) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;

function declared(name: string, sources: readonly string[] = [name]): ToolDefinition {
  return defineTool({ name, description: name, parameters: { type: 'object' }, sources,
    parse: unusedCallback, execute: unusedCallback, toModel: unusedCallback });
}

function workspace(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-read-sources-'));
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const protocol = new FakeProtocol();
  let credentialCalls = 0;
  const open = (channel: Channel, registeredTools: readonly ToolDefinition[]) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools,
      authorize: () => true, resolveCredential: () => { credentialCalls += 1; return 'secret'; }, protocol }) as AgentServer;
    servers.push(server);
    return server;
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, open, assertNoDispatch: () => {
    assert.equal(protocol.calls, 0);
    assert.equal(credentialCalls, 0);
  } };
}

const channels: Channel[] = [
  defineGenerationChannel({ name: 'generation', version: '1', model: 'prov/text', instructions: 'Answer.' }),
  defineInteractiveChannel({ name: 'interactive', version: '1', model: 'prov/text', instructions: 'Answer.', tools: ['mainTool', 'childTool'], delegation }),
  defineWorkflowChannel({ name: 'workflow', version: '1', execute: { configurations: {
    first: configuration(['configA']), second: configuration(['configB', 'configA']),
  } }, delegation, initial: unusedCallback, advance: unusedCallback }),
  defineLoopChannel({ name: 'loop', version: '1', intervalMs: 1000, execute: { configurations: {
    first: configuration(['configA']), second: configuration(['configB']),
  } }, delegation, initial: unusedCallback, advance: unusedCallback }),
];

for (const channel of channels) {
  test(`${channel.kind} snapshots only selected surfaces in the real initialization batch`, async t => {
    const space = workspace(t);
    const sources = ['original', 'original', 'other'];
    const tools = ['mainTool', 'configA', 'configB', 'childTool', 'unused', 'constructor'].map(name => declared(name, sources));
    const server = space.open(channel, tools);
    const sessionId = randomUUID();
    const session = server.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
    const expected = channel.kind === 'generation' ? [] : channel.kind === 'interactive' ? ['mainTool', 'childTool'] : ['configA', 'configB', 'childTool'];
    const saved = (session.journal.records.get('session') as { toolSources: Record<string, unknown> }).toolSources;
    assert.deepEqual(Object.keys(saved).sort(), [...expected, ...RESERVED].sort());
    for (const name of expected) assert.deepEqual(toolSources(session.journal.records, name), ['original', 'other']);
    for (const name of RESERVED) assert.deepEqual(toolSources(session.journal.records, name), []);
    assert.equal(toolSources(session.journal.records, 'unused'), undefined);
    assert.equal(toolSources(session.journal.records, 'constructor'), undefined);
    assert.equal(session.journal.seq, 1);
    const bytes = readFileSync(session.journal.path);
    const batch = JSON.parse(bytes.toString().trim());
    assert.equal(batch.seq, 1);
    assert.deepEqual(batch.changes.find((change: { id: string }) => change.id === 'session').value.toolSources, saved);
    sources.push('mutated');
    assert.deepEqual(saved, Object.fromEntries([...expected.map(name => [name, ['original', 'other']]), ...RESERVED.map(name => [name, []])]));
    await server.close();
    // A replacement deployment removes every selected name and declaration.
    const replacement: Channel = channel.kind === 'generation' ? channel : channel.kind === 'interactive'
      ? { ...channel, tools: [], delegation: undefined }
      : { ...channel, execute: { configurations: { only: { ...configuration([]), name: 'only', sampling: {} } } }, delegation: undefined };
    const cold = space.open(replacement, [declared('unused', ['new'])]);
    const reopened = cold.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
    for (const name of expected) assert.deepEqual(toolSources(reopened.journal.records, name), ['original', 'other']);
    assert.deepEqual(readFileSync(reopened.journal.path), bytes);
    space.assertNoDispatch();
  });
}

test('cold reopen with a same-name changed source retains the original and never fills old missing fields', async t => {
  const space = workspace(t);
  const channel = defineInteractiveChannel({ name: 'cold', version: '1', model: 'prov/text', instructions: 'Answer.', tools: ['mainTool'] });
  const first = space.open(channel, [declared('mainTool', ['old'])]);
  const sessionId = randomUUID();
  const session = first.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
  await first.close();
  const second = space.open(channel, [declared('mainTool', ['replacement'])]);
  const cold = second.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
  const before = readFileSync(cold.journal.path);
  assert.deepEqual(toolSources(cold.journal.records, 'mainTool'), ['old']);
  assert.deepEqual(readFileSync(cold.journal.path), before);
  await second.close();
  const journal = new Journal(session.journal.path);
  const record = { ...journal.records.get('session') as Record<string, unknown> };
  delete record.toolSources;
  journal.append([{ id: 'session', value: record }]);
  journal.close();
  const oldBytes = readFileSync(session.journal.path);
  const third = space.open(channel, [declared('mainTool', ['replacement'])]);
  const old = third.createSession({ channel: channel.name, sessionId, principal: PRINCIPAL });
  assert.throws(() => toolSources(old.journal.records, 'mainTool'), error('authorization-unavailable'));
  assert.equal(old.usage().totals.attempts, 0);
  old.activity();
  assert.deepEqual(readFileSync(old.journal.path), oldBytes);
  space.assertNoDispatch();
});

test('oversized source initialization publishes no session and retries normally after reducing the declaration', async t => {
  const space = workspace(t);
  const sources = ['x'.repeat(1024 * 1024)];
  const channel = defineInteractiveChannel({ name: 'large', version: '1', model: 'prov/text', instructions: 'Answer.', tools: ['largeTool'] });
  const server = space.open(channel, [declared('largeTool', sources)]);
  const sessionId = randomUUID();
  const request = { channel: channel.name, sessionId, principal: PRINCIPAL };
  assert.throws(() => server.createSession(request), error('record-too-large', 413));
  const path = join(space.dataDir, channel.name, `${sessionId}.jsonl`);
  assert.equal(readFileSync(path).length, 0);
  const rejected = new Journal(path);
  assert.equal(rejected.seq, 0);
  assert.equal(rejected.records.size, 0);
  rejected.close();
  // The volume lock is exclusive, so the reduced declaration is a new server on the same directory.
  await server.close();
  const reduced = defineInteractiveChannel({ name: 'large', version: '1', model: 'prov/text', instructions: 'Answer.', tools: ['largeTool'] });
  const retryServer = space.open(reduced, [declared('largeTool', ['small'])]);
  const retry = retryServer.createSession(request);
  assert.equal(retry.journal.seq, 1);
  assert.deepEqual(toolSources(retry.journal.records, 'largeTool'), ['small']);
  assert.equal(retryServer.createSession(request), retry);
  space.assertNoDispatch();
});

test('pure reader distinguishes missing, unknown and known empty declarations and returns independent arrays', () => {
  const records = new Map<string, unknown>([['session', {}]]);
  assert.throws(() => toolSources(records, 'unknown'), error('authorization-unavailable'));
  const sources = Object.fromEntries([['known', ['source']], ['empty', []], ['constructor', ['special']]]);
  records.set('session', { toolSources: sources });
  assert.equal(toolSources(records, 'unknown'), undefined);
  assert.equal(toolSources(records, 'toString'), undefined);
  assert.deepEqual(toolSources(records, 'empty'), []);
  assert.deepEqual(toolSources(records, 'constructor'), ['special']);
  const copy = toolSources(records, 'known') as string[];
  copy.push('changed');
  assert.deepEqual(sources.known, ['source']);
  sources.known.push('later');
  assert.deepEqual(copy, ['source', 'changed']);
});

test('pure reader rejects the entire corrupt map even outside the queried name', () => {
  for (const session of [undefined, null, [], 'bad', new Date(), new Map()]) {
    assert.throws(() => toolSources(new Map([['session', session]]), 'known'), error('corrupt-session'));
  }
  const badMaps: unknown[] = [undefined, null, [], 'bad', new Map(), new Date(),
    { 'bad.name': [] }, { ['a'.repeat(65)]: [] }, { '': [] }, { other: null }, { other: 'source' },
    { other: [''] }, { other: ['source', 'source'] }, { other: [3] }, { other: new Array(1) }, { [Symbol('bad')]: [] }];
  for (const bad of badMaps) {
    const sources = bad !== null && typeof bad === 'object' && Object.getPrototypeOf(bad) === Object.prototype
      ? { known: [], ...bad } : bad;
    const records = new Map([['session', { toolSources: sources }]]);
    assert.throws(() => toolSources(records, 'known'), error('corrupt-session'));
    assert.throws(() => toolSources(records, 'unknown'), error('corrupt-session'));
  }
});
