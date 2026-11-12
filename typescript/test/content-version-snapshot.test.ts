/** The original content version belongs to the session's initialization batch. */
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
import { Journal } from '../src/storage/journal.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

function workspace(t: TestContext) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-content-version-'));
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const calls: string[] = [];
  const trap = (name: string) => () => { calls.push(name); throw new Error(`unexpected ${name}`); };
  const open = (channel: Channel, sources: readonly string[] = ['original-source']) => {
    const tool = defineTool({ name: 'probe', description: 'Probe', parameters: { type: 'object' }, sources,
      parse: trap('parse'), execute: trap('execute'), toModel: trap('toModel') });
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
      authorize: () => true, resolveCredential: trap('credential'), protocol: { stream: trap('protocol') } }) as AgentServer;
    servers.push(server);
    return server;
  };
  const channel = (kind: Channel['kind'], version: string): Channel => {
    const base = { name: kind, version };
    const conversation = { model: 'prov/text', instructions: 'Probe.', tools: ['probe'], end: { type: 'object' } };
    if (kind === 'generation') return defineGenerationChannel({ ...base, model: 'prov/text', instructions: 'Probe.', readOutput: trap('readOutput') });
    if (kind === 'interactive') return defineInteractiveChannel({ ...base, model: 'prov/text', instructions: 'Probe.', tools: ['probe'] });
    const workflow = { ...base, execute: { configurations: { main: conversation } }, initial: trap('initial'), advance: trap('advance') };
    return kind === 'workflow' ? defineWorkflowChannel(workflow) : defineLoopChannel({ ...workflow, intervalMs: 1000 });
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
    assert.deepEqual(calls, []);
  });
  return { dataDir, open, channel };
}

for (const kind of ['generation', 'interactive', 'workflow', 'loop'] as const) {
  test(`${kind} persists its birth version once across hot hits, cold deployment changes and old records`, async t => {
    const space = workspace(t);
    const definition = space.channel(kind, 'original');
    const first = space.open(definition);
    const request = { channel: definition.name, sessionId: randomUUID(), principal: PRINCIPAL };
    const session = first.createSession(request);
    const bytes = readFileSync(session.journal.path);
    const batch = JSON.parse(bytes.toString().trim());
    const saved = batch.changes.find((change: { id: string }) => change.id === 'session').value;
    assert.equal(batch.seq, 1);
    assert.equal(session.journal.seq, 1);
    assert.equal(saved.contentVersion, 'original');
    assert.equal(saved.sessionId, request.sessionId);
    assert.equal(saved.channel, definition.name);
    assert.equal(saved.kind, kind);
    assert.deepEqual(saved.owner, PRINCIPAL);
    assert.deepEqual(saved.toolSources.probe, kind === 'generation' ? undefined : ['original-source']);
    // The already assembled deployment now advertises a different content version.
    Object.assign(definition, { version: 'hot-replacement' });
    assert.equal(first.createSession(request), session);
    assert.equal((session.journal.records.get('session') as Record<string, unknown>).contentVersion, 'original');
    assert.deepEqual(readFileSync(session.journal.path), bytes);
    await first.close();
    const second = space.open(space.channel(kind, 'cold-replacement'), ['new-source']);
    const cold = second.createSession(request);
    assert.equal(cold.channel.version, 'cold-replacement');
    assert.equal((cold.journal.records.get('session') as Record<string, unknown>).contentVersion, 'original');
    assert.equal(cold.journal.seq, 1);
    assert.deepEqual(readFileSync(cold.journal.path), bytes);
    await second.close();
    const journal = new Journal(session.journal.path);
    const legacy = { ...journal.records.get('session') as Record<string, unknown> };
    delete legacy.contentVersion;
    journal.append([{ id: 'session', value: legacy }]);
    journal.close();
    const legacyBytes = readFileSync(session.journal.path);
    const third = space.open(space.channel(kind, 'legacy-replacement'));
    const old = third.createSession(request);
    assert.equal(Object.hasOwn(old.journal.records.get('session') as object, 'contentVersion'), false);
    assert.equal(third.createSession(request), old);
    assert.equal(old.journal.seq, 2);
    assert.deepEqual(readFileSync(old.journal.path), legacyBytes);
  });
}

test('real oversized initialization leaves no registered session or partial birth facts and retries in one batch', async t => {
  const space = workspace(t);
  const definition = space.channel('interactive', 'original');
  const server = space.open(definition, ['x'.repeat(1024 * 1024)]);
  const request = { channel: definition.name, sessionId: randomUUID(), principal: PRINCIPAL };
  assert.throws(() => server.createSession(request), (value: unknown) => value instanceof ServiceError && value.code === 'record-too-large' && value.status === 413);
  const path = join(space.dataDir, definition.name, `${request.sessionId}.jsonl`);
  assert.equal(readFileSync(path).length, 0);
  const rejected = new Journal(path);
  assert.equal(rejected.seq, 0);
  assert.equal(rejected.records.size, 0);
  rejected.close();
  // The volume lock is exclusive, so the reduced declaration is a new server on the same directory.
  await server.close();
  const reduced = space.channel('interactive', 'retry-version');
  const retryServer = space.open(reduced, ['retry-source']);
  const retry = retryServer.createSession(request);
  assert.equal(retryServer.createSession(request), retry);
  assert.equal(retry.journal.seq, 1);
  const batch = JSON.parse(readFileSync(path, 'utf8').trim());
  assert.equal(batch.seq, 1);
  const saved = batch.changes.find((change: { id: string }) => change.id === 'session').value;
  assert.equal(saved.sessionId, request.sessionId);
  assert.equal(saved.channel, definition.name);
  assert.equal(saved.kind, 'interactive');
  assert.deepEqual(saved.owner, PRINCIPAL);
  assert.equal(saved.contentVersion, 'retry-version');
  assert.deepEqual(saved.toolSources.probe, ['retry-source']);
  assert.deepEqual(retry.journal.records.get('session'), saved);
});
