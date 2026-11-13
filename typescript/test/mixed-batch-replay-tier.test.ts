/** A serial batch's unentered sibling is not-executed, whatever its replay tier.

    The cut is the real journal prefix at the moment the first call has entered
    `execute` and is still hanging. Closing writes the stop that ends that
    hang; restoring the prefix and cold-opening is the crash. A later call has
    not crossed its own linearization point, so recovery reads it as
    not-executed. Replay still decides when the entered call's own dispatch
    fact is written, not how an unentered sibling is classified. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { ToolFact } from '../src/core/surface/facts.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol, makeToolsServer } from './fakes.js';

const SCHEMA: Record<string, unknown> = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const ARGUMENTS = '{"q":"v"}';

type Replay = 'safe' | 'unsafe';
type Spec = { readonly name: string; readonly replay: Replay };
type Recorded = Record<string, unknown>;

/** One test volume. Cleanup releases a hung host callback before closing. */
class Volume {
  readonly dataDir: string;
  readonly servers: AgentServer[] = [];
  readonly release = Promise.withResolvers<void>();

  constructor(t: TestContext) {
    this.dataDir = mkdtempSync(join(tmpdir(), 'solaris-mixed-replay-'));
    t.after(async () => {
      this.release.resolve();
      for (const server of this.servers) await server.close();
      rmSync(this.dataDir, { recursive: true, force: true });
    });
  }

  forget(server: AgentServer): void {
    const at = this.servers.indexOf(server);
    if (at >= 0) this.servers.splice(at, 1);
  }
}

function countedTool(spec: Spec, counts: Map<string, number>, hold?: Promise<void>): ToolDefinition {
  let held = false;
  return defineTool({
    name: spec.name,
    description: `${spec.name} (${spec.replay}).`,
    parameters: SCHEMA,
    sources: ['rates'],
    replay: spec.replay,
    execute: async () => {
      counts.set(spec.name, (counts.get(spec.name) ?? 0) + 1);
      if (hold !== undefined && !held) {
        held = true;
        await hold;
      }
      return { ok: true };
    },
  });
}

function serverFor(volume: Volume, protocol: ScriptedProtocol, specs: readonly Spec[], counts: Map<string, number>, hold?: Promise<void>): AgentServer {
  const server = makeToolsServer(volume.dataDir, protocol, {
    tools: specs.map(spec => countedTool(spec, counts, hold)),
    channelTools: specs.map(spec => spec.name),
  });
  volume.servers.push(server);
  return server;
}

/** The newest assistant declaration in one committed journal. */
function declared(session: Session): { callRef: string; name: string }[] {
  let newest: { callRef: string; name: string }[] | undefined;
  for (const [, value] of session.journal.records) {
    if (typeof value !== 'object' || value === null || !('toolCalls' in value)) continue;
    const calls = (value as { toolCalls?: unknown }).toolCalls;
    if (Array.isArray(calls)) newest = calls as { callRef: string; name: string }[];
  }
  if (newest === undefined) throw new Error('no declared tool batch');
  return newest;
}

/** Latest committed call record, read back from the journal the crash left. */
function callOf(session: Session, callRef: string): Recorded {
  const value = session.journal.records.get(`call:${callRef}`);
  assert.ok(value !== undefined && typeof value === 'object' && value !== null);
  return value as Recorded;
}

function factOf(session: Session, name: string): ToolFact {
  const fact = session.toolFacts({ requestId: 'r1', conversationId: 'main' }).items.find(item => item.name === name);
  assert.ok(fact, `missing public fact ${name}`);
  return fact;
}

/** Close one hung server. If the driver ignores the abort, release the host callback. */
async function closeHung(volume: Volume, server: AgentServer): Promise<void> {
  const closed = server.close();
  const winner = await Promise.race([closed.then(() => 'closed' as const), delay(3000).then(() => 'slow' as const)]);
  if (winner === 'slow') volume.release.resolve();
  await closed;
  volume.forget(server);
}

/** Run one serial batch until its first call is inside execute, and keep that prefix. */
async function hangPrefix(volume: Volume, specs: readonly Spec[]): Promise<{ sessionId: string; counts: Map<string, number> }> {
  const counts = new Map<string, number>();
  const protocol = new ScriptedProtocol([
    { toolCalls: specs.map(spec => ({ id: spec.name, name: spec.name, arguments: ARGUMENTS })) },
    { text: 'done' },
  ]);
  const server = serverFor(volume, protocol, specs, counts, volume.release.promise);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await session.submit('r1', 'go');
  const winner = await Promise.race([
    (async () => {
      while ((counts.get(specs[0].name) ?? 0) === 0) await delay(10);
      return 'entered' as const;
    })(),
    delay(4000).then(() => 'timeout' as const),
  ]);
  assert.equal(winner, 'entered', 'the first call never entered execute');
  const prefix = readFileSync(session.journal.path);
  assert.ok(prefix.length > 0 && prefix[prefix.length - 1] === 0x0a, 'the hang prefix is a complete journal');
  const path = session.journal.path;
  const sessionId = session.sessionId;
  await closeHung(volume, server);
  writeFileSync(path, prefix);
  return { sessionId, counts };
}

/** Cold-open the restored prefix. Recovery tools must not run. */
function reopen(volume: Volume, sessionId: string, specs: readonly Spec[], counts: Map<string, number>): Session {
  const server = serverFor(volume, new ScriptedProtocol([]), specs, counts);
  return server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
}

test('an unsafe head leaves one later safe call not-executed', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [{ name: 'fetch', replay: 'unsafe' }, { name: 'peek', replay: 'safe' }];
  const crashed = await hangPrefix(volume, specs);
  assert.equal(crashed.counts.get('fetch'), 1);
  assert.equal(crashed.counts.get('peek') ?? 0, 0, 'the safe call was not executed before the prefix');

  const recovered = new Map<string, number>();
  const session = reopen(volume, crashed.sessionId, specs, recovered);
  assert.equal(factOf(session, 'peek').status, 'not-executed', 'an unentered safe call is not-executed before recovery');
  assert.equal(session.recover(), true);

  const head = factOf(session, 'fetch');
  const later = factOf(session, 'peek');
  assert.equal(head.status, 'unknown', 'the call that entered execute stays result-unknown');
  assert.equal(head.code, 'result-unknown');
  assert.deepEqual(head.prepared, { value: { q: 'v' } });
  assert.equal(later.status, 'not-executed');
  assert.equal(later.code, 'result-unknown');
  assert.equal(later.prepared, undefined, 'an unentered safe call has no prepared snapshot');
  const stored = callOf(session, declared(session).find(call => call.name === 'peek')?.callRef ?? '');
  assert.equal(stored.status, 'not-executed');
  assert.equal(stored.prepared, null);
  assert.equal(stored.dispatchStarted, false);
  assert.equal('sources' in stored, false);
  assert.equal(recovered.get('fetch') ?? 0, 0);
  assert.equal(recovered.get('peek') ?? 0, 0, 'recovery does not execute the safe call');
});

test('every later safe call in the same batch stays not-executed', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [
    { name: 'fetch', replay: 'unsafe' },
    { name: 'peek', replay: 'safe' },
    { name: 'glance', replay: 'safe' },
  ];
  const crashed = await hangPrefix(volume, specs);
  assert.equal(crashed.counts.get('peek') ?? 0, 0);
  assert.equal(crashed.counts.get('glance') ?? 0, 0);

  const recovered = new Map<string, number>();
  const session = reopen(volume, crashed.sessionId, specs, recovered);
  assert.equal(session.recover(), true);
  for (const name of ['peek', 'glance']) {
    const fact = factOf(session, name);
    assert.equal(fact.status, 'not-executed', `${name} stays not-executed`);
    assert.equal(fact.code, 'result-unknown');
    assert.equal(fact.prepared, undefined);
    const stored = callOf(session, declared(session).find(call => call.name === name)?.callRef ?? '');
    assert.equal(stored.prepared, null);
    assert.equal('sources' in stored, false);
    assert.equal(recovered.get(name) ?? 0, 0);
  }
  assert.equal(factOf(session, 'fetch').status, 'unknown');
  assert.equal(recovered.get('fetch') ?? 0, 0);
});

test('uniform safe and unsafe batches keep their sibling placeholders', async t => {
  for (const replay of ['safe', 'unsafe'] as const) {
    const volume = new Volume(t);
    const specs: Spec[] = [{ name: 'fetch', replay }, { name: 'again', replay }];
    const counts = new Map<string, number>();
    const protocol = new ScriptedProtocol([
      { toolCalls: specs.map(spec => ({ id: spec.name, name: spec.name, arguments: ARGUMENTS })) },
      { text: 'done' },
    ]);
    const server = serverFor(volume, protocol, specs, counts, volume.release.promise);
    const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    const submission = await session.submit('r1', 'go');
    const winner = await Promise.race([
      (async () => {
        while ((counts.get('fetch') ?? 0) === 0) await delay(10);
        return 'entered' as const;
      })(),
      delay(4000).then(() => 'timeout' as const),
    ]);
    assert.equal(winner, 'entered');
    const calls = declared(session).map(call => callOf(session, call.callRef));
    assert.equal(calls.length, 2);
    assert.equal(calls[0].status, 'running');
    assert.equal(calls[0].dispatchStarted, undefined);
    assert.deepEqual(calls[0].prepared, { q: 'v' });
    assert.equal(calls[1].prepared, null);
    assert.equal('sources' in calls[1], false);
    assert.equal(calls[1].dispatchStarted, false);
    volume.release.resolve();
    assert.equal((await submission.wait()).status, 'completed');
    await server.close();
    volume.forget(server);
  }
});

test('a safe head leaves a later unsafe sibling not yet dispatched', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [{ name: 'peek', replay: 'safe' }, { name: 'fetch', replay: 'unsafe' }];
  const counts = new Map<string, number>();
  const protocol = new ScriptedProtocol([
    { toolCalls: specs.map(spec => ({ id: spec.name, name: spec.name, arguments: ARGUMENTS })) },
    { text: 'done' },
  ]);
  const server = serverFor(volume, protocol, specs, counts, volume.release.promise);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'go');
  const winner = await Promise.race([
    (async () => {
      while ((counts.get('peek') ?? 0) === 0) await delay(10);
      return 'entered' as const;
    })(),
    delay(4000).then(() => 'timeout' as const),
  ]);
  assert.equal(winner, 'entered');
  assert.equal(counts.get('fetch') ?? 0, 0);
  const later = callOf(session, declared(session).find(call => call.name === 'fetch')?.callRef ?? '');
  assert.equal(later.status, 'running');
  assert.equal(later.prepared, null);
  assert.equal(later.dispatchStarted, false, 'an unentered sibling is not dispatched, whatever its replay tier');
  assert.equal('sources' in later, false);
  volume.release.resolve();
  assert.equal((await submission.wait()).status, 'completed');
  await server.close();
  volume.forget(server);
});

/** Cold-open one restored prefix and recover it. Recovery tools must not run. */
async function recoveredBatch(volume: Volume, sessionId: string, specs: readonly Spec[], counts: Map<string, number>): Promise<Session> {
  const session = reopen(volume, sessionId, specs, counts);
  assert.equal(session.recover(), true);
  return session;
}

test('an unreached unsafe sibling is not-executed', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [{ name: 'fetch', replay: 'unsafe' }, { name: 'again', replay: 'unsafe' }];
  const crashed = await hangPrefix(volume, specs);
  assert.equal(crashed.counts.get('again') ?? 0, 0);

  const recovered = new Map<string, number>();
  const session = await recoveredBatch(volume, crashed.sessionId, specs, recovered);
  const later = factOf(session, 'again');
  assert.equal(later.status, 'not-executed');
  assert.equal(later.prepared, undefined);
  const stored = callOf(session, declared(session).find(call => call.name === 'again')?.callRef ?? '');
  assert.equal(stored.prepared, null);
  assert.equal('sources' in stored, false);
  assert.equal(stored.dispatchStarted, false);
  assert.equal(factOf(session, 'fetch').status, 'unknown');
  assert.equal(recovered.get('fetch') ?? 0, 0);
  assert.equal(recovered.get('again') ?? 0, 0);
});

test('an unreached safe sibling is not-executed', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [{ name: 'fetch', replay: 'unsafe' }, { name: 'peek', replay: 'safe' }];
  const crashed = await hangPrefix(volume, specs);
  assert.equal(crashed.counts.get('peek') ?? 0, 0);

  const recovered = new Map<string, number>();
  const session = await recoveredBatch(volume, crashed.sessionId, specs, recovered);
  const later = factOf(session, 'peek');
  assert.equal(later.status, 'not-executed');
  assert.equal(later.prepared, undefined);
  const stored = callOf(session, declared(session).find(call => call.name === 'peek')?.callRef ?? '');
  assert.equal(stored.prepared, null);
  assert.equal('sources' in stored, false);
  assert.equal(recovered.get('peek') ?? 0, 0);
  assert.equal(factOf(session, 'fetch').status, 'unknown');
});

test('only the entered call of an all-unsafe batch is unknown', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [
    { name: 'fetch', replay: 'unsafe' },
    { name: 'again', replay: 'unsafe' },
    { name: 'third', replay: 'unsafe' },
  ];
  const crashed = await hangPrefix(volume, specs);
  assert.equal(crashed.counts.get('again') ?? 0, 0);
  assert.equal(crashed.counts.get('third') ?? 0, 0);

  const recovered = new Map<string, number>();
  const session = await recoveredBatch(volume, crashed.sessionId, specs, recovered);
  assert.equal(factOf(session, 'fetch').status, 'unknown');
  for (const name of ['again', 'third']) {
    const fact = factOf(session, name);
    assert.equal(fact.status, 'not-executed', `${name} stays not-executed`);
    assert.equal(fact.prepared, undefined);
    const stored = callOf(session, declared(session).find(call => call.name === name)?.callRef ?? '');
    assert.equal(stored.prepared, null);
    assert.equal('sources' in stored, false);
    assert.equal(recovered.get(name) ?? 0, 0);
  }
  assert.equal(recovered.get('fetch') ?? 0, 0);
});

function parallelServer(volume: Volume, protocol: ScriptedProtocol, specs: readonly Spec[], counts: Map<string, number>, hold: Promise<void>): AgentServer {
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Use the tools.',
    sampling: { maxOutputTokens: 256 },
    limits: { maxConcurrentTools: 2 },
    tools: specs.map(spec => spec.name),
  });
  const server = createAgentServer({
    dataDir: volume.dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: specs.map(spec => countedTool(spec, counts, hold)),
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  volume.servers.push(server);
  return server;
}

test('a parallel group commit still leaves its members result-unknown', async t => {
  const volume = new Volume(t);
  const specs: Spec[] = [{ name: 'fetch', replay: 'unsafe' }, { name: 'again', replay: 'unsafe' }];
  const counts = new Map<string, number>();
  const protocol = new ScriptedProtocol([
    { toolCalls: specs.map(spec => ({ id: spec.name, name: spec.name, arguments: ARGUMENTS })) },
    { text: 'done' },
  ]);
  const server = parallelServer(volume, protocol, specs, counts, volume.release.promise);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await session.submit('r1', 'go');
  const winner = await Promise.race([
    (async () => {
      while (specs.some(spec => (counts.get(spec.name) ?? 0) === 0)) await delay(10);
      return 'entered' as const;
    })(),
    delay(4000).then(() => 'timeout' as const),
  ]);
  assert.equal(winner, 'entered');
  for (const call of declared(session)) {
    assert.equal(callOf(session, call.callRef).dispatchStarted, true);
  }
  const prefix = readFileSync(session.journal.path);
  const path = session.journal.path;
  const sessionId = session.sessionId;
  await closeHung(volume, server);
  writeFileSync(path, prefix);

  const recovered = new Map<string, number>();
  const cold = parallelServer(volume, new ScriptedProtocol([]), specs, recovered, volume.release.promise);
  const reopened = cold.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(reopened.recover(), true);
  for (const spec of specs) {
    const fact = factOf(reopened, spec.name);
    assert.equal(fact.status, 'unknown', `${spec.name} stays result-unknown`);
    assert.equal(fact.code, 'result-unknown');
    assert.equal(recovered.get(spec.name) ?? 0, 0);
  }
});

const PARENT_MARKER = 'Wait for the child.';
const CHILD_MARKER = 'Answer as the child.';
const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

/** Parent creates one child, then admits an observe wait beside an unreached tool.

    `hold`, when passed, parks the child until the crash prefix is restored. */
function observeProtocol(hold?: Promise<void>): ProviderProtocol {
  let parentRound = 0;
  return {
    async *stream(request) {
      const marker = request.payload.messages[0]?.content ?? '';
      if (marker.includes(CHILD_MARKER)) {
        if (hold !== undefined) {
          await hold;
          return;
        }
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"late"}' }] };
        return;
      }
      if (!marker.includes(PARENT_MARKER)) throw new Error(`unknown lane: ${marker.slice(0, 40)}`);
      const round = parentRound;
      parentRound += 1;
      if (hold !== undefined && round === 0) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'create', name: 'conversation_create', arguments: '{"key":"k","target":"probe"}' }] };
        return;
      }
      if (hold !== undefined) {
        yield {
          type: 'result', text: '', stop: 'tools', toolCalls: [
            { id: 'observe', name: 'conversation_observe', arguments: '{"wait":true}' },
            { id: 'later', name: 'later', arguments: ARGUMENTS },
          ],
        };
        return;
      }
      yield { type: 'result', text: 'resumed', stop: 'stop' };
    },
  };
}

test('an admitted observe wait stays resumable after a cold open', async t => {
  const volume = new Volume(t);
  const counts = new Map<string, number>();
  const later = countedTool({ name: 'later', replay: 'unsafe' }, counts);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: PARENT_MARKER,
    sampling: { maxOutputTokens: 256 }, tools: ['later'],
    delegation: { maxGeneration: 1, maxChildren: 2, targets: { probe: { model: 'prov/text', instructions: CHILD_MARKER, end: END_SCHEMA } } },
  });
  const server = createAgentServer({
    dataDir: volume.dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [later],
    authorize: () => true, resolveCredential: () => 'secret', protocol: observeProtocol(volume.release.promise),
  }) as AgentServer;
  volume.servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  await session.submit('r1', 'go');
  const winner = await Promise.race([
    (async () => {
      while (true) {
        const record = [...session.journal.records.values()].find(value => {
          if (typeof value !== 'object' || value === null || !('name' in value)) return false;
          const call = value as Recorded;
          return call.name === 'conversation_observe' && call.status === 'running'
            && typeof call.prepared === 'object' && call.prepared !== null && (call.prepared as { wait?: boolean }).wait === true;
        });
        if (record !== undefined) return 'admitted' as const;
        await delay(10);
      }
    })(),
    delay(4000).then(() => 'timeout' as const),
  ]);
  assert.equal(winner, 'admitted');
  assert.equal(counts.get('later') ?? 0, 0);
  const prefix = readFileSync(session.journal.path);
  const path = session.journal.path;
  const sessionId = session.sessionId;
  await closeHung(volume, server);
  writeFileSync(path, prefix);

  const resumed = createAgentServer({
    dataDir: volume.dataDir, channels: [channel], providers: [PROVIDER],
    registeredTools: [countedTool({ name: 'later', replay: 'unsafe' }, counts)],
    authorize: () => true, resolveCredential: () => 'secret', protocol: observeProtocol(),
  }) as AgentServer;
  volume.servers.push(resumed);
  const cold = resumed.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const waiting = factOf(cold, 'conversation_observe');
  assert.notEqual(waiting.status, 'not-executed');
  const sibling = factOf(cold, 'later');
  assert.equal(sibling.status, 'not-executed');
  const calls = declared(cold);
  const siblingRecord = callOf(cold, calls.find(call => call.name === 'later')?.callRef ?? '');
  assert.equal(siblingRecord.dispatchStarted, false);
  assert.equal(siblingRecord.prepared, null);
  assert.equal('sources' in siblingRecord, false);
  const stored = callOf(cold, calls.find(call => call.name === 'conversation_observe')?.callRef ?? '');
  assert.equal(stored.status, 'running');
  assert.notEqual(stored.prepared, null);
  assert.notEqual(stored.dispatchStarted, false);
  assert.equal(cold.recover(), true);
  assert.equal((await (await cold.submit('r1', 'go')).wait()).status, 'completed');
  assert.equal(factOf(cold, 'conversation_observe').status, 'completed');
  assert.equal(counts.get('later') ?? 0, 0);
});
