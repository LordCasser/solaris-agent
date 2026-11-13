/** A serial batch's unentered sibling keeps its own replay tier across a crash.

    The cut is the real journal prefix at the moment the first call has entered
    `execute` and is still hanging. Closing writes the stop that ends that
    hang; restoring the prefix and cold-opening is the crash. A later `safe`
    call has not crossed its own linearization point, so recovery reads it as
    not-executed. An `unsafe` sibling keeps the unmarked running record. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { defineTool } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import type { ToolFact } from '../src/core/surface/facts.js';
import { PRINCIPAL, ScriptedProtocol, makeToolsServer } from './fakes.js';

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
    assert.equal(calls[1].dispatchStarted, replay === 'safe' ? false : undefined);
    volume.release.resolve();
    assert.equal((await submission.wait()).status, 'completed');
    await server.close();
    volume.forget(server);
  }
});

test('a safe head does not lend its placeholder to a later unsafe sibling', async t => {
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
  assert.equal(later.dispatchStarted, undefined, 'an unentered unsafe sibling stays the unmarked running record');
  assert.equal('sources' in later, false);
  volume.release.resolve();
  assert.equal((await submission.wait()).status, 'completed');
  await server.close();
  volume.forget(server);
});
