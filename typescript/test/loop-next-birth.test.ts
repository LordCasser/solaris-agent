/** Loop nextBirth: the next admission cuts the interval, terminal state does not. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { InputView } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Authorize, Session } from '../src/session/session.js';
import { isJsonObject } from '../src/util/json.js';
import { PendingProtocol, FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const PARAMETERS = { type: 'object', properties: { value: { type: 'string' } } };
const root = { model: 'prov/text', instructions: 'Root.', tools: ['work'], end: END };
const corrupt = (error: unknown): boolean => error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503;

function workspace(t: TestContext, channel: ReturnType<typeof defineLoopChannel> | ReturnType<typeof defineWorkflowChannel>, protocol: ProviderProtocol = new FakeProtocol()) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-next-birth-'));
  const servers: AgentServer[] = [];
  const sessionId = randomUUID();
  const authorize: Authorize = () => true;
  const open = (nextProtocol = protocol) => {
    const server = createAgentServer({
      dataDir, channels: [channel], registeredTools: [defineTool({ name: 'work', description: 'Work.', parameters: PARAMETERS, sources: ['original'], execute: args => args })],
      providers: [PROVIDER], authorize, protocol: nextProtocol, resolveCredential: () => 'secret',
    }) as AgentServer;
    servers.push(server);
    return server.createSession({ channel: channel.name, sessionId, principal: { ...PRINCIPAL } }) as Session;
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  const session = open();
  return { session, open, server: servers[0] };
}

function loopChannel() {
  return defineLoopChannel({
    name: 'loop', version: 'birth-v1', intervalMs: 3_600_000,
    execute: { configurations: { probe: root } }, initial: () => ({}),
    advance: async (_progress, ctx) => { await ctx.investigate('probe', 'probe', 'go'); ctx.finish('done'); },
  });
}

/** A clean round-1 checkpoint, not whatever the parked investigation has since written. */
function roundCheckpoint(session: Session, round: number, progress: string): Record<string, unknown> {
  const born = session.journal.versions('workflow')[0]?.value;
  assert.ok(isJsonObject(born));
  return { ...structuredClone(born), round, progress };
}

function admitted(requestId: string, round: number) {
  return {
    requestId, content: 'go', status: 'accepted' as const, acceptedAt: '2026-01-01T00:00:00.000Z',
    scheduledAt: '2026-01-01T00:00:00.000Z', source: 'schedule', round,
  };
}

function admit(session: Session, requestId: string, round: number, progress: string): void {
  session.journal.append([
    { id: `input:${requestId}`, value: admitted(requestId, round) },
    { id: 'workflow', value: roundCheckpoint(session, round, progress) },
  ]);
}

async function parked(t: TestContext): Promise<{ session: Session; open: (protocol?: FakeProtocol) => Session; server: AgentServer }> {
  const pending = new PendingProtocol();
  t.after(() => pending.release());
  const space = workspace(t, loopChannel(), pending);
  await space.session.submit('r1', 'go');
  await pending.started.promise;
  space.session.journal.append([{ id: 'workflow', value: roundCheckpoint(space.session, 1, 'round-1') }]);
  return space;
}

function details(session: Session, requestId: string): { status: string; progress: unknown } {
  const view = session.findInput(requestId);
  assert.ok(view);
  return { status: view.status, progress: view.progress.details };
}

test('an unfinished round is cut at the next admission, and a later correction stays outside it', async t => {
  const { session, open, server } = await parked(t);
  admit(session, 'c2', 2, 'round-2');
  session.journal.append([{ id: 'workflow', value: roundCheckpoint(session, 2, 'round-2-fixed') }]);
  admit(session, 'c3', 3, 'round-3');
  assert.deepEqual(details(session, 'r1'), { status: 'working', progress: 'round-1' });
  assert.deepEqual(details(session, 'c2'), { status: 'blocked', progress: 'round-2-fixed' });
  assert.deepEqual(details(session, 'c3'), { status: 'blocked', progress: 'round-3' });

  const first = session.listInputs({ limit: 1 });
  assert.deepEqual([first.items[0].requestId, first.items[0].progress.details], ['r1', 'round-1']);
  assert.equal(first.items.length, 1);
  const saved = first.nextCursor;
  assert.ok(saved);
  admit(session, 'c4', 4, 'round-4');
  const reread = session.listInputs({ cursor: saved });
  assert.deepEqual(reread.items.map(item => item.requestId), ['c2', 'c3']);
  assert.deepEqual(reread.items.map(item => item.progress.details), ['round-2-fixed', 'round-3']);

  session.journal.traceReads();
  assert.equal(session.findInput('r1')?.progress.details, 'round-1');
  const built = session.journal.takeTracedReads();
  assert.equal(session.findInput('c4')?.progress.details, 'round-4');
  const sibling = session.journal.takeTracedReads();
  assert.equal(session.findInput('r1')?.progress.details, 'round-1');
  const hot = session.journal.takeTracedReads();
  const page = session.listInputs({ limit: 1 });
  session.journal.takeTracedReads();
  const continued = session.listInputs({ cursor: page.nextCursor! });
  const continuation = session.journal.takeTracedReads();
  session.journal.stopTrace();
  assert.deepEqual([...built.births].sort(), ['input:c2', 'input:c3', 'input:c4', 'input:r1']);
  assert.deepEqual(built.versions.filter(id => id.startsWith('input:')), ['input:r1']);
  assert.deepEqual(sibling.births, []);
  assert.deepEqual(sibling.versions.filter(id => id.startsWith('input:')), ['input:c4']);
  assert.deepEqual(hot.births, []);
  // The second read at this upper bound reuses the fixed projection, so the
  // input body is not versioned again. Runtime is applied outside that cache.
  assert.deepEqual(hot.versions.filter(id => id.startsWith('input:')), []);
  assert.deepEqual(continued.items.map(item => item.requestId), ['c2', 'c3', 'c4']);
  assert.deepEqual(continuation.births, []);
  // c4 was projected by the find above at this same upper bound. c2 and c3
  // are new at this bound, so only they are versioned; the prefix is not.
  assert.deepEqual(continuation.versions.filter(id => id.startsWith('input:')), ['input:c2', 'input:c3']);

  const before = session.findInput('r1');
  await server.close();
  const cold = open(new FakeProtocol());
  const restored = cold.findInput('r1');
  assert.equal(restored?.status, 'blocked');
  assert.equal(restored?.progress.details, before?.progress.details);
  assert.equal(cold.findInput('c2')?.progress.details, 'round-2-fixed');
  assert.equal(cold.findInput('c3')?.progress.details, 'round-3');
});

test('inputs admitted in one batch do not bound each other', async t => {
  const { session } = await parked(t);
  session.journal.append([
    { id: 'input:c2', value: admitted('c2', 2) },
    { id: 'input:c3', value: admitted('c3', 3) },
    { id: 'workflow', value: roundCheckpoint(session, 2, 'same-batch') },
  ]);
  session.journal.append([{ id: 'workflow', value: roundCheckpoint(session, 2, 'same-round-later') }]);
  assert.equal(session.findInput('r1')?.progress.details, 'round-1');
  assert.equal(session.findInput('c2')?.progress.details, 'same-round-later');
  assert.equal(session.findInput('c3')?.progress.details, 'same-round-later');
  admit(session, 'c4', 4, 'correction');
  assert.equal(session.findInput('c2')?.progress.details, 'same-round-later');
  assert.equal(session.findInput('c3')?.progress.details, 'same-round-later');
  assert.equal(session.findInput('c4')?.progress.details, 'correction');
  assert.equal(session.findInput('r1')?.progress.details, 'round-1');
});

test('a round change inside one open interval is still corrupt-session', async t => {
  const { session } = await parked(t);
  session.journal.append([{ id: 'workflow', value: roundCheckpoint(session, 2, 'other-round') }]);
  assert.throws(() => session.findInput('r1'), corrupt);
  assert.equal(session.findInput('missing'), null);
});

test('a workflow projection does not ask for input births', async t => {
  const channel = defineWorkflowChannel({
    name: 'flow', version: 'birth-v1', execute: { configurations: { probe: { ...root, tools: [] } } },
    initial: () => ({}), advance: (_progress, ctx) => { ctx.finish('done'); },
  });
  const { session } = workspace(t, channel);
  assert.equal((await (await session.submit('r1', 'go')).wait()).status, 'completed');
  await session.whenIdle();
  session.journal.traceReads();
  const view: InputView | null = session.findInput('r1');
  const trace = session.journal.takeTracedReads();
  session.journal.stopTrace();
  assert.equal(view?.output, 'done');
  assert.deepEqual(trace.births, []);
});
