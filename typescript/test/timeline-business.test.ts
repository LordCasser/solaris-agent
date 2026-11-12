/** S3: real interactive/workflow commits advance the timeline atomically. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer,
  defineInteractiveChannel,
  defineTool,
  defineWorkflowChannel,
  ServiceError,
} from '../src/index.js';
import type { ModelEvent, ProviderProtocol } from '../src/llm/types.js';
import { checkedTimeline } from '../src/records/timeline.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { isUuid } from '../src/util/ids.js';
import { FakeProtocol, PRINCIPAL, PROVIDER, ScriptProtocol, ScriptedProtocol } from './fakes.js';

type Change = { id: string; value: unknown };
type JournalLine = { version: number; seq: number; changes: Change[] };
type Recorded = Record<string, unknown>;

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };

/** Bound every asynchronous test wait, including cleanup after a failed assertion. */
function bounded<T>(promise: PromiseLike<T>, label: string, timeoutMs = 3_000): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`timed out waiting for ${label}`)), timeoutMs);
    void Promise.resolve(promise).then(
      value => {
        clearTimeout(timer);
        resolve(value);
      },
      error => {
        clearTimeout(timer);
        reject(error);
      },
    );
  });
}

/** Read one session journal as physical commit rows. */
function rows(dataDir: string, session: Session): JournalLine[] {
  return readFileSync(join(dataDir, session.channel.name, `${session.sessionId}.jsonl`), 'utf8')
    .trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

/** Timeline points in physical commit order. */
function points(lines: readonly JournalLine[]): Recorded[] {
  return lines.flatMap(line => line.changes)
    .filter(change => change.id.startsWith('point:'))
    .map(change => change.value as Recorded);
}

/** Assert that every physical row is exactly one business-node advance. */
function assertBusinessNodes(session: Session, lines: readonly JournalLine[]): void {
  let parent: string | null = null;
  let branchId: string | null = null;
  for (const [at, line] of lines.entries()) {
    assert.equal(line.seq, at + 1, 'physical seq stays contiguous');
    const nodes = line.changes.filter(change => change.id.startsWith('node:'));
    const branches = line.changes.filter(change => change.id.startsWith('branch:'));
    const currents = line.changes.filter(change => change.id === 'current');
    assert.equal(nodes.length, 1, `seq ${line.seq} has one node`);
    assert.equal(branches.length, 1, `seq ${line.seq} has one branch revision`);
    assert.equal(currents.length, 1, `seq ${line.seq} has one current marker`);

    const node = nodes[0].value as Recorded;
    const branch = branches[0].value as Recorded;
    const current = currents[0].value as Recorded;
    assert.ok(isUuid(node.nodeId), `seq ${line.seq} node id is a UUID`);
    assert.equal(nodes[0].id, `node:${node.nodeId}`);
    assert.equal(node.parent, parent);
    assert.equal(node.seq, line.seq);
    assert.equal(node.depth, at + 1);
    assert.ok(isUuid(current.branchId), `seq ${line.seq} branch id is a UUID`);
    assert.equal(current.head, node.nodeId);
    assert.equal(branches[0].id, `branch:${current.branchId}`);
    assert.equal(branch.branchId, current.branchId);
    assert.equal(branch.head, node.nodeId);
    if (branchId === null) branchId = current.branchId;
    else assert.equal(current.branchId, branchId, 'ordinary commits keep the selected branch');
    for (const point of line.changes.filter(change => change.id.startsWith('point:'))) {
      const value = point.value as Recorded;
      assert.ok(isUuid(value.pointId));
      assert.equal(point.id, `point:${value.pointId}`);
      assert.equal(value.nodeId, node.nodeId);
    }
    parent = node.nodeId;
  }
  const index = checkedTimeline(session.journal.records);
  assert.equal(index.nodes.size, lines.length);
  assert.equal(index.current?.head, parent);
}

function isCode(error: unknown, code: string, status?: number): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  if (status !== undefined) assert.equal(error.status, status);
  return true;
}

/** Assemble an interactive server, optionally with registered tools. */
function interactiveServer(dataDir: string, protocol: ProviderProtocol, tools: readonly ReturnType<typeof defineTool>[] = []): AgentServer {
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer.',
    sampling: { maxOutputTokens: 256 },
    tools: tools.map(tool => tool.name),
  });
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: tools,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

/** Close one server and remove its private volume even after a test failure. */
function cleanup(t: TestContext, dataDir: string, server: AgentServer, release?: () => void): void {
  t.after(async () => {
    release?.();
    await bounded(server.close(), 'server close');
    rmSync(dataDir, { recursive: true, force: true });
  });
}

test('interactive create and the last settled turn publish qualified points', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-business-'));
  const protocol = new ScriptProtocol({ holdFirst: true, answer: content => `answer:${content}` });
  const server = interactiveServer(dataDir, protocol);
  cleanup(t, dataDir, server, () => protocol.release());
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(points(rows(dataDir, session)).map(point => point.kind), ['interactive-start']);

  const first = await bounded(session.submit('r1', 'first'), 'first admission');
  await bounded(protocol.started.promise, 'first dispatch');
  const second = await bounded(session.submit('r2', 'second'), 'queued admission');
  protocol.release();
  assert.deepEqual(await bounded(first.wait(), 'first terminal'), { status: 'completed', output: 'answer:first' });
  assert.deepEqual(await bounded(second.wait(), 'second terminal'), { status: 'completed', output: 'answer:second' });

  const committed = rows(dataDir, session);
  const terminals = committed.filter(line => line.changes.some(change =>
    change.id.startsWith('turn:') && (change.value as Recorded).status === 'completed'));
  assert.equal(terminals.length, 2);
  assert.equal(terminals[0].changes.some(change => change.id.startsWith('point:')), false,
    'the mixed terminal plus next running turn is not a point');
  assert.equal(terminals[1].changes.filter(change => change.id.startsWith('point:')).length, 1,
    'the final quiet terminal owns one point');
  assert.deepEqual(points(committed).map(point => point.kind), ['interactive-start', 'interactive-turn']);
  assertBusinessNodes(session, committed);
});

test('request, attempt and tool bookkeeping batches each advance one node', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-business-'));
  const tool = defineTool({
    name: 'echo',
    description: 'Echo one value.',
    parameters: { type: 'object', properties: { value: { type: 'string' } }, required: ['value'] },
    execute: args => ({ echoed: (args as { value: string }).value }),
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: '{"value":"x"}' }] },
    { text: 'done' },
  ]);
  const server = interactiveServer(dataDir, protocol, [tool]);
  cleanup(t, dataDir, server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await bounded((await session.submit('r1', 'use echo')).wait(), 'tool turn'), {
    status: 'completed',
    output: 'done',
  });

  const committed = rows(dataDir, session);
  assertBusinessNodes(session, committed);
  const prefixes = new Set(committed.flatMap(line => line.changes.map(change => change.id.split(':')[0])));
  assert.ok(['request', 'attempt', 'call', 'message'].every(prefix => prefixes.has(prefix)));
  for (const prefix of ['request:', 'attempt:', 'call:']) {
    const owners = committed.filter(line => line.changes.some(change => change.id.startsWith(prefix)));
    assert.ok(owners.length > 0, `${prefix} has a real commit`);
    assert.ok(owners.every(line => line.changes.filter(change => change.id.startsWith('node:')).length === 1));
  }
  assert.deepEqual(points(committed).map(point => point.kind), ['interactive-start', 'interactive-turn']);
});

class GatedProtocol implements ProviderProtocol {
  readonly started = Promise.withResolvers<void>();
  private readonly gate = Promise.withResolvers<void>();

  release(): void {
    this.gate.resolve();
  }

  async *stream(): AsyncGenerator<ModelEvent> {
    this.started.resolve();
    await this.gate.promise;
    yield { type: 'result', text: 'sampled', stop: 'stop' };
  }
}

test('workflow marks admission and a quiet explicit save, but not finish or auxiliary commits', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-business-'));
  const protocol = new GatedProtocol();
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: END_SCHEMA } } },
    initial: content => ({ input: content }),
    advance: async (progress, ctx) => {
      if (progress.saved['2'] !== undefined) {
        ctx.finish(progress.saved['2']);
        return;
      }
      const sampling = ctx.request('direct', 'probe', 'ask');
      await bounded(protocol.started.promise, 'workflow sample dispatch');
      ctx.save({ pending: true });
      protocol.release();
      const text = await bounded(sampling, 'workflow sample result');
      ctx.save({ answer: text });
    },
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  cleanup(t, dataDir, server, () => protocol.release());
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(points(rows(dataDir, session)), [], 'workflow create has a root but no point');
  assert.deepEqual(await bounded((await session.submit('r1', 'question')).wait(), 'workflow terminal'), {
    status: 'completed',
    output: { answer: 'sampled' },
  });

  const committed = rows(dataDir, session);
  assertBusinessNodes(session, committed);
  assert.deepEqual(points(committed).map(point => point.kind), ['workflow-start', 'workflow-checkpoint']);
  const firstSave = committed.find(line => line.changes.some(change => {
    if (change.id !== 'workflow') return false;
    const saved = (change.value as Recorded).saved as Recorded;
    return (saved['1'] as Recorded | undefined)?.pending === true && saved['2'] === undefined;
  }));
  assert.ok(firstSave !== undefined);
  assert.equal(firstSave.changes.some(change => change.id.startsWith('point:')), false,
    'a save while its attempt is pending is not retroactively safe');
  const secondSave = committed.find(line => line.changes.some(change => {
    if (change.id !== 'workflow') return false;
    const saved = (change.value as Recorded).saved as Recorded;
    return (saved['2'] as Recorded | undefined)?.answer === 'sampled';
  }));
  assert.ok(secondSave !== undefined);
  assert.equal(secondSave.changes.filter(change => change.id.startsWith('point:')).length, 1);
  const terminal = committed.find(line => line.changes.some(change =>
    change.id === 'input:r1' && (change.value as Recorded).status === 'completed'));
  assert.ok(terminal !== undefined);
  assert.equal(terminal.changes.some(change => change.id.startsWith('point:')), false, 'finish is node-only');
  assert.notEqual((session.journal.records.get('current') as Recorded).head, points(committed).at(-1)?.nodeId,
    'finish advances beyond the last checkpoint point');
});

test('record-too-large leaves the head and business state unchanged before a clean retry', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-business-'));
  const server = interactiveServer(dataDir, new FakeProtocol());
  cleanup(t, dataDir, server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const beforeRecords = new Map(session.journal.records);
  const beforeText = readFileSync(session.journal.path, 'utf8');
  const beforeSeq = session.journal.seq;
  const beforeHead = checkedTimeline(beforeRecords).current;
  assert.ok(beforeHead !== null);

  await assert.rejects(session.submit('large', 'x'.repeat(1024 * 1024)),
    (error: unknown) => isCode(error, 'record-too-large', 413));
  assert.equal(session.journal.seq, beforeSeq);
  assert.deepEqual(session.journal.records, beforeRecords);
  assert.equal(readFileSync(session.journal.path, 'utf8'), beforeText);

  assert.deepEqual(await bounded((await session.submit('large', 'fits')).wait(), 'retry terminal'), {
    status: 'completed',
    output: 'answer',
  });
  const committed = rows(dataDir, session);
  const retry = committed.find(line => line.changes.some(change => change.id === 'input:large'));
  assert.ok(retry !== undefined);
  const node = retry.changes.find(change => change.id.startsWith('node:'))?.value as Recorded;
  assert.equal(retry.seq, beforeSeq + 1);
  assert.equal(node.parent, beforeHead.head, 'the retry reconstructs from the unchanged original head');
  assertBusinessNodes(session, committed);
});

test('cold reopen preserves safe points and rewind adds no business node', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-timeline-business-'));
  const sessionId = randomUUID();
  let server: AgentServer | null = interactiveServer(dataDir, new FakeProtocol());
  t.after(async () => {
    if (server !== null) await bounded(server.close(), 'final server close');
    rmSync(dataDir, { recursive: true, force: true });
  });
  let session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  for (const requestId of ['r1', 'r2']) {
    const submission = await session.submit(requestId, requestId);
    assert.equal((await bounded(submission.wait(), `${requestId} terminal`)).status, 'completed');
  }
  const expected = session.safePoints();
  assert.deepEqual(expected.items.map(point => point.kind), ['interactive-start', 'interactive-turn', 'interactive-turn']);
  assert.ok(expected.branch !== null);
  await bounded(server.close(), 'first server close');
  server = null;

  server = interactiveServer(dataDir, new FakeProtocol());
  session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(session.safePoints(), expected);
  const nodesBefore = new Map([...session.journal.records].filter(([id]) => id.startsWith('node:')));
  const call = { operationId: 'rewind', pointId: expected.items[1].pointId, expectedHead: expected.branch };
  const receipt = session.rewind(call);
  assert.equal(receipt.created, true);
  assert.deepEqual(new Map([...session.journal.records].filter(([id]) => id.startsWith('node:'))), nodesBefore);
  const last = rows(dataDir, session).at(-1) as JournalLine;
  assert.deepEqual(last.changes.map(change => change.id), [
    `branch:${receipt.from.branchId}`,
    `branch:${receipt.branch.branchId}`,
    'current',
    'rewind:rewind',
  ]);
  assert.deepEqual(session.safePoints().items, expected.items.slice(0, 2));
  await bounded(server.close(), 'second server close');
  server = null;

  server = interactiveServer(dataDir, new FakeProtocol());
  session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(session.rewind(call), { ...receipt, created: false });
});
