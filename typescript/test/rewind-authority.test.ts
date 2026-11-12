/** S3 rewind: fixed target material rights and synchronous host reentrancy. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { Access, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import type { RewindReceipt } from '../src/session/timeline.js';
import { makeInteractiveServer, makeToolsServer, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol, ScriptProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

async function bounded<T>(work: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([work, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error('rewind authority test exceeded 3s')), 3000);
    })]);
  } finally { clearTimeout(timer); }
}

async function completed(session: Session, content: string): Promise<void> {
  assert.equal((await bounded((await session.submit(content, content)).wait())).status, 'completed');
  await bounded(session.whenIdle());
}

function code(expected: string): (error: unknown) => boolean {
  return error => { assert.ok(error instanceof ServiceError); assert.equal(error.code, expected); return true; };
}

function unchanged(session: Session, run: () => unknown): void {
  const bytes = readFileSync(session.journal.path);
  const seq = session.journal.seq;
  const current = structuredClone(session.journal.records.get('current'));
  run();
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(session.journal.records.get('current'), current);
}

function temporary(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-rewind-authority-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

test('interactive rewind and receipt replay require original A3 prepared resources while excluding A4', async t => {
  const blob = 'p'.repeat(70_000);
  const lookup = defineTool({
    name: 'lookup', description: 'Read the prefix resource.', sources: ['prefix-records'],
    parameters: { type: 'object', properties: { resource: { type: 'string' }, blob: { type: 'string' } }, required: ['resource'] },
    parse: value => ({ ...(value as { resource: string; blob: string }), resource: (value as { resource: string }).resource.trim() }),
    execute: () => ({ fact: 'A3' }),
  });
  const late = defineTool({
    name: 'late', description: 'Read the later resource.', sources: ['late-records'],
    parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] },
    execute: () => ({ fact: 'A4' }),
  });
  const protocol = new ScriptedProtocol([
    { text: 'A1' }, { text: 'A2' },
    { toolCalls: [{ id: 'prefix', name: 'lookup', arguments: JSON.stringify({ resource: ' A3 ', blob }) }] }, { text: 'A3' },
    { toolCalls: [{ id: 'late', name: 'late', arguments: '{"resource":"A4"}' }] }, { text: 'A4' },
  ]);
  const rights = new Map<string, boolean | null | undefined>();
  const accesses: Access[] = [];
  let rewindDecision: boolean | null = true;
  let readDecision: boolean | null = true;
  const server = makeToolsServer(temporary(t), protocol, { tools: [lookup, late], channelTools: ['lookup', 'late'], authorize: access => {
    accesses.push(access);
    if (access.action === 'rewind') return rewindDecision;
    if (access.action === 'read' && access.tool === undefined) return readDecision;
    if (access.action !== 'read' || access.tool === undefined) return true;
    const resource = (access.tool.arguments as { resource: string }).resource;
    return rights.has(resource) ? rights.get(resource) : true;
  } });
  t.after(() => bounded(server.close()));
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  for (const input of ['A1', 'A2', 'A3']) await completed(session, input);
  const point = session.safePoints().items.at(-1);
  assert.ok(point !== undefined && point.kind === 'interactive-turn');
  await completed(session, 'A4');
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const request = { operationId: 'fork-A3', pointId: point.pointId, expectedHead: page.branch };
  const prepared = [...session.journal.records.values()].find(value => (value as { name?: string }).name === 'lookup') as { prepared: { preparedRef: string } };
  assert.equal(typeof prepared.prepared.preparedRef, 'string');
  const calls = protocol.calls;

  rights.set('A3', false);
  unchanged(session, () => assert.throws(() => session.rewind(request), code('forbidden')));
  rights.set('A3', true);
  rights.set('A4', false);
  accesses.length = 0;
  const beforeSeq = session.journal.seq;
  const receipt = session.rewind(request);
  assert.equal(receipt.created, true);
  assert.equal(session.journal.seq, beforeSeq + 1);
  assert.deepEqual(receipt.branch.head, point.nodeId);
  const reads = accesses.filter(access => access.action === 'read');
  assert.equal(reads.filter(access => access.tool === undefined).length, 1);
  assert.deepEqual(reads.filter(access => access.tool !== undefined).map(access => ({ tool: access.tool, sources: access.sources })), [
    { tool: { name: 'lookup', arguments: { resource: 'A3', blob } }, sources: ['prefix-records'] },
  ]);

  for (const decision of [false, null, undefined] as const) {
    rights.set('A3', decision);
    const expected = decision === false ? 'forbidden' : 'authorization-unavailable';
    unchanged(session, () => {
      assert.throws(() => session.rewind({ ...request, operationId: `new-${String(decision)}`, expectedHead: receipt.branch }), code(expected));
      assert.throws(() => session.rewind(request), code(expected));
    });
  }
  rights.set('A3', true);
  accesses.length = 0;
  unchanged(session, () => assert.deepEqual(session.rewind(request), { ...receipt, created: false }));
  assert.deepEqual(accesses.filter(access => access.action === 'read' && access.tool !== undefined).map(access => access.tool), [
    { name: 'lookup', arguments: { resource: 'A3', blob } },
  ]);
  for (const action of ['rewind', 'read'] as const) {
    for (const denied of [false, null] as const) {
      if (action === 'rewind') rewindDecision = denied;
      else readDecision = denied;
      accesses.length = 0;
      unchanged(session, () => {
        const expected = denied === false ? 'forbidden' : 'authorization-unavailable';
        assert.throws(() => session.rewind(request), code(expected));
        assert.throws(() => session.rewind({ ...request, operationId: `${action}-${String(denied)}`, expectedHead: receipt.branch }), code(expected));
      });
      if (action === 'rewind') assert.ok(accesses.every(access => access.action === 'rewind'), 'operation refusal precedes target read');
      else assert.equal(accesses.some(access => access.tool !== undefined), false, 'session read refusal precedes material read');
    }
    rewindDecision = true;
    readDecision = true;
  }
  assert.equal(protocol.calls, calls, 'rewind, denials and receipt replay dispatch no model');
});

test('workflow rewind reads only investigations adopted by the saved point, including empty-start read rights', async t => {
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'prefix', name: 'lookup', arguments: '{"resource":"A3"}' }] },
    { toolCalls: [{ id: 'end-prefix', name: 'end', arguments: '{"answer":"prefix"}' }] },
    { toolCalls: [{ id: 'late', name: 'lookup', arguments: '{"resource":"A4"}' }] },
    { toolCalls: [{ id: 'end-late', name: 'end', arguments: '{"answer":"late"}' }] },
  ]);
  const lookup = defineTool({
    name: 'lookup', description: 'Read an investigation resource.', sources: ['investigation-records'],
    parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] },
    execute: args => ({ fact: (args as { resource: string }).resource }),
  });
  let initials = 0;
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1', execute: { configurations: { probe: {
      model: 'prov/text', instructions: 'Investigate.', tools: ['lookup'],
      end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] },
    } } },
    initial: content => { initials += 1; return { content }; },
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) {
        const candidate = await ctx.investigate('prefix', 'probe', 'A3');
        ctx.save(candidate);
      } else if (progress.saved['2'] === undefined) {
        const candidate = await ctx.investigate('late', 'probe', 'A4');
        ctx.save(candidate);
      } else ctx.finish('A complete');
    },
  });
  const accesses: Access[] = [];
  const rights = new Map<string, boolean | null>();
  let sessionRead: boolean | null = true;
  const server = createAgentServer({
    dataDir: temporary(t), channels: [channel], providers: [PROVIDER], registeredTools: [lookup], protocol,
    resolveCredential: () => 'secret', authorize: access => {
      accesses.push(access);
      if (access.action !== 'read') return true;
      if (access.tool === undefined) return sessionRead;
      if (access.tool.name !== 'lookup') return true;
      const resource = (access.tool.arguments as { resource: string }).resource;
      return rights.has(resource) ? rights.get(resource) : true;
    },
  }) as AgentServer;
  t.after(() => bounded(server.close()));
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  await completed(session, 'A');
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const points = page.items.filter(point => point.kind === 'workflow-checkpoint');
  assert.equal(points.length, 2);
  const start = page.items.find(point => point.kind === 'workflow-start');
  assert.ok(start !== undefined);
  const prefixKey = (session.journal.records.get('workflow') as { investigations: { prefix: { conversationKey: string } } }).investigations.prefix.conversationKey;
  const originalConversation = structuredClone(session.journal.records.get(prefixKey));
  const request = { operationId: 'workflow-A3', pointId: points[0].pointId, expectedHead: page.branch };
  rights.set('A4', false);
  accesses.length = 0;
  const receipt = session.rewind(request);
  assert.deepEqual(accesses.filter(access => access.action === 'read' && access.tool?.name === 'lookup').map(access => ({ tool: access.tool, sources: access.sources })), [
    { tool: { name: 'lookup', arguments: { resource: 'A3' } }, sources: ['investigation-records'] },
  ]);
  assert.deepEqual(session.journal.records.get(prefixKey), originalConversation);

  const later = { operationId: 'frozen-A4', pointId: points[1].pointId, expectedHead: receipt.branch };
  unchanged(session, () => assert.throws(() => session.rewind(later), code('forbidden')));
  rights.set('A4', true);
  const fromFrozen = session.rewind(later);
  assert.equal(fromFrozen.branch.head, points[1].nodeId, 'a point outside current is captured from its actual frozen branch');
  rights.set('A4', false);
  accesses.length = 0;
  unchanged(session, () => assert.deepEqual(session.rewind(request), { ...receipt, created: false }));
  assert.deepEqual(session.journal.records.get('current'), fromFrozen.branch, 'old receipt does not select its branch again');
  assert.deepEqual(accesses.filter(access => access.action === 'read' && access.tool?.name === 'lookup').map(access => access.tool?.arguments), [{ resource: 'A3' }]);
  for (const denied of [false, null] as const) {
    rights.set('A3', denied);
    unchanged(session, () => {
      const expected = denied === false ? 'forbidden' : 'authorization-unavailable';
      assert.throws(() => session.rewind(request), code(expected));
      assert.throws(() => session.rewind({ ...request, operationId: `workflow-new-${String(denied)}`, expectedHead: fromFrozen.branch }), code(expected));
    });
  }
  rights.set('A3', true);

  const empty = { operationId: 'empty-start', pointId: start.pointId, expectedHead: fromFrozen.branch };
  for (const denied of [false, null] as const) {
    sessionRead = denied;
    unchanged(session, () => assert.throws(() => session.rewind(empty), code(denied === false ? 'forbidden' : 'authorization-unavailable')));
  }
  sessionRead = true;
  accesses.length = 0;
  const emptyReceipt = session.rewind(empty);
  assert.equal(emptyReceipt.branch.head, start.nodeId);
  assert.equal(accesses.filter(access => access.action === 'read').length, 1);
  assert.equal(accesses.some(access => access.tool !== undefined), false, 'workflow-start has no investigation material');
  assert.equal(protocol.calls, 4);
  assert.equal(initials, 1);
});

test('synchronous target-read callbacks cannot overwrite rewind or submit winners, including operation-id races', async t => {
  for (const timing of ['resource', 'operation'] as const) {
    const resources: string[] = [];
    let denyLate = false;
    let mutate: (() => void) | undefined;
    const lookup = defineTool({
      name: 'lookup', description: 'Read a resource.', sources: ['rewind-records'],
      parameters: { type: 'object', properties: { resource: { type: 'string' } }, required: ['resource'] },
      execute: args => ({ fact: (args as { resource: string }).resource }),
    });
    const script = new ScriptedProtocol([
      { text: 'A1' }, { text: 'A2' },
      { toolCalls: [{ id: 'prefix', name: 'lookup', arguments: '{"resource":"prefix"}' }] }, { text: 'A3' },
      { toolCalls: [{ id: 'late', name: 'lookup', arguments: '{"resource":"late"}' }] }, { text: 'A4' },
    ]);
    const mutationServer = makeToolsServer(temporary(t), script, { tools: [lookup], channelTools: ['lookup'], authorize: access => {
      const resource = access.action === 'read' && access.tool?.name === 'lookup'
        ? (access.tool.arguments as { resource: string }).resource : undefined;
      if (resource !== undefined) resources.push(resource);
      if (mutate !== undefined && ((timing === 'operation' && access.action === 'rewind')
        || (timing === 'resource' && resource === 'prefix'))) {
        const callback = mutate;
        mutate = undefined;
        callback();
      }
      return !(denyLate && resource === 'late');
    } });
    t.after(() => bounded(mutationServer.close()));
    const target = mutationServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    for (const input of ['A1', 'A2', 'A3']) await completed(target, input);
    const prefix = target.safePoints().items.at(-1);
    assert.ok(prefix !== undefined);
    await completed(target, 'A4');
    const latest = target.safePoints();
    assert.ok(latest.branch !== null);
    const late = latest.items.at(-1);
    assert.ok(late !== undefined && late.nodeId !== prefix.nodeId);
    const callerHead = { ...latest.branch };
    const callerRequest = { operationId: `fixed-${timing}`, pointId: prefix.pointId, expectedHead: callerHead };
    const originalRequest = structuredClone(callerRequest);
    mutate = () => {
      callerRequest.pointId = late.pointId;
      callerRequest.operationId = `changed-${timing}`;
      callerHead.branchId = 'changed-branch';
      callerHead.head = 'changed-head';
    };
    resources.length = 0;
    denyLate = true;
    const seq = target.journal.seq;
    const calls = script.calls;
    const receipt = target.rewind(callerRequest);
    assert.equal(callerRequest.pointId, late.pointId, `${timing} callback mutated the caller's request`);
    assert.equal(receipt.branch.head, prefix.nodeId, 'the committed target must remain the authorized A3');
    assert.equal(receipt.pointId, originalRequest.pointId);
    assert.equal(receipt.operationId, originalRequest.operationId);
    assert.deepEqual(receipt.from, originalRequest.expectedHead);
    assert.deepEqual(resources, ['prefix'], 'late resources never enter the fixed target authorization');
    const stored = target.journal.records.get(`rewind:${originalRequest.operationId}`) as { expectedHead: unknown };
    assert.deepEqual(stored.expectedHead, originalRequest.expectedHead);
    assert.equal(target.journal.records.has(`rewind:${callerRequest.operationId}`), false);
    assert.equal(target.journal.seq, seq + 1);
    resources.length = 0;
    unchanged(target, () => assert.deepEqual(target.rewind(originalRequest), { ...receipt, created: false }));
    assert.deepEqual(resources, ['prefix']);
    assert.equal(script.calls, calls, 'caller mutation and receipt replay dispatch no model');
  }

  const answers = new ScriptProtocol();
  const pending = new PendingProtocol();
  const protocol: ProviderProtocol = { async *stream(request, signal) {
    if (request.payload.messages.at(-1)?.content === 'winner-input') yield* pending.stream(request, signal);
    else yield* answers.stream(request);
  } };
  let reenter: (() => void) | undefined;
  const server = makeInteractiveServer(temporary(t), protocol, { authorize: access => {
    if (access.action === 'read' && reenter !== undefined) {
      const callback = reenter;
      reenter = undefined;
      callback();
    }
    return true;
  } });
  t.after(() => bounded(server.close()));
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  for (const input of ['A1', 'A2', 'A3', 'A4']) await completed(session, input);
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const point = page.items[3];
  const earlier = page.items[2];
  let seq = session.journal.seq;
  reenter = () => { assert.equal(session.view().status, 'completed'); };
  const originalRequest = { operationId: 'read-view', pointId: point.pointId, expectedHead: page.branch };
  const original = session.rewind(originalRequest);
  assert.equal(session.journal.seq, seq + 1, 'reentrant view adds no control facts');
  const modelCalls = answers.requests.length;

  let winner: RewindReceipt | undefined;
  let winningBytes: Buffer | undefined;
  const different = { operationId: 'outer-different', pointId: point.pointId, expectedHead: original.branch };
  seq = session.journal.seq;
  reenter = () => {
    winner = session.rewind({ ...different, operationId: 'inner-different' });
    winningBytes = readFileSync(session.journal.path);
  };
  assert.throws(() => session.rewind(different), code('stale-branch'));
  assert.ok(winner !== undefined);
  assert.equal(session.journal.seq, seq + 1);
  assert.deepEqual(session.journal.records.get('current'), winner.branch);
  assert.deepEqual(readFileSync(session.journal.path), winningBytes);
  assert.equal(session.journal.records.has('rewind:outer-different'), false);

  const same = { operationId: 'same-id', pointId: point.pointId, expectedHead: winner.branch };
  seq = session.journal.seq;
  reenter = () => { winner = session.rewind(same); };
  const outer = session.rewind(same);
  assert.deepEqual(outer, { ...winner, created: false });
  assert.equal(session.journal.seq, seq + 1, 'same-id race commits only the inner receipt');
  assert.deepEqual(session.journal.records.get('current'), winner.branch);

  const conflict = { operationId: 'conflicting-id', pointId: point.pointId, expectedHead: outer.branch };
  seq = session.journal.seq;
  reenter = () => {
    winner = session.rewind({ ...conflict, pointId: earlier.pointId });
    winningBytes = readFileSync(session.journal.path);
  };
  assert.throws(() => session.rewind(conflict), code('rewind-id-conflict'));
  assert.equal(session.journal.seq, seq + 1);
  assert.deepEqual(readFileSync(session.journal.path), winningBytes);
  assert.deepEqual(session.journal.records.get('current'), winner.branch);

  const replayWinner = { operationId: 'during-replay', pointId: point.pointId, expectedHead: winner.branch };
  seq = session.journal.seq;
  reenter = () => { winner = session.rewind(replayWinner); };
  assert.deepEqual(session.rewind(originalRequest), { ...original, created: false });
  assert.equal(session.journal.seq, seq + 1);
  assert.deepEqual(session.journal.records.get('current'), winner.branch, 'receipt replay preserves the callback winner');
  assert.equal(answers.requests.length, modelCalls, 'all rewind callback races remain dispatch-free');

  let accepted: Promise<Submission> | undefined;
  const submissionRace = { operationId: 'after-submit', pointId: point.pointId, expectedHead: winner.branch };
  reenter = () => {
    accepted = session.submit('winner-input', 'winner-input', { branchId: submissionRace.expectedHead.branchId });
    winningBytes = readFileSync(session.journal.path);
  };
  assert.throws(() => session.rewind(submissionRace), code('stale-branch'));
  assert.deepEqual(readFileSync(session.journal.path), winningBytes, 'outer refusal adds nothing after synchronous admission');
  assert.equal(session.journal.records.has('rewind:after-submit'), false);
  assert.ok(accepted !== undefined);
  const submission = await bounded(accepted);
  await bounded(pending.started.promise);
  assert.equal(submission.signal.aborted, false);
  pending.release();
  assert.equal((await bounded(submission.wait())).status, 'completed');
  await bounded(session.whenIdle());
  assert.equal(pending.calls, 1);

  const idle = session.safePoints().branch;
  assert.ok(idle !== null);
  let closing: Promise<void> | undefined;
  reenter = () => { closing = session.close(); };
  unchanged(session, () => assert.throws(() => session.rewind({
    operationId: 'after-close', pointId: point.pointId, expectedHead: idle,
  }), code('rewind-busy')));
  assert.ok(closing !== undefined);
  await bounded(closing);
});
