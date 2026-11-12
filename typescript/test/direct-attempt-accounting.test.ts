/** Direct workflow business rejection preserves protocol success, without a cache. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ModelEvent, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';

type Server = ReturnType<typeof createAgentServer>;
function workspace(t: TestContext, protocol: ProviderProtocol, advance: (progress: { saved: Record<string, unknown> }, ctx: WorkflowContext) => Promise<void>) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-direct-accounting-'));
  const sessionId = randomUUID();
  let executions = 0;
  const work = defineTool({ name: 'work', description: 'Work.', replay: 'safe', parameters: { type: 'object' }, execute: () => { executions += 1; return 'wrong'; } });
  const channel = defineWorkflowChannel({ name: 'direct', version: '1', initial: content => content, advance,
    execute: { configurations: { direct: { model: 'prov/text', instructions: 'Answer.', tools: ['work'] } } },
  });
  const servers: Server[] = [];
  const open = (next = protocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [work], authorize: () => true, resolveCredential: () => 'secret', protocol: next }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'direct', sessionId, principal: PRINCIPAL }) as Session };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, executions: () => executions };
}
function rows(session: Session) {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { changes: { id: string; value: { status?: string; requests?: Record<string, unknown> } }[] });
}
function attempts(session: Session) {
  return [...session.journal.records].filter(([id]) => id.startsWith('attempt:')).map(([, value]) => value);
}
const metering = { usage: { input: 7, output: 2 }, finalFields: ['input', 'output'] } satisfies Pick<ModelResult, 'usage' | 'finalFields'>;
const toolCalls = [{ id: 'provider_work', name: 'work', arguments: '{}' }];
for (const [label, result, code] of [
  ['length', { text: 'invalid', stop: 'length' }, 'truncated-output'],
  ['tools', { text: 'invalid', stop: 'tools', toolCalls }, 'unexpected-tool-call'],
  ['stop with tool calls', { text: 'invalid', stop: 'stop', toolCalls }, 'unexpected-tool-call'],
] satisfies [string, ModelResult, string][]) {
  test(`direct ${label} retains succeeded attempt and cold usage without caching business text`, async t => {
    let calls = 0;
    const protocol: ProviderProtocol = { async *stream(request) { calls += 1; assert.equal(request.payload.tools, undefined); yield { type: 'usage', ...metering }; yield { type: 'result', ...result }; } };
    const space = workspace(t, protocol, async (_progress, ctx) => { await ctx.request('stable', 'direct'); });
    assert.deepEqual(await (await space.session.submit('r1', 'task')).wait(), { status: 'failed', code });
    await space.session.whenIdle();
    const recorded = attempts(space.session);
    assert.equal(recorded.length, 1);
    assert.partialDeepStrictEqual(recorded[0], { number: 1, status: 'succeeded', text: 'invalid', stop: result.stop, ...metering });
    const [id, value] = [...space.session.journal.records].find(([id]) => id.startsWith('attempt:'))!;
    const attempt = value as { responseRef: string; blocks: unknown };
    assert.equal(id, `attempt:${attempt.responseRef}:1`);
    const requestVersions = space.session.journal.versions(`request:${attempt.responseRef}`);
    const { result: adopted, ...metadata } = requestVersions.at(-1)!.value as Record<string, unknown>;
    assert.deepEqual(metadata, requestVersions[0].value);
    assert.deepEqual(adopted, { text: 'invalid', blocks: [{ type: 'text', text: 'invalid' }], stop: result.stop });
    assert.deepEqual(attempt.blocks, [{ type: 'text', text: 'invalid' }]);
    assert.equal(requestVersions.at(-1)!.commitSeq, space.session.journal.versions(id).at(-1)!.commitSeq);
    assert.ok(rows(space.session).every(row => row.changes.every(change => change.value.requests?.stable === undefined)));
    assert.equal(space.session.workflow!.record().requests.stable, undefined);
    assert.equal(space.executions(), 0);
    const usage = space.session.usage({ requestId: 'r1' });
    assert.equal(usage.totals.attempts, 1);
    assert.equal(usage.totals.tokens.total, 9);
    assert.equal(usage.totals.tokens.input.finalAttempts, 1);
    assert.equal(usage.totals.tokens.output.finalAttempts, 1);
    await space.server.close();
    let coldCalls = 0;
    const cold = space.open({ async *stream(): AsyncGenerator<ModelEvent> { coldCalls += 1; throw new Error('cold read dispatched'); } });
    assert.deepEqual(cold.session.usage({ requestId: 'r1' }), usage);
    assert.deepEqual(attempts(cold.session), recorded);
    assert.equal(cold.session.view().status, 'failed');
    assert.equal(coldCalls, 0);
    assert.equal(calls, 1);
  });
}

test('valid direct sample retains atomic succeeded attempt and stable-key cache', async t => {
  let calls = 0;
  const space = workspace(t, { async *stream() { calls += 1; yield { type: 'result', text: 'accepted', stop: 'stop', ...metering }; } }, async (_progress, ctx) => {
    assert.equal(await ctx.request('stable', 'direct'), 'accepted');
    assert.equal(await ctx.request('stable', 'direct'), 'accepted');
    ctx.finish('done');
  });
  assert.deepEqual(await (await space.session.submit('r1', 'task')).wait(), { status: 'completed', output: 'done' });
  const successRows = rows(space.session).filter(row => row.changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded'));
  assert.equal(successRows.length, 1);
  assert.equal(successRows[0].changes.filter(change => change.id.startsWith('attempt:')).length, 1);
  assert.equal(successRows[0].changes.filter(change => change.value.requests?.stable !== undefined).length, 1);
  assert.equal(calls, 1);
  assert.equal(space.session.usage().totals.tokens.total, 9);
});

test('legal large invalid result adopts protocol success but never caches business text', async t => {
  let calls = 0;
  const text = 'x'.repeat(1024 * 1024);
  const space = workspace(t, { async *stream() { calls += 1; yield { type: 'result', text, stop: 'length', ...metering }; } }, async (_progress, ctx) => { await ctx.request('stable', 'direct'); });
  assert.deepEqual(await (await space.session.submit('r1', 'task')).wait(), { status: 'failed', code: 'truncated-output' });
  const [id, value] = [...space.session.journal.records].find(([id]) => id.startsWith('attempt:'))!;
  const attempt = value as { text: string; blocks: unknown; stop: string; responseRef: string; status: string };
  assert.equal(attempt.status, 'succeeded');
  assert.equal(attempt.text, text);
  const request = space.session.journal.versions(`request:${attempt.responseRef}`).at(-1)!;
  assert.deepEqual((request.value as { result: unknown }).result, { text, blocks: [{ type: 'text', text }], stop: 'length' });
  assert.deepEqual(attempt.blocks, [{ type: 'text', text }]);
  assert.equal(id, `attempt:${attempt.responseRef}:1`);
  assert.equal(request.commitSeq, space.session.journal.versions(id).at(-1)!.commitSeq);
  assert.equal(space.session.workflow!.record().requests.stable, undefined);
  assert.equal(space.executions(), 0);
  const snapshot = space.session.journal.snapshot();
  await space.server.close();
  let coldCalls = 0;
  const cold = space.open({ async *stream(): AsyncGenerator<ModelEvent> { coldCalls += 1; throw new Error('cold read dispatched'); } });
  assert.deepEqual(cold.session.journal.snapshot(), snapshot);
  assert.deepEqual(await (await cold.session.submit('r1', 'ignored')).wait(), { status: 'failed', code: 'truncated-output' });
  assert.equal(coldCalls, 0);
  assert.equal(calls, 1);
});

test('invalid result released after its original invocation closes cannot write late success', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const phaseTwo = Promise.withResolvers<void>();
  const finish = Promise.withResolvers<void>();
  t.after(() => { release.resolve(); finish.resolve(); });
  let oldSample: Promise<string> | undefined;
  const space = workspace(t, { async *stream() { entered.resolve(); await release.promise; yield { type: 'result', text: 'late invalid', stop: 'length', ...metering }; } }, async (progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      oldSample = ctx.request('stable', 'direct');
      void oldSample.catch(() => undefined);
      await entered.promise;
      ctx.save({ phase: 1 });
    } else {
      phaseTwo.resolve();
      await finish.promise;
      ctx.finish('done');
    }
  });
  const submission = await space.session.submit('r1', 'task');
  await phaseTwo.promise;
  const before = readFileSync(space.session.journal.path, 'utf8');
  release.resolve();
  await Promise.allSettled([oldSample!]);
  await new Promise<void>(resolve => setImmediate(resolve));
  assert.equal(readFileSync(space.session.journal.path, 'utf8'), before);
  assert.ok(!rows(space.session).some(row => row.changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded')));
  assert.equal(space.session.workflow!.record().requests.stable, undefined);
  finish.resolve();
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
});
