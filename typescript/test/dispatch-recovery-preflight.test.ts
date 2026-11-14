/** Recovery preflight must cover the checkpoint and working-child records recover() closes in the same line. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import { ServiceError } from '../src/errors/serviceError.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const ARGUMENTS = JSON.stringify({ query: 'q'.repeat(338) });
const END_ARGUMENTS = JSON.stringify({ answer: 'ok' });
const MATERIAL = 'm'.repeat(8_000);

type CallView = { name?: string; status?: string; error?: { code?: string }; sources?: unknown };

function arm(tool: ToolDefinition, server: AgentServer, source: string): void {
  for (const holder of [tool, server.registry.get('echo')]) {
    if (holder === undefined) continue;
    const live = holder.sources as string[];
    live.splice(0, live.length, source);
  }
}

function callsOf(session: Session): CallView[] {
  const found: CallView[] = [];
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('call:') || typeof value !== 'object' || value === null) continue;
    found.push(value as CallView);
  }
  return found;
}

function journalStats(session: Session): { maxLine: number; runningSources: number } {
  const text = readFileSync(session.journal.path, 'utf8').trimEnd();
  if (text === '') return { maxLine: 0, runningSources: 0 };
  let maxLine = 0;
  let runningSources = 0;
  for (const line of text.split('\n')) {
    const bytes = Buffer.byteLength(line, 'utf8') + 1;
    if (bytes > maxLine) maxLine = bytes;
    const row = JSON.parse(line) as { changes: { id: string; value: { status?: string; sources?: unknown } }[] };
    for (const change of row.changes) {
      if (!change.id.startsWith('call:') || change.value.status !== 'running' || !Array.isArray(change.value.sources)) continue;
      if (Buffer.byteLength(JSON.stringify(change.value.sources), 'utf8') <= 1000) continue;
      runningSources += 1;
    }
  }
  return { maxLine, runningSources };
}

function echoTool(started: PromiseWithResolvers<void>, release: Promise<void>, mode: 'finish' | 'crash', executed: { n: number }): ToolDefinition {
  return defineTool({
    name: 'echo',
    description: 'Echo.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    sources: ['seed'],
    execute: async () => {
      executed.n += 1;
      started.resolve();
      if (mode === 'crash') await release;
      return { ok: true };
    },
  });
}

function assertNotStuck(session: Session, recoverError: string | undefined): void {
  assert.equal(recoverError, undefined);
  assert.equal(callsOf(session).some(call => call.status === 'running'), false);
  assert.ok(journalStats(session).maxLine <= MAX_RECORD_BYTES);
}

test('workflow checkpoint state shares the recovery line: a fitting pair still runs', async t => {
  const seen = await workflowTrial(t, 20_000, 1_000_000, 'finish');
  assert.equal(seen.executed, 1);
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.calls.some(call => call.name === 'echo' && call.status === 'succeeded'), true);
  assert.ok(seen.maxLine <= MAX_RECORD_BYTES);
});

test('workflow checkpoint state shares the recovery line: overflow is refused before running', async t => {
  const seen = await workflowTrial(t, 400_000, 700_000, 'finish');
  assert.equal(seen.executed, 0);
  assert.equal(seen.runningSources, 0);
  const echo = seen.calls.find(call => call.name === 'echo');
  assert.equal(echo?.status, 'not-executed');
  assert.equal(echo?.error?.code, 'record-too-large');
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
});

test('workflow crash below the checkpoint line still pairs result-unknown', async t => {
  const seen = await workflowTrial(t, 20_000, 1_000_000, 'crash');
  assert.equal(seen.executed, 1);
  assertNotStuck(seen.session, seen.recoverError);
  const echo = seen.calls.find(call => call.name === 'echo');
  assert.equal(echo?.status, 'failed');
  assert.equal(echo?.error?.code, 'result-unknown');
});

test('a working child shares the interactive recovery line: a fitting source still runs', async t => {
  const seen = await childTrial(t, 1_030_000, 'finish');
  assert.equal(seen.executed, 1);
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.calls.some(call => call.name === 'echo' && call.status === 'succeeded'), true);
  assert.ok(seen.maxLine <= MAX_RECORD_BYTES);
});

test('a working child shares the interactive recovery line: overflow leaves no running call', async t => {
  const seen = await childTrial(t, 1_040_000, 'finish');
  assert.equal(seen.executed, 0);
  assert.equal(seen.runningSources, 0);
  const echo = seen.calls.find(call => call.name === 'echo');
  assert.equal(echo?.status, 'not-executed');
  assert.equal(echo?.error?.code, 'record-too-large');
  assert.equal(seen.recoverError, undefined);
  assert.equal(seen.calls.some(call => call.status === 'running'), false);
});

test('a working child below the line still pairs after a crash', async t => {
  const seen = await childTrial(t, 1_030_000, 'crash');
  assert.equal(seen.executed, 1);
  assertNotStuck(seen.session, seen.recoverError);
  const echo = seen.calls.find(call => call.name === 'echo');
  assert.equal(echo?.status, 'failed');
  assert.equal(echo?.error?.code, 'result-unknown');
});

type Trial = {
  executed: number;
  calls: CallView[];
  recoverError?: string;
  runningSources: number;
  maxLine: number;
  session: Session;
};

async function workflowTrial(t: TestContext, stateBytes: number, sourceBytes: number, mode: 'finish' | 'crash'): Promise<Trial> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-budget-'));
  const servers: AgentServer[] = [];
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const executed = { n: 0 };
  t.after(async () => {
    release.resolve();
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const tool = echoTool(started, release.promise, mode, executed);
  const channel = defineWorkflowChannel({
    name: 'flow', version: '1',
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', tools: ['echo'], end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } },
    } },
    initial: content => content,
    advance: async (_progress, ctx) => {
      ctx.finish(await ctx.investigate('lookup', 'probe', 'find'));
    },
  });
  const protocol = stepsProtocol([
    { toolCalls: [{ id: 'c1', name: 'echo', arguments: ARGUMENTS }] },
    { toolCalls: [{ id: 'c2', name: 'end', arguments: END_ARGUMENTS }] },
  ]);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  arm(tool, server, 's'.repeat(sourceBytes));
  const submission = await session.submit('r1', 's'.repeat(stateBytes));
  if (mode === 'crash') {
    await Promise.race([started.promise, delay(5000).then(() => { throw new Error('workflow tool did not start'); })]);
    const sessionId = session.sessionId;
    await server.close();
    const reopened = createAgentServer({
      dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
      authorize: () => true, resolveCredential: () => 'secret', protocol: stepsProtocol([]),
    }) as AgentServer;
    servers.push(reopened);
    const again = reopened.openSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
    let recoverError: string | undefined;
    try {
      again.recover();
    } catch (error) {
      recoverError = error instanceof ServiceError ? error.code : String(error);
    }
    const stats = journalStats(again);
    return { executed: executed.n, calls: callsOf(again), recoverError, session: again, ...stats };
  }
  const outcome = await Promise.race([
    submission.wait(),
    delay(8000).then(() => { throw new Error('workflow did not finish'); }),
  ]);
  assert.equal((outcome as { status?: string }).status, 'completed');
  let recoverError: string | undefined;
  try {
    session.recover();
  } catch (error) {
    recoverError = error instanceof ServiceError ? error.code : String(error);
  }
  const stats = journalStats(session);
  return { executed: executed.n, calls: callsOf(session), recoverError, session, ...stats };
}

async function childTrial(t: TestContext, sourceBytes: number, mode: 'finish' | 'crash'): Promise<Trial> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-child-budget-'));
  const servers: AgentServer[] = [];
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const childStarted = Promise.withResolvers<void>();
  const executed = { n: 0 };
  t.after(async () => {
    release.resolve();
    for (const server of servers) await server.close().catch(() => undefined);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const tool = echoTool(started, release.promise, mode, executed);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['echo'],
    delegation: {
      maxGeneration: 1, maxChildren: 2,
      targets: { worker: { model: 'prov/text', instructions: 'Child.', tools: ['echo'], end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } },
    },
  });
  const protocol = new ParentChildProtocol(childStarted, release.promise);
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  arm(tool, server, 's'.repeat(sourceBytes));
  const submission = await session.submit('r1', 'hello');
  if (mode === 'finish') {
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      if (executed.n > 0) break;
      const echo = callsOf(session).find(call => call.name === 'echo' && call.status !== 'running');
      if (echo !== undefined) break;
      await delay(20);
    }
    release.resolve();
  }
  if (mode === 'crash') {
    await Promise.race([
      Promise.all([started.promise, childStarted.promise]),
      delay(5000).then(() => { throw new Error('child echo did not start'); }),
    ]);
    const sessionId = session.sessionId;
    await server.close();
    const reopened = createAgentServer({
      dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [tool],
      authorize: () => true, resolveCredential: () => 'secret', protocol: new ParentChildProtocol(Promise.withResolvers(), Promise.resolve()),
    }) as AgentServer;
    servers.push(reopened);
    const again = reopened.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
    let recoverError: string | undefined;
    try {
      again.recover();
    } catch (error) {
      recoverError = error instanceof ServiceError ? error.code : String(error);
    }
    const stats = journalStats(again);
    return { executed: executed.n, calls: callsOf(again), recoverError, session: again, ...stats };
  }
  await Promise.race([
    submission.wait(),
    delay(8000).then(() => { throw new Error('interactive did not finish'); }),
  ]);
  release.resolve();
  let recoverError: string | undefined;
  try {
    session.recover();
  } catch (error) {
    recoverError = error instanceof ServiceError ? error.code : String(error);
  }
  const stats = journalStats(session);
  return { executed: executed.n, calls: callsOf(session), recoverError, session, ...stats };
}

type Step = { text?: string; toolCalls?: { id: string; name: string; arguments: string }[] };

function stepsProtocol(steps: readonly Step[]): ProviderProtocol {
  const pending = [...steps];
  return { async *stream(): AsyncGenerator<ModelEvent> {
    const step = pending.shift() ?? { text: 'done' };
    const toolCalls = step.toolCalls;
    yield { type: 'result', text: step.text ?? '', stop: toolCalls === undefined ? 'stop' : 'tools', ...(toolCalls === undefined ? {} : { toolCalls }) };
  } };
}

/** Parent creates one child, then calls echo. The child parks inside its first sample. */
class ParentChildProtocol implements ProviderProtocol {
  private parentCalls = 0;

  constructor(
    private readonly childStarted: PromiseWithResolvers<void>,
    private readonly release: Promise<void>,
  ) {}

  async *stream(request: ModelRequest, signal: AbortSignal): AsyncGenerator<ModelEvent> {
    const text = request.payload.messages.map(message => message.content ?? '').join('\n');
    if (text.includes('Child.')) {
      this.childStarted.resolve();
      await this.release;
      if (signal.aborted) return;
      yield { type: 'result', text: 'child-done', stop: 'stop' };
      return;
    }
    this.parentCalls += 1;
    if (this.parentCalls === 2) await this.childStarted.promise;
    if (this.parentCalls === 1) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c0', name: 'conversation_create', arguments: JSON.stringify({ key: 'kid', target: 'worker', material: MATERIAL }) }] };
      return;
    }
    if (this.parentCalls === 2) {
      yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'echo', arguments: ARGUMENTS }] };
      return;
    }
    yield { type: 'result', text: 'done', stop: 'stop' };
  }
}
