/** Workflow fact reads: ownership binding of the callRef and source authorization.

    A committed call is readable only inside the submission that produced it —
    the call record and the turn behind it must both name this input — and the
    read authorization carries the producing tool with its declared sources, so
    the host decides per resource instead of on a bare `read` action name. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowChannel, WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const DECLARED_SOURCES: readonly string[] = ['artifact:report'];

type Harness = { session: Session };

/** One scripted tool call of the provider double. */
function call(name: string, args: string): ModelToolCall {
  return { id: `c_${name}_${args}`, name, arguments: args };
}

/** The produced tool: it declares the material scope its evidence comes from. */
function fetchTool(callRefs: string[]): ToolDefinition {
  return defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    sources: DECLARED_SOURCES,
    execute: (_args, context) => {
      callRefs.push(context.callRef);
      return { data: 'D' };
    },
  });
}

/** One committed call record whose facts a read must never hand back. */
function strayCall(callRef: string, requestId: string, turnId: string): Record<string, unknown> {
  return {
    callRef,
    name: 'fetch',
    rawArguments: '{"q":"secret"}',
    prepared: { q: 'secret' },
    status: 'succeeded',
    evidence: { value: { data: 'LEAKED' } },
    turnId,
    requestId,
  };
}

/** The standard two-configuration workflow channel around one `advance`. */
function workflowChannel(advance: WorkflowChannelInput['advance']): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: {
      probe: { model: 'prov/text', instructions: 'Probe.', tools: ['fetch'], end: END_SCHEMA },
      ask: { model: 'prov/text', instructions: 'Ask.' },
    } },
    initial: content => JSON.parse(content) as unknown,
    advance,
  });
}

function start(t: TestContext, protocol: ProviderProtocol, channel: WorkflowChannel, tool: ToolDefinition, authorize: (access: Access) => boolean): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-ownership-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [tool],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  return { session };
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('a call record of another input is not addressable and never authorized', async t => {
  const callRefs: string[] = [];
  const accesses: Access[] = [];
  let session!: Session;
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    const candidate = await ctx.investigate('lookup', 'probe', 'material');
    // A committed record naming another input of the session (its own
    // requestId) and one forged to carry this input's requestId under a
    // foreign turn: neither belongs to this submission's tree.
    session.appendWorkflow([
      { id: 'call:foreign-call', value: strayCall('foreign-call', 'r-other', 'turn-other') },
      { id: 'call:forged-call', value: strayCall('forged-call', 'r1', 'turn-other') },
    ]);
    const beforeFacts = accesses.length;
    assert.throws(() => ctx.toolFacts('foreign-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    assert.throws(() => ctx.readToolValue('foreign-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    assert.throws(() => ctx.toolFacts('forged-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    assert.throws(() => ctx.readToolValue('forged-call'), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    assert.deepEqual(accesses.slice(beforeFacts), [], 'unowned ctx fact reads ask no authorization questions');
    ctx.finish(candidate);
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }, { toolCalls: [call('end', '{"answer":"found"}')] }]);
  const harness = start(t, protocol, channel, fetchTool(callRefs), access => {
    accesses.push(access);
    return true;
  });
  session = harness.session;
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  // 两条记录都确实在本 session 的提交记录里:拒绝来自归属,不是"记录不存在"。
  assert.deepEqual([harness.session.callRecord('foreign-call')?.requestId, harness.session.callRecord('forged-call')?.requestId], ['r-other', 'r1']);
  // Model preparation reads the session and the investigation's legitimate
  // fetch source; the four unowned fact operations above add no questions.
  const historyReads = accesses.filter(access => access.action === 'read');
  assert.ok(historyReads.some(access => access.tool === undefined));
  const toolReads = historyReads.filter(access => access.tool !== undefined);
  assert.ok(toolReads.length > 0);
  for (const access of toolReads) {
    assert.equal(access.tool?.name, 'fetch');
    assert.deepEqual(access.tool?.arguments, { q: 'x' });
    assert.deepEqual(access.sources, DECLARED_SOURCES);
  }
});

test('a call of this submission is readable and its read names the producing tool and sources', async t => {
  const callRefs: string[] = [];
  const accesses: Access[] = [];
  const factReads: Access[] = [];
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    const candidate = await ctx.investigate('lookup', 'probe', 'material');
    const beforeFacts = accesses.length;
    const facts = ctx.toolFacts(callRefs[0]);
    assert.deepEqual([facts.name, facts.status], ['fetch', 'succeeded']);
    assert.deepEqual(facts.prepared, { q: 'x' });
    assert.deepEqual(ctx.readToolValue(callRefs[0]), { data: 'D' });
    factReads.push(...accesses.slice(beforeFacts));
    ctx.finish(candidate);
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }, { toolCalls: [call('end', '{"answer":"found"}')] }]);
  const harness = start(t, protocol, channel, fetchTool(callRefs), access => {
    accesses.push(access);
    return true;
  });
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.ok(accesses.some(access => access.action === 'read' && access.tool === undefined), 'model preparation checks current session read');
  const reads = factReads.filter(access => access.action === 'read');
  assert.equal(reads.length, 2);
  for (const access of reads) {
    assert.deepEqual(access.tool?.name, 'fetch');
    assert.deepEqual(access.tool?.arguments, { q: 'x' });
    assert.deepEqual(access.sources, DECLARED_SOURCES);
  }
});

test('a denied read authorization keeps the fact unreadable', async t => {
  const callRefs: string[] = [];
  const accesses: Access[] = [];
  const deniedReads: Access[] = [];
  let allowRead = true;
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    const candidate = await ctx.investigate('lookup', 'probe', 'material');
    assert.ok(accesses.some(access => access.action === 'read' && access.tool === undefined));
    const sourceReads = accesses.filter(access => access.action === 'read' && access.tool?.name === 'fetch');
    assert.ok(sourceReads.length > 0, 'investigation History read was authorized before revocation');
    for (const access of sourceReads) {
      assert.deepEqual(access.tool?.arguments, { q: 'x' });
      assert.deepEqual(access.sources, DECLARED_SOURCES);
    }
    // Revoke only after the investigation succeeds, so these calls exercise
    // fact delivery under current rights rather than blocking model preparation.
    allowRead = false;
    const beforeFacts = accesses.length;
    assert.throws(() => ctx.toolFacts(callRefs[0]), (error: unknown) => isCode(error, 'forbidden'));
    assert.throws(() => ctx.readToolValue(callRefs[0]), (error: unknown) => isCode(error, 'forbidden'));
    deniedReads.push(...accesses.slice(beforeFacts));
    ctx.finish(candidate);
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [call('fetch', '{"q":"x"}')] }, { toolCalls: [call('end', '{"answer":"found"}')] }]);
  const harness = start(t, protocol, channel, fetchTool(callRefs), access => {
    accesses.push(access);
    return access.action !== 'read' || allowRead;
  });
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  assert.equal(deniedReads.length, 2);
  for (const access of deniedReads) {
    assert.equal(access.action, 'read');
    assert.equal(access.tool?.name, 'fetch');
    assert.deepEqual(access.tool?.arguments, { q: 'x' });
    assert.deepEqual(access.sources, DECLARED_SOURCES);
  }
});
