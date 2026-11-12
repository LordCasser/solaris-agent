/** Workflow fact reads: ownership spans the submission's whole delegation tree.

    A workflow handle addresses the committed facts of its own investigations
    *and* of the children those investigations supervised. A child's call names
    the child's own requestId and the child's own turn, so recognizing it takes
    the committed parent links rather than one turn match: the chain must root
    at an investigation this submission committed. A child of another submission
    — however well-formed, and whatever callRef the caller knows — stays
    unaddressable and raises no authorization question. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { DelegationInput } from '../src/definitions/delegation.js';
import type { WorkflowChannel, WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { ToolDefinition } from '../src/definitions/tool.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { Access, Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const END_SCHEMA = { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] };
const FETCH_SCHEMA = { type: 'object', properties: { q: { type: 'string' } }, required: ['q'] };
const DECLARED_SOURCES: readonly string[] = ['artifact:report'];

/** The investigation configuration's system-prefix marker. */
const SCOUT_MARKER = 'Scout broadly.';
/** The first delegation target's system-prefix marker. */
const DIG_MARKER = 'Dig narrowly.';
/** The second delegation target's system-prefix marker: a grandchild lane. */
const SIFT_MARKER = 'Sift thoroughly.';

/** One generation: the investigation creates children, they cannot recurse. */
const SHALLOW: DelegationInput = {
  maxGeneration: 1,
  maxChildren: 2,
  targets: { dig: { model: 'prov/text', instructions: DIG_MARKER, end: END_SCHEMA, tools: ['fetch'] } },
};

/** Two generations: a child may delegate once more, so a grandchild exists. */
const DEEP: DelegationInput = {
  maxGeneration: 2,
  maxChildren: 2,
  targets: {
    dig: { model: 'prov/text', instructions: DIG_MARKER, end: END_SCHEMA, tools: ['fetch'] },
    sift: { model: 'prov/text', instructions: SIFT_MARKER, end: END_SCHEMA, tools: ['fetch'] },
  },
};

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

/** One dispatched tool call of the producing tool, with its own query. */
type Executed = { callRef: string; q: string };

/** One scripted tool call of the provider double. */
function call(name: string, args: string): ModelToolCall {
  return { id: `c_${name}_${args}`, name, arguments: args };
}

/** One tool-call result event carrying exactly one call. */
function toolResult(name: string, args: string): ModelEvent {
  return { type: 'result', text: '', stop: 'tools', toolCalls: [call(name, args)] };
}

/** One conversation_create call with its stable key, target and material. */
function createCall(key: string, target: string): ModelEvent {
  return toolResult('conversation_create', JSON.stringify({ key, target, material: 'find it' }));
}

/** The produced tool: it declares the material scope its evidence comes from. */
function fetchTool(executed: Executed[]): ToolDefinition {
  return defineTool({
    name: 'fetch',
    description: 'Fetch material.',
    parameters: FETCH_SCHEMA,
    sources: DECLARED_SOURCES,
    execute: (args, context) => {
      executed.push({ callRef: context.callRef, q: (args as { q: string }).q });
      return { data: 'D' };
    },
  });
}

/** The callRef one query produced; lanes run concurrently, so index order is not stable. */
function refOf(executed: readonly Executed[], q: string): string {
  const found = executed.find(entry => entry.q === q);
  assert.ok(found !== undefined, `no dispatched call for ${q}`);
  return found.callRef;
}

/** One conversation's fixed sequence of model results. */
function lane(...results: readonly ModelEvent[]): (request: ModelRequest) => AsyncIterable<ModelEvent> {
  const pending = [...results];
  return () => (async function *play(): AsyncGenerator<ModelEvent> {
    const next = pending.shift();
    assert.ok(next !== undefined, 'unexpected model request on a spent lane');
    yield next;
  })();
}

/** Protocol double routing each stream to a lane by its system-prefix marker. */
class Routed implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];

  constructor(private readonly lanes: ReadonlyMap<string, (request: ModelRequest) => AsyncIterable<ModelEvent>>) {}

  stream(request: ModelRequest): AsyncIterable<ModelEvent> {
    this.requests.push(request);
    const prefix = request.payload.messages[0]?.content ?? '';
    for (const [marker, play] of this.lanes) {
      if (prefix.includes(marker)) return play(request);
    }
    throw new Error(`unknown conversation lane: ${prefix.slice(0, 40)}`);
  }
}

/** A delegating workflow channel: one investigation configuration, frozen targets. */
function workflowChannel(advance: WorkflowChannelInput['advance'], delegation: DelegationInput): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: SCOUT_MARKER, tools: ['fetch'], end: END_SCHEMA } } },
    initial: content => JSON.parse(content) as unknown,
    advance,
    delegation,
  });
}

type Harness = { session: Session };

function start(t: TestContext, protocol: ProviderProtocol, channel: WorkflowChannel, tool: ToolDefinition, authorize: (access: Access) => boolean): Harness {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-delegation-tree-'));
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

/** Every committed revision of the child records of one journal, oldest first. */
function childRecords(session: Session): Record<string, unknown>[] {
  const text = readFileSync(session.journal.path, 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith('conversation:child:')).map(change => change.value);
}

/** The latest committed value of one child record, keyed by its journal id. */
function latestChild(session: Session, key: string): Record<string, unknown> {
  const text = readFileSync(session.journal.path, 'utf8');
  const lines = text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const values = lines.flatMap(line => line.changes).filter(change => change.id === key).map(change => change.value);
  const last = values.at(-1);
  assert.ok(last !== undefined, `no committed record for ${key}`);
  return last;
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

/** One committed child record naming its parent conversation by journal key. */
function strayChild(key: string, requestId: string, turnId: string, parentKey: string): Record<string, unknown> {
  return {
    conversationId: `conv-${key}`,
    key,
    turnId,
    target: 'dig',
    generation: 1,
    status: 'completed',
    delegationKey: key,
    material: 'material',
    requestId,
    parent: { conversationKey: parentKey, conversationId: `parent-${key}`, turnId: 'turn-parent' },
  };
}

test('a call of a delegated child is readable from the parent workflow handle', async t => {
  const executed: Executed[] = [];
  const accesses: Access[] = [];
  let factAccesses: Access[] = [];
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    const candidate = await ctx.investigate('k', 'probe', 'material');
    const factAccessStart = accesses.length;
    // 调查自己那一轮的调用:归属判据不变。
    const own = ctx.toolFacts(refOf(executed, 'inv'));
    assert.deepEqual([own.name, own.status, own.prepared], ['fetch', 'succeeded', { q: 'inv' }]);
    // 委派 child 用仅 target 声明过的工具产出的事实:它属于本 submission 的树。
    const child = ctx.toolFacts(refOf(executed, 'kid'));
    assert.deepEqual([child.name, child.status, child.prepared], ['fetch', 'succeeded', { q: 'kid' }]);
    assert.deepEqual(ctx.readToolValue(refOf(executed, 'kid')), { data: 'D' });
    factAccesses = accesses.slice(factAccessStart);
    ctx.finish(candidate);
  }, SHALLOW);
  const investigation = lane(toolResult('fetch', '{"q":"inv"}'), createCall('c', 'dig'), toolResult('end', '{"answer":"found"}'));
  const child = lane(toolResult('fetch', '{"q":"kid"}'), toolResult('end', '{"answer":"dug"}'));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const harness = start(t, protocol, channel, fetchTool(executed), access => {
    accesses.push(access);
    return true;
  });
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  // 三处读取都真的发生了:归属成立,授权带产出工具与它声明的来源。
  const reads = factAccesses.filter(access => access.action === 'read');
  assert.equal(reads.length, 3);
  assert.deepEqual(reads.map(access => access.tool?.arguments), [{ q: 'inv' }, { q: 'kid' }, { q: 'kid' }]);
  for (const access of reads) {
    assert.deepEqual(access.tool?.name, 'fetch');
    assert.deepEqual(access.sources, DECLARED_SOURCES);
  }
  // child 记录本身在树内:父级指向本输入提交的调查,并携带本输入的 requestId。
  const key = childRecords(harness.session)[0].key as string;
  const record = latestChild(harness.session, key);
  assert.equal(record.requestId, 'r1');
  assert.equal(record.status, 'completed');
  assert.deepEqual((record.parent as Record<string, unknown>).conversationKey, 'conversation:investigation:k');
});

test('a grandchild call is readable through the same committed parent chain', async t => {
  const executed: Executed[] = [];
  const accesses: Access[] = [];
  let factAccesses: Access[] = [];
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    const candidate = await ctx.investigate('k', 'probe', 'material');
    const factAccessStart = accesses.length;
    // 第 2 代:父级链经过委派 child 才到调查,判据按链根说话而不是按代数。
    const grandchild = ctx.toolFacts(refOf(executed, 'deep'));
    assert.deepEqual([grandchild.name, grandchild.status, grandchild.prepared], ['fetch', 'succeeded', { q: 'deep' }]);
    assert.deepEqual(ctx.readToolValue(refOf(executed, 'deep')), { data: 'D' });
    factAccesses = accesses.slice(factAccessStart);
    ctx.finish(candidate);
  }, DEEP);
  const investigation = lane(createCall('c', 'dig'), toolResult('end', '{"answer":"found"}'));
  const child = lane(toolResult('fetch', '{"q":"mid"}'), createCall('g', 'sift'), toolResult('end', '{"answer":"dug"}'));
  const grandchild = lane(toolResult('fetch', '{"q":"deep"}'), toolResult('end', '{"answer":"sifted"}'));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child], [SIFT_MARKER, grandchild]]));
  const harness = start(t, protocol, channel, fetchTool(executed), access => {
    accesses.push(access);
    return true;
  });
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  const reads = factAccesses.filter(access => access.action === 'read');
  assert.equal(reads.length, 2);
  for (const access of reads) {
    assert.deepEqual([access.tool?.name, access.tool?.arguments], ['fetch', { q: 'deep' }]);
    assert.deepEqual(access.sources, DECLARED_SOURCES);
  }
  // 两代 child 记录都在本输入名下,孙级以子级 conversation 为父。
  const records = childRecords(harness.session);
  const digKey = records.find(record => record.target === 'dig')?.key as string;
  const sift = records.find(record => record.target === 'sift') as Record<string, unknown>;
  assert.deepEqual([sift.requestId, sift.generation], ['r1', 2]);
  assert.deepEqual((sift.parent as Record<string, unknown>).conversationKey, digKey);
});

test('a child created by another submission is not addressable and never authorized', async t => {
  const executed: Executed[] = [];
  const accesses: Access[] = [];
  let factAccesses: Access[] = [];
  let session!: Session;
  const channel = workflowChannel(async (_progress: WorkflowProgress, ctx: WorkflowContext) => {
    await ctx.investigate('k', 'probe', 'material');
    const factAccessStart = accesses.length;
    session.appendWorkflow([
      // 他人输入创建的 child:记录与调用都点名别的输入,或调用借本输入的
      // requestId 却挂在他人输入的 child turn 上。
      { id: 'conversation:child:turn-foreign:foreign', value: strayChild('conversation:child:turn-foreign:foreign', 'r-other', 'turn-foreign', 'conversation:investigation:k') },
      { id: 'call:foreign-child-call', value: strayCall('foreign-child-call', 'r-other', 'turn-foreign') },
      { id: 'call:foreign-turn-call', value: strayCall('foreign-turn-call', 'r1', 'turn-foreign') },
      // 自称本输入的 child,但父级指向本输入从未提交的调查:链根不在本树。
      { id: 'conversation:child:turn-detached:detached', value: strayChild('conversation:child:turn-detached:detached', 'r1', 'turn-detached', 'conversation:investigation:never-committed') },
      { id: 'call:detached-call', value: strayCall('detached-call', 'r1', 'turn-detached') },
      // 互指的两条 child 记录:链无根且成环,不得当作本树的后代。
      { id: 'conversation:child:turn-loop-a:a', value: strayChild('conversation:child:turn-loop-a:a', 'r1', 'turn-loop-a', 'conversation:child:turn-loop-b:b') },
      { id: 'conversation:child:turn-loop-b:b', value: strayChild('conversation:child:turn-loop-b:b', 'r1', 'turn-loop-b', 'conversation:child:turn-loop-a:a') },
      { id: 'call:loop-call', value: strayCall('loop-call', 'r1', 'turn-loop-a') },
    ]);
    for (const callRef of ['foreign-child-call', 'foreign-turn-call', 'detached-call', 'loop-call']) {
      assert.throws(() => ctx.toolFacts(callRef), (error: unknown) => isCode(error, 'invalid-workflow-call'));
      assert.throws(() => ctx.readToolValue(callRef), (error: unknown) => isCode(error, 'invalid-workflow-call'));
    }
    factAccesses = accesses.slice(factAccessStart);
    ctx.finish({ answer: 'found' });
  }, SHALLOW);
  const investigation = lane(createCall('c', 'dig'), toolResult('end', '{"answer":"found"}'));
  const child = lane(toolResult('end', '{"answer":"dug"}'));
  const protocol = new Routed(new Map([[SCOUT_MARKER, investigation], [DIG_MARKER, child]]));
  const harness = start(t, protocol, channel, fetchTool(executed), access => {
    accesses.push(access);
    return true;
  });
  session = harness.session;
  assert.deepEqual(await (await harness.session.submit('r1', '{}')).wait(), { status: 'completed', output: { answer: 'found' } });
  // 四条记录都确实在本 session 的提交记录里:拒绝来自归属,不是"记录不存在"。
  const requestIds = ['foreign-child-call', 'foreign-turn-call', 'detached-call', 'loop-call'].map(ref => harness.session.callRecord(ref)?.requestId);
  assert.deepEqual(requestIds, ['r-other', 'r1', 'r1', 'r1']);
  // 归属不成立时连授权问题都不提出：这八次同步 facts API 调用没有 read 问询。
  assert.deepEqual(factAccesses.filter(access => access.action === 'read'), []);
});