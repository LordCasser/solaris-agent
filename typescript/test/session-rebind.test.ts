/** Implementation fingerprint and explicit rebind (session-service C item).

    Mirrors python/tests/test_session_rebind.py scenario by scenario.
    Everything drives the real public entries: `createSession` records the
    creation-time binding in the initial batch; `view()` projects
    `implementation:{boundHash, availableHash, compatible}` for every bound
    session; the hash covers only the channel's own declared execution
    surface, so an unrelated channel's change never breaks another session.
    Recovery refuses to resume work recorded under a drifted binding
    (settlement first, queries and generic cancel untouched), and
    `AgentServer.rebindSession` is the explicit acceptance entry: configure
    permission, `{expectedHead, implementationHash}` confirmations answered
    with 409 on mismatch, the same quiescence criterion delete reads,
    interactive-only, append-only binding records that leave every input,
    message, frozen request and branch head untouched while later inputs run
    under the new binding. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { ListToolsRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import { InMemoryTransport } from '@modelcontextprotocol/sdk/inMemory.js';
import type { Transport } from '@modelcontextprotocol/sdk/shared/transport.js';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineMcpTools, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import { mcpRuntime } from '../src/core/tool/mcp.js';
import type { McpDeclaredSource } from '../src/core/tool/mcp.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const OUTDATED = '0'.repeat(64);
const HOUR_MS = 3_600_000;

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

/** Host decision state shared by the authorize double and the assertions. */
type DecisionState = { decisions: Map<string, boolean | null>; actions: string[] };

function makeState(): DecisionState {
  return { decisions: new Map(), actions: [] };
}

function authorizeOf(state: DecisionState): Authorize {
  return access => {
    state.actions.push(access.action);
    // A stored null is an unavailable decision, not a missing one.
    const stored = state.decisions.get(access.action);
    return stored === undefined ? true : stored;
  };
}

function genChannel(name = 'gen', instructions = 'Answer.'): Channel {
  return defineGenerationChannel({
    name,
    version: '1',
    model: 'prov/text',
    instructions,
    readOutput: text => ({ text: text.toUpperCase() }),
  });
}

function chatChannel(instructions = 'Chat briefly.'): Channel {
  return defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions });
}

/** The shared workflow execute block of the non-interactive kinds. */
function executeBlock(): { configurations: { main: { model: string; instructions: string; end: Record<string, unknown> } } } {
  return { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', end: { type: 'object' } } } };
}

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-session-rebind-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function makeServer(dataDir: string, protocol: ProviderProtocol, state: DecisionState, channels: readonly Channel[]): AgentServer {
  return createAgentServer({
    dataDir,
    channels,
    providers: [PROVIDER],
    authorize: authorizeOf(state),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function pathOf(dataDir: string, sessionId: string, channel = 'chat'): string {
  return join(dataDir, channel, `${sessionId}.jsonl`);
}

function line(record: unknown): string {
  return `${JSON.stringify(record)}\n`;
}

/** Hand-write one crash-left generation input bound to an outdated hash. */
function writeDriftedInterrupted(dataDir: string, sessionId: string, deadline?: string, channel = 'gen'): void {
  mkdirSync(join(dataDir, channel), { recursive: true });
  const sessionRecord = line({ version: 1, seq: 1, changes: [{ id: 'session', value: { sessionId, channel, kind: 'generation', owner: PRINCIPAL, createdAt: '2026-01-01T00:00:00Z' } }] });
  const input: Record<string, unknown> = { requestId: 'r1', content: 'hello', status: 'accepted', acceptedAt: '2026-01-01T00:00:01Z' };
  if (deadline !== undefined) input.deadlineAt = deadline;
  const binding = line({ version: 1, seq: 2, changes: [{ id: 'binding', value: { boundHash: OUTDATED, availableHash: OUTDATED, boundAt: '2026-01-01T00:00:00Z' } }] });
  const inputLine = line({ version: 1, seq: 3, changes: [{ id: 'input:r1', value: input }] });
  writeFileSync(pathOf(dataDir, sessionId, channel), sessionRecord + binding + inputLine, 'utf8');
}

function bindingVersions(session: Session): unknown[] {
  return session.journal.versions('binding').map(version => version.value);
}

function serviceError(error: unknown, code: string, status?: number): boolean {
  return error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);
}

function inputStatus(session: Session, requestId: string): string {
  return (session.journal.records.get(`input:${requestId}`) as { status: string }).status;
}

test('view triple: born bound, restart-stable, and broken by a declaration change', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol({ text: 'reply' }), state, [chatChannel()]);
  const sid = randomUUID();
  const session = server.createSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  // 创建时的绑定:bound 即当时部署,视图三元组恒在且兼容。
  const implementation = session.view().implementation!;
  assert.equal(implementation.boundHash, implementation.availableHash);
  assert.ok(implementation.compatible);
  const available = implementation.availableHash;
  // 初始批原子首存:binding 记录与 session 身份同一批提交。
  const first = JSON.parse(readFileSync(pathOf(dataDir, sid), 'utf8').split('\n')[0]) as JournalLine;
  const saved = first.changes.find(change => change.id === 'binding')!.value;
  assert.deepEqual(saved, { boundHash: available, availableHash: available, boundAt: saved.boundAt });
  // 同 channel 的两个 session 共享同一部署标识。
  const other = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal(other.view().implementation!.availableHash, available);
  // 同声明重启:哈希逐字节稳定,冷开仍兼容。
  await server.close();
  server = makeServer(dataDir, new FakeProtocol({ text: 'reply' }), state, [chatChannel()]);
  const reopened = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const cold = reopened.view().implementation!;
  assert.equal(cold.availableHash, available);
  assert.equal(cold.boundHash, available);
  assert.ok(cold.compatible);
  // 哈希输入随声明变化:改 instructions 即得不同 availableHash。
  await server.close();
  server = makeServer(dataDir, new FakeProtocol({ text: 'reply' }), state, [chatChannel('Chat v2.')]);
  const drifted = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const driftedView = drifted.view().implementation!;
  assert.notEqual(driftedView.availableHash, available);
  assert.equal(driftedView.boundHash, available);
  assert.ok(!driftedView.compatible);
  await server.close();
});

test('an unrelated channel change does not break another channel compatibility', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [genChannel(), genChannel('gen-b')]);
  const kept = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const drifted = server.createSession({ channel: 'gen-b', sessionId: randomUUID(), principal: PRINCIPAL });
  const keptHash = kept.view().implementation!.availableHash;
  const driftedOld = drifted.view().implementation!.availableHash;
  await server.close();
  // 只有 gen-b 的声明变化;gen-a 与装配其余保持原样。
  server = makeServer(dataDir, new FakeProtocol(), state, [genChannel(), genChannel('gen-b', 'Answer v2.')]);
  const keptAgain = server.openSession({ channel: 'gen', sessionId: kept.sessionId, principal: PRINCIPAL });
  const driftedAgain = server.openSession({ channel: 'gen-b', sessionId: drifted.sessionId, principal: PRINCIPAL });
  const implementation = keptAgain.view().implementation!;
  // 无关 channel 变化不触发:gen-a 的标识与兼容性不变,恢复照常。
  assert.equal(implementation.availableHash, keptHash);
  assert.ok(implementation.compatible);
  assert.equal(keptAgain.recover(), false);
  const driftedView = driftedAgain.view().implementation!;
  // 依赖实现变化:仅该 channel 自己的 session 判不兼容。
  assert.notEqual(driftedView.availableHash, driftedOld);
  assert.equal(driftedView.boundHash, driftedOld);
  assert.ok(!driftedView.compatible);
  assert.throws(() => driftedAgain.recover(), error => serviceError(error, 'implementation-incompatible'));
  await server.close();
});

test('recovery refuses under drift while queries and generic cancel keep working', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new FakeProtocol({ text: 'must-not-run' });
  const server = makeServer(dataDir, protocol, state, [genChannel(), chatChannel()]);
  const probe = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const available = probe.view().implementation!.availableHash;
  const sid = randomUUID();
  writeDriftedInterrupted(dataDir, sid);
  const session = server.openSession({ channel: 'gen', sessionId: sid, principal: PRINCIPAL });
  assert.deepEqual(session.view().implementation, { boundHash: OUTDATED, availableHash: available, compatible: false });
  // 查询照常:视图读取不因漂移拒绝。
  assert.equal(session.view().status, 'accepted');
  // 通用取消照常:停止决定照常提交,provider 零调用(先于任何恢复尝试)。
  const handle = session.submissions.get('r1')!;
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await handle.wait(), { status: 'cancelled' });
  assert.ok(session.journal.records.has('stop'));
  assert.equal(protocol.calls, 0);
  // 恢复拒绝:实现门先于 execute 门,零续行;漂移未解除前保持拒绝
  // (重绑才解除;generation 不在首版 rebind 范围)。
  state.actions.length = 0;
  assert.throws(() => session.recover(), error => serviceError(error, 'implementation-incompatible', 409));
  assert.ok(!state.actions.includes('execute'));
  assert.throws(() => session.recover(), error => serviceError(error, 'implementation-incompatible'));
  await server.close();
});

test('recovery settles an expired interruption before the gate refuses', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol({ text: 'must-not-run' }), state, [genChannel()]);
  const sid = randomUUID();
  writeDriftedInterrupted(dataDir, sid, '2026-01-01T00:00:02Z');
  const session = server.openSession({ channel: 'gen', sessionId: sid, principal: PRINCIPAL });
  state.actions.length = 0;
  // 先按共享停止顺序收尾已到期的中断(deadline 终态),再抛实现门。
  assert.throws(() => session.recover(), error => serviceError(error, 'implementation-incompatible'));
  assert.equal(inputStatus(session, 'r1'), 'failed');
  assert.deepEqual(await session.submissions.get('r1')!.wait(), { status: 'failed', code: 'deadline' });
  assert.ok(!state.actions.includes('execute'));
  await server.close();
});

test('rebind checks the configure decision in all three states for the bound principal', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel()]);
  const sid = randomUUID();
  const created = server.createSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const branch = created.view().branch!;
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel('Chat v2.')]);
  const session = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const available = session.view().implementation!.availableHash;
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.decisions.set('configure', decision);
    const before = readFileSync(pathOf(dataDir, sid));
    assert.throws(
      () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: available }),
      error => serviceError(error, code, status),
    );
    state.decisions.delete('configure');
    assert.ok(readFileSync(pathOf(dataDir, sid)).equals(before));
    assert.ok(!session.view().implementation!.compatible);
  }
  // 放行:追加绑定快照,视图转为兼容。
  state.actions.length = 0;
  const view = server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: available });
  assert.deepEqual(state.actions, ['configure']);
  assert.ok(view.implementation!.compatible);
  assert.equal(view.implementation!.boundHash, available);
  assert.equal(bindingVersions(session).length, 2);
  await server.close();
});

test('rebind refuses stale heads and mismatching hashes without appending', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel()]);
  const sid = randomUUID();
  const created = server.createSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const branch = created.view().branch!;
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel('Chat v2.')]);
  const session = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const available = session.view().implementation!.availableHash;
  const before = readFileSync(pathOf(dataDir, sid));
  // 分支头不匹配(过时 head / 未知 branch):409,零追加。
  const stale = { branchId: branch.branchId, head: 'stale-node' };
  const unknown = { branchId: 'no-such-branch', head: branch.head };
  for (const head of [stale, unknown]) {
    assert.throws(
      () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: head, implementationHash: available }),
      error => serviceError(error, 'stale-branch', 409),
    );
  }
  // 部署标识不匹配:409,零追加。
  assert.throws(
    () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: 'f'.repeat(64) }),
    error => serviceError(error, 'implementation-mismatch', 409),
  );
  // 请求形状非法:400(invalid-input),零追加。
  const badHeads: unknown[] = [
    null,
    {},
    { branchId: branch.branchId },
    { branchId: branch.branchId, head: branch.head, extra: 1 },
    { branchId: '', head: branch.head },
  ];
  for (const badHead of badHeads) {
    assert.throws(
      () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: badHead, implementationHash: available }),
      error => error instanceof ServiceError
        && ['invalid-input', 'invalid-branch-id', 'invalid-head'].includes(error.code)
        && error.status === 400,
    );
  }
  for (const badHash of [null, '', 42]) {
    assert.throws(
      () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: badHash }),
      error => serviceError(error, 'invalid-input'),
    );
  }
  assert.ok(readFileSync(pathOf(dataDir, sid)).equals(before));
  assert.ok(!session.view().implementation!.compatible);
  await server.close();
});

test('rebind refuses busy sessions without implicit cancellation', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new PendingProtocol();
  let server = makeServer(dataDir, protocol, state, [chatChannel()]);
  const sid = randomUUID();
  let session = server.createSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  let branch = session.view().branch!;
  let available = session.view().implementation!.availableHash;
  const owner = await session.submit('o1', 'q');
  await protocol.started;
  branch = session.view().branch!;
  // 在途 turn:409,不隐式取消、不等待、不迁移。
  assert.throws(
    () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: available }),
    error => serviceError(error, 'session-busy', 409),
  );
  assert.ok(!protocol.cancelled);
  assert.ok(!session.journal.records.has('stop'));
  assert.equal(inputStatus(session, 'o1'), 'included');
  // 排队输入同样忙碌(q1 接纳批推进了分支头,按当前标记确认)。
  await session.submit('q1', 'hint');
  assert.equal(inputStatus(session, 'q1'), 'queued');
  branch = session.view().branch!;
  assert.throws(
    () => server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: available }),
    error => serviceError(error, 'session-busy'),
  );
  assert.equal(inputStatus(session, 'q1'), 'queued');
  protocol.release();
  assert.deepEqual(await owner.wait(), { status: 'completed', output: 'late' });
  await session.submissions.get('q1')!.wait();
  await server.close();
  // 静止后(换部署产生漂移):同一确认被接受。
  server = makeServer(dataDir, new FakeProtocol({ text: 'fresh' }), state, [chatChannel('Chat v2.')]);
  session = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  branch = session.view().branch!;
  available = session.view().implementation!.availableHash;
  const view = server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: available });
  assert.ok(view.implementation!.compatible);
  await server.close();
});

test('rebind is interactive-only; other kinds refuse before any authorization', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const execute = executeBlock();
  const channels: Channel[] = [
    genChannel(),
    defineWorkflowChannel({ name: 'flow', version: '1', execute, initial: () => ({ n: 0 }), advance: () => {} }),
    defineLoopChannel({ name: 'tick', version: '1', intervalMs: HOUR_MS, execute, initial: () => ({ n: 0 }), advance: () => {} }),
  ];
  const server = makeServer(dataDir, new FakeProtocol(), state, channels);
  for (const channel of ['gen', 'flow', 'tick']) {
    const sid = randomUUID();
    server.createSession({ channel, sessionId: sid, principal: PRINCIPAL });
    state.actions.length = 0;
    assert.throws(
      () => server.rebindSession({ channel, sessionId: sid, expectedHead: { branchId: 'b', head: 'h' }, implementationHash: 'f'.repeat(64) }),
      error => serviceError(error, 'unsupported-capability', 400),
    );
    // kind 门先于授权:unsupported-capability 400,零 configure 回调。
    assert.deepEqual(state.actions, []);
  }
  await server.close();
});

test('rebind appends the new binding, keeps old facts, and new inputs run under the new binding', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol({ text: 'old' }), state, [chatChannel()]);
  const sid = randomUUID();
  let session = server.createSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  let branch = session.view().branch!;
  const oldAvailable = session.view().implementation!.availableHash;
  const oldBinding = bindingVersions(session);
  const handle = await session.submit('q1', 'question');
  assert.deepEqual(await handle.wait(), { status: 'completed', output: 'old' });
  branch = session.view().branch!;
  const oldHistory = session.messages();
  const prefix = readFileSync(pathOf(dataDir, sid));
  await server.close();
  // 依赖实现变化:新部署下视图判不兼容。
  server = makeServer(dataDir, new FakeProtocol({ text: 'new' }), state, [chatChannel('Chat v2.')]);
  session = server.openSession({ channel: 'chat', sessionId: sid, principal: PRINCIPAL });
  const newAvailable = session.view().implementation!.availableHash;
  assert.notEqual(newAvailable, oldAvailable);
  assert.ok(!session.view().implementation!.compatible);
  assert.deepEqual(session.messages(), oldHistory);
  // 显式 rebind:确认原分支头与当前部署标识。
  const view = server.rebindSession({ channel: 'chat', sessionId: sid, expectedHead: branch, implementationHash: newAvailable });
  assert.deepEqual(view.implementation, { boundHash: newAvailable, availableHash: newAvailable, compatible: true });
  // rebind 不动分支头、不改既有事实:文件只追加,历史逐字节相同。
  assert.deepEqual(view.branch, branch);
  assert.deepEqual(session.messages().messages, oldHistory.messages);
  assert.ok(readFileSync(pathOf(dataDir, sid), 'utf8').startsWith(prefix.toString('utf8')));
  // 初始绑定记录保留,追加当前部署快照。
  const versions = bindingVersions(session);
  assert.equal(versions.length, 2);
  assert.deepEqual(versions[0], oldBinding[0]);
  assert.equal((versions[1] as { boundHash: string }).boundHash, newAvailable);
  // 之后新接纳的输入用新实现;旧输入事实不变。
  const follow = await session.submit('q2', 'follow-up');
  assert.deepEqual(await follow.wait(), { status: 'completed', output: 'new' });
  assert.equal((server.protocol as FakeProtocol).calls, 1);
  const history = session.messages().messages;
  assert.deepEqual(history.map(message => message.role), ['user', 'assistant', 'user', 'assistant']);
  assert.equal(history[2].content, 'follow-up');
  assert.equal(history[3].content, 'new');
  await server.close();
});

test('rebind is idempotent on repeat, works cold, and persists across restarts', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel()]);
  const liveId = randomUUID();
  const coldId = randomUUID();
  server.createSession({ channel: 'chat', sessionId: liveId, principal: PRINCIPAL });
  const cold = server.createSession({ channel: 'chat', sessionId: coldId, principal: PRINCIPAL });
  const coldBranch = cold.view().branch!;
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel('Chat v2.')]);
  const session = server.openSession({ channel: 'chat', sessionId: liveId, principal: PRINCIPAL });
  const branch = session.view().branch!;
  const available = session.view().implementation!.availableHash;
  // 冷 rebind:不经 open,直接在磁盘日志上接受新绑定,不进 registry。
  const coldView = server.rebindSession({ channel: 'chat', sessionId: coldId, expectedHead: coldBranch, implementationHash: available });
  assert.ok(coldView.implementation!.compatible);
  assert.equal(coldView.sessionId, coldId);
  const registry = (server as unknown as { sessions: ReadonlyMap<string, unknown> }).sessions;
  assert.equal(registry.has(`chat\u0000${coldId}`), false);
  const view = server.rebindSession({ channel: 'chat', sessionId: liveId, expectedHead: branch, implementationHash: available });
  assert.ok(view.implementation!.compatible);
  const seq = session.journal.seq;
  // 幂等:同参重复 rebind 成功且零追加。
  const again = server.rebindSession({ channel: 'chat', sessionId: liveId, expectedHead: branch, implementationHash: available });
  assert.deepEqual(again.implementation, view.implementation);
  assert.equal(session.journal.seq, seq);
  // 冷重开保持:绑定已持久,重启后仍兼容。
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel('Chat v2.')]);
  const reopened = server.openSession({ channel: 'chat', sessionId: liveId, principal: PRINCIPAL });
  const implementation = reopened.view().implementation!;
  assert.ok(implementation.compatible);
  assert.equal(implementation.boundHash, available);
  assert.equal(bindingVersions(reopened).length, 2);
  await server.close();
});

/** In-process MCP server: only the listed names matter to the hash. */
class ListedMcp {
  tools: Record<string, { description: string; schema: Record<string, unknown> }>;
  private readonly tasks: Promise<void>[] = [];

  constructor(names: readonly string[]) {
    this.tools = {};
    for (const name of names) this.tools[name] = { description: name, schema: { type: 'object' } };
  }

  serve(transport: Transport): void {
    const server = new Server({ name: 'in-process', version: '0.0.0' }, { capabilities: { tools: {} } });
    server.setRequestHandler(ListToolsRequestSchema, () => ({
      tools: Object.entries(this.tools).map(([name, tool]) => ({
        name,
        description: tool.description,
        inputSchema: tool.schema,
      })),
    }));
    this.tasks.push(server.connect(transport));
  }

  async stop(): Promise<void> {
    await Promise.allSettled(this.tasks);
  }
}

function installMcp(t: TestContext, listed: ListedMcp): void {
  const original = mcpRuntime.stdioTransport;
  mcpRuntime.stdioTransport = async (_source: McpDeclaredSource) => {
    const [client, remote] = InMemoryTransport.createLinkedPair();
    listed.serve(remote);
    return client;
  };
  t.after(() => {
    mcpRuntime.stdioTransport = original;
  });
}

const END_SCHEMA = { type: 'object' };

function probeTool(name: string) {
  return defineTool({ name, description: `Probe ${name}.`, parameters: { type: 'object' }, execute: () => ({}) });
}

test('mcp refresh does not move availableHash and an idle session stays compatible', async t => {
  const listed = new ListedMcp(['greet', 'farewell']);
  t.after(() => listed.stop());
  installMcp(t, listed);
  const source = defineMcpTools({ command: ['python', '-m', 'mcp_demo'] });
  t.after(() => source.connection?.close());
  await source.connect();
  const delegation = {
    maxGeneration: 1,
    maxChildren: 1,
    targets: { child: { model: 'prov/text', instructions: 'Child.', tools: ['mcp_farewell'], end: END_SCHEMA } },
  };
  const interactive = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat.',
    tools: ['mcp_greet', 'mcp_farewell'],
    delegation,
  });
  const workflow = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', tools: ['mcp_greet', 'mcp_farewell'], end: END_SCHEMA } } },
    initial: () => ({}),
    advance: () => {},
    delegation,
  });
  const dataDir = tempDir(t);
  const server = createAgentServer({
    dataDir,
    channels: [interactive, workflow],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  t.after(async () => {
    await server.close();
  });
  const chat = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const flow = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const chatHash = chat.view().implementation!.availableHash;
  const flowHash = flow.view().implementation!.availableHash;
  delete listed.tools.farewell;
  listed.tools.extra = { description: 'extra', schema: { type: 'object', properties: { n: { type: 'number' } } } };
  const removed = await server.refreshMcpTools(source);
  assert.deepEqual(removed, { added: ['mcp_extra'], removed: ['mcp_farewell'] });
  assert.equal(chat.view().implementation!.availableHash, chatHash);
  assert.equal(flow.view().implementation!.availableHash, flowHash);
  assert.ok(chat.view().implementation!.compatible);
  assert.ok(flow.view().implementation!.compatible);
  assert.equal(chat.recover(), false);
  assert.equal(flow.recover(), false);
  listed.tools.farewell = { description: 'farewell', schema: { type: 'object' } };
  delete listed.tools.extra;
  const added = await server.refreshMcpTools(source);
  assert.deepEqual(added, { added: ['mcp_farewell'], removed: ['mcp_extra'] });
  assert.equal(chat.view().implementation!.availableHash, chatHash);
  assert.equal(flow.view().implementation!.availableHash, flowHash);
  assert.ok(chat.view().implementation!.compatible);
  assert.equal(chat.recover(), false);
});

async function hashOf(t: TestContext, channels: readonly Channel[], registeredTools: ReturnType<typeof defineTool>[]): Promise<string> {
  const server = createAgentServer({
    dataDir: tempDir(t),
    channels,
    providers: [PROVIDER],
    registeredTools,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  try {
    const session = server.createSession({ channel: channels[0].name, sessionId: randomUUID(), principal: PRINCIPAL });
    return session.view().implementation!.availableHash;
  } finally {
    await server.close();
  }
}

test('changing the declared tool list moves availableHash; order and duplicates do not', async t => {
  const registered = [probeTool('alpha'), probeTool('beta')];
  const chat = (names: readonly string[]) => defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: [...names],
  });
  const base = await hashOf(t, [chat(['beta', 'alpha'])], registered);
  assert.equal(await hashOf(t, [chat(['alpha', 'beta'])], registered), base);
  assert.equal(await hashOf(t, [chat(['alpha', 'alpha', 'beta'])], registered), base);
  assert.notEqual(await hashOf(t, [chat(['alpha'])], registered), base);
  const flow = (names: readonly string[]) => defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { main: { model: 'prov/text', instructions: 'Investigate.', tools: [...names], end: END_SCHEMA } } },
    initial: () => ({}),
    advance: () => {},
  });
  const configured = await hashOf(t, [flow(['beta', 'alpha'])], registered);
  assert.equal(await hashOf(t, [flow(['alpha', 'beta'])], registered), configured);
  assert.notEqual(await hashOf(t, [flow(['alpha'])], registered), configured);
});
