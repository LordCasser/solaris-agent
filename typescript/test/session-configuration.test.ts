/** Session configuration GET view and atomic PUT (session-configuration D1/D2).

    Mirrors python/tests/test_session_configuration.py scenario by scenario.
    Everything drives the real public entries: the four channel factories
    accept an optional `configuration` declaration, `createSession` freezes
    its public projection plus the host defaults into the session record, and
    `Session.configuration()` projects `{sessionId, commitSeq, branchId?,
    options, values}` from that snapshot only — never from the live channel.
    `Session.configure(values, {branchId})` replaces the sparse explicit layer
    in one atomic commit after shape, the `configure` decision, the branch,
    the current permission of each selected model and skill, and a head
    recheck; `{}` restores the snapshot's defaults and an identical layer does
    not append. Rebind clears that layer without moving the branch head. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ConfigurationDeclaration, ConfigurationView } from '../src/definitions/configuration.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const SKILL_ROOT = mkdtempSync(join(tmpdir(), 'solaris-config-skills-'));
mkdirSync(join(SKILL_ROOT, 'software-engineer', 'archtecture'), { recursive: true });
writeFileSync(join(SKILL_ROOT, 'software-engineer', 'archtecture', 'SKILL.md'), 'ARCH_SKILL_PRIVATE', 'utf8');

/** A catalog where one declared model cannot carry the host output cap. */
const RICH: Provider = {
  ...PROVIDER,
  models: [...PROVIDER.models, { id: 'other', contextTokens: 8192, maxOutputTokens: 64 }],
};

type JournalLine = { version: number; seq: number; changes: { id: string; value: unknown }[] };

/** Host decision state shared by the authorize double and the assertions. */
type DecisionState = {
  actions: Access[];
  decisions: Map<string, boolean | null>;
  modelDecisions: Map<string, boolean | null>;
  hook?: (access: Access) => void;
};

function makeState(): DecisionState {
  return { actions: [], decisions: new Map(), modelDecisions: new Map() };
}

function authorizeOf(state: DecisionState): Authorize {
  return access => {
    state.actions.push(access);
    state.hook?.(access);
    if (access.model !== undefined && state.modelDecisions.has(access.model)) {
      return state.modelDecisions.get(access.model)!;
    }
    return state.decisions.has(access.action) ? state.decisions.get(access.action)! : true;
  };
}

function tool(name: string) {
  return defineTool({ name, description: name, parameters: { type: 'object' }, execute: () => ({ ok: true }) });
}

/** One open surface whose private instruction text must never be returned. */
function declaredConfiguration(): ConfigurationDeclaration {
  return {
    conversations: {
      main: {
        instructions: {
          review: { label: '代码审查', value: 'PRIVATE_REVIEW' },
          plain: { value: 'PRIVATE_PLAIN' },
        },
        model: ['prov/text', 'prov/other'],
        maxOutputTokens: { min: 1, max: 128 },
        tools: ['read'],
      },
      'delegate:research': { model: ['prov/text'] },
    },
    limits: { timeoutMs: { min: 1000, max: 30000 } },
    delegation: {
      maxGeneration: { min: 0, max: 2 },
      maxChildren: { min: 1, max: 4 },
      targets: ['research'],
    },
    knowledge: { directory: SKILL_ROOT, ids: ['software-engineer/archtecture'] },
  };
}

/** One full explicit layer. `prov/other` fits only with a lower output. */
function selection(): Record<string, unknown> {
  return {
    conversations: { main: { instructions: 'review', model: 'prov/other', maxOutputTokens: 32, tools: ['read'] } },
    limits: { timeoutMs: 2000 },
    knowledge: ['software-engineer/archtecture'],
  };
}

type ChatOptions = { model?: string; instructions?: string; timeoutMs?: number; tools?: readonly string[]; configuration?: ConfigurationDeclaration };

function chatChannel(options: ChatOptions = {}): Channel {
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: options.model ?? 'prov/text',
    instructions: options.instructions ?? 'Chat briefly.',
    sampling: { maxOutputTokens: 128 },
    limits: { timeoutMs: options.timeoutMs ?? 30000 },
    tools: options.tools ?? ['read', 'search'],
    delegation: {
      maxGeneration: 2,
      maxChildren: 4,
      targets: {
        research: { model: 'prov/text', instructions: 'Look.', end: { type: 'object' } },
        writer: { model: 'prov/text', instructions: 'Write.', end: { type: 'object' } },
      },
    },
    ...(options.configuration === undefined ? {} : { configuration: options.configuration }),
  });
}

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-configuration-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function makeServer(dataDir: string, protocol: ProviderProtocol, state: DecisionState, channels: readonly Channel[], providers: readonly Provider[] = [PROVIDER]): AgentServer {
  return createAgentServer({
    dataDir,
    channels,
    providers,
    registeredTools: [tool('read'), tool('search')],
    authorize: authorizeOf(state),
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function pathOf(dataDir: string, sessionId: string, channel = 'chat'): string {
  return join(dataDir, channel, `${sessionId}.jsonl`);
}

function linesOf(dataDir: string, sessionId: string, channel = 'chat'): string[] {
  return readFileSync(pathOf(dataDir, sessionId, channel), 'utf8').trimEnd().split('\n');
}

function lastBatch(dataDir: string, sessionId: string, channel = 'chat'): JournalLine {
  return JSON.parse(linesOf(dataDir, sessionId, channel).at(-1)!) as JournalLine;
}

function serviceError(error: unknown, code: string, status?: number): boolean {
  return error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);
}

function create(server: AgentServer, channel = 'chat'): Session {
  return server.createSession({ channel, sessionId: randomUUID(), principal: PRINCIPAL });
}

/** Every committed business record that a configuration update must not touch. */
function business(session: Session): Record<string, unknown> {
  const kept = ['request:', 'input:', 'turn:', 'message:', 'attempt:', 'call:'];
  const found: Record<string, unknown> = {};
  for (const [key, value] of session.journal.records) {
    if (kept.some(prefix => key.startsWith(prefix))) found[key] = value;
  }
  return found;
}

test('a channel that declared nothing serves empty options and values', t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const generation = defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.' });
  const server = makeServer(dataDir, new FakeProtocol(), state, [generation, chatChannel()]);
  t.after(async () => server.close());
  const plain = create(server, 'gen');
  const view = plain.configuration();
  assert.deepEqual(view.options, {});
  assert.deepEqual(view.values, {});
  assert.ok(!('branchId' in view));
  assert.equal(view.sessionId, plain.sessionId);
  assert.equal(view.commitSeq, plain.journal.seq);
  // 未声明即不写该字段:旧日志因此读成空配置面,而不回落到当前 channel。
  const first = JSON.parse(linesOf(dataDir, plain.sessionId, 'gen')[0]!) as JournalLine;
  const record = first.changes.find(change => change.id === 'session')!.value as Record<string, unknown>;
  assert.ok(!('configuration' in record));

  const branched = create(server);
  const branchedView = branched.configuration();
  assert.deepEqual(branchedView.options, {});
  assert.deepEqual(branchedView.values, {});
  assert.equal(branchedView.branchId, (branched.journal.records.get('current') as { branchId: string }).branchId);
});

test('non-interactive channels reject compaction before body, authority and journal append', async t => {
  const state = makeState();
  const config = { execute: { configurations: { step: { model: 'prov/text', instructions: 'step' } } }, initial: () => ({}), advance: () => {} };
  const channels = [defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: '' }),
    defineWorkflowChannel({ ...config, name: 'flow', version: '1' }), defineLoopChannel({ ...config, name: 'loop', version: '1', intervalMs: 1000 })];
  const server = makeServer(tempDir(t), new FakeProtocol(), state, channels);
  t.after(async () => server.close());
  for (const channel of channels) {
    const session = create(server, channel.name);
    assert.equal(session.view().capabilities.manualCompact, false);
    const before = session.journal.seq; state.actions.length = 0;
    await assert.rejects(session.compact({} as never), { status: 400, code: 'unsupported-capability' });
    assert.equal(session.journal.seq, before); assert.deepEqual(state.actions, []);
  }
});

test('idle compaction freezes the main model, output, timeout, sources and binding from the current branch', async t => {
  const dir = tempDir(t);
  const state = makeState();
  const channel = chatChannel({ configuration: declaredConfiguration() });
  const server = makeServer(dir, new FakeProtocol(), state, [channel], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  session.configure(selection(), { branchId: session.safePoints().branch!.branchId });
  const values = session.configuration().values;
  const expectedHead = session.safePoints().branch!;
  state.actions.length = 0;
  const receipt = await session.compact({ operationId: 'selected', expectedHead });
  assert.equal(receipt.status, 'noop');
  assert.deepEqual(state.actions.map(({ action, model }) => [action, model]), [['configure', undefined], ['execute', 'prov/other']]);
  const frozen = session.journal.records.get('compaction-op:selected') as Record<string, unknown>;
  assert.equal(frozen.model, 'prov/other'); assert.equal(frozen.maxOutputTokens, 32); assert.equal(frozen.timeoutMs, 2000);
  assert.equal(frozen.boundHash, session.boundHash); assert.deepEqual(frozen.sources, ['skill:software-engineer/archtecture']);
  assert.deepEqual(session.configuration().values, values);
  state.actions.length = 0;
  state.hook = access => {
    if (access.action === 'execute' && access.model === 'prov/other') {
      state.hook = undefined;
      session.rebind({ expectedHead, implementationHash: session.availableHash });
    }
  };
  assert.equal((await session.compact({ operationId: 'rebound', expectedHead })).status, 'noop');
  assert.deepEqual(state.actions.filter(access => access.action === 'execute').map(access => access.model), ['prov/other', 'prov/text']);
  assert.equal((session.journal.records.get('compaction-op:rebound') as { model: string }).model, 'prov/text');
  await server.close();
  const cold = makeServer(dir, new FakeProtocol(), state, [channel], [RICH]);
  t.after(async () => cold.close());
  const reopened = cold.openSession({ channel: 'chat', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.equal(reopened.view().capabilities.manualCompact, true);
  const init = reopened.journal.records.get('session') as Record<string, unknown>;
  assert.equal('manualCompact' in init, false); assert.equal('capabilities' in init, false);
});

test('the declared projection hides private instruction text and the knowledge directory', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const view = create(server).configuration();
  const main = view.options.conversations!.main!;
  assert.deepEqual(main.instructions, { review: { label: '代码审查' }, plain: { label: 'plain' } });
  assert.deepEqual(main.model, ['prov/text', 'prov/other']);
  assert.deepEqual(main.maxOutputTokens, { min: 1, max: 128 });
  assert.deepEqual(main.tools, ['read']);
  assert.deepEqual(view.options.limits, { timeoutMs: { min: 1000, max: 30000 } });
  assert.deepEqual(view.options.delegation!.targets, ['research']);
  assert.deepEqual(view.options.knowledge, ['software-engineer/archtecture']);
  const rendered = JSON.stringify(view);
  assert.ok(!rendered.includes('PRIVATE_REVIEW'));
  assert.ok(!rendered.includes('PRIVATE_PLAIN'));
  assert.ok(!rendered.includes('/host/SKILLS'));
  assert.ok(!rendered.includes('directory'));
  // 开放的每个字段都带该 channel 的宿主默认值;指令预设默认未选。
  assert.deepEqual(view.values, {
    conversations: {
      main: { model: 'prov/text', maxOutputTokens: 128, tools: ['read', 'search'] },
      'delegate:research': { model: 'prov/text' },
    },
    limits: { timeoutMs: 30000 },
    delegation: { maxGeneration: 2, maxChildren: 4, targets: ['research', 'writer'] },
    knowledge: [],
  });
});

test('defaults stay on the creation snapshot, not the live declaration', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const original = declaredConfiguration();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: original })]);
  const session = create(server);
  const sessionId = session.sessionId;
  const first = session.configuration();
  original.conversations!.main!.model = ['prov/other'];
  original.limits!.timeoutMs = { min: 1000, max: 10000 };
  assert.deepEqual(session.configuration().values, first.values);
  await server.close();

  const narrowed = declaredConfiguration();
  narrowed.conversations!.main!.model = ['prov/other'];
  narrowed.limits!.timeoutMs = { min: 1000, max: 10000 };
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ model: 'prov/other', timeoutMs: 10000, configuration: narrowed })], [RICH]);
  t.after(async () => server.close());
  const reopened = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const again = reopened.configuration();
  assert.deepEqual(again.values, first.values);
  assert.deepEqual(again.options, first.options);
  assert.equal((again.values.conversations!.main as { model: string }).model, 'prov/text');
  assert.equal(again.values.limits!.timeoutMs, 30000);
});

test('the read is one metadata-only three-state check', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const session = create(server);
  state.actions.length = 0;
  session.configuration();
  assert.equal(state.actions.length, 1);
  const access = state.actions[0]!;
  assert.deepEqual(Object.keys(access).sort(), ['action', 'channel', 'principal', 'sessionId']);
  assert.equal(access.action, 'read');
  assert.equal(access.sessionId, session.sessionId);

  state.decisions.set('read', false);
  assert.throws(() => session.configuration(), error => serviceError(error, 'forbidden', 403));
  state.decisions.set('read', null);
  assert.throws(() => session.configuration(), error => serviceError(error, 'authorization-unavailable', 503));
});

test('the read appends nothing and dispatches nothing', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new FakeProtocol();
  const server = makeServer(dataDir, protocol, state, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const session = create(server);
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  const seq = session.journal.seq;
  session.configuration();
  assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
  assert.equal(session.journal.seq, seq);
  assert.equal(protocol.calls, 0);
});

test('a cold open returns the same view', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })]);
  const session = create(server);
  const sessionId = session.sessionId;
  const first = session.configuration();
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const reopened = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(reopened.configuration(), first);
});

test('a journal written without the snapshot stays closed', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const generation = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.',
    configuration: { conversations: { generate: { model: ['prov/text'], instructions: { review: { label: 'Review', value: 'PRIVATE' } } } } },
  });
  const server = makeServer(dataDir, new FakeProtocol(), state, [generation]);
  t.after(async () => server.close());
  // 当前 channel 是开放的,但这份日志早于该字段。
  const sessionId = randomUUID();
  mkdirSync(join(dataDir, 'gen'), { recursive: true });
  const record = { sessionId, channel: 'gen', kind: 'generation', owner: PRINCIPAL, createdAt: '2026-01-01T00:00:00Z' };
  writeFileSync(pathOf(dataDir, sessionId, 'gen'), `${JSON.stringify({ version: 1, seq: 1, changes: [{ id: 'session', value: record }] })}\n`, 'utf8');
  const opened = server.openSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const view = opened.configuration();
  assert.deepEqual(view.options, {});
  assert.deepEqual(view.values, {});
  assert.ok(!('branchId' in view));
  assert.ok(!JSON.stringify(view).includes('PRIVATE'));
});

test('an unknown declaration field or selector is rejected at declaration time', () => {
  // 声明期就拒绝:未知字段与未声明选择器都不会等到创建 session 才失败。
  assert.throws(
    () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Hi.', configuration: { conversations: { main: { role: 'system' } } } as unknown as ConfigurationDeclaration }),
    error => serviceError(error, 'invalid-configuration', 400),
  );
  assert.throws(
    () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Hi.', configuration: { conversations: { missing: { model: ['prov/text'] } } } }),
    error => serviceError(error, 'invalid-configuration', 400),
  );
  // 声明里写出的 `ids` 就是它的值:`null` 不等于"发现全部"。
  assert.throws(
    () => defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Hi.', configuration: { knowledge: { directory: '/host/SKILLS', ids: null } } as unknown as ConfigurationDeclaration }),
    error => serviceError(error, 'invalid-configuration', 400),
  );
});

test('a workflow selector uses its own host model and the branch it always had', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const flow = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { investigate: { model: 'prov/text', instructions: 'Look.', sampling: { maxOutputTokens: 64 } } } },
    initial: () => ({ stage: 0 }),
    advance: () => {},
    configuration: { conversations: { investigate: { model: ['prov/text'], maxOutputTokens: { min: 1, max: 64 }, instructions: { brief: { value: 'PRIVATE_WF' } } } } },
  });
  const server = makeServer(dataDir, new FakeProtocol(), state, [flow]);
  t.after(async () => server.close());
  const view = create(server, 'flow').configuration();
  assert.deepEqual(view.options.conversations!.investigate!.instructions, { brief: { label: 'brief' } });
  assert.deepEqual(view.values.conversations!.investigate, { model: 'prov/text', maxOutputTokens: 64 });
  assert.ok('branchId' in view);
  assert.ok(!JSON.stringify(view).includes('PRIVATE_WF'));
});

test('one PUT replaces the explicit layer in a single batch', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new FakeProtocol();
  const server = makeServer(dataDir, protocol, state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const before = session.configuration();
  const branchId = before.branchId!;
  const head = (session.journal.records.get('current') as { head: string }).head;
  const lines = linesOf(dataDir, session.sessionId).length;
  state.actions.length = 0;
  const view = session.configure(selection(), { branchId });
  assert.deepEqual(view.values.conversations!.main, {
    model: 'prov/other', maxOutputTokens: 32, tools: ['read'], instructions: 'review',
  });
  assert.equal(view.values.limits!.timeoutMs, 2000);
  assert.deepEqual(view.values.knowledge, ['software-engineer/archtecture']);
  assert.deepEqual(view.values.delegation, before.values.delegation);
  assert.deepEqual(view.values.conversations!['delegate:research'], before.values.conversations!['delegate:research']);
  assert.deepEqual(view.options, before.options);
  assert.equal(view.branchId, branchId);
  assert.equal(view.commitSeq, session.journal.seq);
  // 交互会话因此多一个时间线节点:一批落盘,分支头前进,分支不变。
  assert.equal(linesOf(dataDir, session.sessionId).length, lines + 1);
  const batch = lastBatch(dataDir, session.sessionId);
  assert.deepEqual(batch.changes.find(change => change.id === 'configuration')!.value, selection());
  const after = session.journal.records.get('current') as { branchId: string; head: string };
  assert.notEqual(after.head, head);
  assert.equal(after.branchId, branchId);
  assert.equal(session.journal.versions('binding').length, 1);
  assert.equal(protocol.calls, 0);
  assert.equal(session.inputs.size, 0);
  assert.deepEqual(
    state.actions.map(item => [item.action, item.model, item.sources]),
    [['configure', undefined, undefined], ['configure', 'prov/other', undefined], ['configure', undefined, ['skill:software-engineer/archtecture']]],
  );
  assert.ok(state.actions.every(item => !('tool' in item)));
});

test('a committed PUT survives a cold open', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  const session = create(server);
  const view = session.configure(selection(), { branchId: session.configuration().branchId });
  const sessionId = session.sessionId;
  await server.close();
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const reopened = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(reopened.configuration(), view);
});

test('empty values restore the creation snapshot defaults', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const defaults = session.configuration();
  const branchId = defaults.branchId!;
  session.configure(selection(), { branchId });
  const lines = linesOf(dataDir, session.sessionId).length;
  const restored = session.configure({}, { branchId });
  assert.deepEqual(restored.values, defaults.values);
  assert.deepEqual(restored.options, defaults.options);
  assert.equal(linesOf(dataDir, session.sessionId).length, lines + 1);
  const batch = lastBatch(dataDir, session.sessionId);
  assert.deepEqual(batch.changes.find(change => change.id === 'configuration')!.value, {});
});

test('every shape failure writes nothing and asks nobody', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const rejected: unknown[] = [
    { role: 'system' },
    { conversations: { main: { role: 'system' } } },
    { conversations: { main: { tools: ['read', 'read'] } } },
    { limits: { timeoutMs: null } },
    { conversations: { missing: { model: 'prov/text' } } },
    { conversations: { main: { model: 'prov/absent' } } },
    { limits: { timeoutMs: true } },
    { limits: { timeoutMs: 0 } },
    { conversations: { main: { model: 'prov/other' } } },
    { knowledge: ['software-engineer/archtecture', 'software-engineer/archtecture'] },
  ];
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  for (const values of rejected) {
    state.actions.length = 0;
    assert.throws(() => session.configure(values, { branchId }), error => serviceError(error, 'invalid-configuration', 400), JSON.stringify(values));
    assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
    assert.deepEqual(state.actions, []);
  }
});

test('the configure decision is three-state and precedes the branch', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.decisions.set('configure', decision);
    state.actions.length = 0;
    assert.throws(() => session.configure(selection(), { branchId }), error => serviceError(error, code, status));
    assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
    assert.deepEqual(state.actions.map(item => item.model), [undefined]);
  }
  // 形状通过后才问 configure;拒绝必须抢在缺 branchId 之前。
  state.decisions.set('configure', false);
  state.actions.length = 0;
  assert.throws(() => session.configure(selection()), error => serviceError(error, 'forbidden'));
  assert.equal(state.actions[0]!.action, 'configure');
  assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
  state.decisions.delete('configure');
});

test('a branching session must name its current branch', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  const rejected: [unknown, string, number][] = [
    [undefined, 'invalid-branch-id', 400],
    ['', 'invalid-branch-id', 400],
    [1, 'invalid-branch-id', 400],
    ['expired-branch', 'stale-branch', 409],
  ];
  for (const [value, code, status] of rejected) {
    state.actions.length = 0;
    const options = value === undefined ? {} : { branchId: value as string };
    assert.throws(() => session.configure(selection(), options), error => serviceError(error, code, status), String(value));
    assert.equal(state.actions[0]!.action, 'configure');
    assert.ok(!('model' in state.actions[0]!));
  }
  assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
  assert.equal(session.configuration().branchId, branchId);
});

test('a generation session configures without a branch and appends only the record', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const generation = defineGenerationChannel({
    name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.', sampling: { maxOutputTokens: 64 },
    configuration: { conversations: { generate: { model: ['prov/text'], maxOutputTokens: { min: 1, max: 64 } } } },
  });
  const server = makeServer(dataDir, new FakeProtocol(), state, [generation], [RICH]);
  t.after(async () => server.close());
  const plain = create(server, 'gen');
  const view = plain.configure({ conversations: { generate: { maxOutputTokens: 16 } } });
  assert.ok(!('branchId' in view));
  assert.deepEqual(view.values.conversations!.generate, { model: 'prov/text', maxOutputTokens: 16 });
  assert.deepEqual(lastBatch(dataDir, plain.sessionId, 'gen').changes.map(change => change.id), ['configuration']);
  const lines = linesOf(dataDir, plain.sessionId, 'gen').length;
  assert.throws(() => plain.configure({}, { branchId: 'nope' }), error => serviceError(error, 'unsupported-capability', 400));
  assert.equal(linesOf(dataDir, plain.sessionId, 'gen').length, lines);
});

test('a loop session configures without a branch and appends only the record', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const loop = defineLoopChannel({
    name: 'poll', version: '1', intervalMs: 60000,
    execute: { configurations: { round: { model: 'prov/text', instructions: 'Look.', sampling: { maxOutputTokens: 32 } } } },
    initial: () => ({}),
    advance: () => {},
    limits: { timeoutMs: 5000 },
    configuration: { limits: { timeoutMs: { min: 1000, max: 5000 } } },
  });
  const server = makeServer(dataDir, new FakeProtocol(), state, [loop]);
  t.after(async () => server.close());
  const session = create(server, 'poll');
  const view = session.configure({ limits: { timeoutMs: 2000 } });
  assert.ok(!('branchId' in view));
  assert.deepEqual(view.values, { limits: { timeoutMs: 2000 } });
  assert.deepEqual(lastBatch(dataDir, session.sessionId, 'poll').changes.map(change => change.id), ['configuration']);
  assert.equal(session.loop!.record, null);
});

test('the same explicit layer appends nothing', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new FakeProtocol();
  const server = makeServer(dataDir, protocol, state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  session.configure(selection(), { branchId });
  const seq = session.journal.seq;
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  const calls = protocol.calls;
  state.actions.length = 0;
  const again = session.configure(JSON.parse(JSON.stringify(selection())) as unknown, { branchId });
  assert.equal((again.values.conversations!.main as { model: string }).model, 'prov/other');
  assert.equal(session.journal.seq, seq);
  assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
  assert.equal(protocol.calls, calls);
  assert.equal(state.actions[0]!.action, 'configure');
});

test('a selected model without current permission writes nothing', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  for (const [decision, code, status] of [[false, 'forbidden', 403], [null, 'authorization-unavailable', 503]] as const) {
    state.modelDecisions.set('prov/other', decision);
    state.actions.length = 0;
    assert.throws(() => session.configure(selection(), { branchId }), error => serviceError(error, code, status));
    assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
    assert.deepEqual(state.actions.map(item => item.model), [undefined, 'prov/other']);
    assert.ok(state.actions.every(item => !('tool' in item)));
  }
});

test('rebind clears the explicit layer without moving the branch head', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  let server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  const session = create(server);
  const defaults = session.configuration().values;
  session.configure(selection(), { branchId: session.configuration().branchId });
  const sessionId = session.sessionId;
  await server.close();
  // 部署换了 instructions:实现标识漂移,只有显式 rebind 接受它。
  server = makeServer(dataDir, new FakeProtocol(), state, [chatChannel({ instructions: 'Chat v2.', configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const reopened = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(reopened.view().implementation!.compatible, false);
  assert.equal((reopened.configuration().values.conversations!.main as { model: string }).model, 'prov/other');
  const head = reopened.view().branch;
  const available = reopened.view().implementation!.availableHash;
  server.rebindSession({ channel: 'chat', sessionId, expectedHead: head, implementationHash: available });
  assert.deepEqual(reopened.view().branch, head);
  assert.deepEqual(reopened.configuration().values, defaults);
  assert.deepEqual(reopened.journal.records.get('configuration'), {});
  const batch = lastBatch(dataDir, sessionId);
  const ids = batch.changes.map(change => change.id);
  assert.ok(ids.includes('binding'));
  assert.ok(ids.includes('configuration'));
  assert.deepEqual(batch.changes.find(change => change.id === 'configuration')!.value, {});
  assert.ok(!('values' in (batch.changes.find(change => change.id === 'binding')!.value as Record<string, unknown>)));
});

test('two PUTs on one head let only one commit', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new FakeProtocol();
  const server = makeServer(dataDir, protocol, state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const head = (session.journal.records.get('current') as { head: string }).head;
  const seq = session.journal.seq;
  let inner: ConfigurationView | null = null;
  let innerError: unknown = null;
  let fired = false;
  state.hook = access => {
    if (access.model !== 'prov/other' || fired) return;
    fired = true;
    try {
      inner = session.configure({ limits: { timeoutMs: 1500 } }, { branchId });
    } catch (error) {
      innerError = error;
    }
  };
  assert.throws(
    () => session.configure({ conversations: { main: { model: 'prov/other', maxOutputTokens: 32 } } }, { branchId }),
    error => serviceError(error, 'stale-branch', 409),
  );
  state.hook = undefined;
  assert.equal(innerError, null);
  assert.ok(inner !== null);
  assert.equal((inner as ConfigurationView).values.limits!.timeoutMs, 1500);
  assert.equal((((inner as ConfigurationView).values.conversations!.main) as { model: string }).model, 'prov/text');
  assert.equal(session.journal.seq, seq + 1);
  assert.notEqual((session.journal.records.get('current') as { head: string }).head, head);
  assert.deepEqual(session.journal.records.get('configuration'), { limits: { timeoutMs: 1500 } });
  assert.equal(protocol.calls, 0);
});

test('configure never touches a running turn or the queue', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const protocol = new PendingProtocol();
  const server = makeServer(dataDir, protocol, state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const owner = await session.submit('running', 'question');
  await protocol.started.promise;
  await session.submit('queued', 'later');
  const branchId = session.configuration().branchId!;
  const frozen = business(session);
  const view = session.configure({ limits: { timeoutMs: 1500 } }, { branchId });
  assert.equal(view.values.limits!.timeoutMs, 1500);
  assert.deepEqual(business(session), frozen);
  assert.equal((session.journal.records.get('input:queued') as { status?: string }).status, 'queued');
  assert.equal(protocol.cancelled, false);
  assert.equal(protocol.calls, 1);
  protocol.release();
  assert.deepEqual(await owner.wait(), { status: 'completed', output: 'late' });
});

test('a fork inherits the selection its safe point carried, not a later one', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol({ text: 'reply' }), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  // 先选中 1500,再收尾一轮:该轮的节点可作安全点,祖先链带着这层选择。
  session.configure({ limits: { timeoutMs: 1500 } }, { branchId });
  const submission = await session.submit('first', 'hello');
  assert.equal((await submission.wait()).status, 'completed');
  await session.whenIdle();
  const points = session.safePoints();
  const point = points.items.at(-1)!;
  const forked = session.rewind({ operationId: 'fork-after-put', pointId: point.pointId, expectedHead: points.branch! });
  const inherited = session.configuration();
  assert.equal(inherited.branchId, forked.branch.branchId);
  assert.notEqual(inherited.branchId, branchId);
  assert.equal(inherited.values.limits!.timeoutMs, 1500);
  // 在安全点之后提交的选择不属于该点:另一次分叉读回点上的选择。
  session.configure({ limits: { timeoutMs: 1200 } }, { branchId: inherited.branchId! });
  const again = session.safePoints();
  session.rewind({ operationId: 'fork-before-put', pointId: again.items.at(-1)!.pointId, expectedHead: again.branch! });
  assert.equal(session.configuration().values.limits!.timeoutMs, 1500);
  // 过期分支的 PUT 不得影响新分支。
  assert.throws(() => session.configure({}, { branchId: inherited.branchId }), error => serviceError(error, 'stale-branch', 409));
});

test('the batch after a cleared layer carries the clear onto its node', async t => {
  const dataDir = tempDir(t);
  const state = makeState();
  const server = makeServer(dataDir, new FakeProtocol({ text: 'reply' }), state, [chatChannel({ configuration: declaredConfiguration() })], [RICH]);
  t.after(async () => server.close());
  const session = create(server);
  const defaults = session.configuration().values;
  session.configure(selection(), { branchId: session.configuration().branchId });
  // 同部署的 rebind 不写 binding,但显式层非空即在同一批清成 {}。
  const view = session.view();
  server.rebindSession({ channel: 'chat', sessionId: session.sessionId, expectedHead: view.branch, implementationHash: view.implementation!.availableHash });
  assert.deepEqual(session.journal.records.get('configuration'), {});
  assert.deepEqual(session.configuration().values, defaults);
  // 下一次业务批把这次清空抄到自己的节点上,分叉从该节点继承清空后的默认。
  const submission = await session.submit('after-clear', 'hello');
  assert.equal((await submission.wait()).status, 'completed');
  await session.whenIdle();
  const carried = linesOf(dataDir, session.sessionId).map(text => JSON.parse(text) as JournalLine)
    .filter(batch => batch.changes.some(change => change.id === 'configuration'));
  assert.deepEqual(carried.at(-1)!.changes.find(change => change.id === 'configuration')!.value, {});
  const points = session.safePoints();
  session.rewind({ operationId: 'fork-after-clear', pointId: points.items.at(-1)!.pointId, expectedHead: points.branch! });
  assert.deepEqual(session.configuration().values, defaults);
});
