/** Admission fixes the resolved configuration selection (D3).

    The input record stores a copy of the filled values — host defaults over
    the explicit layer — in the same batch that admits it. Later configure,
    clear and rebind change only inputs admitted afterwards. Dispatch and cold
    recovery read that copy: model, output budget, tools, instruction preset
    and `skill:` sources. They never re-read the current explicit layer.
    Mirrors python/tests/test_admission_configuration.py scenario by scenario. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import {
  createAgentServer, defineInteractiveChannel, defineTool, ServiceError,
} from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import type { ConfigurationDeclaration, ConfigurationValues } from '../src/definitions/configuration.js';
import type { Provider } from '../src/definitions/provider.js';
import type { ModelMessage, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { InputRecord, Session } from '../src/session/session.js';
import type { Change } from '../src/storage/journal.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const SKILL_ROOT = mkdtempSync(join(tmpdir(), 'solaris-admission-skills-'));
mkdirSync(join(SKILL_ROOT, 'software-engineer', 'archtecture'), { recursive: true });
writeFileSync(join(SKILL_ROOT, 'software-engineer', 'archtecture', 'SKILL.md'), 'ARCH_SKILL_PRIVATE', 'utf8');

/** A catalog where one declared model cannot carry the host output cap. */
const RICH: Provider = {
  ...PROVIDER,
  models: [...PROVIDER.models, { id: 'other', contextTokens: 8192, maxOutputTokens: 64 }],
};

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
    delegation: { maxGeneration: { min: 0, max: 2 }, maxChildren: { min: 1, max: 4 }, targets: ['research'] },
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

type ChatOptions = { instructions?: string; configuration?: ConfigurationDeclaration };

function chatChannel(options: ChatOptions = {}): Channel {
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: options.instructions ?? 'Chat briefly.',
    sampling: { maxOutputTokens: 128 },
    limits: { timeoutMs: 30000 },
    tools: ['read', 'search'],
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

function tool(name: string) {
  return defineTool({ name, description: name, parameters: { type: 'object' }, execute: () => ({ ok: true }) });
}

function tempDir(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-admission-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function makeServer(dataDir: string, protocol: ProviderProtocol, channels: readonly Channel[]): AgentServer {
  return createAgentServer({
    dataDir,
    channels,
    providers: [RICH],
    registeredTools: [tool('read'), tool('search')],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function create(server: AgentServer): Session {
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

function pathOf(dataDir: string, sessionId: string): string {
  return join(dataDir, 'chat', `${sessionId}.jsonl`);
}

function input(session: Session, requestId: string): InputRecord {
  const record = session.journal.records.get(`input:${requestId}`);
  assert.ok(record !== undefined, `input:${requestId} is committed`);
  return record as InputRecord;
}

function selected(session: Session, requestId: string): ConfigurationValues {
  const { selection: stored } = input(session, requestId) as { selection?: ConfigurationValues };
  assert.ok(stored !== undefined, `input:${requestId} fixed a selection`);
  return stored;
}

/** The first committed answer request frozen for one model key. */
function answerRequest(session: Session, model: string): Record<string, unknown> {
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('request:') || typeof value !== 'object' || value === null) continue;
    const record = value as Record<string, unknown>;
    if (record.model === model && record.purpose === 'answer') return record;
  }
  throw new Error(`no answer request for ${model}`);
}

function prefix(request: { payload: { messages: readonly ModelMessage[] } }): string {
  return request.payload.messages[0]!.content;
}

function toolNames(request: { payload: { tools?: readonly { name: string }[] } }): string[] {
  return (request.payload.tools ?? []).map(entry => entry.name);
}

function mainModel(values: ConfigurationValues): string | undefined {
  return (values.conversations?.main as { model?: string } | undefined)?.model;
}

test('a channel that declares no configuration stamps no selection', async t => {
  const dataDir = tempDir(t);
  const protocol = new FakeProtocol({ text: 'ok' });
  const server = makeServer(dataDir, protocol, [chatChannel()]);
  t.after(async () => server.close());
  const session = create(server);
  const submission = await session.submit('plain', 'question');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'ok' });
  // 未声明 configuration 的解析结果就是 `{}`:不写该字段。
  assert.deepEqual(session.configuration().values, {});
  const record = input(session, 'plain') as unknown as Record<string, unknown>;
  assert.ok(!('selection' in record), 'input:plain carries no selection key');
  // 逐键:整条接纳记录保持旧日志形状。
  assert.deepEqual(Object.keys(record).sort(),
    ['acceptedAt', 'branchId', 'content', 'deadlineAt', 'includedAt', 'requestId', 'status', 'turnId']);
  assert.equal(record.content, 'question');
  assert.equal(record.status, 'included');
  for (const key of ['requestId', 'acceptedAt', 'branchId', 'deadlineAt', 'includedAt', 'turnId']) {
    assert.equal(typeof record[key], 'string', `input:plain carries ${key}`);
  }
  // 落盘的日志行也不带该字段:形状变化会被下游按旧日志读。
  assert.ok(!readFileSync(pathOf(dataDir, session.sessionId), 'utf8').includes('"selection"'));
  // 消费侧照旧按 channel 绑定派发。
  assert.equal(protocol.requests.at(-1)!.payload.model, 'text');
});

test('a new input dispatches its own selection', async t => {
  const dataDir = tempDir(t);
  const protocol = new FakeProtocol({ text: 'ok' });
  const server = makeServer(dataDir, protocol, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const view = session.configure(selection(), { branchId });
  const chosen = view.values;

  const submission = await session.submit('new', 'question');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'ok' });

  const request = protocol.requests.at(-1)!;
  assert.equal(request.payload.model, 'other');
  assert.equal(request.payload.maxOutputTokens, 32);
  const names = toolNames(request);
  assert.ok(names.includes('read'));
  assert.ok(!names.includes('search'));
  // 选择器只收窄声明的普通工具。主轮没有 end；read_artifact 仍在。
  assert.ok(!names.includes('end'));
  assert.ok(names.includes('read_artifact'));
  assert.ok(prefix(request).includes('PRIVATE_REVIEW'));
  assert.ok(!prefix(request).includes('Chat briefly.'));

  const record = input(session, 'new') as InputRecord & { deadlineAt?: string; acceptedAt: string };
  // 非空解析结果照旧写入,并与公开 values 同形。
  assert.ok('selection' in record, 'input:new fixed a selection');
  assert.deepEqual(selected(session, 'new'), chosen);
  // 形状与 values 同构:开放的 delegate 选择器也带着自己的宿主默认。
  assert.deepEqual(selected(session, 'new').conversations!['delegate:research'], { model: 'prov/text' });
  // 日志里的副本不是视图里的那个对象:调用方之后改视图不影响已接纳事实。
  assert.notStrictEqual(selected(session, 'new'), chosen);
  const frozen = answerRequest(session, 'prov/other');
  assert.equal(frozen.maxOutputTokens, 32);
  assert.deepEqual(frozen.sources, ['skill:software-engineer/archtecture']);
  const span = Date.parse(record.deadlineAt!) - Date.parse(record.acceptedAt);
  assert.ok(Math.abs(span - 2000) < 1000, `selection timeout produced a ~2s deadline, got ${span}ms`);
  (chosen.conversations!.main as { model: string }).model = 'prov/text';
  assert.equal(mainModel(selected(session, 'new')), 'prov/other');
});

test('a later round of the same input keeps its admitted selection', async t => {
  const dataDir = tempDir(t);
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'read', arguments: '{}' }] },
    { text: 'done' },
  ]);
  let branchId = '';
  let session: Session | undefined;
  const configuring = defineTool({
    name: 'read', description: 'read', parameters: { type: 'object' },
    execute: () => {
      session!.configure(selection(), { branchId });
      return { ok: true };
    },
  });
  const server = createAgentServer({
    dataDir, channels: [chatChannel({ configuration: declaredConfiguration() })], providers: [RICH],
    registeredTools: [configuring, tool('search')], authorize: () => true,
    resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => server.close());
  session = create(server);
  branchId = session.configuration().branchId!;
  const defaults = session.configuration().values;
  // 本轮的工具面按创建时的注册表读;测试在会话建立后换上会 configure 的 read。
  session.tools = new Map([['read', configuring], ['search', tool('search')]]);
  session.interactive!.rebindTools();

  const first = await session.submit('old', 'question');
  assert.deepEqual(await first.wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(protocol.requests.map(request => request.payload.model), ['text', 'text']);
  assert.deepEqual(protocol.requests.map(request => request.payload.maxOutputTokens), [128, 128]);
  for (const request of protocol.requests) {
    assert.ok(toolNames(request).includes('search'));
    assert.ok(!prefix(request).includes('PRIVATE_REVIEW'));
  }
  assert.ok(!('sources' in answerRequest(session, 'prov/text')));
  const kept = selected(session, 'old');
  assert.deepEqual(kept, defaults);

  const second = await session.submit('after', 'next');
  assert.deepEqual(await second.wait(), { status: 'completed', output: 'done' });
  assert.equal(protocol.requests.at(-1)!.payload.model, 'other');
  assert.equal(protocol.requests.at(-1)!.payload.maxOutputTokens, 32);
  assert.deepEqual(selected(session, 'old'), kept);
  assert.equal(mainModel(selected(session, 'after')), 'prov/other');
});

test('a cold reopen dispatches the selection its inputs fixed', async t => {
  const dataDir = tempDir(t);
  const protocol = new PendingProtocol();
  let server = makeServer(dataDir, protocol, [chatChannel({ configuration: declaredConfiguration() })]);
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const defaults = session.configuration().values;
  await session.submit('running', 'first');
  await protocol.started.promise;
  await session.submit('queued', 'second');
  assert.equal((input(session, 'queued') as { status: string }).status, 'queued');
  session.configure(selection(), { branchId });
  assert.deepEqual(selected(session, 'running'), defaults);
  assert.deepEqual(selected(session, 'queued'), defaults);
  const deadline = (input(session, 'queued') as { deadlineAt?: string }).deadlineAt;
  const sessionId = session.sessionId;
  await server.close();

  const reopened = new FakeProtocol({ text: 'fresh' });
  // 同一部署重开:实现标识不变,恢复走正常路径;选择仍是各输入自己的副本。
  server = makeServer(dataDir, reopened, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const restored = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(selected(restored, 'running'), defaults);
  assert.deepEqual(selected(restored, 'queued'), defaults);
  assert.equal((input(restored, 'queued') as { deadlineAt?: string }).deadlineAt, deadline);
  // 会话当前层仍是 configure 写的那一层,但已接纳输入不跟它走。
  assert.equal(mainModel(restored.configuration().values), 'prov/other');
  const frozen = answerRequest(restored, 'prov/text');
  assert.equal(frozen.maxOutputTokens, 128);
  assert.ok(!('sources' in frozen));
  assert.equal(reopened.calls, 0);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await restored.submissions.get('running')!.wait(), { status: 'failed', code: 'result-unknown' });
  assert.deepEqual(await restored.submissions.get('queued')!.wait(), { status: 'discarded', code: 'result-unknown' });
  assert.equal(reopened.calls, 0);
  assert.deepEqual(selected(restored, 'running'), defaults);
  assert.deepEqual(selected(restored, 'queued'), defaults);

  const next = await restored.submit('after', 'third');
  assert.deepEqual(await next.wait(), { status: 'completed', output: 'fresh' });
  assert.equal(reopened.requests[0]!.payload.model, 'other');
  assert.equal(reopened.requests[0]!.payload.maxOutputTokens, 32);
  // 私有预设正文随装配对象一起冷开,只写日志的预设 id 才能在重开后解析。
  assert.ok(prefix(reopened.requests[0]!).includes('PRIVATE_REVIEW'));
  assert.deepEqual(selected(restored, 'running'), defaults);
});

test('a rewind branch inherits the cut point layer; old inputs keep theirs', async t => {
  const dataDir = tempDir(t);
  const server = makeServer(dataDir, new FakeProtocol({ text: 'ok' }), [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  session.configure(selection(), { branchId });
  const old = await session.submit('old', 'question');
  assert.deepEqual(await old.wait(), { status: 'completed', output: 'ok' });
  await session.whenIdle();
  const point = session.safePoints().items.at(-1)!;
  const kept = selected(session, 'old');
  assert.equal(mainModel(kept), 'prov/other');
  session.configure({ limits: { timeoutMs: 1500 } }, { branchId });
  assert.equal(mainModel(session.configuration().values), 'prov/text');

  const points = session.safePoints();
  const receipt = session.rewind({ operationId: 'fork-cut', pointId: point.pointId, expectedHead: points.branch! });
  const view = session.configuration();
  assert.equal(view.branchId, receipt.branch.branchId);
  assert.notEqual(view.branchId, branchId);
  assert.equal(mainModel(view.values), 'prov/other');
  assert.equal((view.values.conversations!.main as { maxOutputTokens?: number }).maxOutputTokens, 32);
  assert.deepEqual(view.values.knowledge, ['software-engineer/archtecture']);
  assert.deepEqual(selected(session, 'old'), kept);

  const next = await session.submit('next', 'again', { branchId: view.branchId });
  assert.deepEqual(await next.wait(), { status: 'completed', output: 'ok' });
  const request = session.journal.records.get(`request:${latestAnswerRef(session)}`) as {
    model: string; maxOutputTokens: number; tools?: readonly { name: string }[];
  };
  assert.equal(request.model, 'prov/other');
  assert.equal(request.maxOutputTokens, 32);
  assert.ok(!(request.tools ?? []).some(entry => entry.name === 'search'));
  assert.deepEqual(selected(session, 'old'), kept);
  assert.equal(mainModel(selected(session, 'next')), 'prov/other');
});

test('clear and rebind only affect later inputs', async t => {
  const dataDir = tempDir(t);
  let protocol = new FakeProtocol({ text: 'ok' });
  let server = makeServer(dataDir, protocol, [chatChannel({ configuration: declaredConfiguration() })]);
  const session = create(server);
  const branchId = session.configuration().branchId!;
  const defaults = session.configuration().values;
  session.configure(selection(), { branchId });
  const chosen = await session.submit('chosen', 'question');
  assert.deepEqual(await chosen.wait(), { status: 'completed', output: 'ok' });
  const kept = selected(session, 'chosen');
  session.configure({}, { branchId });
  const cleared = await session.submit('cleared', 'next');
  assert.deepEqual(await cleared.wait(), { status: 'completed', output: 'ok' });
  assert.deepEqual(selected(session, 'chosen'), kept);
  assert.deepEqual(selected(session, 'cleared'), defaults);
  assert.equal(protocol.requests.at(-1)!.payload.model, 'text');
  assert.equal(protocol.requests.at(-1)!.payload.maxOutputTokens, 128);
  assert.ok(toolNames(protocol.requests.at(-1)!).includes('search'));

  session.configure(selection(), { branchId });
  const sessionId = session.sessionId;
  await server.close();
  protocol = new FakeProtocol({ text: 'ok' });
  server = makeServer(dataDir, protocol, [chatChannel({ instructions: 'Chat v2.', configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const restored = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const head = restored.view().branch;
  const available = restored.view().implementation!.availableHash;
  server.rebindSession({ channel: 'chat', sessionId, expectedHead: head, implementationHash: available });
  assert.deepEqual(restored.configuration().values, defaults);
  assert.deepEqual(selected(restored, 'chosen'), kept);
  const later = await restored.submit('rebound', 'next');
  assert.deepEqual(await later.wait(), { status: 'completed', output: 'ok' });
  assert.deepEqual(selected(restored, 'rebound'), defaults);
  assert.equal(protocol.requests.at(-1)!.payload.model, 'text');
  assert.equal(mainModel(selected(restored, 'chosen')), 'prov/other');
});

test('the selection commits with the admission batch or not at all', async t => {
  const dataDir = tempDir(t);
  const protocol = new FakeProtocol({ text: 'ok' });
  const server = makeServer(dataDir, protocol, [chatChannel({ configuration: declaredConfiguration() })]);
  t.after(async () => server.close());
  const session = create(server);
  const branchId = session.configuration().branchId!;
  session.configure(selection(), { branchId });
  const before = readFileSync(pathOf(dataDir, session.sessionId));
  const seq = session.journal.seq;
  let seen: readonly Change[] = [];
  session.journal.append = changes => {
    seen = changes;
    throw new ServiceError('storage-failed', 503);
  };
  await assert.rejects(async () => session.submit('lost', 'question'),
    error => error instanceof ServiceError && error.code === 'storage-failed' && error.status === 503);
  assert.deepEqual(readFileSync(pathOf(dataDir, session.sessionId)), before);
  assert.equal(session.journal.seq, seq);
  assert.ok(!session.journal.records.has('input:lost'));
  assert.ok(!session.submissions.has('lost'));
  assert.ok(!session.interactive!.inputs.has('lost'));
  const admitted = seen.find(change => change.id === 'input:lost')!.value as { selection?: ConfigurationValues };
  assert.ok(admitted.selection !== undefined);
  assert.equal(mainModel(admitted.selection), 'prov/other');
  assert.deepEqual(admitted.selection.knowledge, ['software-engineer/archtecture']);
  assert.ok(seen.some(change => change.id.startsWith('turn:')));
  assert.equal(mainModel(session.configuration().values), 'prov/other');
  assert.equal(protocol.calls, 0);
});

test('an unselected ordinary tool cannot execute even if the model calls it', async t => {
  const dataDir = tempDir(t);
  const protocol = new ScriptedProtocol([
    { toolCalls: [{ id: 'c1', name: 'search', arguments: '{}' }] },
    { text: 'done' },
  ]);
  let searches = 0;
  const search = defineTool({
    name: 'search', description: 'search', parameters: { type: 'object' },
    execute: () => { searches += 1; return { ok: true }; },
  });
  const server = createAgentServer({
    dataDir, channels: [chatChannel({ configuration: declaredConfiguration() })], providers: [RICH],
    registeredTools: [tool('read'), search], authorize: () => true,
    resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => server.close());
  const session = create(server);
  session.configure(selection(), { branchId: session.configuration().branchId });
  const submission = await session.submit('forged', 'question');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' });
  // 选择器只留 read:同一份名单也收窄派发面,模型伪造未提供的调用只得到回执。
  assert.equal(searches, 0);
  const calls = [...session.journal.records]
    .filter(([id]) => id.startsWith('call:'))
    .map(([, value]) => value as { name: string; status: string; error?: { code: string } });
  assert.equal(calls.length, 1);
  assert.equal(calls[0]!.name, 'search');
  assert.equal(calls[0]!.status, 'not-executed');
  assert.equal(calls[0]!.error?.code, 'tool-not-allowed');
});

/** The reference of the last committed answer request of this session. */
function latestAnswerRef(session: Session): string {
  let found = '';
  for (const [id, value] of session.journal.records) {
    if (!id.startsWith('request:') || typeof value !== 'object' || value === null) continue;
    if ((value as { purpose?: string }).purpose === 'answer') found = id.slice('request:'.length);
  }
  assert.ok(found !== '', 'a committed answer request exists');
  return found;
}
