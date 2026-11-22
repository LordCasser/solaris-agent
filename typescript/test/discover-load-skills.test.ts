/** Host-declared skill discovery: snapshot, catalog disclosure, exact load and source closure. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { HEADINGS } from '../src/core/context/compaction.js';
import { declaresSkillLoad, LOAD_SKILL_SCHEMA } from '../src/core/tool/skillTools.js';
import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineTool, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const BODY = 'SKILLBODY_PLAIN_7f3a';
const HOST_DESCRIPTION = '宿主写的说明';
const HOST_WHEN = '宿主写的时机';

function writeSkill(root: string, relative: string, text: string): void {
  const directory = join(root, ...relative.split('/'));
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, 'SKILL.md'), text, 'utf8');
}

function entry(id: string, description = HOST_DESCRIPTION, whenToUse = HOST_WHEN) {
  return { id, description, whenToUse };
}

function declaration(root: string, discoverable: ConfigurationDeclaration['discoverableSkills'], knowledgeIds?: readonly string[]): ConfigurationDeclaration {
  const declared: ConfigurationDeclaration = { discoverableSkills: discoverable };
  if (knowledgeIds !== undefined) declared.knowledge = { directory: root, ids: [...knowledgeIds] };
  return declared;
}

function channel(root: string, discoverable: ConfigurationDeclaration['discoverableSkills'], knowledgeIds?: readonly string[]) {
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat briefly.',
    sampling: { maxOutputTokens: 32 },
    configuration: declaration(root, discoverable, knowledgeIds),
  });
}

function serviceError(error: unknown, code: string, status?: number): boolean {
  return error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);
}

function toolCall(id: string, name: string, argumentsValue: unknown) {
  return { id, name, arguments: JSON.stringify(argumentsValue) };
}

function namesOf(request: { payload: { tools?: readonly { name: string }[] } } | undefined): string[] {
  return request?.payload.tools?.map(tool => tool.name) ?? [];
}

function textOf(request: { payload: { messages: readonly { content: string }[] } } | undefined): string {
  return JSON.stringify(request?.payload.messages ?? []);
}

type Decision = boolean | null;

function open(dataDir: string, defined: ReturnType<typeof defineInteractiveChannel>, protocol = new ScriptedProtocol([{ text: 'ok' }]), decisions = new Map<string, Decision>()): { server: AgentServer; actions: Access[] } {
  const actions: Access[] = [];
  const authorize: Authorize = access => {
    actions.push(access);
    if (access.action === 'read' && access.sources !== undefined && access.sources.length > 0) {
      const key = JSON.stringify(access.sources);
      if (decisions.has(key)) return decisions.get(key) ?? null;
    }
    return true;
  };
  const server = createAgentServer({
    dataDir,
    channels: [defined],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  return { server, actions };
}

function create(server: AgentServer): Session {
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

function records(session: Session, prefix: string): Record<string, unknown>[] {
  const found: Record<string, unknown>[] = [];
  for (const [key, value] of session.journal.records) {
    if (key.startsWith(prefix) && typeof value === 'object' && value !== null) found.push(value as Record<string, unknown>);
  }
  return found;
}

function inputSelection(session: Session, requestId: string): { discoverableSkills?: readonly string[]; knowledge?: readonly string[] } {
  const saved = session.journal.records.get(`input:${requestId}`) as { selection?: { discoverableSkills?: readonly string[]; knowledge?: readonly string[] } };
  return saved.selection ?? {};
}

test('declaration rejects a bad discoverable catalog before any session exists', () => {
  const root = mkdtempSync(join(tmpdir(), 'solaris-discover-decl-'));
  writeSkill(root, 'doc', BODY);
  assert.throws(() => channel(root, { directory: root, entries: [entry('doc'), entry('doc')] }), error => serviceError(error, 'invalid-configuration'));
  assert.throws(() => channel(root, { directory: root, entries: [entry('doc', '   ')] }), error => serviceError(error, 'invalid-configuration'));
  assert.throws(() => channel(root, { directory: root, entries: [{ ...entry('doc'), extra: true } as never] }), error => serviceError(error, 'invalid-configuration'));
  assert.throws(() => channel(root, { directory: root, entries: [entry('doc')], catalogBudgetTokens: 0 }), error => serviceError(error, 'invalid-configuration'));
  assert.throws(() => channel(root, { directory: root, entries: [entry('doc')] }, ['doc']), error => serviceError(error, 'invalid-configuration'));
  rmSync(root, { recursive: true, force: true });
});

test('scan rejects a mismatched id, a symlink and a second directory without writing a session', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-scan-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  symlinkSync(join(root, 'doc'), join(root, 'alias'));
  const defined = channel(root, { directory: root, entries: [entry('Doc')] });
  let server = open(dataDir, defined).server;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  assert.throws(() => create(server), error => serviceError(error, 'invalid-configuration'));
  await server.close();
  const linked = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', sampling: { maxOutputTokens: 32 },
    configuration: { discoverableSkills: { directory: root, entries: [entry('alias')] } },
  });
  const second = createAgentServer({
    dataDir, channels: [linked], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol: new ScriptedProtocol([]),
  }) as AgentServer;
  server = second;
  assert.throws(() => create(second), error => serviceError(error, 'invalid-configuration'));
});

test('discover-only and overlapping knowledge share one snapshot body and hide it from the public view', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-overlap-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'guide', `# 标题\n${BODY}`);
  writeSkill(root, 'other', 'OTHER_BODY');
  const defined = channel(root, { entries: [entry('guide'), entry('other')] }, ['guide']);
  const { server } = open(dataDir, defined);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const view = session.configuration();
  assert.deepEqual(view.options.knowledge, ['guide']);
  assert.deepEqual(view.options.discoverableSkills, ['guide', 'other']);
  assert.equal(JSON.stringify(view).includes(BODY), false);
  assert.equal(JSON.stringify(view).includes(root), false);
  const snapshot = JSON.parse(readFileSync(join(dataDir, 'chat', `${session.sessionId}.skills`), 'utf8')) as { bodies: Record<string, string>; discoverable: unknown[] };
  assert.equal(snapshot.bodies.guide, `# 标题\n${BODY}`);
  assert.equal(snapshot.bodies.other, 'OTHER_BODY');
  assert.equal(Object.keys(snapshot.bodies).length, 2);
  const branchId = view.branchId!;
  assert.throws(() => session.configure({ knowledge: ['other'] }, { branchId }), error => serviceError(error, 'invalid-configuration'));
});

test('explicit empty disables discovery and omitting the field restores the host default', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-select-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  const protocol = new ScriptedProtocol([{ text: 'one' }, { text: 'two' }, { text: 'three' }]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const branchId = session.configuration().branchId!;
  assert.deepEqual(await (await session.submit('first', 'question')).wait(), { status: 'completed', output: 'one' });
  assert.deepEqual(inputSelection(session, 'first').discoverableSkills, ['doc']);
  assert.equal(namesOf(protocol.requests[0]).includes('load_skill'), true);
  assert.equal(textOf(protocol.requests[0]).includes(HOST_DESCRIPTION), true);
  assert.equal(textOf(protocol.requests[0]).includes(BODY), false);
  session.configure({ discoverableSkills: [] }, { branchId });
  assert.deepEqual(inputSelection(session, 'first').discoverableSkills, ['doc']);
  assert.deepEqual(await (await session.submit('second', 'question')).wait(), { status: 'completed', output: 'two' });
  assert.deepEqual(inputSelection(session, 'second').discoverableSkills, []);
  assert.equal(namesOf(protocol.requests[1]).includes('load_skill'), false);
  assert.equal(namesOf(protocol.requests[1]).includes('search_skills'), false);
  session.configure({}, { branchId });
  assert.deepEqual(await (await session.submit('third', 'question')).wait(), { status: 'completed', output: 'three' });
  assert.deepEqual(inputSelection(session, 'third').discoverableSkills, ['doc']);
  assert.equal(namesOf(protocol.requests[2]).includes('load_skill'), true);
});

test('a small catalog lists metadata once and loads only an exact frozen id', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-load-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  const plain = `---\ndescription: 从文件猜的\n---\n${BODY}`;
  writeSkill(root, 'doc', plain);
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('load', 'load_skill', { id: 'doc', extra: true })] },
    { toolCalls: [toolCall('glob', 'load_skill', { id: 'doc*' })] },
    { toolCalls: [toolCall('exact', 'load_skill', { id: 'doc' })] },
    { text: 'done' },
  ]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  assert.deepEqual(await (await session.submit('use', 'question')).wait(), { status: 'completed', output: 'done' });
  assert.deepEqual(namesOf(protocol.requests[0]), ['load_skill']);
  assert.equal(namesOf(protocol.requests[0]).includes('search_skills'), false);
  assert.equal(textOf(protocol.requests[0]).includes(HOST_DESCRIPTION), true);
  assert.equal(textOf(protocol.requests[0]).includes('从文件猜的'), false);
  const loads = records(session, 'call:').filter(record => record.name === 'load_skill');
  assert.deepEqual(loads.map(record => record.status), ['failed', 'failed', 'succeeded']);
  assert.equal(JSON.stringify(loads[0]).includes(BODY), false);
  assert.equal(JSON.stringify(loads[1]).includes(BODY), false);
  assert.equal(JSON.stringify(loads[2]).includes('从文件猜的'), true);
  assert.equal(JSON.stringify(loads[2]).includes(BODY), true);
  assert.equal(JSON.stringify(loads[0]).includes('从文件猜的'), false);
  assert.equal(textOf(protocol.requests[0]).includes(BODY), false);
});

test('a large catalog searches metadata before the next answer may load, and an empty search clears hits', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-search-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'guide', BODY);
  writeSkill(root, 'guide-extra', 'EXTRA_BODY');
  for (const name of ['alpha', 'beta', 'gamma', 'delta']) writeSkill(root, name, `${name}-body`);
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('both', 'search_skills', { query: 'guide' }), toolCall('guess', 'load_skill', { id: 'guide' })] },
    { toolCalls: [toolCall('again', 'search_skills', { query: 'missing-term' })] },
    { text: 'done' },
  ]);
  const defined = channel(root, {
    directory: root,
    entries: [entry('guide'), entry('guide-extra'), entry('alpha'), entry('beta'), entry('gamma'), entry('delta')],
    catalogBudgetTokens: 250,
  });
  const { server } = open(dataDir, defined, protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const outcome = await (await session.submit('search', 'question')).wait();
  assert.equal(outcome.status, 'completed', JSON.stringify(outcome));
  assert.equal(namesOf(protocol.requests[0]).includes('search_skills'), true);
  assert.equal(namesOf(protocol.requests[0]).includes('load_skill'), false);
  assert.equal(textOf(protocol.requests[0]).includes(HOST_DESCRIPTION), false);
  assert.equal(textOf(protocol.requests[0]).includes(BODY), false);
  const firstSearch = records(session, 'call:').find(record => record.name === 'search_skills' && record.status === 'succeeded');
  assert.deepEqual((firstSearch?.skillHits as { id: string }[] | undefined)?.map(hit => hit.id), ['guide', 'guide-extra']);
  const guessed = records(session, 'call:').filter(record => record.name === 'load_skill');
  assert.equal(guessed.length, 1);
  assert.equal(guessed[0]?.status, 'not-executed');
  assert.equal((guessed[0]?.error as { code?: string } | undefined)?.code, 'tool-not-allowed');
  assert.equal(JSON.stringify(guessed).includes(BODY), false);
  assert.equal(namesOf(protocol.requests[1]).includes('load_skill'), true);
  assert.equal(textOf(protocol.requests[1]).includes(BODY), false);
  assert.equal(namesOf(protocol.requests[2]).includes('load_skill'), false);
  assert.equal(textOf(protocol.requests[2]).includes(BODY), false);
});

test('load receipt at 8192 bytes succeeds and one byte over fails without a body', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-size-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  const sized = (id: string, total: number): string => {
    const overhead = Buffer.byteLength(JSON.stringify({ id, body: '' }), 'utf8');
    return 'x'.repeat(total - overhead);
  };
  const fit = sized('fit', 8192);
  const over = sized('over', 8193);
  writeSkill(root, 'fit', fit);
  writeSkill(root, 'over', over);
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('ok', 'load_skill', { id: 'fit' }), toolCall('big', 'load_skill', { id: 'over' })] },
    { text: 'done' },
  ]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('fit'), entry('over')] }), protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  assert.equal((await (await session.submit('size', 'question')).wait()).status, 'completed');
  const loads = records(session, 'call:').filter(record => record.name === 'load_skill');
  const fitted = loads.find(record => JSON.stringify(record.rawArguments).includes('fit'));
  const overflow = loads.find(record => JSON.stringify(record.rawArguments).includes('over'));
  assert.equal(fitted?.status, 'succeeded');
  assert.equal(JSON.stringify(fitted).includes(fit), true);
  assert.equal(overflow?.status, 'failed');
  assert.equal((overflow?.error as { code?: string } | undefined)?.code, 'skill-too-large');
  assert.equal(JSON.stringify(overflow).includes(over), false);
  assert.deepEqual(overflow?.sources, ['skill:over']);
});

test('unread and unknown discoverable ids stay indistinguishable, and a denied id is not disclosed', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-auth-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'public', BODY);
  writeSkill(root, 'secret', 'SECRET_BODY');
  const decisions = new Map<string, Decision>([[JSON.stringify(['skill:secret']), false], [JSON.stringify(['skill:missing']), false]]);
  const protocol = new ScriptedProtocol([{ text: 'ok' }]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('public'), entry('secret', '机密说明')] }), protocol, decisions);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const branchId = session.configuration().branchId!;
  assert.deepEqual(session.configuration().options.discoverableSkills, ['public']);
  assert.equal(JSON.stringify(session.configuration()).includes('secret'), false);
  const before = readFileSync(session.journal.path);
  assert.throws(() => session.configure({ discoverableSkills: ['secret'] }, { branchId }), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => session.configure({ discoverableSkills: ['missing'] }, { branchId }), error => serviceError(error, 'forbidden', 403));
  assert.deepEqual(readFileSync(session.journal.path), before);
  decisions.set(JSON.stringify(['skill:secret']), null);
  assert.throws(() => session.configuration(), error => serviceError(error, 'authorization-unavailable', 503));
  assert.throws(() => session.configure({ discoverableSkills: ['secret'] }, { branchId }), error => serviceError(error, 'authorization-unavailable', 503));
  assert.deepEqual(readFileSync(session.journal.path), before);
  decisions.set(JSON.stringify(['skill:secret']), false);
  assert.deepEqual(await (await session.submit('shown', 'question')).wait(), { status: 'completed', output: 'ok' });
  assert.equal(textOf(protocol.requests[0]).includes('机密说明'), false);
  assert.equal(textOf(protocol.requests[0]).includes('secret'), false);
  assert.equal(textOf(protocol.requests[0]).includes(HOST_DESCRIPTION), true);
  decisions.set(JSON.stringify(['skill:public']), null);
  const blocked = await (await session.submit('blocked', 'question')).wait();
  assert.deepEqual(blocked, { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(records(session, 'request:').some(record => record.owner !== undefined && (record.owner as { submissionId?: string }).submissionId === 'blocked'), false);
});

test('a cold open keeps the snapshot and a damaged catalog is not repaired from disk', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-cold-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  let server = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] })).server;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const sessionId = session.sessionId;
  writeSkill(root, 'doc', 'CHANGED_BODY');
  await server.close();
  server = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), new ScriptedProtocol([
    { toolCalls: [toolCall('exact', 'load_skill', { id: 'doc' })] },
    { text: 'done' },
  ])).server;
  const restored = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal((await (await restored.submit('kept', 'question')).wait()).status, 'completed');
  const loaded = records(restored, 'call:').find(record => record.name === 'load_skill');
  assert.equal(JSON.stringify(loaded).includes(BODY), true);
  assert.equal(JSON.stringify(loaded).includes('CHANGED_BODY'), false);
  const fresh = create(server);
  const protocol = new ScriptedProtocol([{ toolCalls: [toolCall('exact', 'load_skill', { id: 'doc' })] }, { text: 'done' }]);
  await server.close();
  server = createAgentServer({
    dataDir, channels: [channel(root, { directory: root, entries: [entry('doc')] })], providers: [PROVIDER],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  const created = server.openSession({ channel: 'chat', sessionId: fresh.sessionId, principal: PRINCIPAL });
  assert.equal((await (await created.submit('new', 'question')).wait()).status, 'completed');
  assert.equal(JSON.stringify(records(created, 'call:')).includes('CHANGED_BODY'), true);
  const broken = join(dataDir, 'chat', `${created.sessionId}.skills`);
  writeFileSync(broken, JSON.stringify({ version: 1, catalogBudgetTokens: 512, bodies: {}, discoverable: [entry('doc')] }));
  await server.close();
  server = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] })).server;
  assert.throws(() => server.openSession({ channel: 'chat', sessionId: created.sessionId, principal: PRINCIPAL }), error => serviceError(error, 'corrupt-session', 503));
});

test('replacement keeps a large-catalog search instead of listing into the freed window', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-w05-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  const long = '手册'.repeat(400);
  writeSkill(root, 'doc', BODY);
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const protocol = new ScriptedProtocol([{ text: 'a'.repeat(12000) }, { text: summary }, { text: 'after' }]);
  const defined = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', sampling: { maxOutputTokens: 64 },
    configuration: { discoverableSkills: { directory: root, entries: [entry('doc', long)], catalogBudgetTokens: 512 } },
  });
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 64 }] }],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  const first = await (await session.submit('first', 'short')).wait();
  const second = await (await session.submit('second', 'u'.repeat(6000))).wait();
  assert.equal(first.status, 'completed', JSON.stringify(first));
  assert.equal(second.status, 'completed', JSON.stringify(second));
  const fact = records(session, 'compaction:')[0] as { source?: string; replacement?: string; summary?: string };
  assert.equal(typeof fact?.replacement, 'string');
  const replacement = session.journal.records.get(`request:${fact.replacement}`) as { skillDisclosure?: { mode: string }; tools?: { name: string }[]; messages: { content: string }[] };
  const source = session.journal.records.get(`request:${fact.source}`) as { skillDisclosure?: { mode: string } };
  assert.equal(source.skillDisclosure?.mode, 'search');
  assert.equal(replacement.skillDisclosure?.mode, 'search');
  assert.equal(replacement.tools?.some(tool => tool.name === 'search_skills'), true);
  assert.equal(replacement.tools?.some(tool => tool.name === 'load_skill'), false);
  assert.equal(replacement.messages.some(message => message.content.includes(long)), false);
  const summaryRequest = session.journal.records.get(`request:${fact.summary}`) as { tools?: { name: string }[] };
  assert.equal(summaryRequest.tools?.some(tool => tool.name === 'search_skills' || tool.name === 'load_skill') ?? false, false);
});

test('a later denial does not rewrite a delivered load and does not send the skill again', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-revoke-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  const decisions = new Map<string, Decision>();
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('exact', 'load_skill', { id: 'doc' })] },
    { text: 'done' },
    { text: 'should-not-send' },
  ]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), protocol, decisions);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  assert.equal((await (await session.submit('loaded', 'question')).wait()).status, 'completed');
  const delivered = records(session, 'call:').find(record => record.name === 'load_skill');
  const saved = JSON.stringify(delivered);
  assert.equal(saved.includes(BODY), true);
  decisions.set(JSON.stringify(['skill:doc']), false);
  const revoked = await (await session.submit('again', 'question')).wait();
  assert.equal(revoked.status, 'failed');
  assert.equal(protocol.requests.at(-1)?.payload.messages.some(message => message.content.includes('should-not-send')), false);
  assert.equal(protocol.requests.length, 2);
  const still = records(session, 'call:').find(record => record.name === 'load_skill');
  assert.equal(JSON.stringify(still), saved);
});

test('generation does not receive skill tools, and a historical namesake is not the system schema', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-generation-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  const protocol = new ScriptedProtocol([{ text: 'ok' }]);
  const defined = defineGenerationChannel({
    name: 'once', version: '1', model: 'prov/text', instructions: 'Answer.',
    configuration: { discoverableSkills: { directory: root, entries: [entry('doc')] } },
  });
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'once', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('once', 'question')).wait()).status, 'completed');
  assert.equal(namesOf(protocol.requests[0]).includes('load_skill'), false);
  assert.equal(namesOf(protocol.requests[0]).includes('search_skills'), false);
  assert.equal(declaresSkillLoad([LOAD_SKILL_SCHEMA]), true);
  assert.equal(declaresSkillLoad([{ name: 'load_skill', description: 'business', parameters: { type: 'object' } }]), false);
  assert.throws(() => defineTool({ name: 'load_skill', description: 'x', parameters: { type: 'object' }, execute: () => 1 }), error => serviceError(error, 'reserved-tool-name'));
  assert.throws(() => defineTool({ name: 'search_skills', description: 'x', parameters: { type: 'object' }, execute: () => 1 }), error => serviceError(error, 'reserved-tool-name'));
});

const PLANTED_SEARCH = { items: [{ id: 'planted-hit', description: '不是目录', whenToUse: '恢复专用' }] };
const COMMITTED_BODY = 'COMMITTED_BODY_NOT_SNAPSHOT';

function largeCatalog(root: string) {
  writeSkill(root, 'guide', BODY);
  writeSkill(root, 'guide-extra', 'EXTRA_BODY');
  for (const name of ['alpha', 'beta', 'gamma', 'delta']) writeSkill(root, name, `${name}-body`);
  return channel(root, {
    directory: root,
    entries: [entry('guide'), entry('guide-extra'), entry('alpha'), entry('beta'), entry('gamma'), entry('delta')],
    catalogBudgetTokens: 250,
  });
}

/** Copy the journal and skill snapshot. The deployment directory is not part of the copy. */
function frozenVolume(source: Session): string {
  const dir = mkdtempSync(join(tmpdir(), 'solaris-discover-recover-'));
  const target = join(dir, 'chat', basename(source.journal.path));
  mkdirSync(dirname(target), { recursive: true });
  copyFileSync(source.journal.path, target);
  const skills = source.journal.path.replace(/\.jsonl$/, '.skills');
  if (existsSync(skills)) copyFileSync(skills, target.replace(/\.jsonl$/, '.skills'));
  return dir;
}

function journalFile(dir: string): string {
  const name = readdirSync(join(dir, 'chat')).find(entry => entry.endsWith('.jsonl'));
  if (name === undefined) throw new Error('missing journal');
  return join(dir, 'chat', name);
}

/** Rewrite committed values in place. This is the crash shape the live batch never publishes. */
function patchJournal(dir: string, visit: (value: Record<string, unknown>) => void): void {
  const file = journalFile(dir);
  const lines = readFileSync(file, 'utf8').split('\n').filter(line => line.length > 0);
  const rewritten = lines.map(line => {
    const row = JSON.parse(line) as { changes?: { value?: unknown }[] };
    for (const change of row.changes ?? []) {
      if (typeof change.value === 'object' && change.value !== null) visit(change.value as Record<string, unknown>);
    }
    return JSON.stringify(row);
  });
  writeFileSync(file, `${rewritten.join('\n')}\n`);
}

function mutateSnapshot(dir: string): void {
  const file = journalFile(dir).replace(/\.jsonl$/, '.skills');
  const catalog = JSON.parse(readFileSync(file, 'utf8')) as { bodies: Record<string, string> };
  for (const id of Object.keys(catalog.bodies)) catalog.bodies[id] = 'MUTATED_SNAPSHOT';
  writeFileSync(file, JSON.stringify(catalog));
}

function reopen(t: TestContext, dataDir: string, defined: ReturnType<typeof defineInteractiveChannel>, protocol: ScriptedProtocol, decisions = new Map<string, Decision>(), tools: ReturnType<typeof defineTool>[] = []): { server: AgentServer; session: Session; reads: string[] } {
  const reads: string[] = [];
  const server = createAgentServer({
    dataDir,
    channels: [defined],
    providers: [PROVIDER],
    ...(tools.length === 0 ? {} : { registeredTools: tools }),
    authorize: access => {
      if (access.action === 'read' && access.sources !== undefined) reads.push(JSON.stringify(access.sources));
      if (access.action === 'read' && access.sources !== undefined && decisions.has(JSON.stringify(access.sources))) {
        return decisions.get(JSON.stringify(access.sources)) ?? null;
      }
      return true;
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => { await server.close(); });
  const sessionId = basename(journalFile(dataDir), '.jsonl');
  return { server, session: server.createSession({ channel: defined.name, sessionId, principal: PRINCIPAL }), reads };
}

async function until(predicate: () => boolean): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error('expected committed state was not reached');
    await delay(2);
  }
}

test('committed search evidence pairs once and does not reread the directory or borrow another hit', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-recover-search-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  const defined = largeCatalog(root);
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('first', 'search_skills', { query: 'guide' })] },
    { toolCalls: [toolCall('second', 'search_skills', { query: 'zzzz-planted' })] },
    { text: 'done' },
  ]);
  let session: Session | undefined;
  let copied: string | undefined;
  const watched = createAgentServer({
    dataDir,
    channels: [defined],
    providers: [PROVIDER],
    authorize: access => {
      if (copied === undefined && session !== undefined && access.action === 'read' && access.sources?.some(source => source.startsWith('skill:'))) {
        const calls = records(session, 'call:').filter(record => record.name === 'search_skills');
        if (calls.some(record => record.status === 'succeeded') && calls.some(record => record.status === 'running')) copied = frozenVolume(session);
      }
      return true;
    },
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(async () => {
    await watched.close();
    rmSync(temp, { recursive: true, force: true });
    if (copied !== undefined) rmSync(copied, { recursive: true, force: true });
  });
  session = watched.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('search', 'question')).wait()).status, 'completed');
  if (copied === undefined) throw new Error('missing snapshot');
  const snapshot = copied;
  const deadlineCopy = mkdtempSync(join(tmpdir(), 'solaris-discover-deadline-'));
  t.after(() => { rmSync(deadlineCopy, { recursive: true, force: true }); });
  mkdirSync(join(deadlineCopy, 'chat'), { recursive: true });
  for (const name of readdirSync(join(snapshot, 'chat'))) copyFileSync(join(snapshot, 'chat', name), join(deadlineCopy, 'chat', name));
  const bareCopy = mkdtempSync(join(tmpdir(), 'solaris-discover-unknown-'));
  t.after(() => { rmSync(bareCopy, { recursive: true, force: true }); });
  mkdirSync(join(bareCopy, 'chat'), { recursive: true });
  for (const name of readdirSync(join(snapshot, 'chat'))) copyFileSync(join(snapshot, 'chat', name), join(bareCopy, 'chat', name));
  patchJournal(snapshot, value => {
    if (value.name === 'search_skills' && value.status === 'running') value.evidence = { value: PLANTED_SEARCH };
  });
  patchJournal(deadlineCopy, value => {
    if (value.name === 'search_skills' && value.status === 'running') value.evidence = { value: PLANTED_SEARCH };
    if (value.name === undefined && value.status === 'running' && value.requestId === 'search') value.deadlineAt = '2000-01-01T00:00:00.000Z';
  });
  mutateSnapshot(snapshot);
  rmSync(root, { recursive: true, force: true });

  const siblingProtocol = new ScriptedProtocol([
    { toolCalls: [toolCall('other', 'search_skills', { query: 'guide' })] },
    { text: 'done' },
  ]);
  const siblingRoot = mkdtempSync(join(tmpdir(), 'solaris-discover-sibling-'));
  writeSkill(siblingRoot, 'guide', 'SIBLING_BODY');
  const sibling = largeCatalog(siblingRoot);
  const siblingServer = createAgentServer({
    dataDir: join(temp, 'sibling'), channels: [sibling], providers: [PROVIDER], authorize: () => true, resolveCredential: () => 'secret', protocol: siblingProtocol,
  }) as AgentServer;
  t.after(async () => { await siblingServer.close(); rmSync(siblingRoot, { recursive: true, force: true }); });
  const siblingSession = siblingServer.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await siblingSession.submit('sib', 'question')).wait()).status, 'completed');
  const siblingHit = records(siblingSession, 'call:').find(record => record.name === 'search_skills');
  assert.equal(JSON.stringify(siblingHit).includes('guide'), true);

  const coldProtocol = new ScriptedProtocol([{ text: 'should-not-sample' }]);
  const coldDecisions = new Map<string, boolean | null>([[JSON.stringify(['skill:planted-hit']), false]]);
  const cold = reopen(t, snapshot, defined, coldProtocol, coldDecisions);
  assert.equal(coldProtocol.requests.length, 0);
  cold.session.messages();
  cold.session.activity();
  const visible = cold.session.configuration();
  assert.equal(JSON.stringify(visible).includes('MUTATED_SNAPSHOT'), false);
  assert.equal(JSON.stringify(visible).includes(root), false);
  const baseline = cold.reads.length;
  assert.equal(coldProtocol.requests.length, 0);
  cold.session.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal(cold.reads.length, baseline);
  const paired = records(cold.session, 'call:').find(record => JSON.stringify(record.rawArguments).includes('zzzz-planted'));
  assert.equal(paired?.status, 'succeeded');
  assert.deepEqual(paired?.sources, ['skill:planted-hit']);
  assert.deepEqual(paired?.skillHits, PLANTED_SEARCH.items);
  assert.throws(() => cold.session.messages(), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => cold.session.readToolValue({ requestId: 'search', conversationId: 'main', callRef: String(paired?.callRef), field: 'evidence' }), error => serviceError(error, 'forbidden', 403));
  coldDecisions.clear();
  const receipt = cold.session.messages().messages.find(message => message.role === 'tool' && message.callRef === paired?.callRef);
  assert.equal(receipt?.content, JSON.stringify(PLANTED_SEARCH));
  assert.deepEqual(JSON.parse(cold.session.readToolValue({ requestId: 'search', conversationId: 'main', callRef: String(paired?.callRef), field: 'evidence' }).text), PLANTED_SEARCH);
  assert.equal(JSON.stringify(paired).includes('MUTATED_SNAPSHOT'), false);
  assert.equal(JSON.stringify(receipt).includes('SIBLING_BODY'), false);
  const earlier = records(cold.session, 'call:').find(record => record.name === 'search_skills' && record.callRef !== paired?.callRef);
  assert.deepEqual((earlier?.skillHits as { id: string }[] | undefined)?.map(hit => hit.id), ['guide', 'guide-extra']);

  const unknownProtocol = new ScriptedProtocol([{ text: 'no' }]);
  const unknown = reopen(t, bareCopy, defined, unknownProtocol);
  unknown.session.recover();
  assert.equal(unknownProtocol.requests.length, 0);
  const lost = records(unknown.session, 'call:').find(record => JSON.stringify(record.rawArguments).includes('zzzz-planted'));
  assert.equal(lost?.status, 'failed');
  assert.equal((lost?.error as { code?: string } | undefined)?.code, 'result-unknown');
  assert.equal(lost?.skillHits, undefined);
  assert.equal(JSON.stringify(unknown.session.messages()).includes('planted-hit'), false);

  const expiredProtocol = new ScriptedProtocol([{ text: 'no' }]);
  const expired = reopen(t, deadlineCopy, defined, expiredProtocol);
  expired.session.recover();
  assert.equal(expiredProtocol.requests.length, 0);
  const closed = records(expired.session, 'call:').find(record => JSON.stringify(record.rawArguments).includes('zzzz-planted'));
  assert.equal(closed?.status, 'failed');
  assert.equal((closed?.error as { code?: string } | undefined)?.code, 'deadline');
  assert.equal(closed?.skillHits, undefined);
  assert.equal(JSON.stringify(expired.session.messages()).includes('planted-hit'), false);
});

test('committed load evidence pairs without reading the snapshot again', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-recover-load-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  const defined = channel(root, { directory: root, entries: [entry('doc')] });
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('exact', 'load_skill', { id: 'doc' })] },
    { text: 'done' },
  ]);
  let session: Session | undefined;
  let copied: string | undefined;
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [PROVIDER],
    authorize: access => {
      if (copied === undefined && session !== undefined && access.action === 'read' && access.sources?.includes('skill:doc')
        && records(session, 'call:').some(record => record.name === 'load_skill' && record.status === 'running')) {
        copied = frozenVolume(session);
      }
      return true;
    },
    resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
    if (copied !== undefined) rmSync(copied, { recursive: true, force: true });
  });
  session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('loaded', 'question')).wait()).status, 'completed');
  if (copied === undefined) throw new Error('missing snapshot');
  patchJournal(copied, value => {
    if (value.name === 'load_skill' && value.status === 'running') value.evidence = { value: { id: 'doc', body: COMMITTED_BODY } };
  });
  mutateSnapshot(copied);
  rmSync(root, { recursive: true, force: true });
  const coldProtocol = new ScriptedProtocol([{ text: 'should-not-sample' }]);
  const coldDecisions = new Map<string, boolean | null>([[JSON.stringify(['skill:doc']), false]]);
  const cold = reopen(t, copied, defined, coldProtocol, coldDecisions);
  const skillsFile = journalFile(copied).replace(/\.jsonl$/, '.skills');
  const snapshotBytes = readFileSync(skillsFile);
  assert.throws(() => cold.session.messages(), error => serviceError(error, 'forbidden', 403));
  cold.session.activity();
  const skillReads = () => cold.reads.filter(item => item.includes('skill:')).length;
  const beforeRecover = skillReads();
  assert.equal(coldProtocol.requests.length, 0);
  cold.session.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal(skillReads(), beforeRecover);
  assert.deepEqual(readFileSync(skillsFile), snapshotBytes);
  const paired = records(cold.session, 'call:').find(record => record.name === 'load_skill');
  assert.equal(paired?.status, 'succeeded');
  assert.deepEqual(paired?.sources, ['skill:doc']);
  assert.equal(JSON.stringify(paired?.evidence), JSON.stringify({ value: { id: 'doc', body: COMMITTED_BODY } }));
  assert.throws(() => cold.session.messages(), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => cold.session.toolFacts({ requestId: 'loaded', conversationId: 'main' }), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => cold.session.readToolValue({ requestId: 'loaded', conversationId: 'main', callRef: String(paired?.callRef), field: 'evidence' }), error => serviceError(error, 'forbidden', 403));
  coldDecisions.clear();
  const receipt = cold.session.messages().messages.find(message => message.role === 'tool');
  assert.equal(receipt?.content, JSON.stringify({ id: 'doc', body: COMMITTED_BODY }));
  assert.equal(JSON.stringify(cold.session.messages()).includes('MUTATED_SNAPSHOT'), false);
  assert.equal(JSON.stringify(cold.session.messages()).includes(BODY), false);
  assert.deepEqual(JSON.parse(cold.session.readToolValue({ requestId: 'loaded', conversationId: 'main', callRef: String(paired?.callRef), field: 'evidence' }).text), { id: 'doc', body: COMMITTED_BODY });
});

test('a historical ordinary load_skill is not rebound to the system loader', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-namesake-'));
  const dataDir = join(temp, 'data');
  const defined = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', tools: ['work'],
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('biz', 'work', { note: 'keep' })] },
    { text: 'done' },
  ]);
  let session: Session | undefined;
  let copied: string | undefined;
  let ran = 0;
  const work = defineTool({
    name: 'work',
    description: 'Business work.',
    parameters: { type: 'object', properties: { note: { type: 'string' } }, required: ['note'], additionalProperties: false },
    execute: () => {
      ran += 1;
      if (copied === undefined && session !== undefined) copied = frozenVolume(session);
      return { note: 'ran' };
    },
  });
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [PROVIDER], registeredTools: [work], authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
    if (copied !== undefined) rmSync(copied, { recursive: true, force: true });
  });
  session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.equal((await (await session.submit('old', 'question')).wait()).status, 'completed');
  if (copied === undefined) throw new Error('missing snapshot');
  assert.equal(ran, 1);
  patchJournal(copied, value => {
    if (value.name === 'work' && value.status === 'running') {
      value.name = 'load_skill';
      value.evidence = { value: { id: 'doc', body: 'LEAK_BODY' } };
    }
    if (value.role === 'assistant' && Array.isArray(value.toolCalls)) {
      for (const call of value.toolCalls) {
        if (typeof call === 'object' && call !== null && (call as { name?: string }).name === 'work') (call as { name: string }).name = 'load_skill';
      }
    }
    if (Array.isArray(value.tools)) {
      for (const tool of value.tools) {
        if (typeof tool === 'object' && tool !== null && (tool as { name?: string }).name === 'work') {
          (tool as { name: string; description: string }).name = 'load_skill';
          (tool as { description: string }).description = 'business loader';
        }
      }
    }
  });
  const coldProtocol = new ScriptedProtocol([{ text: 'should-not-sample' }]);
  let again = 0;
  const coldTool = defineTool({
    name: 'work',
    description: 'Business work.',
    parameters: { type: 'object', properties: { note: { type: 'string' } }, required: ['note'], additionalProperties: false },
    execute: () => { again += 1; return { note: 'again' }; },
  });
  const cold = reopen(t, copied, defined, coldProtocol, new Map(), [coldTool]);
  assert.equal(coldProtocol.requests.length, 0);
  cold.session.messages();
  cold.session.activity();
  cold.session.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.equal(again, 0);
  assert.equal(ran, 1);
  const call = records(cold.session, 'call:').find(record => record.name === 'load_skill');
  assert.equal(call?.status, 'failed');
  assert.equal((call?.error as { code?: string } | undefined)?.code, 'result-unknown');
  assert.equal(call?.skillHits, undefined);
  assert.equal(JSON.stringify(cold.session.messages()).includes('LEAK_BODY'), false);
});

test('a skill barrier waits for its own pairing, and a stop discards a late skill result', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-barrier-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'guide', BODY);
  writeSkill(root, 'guide-extra', 'EXTRA_BODY');
  for (const name of ['alpha', 'beta', 'gamma', 'delta']) writeSkill(root, name, `${name}-body`);
  const defined = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', sampling: { maxOutputTokens: 32 },
    tools: ['work'], limits: { maxConcurrentTools: 2 },
    configuration: {
      discoverableSkills: {
        directory: root,
        entries: [entry('guide'), entry('guide-extra'), entry('alpha'), entry('beta'), entry('gamma'), entry('delta')],
        catalogBudgetTokens: 250,
      },
    },
  });
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const work = defineTool({
    name: 'work',
    description: 'Do one unit of work.',
    parameters: { type: 'object', properties: { n: { type: 'number' } }, required: ['n'], additionalProperties: false },
    execute: async args => {
      const n = (args as { n: number }).n;
      started.push(n);
      await gate.promise;
      return { n };
    },
  });
  let session: Session | undefined;
  let cancellation: Promise<unknown> | undefined;
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('w0', 'work', { n: 0 }), toolCall('find', 'search_skills', { query: 'guide' }), toolCall('w1', 'work', { n: 1 })] },
  ]);
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [PROVIDER], registeredTools: [work],
    authorize: access => {
      if (cancellation === undefined && session !== undefined && access.action === 'read' && access.sources?.includes('skill:guide')
        && records(session, 'call:').some(record => record.name === 'search_skills' && record.status === 'running')) {
        cancellation = session.cancel();
      }
      return true;
    },
    resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    gate.resolve();
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('barrier', 'question');
  await until(() => started.includes(0));
  assert.deepEqual(started, [0]);
  assert.equal(records(session, 'call:').some(record => record.name === 'search_skills' && record.status === 'succeeded'), false);
  gate.resolve();
  assert.equal((await submission.wait()).status, 'cancelled');
  if (cancellation !== undefined) await cancellation;
  assert.deepEqual(started, [0]);
  const search = records(session, 'call:').find(record => record.name === 'search_skills');
  assert.equal(search?.status, 'failed');
  assert.equal((search?.error as { code?: string } | undefined)?.code, 'cancelled');
  assert.equal(search?.skillHits, undefined);
  assert.equal(JSON.stringify(search).includes(HOST_DESCRIPTION), false);
  const works = records(session, 'call:').filter(record => record.name === 'work');
  const finished = works.find(record => String(record.rawArguments).includes('"n":0'));
  const waiting = works.find(record => String(record.rawArguments).includes('"n":1'));
  assert.equal(finished?.status, 'succeeded');
  assert.equal(waiting?.status, 'not-executed');
  assert.equal((waiting?.error as { code?: string } | undefined)?.code, 'cancelled');
  const saved = readFileSync(session.journal.path, 'utf8');
  await delay(20);
  assert.equal(readFileSync(session.journal.path, 'utf8'), saved);
  assert.equal(protocol.calls, 1);
});

test('cancelling an unsafe group leaves the following skill barrier unexecuted', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-stop-shape-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'guide', BODY);
  for (const name of ['alpha', 'beta', 'gamma', 'delta', 'guide-extra']) writeSkill(root, name, `${name}-body`);
  const defined = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', sampling: { maxOutputTokens: 32 },
    tools: ['work'], limits: { maxConcurrentTools: 2 },
    configuration: {
      discoverableSkills: {
        directory: root,
        entries: [entry('guide'), entry('guide-extra'), entry('alpha'), entry('beta'), entry('gamma'), entry('delta')],
        catalogBudgetTokens: 250,
      },
    },
  });
  const gate = Promise.withResolvers<void>();
  const started: number[] = [];
  const work = defineTool({
    name: 'work',
    description: 'Do one unit of work.',
    parameters: { type: 'object', properties: { n: { type: 'number' } }, required: ['n'], additionalProperties: false },
    execute: async args => {
      started.push((args as { n: number }).n);
      await gate.promise;
      return { n: (args as { n: number }).n, late: true };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [toolCall('w0', 'work', { n: 0 }), toolCall('w1', 'work', { n: 1 }), toolCall('find', 'search_skills', { query: 'guide' }), toolCall('w2', 'work', { n: 2 })] },
  ]);
  const server = createAgentServer({
    dataDir, channels: [defined], providers: [PROVIDER], registeredTools: [work], authorize: () => true, resolveCredential: () => 'secret', protocol,
  }) as AgentServer;
  t.after(async () => {
    gate.resolve();
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('shape', 'question');
  await until(() => started.length === 2);
  assert.deepEqual(started.slice().sort(), [0, 1]);
  await session.cancel();
  gate.resolve();
  assert.equal((await submission.wait()).status, 'cancelled');
  await delay(20);
  const calls = records(session, 'call:');
  const byName = (name: string) => calls.filter(record => record.name === name);
  assert.deepEqual(byName('work').map(record => [record.status, (record.error as { code?: string } | undefined)?.code]), [
    ['failed', 'cancelled'], ['failed', 'cancelled'], ['not-executed', 'cancelled'],
  ]);
  assert.equal(byName('work').every(record => record.evidence === undefined), true);
  assert.deepEqual(byName('search_skills').map(record => [record.status, (record.error as { code?: string } | undefined)?.code]), [
    ['not-executed', 'cancelled'],
  ]);
  assert.equal(byName('search_skills')[0]?.skillHits, undefined);
  assert.equal(JSON.stringify(calls).includes('late'), false);
  assert.deepEqual(started.slice().sort(), [0, 1]);
  assert.equal(protocol.calls, 1);
});

test('rebind and read-only queries do not rescan the skill directory or sample', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-rebind-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  writeSkill(root, 'doc', BODY);
  const protocol = new ScriptedProtocol([{ text: 'ok' }, { text: 'should-not-sample' }]);
  const { server } = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const session = create(server);
  assert.equal((await (await session.submit('idle', 'question')).wait()).status, 'completed');
  await session.whenIdle();
  const skills = session.journal.path.replace(/\.jsonl$/, '.skills');
  const before = readFileSync(skills);
  const calls = protocol.calls;
  rmSync(root, { recursive: true, force: true });
  session.messages();
  session.activity();
  const view = session.configuration();
  assert.deepEqual(view.options.discoverableSkills, ['doc']);
  assert.equal(JSON.stringify(view).includes(BODY), false);
  const branch = session.safePoints().branch;
  const hash = session.viewProjection().implementation?.availableHash;
  assert.equal(typeof hash, 'string');
  session.rebind({ expectedHead: branch, implementationHash: hash });
  assert.equal(protocol.calls, calls);
  assert.deepEqual(readFileSync(skills), before);
  await server.close();
  const coldProtocol = new ScriptedProtocol([{ text: 'should-not-sample' }]);
  const restored = open(dataDir, channel(root, { directory: root, entries: [entry('doc')] }), coldProtocol).server;
  const cold = restored.openSession({ channel: 'chat', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.equal(coldProtocol.requests.length, 0);
  cold.messages();
  cold.activity();
  cold.recover();
  assert.equal(coldProtocol.requests.length, 0);
  assert.deepEqual(readFileSync(skills), before);
});

test('milestone main chain: discoverableSkills small/large catalog, too-large, revocation, W-05, cold reopen/rebind, and recovery matrix', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-milestone-'));
  const dataDir = join(temp, 'data');
  const root = join(temp, 'skills');
  t.after(() => { rmSync(temp, { recursive: true, force: true }); });

  const plainBody = 'PLAIN_NO_FRONTMATTER_7a1b\nNo YAML header here.';
  const refundBody = 'REFUND_BODY_2c3d';
  const hugeSeed = '中"\\';
  const overhead = Buffer.byteLength(JSON.stringify({ id: 'ops/huge', body: hugeSeed }), 'utf8');
  const hugeBody = `${hugeSeed}${'H'.repeat(8193 - overhead)}`;
  assert.equal(Buffer.byteLength(JSON.stringify({ id: 'ops/huge', body: hugeBody }), 'utf8'), 8193);

  writeSkill(root, 'plain/guide', plainBody);
  writeSkill(root, 'sales/refund', refundBody);
  writeSkill(root, 'ops/huge', hugeBody);
  for (const name of ['alpha', 'beta', 'gamma', 'delta']) writeSkill(root, name, `FILLER_${name}_BODY`);

  const defined = channel(root, {
    directory: root,
    entries: [
      entry('plain/guide', 'Plain guide without frontmatter', 'When reading plain guide'),
      entry('sales/refund', 'Refund review steps', 'When handling refund requests'),
      entry('ops/huge', 'Oversized operations manual', 'When checking huge manual'),
      entry('alpha', 'Alpha filler entry', 'Alpha scenario'),
      entry('beta', 'Beta filler entry', 'Beta scenario'),
      entry('gamma', 'Gamma filler entry', 'Gamma scenario'),
      entry('delta', 'Delta filler entry', 'Delta scenario'),
    ],
    catalogBudgetTokens: 260,
  });

  const decisions = new Map<string, Decision>();
  const protocol = new ScriptedProtocol([
    // Phase 1: 小目录一次列全 -> 精确加载 plain/guide（无 frontmatter）
    { toolCalls: [toolCall('sm1', 'load_skill', { id: 'plain/guide' })] },
    { text: 'small-ok' },
    // Phase 2: 大目录先 search_skills + 同批猜名拒绝 -> 下一轮加载 sales/refund 并搜索 ops/huge -> 下轮加载 ops/huge 落 skill-too-large
    { toolCalls: [toolCall('lg-search', 'search_skills', { query: 'refund' }), toolCall('lg-guess', 'load_skill', { id: 'sales/refund' })] },
    { toolCalls: [toolCall('lg-load', 'load_skill', { id: 'sales/refund' }), toolCall('lg-search-huge', 'search_skills', { query: 'huge' })] },
    { toolCalls: [toolCall('lg-huge', 'load_skill', { id: 'ops/huge' })] },
    { text: 'large-ok' },
    // Phase 3: 撤权后新轮（零派发）
    { text: 'must-not-dispatch-revoked' },
  ]);
  const { server } = open(dataDir, defined, protocol, decisions);
  let activeServer: AgentServer | undefined = server;
  t.after(async () => { if (activeServer !== undefined) await activeServer.close(); });

  const session = create(server);
  const branchId = session.configuration().branchId!;

  // 1) 小目录一次列全与精确加载（目录标签不注入正文）
  session.configure({ discoverableSkills: ['plain/guide', 'sales/refund'] }, { branchId });
  assert.deepEqual(await (await session.submit('m-small', 'q-small')).wait(), { status: 'completed', output: 'small-ok' });
  assert.equal(protocol.requests.length, 2);
  assert.equal(namesOf(protocol.requests[0]).includes('load_skill'), true);
  assert.equal(namesOf(protocol.requests[0]).includes('search_skills'), false);
  const req0Text = textOf(protocol.requests[0]);
  assert.equal(req0Text.includes('plain/guide'), true);
  assert.equal(req0Text.includes('sales/refund'), true);
  assert.equal(req0Text.includes(plainBody), false);
  assert.equal(req0Text.includes(refundBody), false);
  const req1Text = textOf(protocol.requests[1]);
  assert.equal(req1Text.split('PLAIN_NO_FRONTMATTER_7a1b').length - 1, 1);
  assert.equal(req1Text.includes(refundBody), false);

  // 2) 大目录触发 search_skills、同批猜名拒绝、下一轮精确加载、超大正文 skill-too-large 零正文
  session.configure({}, { branchId });
  assert.deepEqual(await (await session.submit('m-large', 'q-large')).wait(), { status: 'completed', output: 'large-ok' });
  assert.equal(protocol.requests.length, 6);
  assert.equal(namesOf(protocol.requests[2]).includes('search_skills'), true);
  assert.equal(namesOf(protocol.requests[2]).includes('load_skill'), false);
  assert.equal(textOf(protocol.requests[2]).includes(refundBody), false);
  assert.equal(namesOf(protocol.requests[3]).includes('search_skills'), true);
  assert.equal(namesOf(protocol.requests[3]).includes('load_skill'), true);
  assert.equal(textOf(protocol.requests[4]).split(refundBody).length - 1, 1);

  const allCalls = records(session, 'call:');
  const guessCall = allCalls.find(c => c.name === 'load_skill' && c.status === 'not-executed');
  assert.equal((guessCall?.error as { code?: string } | undefined)?.code, 'tool-not-allowed');
  const hugeCall = allCalls.find(c => c.name === 'load_skill' && c.status === 'failed');
  assert.equal((hugeCall?.error as { code?: string } | undefined)?.code, 'skill-too-large');
  assert.equal(JSON.stringify(hugeCall).includes('HHHHHH'), false);
  assert.equal(JSON.stringify(hugeCall).includes('artifact'), false);
  assert.equal(Array.isArray(hugeCall?.sources) && hugeCall.sources.includes('skill:ops/huge'), true);
  const refundCall = allCalls.find(c => c.name === 'load_skill' && c.status === 'succeeded' && JSON.stringify(c).includes(refundBody));
  const refundSearch = allCalls.find(c => c.name === 'search_skills' && c.status === 'succeeded' && JSON.stringify(c).includes('sales/refund'));
  assert.ok(refundCall !== undefined && refundSearch !== undefined);
  const savedRefundReceipt = JSON.stringify(refundCall);
  // 授权放行时公开读取 search_skills/load_skill 均正常交付（防修过头）
  assert.equal(session.toolFacts({ requestId: 'm-large', conversationId: 'main' }).items.some(item => item.callRef === refundCall.callRef), true);
  assert.deepEqual(JSON.parse(session.readToolValue({ requestId: 'm-large', conversationId: 'main', callRef: String(refundCall.callRef), field: 'evidence' }).text), { id: 'sales/refund', body: refundBody });
  assert.equal((JSON.parse(session.readToolValue({ requestId: 'm-large', conversationId: 'main', callRef: String(refundSearch.callRef), field: 'evidence' }).text) as { items: { id: string }[] }).items[0]?.id, 'sales/refund');

  // 3) 撤权 sales/refund：配置隐藏、衍生交付拒（403）零泄露、旧回执不改写；独立会话目录与加载零泄露
  decisions.set(JSON.stringify(['skill:sales/refund']), false);
  const revokedCfg = session.configuration();
  assert.equal(revokedCfg.options.discoverableSkills?.includes('sales/refund') ?? false, false);
  assert.equal(revokedCfg.values.discoverableSkills?.includes('sales/refund') ?? false, false);
  assert.throws(() => session.messages(), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => session.toolFacts({ requestId: 'm-large', conversationId: 'main' }), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => session.readToolValue({ requestId: 'm-large', conversationId: 'main', callRef: String(refundCall.callRef), field: 'evidence' }), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => session.readToolValue({ requestId: 'm-large', conversationId: 'main', callRef: String(refundSearch.callRef), field: 'evidence' }), error => serviceError(error, 'forbidden', 403));
  assert.equal((await (await session.submit('m-revoked', 'after-revoke')).wait()).status, 'failed');
  assert.equal(protocol.requests.length, 6);
  const stillRefund = records(session, 'call:').find(c => c.callRef === refundCall.callRef);
  assert.equal(JSON.stringify(stillRefund), savedRefundReceipt);

  const isoProtocol = new ScriptedProtocol([
    { toolCalls: [toolCall('iso-s', 'search_skills', { query: 'refund' })] },
    { text: 'iso-done' },
  ]);
  const isoServer = createAgentServer({
    dataDir: join(temp, 'iso-data'),
    channels: [defined],
    providers: [PROVIDER],
    authorize: access => !(access.action === 'read' && access.sources?.includes('skill:sales/refund')),
    resolveCredential: () => 'secret',
    protocol: isoProtocol,
  }) as AgentServer;
  t.after(async () => { await isoServer.close(); });
  const iso = create(isoServer);
  assert.deepEqual(await (await iso.submit('iso-1', 'find refund')).wait(), { status: 'completed', output: 'iso-done' });
  const isoSearch = records(iso, 'call:').find(c => c.name === 'search_skills');
  assert.deepEqual(isoSearch?.skillHits, []);
  assert.equal(JSON.stringify(iso.messages()).includes('sales/refund'), false);
  assert.equal(JSON.stringify(iso.messages()).includes(refundBody), false);
  await isoServer.close();

  // 4) 冷开重开快照稳定、重绑与只读轮询零重扫
  decisions.clear();
  await session.whenIdle();
  const skillsFile = session.journal.path.replace(/\.jsonl$/, '.skills');
  const beforeSnapshot = readFileSync(skillsFile);
  const sessionId = session.sessionId;
  writeSkill(root, 'plain/guide', 'DISK_MUTATED_SHOULD_NOT_APPEAR');
  rmSync(root, { recursive: true, force: true });
  await server.close();
  activeServer = undefined;

  const coldProtocol = new ScriptedProtocol([
    { toolCalls: [toolCall('cold-ld', 'load_skill', { id: 'plain/guide' })] },
    { text: 'cold-ok' },
  ]);
  const coldServer = open(dataDir, defined, coldProtocol).server;
  t.after(async () => { await coldServer.close(); });
  const cold = coldServer.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(coldProtocol.requests.length, 0);
  cold.activity();
  cold.messages();
  assert.equal(cold.configuration().options.discoverableSkills?.includes('plain/guide'), true);
  const coldBranch = cold.safePoints().branch;
  const coldBranchId = cold.configuration().branchId!;
  const availHash = cold.viewProjection().implementation?.availableHash;
  assert.equal(typeof availHash, 'string');
  cold.rebind({ expectedHead: coldBranch, implementationHash: availHash! });
  assert.equal(coldProtocol.requests.length, 0);
  assert.deepEqual(readFileSync(skillsFile), beforeSnapshot);
  cold.configure({ discoverableSkills: ['plain/guide'] }, { branchId: coldBranchId });
  assert.deepEqual(await (await cold.submit('m-cold', 'reload')).wait(), { status: 'completed', output: 'cold-ok' });
  const coldMsgs = JSON.stringify(cold.messages());
  assert.equal(coldMsgs.includes('PLAIN_NO_FRONTMATTER_7a1b'), true);
  assert.equal(coldMsgs.includes('DISK_MUTATED_SHOULD_NOT_APPEAR'), false);
  await coldServer.close();

  // 5) W-05 采用后 replacement 保持原披露模式
  const w05Root = join(temp, 'w05-skills');
  const longDesc = '手册'.repeat(400);
  writeSkill(w05Root, 'doc', plainBody);
  const summary = HEADINGS.map(heading => `${heading}\n无记录`).join('\n');
  const w05Protocol = new ScriptedProtocol([{ text: 'a'.repeat(12000) }, { text: summary }, { text: 'w05-after' }]);
  const w05Channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', sampling: { maxOutputTokens: 64 },
    configuration: { discoverableSkills: { directory: w05Root, entries: [entry('doc', longDesc)], catalogBudgetTokens: 512 } },
  });
  const w05Server = createAgentServer({
    dataDir: join(temp, 'w05-data'), channels: [w05Channel],
    providers: [{ ...PROVIDER, models: [{ id: 'text', contextTokens: 6000, maxOutputTokens: 64 }] }],
    authorize: () => true, resolveCredential: () => 'secret', protocol: w05Protocol,
  }) as AgentServer;
  t.after(async () => { await w05Server.close(); });
  const w05 = create(w05Server);
  assert.equal((await (await w05.submit('w1', 'short')).wait()).status, 'completed');
  assert.equal((await (await w05.submit('w2', 'u'.repeat(6000))).wait()).status, 'completed');
  const fact = records(w05, 'compaction:')[0] as { source?: string; replacement?: string };
  const srcReq = w05.journal.records.get(`request:${fact.source}`) as { skillDisclosure?: { mode: string } };
  const repReq = w05.journal.records.get(`request:${fact.replacement}`) as { skillDisclosure?: { mode: string }; tools?: { name: string }[] };
  assert.equal(srcReq.skillDisclosure?.mode, 'search');
  assert.equal(repReq.skillDisclosure?.mode, 'search');
  assert.equal(repReq.tools?.some(tool => tool.name === 'search_skills'), true);
  assert.equal(repReq.tools?.some(tool => tool.name === 'load_skill'), false);
  await w05Server.close();

  // 6) 恢复矩阵抽查：已提交证据补配对一次、无证据 result-unknown、历史同名不重绑
  const recRoot = join(temp, 'rec-skills');
  const recChannel = largeCatalog(recRoot);
  let recSession: Session | undefined;
  let recCopied: string | undefined;
  const recServer = createAgentServer({
    dataDir: join(temp, 'rec-data'),
    channels: [recChannel],
    providers: [PROVIDER],
    authorize: access => {
      if (recCopied === undefined && recSession !== undefined && access.action === 'read' && access.sources?.some(s => s.startsWith('skill:'))) {
        if (records(recSession, 'call:').some(r => r.name === 'search_skills' && r.status === 'running')) {
          recCopied = frozenVolume(recSession);
        }
      }
      return true;
    },
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([
      { toolCalls: [toolCall('r-s', 'search_skills', { query: 'guide' })] },
      { text: 'rec-done' },
    ]),
  }) as AgentServer;
  t.after(async () => {
    await recServer.close();
    if (recCopied !== undefined) rmSync(recCopied, { recursive: true, force: true });
  });
  recSession = create(recServer);
  assert.equal((await (await recSession.submit('rec-1', 'q')).wait()).status, 'completed');
  await recServer.close();
  assert.ok(recCopied !== undefined);

  const evVol = mkdtempSync(join(tmpdir(), 'solaris-ms-ev-'));
  const unkVol = mkdtempSync(join(tmpdir(), 'solaris-ms-unk-'));
  t.after(() => {
    rmSync(evVol, { recursive: true, force: true });
    rmSync(unkVol, { recursive: true, force: true });
  });
  for (const dst of [evVol, unkVol]) {
    mkdirSync(join(dst, 'chat'), { recursive: true });
    for (const name of readdirSync(join(recCopied, 'chat'))) {
      copyFileSync(join(recCopied, 'chat', name), join(dst, 'chat', name));
    }
  }
  patchJournal(evVol, value => {
    if (value.name === 'search_skills' && value.status === 'running') value.evidence = { value: PLANTED_SEARCH };
  });
  mutateSnapshot(evVol);
  rmSync(recRoot, { recursive: true, force: true });

  const evCold = reopen(t, evVol, recChannel, new ScriptedProtocol([{ text: 'no' }]));
  evCold.session.recover();
  const paired = records(evCold.session, 'call:').find(r => r.name === 'search_skills');
  assert.equal(paired?.status, 'succeeded');
  assert.deepEqual(paired?.skillHits, PLANTED_SEARCH.items);

  const unkCold = reopen(t, unkVol, recChannel, new ScriptedProtocol([{ text: 'no' }]));
  unkCold.session.recover();
  const lost = records(unkCold.session, 'call:').find(r => r.name === 'search_skills');
  assert.equal(lost?.status, 'failed');
  assert.equal((lost?.error as { code?: string } | undefined)?.code, 'result-unknown');
  assert.equal(lost?.skillHits, undefined);

  // 历史同名普通 load_skill 不重绑系统加载器
  const nsChannel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.', tools: ['work'],
  });
  let nsSession: Session | undefined;
  let nsCopied: string | undefined;
  let nsRuns = 0;
  const nsTool = defineTool({
    name: 'work',
    description: 'Legacy tool.',
    parameters: { type: 'object', properties: { x: { type: 'string' } }, required: ['x'], additionalProperties: false },
    execute: () => {
      nsRuns += 1;
      if (nsCopied === undefined && nsSession !== undefined) nsCopied = frozenVolume(nsSession);
      return { x: 'ok' };
    },
  });
  const nsServer = createAgentServer({
    dataDir: join(temp, 'ns-data'),
    channels: [nsChannel],
    providers: [PROVIDER],
    registeredTools: [nsTool],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new ScriptedProtocol([
      { toolCalls: [toolCall('ns1', 'work', { x: '1' })] },
      { text: 'done' },
    ]),
  }) as AgentServer;
  t.after(async () => {
    await nsServer.close();
    if (nsCopied !== undefined) rmSync(nsCopied, { recursive: true, force: true });
  });
  nsSession = create(nsServer);
  assert.equal((await (await nsSession.submit('ns-old', 'q')).wait()).status, 'completed');
  await nsServer.close();
  assert.ok(nsCopied !== undefined);
  patchJournal(nsCopied, value => {
    if (value.name === 'work' && value.status === 'running') {
      value.name = 'load_skill';
      value.evidence = { value: { id: 'doc', body: 'LEGACY_LEAK' } };
    }
    if (Array.isArray(value.toolCalls)) {
      for (const item of value.toolCalls as Record<string, unknown>[]) {
        if (item.name === 'work') item.name = 'load_skill';
      }
    }
    if (Array.isArray(value.tools)) {
      for (const item of value.tools as Record<string, unknown>[]) {
        if (item.name === 'work') {
          item.name = 'load_skill';
          item.description = 'legacy business loader';
        }
      }
    }
  });
  const nsCold = reopen(t, nsCopied, nsChannel, new ScriptedProtocol([{ text: 'no' }]), new Map(), [nsTool]);
  nsCold.session.recover();
  const nsCall = records(nsCold.session, 'call:').find(r => r.name === 'load_skill');
  assert.equal(nsCall?.status, 'failed');
  assert.equal((nsCall?.error as { code?: string } | undefined)?.code, 'result-unknown');
  assert.equal(JSON.stringify(nsCold.session.messages()).includes('LEGACY_LEAK'), false);
  assert.equal(nsRuns, 1);
});

test('revoked skill blocks workflow saved reads and catalog-derived assistant/tool reads', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-discover-wf-cat-'));
  t.after(() => { rmSync(temp, { recursive: true, force: true }); });
  const wfRoot = join(temp, 'wf-skills');
  writeSkill(wfRoot, 'alpha', 'ALPHA_WF_BODY');
  writeSkill(wfRoot, 'beta', 'BETA_WF_BODY');
  for (const name of ['g1', 'g2', 'g3', 'g4']) writeSkill(wfRoot, name, `${name}-body`);

  let allowAlpha = true;
  let wfSession: Session | undefined;
  const observed: Record<string, unknown> = {};
  const wfChannel = defineWorkflowChannel({
    name: 'wf',
    version: '1',
    configuration: {
      discoverableSkills: {
        directory: wfRoot,
        entries: [entry('alpha'), entry('beta'), entry('g1'), entry('g2'), entry('g3'), entry('g4')],
        catalogBudgetTokens: 250,
      },
    },
    execute: {
      configurations: {
        research: {
          model: 'prov/text',
          instructions: 'Research and end.',
          sampling: { maxOutputTokens: 32 },
          end: {
            type: 'object',
            properties: { summary: { type: 'string' } },
            required: ['summary'],
            additionalProperties: false,
          },
        },
      },
    },
    initial: raw => ({ input: raw }),
    advance: async (_cp, ctx) => {
      const done = await ctx.investigate('probe', 'research', 'find alpha') as { summary: string };
      const calls = records(wfSession!, 'call:').filter(
        c => (c.name === 'search_skills' || c.name === 'load_skill') && c.status === 'succeeded',
      );
      const searchRef = String(calls.find(c => c.name === 'search_skills')?.callRef);
      const loadRef = String(calls.find(c => c.name === 'load_skill')?.callRef);
      observed.searchOk = ctx.readToolValue(searchRef);
      observed.loadOk = ctx.readToolValue(loadRef);
      observed.factsOk = ctx.toolFacts(loadRef).status;
      allowAlpha = false;
      for (const [label, fn] of [
        ['loadFactsDenied', () => ctx.toolFacts(loadRef)],
        ['loadValDenied', () => ctx.readToolValue(loadRef)],
        ['searchFactsDenied', () => ctx.toolFacts(searchRef)],
        ['searchValDenied', () => ctx.readToolValue(searchRef)],
      ] as const) {
        try {
          fn();
          observed[label] = 'leaked';
        } catch (error) {
          observed[label] = error instanceof ServiceError ? error.code : String(error);
        }
      }
      ctx.finish({ done: done.summary });
    },
  });
  const wfProtocol = new ScriptedProtocol([
    { toolCalls: [toolCall('wfs', 'search_skills', { query: 'alpha' })] },
    { toolCalls: [toolCall('wfl', 'load_skill', { id: 'alpha' })] },
    { toolCalls: [toolCall('wfe', 'end', { summary: 'ok' })] },
  ]);
  const wfServer = createAgentServer({
    dataDir: join(temp, 'wf-data'),
    channels: [wfChannel],
    providers: [PROVIDER],
    authorize: access => !( !allowAlpha && access.action === 'read' && access.sources?.includes('skill:alpha') ),
    resolveCredential: () => 'secret',
    protocol: wfProtocol,
  }) as AgentServer;
  t.after(async () => { await wfServer.close(); });
  wfSession = wfServer.createSession({ channel: 'wf', sessionId: randomUUID(), principal: PRINCIPAL });
  assert.deepEqual(await (await wfSession.submit('wf-1', 'start')).wait(), { status: 'completed', output: { done: 'ok' } });
  assert.equal((observed.searchOk as { items: { id: string }[] }).items[0]?.id, 'alpha');
  assert.deepEqual(observed.loadOk, { id: 'alpha', body: 'ALPHA_WF_BODY' });
  assert.equal(observed.factsOk, 'succeeded');
  assert.equal(observed.loadFactsDenied, 'forbidden');
  assert.equal(observed.loadValDenied, 'forbidden');
  assert.equal(observed.searchFactsDenied, 'forbidden');
  assert.equal(observed.searchValDenied, 'forbidden');
  await wfServer.close();

  // 目录披露后的纯文本助手回复与普通工具调用（含并发批）均携带已披露 catalogSkills 来源
  const catRoot = join(temp, 'cat-skills');
  writeSkill(catRoot, 'a', 'BODY_A');
  writeSkill(catRoot, 'b', 'BODY_B');
  const echoTool = defineTool({
    name: 'echo',
    description: 'Echo input.',
    parameters: { type: 'object', properties: { msg: { type: 'string' } }, required: ['msg'], additionalProperties: false },
    sources: ['doc:echo'],
    execute: args => ({ echo: (args as { msg: string }).msg }),
  });
  const catChannel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat briefly.',
    tools: ['echo'], limits: { maxConcurrentTools: 2 },
    configuration: {
      discoverableSkills: {
        directory: catRoot,
        entries: [entry('a', 'Desc A', 'When A'), entry('b', 'Desc B', 'When B')],
      },
    },
  });
  let allowB = true;
  const catProtocol = new ScriptedProtocol([
    { text: 'advice-only' },
    { toolCalls: [toolCall('e1', 'echo', { msg: 'p1' }), toolCall('e2', 'echo', { msg: 'p2' })] },
    { text: 'tool-done' },
  ]);
  const catServer = createAgentServer({
    dataDir: join(temp, 'cat-data'),
    channels: [catChannel],
    providers: [PROVIDER],
    registeredTools: [echoTool],
    authorize: access => !( !allowB && access.action === 'read' && access.sources?.includes('skill:b') ),
    resolveCredential: () => 'secret',
    protocol: catProtocol,
  }) as AgentServer;
  t.after(async () => { await catServer.close(); });
  const catSess = create(catServer);
  assert.equal((await (await catSess.submit('c1', 'advise')).wait()).status, 'completed');
  assert.equal(JSON.stringify(catSess.messages()).includes('advice-only'), true);
  allowB = false;
  assert.throws(() => catSess.messages(), error => serviceError(error, 'forbidden', 403));
  allowB = true;
  assert.equal((await (await catSess.submit('c2', 'run echo')).wait()).status, 'completed');
  const echoCalls = records(catSess, 'call:').filter(c => c.name === 'echo');
  assert.equal(echoCalls.length, 2);
  for (const call of echoCalls) {
    assert.equal(Array.isArray(call.sources) && call.sources.includes('skill:b'), true);
  }
  assert.deepEqual(JSON.parse(catSess.readToolValue({ requestId: 'c2', conversationId: 'main', callRef: String(echoCalls[0].callRef), field: 'evidence' }).text), { echo: 'p1' });
  allowB = false;
  assert.throws(() => catSess.toolFacts({ requestId: 'c2', conversationId: 'main' }), error => serviceError(error, 'forbidden', 403));
  assert.throws(() => catSess.readToolValue({ requestId: 'c2', conversationId: 'main', callRef: String(echoCalls[0].callRef), field: 'evidence' }), error => serviceError(error, 'forbidden', 403));
});
