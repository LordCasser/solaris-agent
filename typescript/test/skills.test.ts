/** Skills discovery, private snapshot, and per-input selection (D4).

A new session scans the declared directory once. Public configuration keeps
ids only. Skill text is a private snapshot: open, recover, and rebind do not
read the directory again, and the journal does not store the text.
Mirrors python/tests/test_skills.py. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, renameSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import type { WatchInputStream } from '../src/session/watch.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const SHOWN = 'SKILLBODY_SHOWN_7f3a';
const HIDDEN = 'SKILLBODY_HIDDEN_91c2';
const ORIGINAL = 'SKILLBODY_ORIGINAL_aa01';
const UPDATED = 'SKILLBODY_UPDATED_bb02';
const EXTRA = 'SKILLBODY_EXTRA_cc03';
const LINKED = 'SKILLBODY_LINKED_SHOULD_SKIP';
const IGNORED = 'NOTES_SECRET_NOT_A_SKILL';

type SourceDecision = boolean | null;

function writeSkill(root: string, relative: string, text: string): string {
  const directory = join(root, ...relative.split('/'));
  mkdirSync(directory, { recursive: true });
  writeFileSync(join(directory, 'SKILL.md'), text, 'utf8');
  return directory;
}

function channel(root: string, options: { ids?: readonly string[]; omitIds?: boolean } = {}): ReturnType<typeof defineInteractiveChannel> {
  const knowledge: ConfigurationDeclaration['knowledge'] = { directory: root };
  if (options.omitIds !== true) knowledge.ids = [...(options.ids ?? ['b/review', 'a/review'])];
  return defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat briefly.',
    sampling: { maxOutputTokens: 32 },
    configuration: { knowledge },
  });
}

function serviceError(error: unknown, code: string, status?: number): boolean {
  return error instanceof ServiceError && error.code === code && (status === undefined || error.status === status);
}

function filesUnder(directory: string): string[] {
  if (!existsSync(directory)) return [];
  const found: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const path = join(directory, entry.name);
    if (entry.isSymbolicLink()) continue;
    if (entry.isDirectory()) found.push(...filesUnder(path));
    else if (entry.isFile()) found.push(path);
  }
  return found;
}

test('scan projects ids and hides bodies', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skills-'));
  const dataDir = join(temp, 'data');
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  const actions: Access[] = [];
  const server = makeServer(dataDir, skills, actions, new Map());
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  writeSkill(skills, 'a/review', SHOWN);
  writeSkill(skills, 'b/review', HIDDEN);
  writeSkill(skills, 'extra', EXTRA);
  writeFileSync(join(skills, 'a', 'review', 'notes.md'), IGNORED, 'utf8');
  const session = create(server);
  const view = session.configuration();
  assert.deepEqual(view.options.knowledge, ['b/review', 'a/review']);
  assert.deepEqual(view.values.knowledge, []);
  const rendered = JSON.stringify(view);
  for (const secret of [SHOWN, HIDDEN, EXTRA, IGNORED, skills]) assert.equal(rendered.includes(secret), false);
  assert.equal(rendered.includes('directory'), false);
  const saved = readFileSync(snapshotOf(dataDir, session.sessionId), 'utf8');
  assert.equal(saved.includes(SHOWN), true);
  assert.equal(saved.includes(HIDDEN), true);
  assert.equal(saved.includes(EXTRA), false);
  assert.equal(saved.includes(IGNORED), false);
  assert.equal(readFileSync(journalOf(dataDir, session.sessionId)).includes(Buffer.from(SHOWN)), false);

  await server.close();
  const discovered = makeServer(dataDir, skills, actions, new Map(), channel(skills, { omitIds: true }));
  const opened = create(discovered);
  assert.deepEqual(opened.configuration().options.knowledge, ['a/review', 'b/review', 'extra']);
  discovered.deleteSession({ channel: 'chat', sessionId: opened.sessionId });
  assert.equal(existsSync(snapshotOf(dataDir, opened.sessionId)), false);
  await discovered.close();
});

test('layout rejection and symlink skip', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skills-'));
  const dataDir = join(temp, 'data');
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  const actions: Access[] = [];
  let server: AgentServer | null = null;
  t.after(async () => {
    await server?.close();
    rmSync(temp, { recursive: true, force: true });
  });
  const missing = join(skills, 'absent');
  const defined = channel(missing, { ids: ['a/review'] });
  assert.notEqual(defined.configuration, undefined);
  server = makeServer(dataDir, missing, actions, new Map(), defined);
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration', 400));

  writeSkill(skills, 'real', 'REAL_BODY');
  symlinkSync(join(skills, 'real'), join(skills, 'alias'));
  mkdirSync(join(skills, 'linked'));
  symlinkSync(join(skills, 'real', 'SKILL.md'), join(skills, 'linked', 'SKILL.md'));
  symlinkSync(join(skills, 'real', 'SKILL.md'), join(skills, 'SKILL.md'));
  await server.close();
  server = makeServer(dataDir, skills, actions, new Map(), channel(skills, { omitIds: true }));
  const found = create(server);
  assert.deepEqual(found.configuration().options.knowledge, ['real']);
  assert.equal(readFileSync(snapshotOf(dataDir, found.sessionId), 'utf8').includes(LINKED), false);

  const rooted = join(temp, 'rooted');
  mkdirSync(rooted);
  writeFileSync(join(rooted, 'SKILL.md'), 'ROOT_SKILL_BODY', 'utf8');
  writeSkill(rooted, 'real', 'REAL_BODY');
  await server.close();
  server = makeServer(dataDir, rooted, actions, new Map(), channel(rooted, { omitIds: true }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration'));
  assert.equal(filesUnder(dataDir).some(path => readFileSync(path).includes(Buffer.from('ROOT_SKILL_BODY'))), false);

  const linkedRoot = join(temp, 'linked-root');
  symlinkSync(skills, linkedRoot);
  await server.close();
  server = makeServer(dataDir, linkedRoot, actions, new Map(), channel(linkedRoot, { omitIds: true }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration', 400));

  const fileRoot = join(temp, 'file-root');
  writeFileSync(fileRoot, 'not-a-directory');
  await server.close();
  server = makeServer(dataDir, fileRoot, actions, new Map(), channel(fileRoot, { omitIds: true }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration', 400));

  const broken = join(temp, 'broken');
  const target = join(broken, 'bad');
  mkdirSync(target, { recursive: true });
  writeFileSync(join(target, 'SKILL.md'), Buffer.from([0xff, 0xfe, 0x20, 0x6e]));
  await server.close();
  server = makeServer(dataDir, broken, actions, new Map(), channel(broken, { omitIds: true }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration'));

  const nested = join(temp, 'nested');
  mkdirSync(join(nested, 'odd', 'SKILL.md'), { recursive: true });
  await server.close();
  server = makeServer(dataDir, nested, actions, new Map(), channel(nested, { omitIds: true }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration'));

  const onlyLink = join(temp, 'only-link');
  writeSkill(onlyLink, 'real', 'REAL_BODY');
  symlinkSync(join(onlyLink, 'real'), join(onlyLink, 'alias'));
  await server.close();
  server = makeServer(dataDir, onlyLink, actions, new Map(), channel(onlyLink, { ids: ['alias'] }));
  assert.throws(() => create(server!), error => serviceError(error, 'invalid-configuration'));
});

test('open, recover and rebind keep the snapshot', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skills-'));
  const dataDir = join(temp, 'data');
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  const actions: Access[] = [];
  const protocol = new FakeProtocol({ text: 'ok' });
  let server: AgentServer = makeServer(dataDir, skills, actions, new Map(), undefined, protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  writeSkill(skills, 'a/review', ORIGINAL);
  writeSkill(skills, 'b/review', HIDDEN);
  const session = create(server);
  const branchId = session.configuration().branchId!;
  session.configure({ knowledge: ['a/review'] }, { branchId });
  assert.deepEqual(await (await session.submit('first', 'question')).wait(), { status: 'completed', output: 'ok' });
  assert.equal(String(protocol.requests.at(-1)!.payload.messages.at(-1)!.content).includes(ORIGINAL), true);
  writeSkill(skills, 'a/review', UPDATED);
  assert.deepEqual(await (await session.submit('again', 'more')).wait(), { status: 'completed', output: 'ok' });
  const again = String(protocol.requests.at(-1)!.payload.messages.at(-1)!.content);
  assert.equal(again.includes(ORIGINAL), true);
  assert.equal(again.includes(UPDATED), false);

  const other = create(server);
  other.configure({ knowledge: ['a/review'] }, { branchId: other.configuration().branchId! });
  assert.deepEqual(await (await other.submit('fresh', 'question')).wait(), { status: 'completed', output: 'ok' });
  assert.equal(String(protocol.requests.at(-1)!.payload.messages.at(-1)!.content).includes(UPDATED), true);

  const sessionId = session.sessionId;
  await server.close();
  renameSync(skills, join(temp, 'skills-removed'));
  const restoredProtocol = new FakeProtocol({ text: 'ok' });
  server = makeServer(dataDir, skills, actions, new Map(), undefined, restoredProtocol);
  const restored = server.openSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.equal(restored.recover(), false);
  const head = restored.view().branch;
  server.rebindSession({
    channel: 'chat',
    sessionId,
    expectedHead: head,
    implementationHash: restored.view().implementation!.availableHash,
  });
  restored.configure({ knowledge: ['a/review'] }, { branchId: restored.configuration().branchId! });
  assert.deepEqual(await (await restored.submit('kept', 'after')).wait(), { status: 'completed', output: 'ok' });
  const kept = String(restoredProtocol.requests.at(-1)!.payload.messages.at(-1)!.content);
  assert.equal(kept.includes(ORIGINAL), true);
  assert.equal(kept.includes(UPDATED), false);
  assert.throws(() => create(server), error => serviceError(error, 'invalid-configuration'));
});

test('selected skill is a source and injected on send', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skills-'));
  const dataDir = join(temp, 'data');
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  const protocol = new FakeProtocol({ text: 'ok' });
  const server = makeServer(dataDir, skills, [], new Map(), undefined, protocol);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  writeSkill(skills, 'a/review', SHOWN);
  writeSkill(skills, 'b/review', HIDDEN);
  writeFileSync(join(skills, 'a', 'review', 'notes.md'), IGNORED, 'utf8');
  const session = create(server);
  session.configure({ knowledge: ['a/review'] }, { branchId: session.configuration().branchId! });
  const submitted = session.submit('use', 'question');
  const observer = session.watch({ requestId: 'use' });
  assert.deepEqual(await (await submitted).wait(), { status: 'completed', output: 'ok' });
  const frozen = frozenAnswer(session);
  assert.deepEqual(frozen.sources, ['skill:a/review']);
  assert.equal(JSON.stringify(frozen.messages).includes(SHOWN), false);
  const messages = protocol.requests.at(-1)!.payload.messages;
  assert.equal(String(messages[0]!.content).includes('Chat briefly.'), true);
  const joined = JSON.stringify(messages);
  assert.equal(joined.includes(SHOWN), true);
  assert.equal(joined.includes('skill:a/review'), true);
  assert.equal(joined.includes(HIDDEN), false);
  assert.equal(joined.includes(IGNORED), false);
  const journal = readFileSync(journalOf(dataDir, session.sessionId));
  assert.equal(journal.includes(Buffer.from(SHOWN)), false);
  assert.equal(journal.includes(Buffer.from(HIDDEN)), false);
  const rendered = JSON.stringify(await collect(observer));
  assert.equal(rendered.includes(SHOWN), false);
  assert.equal(rendered.includes(HIDDEN), false);
});

test('unselected skill needs no read permission', async t => {
  const temp = mkdtempSync(join(tmpdir(), 'solaris-skills-'));
  const dataDir = join(temp, 'data');
  const skills = join(temp, 'skills');
  mkdirSync(skills);
  const actions: Access[] = [];
  const decisions = new Map<string, SourceDecision>();
  decisions.set(JSON.stringify(['skill:b/review']), false);
  const server = makeServer(dataDir, skills, actions, decisions);
  t.after(async () => {
    await server.close();
    rmSync(temp, { recursive: true, force: true });
  });
  writeSkill(skills, 'a/review', SHOWN);
  writeSkill(skills, 'b/review', HIDDEN);
  const session = create(server);
  const branchId = session.configuration().branchId!;
  actions.length = 0;
  assert.deepEqual(await (await session.submit('plain', 'question')).wait(), { status: 'completed', output: 'ok' });
  assert.equal(actions.some(item => item.action === 'read' && (item.sources ?? []).some(source => source.startsWith('skill:'))), false);

  actions.length = 0;
  session.configure({ knowledge: ['a/review'] }, { branchId });
  assert.deepEqual(actions.filter(item => item.action === 'configure' && item.sources !== undefined), [{
    action: 'configure',
    channel: 'chat',
    sessionId: session.sessionId,
    principal: PRINCIPAL,
    sources: ['skill:a/review'],
  }]);
  actions.length = 0;
  assert.deepEqual(await (await session.submit('chosen', 'next')).wait(), { status: 'completed', output: 'ok' });
  const reads = actions.filter(item => item.action === 'read' && item.sources !== undefined).map(item => item.sources);
  assert.ok(reads.length > 0);
  assert.deepEqual(reads, reads.map(() => ['skill:a/review']));

  session.configure({ knowledge: ['b/review'] }, { branchId });
  const before = readFileSync(journalOf(dataDir, session.sessionId));
  actions.length = 0;
  await assert.rejects(session.submit('denied', 'no'), error => serviceError(error, 'forbidden', 403));
  assert.deepEqual(readFileSync(journalOf(dataDir, session.sessionId)), before);
  assert.equal(session.inputs.has('denied'), false);
  const denied = actions.filter(item => item.action === 'read' && item.sources !== undefined);
  assert.deepEqual(denied.at(-1)!.sources, ['skill:b/review']);
  assert.equal(JSON.stringify(denied).includes('skill:a/review'), false);

  decisions.set(JSON.stringify(['skill:b/review']), null);
  actions.length = 0;
  await assert.rejects(session.submit('unknown', 'no'), error => serviceError(error, 'authorization-unavailable', 503));
  assert.deepEqual(readFileSync(journalOf(dataDir, session.sessionId)), before);
});

function makeServer(dataDir: string, skills: string, actions: Access[], decisions: Map<string, SourceDecision>, defined = channel(skills), protocol = new FakeProtocol({ text: 'ok' })): AgentServer {
  const authorize: Authorize = access => {
    actions.push(access);
    if (access.action === 'read' && access.sources !== undefined && access.sources.length > 0) {
      const key = JSON.stringify(access.sources);
      if (decisions.has(key)) return decisions.get(key) ?? null;
    }
    return true;
  };
  return createAgentServer({
    dataDir,
    channels: [defined],
    providers: [PROVIDER],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
}

function create(server: AgentServer): Session {
  return server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
}

function journalOf(dataDir: string, sessionId: string): string {
  return join(dataDir, 'chat', `${sessionId}.jsonl`);
}

function snapshotOf(dataDir: string, sessionId: string): string {
  return join(dataDir, 'chat', `${sessionId}.skills`);
}

function frozenAnswer(session: Session): { sources?: readonly string[]; messages: unknown } {
  for (const value of session.journal.records.values()) {
    if (typeof value === 'object' && value !== null && 'purpose' in value && value.purpose === 'answer') {
      return value as unknown as { sources?: readonly string[]; messages: unknown };
    }
  }
  throw new Error('no answer request');
}

async function collect(observer: WatchInputStream): Promise<unknown[]> {
  const events: unknown[] = [];
  const timer = setTimeout(() => { void observer.return(); }, 2000);
  try {
    for await (const event of observer) {
      events.push(event);
      if (event.type === 'result') break;
    }
  } finally {
    clearTimeout(timer);
    await observer.return();
  }
  return events;
}
