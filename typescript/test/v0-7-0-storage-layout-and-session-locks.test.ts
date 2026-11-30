/** v0.7.0 declarative storage layout, neutral lock naming, and session-scoped locking acceptance tests. */
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import {
  appendFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { pathToFileURL } from 'node:url';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  ServiceError,
  type McpToolSource,
  type StorageOptions,
} from '../src/index.js';
import { VolumeLock } from '../src/storage/lock.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

const DIST_ENTRY_URL = pathToFileURL(resolve(import.meta.dirname, '..', 'src', 'index.js')).href;

function makeLargeTool() {
  return defineTool<{ tag: string }>({
    name: 'emit_large',
    description: 'Emit >12 KiB tool output to test unified artifacts storage.',
    parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
    execute: args => ({
      tag: String(args.tag),
      payload: `LARGE_${String(args.tag)}_` + 'Z'.repeat(13_000),
    }),
  });
}

test('v0.7.0 default storage uses neutral .lock and cohesive per-session-dir layout with explicit manifest identity', async t => {
  const dataDir = tempDataDir(t, 'solaris-v070-default-');
  const skillsDir = join(dataDir, '_skills_src');
  mkdirSync(join(skillsDir, 'alpha'), { recursive: true });
  writeFileSync(join(skillsDir, 'alpha', 'SKILL.md'), '# Alpha Skill\nUse alpha carefully.\n', 'utf8');

  const bigReply = 'R'.repeat(10_500);
  const protocol = new MockProtocol([
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'c1', name: 'emit_large', arguments: '{"tag":"t1"}' }],
    },
    { text: bigReply, stop: 'stop' },
  ]);

  const profile = defineProfile({
    id: 'main',
    instructions: 'Default layout check.',
    models: { default: 'prov/fast' },
    tools: ['emit_large'],
    knowledge: { skillsDirectory: skillsDir, defaultSkills: ['alpha'] },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol,
  });

  // Neutral lock file `.lock` MUST exist; branded `.solaris-agent.lock` MUST NOT exist.
  assert.equal(existsSync(join(dataDir, '.lock')), true);
  assert.equal(existsSync(join(dataDir, '.solaris-agent.lock')), false);

  // Second volume-scoped server on the same dataDir (and via symlink alias) MUST fail with 409 volume-already-open.
  const aliasDir = join(tempDataDir(t, 'solaris-v070-alias-'), 'link');
  symlinkSync(dataDir, aliasDir);
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: aliasDir,
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'volume-already-open'
      && err.status === 409
      && err.details?.constraint === 'storage-owner',
  );

  const session = await server.createSession({ sessionId: 'S_DEFAULT', profileId: 'main' });
  const main = session.conversations.get('main')!;
  await main.followUp('produce large evidence and large response');
  await main.whenIdle();

  assert.deepEqual(server.listSessions(), ['S_DEFAULT']);

  const sessionDir = join(dataDir, 'sessions', 'S_DEFAULT');
  assert.equal(existsSync(join(sessionDir, 'journal.jsonl')), true);
  assert.equal(existsSync(join(sessionDir, 'artifacts')), true);
  assert.equal(existsSync(join(sessionDir, 'skills.json')), true);
  // No legacy scattered flat files.
  assert.equal(existsSync(join(dataDir, 'sessions', 'S_DEFAULT.jsonl')), false);
  assert.equal(existsSync(join(dataDir, 'sessions', 'S_DEFAULT.artifacts')), false);
  assert.equal(existsSync(join(dataDir, 'sessions', 'S_DEFAULT.skills.json')), false);

  // Unified artifacts directory MUST contain both tool evidence and large response body (>8 KiB).
  const artifactFiles = readdirSync(join(sessionDir, 'artifacts')).filter(f => f.endsWith('.json'));
  assert.ok(artifactFiles.length >= 2, `expected >= 2 unified artifacts, got ${artifactFiles.length}`);

  await server.close();

  // Derived index published on close MUST live at `<sessionDir>/index/manifest.json` with exact sessionId (NOT 'journal').
  const manifestPath = join(sessionDir, 'index', 'manifest.json');
  assert.equal(existsSync(manifestPath), true);
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as { session?: { sessionId?: string } };
  assert.equal(manifest.session?.sessionId, 'S_DEFAULT');

  // Cold reopen verifies full response body + tool artifact readability.
  const server2 = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => server2.close());
  const reopened = await server2.openSession('S_DEFAULT');
  const msgs = reopened.conversations.get('main')!.messages().items;
  assert.ok(msgs.some(m => m.role === 'assistant' && m.content === bigReply));
  const facts = reopened.toolFacts('main');
  assert.equal(facts.length, 1);
  assert.equal((facts[0]!.value as { tag: string }).tag, 't1');
});

test('v0.7.0 custom sessionsDir (empty and nested), custom lockFile/journalFile, and flat compatibility layout', async t => {
  const profile = defineProfile({
    id: 'main',
    instructions: 'Custom layout.',
    models: { default: 'prov/fast' },
    tools: ['emit_large'],
  });

  // 1) Root-level per-session-dir (sessionsDir: '') + custom lockFile + custom journalFile
  const rootDataDir = tempDataDir(t, 'solaris-v070-root-');
  const srvRoot = await createAgentServer({
    dataDir: rootDataDir,
    storage: {
      lockScope: 'volume',
      lockFile: '.grow.lock',
      layout: 'per-session-dir',
      sessionsDir: '',
      journalFile: 'events.jsonl',
    },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'emit_large', arguments: '{"tag":"root"}' }] },
      { text: 'done-root', stop: 'stop' },
    ]),
  });
  assert.equal(existsSync(join(rootDataDir, '.grow.lock')), true);
  assert.equal(existsSync(join(rootDataDir, '.lock')), false);

  const s1 = await srvRoot.createSession({ sessionId: 'S_ROOT', profileId: 'main' });
  await s1.conversations.get('main')!.followUp('go');
  await s1.conversations.get('main')!.whenIdle();
  assert.equal(existsSync(join(rootDataDir, 'S_ROOT', 'events.jsonl')), true);
  assert.equal(existsSync(join(rootDataDir, 'sessions')), false);
  assert.deepEqual(srvRoot.listSessions(), ['S_ROOT']);

  const forked = await srvRoot.forkSession('S_ROOT', { newSessionId: 'S_ROOT_FORK' });
  assert.equal(existsSync(join(rootDataDir, 'S_ROOT_FORK', 'events.jsonl')), true);
  assert.deepEqual(srvRoot.listSessions(), ['S_ROOT', 'S_ROOT_FORK']);
  assert.equal((forked.toolFacts('main')[0]!.value as { tag: string }).tag, 'root');
  await srvRoot.close();

  // 2) Nested sessionsDir ('nested/runs')
  const nestedDir = tempDataDir(t, 'solaris-v070-nested-');
  const srvNested = await createAgentServer({
    dataDir: nestedDir,
    storage: { sessionsDir: 'nested/runs', lockFile: 'custom.lock' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'ok', stop: 'stop' }]),
  });
  await srvNested.createSession({ sessionId: 'S_NESTED', profileId: 'main' });
  assert.equal(existsSync(join(nestedDir, 'custom.lock')), true);
  assert.equal(existsSync(join(nestedDir, 'nested', 'runs', 'S_NESTED', 'journal.jsonl')), true);
  assert.deepEqual(srvNested.listSessions(), ['S_NESTED']);
  await srvNested.close();

  // 3) Flat layout with lockScope: 'session'
  const flatDir = tempDataDir(t, 'solaris-v070-flat-');
  const srvFlat = await createAgentServer({
    dataDir: flatDir,
    storage: {
      lockScope: 'session',
      layout: 'flat',
      sessionsDir: 'runs',
      lockFile: '.app.lock',
    },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'emit_large', arguments: '{"tag":"flat"}' }] },
      { text: 'F'.repeat(10_000), stop: 'stop' },
    ]),
  });
  const flatSession = await srvFlat.createSession({ sessionId: 'S_FLAT', profileId: 'main' });
  await flatSession.conversations.get('main')!.followUp('go flat');
  await flatSession.conversations.get('main')!.whenIdle();
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.jsonl')), true);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.app.lock')), true);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.artifacts')), true);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT', 'artifacts')), true);
  assert.deepEqual(srvFlat.listSessions(), ['S_FLAT']);

  const flatFork = await srvFlat.forkSession('S_FLAT', { newSessionId: 'S_FLAT_2' });
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT_2.jsonl')), true);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT_2.app.lock')), true);
  assert.equal((flatFork.toolFacts('main')[0]!.value as { tag: string }).tag, 'flat');

  await srvFlat.deleteSession('S_FLAT');
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.jsonl')), false);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.app.lock')), false);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT.artifacts')), false);
  assert.equal(existsSync(join(flatDir, 'runs', 'S_FLAT')), false);
  assert.deepEqual(srvFlat.listSessions(), ['S_FLAT_2']);
  await srvFlat.close();
});

test('v0.7.0 rejects invalid storage options synchronously with 400 invalid-server-config before touching disk', async t => {
  const baseDir = tempDataDir(t, 'solaris-v070-invalid-');
  const profile = defineProfile({
    id: 'main',
    instructions: 'Invalid check.',
    models: { default: 'prov/fast' },
  });

  const invalidCases: StorageOptions[] = [
    { lockScope: 'global' as unknown as 'volume' },
    { layout: 'sqlite' as unknown as 'flat' },
    { lockFile: '' },
    { lockFile: '.' },
    { lockFile: '..' },
    { lockFile: 'sub/.lock' },
    { lockFile: 'sub\\.lock' },
    { lockFile: 'bad\u0000.lock' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'artifacts' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'index' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'skills.json' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'journal.jsonl' },
    { lockScope: 'session', layout: 'flat', lockFile: '.jsonl' },
    { lockScope: 'session', layout: 'flat', lockFile: 'artifacts' },
    { lockScope: 'volume', sessionsDir: 'sessions', lockFile: 'sessions' },
    { lockScope: 'volume', layout: 'flat', sessionsDir: '', lockFile: 'main.jsonl' },
    { sessionsDir: '/abs/path' },
    { sessionsDir: '../escape' },
    { sessionsDir: 'a/../b' },
    { sessionsDir: 'a/./b' },
    { sessionsDir: 'a\\b' },
    { sessionsDir: 'C:drive' },
    { sessionsDir: 'a//b' },
    { sessionsDir: 'trailing/' },
    { journalFile: 'no-extension' },
    { journalFile: '.jsonl' },
    { journalFile: '.hidden.jsonl' },
    { journalFile: 'dir/journal.jsonl' },
    { layout: 'flat', journalFile: 'events.jsonl' },
    { unknownField: true } as unknown as StorageOptions,
  ];

  for (let i = 0; i < invalidCases.length; i += 1) {
    const untouchedDir = join(baseDir, `never-created-${i}`);
    await assert.rejects(
      () =>
        createAgentServer({
          dataDir: untouchedDir,
          storage: invalidCases[i],
          profiles: [profile],
          providers: [DEFAULT_PROVIDER],
          resolveCredential: () => 'secret',
          protocol: new MockProtocol([]),
        }),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-server-config' && err.status === 400,
      `case #${i} (${JSON.stringify(invalidCases[i])}) should fail with 400 invalid-server-config`,
    );
    assert.equal(existsSync(untouchedDir), false, `case #${i} must not touch disk on invalid config`);
  }
});

test('v0.7.0 lockScope=session supports multi-process concurrent sessions, blocks same-session contention/delete, allows live cross-process pointId forkSession, and recovers after SIGKILL', async t => {
  const dataDir = tempDataDir(t, 'solaris-v070-multiproc-');
  const storage: StorageOptions = {
    lockScope: 'session',
    layout: 'per-session-dir',
    sessionsDir: '',
    lockFile: '.grow.lock',
    journalFile: 'events.jsonl',
  };

  // Child process worker: creates S1, finishes turn 1 (producing >12 KiB artifact & safePoint P1),
  // prints `P1:<pointId>`, then starts turn 2 blocked on a tool until stdin sends `FINISH\n`.
  const workerCode = `
    import { createAgentServer, defineProfile, defineTool } from ${JSON.stringify(DIST_ENTRY_URL)};
    const dataDir = process.env.SOLARIS_TEST_DATA_DIR;
    const mode = process.env.SOLARIS_TEST_MODE;
    const storage = ${JSON.stringify(storage)};
    const provider = {
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{ id: 'fast', contextTokens: 32768, maxOutputTokens: 2048 }],
    };
    let releaseTurn2;
    const turn2Gate = new Promise(r => { releaseTurn2 = r; });
    process.stdin.setEncoding('utf8');
    process.stdin.on('data', chunk => {
      if (chunk.includes('FINISH')) releaseTurn2();
    });
    const emitLarge = defineTool({
      name: 'emit_large',
      description: 'Large artifact producer.',
      parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
      execute: args => ({ tag: String(args.tag), payload: 'PEER_' + 'X'.repeat(13000) }),
    });
    const holdTool = defineTool({
      name: 'hold_turn',
      description: 'Hold turn 2 open while peer forks P1.',
      parameters: { type: 'object', properties: {} },
      execute: async () => {
        process.stdout.write('TURN2_ACTIVE\\n');
        await turn2Gate;
        return { held: true };
      },
    });
    let step = 0;
    const protocol = {
      async *stream() {
        step += 1;
        if (step === 1) {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'emit_large', arguments: '{"tag":"peer1"}' }] };
          return;
        }
        if (step === 2) {
          yield { type: 'result', text: 'peer-turn-1-done', stop: 'stop' };
          return;
        }
        if (step === 3) {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c2', name: 'hold_turn', arguments: '{}' }] };
          return;
        }
        yield { type: 'result', text: 'peer-turn-2-done', stop: 'stop' };
      },
    };
    const profile = defineProfile({
      id: 'main',
      instructions: 'Peer worker.',
      models: { default: 'prov/fast' },
      tools: ['emit_large', 'hold_turn'],
    });
    const server = await createAgentServer({
      dataDir,
      storage,
      profiles: [profile],
      providers: [provider],
      registeredTools: [emitLarge, holdTool],
      resolveCredential: () => 'secret',
      protocol,
    });
    if (mode === 'sigkill') {
      await server.createSession({ sessionId: 'S_KILL', profileId: 'main' });
      process.stdout.write('KILL_READY\\n');
      setInterval(() => undefined, 1000);
    } else {
      const s1 = await server.createSession({ sessionId: 'S1', profileId: 'main' });
      const main = s1.conversations.get('main');
      await main.followUp('turn 1');
      await main.whenIdle();
      const sp = s1.safePoints().at(-1).pointId;
      process.stdout.write('P1:' + sp + '\\n');
      await main.followUp('turn 2');
      await main.whenIdle();
      await s1.close();
      await server.close();
      process.stdin.pause();
      process.stdout.write('PEER_CLOSED\\n');
    }
  `;

  const child = spawn(process.execPath, ['--input-type=module', '-e', workerCode], {
    stdio: ['pipe', 'pipe', 'pipe'],
    env: { ...process.env, SOLARIS_TEST_DATA_DIR: dataDir, SOLARIS_TEST_MODE: 'live' },
  });
  t.after(() => {
    if (child.exitCode === null) child.kill('SIGKILL');
  });
  let childStdout = '';
  let childStderr = '';
  child.stderr.on('data', chunk => {
    childStderr += chunk.toString('utf8');
  });

  const waitForLine = (prefix: string): Promise<string> =>
    new Promise((resolveLine, rejectLine) => {
      const check = (): boolean => {
        for (const line of childStdout.split('\n')) {
          if (line.startsWith(prefix)) {
            resolveLine(line.trim());
            return true;
          }
        }
        return false;
      };
      if (check()) return;
      const onData = (chunk: Buffer): void => {
        childStdout += chunk.toString('utf8');
        if (check()) {
          child.stdout.off('data', onData);
          child.off('exit', onExit);
        }
      };
      const onExit = (code: number | null, signal: string | null): void => {
        rejectLine(new Error(`child exited before ${prefix}: code=${code} signal=${signal} stderr=${childStderr}`));
      };
      child.stdout.on('data', onData);
      child.once('exit', onExit);
    });

  const p1Line = await waitForLine('P1:');
  const p1Id = p1Line.slice('P1:'.length);
  await waitForLine('TURN2_ACTIVE');

  // Parent process opens a second AgentServer on the EXACT same dataDir with the same app profile/tools!
  const emitLargeParent = defineTool<{ tag: string }>({
    name: 'emit_large',
    description: 'Large artifact producer.',
    parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
    execute: args => ({ tag: String(args.tag), payload: 'PEER_' + 'X'.repeat(13000) }),
  });
  const holdToolParent = defineTool({
    name: 'hold_turn',
    description: 'Hold turn 2 open while peer forks P1.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ held: true }),
  });
  const profile = defineProfile({
    id: 'main',
    instructions: 'Peer worker.',
    models: { default: 'prov/fast' },
    tools: ['emit_large', 'hold_turn'],
  });
  const parentServer = await createAgentServer({
    dataDir,
    storage,
    profiles: [profile],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'k' },
      models: [{ id: 'fast', contextTokens: 32768, maxOutputTokens: 2048 }],
    }],
    registeredTools: [emitLargeParent, holdToolParent],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: 's2-reply', stop: 'stop' },
      { text: 's3-forked-reply', stop: 'stop' },
    ]),
  });
  t.after(() => parentServer.close());

  // 1) Parent creates & runs S2 concurrently with child holding S1 -> zero lock conflict!
  const s2 = await parentServer.createSession({ sessionId: 'S2', profileId: 'main' });
  await s2.conversations.get('main')!.followUp('hello s2');
  await s2.conversations.get('main')!.whenIdle();
  const s2Turn = s2.conversations.get('main')!.turns()[0]!;
  assert.equal(s2Turn.status, 'completed');
  assert.equal(s2Turn.output, 's2-reply');
  assert.deepEqual(parentServer.listSessions(), ['S1', 'S2']);

  // 2) Opening non-existent session returns 404 and MUST NOT create an empty directory or orphan lock!
  await assert.rejects(
    () => parentServer.openSession('NO_SUCH'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
  );
  assert.equal(existsSync(join(dataDir, 'NO_SUCH')), false);

  // 3) Opening S1 while child holds S1 -> 409 session-already-open!
  await assert.rejects(
    () => parentServer.openSession('S1'),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'session-already-open'
      && err.status === 409
      && err.details?.constraint === 'storage-owner'
      && err.details?.sessionId === 'S1',
  );

  // 4) Deleting S1 while child holds S1 -> 409 session-already-open and S1 remains intact!
  await assert.rejects(
    () => parentServer.deleteSession('S1'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
  );
  assert.equal(existsSync(join(dataDir, 'S1', 'events.jsonl')), true);

  // 5) Head fork (no pointId) of S1 while child holds S1 -> 409 session-already-open!
  await assert.rejects(
    () => parentServer.forkSession('S1', { newSessionId: 'S_HEAD_FAIL' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
  );
  assert.equal(existsSync(join(dataDir, 'S_HEAD_FAIL')), false);

  // 6) Historical safePoint fork of S1 WHILE child is actively running Turn 2 -> MUST SUCCEED lock-free!
  const s1JournalBefore = statSync(join(dataDir, 'S1', 'events.jsonl')).size;
  const s3 = await parentServer.forkSession('S1', {
    pointId: p1Id,
    newSessionId: 'S3',
    metadata: { forkedLive: true },
  });
  assert.equal(s3.view().sessionId, 'S3');
  assert.deepEqual(s3.view().metadata, { forkedLive: true });
  assert.equal((s3.toolFacts('main')[0]!.value as { tag: string }).tag, 'peer1');
  // S1 file MUST NOT have been truncated or mutated by S3's read-only fork.
  assert.ok(statSync(join(dataDir, 'S1', 'events.jsonl')).size >= s1JournalBefore);
  // S3 owns its own lock and can advance independently.
  await s3.conversations.get('main')!.followUp('branch work');
  await s3.conversations.get('main')!.whenIdle();
  const s3Turn = s3.conversations.get('main')!.turns().at(-1)!;
  assert.equal(s3Turn.status, 'completed');
  assert.equal(s3Turn.output, 's3-forked-reply');

  // 7) Let child finish turn 2 & close cleanly; parent immediately takes over S1 and observes turn 2 output!
  child.stdin.end('FINISH\n');
  await waitForLine('PEER_CLOSED');
  const exitCode = await new Promise<number | null>(res => child.once('exit', code => res(code)));
  assert.equal(exitCode, 0, `child failed: ${childStderr}`);

  const s1TakenOver = await parentServer.openSession('S1');
  const s1Turns = s1TakenOver.conversations.get('main')!.turns();
  assert.equal(s1Turns.length, 2);
  assert.equal(s1Turns[1]!.status, 'completed');
  assert.equal(s1Turns[1]!.output, 'peer-turn-2-done');

  // 8) Read-only forkSession(pointId) ignores an uncommitted torn tail WITHOUT truncating source file!
  await s1TakenOver.close();
  const s1Path = join(dataDir, 'S1', 'events.jsonl');
  appendFileSync(s1Path, '{"version":1,"seq":999,"changes":[{"id":"partial', 'utf8');
  const tornSize = statSync(s1Path).size;
  const s4 = await parentServer.forkSession('S1', { pointId: p1Id, newSessionId: 'S4_TORN_SAFE' });
  assert.equal(s4.view().sessionId, 'S4_TORN_SAFE');
  assert.equal(statSync(s1Path).size, tornSize, 'read-only pointId fork MUST NOT truncate source torn tail');

  // 9) Atomic deleteSession of an open quiescent session + immediate same-ID recreate!
  await parentServer.deleteSession('S2');
  assert.equal(existsSync(join(dataDir, 'S2')), false);
  assert.ok(!parentServer.listSessions().includes('S2'));
  const s2Recreated = await parentServer.createSession({ sessionId: 'S2', profileId: 'main' });
  assert.equal(s2Recreated.view().sessionId, 'S2');

  // 10) SIGKILL child holding session lock S_KILL -> OS reclaims lock -> parent immediately opens S_KILL!
  const killChild = spawn(process.execPath, ['--input-type=module', '-e', workerCode], {
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, SOLARIS_TEST_DATA_DIR: dataDir, SOLARIS_TEST_MODE: 'sigkill' },
  });
  t.after(() => {
    if (killChild.exitCode === null) killChild.kill('SIGKILL');
  });
  await new Promise<void>((res, rej) => {
    let out = '';
    killChild.stdout.on('data', chunk => {
      out += chunk.toString('utf8');
      if (out.includes('KILL_READY')) {
        killChild.kill('SIGKILL');
      }
    });
    killChild.once('exit', (_c, sig) => {
      if (sig === 'SIGKILL') res();
      else rej(new Error(`expected SIGKILL, got ${String(sig)}`));
    });
  });

  const reclaimed = await parentServer.openSession('S_KILL');
  assert.equal(reclaimed.view().sessionId, 'S_KILL');
});

test('v0.7.0 Adversarial review regressions (P0-1..P2-2): case-insensitive/suffix/Windows validation, flat lock preservation, single-flight close, missing-artifact fork rollback, and post-lock mkdir leak safety', async t => {
  const baseDir = tempDataDir(t, 'solaris-v070-adv-');
  const profile = defineProfile({
    id: 'main',
    instructions: 'Adversarial storage check.',
    models: { default: 'prov/fast' },
    tools: ['emit_large'],
  });

  // 1) P0-2, P0-3, P2-1: case-insensitive reserved names, flat suffix bypass, volume+sessionsDir='' session-id collision, Windows device names & whitespace/trailing dots
  const extraInvalid: StorageOptions[] = [
    // P0-3: case-insensitive collisions on APFS/NTFS
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'JOURNAL.JSONL' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'Artifacts' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'INDEX' },
    { lockScope: 'session', layout: 'per-session-dir', lockFile: 'Skills.JSON' },
    { lockScope: 'session', layout: 'per-session-dir', journalFile: 'Events.jsonl', lockFile: 'events.jsonl' },
    { lockScope: 'volume', sessionsDir: 'sessions', lockFile: 'Sessions' },
    { lockScope: 'volume', sessionsDir: 'app-journal', lockFile: 'app' },
    // P0-3: flat suffix bypass (phantom sessions in listSessions)
    { lockScope: 'session', layout: 'flat', lockFile: '.app.jsonl' },
    { lockScope: 'session', layout: 'flat', lockFile: 'app.JSONL' },
    { lockScope: 'session', layout: 'flat', lockFile: 'x.artifacts' },
    { lockScope: 'session', layout: 'flat', lockFile: '.x.INDEX' },
    { lockScope: 'session', layout: 'flat', lockFile: 'x.skills.json' },
    // P0-2: volume lock colliding with root sessions when sessionsDir === ''
    { lockScope: 'volume', layout: 'flat', sessionsDir: '', lockFile: 'app.lock' },
    { lockScope: 'volume', layout: 'per-session-dir', sessionsDir: '', lockFile: 'app.lock' },
    { lockScope: 'volume', layout: 'per-session-dir', sessionsDir: '', lockFile: 'artifacts' },
    // P2-1: whitespace, trailing dots, Windows illegal chars, device names, C1 controls
    { lockFile: '   ' },
    { lockFile: ' .lock' },
    { lockFile: '.lock ' },
    { lockFile: 'artifacts.' },
    { lockFile: 'bad:name.lock' },
    { lockFile: 'bad*name.lock' },
    { lockFile: 'CON' },
    { lockFile: 'nul.lock' },
    { lockFile: 'COM1.lock' },
    { lockFile: 'bad\u0085.lock' },
    { sessionsDir: 'a/PRN/b' },
    { sessionsDir: 'a/dir./b' },
    { journalFile: '   .jsonl' },
    { journalFile: 'events.JSONL' },
  ];

  for (let i = 0; i < extraInvalid.length; i += 1) {
    const dir = join(baseDir, `adv-invalid-${i}`);
    await assert.rejects(
      () =>
        createAgentServer({
          dataDir: dir,
          storage: extraInvalid[i],
          profiles: [profile],
          providers: [DEFAULT_PROVIDER],
          registeredTools: [makeLargeTool()],
          resolveCredential: () => 'secret',
          protocol: new MockProtocol([]),
        }),
      (err: unknown) => err instanceof ServiceError && err.code === 'invalid-server-config' && err.status === 400,
      `adversarial invalid case #${i} (${JSON.stringify(extraInvalid[i])}) MUST fail with 400 invalid-server-config`,
    );
    assert.equal(existsSync(dir), false, `adversarial case #${i} MUST NOT create disk dir`);
  }

  // 2) P0-2: In flat + session lock mode, creating & deleting session 'foo.lock' MUST NOT unlink live session 'foo''s lock file!
  const flatCollisionDir = join(baseDir, 'flat-foo-lock');
  const flatSrvA = await createAgentServer({
    dataDir: flatCollisionDir,
    storage: { lockScope: 'session', layout: 'flat', sessionsDir: 'sessions', lockFile: '.lock' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  const flatSrvB = await createAgentServer({
    dataDir: flatCollisionDir,
    storage: { lockScope: 'session', layout: 'flat', sessionsDir: 'sessions', lockFile: '.lock' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => flatSrvA.close());
  t.after(() => flatSrvB.close());

  await flatSrvA.createSession({ sessionId: 'foo', profileId: 'main' });
  const fooLockPath = join(flatCollisionDir, 'sessions', 'foo.lock');
  assert.equal(existsSync(fooLockPath), true);
  const fooLockInoBefore = statSync(fooLockPath).ino;

  // Session ID 'foo.lock' is valid; deleting it MUST NOT unlink 'foo.lock' (the live lock file of session 'foo')!
  await flatSrvB.createSession({ sessionId: 'foo.lock', profileId: 'main' });
  await flatSrvB.deleteSession('foo.lock');
  assert.equal(existsSync(fooLockPath), true, 'deleting session foo.lock MUST NOT unlink foo live lock');
  assert.equal(statSync(fooLockPath).ino, fooLockInoBefore);
  await assert.rejects(
    () => flatSrvB.openSession('foo'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
  );

  // 3) P1-4: Post-lock mkdirSync failure in createAgentServer MUST release volumeLock (no permanent owner leak) and map to 503 storage-failed!
  const blockedDir = join(baseDir, 'blocked-sessions-dir');
  mkdirSync(blockedDir, { recursive: true });
  writeFileSync(join(blockedDir, 'sessions'), 'regular-file-blocking-mkdir', 'utf8');
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: blockedDir,
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'storage-failed' && err.status === 503,
  );
  // After removing the blocking file, creating a server on the exact same dataDir MUST immediately succeed (proving volumeLock was released)!
  rmSync(join(blockedDir, 'sessions'), { force: true });
  const recoveredSrv = await createAgentServer({
    dataDir: blockedDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  await recoveredSrv.close();

  // 4) P1-1: Single-flight Session.close() + concurrent server.close() waits for full drain before releasing lock
  const drainDir = join(baseDir, 'single-flight-drain');
  let releaseTool!: () => void;
  const toolGate = new Promise<void>(r => { releaseTool = r; });
  let toolStarted!: () => void;
  const toolStartedP = new Promise<void>(r => { toolStarted = r; });
  const slowTool = defineTool({
    name: 'slow_drain',
    description: 'Runs in background and waits until released so Session.close() must genuinely drain.',
    parameters: { type: 'object', properties: {} },
    background: { foregroundTimeoutMs: 100 },
    execute: async () => {
      toolStarted();
      await toolGate;
      return { ok: true };
    },
  });
  const drainProfile = defineProfile({
    id: 'main',
    instructions: 'Drain check.',
    models: { default: 'prov/fast' },
    tools: ['slow_drain'],
    background: { maxTasks: 2 },
  });
  const drainSrv = await createAgentServer({
    dataDir: drainDir,
    storage: { lockScope: 'session' },
    profiles: [drainProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'slow_drain', arguments: '{}' }] },
      { text: 'after-bg-ack', stop: 'stop' },
    ]),
  });
  const drainPeer = await createAgentServer({
    dataDir: drainDir,
    storage: { lockScope: 'session' },
    profiles: [drainProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [slowTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => drainPeer.close());

  const drainSess = await drainSrv.createSession({ sessionId: 'S_DRAIN', profileId: 'main' });
  await drainSess.conversations.get('main')!.followUp('run slow');
  await toolStartedP;
  // Wait briefly so slow_drain promotes into BackgroundTasks (foregroundTimeoutMs: 100) before closing.
  await new Promise(r => setTimeout(r, 150));

  // Start closing the session, then immediately invoke server.close() concurrently.
  // server.close() MUST NOT resolve early or release S_DRAIN's lock while drainSess.close() is still draining!
  const pSessClose = drainSess.close();
  const pSrvClose = drainSrv.close();
  let sessClosedEarly = false;
  let srvClosedEarly = false;
  void pSessClose.then(() => { sessClosedEarly = true; });
  void pSrvClose.then(() => { srvClosedEarly = true; });
  await new Promise(r => setTimeout(r, 40));
  assert.equal(sessClosedEarly, false, 'Session.close() should still be draining background task');
  assert.equal(srvClosedEarly, false, 'server.close() MUST await single-flight Session.close() drain');
  await assert.rejects(
    () => drainPeer.openSession('S_DRAIN'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
  );
  releaseTool();
  await Promise.all([pSessClose, pSrvClose]);
  const reopenedAfterDrain = await drainPeer.openSession('S_DRAIN');
  assert.equal(reopenedAfterDrain.view().sessionId, 'S_DRAIN');

  // 5) P1-2: forkSession detects missing required source artifact and cleanly rolls back destination (zero orphan session or lock!)
  const forkRollbackDir = join(baseDir, 'fork-missing-artifact');
  const forkSrv = await createAgentServer({
    dataDir: forkRollbackDir,
    storage: { lockScope: 'session' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'emit_large', arguments: '{"tag":"missing"}' }] },
      { text: 'ok-small', stop: 'stop' },
    ]),
  });
  t.after(() => forkSrv.close());

  const srcForMissing = await forkSrv.createSession({ sessionId: 'S_SRC_MISS', profileId: 'main' });
  await srcForMissing.conversations.get('main')!.followUp('create artifact');
  await srcForMissing.conversations.get('main')!.whenIdle();
  const pMiss = srcForMissing.safePoints().at(-1)!.pointId;
  await srcForMissing.close();

  // Delete source artifacts dir to simulate concurrent deletion / corruption before forkSession.
  rmSync(join(forkRollbackDir, 'sessions', 'S_SRC_MISS', 'artifacts'), { recursive: true, force: true });
  await assert.rejects(
    () => forkSrv.forkSession('S_SRC_MISS', { pointId: pMiss, newSessionId: 'S_DEST_ROLLBACK' }),
    (err: unknown) => err instanceof ServiceError && err.code === 'storage-failed' && err.status === 503,
  );
  // Destination MUST be completely rolled back with zero orphan dir/journal/lock!
  assert.equal(existsSync(join(forkRollbackDir, 'sessions', 'S_DEST_ROLLBACK')), false);
  assert.deepEqual(forkSrv.listSessions(), ['S_SRC_MISS']);

  // 6) P2-2: Foreign index/manifest.json with mismatched sessionId in per-session-dir falls back cleanly to dense replay
  const mismatchDir = join(baseDir, 'manifest-mismatch');
  const mSrv = await createAgentServer({
    dataDir: mismatchDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'dense-fallback-ok', stop: 'stop' }]),
  });
  const mSess = await mSrv.createSession({ sessionId: 'S_MM', profileId: 'main' });
  await mSess.conversations.get('main')!.followUp('hello');
  await mSess.conversations.get('main')!.whenIdle();
  await mSrv.close();

  // Tamper manifest sessionId to 'journal' (old buggy basename) -> must be rejected and safely fall back to dense replay.
  const mPath = join(mismatchDir, 'sessions', 'S_MM', 'index', 'manifest.json');
  const mJson = JSON.parse(readFileSync(mPath, 'utf8')) as { session: { sessionId: string } };
  assert.equal(mJson.session.sessionId, 'S_MM');
  mJson.session.sessionId = 'journal';
  writeFileSync(mPath, JSON.stringify(mJson), 'utf8');

  const mSrv2 = await createAgentServer({
    dataDir: mismatchDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => mSrv2.close());
  const mReopened = await mSrv2.openSession('S_MM');
  const mMsgs = mReopened.conversations.get('main')!.messages().items;
  assert.ok(mMsgs.some(m => m.role === 'assistant' && m.content === 'dense-fallback-ok'));

  // 7) Round 2 P1-1: forkSession MUST succeed when metadata, inline tool output, or user text contain artifactRef-shaped business payloads!
  const spoofDir = join(baseDir, 'fork-spoof-payload');
  const spoofTool = defineTool({
    name: 'return_spoof_refs',
    description: 'Return inline object containing artifactRef-shaped business data.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({
      doc: { artifactRef: 'a'.repeat(64), bytes: 42 },
      preview: { type: 'image', artifactRef: 'b'.repeat(64) },
      markerText: `{"argumentsRef":"${'c'.repeat(64)}","bytes":42}`,
      nestedPrepared: { preparedRef: 'd'.repeat(64), bytes: 99 },
    }),
  });
  const spoofProfile = defineProfile({
    id: 'main',
    instructions: 'Spoof check.',
    models: { default: 'prov/fast' },
    tools: ['return_spoof_refs'],
  });
  const spoofSrv = await createAgentServer({
    dataDir: spoofDir,
    storage: { lockScope: 'session' },
    profiles: [spoofProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [spoofTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'c1', name: 'return_spoof_refs', arguments: '{}' }] },
      { text: `{"argumentsRef":"${'e'.repeat(64)}","bytes":17}`, stop: 'stop' },
    ]),
  });
  t.after(() => spoofSrv.close());

  const spoofSess = await spoofSrv.createSession({
    sessionId: 'S_SPOOF',
    profileId: 'main',
    metadata: {
      fakeRef: { artifactRef: 'f'.repeat(64), bytes: 12 },
      fakeImage: { type: 'image', artifactRef: '1'.repeat(64) },
    },
  });
  await spoofSess.conversations.get('main')!.followUp(`{"argumentsRef":"${'2'.repeat(64)}","bytes":10}`);
  await spoofSess.conversations.get('main')!.whenIdle();
  const forkedSpoof = await spoofSrv.forkSession('S_SPOOF', { newSessionId: 'S_SPOOF_FORK' });
  assert.equal(forkedSpoof.view().sessionId, 'S_SPOOF_FORK');
  assert.deepEqual(forkedSpoof.view().metadata, {
    fakeRef: { artifactRef: 'f'.repeat(64), bytes: 12 },
    fakeImage: { type: 'image', artifactRef: '1'.repeat(64) },
  });
});

test('v0.7.0 Opus architecture audit regressions: TS stale-inode retry, unopened delete pointReady, case-alias guard, layout-mismatch, and P2 parity', async t => {
  const baseDir = tempDataDir(t);
  const profile = defineProfile({
    id: 'main',
    instructions: 'Opus audit regression test.',
    models: { default: 'prov/fast' },
    tools: ['emit_large'],
  });

  // 1) P1-1: VolumeLock POSIX stale-inode detection & retry (and 404 on vanished dir with createDir: false)
  if (process.platform !== 'win32') {
    const staleDir = join(baseDir, 'stale-inode', 'S1');
    const stagingDir = join(baseDir, 'stale-inode', '.delete-staged');
    mkdirSync(staleDir, { recursive: true });
    // Case A: createDir: false and directory renamed away between probe open and BEGIN EXCLUSIVE -> 404 session-not-found!
    assert.throws(
      () =>
        new VolumeLock(staleDir, {
          lockFile: '.lock',
          sessionId: 'S1',
          createDir: false,
          _beforeAcquireHook: () => {
            renameSync(staleDir, stagingDir);
          },
        }),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
    );
    assert.equal(existsSync(staleDir), false, '404 stale-inode path MUST NOT resurrect vanished dir');

    // Case B: createDir: true and directory replaced with a fresh inode between probe open and BEGIN EXCLUSIVE -> retries cleanly onto the new inode!
    const retryDir = join(baseDir, 'stale-retry', 'S2');
    const retryStaged = join(baseDir, 'stale-retry', '.delete-staged');
    mkdirSync(retryDir, { recursive: true });
    const lock = new VolumeLock(retryDir, {
      lockFile: '.lock',
      sessionId: 'S2',
      createDir: true,
      _beforeAcquireHook: () => {
        renameSync(retryDir, retryStaged);
        mkdirSync(retryDir, { recursive: true });
        writeFileSync(join(retryDir, '.lock'), '', 'utf8');
      },
    });
    const newIno = statSync(join(retryDir, '.lock')).ino;
    const oldIno = statSync(join(retryStaged, '.lock')).ino;
    assert.notEqual(newIno, oldIno);
    // Verify another process sees the lock held on the NEW inode (probe fd kept open without dropping POSIX fcntl lock)!
    const probeChild = spawn(
      process.execPath,
      [
        '--input-type=module',
        '-e',
        `import { DatabaseSync } from 'node:sqlite';
         const db = new DatabaseSync(${JSON.stringify(join(retryDir, '.lock'))}, { timeout: 0 });
         try { db.exec('BEGIN EXCLUSIVE'); console.log('ACQUIRED'); }
         catch (e) { console.log('BUSY:' + e.errcode); }
         finally { db.close(); }`,
      ],
      { stdio: ['ignore', 'pipe', 'pipe'] },
    );
    let probeOut = '';
    probeChild.stdout.on('data', chunk => { probeOut += chunk.toString('utf8'); });
    await new Promise<void>((res, rej) => {
      probeChild.once('error', rej);
      probeChild.once('exit', () => res());
    });
    assert.ok(probeOut.trim().startsWith('BUSY:'), `expected cross-process BUSY on new inode, got ${probeOut}`);
    lock.close();
  }

  // 2) P1-2: Unopened crashed/non-quiescent session MUST be rejected by deleteSession with 409 session-busy until recovered
  const crashDir = join(baseDir, 'unopened-crash-delete');
  const crashTool = defineTool({
    name: 'hang_for_crash',
    description: 'Never resolves so child process can be SIGKILLed mid-turn.',
    parameters: { type: 'object', properties: {} },
    execute: () => new Promise(() => undefined),
  });
  const crashProfile = defineProfile({
    id: 'main',
    instructions: 'Crash delete test.',
    models: { default: 'prov/fast' },
    tools: ['hang_for_crash'],
  });
  // Spawn a child worker that submits a turn hitting hang_for_crash, persists active state, then gets SIGKILLed.
  const crashWorkerCode = `
    import { createAgentServer, defineProfile, defineTool } from ${JSON.stringify(DIST_ENTRY_URL)};
    const t = defineTool({
      name: 'hang_for_crash',
      description: 'hang',
      parameters: { type: 'object', properties: {} },
      execute: () => new Promise(() => { console.log('TOOL_RUNNING'); }),
    });
    const p = defineProfile({
      id: 'main',
      instructions: 'Crash delete test.',
      models: { default: 'prov/fast' },
      tools: ['hang_for_crash'],
    });
    const srv = await createAgentServer({
      dataDir: process.env.CRASH_DATA_DIR,
      profiles: [p],
      providers: [{ id: 'prov', type: 'chat-completions', baseUrl: 'https://example.invalid', auth: { scheme: 'bearer', credentialRef: 'k' }, models: [{ id: 'fast', contextTokens: 128000, maxOutputTokens: 4096 }] }],
      registeredTools: [t],
      resolveCredential: () => 'secret',
      protocol: {
        async *stream() {
          yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'c_crash', name: 'hang_for_crash', arguments: '{}' }] };
        },
      },
    });
    const s = await srv.createSession({ sessionId: 'S_CRASH', profileId: 'main' });
    await s.conversations.get('main').followUp('go');
  `;
  const crashChild = spawn(process.execPath, ['--input-type=module', '-e', crashWorkerCode], {
    env: { ...process.env, CRASH_DATA_DIR: crashDir },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  await new Promise<void>((res, rej) => {
    let out = '';
    crashChild.stdout.on('data', chunk => {
      out += chunk.toString('utf8');
      if (out.includes('TOOL_RUNNING')) res();
    });
    crashChild.once('exit', code => {
      if (!out.includes('TOOL_RUNNING')) rej(new Error(`crash worker exited early: ${code}`));
    });
  });
  crashChild.kill('SIGKILL');
  await new Promise<void>(res => crashChild.once('exit', () => res()));

  const crashSrv = await createAgentServer({
    dataDir: crashDir,
    profiles: [crashProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [crashTool],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([{ text: 'recovered-done', stop: 'stop' }]),
  });
  t.after(() => crashSrv.close());

  // Unopened crashed session MUST reject deleteSession with 409 session-busy!
  await assert.rejects(
    () => crashSrv.deleteSession('S_CRASH'),
    (err: unknown) => err instanceof ServiceError && err.code === 'session-busy' && err.status === 409,
  );
  assert.equal(existsSync(join(crashDir, 'sessions', 'S_CRASH', 'journal.jsonl')), true);
  // After explicit open -> recover -> close, deleteSession succeeds cleanly!
  const crashedOpen = await crashSrv.openSession('S_CRASH');
  await crashedOpen.recover();
  await crashedOpen.whenIdle();
  await crashedOpen.close();
  await crashSrv.deleteSession('S_CRASH');
  assert.equal(existsSync(join(crashDir, 'sessions', 'S_CRASH')), false);

  // 3) P1-3: Case-insensitive FS (macOS APFS / Windows NTFS) aliasing guard in lockScope: 'volume'
  const probeCaseDir = join(baseDir, 'case-probe');
  mkdirSync(probeCaseDir, { recursive: true });
  writeFileSync(join(probeCaseDir, 'probe_lower'), 'x', 'utf8');
  const isCaseInsensitiveFs = existsSync(join(probeCaseDir, 'PROBE_LOWER'));
  if (isCaseInsensitiveFs) {
    const aliasDir = join(baseDir, 'case-alias-volume');
    const aliasSrv = await createAgentServer({
      dataDir: aliasDir,
      profiles: [profile],
      providers: [DEFAULT_PROVIDER],
      registeredTools: [makeLargeTool()],
      resolveCredential: () => 'secret',
      protocol: new MockProtocol([{ text: 'alias-ok', stop: 'stop' }]),
    });
    t.after(() => aliasSrv.close());

    const liveAbc = await aliasSrv.createSession({ sessionId: 'abc', profileId: 'main' });
    await liveAbc.conversations.get('main')!.followUp('hello');
    await liveAbc.conversations.get('main')!.whenIdle();

    await assert.rejects(
      () => aliasSrv.openSession('ABC'),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
    );
    await assert.rejects(
      () => aliasSrv.deleteSession('ABC'),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
    );
    assert.equal(existsSync(join(aliasDir, 'sessions', 'abc', 'journal.jsonl')), true);

    await liveAbc.close();
    // Closed session accessed via mismatched case MUST return 404 session-not-found (matching Linux semantics)!
    await assert.rejects(
      () => aliasSrv.openSession('ABC'),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
    );
    await assert.rejects(
      () => aliasSrv.deleteSession('ABC'),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
    );
    await assert.rejects(
      () => aliasSrv.forkSession('ABC', { newSessionId: 'forked_abc' }),
      (err: unknown) => err instanceof ServiceError && err.code === 'session-not-found' && err.status === 404,
    );
    const abcManifestPath = join(aliasDir, 'sessions', 'abc', 'index', 'manifest.json');
    if (existsSync(abcManifestPath)) {
      const abcManifest = JSON.parse(readFileSync(abcManifestPath, 'utf8')) as { session: { sessionId: string } };
      assert.equal(abcManifest.session.sessionId, 'abc', 'case-alias 404 MUST NOT overwrite index manifest sessionId');
    }
    const reopenedAbc = await aliasSrv.openSession('abc');
    assert.equal(reopenedAbc.view().sessionId, 'abc');
  }

  // 4) P1-4: Startup 409 storage-layout-mismatch detection (both directions) with clean lock release
  const flatToDirData = join(baseDir, 'mismatch-flat-to-dir');
  const flatLegacySrv = await createAgentServer({
    dataDir: flatToDirData,
    storage: { layout: 'flat', lockFile: '.solaris-agent.lock' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  await flatLegacySrv.createSession({ sessionId: 'legacy-1', profileId: 'main' });
  await flatLegacySrv.close();

  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: flatToDirData,
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'storage-layout-mismatch'
      && err.status === 409
      && err.details?.constraint === 'storage-layout'
      && err.details?.expectedLayout === 'per-session-dir'
      && err.details?.detectedLayout === 'flat',
  );
  // Lock MUST have been released cleanly on mismatch -> reopening with matching flat layout succeeds immediately!
  const flatReopen = await createAgentServer({
    dataDir: flatToDirData,
    storage: { layout: 'flat', lockFile: '.lock' },
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  assert.deepEqual(flatReopen.listSessions(), ['legacy-1']);
  await flatReopen.close();

  const dirToFlatData = join(baseDir, 'mismatch-dir-to-flat');
  const dirSrv = await createAgentServer({
    dataDir: dirToFlatData,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  await dirSrv.createSession({ sessionId: 'modern-1', profileId: 'main' });
  await dirSrv.close();

  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: dirToFlatData,
        storage: { layout: 'flat' },
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'storage-layout-mismatch'
      && err.status === 409
      && err.details?.expectedLayout === 'flat'
      && err.details?.detectedLayout === 'per-session-dir',
  );

  // 5) P2-1 / P2-2 / P2-3 / P2-11 cross-language parity checks
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: join(baseDir, 'p2-unknown'),
        storage: { extraKey: true } as unknown as StorageOptions,
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-server-config'
      && err.status === 400
      && err.details?.field === 'storage'
      && Array.isArray(err.details?.unknownFields)
      && err.details.unknownFields.includes('extraKey'),
  );
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: join(baseDir, 'p2-reason'),
        storage: { lockScope: 'volume', sessionsDir: '', lockFile: 'app.lock' },
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-server-config'
      && err.details?.reason === 'conflicts-with-sessions',
  );
  // UTF-8 byte bound: 50 CJK chars = 150 UTF-8 bytes > 128 MUST be rejected
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: join(baseDir, 'p2-utf8'),
        storage: { lockFile: '锁'.repeat(50) },
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'invalid-server-config' && err.status === 400,
  );
  // Windows device name with trailing space before dot -> reason: reserved-device-name
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: join(baseDir, 'p2-win-dev'),
        storage: { lockFile: 'CON .lock' },
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) =>
      err instanceof ServiceError
      && err.code === 'invalid-server-config'
      && err.details?.reason === 'reserved-device-name',
  );
  // P2-11: Volume lock contention MUST NOT connect/leak MCP sources!
  const mcpDir = join(baseDir, 'p2-mcp-order');
  const holderSrv = await createAgentServer({
    dataDir: mcpDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLargeTool()],
    resolveCredential: () => 'secret',
    protocol: new MockProtocol([]),
  });
  t.after(() => holderSrv.close());
  let mcpConnectCalls = 0;
  const fakeMcp = {
    namePrefix: 'fake',
    connect: async () => {
      mcpConnectCalls += 1;
      throw new Error('should not connect before volume lock');
    },
  } as unknown as McpToolSource;
  await assert.rejects(
    () =>
      createAgentServer({
        dataDir: mcpDir,
        profiles: [profile],
        providers: [DEFAULT_PROVIDER],
        registeredTools: [makeLargeTool()],
        mcpSources: [fakeMcp],
        resolveCredential: () => 'secret',
        protocol: new MockProtocol([]),
      }),
    (err: unknown) => err instanceof ServiceError && err.code === 'volume-already-open' && err.status === 409,
  );
  assert.equal(mcpConnectCalls, 0, 'MCP source MUST NOT connect when volume lock fails');
});
