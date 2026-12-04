/** Comprehensive v0.11.0 verification suite:
 *  1. Unified live in-memory `SkillLoader` (multi-root, transform, staticSkills, lenient/strict,
 *     coalescing single-flight reload, debounced lstat watcher, 1-to-1 late binding, single-writer 409,
 *     zero `.skill-blobs/` / `skills.json`, legacy `skills.json` compat, `skills_changed` WatchEvent,
 *     Turn-Start pinned HostSurfaceSnapshot, strict `load_skill` intersection, explicit skill errors).
 *  2. `Session.updateMetadata` (top-level Merge-Patch, nested null, empty delete, 16 KiB cap, zero-write no-op,
 *     `touchUpdatedAt`, zero WatchEvent, isolation from `Conversation.metadata`, active-turn & drifted allowed,
 *     `Session.view()` / `listSessionSummaries()` / `rewind()` / `forkSession()` consistency).
 *  3. Complete read-only trajectory APIs (`branches()`, `turns(opts?)`, `toolFacts(opts?)`,
 *     `readArtifact(ref, opts?)` across `.json`/`.bin`/`p1.`/`resultBody`/`preparedRef`/inline-image-404/
 *     anti-symlink/pre-slice SHA-256/per-session-dir & flat/warm & cold/accounting timeline-interval) + Index v4. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  ServiceError,
  createAgentServer,
  createSkillLoader,
  defineProfile,
  defineTool,
  isValidSkillPrefixFilter,
  type ModelRequest,
  type ProviderProtocol,
  type SkillDefinition,
  type SkillReloadEvent,
  type WatchEvent,
} from '../src/index.js';
import { INDEX_VERSION, VALIDATION_FAMILY } from '../src/storage/journalIndex.js';
import { Journal } from '../src/storage/journal.js';
import { SessionInspector } from '../src/session/inspector.js';
import { getSessionServerControl, getSessionJournalForInternal } from '../src/session/session.js';
import { getSkillLoaderControl } from '../src/surface/skillLoader.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function sha256Hex(input: string | Buffer): string {
  return createHash('sha256').update(input).digest('hex');
}

function writeSkillFile(
  rootDir: string,
  relSkillDir: string,
  name: string,
  description: string,
  body: string,
): string {
  const dir = join(rootDir, relSkillDir);
  mkdirSync(dir, { recursive: true });
  const file = join(dir, 'SKILL.md');
  writeFileSync(file, `---\nname: ${name}\ndescription: ${description}\n---\n${body}\n`, 'utf8');
  return dir;
}

async function waitFor(predicate: () => boolean, timeoutMs = 4000, intervalMs = 15): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise(r => setTimeout(r, intervalMs));
  }
  assert.ok(predicate(), `timed out waiting after ${timeoutMs}ms`);
}

// ============================================================================
// 1. SkillLoader: Multi-Root, Transform, StaticSkills, Duplicates, Lenient/Strict, Memory APIs
// ============================================================================

test('v0.11.0 T1: SkillLoader multi-root merge order, onDuplicate, lenient vs strict, host-path stripping, read APIs, and close semantics', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-loader-t1-');
  const rootA = join(baseDir, 'root-a');
  const rootB = join(baseDir, 'root-b');
  const missingRoot = join(baseDir, 'not-yet-created');

  writeSkillFile(rootA, 'domain/rust', 'rust', 'Rust from A', 'BODY_A_RUST');
  writeSkillFile(rootA, 'domain/only-a', 'only-a', 'Only A', 'BODY_ONLY_A');
  writeSkillFile(rootB, 'domain/rust', 'rust', 'Rust from B', 'BODY_B_RUST');
  writeSkillFile(rootB, 'ops/deploy', 'deploy', 'Deploy from B', 'BODY_DEPLOY');
  // Add a broken SKILL.md in rootB (missing description)
  mkdirSync(join(rootB, 'broken/bad'), { recursive: true });
  writeFileSync(join(rootB, 'broken/bad/SKILL.md'), '---\nname: bad\n---\nMissing description', 'utf8');

  // Invalid watch options -> 400 invalid-server-config
  for (const badWatch of [
    { pollIntervalMs: 49 },
    { pollIntervalMs: 1.5 },
    { debounceMs: -1 },
    { enabled: 'yes' as unknown as boolean },
    { extra: true } as unknown as { enabled: boolean },
  ]) {
    assert.throws(
      () => createSkillLoader({ roots: [rootA], watch: badWatch }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
    );
  }

  // Invalid discoverOptions.validationMode -> 400 invalid-server-config
  assert.throws(
    () => createSkillLoader({
      roots: [rootA],
      discoverOptions: { validation: 'boom' as unknown as 'lenient' },
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
  );

  // Default lenient + first-wins + transform + staticSkills + missing root warning
  const staticOverride: SkillDefinition = {
    id: 'domain/rust',
    description: 'Static rust (loses under first-wins)',
    body: 'BODY_STATIC_RUST',
  };
  const staticExtra: SkillDefinition = {
    id: 'static/helper',
    description: 'Static helper skill.',
    body: 'BODY_STATIC_HELPER',
  };

  const loaderFirst = createSkillLoader({
    roots: [rootA, rootB, missingRoot],
    staticSkills: [staticOverride, staticExtra],
    transform: (discovered) => discovered.map(s => ({
      ...s,
      description: `${s.description} [tx]`,
    })),
  });
  t.after(() => loaderFirst.close());

  // Verify diagnostics include root-not-found & parse error warnings (non-fatal under lenient)
  const diags = loaderFirst.diagnostics();
  assert.ok(diags.some(d => d.code === 'root-not-found'));
  assert.ok(diags.some(d => d.severity === 'error'));

  // Verify merge order & first-wins: rootA wins over rootB and staticSkills
  const rust = loaderFirst.get('domain/rust');
  assert.ok(rust !== null);
  assert.equal(rust.body, 'BODY_A_RUST');
  assert.equal(rust.description, 'Rust from A [tx]');
  // Strip ALL host paths and internal fields (sourceDir, skillFile, rootDir, bytes, sha256)
  assert.equal('sourceDir' in (rust as Record<string, unknown>), false);
  assert.equal('skillFile' in (rust as Record<string, unknown>), false);
  assert.equal('rootDir' in (rust as Record<string, unknown>), false);
  assert.equal('bytes' in (rust as Record<string, unknown>), false);
  assert.equal('sha256' in (rust as Record<string, unknown>), false);

  // Defensive clone: mutating returned object does NOT mutate loader memory
  (rust as { body: string }).body = 'MUTATED';
  assert.equal(loaderFirst.get('domain/rust')?.body, 'BODY_A_RUST');

  // get() returns null on missing or invalid ID
  assert.equal(loaderFirst.get('does/not-exist'), null);
  assert.equal(loaderFirst.get('../traversal'), null);
  assert.equal(loaderFirst.get(''), null);

  // skills() & prefix filter + 400 invalid-skill-id on bad prefix
  assert.deepEqual(
    loaderFirst.skills().map(s => s.id),
    ['domain/only-a', 'domain/rust', 'ops/deploy', 'static/helper'],
  );
  assert.deepEqual(
    loaderFirst.skills({ prefix: 'domain/' }).map(s => s.id),
    ['domain/only-a', 'domain/rust'],
  );
  assert.throws(
    () => loaderFirst.skills({ prefix: '../bad/' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
  );

  // snapshot() returns ASCII-sorted SkillDefinitions
  assert.deepEqual(
    loaderFirst.snapshot().map(s => s.id),
    ['domain/only-a', 'domain/rust', 'ops/deploy', 'static/helper'],
  );

  // last-wins: staticSkills comes AFTER transformedDiscovered so staticOverride wins!
  const loaderLast = createSkillLoader({
    roots: [rootA, rootB],
    staticSkills: [staticOverride],
    discoverOptions: { onDuplicate: 'last-wins' },
  });
  t.after(() => loaderLast.close());
  assert.equal(loaderLast.get('domain/rust')?.body, 'BODY_STATIC_RUST');

  // strict mode: fails construction on broken SKILL.md OR duplicate with onDuplicate: 'error'
  assert.throws(
    () => createSkillLoader({ roots: [rootB], discoverOptions: { validation: 'strict' } }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );
  assert.throws(
    () => createSkillLoader({
      roots: [rootA],
      staticSkills: [staticOverride],
      discoverOptions: { onDuplicate: 'error', validation: 'strict' },
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );

  // strict mode with ONLY missing root succeeds (root-not-found is a warning, not fatal)
  const loaderStrictMissing = createSkillLoader({
    roots: [missingRoot],
    discoverOptions: { validation: 'strict' },
  });
  t.after(() => loaderStrictMissing.close());
  assert.deepEqual(loaderStrictMissing.skills(), []);
  assert.ok(loaderStrictMissing.diagnostics().some(d => d.code === 'root-not-found'));

  // Create missingRoot later and reload -> picks up newly created skill!
  writeSkillFile(missingRoot, 'fresh/card', 'card', 'Fresh card', 'FRESH_BODY');
  const firstReload = await loaderStrictMissing.reload();
  assert.equal(firstReload.changed, true);
  assert.deepEqual(firstReload.added, ['fresh/card']);
  assert.equal(firstReload.generation, undefined, 'standalone reload must omit generation');
  assert.equal(loaderStrictMissing.get('fresh/card')?.body, 'FRESH_BODY');

  // Explicit reload() under strict mode rejects on broken SKILL.md AND preserves previous valid snapshot!
  writeFileSync(join(missingRoot, 'fresh/card/SKILL.md'), '---\nname: card\n---\nBroken!', 'utf8');
  await assert.rejects(
    () => loaderStrictMissing.reload(),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );
  assert.equal(loaderStrictMissing.get('fresh/card')?.body, 'FRESH_BODY', 'failed reload MUST preserve previous snapshot');

  // Post-close semantics: reload() throws 503 loader-closed, read APIs return last frozen snapshot
  await loaderStrictMissing.close();
  await loaderStrictMissing.close(); // idempotent
  await assert.rejects(
    () => loaderStrictMissing.reload(),
    (e: unknown) => e instanceof ServiceError && e.code === 'loader-closed' && e.status === 503,
  );
  assert.equal(loaderStrictMissing.get('fresh/card')?.body, 'FRESH_BODY');
  assert.equal(loaderStrictMissing.skills().length, 1);
  assert.equal(loaderStrictMissing.snapshot().length, 1);
});

// ============================================================================
// 2. SkillLoader: Coalescing Reload, Lock-Free onReload, Debounced Watcher, Late Binding & Ownership
// ============================================================================

test('v0.11.0 T2: SkillLoader coalescing single-flight reload, lock-free onReload, debounced watcher (incl. resources & broken SKILL.md), 1-to-1 late binding, 409 skill-loader-managed, and server.close drain', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-loader-t2-');
  const skillsRoot = join(baseDir, 'skills');
  const skillDir = writeSkillFile(skillsRoot, 'domain/guide', 'guide', 'Guide v1', 'GUIDE_V1');

  // 2a) Standalone debounced watcher + bundled resource edits + half-written broken SKILL.md + lock-free onReload
  const events: SkillReloadEvent[] = [];
  let reentrantReloadTriggered = false;
  let reentrantReloadResult: { changed: boolean } | null = null;

  const standaloneLoader = createSkillLoader({
    roots: [skillsRoot],
    discoverOptions: { validation: 'strict' },
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 40 },
    onReload: (ev) => {
      events.push(ev);
      // Lock-free read inside onReload
      assert.ok(standaloneLoader.skills().length >= 1);
      if (!reentrantReloadTriggered && ev.changed && ev.updated.includes('domain/guide')) {
        reentrantReloadTriggered = true;
        // Reentrant reload() inside onReload MUST NOT deadlock!
        void standaloneLoader.reload().then(r => {
          reentrantReloadResult = { changed: r.changed };
        });
      }
    },
  });
  t.after(() => standaloneLoader.close());

  // Modify SKILL.md -> watcher auto-reloads
  await new Promise(r => setTimeout(r, 70));
  writeSkillFile(skillsRoot, 'domain/guide', 'guide', 'Guide v2', 'GUIDE_V2');
  await waitFor(() => standaloneLoader.get('domain/guide')?.body === 'GUIDE_V2');
  await waitFor(() => reentrantReloadResult !== null);
  assert.equal(reentrantReloadResult!.changed, false);
  assert.equal(events.some(e => e.changed && e.updated.includes('domain/guide') && e.generation === undefined), true);

  // Add bundled resource file WITHOUT modifying SKILL.md -> fingerprint MUST detect & reload!
  mkdirSync(join(skillDir, 'references'), { recursive: true });
  writeFileSync(join(skillDir, 'references', 'checklist.md'), '# Checklist v1', 'utf8');
  await waitFor(() => (standaloneLoader.get('domain/guide')?.resources?.length ?? 0) === 1);
  assert.equal(standaloneLoader.get('domain/guide')?.resources?.[0]?.path, 'references/checklist.md');

  // Edit bundled resource file size/mtime -> watcher reloads and updates bytes!
  const prevBytes = standaloneLoader.get('domain/guide')?.resources?.[0]?.bytes;
  writeFileSync(join(skillDir, 'references', 'checklist.md'), '# Checklist v2 with more bytes!!', 'utf8');
  await waitFor(() => (standaloneLoader.get('domain/guide')?.resources?.[0]?.bytes ?? 0) > (prevBytes ?? 0));

  // Half-written broken SKILL.md under strict mode -> watcher catches error, preserves snapshot, notifies onReload({ error })
  writeFileSync(join(skillDir, 'SKILL.md'), '---\nname: guide\n---\nTruncated without description', 'utf8');
  await waitFor(() => events.some(e => e.error !== undefined));
  assert.equal(standaloneLoader.get('domain/guide')?.body, 'GUIDE_V2', 'broken edit MUST preserve previous snapshot');

  // Fix SKILL.md -> watcher auto-recovers!
  writeSkillFile(skillsRoot, 'domain/guide', 'guide', 'Guide v3', 'GUIDE_V3');
  await waitFor(() => standaloneLoader.get('domain/guide')?.body === 'GUIDE_V3');
  await standaloneLoader.close();

  // 2b) 1-to-1 late binding, startup failure non-binding, single-writer 409, and server.close() drain
  const bindEvents: SkillReloadEvent[] = [];
  const serverLoader = createSkillLoader({
    roots: [skillsRoot],
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 40 },
    onReload: ev => bindEvents.push(ev),
  });
  t.after(() => serverLoader.close());

  const prof = defineProfile({
    id: 'main',
    instructions: 'Main.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: ['domain/*'] },
  });

  // Mutual exclusivity: passing BOTH skills and skillLoader -> 400 invalid-server-config
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'both-fail'),
      profiles: [prof],
      providers: [DEFAULT_PROVIDER],
      skills: [{ id: 'a/b', description: 'x', body: 'y' }],
      skillLoader: serverLoader,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
  );

  // Passing an already-closed loader -> 400 invalid-server-config
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'closed-loader-fail'),
      profiles: [prof],
      providers: [DEFAULT_PROVIDER],
      skillLoader: standaloneLoader,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
  );

  // Startup failure (invalid storage) MUST NOT consume/bind `serverLoader`!
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'bad-storage-fail'),
      storage: { sessionsDir: '../escape' },
      profiles: [prof],
      providers: [DEFAULT_PROVIDER],
      skillLoader: serverLoader,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
  );

  // Now bind `serverLoader` to a real AgentServer
  const srv = await createAgentServer({
    dataDir: join(baseDir, 'srv-main'),
    profiles: [prof],
    providers: [DEFAULT_PROVIDER],
    skillLoader: serverLoader,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srv.close());

  assert.deepEqual(srv.listSkills().map(s => s.id), ['domain/guide']);

  // Second AgentServer with already-bound `serverLoader` -> 400 invalid-server-config
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'srv-dup'),
      profiles: [prof],
      providers: [DEFAULT_PROVIDER],
      skillLoader: serverLoader,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
  );

  // Single-writer ownership: direct updateSurface({ skills }) -> 409 skill-loader-managed!
  await assert.rejects(
    () => srv.updateSurface({ skills: [] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-loader-managed' && e.status === 409,
  );
  // Non-skill updateSurface still succeeds!
  const nonSkillUp = await srv.updateSurface({ workspaceInstructions: 'Updated WS' });
  assert.equal(nonSkillUp.changed, true);

  // Coalescing single-flight reload while bound -> generation is populated when changed, omitted when unchanged!
  writeSkillFile(skillsRoot, 'domain/guide', 'guide', 'Guide v4', 'GUIDE_V4');
  const [r1, r2, r3] = await Promise.all([
    serverLoader.reload(),
    serverLoader.reload(),
    serverLoader.reload(),
  ]);
  assert.ok(r1.changed || r2.changed || r3.changed);
  const changedRes = [r1, r2, r3].find(r => r.changed)!;
  assert.equal(typeof changedRes.generation, 'number');
  assert.ok(changedRes.generation! >= 3);
  const noopRes = await serverLoader.reload();
  assert.equal(noopRes.changed, false);
  assert.equal(noopRes.generation, undefined, 'no-op reload must omit generation');

  // Verify watcher updates bound server live
  writeSkillFile(skillsRoot, 'domain/guide', 'guide', 'Guide v5', 'GUIDE_V5');
  await waitFor(() => srv.listSkills()[0]?.description === 'Guide v5');
  assert.ok(bindEvents.some(e => e.changed && e.generation !== undefined));

  // Verify `loader.close()` stops watching without closing the bound `server`!
  const srv2Loader = createSkillLoader({
    roots: [skillsRoot],
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 40 },
  });
  const srv2 = await createAgentServer({
    dataDir: join(baseDir, 'srv-loader-close'),
    profiles: [prof],
    providers: [DEFAULT_PROVIDER],
    skillLoader: srv2Loader,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srv2.close());
  await srv2Loader.close();
  // Server MUST stay open and keep serving last loaded skills!
  assert.equal(srv2.listSkills()[0]?.description, 'Guide v5');
  await assert.rejects(
    () => srv2.updateSurface({ skills: [] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-loader-managed' && e.status === 409,
  );
  await srv2.close();

  // `server.close()` cleanly unbinds loader and stops its watcher
  await srv.close();
  // Loader can still be read/reloaded standalone after server unbind until loader.close()
  const afterCloseRes = await serverLoader.reload();
  assert.equal(afterCloseRes.generation, undefined);
});

// ============================================================================
// 3. `skills_changed`, Turn-Start Pinning, Strict `load_skill`, Error Distinction, Legacy `skills.json`
// ============================================================================

test('v0.11.0 T3: skills_changed WatchEvent (skills & profiles), strict load_skill intersection fix, explicit skill errors, queued directive drain, and legacy skills.json cleanup', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-watch-t3-');
  const skillsRoot = join(baseDir, 'skills');
  writeSkillFile(skillsRoot, 'domain/rust', 'rust', 'Rust v1', 'RUST_BODY_V1');
  writeSkillFile(skillsRoot, 'domain/old', 'old', 'Old skill', 'OLD_BODY');
  writeSkillFile(skillsRoot, 'ops/secret', 'secret', 'Ops secret', 'OPS_SECRET_BODY');

  const loader = createSkillLoader({ roots: [skillsRoot] });
  t.after(() => loader.close());

  const makeMainProfile = (allowed: readonly string[], defaults: readonly string[] = ['domain/rust']) => defineProfile({
    id: 'main_prof',
    instructions: 'Main.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: allowed, defaultSkills: defaults },
    delegation: { allowedProfiles: ['ops_prof', 'eph_prof', 'closed_prof'], maxDepth: 2, maxActiveChildren: 5, inheritSkills: 'intersect' },
  });
  const makeOpsProfile = (allowed: readonly string[]) => defineProfile({
    id: 'ops_prof',
    instructions: 'Ops.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: allowed },
    retention: 'persistent',
  });
  const ephProf = defineProfile({
    id: 'eph_prof',
    instructions: 'Ephemeral.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: ['domain/*'] },
    retention: 'ephemeral',
  });
  const closedProf = defineProfile({
    id: 'closed_prof',
    instructions: 'Closed.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: ['domain/*'] },
    retention: 'persistent',
  });

  const observedSystems: string[] = [];
  const loadSkillReceipts: string[] = [];
  const holdEntered = deferred<void>();
  const holdRelease = deferred<void>();
  const holdTool = defineTool({
    name: 'hold_t3',
    description: 'Hold turn.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { ok: true };
    },
  });

  let callLoadSkillNext = false;
  let callHoldNext = false;
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      const sys = req.payload.messages.find(m => m.role === 'system')?.content ?? '';
      observedSystems.push(sys);
      for (const m of req.payload.messages) {
        if (m.role === 'tool' && m.callId === 'ls_revoked') {
          loadSkillReceipts.push(m.content);
        }
      }
      if (callLoadSkillNext) {
        callLoadSkillNext = false;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ls_revoked', name: 'load_skill', arguments: JSON.stringify({ id: 'domain/rust' }) }],
        };
        return;
      }
      if (callHoldNext) {
        callHoldNext = false;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'hd_t3', name: 'hold_t3', arguments: '{}' }],
        };
        return;
      }
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: join(baseDir, 'data-psd'),
    profiles: [
      defineProfile({
        id: 'main_prof',
        instructions: 'Main.',
        models: { default: 'prov/fast' },
        tools: ['hold_t3'],
        knowledge: { allowedSkills: ['domain/*'], defaultSkills: ['domain/rust'] },
        delegation: { allowedProfiles: ['ops_prof', 'eph_prof', 'closed_prof'], maxDepth: 2, maxActiveChildren: 5, inheritSkills: 'intersect' },
      }),
      makeOpsProfile(['ops/*']),
      ephProf,
      closedProf,
    ],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdTool],
    skillLoader: loader,
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  // 3a) Explicit skills error distinction on createSession, conversations.create, and Directive
  await assert.rejects(
    () => server.createSession({ profileId: 'main_prof', skills: ['../bad'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
  );
  await assert.rejects(
    () => server.createSession({ profileId: 'main_prof', skills: ['domain/missing'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-registered' && e.status === 400,
  );
  await assert.rejects(
    () => server.createSession({ profileId: 'main_prof', skills: ['ops/secret'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-allowed' && e.status === 400,
  );

  const session = await server.createSession({ sessionId: 'S_T3', profileId: 'main_prof' });
  const opsChild = await session.conversations.create({ conversationId: 'ops_c', parentId: 'main', profileId: 'ops_prof' });
  const ephChild = await session.conversations.create({ conversationId: 'eph_c', parentId: 'main', profileId: 'eph_prof' });
  const closedChild = await session.conversations.create({ conversationId: 'closed_c', parentId: 'main', profileId: 'closed_prof' });
  await closedChild.cancel({ closeConversation: true });
  void opsChild;
  void ephChild;

  // Directive({ type: 'skills' }) non-array / invalid-skill-id / skill-not-registered / skill-not-allowed
  await assert.rejects(
    () => session.directive('followUp', [{ type: 'skills', skills: 'not-array' as unknown as string[] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );
  await assert.rejects(
    () => session.directive('followUp', [{ type: 'skills', skills: ['../bad'] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
  );
  await assert.rejects(
    () => session.directive('followUp', [{ type: 'skills', skills: ['domain/absent'] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-registered' && e.status === 400,
  );
  await assert.rejects(
    () => session.directive('followUp', [{ type: 'skills', skills: ['ops/secret'] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-allowed' && e.status === 400,
  );

  // 3b) WatchStream `skills_changed` (all-session + conversation-scoped)
  const allEvents: WatchEvent[] = [];
  const opsEvents: WatchEvent[] = [];
  const acAll = new AbortController();
  const acOps = new AbortController();
  const watchAll = session.watch({ signal: acAll.signal });
  const watchOps = session.watch({ conversationId: 'ops_c', signal: acOps.signal });
  const pumpAll = (async () => {
    try {
      for await (const ev of watchAll) allEvents.push(ev);
    } catch { /* abort */ }
  })();
  const pumpOps = (async () => {
    try {
      for await (const ev of watchOps) opsEvents.push(ev);
    } catch { /* abort */ }
  })();
  await waitFor(() => allEvents.length >= 1 && opsEvents.length >= 1);

  // Mutate disk skills: add domain/new, update domain/rust, delete domain/old
  writeSkillFile(skillsRoot, 'domain/new', 'new', 'New skill', 'NEW_BODY');
  writeSkillFile(skillsRoot, 'domain/rust', 'rust', 'Rust v2', 'RUST_BODY_V2');
  rmSync(join(skillsRoot, 'domain/old'), { recursive: true, force: true });
  const rel1 = await loader.reload();
  assert.equal(rel1.changed, true);

  await waitFor(() =>
    allEvents.filter(e => e.type === 'skills_changed').length === 2,
  );
  const scEvents = allEvents.filter((e): e is Extract<WatchEvent, { type: 'skills_changed' }> => e.type === 'skills_changed');
  // Emitted for `main` and `eph_c`, NOT for `ops_c` (unaffected) and NOT for `closed_c` (closed)!
  assert.deepEqual(scEvents.map(e => e.conversationId).sort(), ['eph_c', 'main']);
  for (const ev of scEvents) {
    assert.equal(ev.generation, rel1.generation);
    assert.deepEqual(ev.addedSkills, ['domain/new']);
    assert.deepEqual(ev.removedSkills, ['domain/old']);
    assert.deepEqual(ev.updatedSkills, ['domain/rust']);
  }
  assert.equal(opsEvents.filter(e => e.type === 'skills_changed').length, 0, 'ops_c must receive zero noisy skills_changed events');

  // 3c) `updateSurface({ profiles })` triggers `skills_changed` when a profile's allowedSkills changes!
  const profUp = await server.updateSurface({
    profiles: [
      defineProfile({
        id: 'main_prof',
        instructions: 'Main.',
        models: { default: 'prov/fast' },
        tools: ['hold_t3'],
        // Revoke `domain/rust` from main_prof while leaving `domain/new` allowed!
        knowledge: { allowedSkills: ['domain/new'], defaultSkills: [] },
        delegation: { allowedProfiles: ['ops_prof', 'eph_prof', 'closed_prof'], maxDepth: 2, maxActiveChildren: 5, inheritSkills: 'intersect' },
      }),
      // Expand ops_prof to also allow `domain/rust`!
      makeOpsProfile(['ops/*', 'domain/rust']),
      ephProf,
      closedProf,
    ],
  });
  await waitFor(() => opsEvents.some(e => e.type === 'skills_changed'));
  const opsSc = opsEvents.find((e): e is Extract<WatchEvent, { type: 'skills_changed' }> => e.type === 'skills_changed')!;
  assert.equal(opsSc.generation, profUp.generation);
  assert.deepEqual(opsSc.addedSkills, ['domain/rust']);
  assert.deepEqual(opsSc.removedSkills, []);
  assert.deepEqual(opsSc.updatedSkills, []);

  acAll.abort();
  acOps.abort();
  await Promise.all([pumpAll, pumpOps]);

  // 3d) Strict `load_skill` intersection fix: `domain/rust` is STILL in main's `loadedSkills` AND live catalog,
  //     yet revoked from `main_prof.allowedSkills` -> Layer 3 omits it AND `load_skill({ id: 'domain/rust' })` returns `404 skill-not-found`!
  assert.deepEqual(session.conversations.get('main')?.record().activeBinding.loadedSkills, ['domain/rust']);
  callLoadSkillNext = true;
  await session.submit('try loading revoked pinned skill');
  await session.whenIdle();
  assert.ok(!observedSystems.at(-2)!.includes('RUST_BODY_V2'), 'Layer 3 MUST omit revoked pinned skill');
  assert.equal(loadSkillReceipts.length, 1);
  assert.equal(JSON.parse(loadSkillReceipts[0]!).error.code, 'skill-not-found');

  // 3e) Queued `PendingDirective({ type: 'skills', skills: ['domain/new'] })` drained AFTER `domain/new` is deleted from disk!
  callHoldNext = true;
  const heldTurn = session.submit('hold-before-delete');
  await holdEntered.promise;
  await session.directive('followUp', [
    { type: 'skills', skills: ['domain/new'] },
    { type: 'message', content: 'drain-after-delete' },
  ]);
  rmSync(join(skillsRoot, 'domain/new'), { recursive: true, force: true });
  await loader.reload();
  holdRelease.resolve();
  await heldTurn;
  await session.whenIdle();
  assert.deepEqual(session.conversations.get('main')?.record().activeBinding.loadedSkills, ['domain/new']);
  assert.ok(!observedSystems.at(-1)!.includes('NEW_BODY'), 'Layer 3 smoothly omits deleted skill on queued directive drain');

  // 3f) Legacy `skills.json` ignored on openSession & best-effort removed on deleteSession (flat layout too!)
  await session.close();
  const psdLegacyPath = join(baseDir, 'data-psd', 'sessions', 'S_T3', 'skills.json');
  writeFileSync(psdLegacyPath, '{"version":2,"corrupt":', 'utf8');
  const reopenedPsd = await server.openSession('S_T3');
  await reopenedPsd.close();
  await server.deleteSession('S_T3');
  assert.equal(existsSync(psdLegacyPath), false);
  assert.equal(existsSync(join(baseDir, 'data-psd', '.skill-blobs')), false);

  const flatSrv = await createAgentServer({
    dataDir: join(baseDir, 'data-flat'),
    storage: { layout: 'flat' },
    profiles: [defineProfile({ id: 'main_prof', instructions: 'Flat.', models: { default: 'prov/fast' } })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => flatSrv.close());
  const flatSess = await flatSrv.createSession({ sessionId: 'S_FLAT_LEG', profileId: 'main_prof' });
  await flatSess.close();
  const flatLegacyPath = join(baseDir, 'data-flat', 'sessions', 'S_FLAT_LEG.skills.json');
  writeFileSync(flatLegacyPath, '{legacy}', 'utf8');
  const reopenedFlat = await flatSrv.openSession('S_FLAT_LEG');
  await reopenedFlat.close();
  await flatSrv.deleteSession('S_FLAT_LEG');
  assert.equal(existsSync(flatLegacyPath), false);
});

// ============================================================================
// 4. `Session.updateMetadata` + `Session.view()` / `listSessionSummaries()` / `rewind()` / `forkSession()`
// ============================================================================

test('v0.11.0 T4: Session.updateMetadata Merge-Patch, 16 KiB cap, zero-write no-op, touchUpdatedAt, zero WatchEvent, active-turn & drifted allowed, rewind & forkSession consistency', async t => {
  const dataDir = tempDataDir(t, 'solaris-v011-meta-t4-');
  const holdEntered = deferred<void>();
  const holdRelease = deferred<void>();
  const holdToolV1 = defineTool({
    name: 'hold_meta',
    description: 'Hold turn for mid-turn updateMetadata.',
    parameters: { type: 'object', properties: { a: { type: 'string' } } },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { ok: true };
    },
  });
  const holdToolV2 = defineTool({
    name: 'hold_meta',
    description: 'Hold turn v2.',
    parameters: { type: 'object', properties: { a: { type: 'string' }, b: { type: 'number' } } },
    execute: () => ({ ok: true }),
  });

  const makeProf = () => defineProfile({
    id: 'main',
    instructions: 'Meta test.',
    models: { default: 'prov/fast' },
    tools: ['hold_meta'],
    delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2 },
  });
  const workerProf = defineProfile({
    id: 'worker',
    instructions: 'Worker.',
    models: { default: 'prov/fast' },
  });

  let callHold = false;
  const proto: ProviderProtocol = {
    async *stream() {
      if (callHold) {
        callHold = false;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'hm1', name: 'hold_meta', arguments: '{}' }],
        };
        return;
      }
      yield { type: 'result', text: 'reply', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [makeProf(), workerProf],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdToolV1],
    resolveCredential: () => 'k',
    protocol: proto,
  });

  const session = await server.createSession({
    sessionId: 'S_META',
    profileId: 'main',
    metadata: { tenant: 't1', title: 'Initial', nested: { a: 1, b: 2 } },
  });

  // Strict invalid inputs -> 400 invalid-input
  for (const badPatch of [
    null,
    [],
    'str',
    42,
    { bad: undefined },
    { nested: { deep: undefined } },
    { arr: [1, undefined] },
    { num: Number.NaN },
    { inf: Number.POSITIVE_INFINITY },
    { lone: '\ud800' },
  ]) {
    await assert.rejects(
      () => session.updateMetadata(badPatch as unknown as Record<string, unknown>),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
    );
  }
  await assert.rejects(
    () => session.updateMetadata({ ok: 1 }, { touchUpdatedAt: 'yes' as unknown as boolean }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );
  await assert.rejects(
    () => session.updateMetadata({ ok: 1 }, { unknownOpt: true } as unknown as { touchUpdatedAt: boolean }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
  );
  // > 16 KiB cap -> 400 invalid-input { field: 'metadata', maxBytes: 16384 }
  await assert.rejects(
    () => session.updateMetadata({ big: 'x'.repeat(16_385) }),
    (e: unknown) => e instanceof ServiceError
      && e.code === 'invalid-input'
      && e.status === 400
      && e.details?.field === 'metadata'
      && e.details?.maxBytes === 16_384,
  );

  // Turn 1 -> safe point P1
  await session.submit('turn 1');
  await session.whenIdle();
  const p1 = session.safePoints().at(-1)!.pointId;
  const updatedAtBefore = session.view().updatedAt;

  // WatchStream MUST receive ZERO events from updateMetadata!
  const watchEvents: WatchEvent[] = [];
  const ac = new AbortController();
  const watchStream = session.watch({ signal: ac.signal });
  const watchTask = (async () => {
    try {
      for await (const ev of watchStream) watchEvents.push(ev);
    } catch { /* abort */ }
  })();
  await waitFor(() => watchEvents.length === 1); // initial snapshot

  // Top-level Merge-Patch preserving nested `null`, default touchUpdatedAt: false
  const seqBeforePatch = getSessionJournalForInternal(session).seq;
  const merged = await session.updateMetadata({
    title: 'Renamed',
    nested: { keepNull: null, replaced: true },
  });
  assert.deepEqual(merged, {
    tenant: 't1',
    title: 'Renamed',
    nested: { keepNull: null, replaced: true },
  });
  assert.equal(getSessionJournalForInternal(session).seq, seqBeforePatch + 1);
  assert.deepEqual(session.view().metadata, merged);
  assert.equal(session.view().updatedAt, updatedAtBefore, 'touchUpdatedAt defaults to false');
  // Strict isolation from Conversation.metadata!
  assert.deepEqual(session.conversations.get('main')?.record().metadata, {
    tenant: 't1',
    title: 'Initial',
    nested: { a: 1, b: 2 },
  });

  // Zero-write no-op short-circuit when canonically unchanged AND !touchUpdatedAt!
  const seqAfterPatch = getSessionJournalForInternal(session).seq;
  const noop1 = await session.updateMetadata({ title: 'Renamed', missing: null });
  assert.deepEqual(noop1, merged);
  assert.equal(getSessionJournalForInternal(session).seq, seqAfterPatch, 'canonical no-op MUST NOT write to journal');

  // touchUpdatedAt: true with empty patch DOES write and advance updatedAt!
  await new Promise(r => setTimeout(r, 15));
  const touched = await session.updateMetadata({}, { touchUpdatedAt: true });
  assert.deepEqual(touched, merged);
  assert.equal(getSessionJournalForInternal(session).seq, seqAfterPatch + 1, 'touchUpdatedAt: true MUST commit even on empty patch');
  assert.ok(session.view().updatedAt > updatedAtBefore, 'updatedAt must advance when touchUpdatedAt: true');

  // Verify ZERO WatchStream events emitted for any of the updateMetadata calls!
  await new Promise(r => setTimeout(r, 25));
  assert.equal(watchEvents.length, 1, 'updateMetadata MUST NOT emit WatchStream events');
  ac.abort();
  await watchTask;

  // Allowed during active running turn!
  callHold = true;
  const activeTurn = session.submit('active-turn');
  await holdEntered.promise;
  const midTurnMeta = await session.updateMetadata({ phase: 'mid-turn' });
  assert.equal(midTurnMeta?.phase, 'mid-turn');
  holdRelease.resolve();
  await activeTurn;
  await session.whenIdle();

  // Create child + setForeground('w1') + updateLimits before rewind(p1)
  await session.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
  await session.conversations.setForeground('w1');
  await session.updateLimits({ maxSessionTokens: 500_000 });
  const preRewindMeta = session.view().metadata;
  const preRewindUpdatedAt = session.view().updatedAt;

  // Rewind to P1 -> MUST preserve live metadata, updatedAt, maxSessionTokens AND restore foregroundConversationId='main'!
  await session.rewind(p1);
  assert.equal(session.view().foregroundConversationId, 'main');
  assert.deepEqual(session.view().metadata, preRewindMeta);
  assert.equal(session.view().maxSessionTokens, 500_000);
  assert.ok(session.view().updatedAt >= preRewindUpdatedAt);

  // Fork from head (no pointId, no metadata) -> inherits post-rewind preserved metadata!
  const headFork = await server.forkSession('S_META', { newSessionId: 'S_HEAD_FORK' });
  assert.deepEqual(headFork.view().metadata, preRewindMeta);
  assert.deepEqual(headFork.conversations.get('main')?.record().metadata, {
    tenant: 't1',
    title: 'Initial',
    nested: { a: 1, b: 2 },
  });
  await headFork.close();

  // Fork from P1 (no metadata) -> sees P1-time metadata (before updateMetadata)!
  const p1Fork = await server.forkSession('S_META', { pointId: p1, newSessionId: 'S_P1_FORK' });
  assert.deepEqual(p1Fork.view().metadata, { tenant: 't1', title: 'Initial', nested: { a: 1, b: 2 } });
  await p1Fork.close();

  // Fork with explicit options.metadata -> overrides ONLY session:meta.metadata, NOT conversation:main.metadata!
  const overrideFork = await server.forkSession('S_META', {
    pointId: p1,
    newSessionId: 'S_OVERRIDE_FORK',
    metadata: { customFork: true },
  });
  assert.deepEqual(overrideFork.view().metadata, { customFork: true });
  assert.deepEqual(overrideFork.conversations.get('main')?.record().metadata, {
    tenant: 't1',
    title: 'Initial',
    nested: { a: 1, b: 2 },
  });
  await overrideFork.close();

  // Delete all metadata keys -> clears session:meta.metadata to undefined!
  const cleared = await session.updateMetadata({ tenant: null, title: null, nested: null, phase: null });
  assert.equal(cleared, undefined);
  assert.equal(session.view().metadata, undefined);

  // Verify parity across open, warm index, tail-append, and cold no-index in listSessionSummaries & inspectSession!
  const openSummaries = await server.listSessionSummaries();
  const sOpen = openSummaries.find(s => s.sessionId === 'S_META')!;
  assert.equal(sOpen.metadata, undefined);
  assert.equal(sOpen.updatedAt, session.view().updatedAt);

  // Set metadata, close (publishes warm manifest.summary), reopen, clear metadata in tail (below publish threshold) -> verify tail clearing!
  await session.updateMetadata({ tailCheck: 'before-clear' }, { touchUpdatedAt: true });
  const warmUpdatedAt = session.view().updatedAt;
  await session.close();

  // Warm summary (closed, manifest frontier === file size)
  const warmSummaries = await server.listSessionSummaries();
  const sWarm = warmSummaries.find(s => s.sessionId === 'S_META')!;
  assert.deepEqual(sWarm.metadata, { tailCheck: 'before-clear' });
  assert.equal(sWarm.updatedAt, warmUpdatedAt);

  // Open again, clear metadata (appends 1 row in tail without re-publishing manifest yet) and inspect via lock-free inspectSession + cold summary!
  const reopened = await server.openSession('S_META');
  await new Promise(r => setTimeout(r, 15));
  await reopened.updateMetadata({ tailCheck: null }, { touchUpdatedAt: true });
  const afterClearUpdatedAt = reopened.view().updatedAt;
  assert.ok(afterClearUpdatedAt > warmUpdatedAt);

  const insp = await server.inspectSession('S_META');
  assert.equal(insp.view().metadata, undefined);
  assert.equal(insp.view().updatedAt, afterClearUpdatedAt);
  insp.close();

  // Close & delete index/ -> cold no-index summary matches identically!
  await reopened.close();
  rmSync(join(dataDir, 'sessions', 'S_META', 'index'), { recursive: true, force: true });
  const coldSummaries = await server.listSessionSummaries();
  const sCold = coldSummaries.find(s => s.sessionId === 'S_META')!;
  assert.equal(sCold.metadata, undefined);
  assert.equal(sCold.updatedAt, afterClearUpdatedAt);

  await server.close();

  // Allowed on a cold-opened `implementationIncompatible` drifted session!
  const driftedServer = await createAgentServer({
    dataDir,
    profiles: [makeProf(), workerProf],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdToolV2],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => driftedServer.close());

  const drifted = await driftedServer.openSession('S_META');
  assert.equal(drifted.view().implementation?.compatible, false);
  const driftedMeta = await drifted.updateMetadata({ recoveredNote: 'ok-while-drifted' });
  assert.deepEqual(driftedMeta, { recoveredNote: 'ok-while-drifted' });
  assert.deepEqual(drifted.view().metadata, { recoveredNote: 'ok-while-drifted' });
  await drifted.close();

  // Closed session rejects updateMetadata with 503 session-closed
  await assert.rejects(
    () => drifted.updateMetadata({ afterClose: true }),
    (e: unknown) => e instanceof ServiceError && e.code === 'session-closed' && e.status === 503,
  );
});

// ============================================================================
// 5. Trajectory Reads (`branches`, `turns`, `toolFacts`, `readArtifact`) + Index v4
// ============================================================================

test('v0.11.0 T5: branches(), turns(opts), toolFacts(opts), readArtifact (.json/.bin/p1./resultBody/preparedRef/inline-404/anti-symlink/pre-slice SHA-256/flat & psd/warm & cold), Index v4 upgrade, and accounting interval rule', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-traj-t5-');

  const makePng = (fill: number, payloadBytes: number): Buffer => {
    const signature = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    const ihdr = Buffer.alloc(4 + 4 + 13 + 4);
    ihdr.writeUInt32BE(13, 0);
    ihdr.write('IHDR', 4, 'ascii');
    ihdr.writeUInt32BE(64, 8);
    ihdr.writeUInt32BE(64, 12);
    ihdr[16] = 8;
    ihdr[17] = 2;
    const pad = Buffer.alloc(payloadBytes, fill);
    return Buffer.concat([signature, ihdr, pad]);
  };

  const bigEvidencePayload = { tag: 'EV_BRANCH', data: 'E'.repeat(12_000) };
  const bigResponseText = 'BIG_RESPONSE_PREFIX:' + 'R'.repeat(12_000) + ':END';
  const bigRawArgStr = 'A'.repeat(70_000); // > 64 KiB -> external argumentsRef AND preparedRef!
  const bigImgBytes = makePng(0x42, 10_000); // > 8 KiB -> external .bin
  const inlineImgBytes = makePng(0x24, 512); // <= 8 KiB -> inline ONLY (no .bin)
  const bigImgRef = sha256Hex(bigImgBytes);
  const inlineImgSha = sha256Hex(inlineImgBytes);
  const receiptImgBytes = makePng(0x55, 9_500); // > 8 KiB tool receipt .bin
  const receiptImgRef = sha256Hex(receiptImgBytes);

  const multiModalProvider = {
    id: 'prov',
    type: 'chat-completions' as const,
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer' as const, credentialRef: 'key' },
    models: [
      {
        id: 'fast',
        contextTokens: 200_000,
        maxOutputTokens: 16_384,
        inputModalities: ['text', 'image'] as Array<'text' | 'image'>,
      },
    ],
  };

  const makeTools = () => [
    defineTool({
      name: 'emit_artifacts',
      description: 'Emit > 8 KiB JSON evidence, > 8 KiB receipt image, and accept > 64 KiB prepared args.',
      parameters: { type: 'object', properties: { blob: { type: 'string' }, tag: { type: 'string' } } },
      parse: (raw: unknown) => {
        const args = raw as Record<string, unknown>;
        return {
          normalizedTag: String(args.tag ?? ''),
          expanded: `${String(args.blob ?? '')}_PREPARED_DIFF`,
        };
      },
      toModelParts: () => [
        { type: 'text', text: 'Receipt with big image and projection text: ' + 'P'.repeat(45_000) },
        { type: 'image', mediaType: 'image/png', data: receiptImgBytes.toString('base64') },
      ],
      execute: (_args, _ctx) => bigEvidencePayload,
    }),
    defineTool({
      name: 'branch_b_tool',
      description: 'Emit branch-B-only artifact.',
      parameters: { type: 'object', properties: {} },
      execute: () => ({ branch: 'B', filler: 'B'.repeat(10_000) }),
    }),
  ];

  const makeProfiles = () => [
    defineProfile({
      id: 'main',
      instructions: 'Trajectory test.',
      models: { default: 'prov/fast' },
      tools: ['emit_artifacts', 'branch_b_tool'],
      delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 2 },
    }),
    defineProfile({
      id: 'worker',
      instructions: 'Worker.',
      models: { default: 'prov/fast' },
      tools: ['branch_b_tool'],
    }),
  ];

  let turnCounter = 0;
  const makeProtocol = (): ProviderProtocol => ({
    async *stream(req: ModelRequest) {
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user') {
        turnCounter += 1;
        const txt = typeof last.content === 'string' ? last.content : '';
        if (txt.includes('branch-a-t1')) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{
              id: 'tc_a1',
              name: 'emit_artifacts',
              arguments: JSON.stringify({ blob: bigRawArgStr, tag: 't1' }),
            }],
          };
          return;
        }
        if (txt.includes('branch-b-worker')) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'tc_b1', name: 'branch_b_tool', arguments: '{}' }],
          };
          return;
        }
        yield { type: 'result', text: `simple-${turnCounter}`, stop: 'stop' };
        return;
      }
      // Second step after tool receipt -> return > 8 KiB response body!
      yield { type: 'result', text: bigResponseText, stop: 'stop' };
    },
  });

  // Test BOTH layouts: `per-session-dir` AND `flat`!
  for (const layout of ['per-session-dir', 'flat'] as const) {
    turnCounter = 0;
    const dataDir = join(baseDir, `data-${layout}`);
    const server = await createAgentServer({
      dataDir,
      storage: { layout },
      profiles: makeProfiles(),
      providers: [multiModalProvider],
      registeredTools: makeTools(),
      resolveCredential: () => 'k',
      protocol: makeProtocol(),
    });

    const session = await server.createSession({ sessionId: 'S_TRAJ', profileId: 'main' });

    // Branch A, Turn 1: user message with BOTH external >8KiB image AND inline <=8KiB image,
    // big rawArguments (>64KiB), big prepared (>64KiB), big evidence (>8KiB), p1. continuation,
    // big tool receipt image (>8KiB), and big response body (>8KiB)!
    await session.submit([
      { type: 'text', text: 'branch-a-t1' },
      { type: 'image', mediaType: 'image/png', data: bigImgBytes.toString('base64') },
      { type: 'image', mediaType: 'image/png', data: inlineImgBytes.toString('base64') },
    ]);
    await session.whenIdle();
    const p1 = session.safePoints().at(-1)!.pointId;

    // Branch A, Turn 2
    await session.submit('branch-a-t2');
    await session.whenIdle();
    const p2 = session.safePoints().at(-1)!.pointId;
    const branchAId = session.view().branch!.branchId;

    // Rewind to P1 -> Branch B; create child `w1`, switch foreground to `w1`, run turn on `w1`!
    await session.rewind(p1);
    const branchBId = session.view().branch!.branchId;
    const w1 = await session.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
    await session.conversations.setForeground('w1');
    await w1.followUp('branch-b-worker');
    await session.whenIdle();

    // Capture Branch B's artifact ref
    const branchBFacts = session.toolFacts({ branchId: branchBId, conversationId: 'w1', includeValues: false });
    assert.equal(branchBFacts.length, 1);
    const branchBArtifactRef = branchBFacts[0]!.artifactRef!;
    assert.ok(/^[0-9a-f]{64}$/.test(branchBArtifactRef));

    // Rewind to frozen Branch A's P2 -> Branch C, run Turn 4
    await session.rewind(p2);
    const branchCId = session.view().branch!.branchId;
    await session.submit('branch-c-t4');
    await session.whenIdle();

    // Close to publish Index v4, then verify warm open & inspector!
    await session.close();
    const manifestPath = layout === 'per-session-dir'
      ? join(dataDir, 'sessions', 'S_TRAJ', 'index', 'manifest.json')
      : join(dataDir, 'sessions', 'S_TRAJ.index', 'manifest.json');
    const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
      indexVersion: number;
      verification: { family: string };
    };
    assert.equal(manifest.indexVersion, INDEX_VERSION);
    assert.equal(INDEX_VERSION, 6);
    assert.equal(manifest.verification.family, VALIDATION_FAMILY);

    const warmSession = await server.openSession('S_TRAJ');
    getSessionJournalForInternal(warmSession).resetReadStats();

    // 5a) `branches()` on Session & SessionInspector (0 body preads on warm index!)
    const sBranches = warmSession.branches();
    assert.equal(getSessionJournalForInternal(warmSession).getReadStats().preadCount, 0, 'branches() MUST do 0 journal body preads on warm index');
    assert.deepEqual(sBranches.map(b => b.branchId), [branchAId, branchBId, branchCId]);
    assert.equal(sBranches[0]!.frozen, true);
    assert.equal(sBranches[0]!.isCurrent, false);
    assert.equal(sBranches[1]!.frozen, true);
    assert.equal(sBranches[1]!.isCurrent, false);
    assert.notEqual(sBranches[1]!.head, sBranches[1]!.baseHead);
    assert.ok(sBranches[1]!.headSeq >= sBranches[1]!.createdSeq && sBranches[1]!.createdSeq > sBranches[1]!.baseSeq);
    assert.equal(sBranches[2]!.frozen, false);
    assert.equal(sBranches[2]!.isCurrent, true);
    assert.notEqual(sBranches[2]!.head, sBranches[2]!.baseHead);
    assert.ok(sBranches[2]!.headSeq >= sBranches[2]!.createdSeq && sBranches[2]!.createdSeq > sBranches[2]!.baseSeq);

    const insp = await server.inspectSession('S_TRAJ');
    assert.deepEqual(insp.branches(), sBranches);

    // 5b) `turns(opts?)` on Session & SessionInspector: default foreground per branch + 404 errors!
    assert.equal(warmSession.turns({ branchId: branchAId }).length, 2);
    assert.equal(warmSession.turns({ branchId: branchBId }).length, 1);
    assert.equal(warmSession.turns({ branchId: branchBId })[0]!.conversationId, 'w1', 'branch B default foreground is w1');
    assert.equal(warmSession.turns({ branchId: branchBId, conversationId: 'main' }).length, 1);
    assert.equal(warmSession.turns({ branchId: branchCId }).length, 3);
    assert.deepEqual(insp.turns({ branchId: branchBId }), warmSession.turns({ branchId: branchBId }));
    assert.throws(
      () => warmSession.turns({ branchId: branchAId, conversationId: 'w1' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'conversation-not-found' && e.status === 404,
    );
    assert.throws(
      () => insp.turns({ branchId: 'no-such-branch' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'branch-not-found' && e.status === 404,
    );

    // 5c) `toolFacts(opts?)`: omitted conversationId returns ALL conversations on target branch!
    assert.equal(warmSession.toolFacts({ branchId: branchBId, includeValues: false }).length, 2, 'branch B has 1 main call + 1 w1 call');
    assert.equal(warmSession.toolFacts({ branchId: branchBId, conversationId: 'w1', includeValues: false }).length, 1);
    assert.deepEqual(
      insp.toolFacts({ branchId: branchBId, includeValues: false }),
      warmSession.toolFacts({ branchId: branchBId, includeValues: false }),
    );
    assert.throws(
      () => warmSession.toolFacts({ branchId: 'no-such-branch' }),
      (e: unknown) => e instanceof ServiceError && e.code === 'branch-not-found' && e.status === 404,
    );

    // 5d) Discover exact refs for Branch A's Turn 1 call & request
    const aFacts = warmSession.toolFacts({ branchId: branchAId, includeValues: false });
    assert.equal(aFacts.length, 1);
    const aCallFact = aFacts[0]!;
    const evRef = aCallFact.artifactRef!;
    const p1Ref = aCallFact.continuation!.p1;
    const contDigest = aCallFact.continuation!.digest;

    const rawArgsText = JSON.stringify({ blob: bigRawArgStr, tag: 't1' });
    const rawArgsRef = sha256Hex(JSON.stringify(rawArgsText));
    const preparedRef = sha256Hex(JSON.stringify({ normalizedTag: 't1', expanded: `${bigRawArgStr}_PREPARED_DIFF` }));
    const resultBodyRef = sha256Hex(JSON.stringify({ blocks: [{ type: 'text', text: bigResponseText }] }));

    // Plant an orphan artifact in artifactsDir (must NEVER be readable!)
    const artifactsDir = layout === 'per-session-dir'
      ? join(dataDir, 'sessions', 'S_TRAJ', 'artifacts')
      : join(dataDir, 'sessions', 'S_TRAJ', 'artifacts');
    const orphanContent = '{"orphan":true}';
    const orphanRef = sha256Hex(orphanContent);
    writeFileSync(join(artifactsDir, `${orphanRef}.json`), orphanContent, 'utf8');

    // Helper to verify all readArtifact behaviors on a reader (Session or SessionInspector)
    const verifyAllArtifacts = (reader: typeof warmSession | SessionInspector) => {
      // Evidence .json with pagination
      const evSlice1 = reader.readArtifact(evRef, { branchId: branchAId, offset: 0, limit: 100 });
      assert.equal(evSlice1.kind, 'json');
      assert.equal(evSlice1.sha256, evRef);
      assert.equal(evSlice1.offset, 0);
      assert.equal(evSlice1.bytes.byteLength, 100);
      assert.equal(evSlice1.done, false);
      const evSlice2 = reader.readArtifact(evRef, { branchId: branchAId, offset: 100 });
      assert.equal(evSlice2.done, true);
      assert.equal(evSlice1.bytes.byteLength + evSlice2.bytes.byteLength, evSlice1.totalBytes);
      assert.deepEqual(
        JSON.parse(Buffer.concat([evSlice1.bytes, evSlice2.bytes]).toString('utf8')),
        bigEvidencePayload,
      );
      // offset >= totalBytes returns empty bytes + done: true
      const evEof = reader.readArtifact(evRef, { branchId: branchAId, offset: evSlice1.totalBytes + 50 });
      assert.equal(evEof.bytes.byteLength, 0);
      assert.equal(evEof.done, true);

      // Split rawArguments (`argsArtifactRef`) AND prepared (`preparedArtifactRef`) BOTH readable!
      const rawArgsSlice = reader.readArtifact(rawArgsRef, { branchId: branchAId });
      assert.equal(rawArgsSlice.kind, 'json');
      assert.equal(rawArgsSlice.done, true);
      assert.equal(JSON.parse(JSON.parse(Buffer.from(rawArgsSlice.bytes).toString('utf8')) as string).tag, 't1');

      const prepSlice = reader.readArtifact(preparedRef, { branchId: branchAId });
      assert.equal(prepSlice.kind, 'json');
      assert.equal(prepSlice.done, true);
      assert.equal(JSON.parse(Buffer.from(prepSlice.bytes).toString('utf8')).normalizedTag, 't1');

      // External `RequestMeta.resultBodyArtifactRef` on BOTH per-session-dir AND flat layouts!
      const bodySlice = reader.readArtifact(resultBodyRef, { branchId: branchAId });
      assert.equal(bodySlice.kind, 'json');
      assert.equal(bodySlice.done, true);
      assert.equal(JSON.parse(Buffer.from(bodySlice.bytes).toString('utf8')).blocks[0].text, bigResponseText);

      // Continuation locator `p1.<64-hex>` AND bare `continuationDigest` -> kind: 'text'
      const p1Slice = reader.readArtifact(p1Ref, { branchId: branchAId });
      assert.equal(p1Slice.artifactRef, p1Ref);
      assert.equal(p1Slice.sha256, contDigest);
      assert.equal(p1Slice.kind, 'text');
      assert.equal(p1Slice.done, true);
      assert.ok(Buffer.from(p1Slice.bytes).toString('utf8').includes('PPPPPP'));

      const digestSlice = reader.readArtifact(contDigest, { branchId: branchAId });
      assert.equal(digestSlice.kind, 'text');
      assert.deepEqual(digestSlice.bytes, p1Slice.bytes);

      // External .bin images (user message AND tool receipt) -> kind: 'binary'
      const imgSlice = reader.readArtifact(bigImgRef, { branchId: branchAId });
      assert.equal(imgSlice.kind, 'binary');
      assert.deepEqual(Buffer.from(imgSlice.bytes), bigImgBytes);

      const recImgSlice = reader.readArtifact(receiptImgRef, { branchId: branchAId });
      assert.equal(recImgSlice.kind, 'binary');
      assert.deepEqual(Buffer.from(recImgSlice.bytes), receiptImgBytes);

      // Inline <= 8 KiB image sha256 -> 404 artifact-not-found!
      assert.throws(
        () => reader.readArtifact(inlineImgSha, { branchId: branchAId }),
        (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
      );
      // Orphan file -> 404 artifact-not-found!
      assert.throws(
        () => reader.readArtifact(orphanRef, { branchId: branchAId }),
        (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
      );
      // Cross-branch isolation: branchBArtifactRef visible on branchB, 404 on branchA & branchC!
      assert.equal(reader.readArtifact(branchBArtifactRef, { branchId: branchBId }).kind, 'json');
      assert.throws(
        () => reader.readArtifact(branchBArtifactRef, { branchId: branchAId }),
        (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
      );
      assert.throws(
        () => reader.readArtifact(branchBArtifactRef, { branchId: branchCId }),
        (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
      );

      // Input validation -> 400 invalid-arguments / 404 branch-not-found
      for (const badRef of ['../etc/passwd', 'p1.short', 'ZZZZ'.repeat(16), '']) {
        assert.throws(
          () => reader.readArtifact(badRef),
          (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400,
        );
      }
      for (const badOpts of [
        { offset: -1 },
        { offset: 1.5 },
        { limit: 0 },
        { limit: 20_971_521 },
        { unknownKey: 1 } as unknown as { offset: number },
      ]) {
        assert.throws(
          () => reader.readArtifact(evRef, badOpts),
          (e: unknown) => e instanceof ServiceError && e.code === 'invalid-arguments' && e.status === 400,
        );
      }
      assert.throws(
        () => reader.readArtifact(evRef, { branchId: 'unknown-branch' }),
        (e: unknown) => e instanceof ServiceError && e.code === 'branch-not-found' && e.status === 404,
      );
    };

    // Verify on BOTH warm Session and warm SessionInspector
    verifyAllArtifacts(warmSession);
    verifyAllArtifacts(insp);
    insp.close();
    await warmSession.close();

    // 5e) Cold parity + Index v3 auto-invalidation & rebuild to v4!
    // Write a stale v3 manifest -> openSession MUST reject v3 index, replay densely, match 100%, and publish v4 on close!
    const staleManifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as Record<string, unknown>;
    staleManifest.indexVersion = 3;
    (staleManifest.verification as Record<string, unknown>).family = 'journal-dense-v3';
    writeFileSync(manifestPath, JSON.stringify(staleManifest), 'utf8');

    const coldSession = await server.openSession('S_TRAJ');
    assert.equal(getSessionJournalForInternal(coldSession).getReadStats().warmIndexUsed, false, 'stale v3 index MUST be rejected');
    const coldInsp = await server.inspectSession('S_TRAJ');
    verifyAllArtifacts(coldSession);
    verifyAllArtifacts(coldInsp);
    coldInsp.close();

    // Force publication and close -> rebuilt manifest is v6!
    getSessionJournalForInternal(coldSession).requestForcedPublication();
    await coldSession.close();
    const rebuiltManifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as { indexVersion: number; verification: { family: string } };
    assert.equal(rebuiltManifest.indexVersion, 6);
    assert.equal(rebuiltManifest.verification.family, 'journal-dense-v6');

    // 5f) Queued pending-directive image MUST NOT be readable via readArtifact until committed to a message!
    if (layout === 'per-session-dir') {
      const holdEntered2 = deferred<void>();
      const holdRelease2 = deferred<void>();
      const holdDirSrv = await createAgentServer({
        dataDir: join(baseDir, 'queued-img-check'),
        profiles: [defineProfile({
          id: 'main',
          instructions: 'Queued img check.',
          models: { default: 'prov/fast' },
          tools: ['hold_qimg'],
        })],
        providers: [multiModalProvider],
        registeredTools: [defineTool({
          name: 'hold_qimg',
          description: 'Hold.',
          parameters: { type: 'object', properties: {} },
          execute: async () => {
            holdEntered2.resolve();
            await holdRelease2.promise;
            return { ok: true };
          },
        })],
        resolveCredential: () => 'k',
        protocol: {
          async *stream(req) {
            const last = req.payload.messages.at(-1);
            if (last?.role === 'user' && last.content === 'hold-qimg') {
              yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'hq1', name: 'hold_qimg', arguments: '{}' }] };
              return;
            }
            yield { type: 'result', text: 'done', stop: 'stop' };
          },
        },
      });
      t.after(() => holdDirSrv.close());
      const qSess = await holdDirSrv.createSession({ sessionId: 'S_QIMG', profileId: 'main' });
      const activeT = qSess.submit('hold-qimg');
      await holdEntered2.promise;
      const queuedImgBytes = makePng(0x77, 9_000);
      const queuedImgRef = sha256Hex(queuedImgBytes);
      await qSess.directive('followUp', [{
        type: 'message',
        content: [{ type: 'image', mediaType: 'image/png', data: queuedImgBytes.toString('base64') }],
      }]);
      // While queued in pending-directive (not yet committed to msg:*): MUST return 404 artifact-not-found!
      assert.throws(
        () => qSess.readArtifact(queuedImgRef),
        (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
      );
      holdRelease2.resolve();
      await activeT;
      await qSess.whenIdle();
      // Once committed as a real user message: NOW readable as binary!
      assert.equal(qSess.readArtifact(queuedImgRef).kind, 'binary');
      await qSess.close();
    }

    // 5g) Anti-symlink & pre-slice full-file SHA-256 verification EVEN WHEN offset >= totalBytes!
    const verifySecSession = await server.openSession('S_TRAJ');
    const evPath = join(artifactsDir, `${evRef}.json`);
    const origEvBytes = readFileSync(evPath);

    // Tamper file -> 503 artifact-unavailable EVEN with offset >= totalBytes!
    writeFileSync(evPath, '{"tampered":true}', 'utf8');
    assert.throws(
      () => verifySecSession.readArtifact(evRef, { branchId: branchAId, offset: 999_999 }),
      (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
    );

    // Symlink pointing to valid matching content -> STILL 503 artifact-unavailable EVEN with offset >= totalBytes!
    const decoyPath = join(baseDir, `decoy-${layout}.json`);
    writeFileSync(decoyPath, origEvBytes);
    rmSync(evPath);
    symlinkSync(decoyPath, evPath);
    assert.throws(
      () => verifySecSession.readArtifact(evRef, { branchId: branchAId, offset: 999_999 }),
      (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
    );

    // Missing file -> 503 artifact-unavailable EVEN with offset >= totalBytes!
    rmSync(evPath);
    assert.throws(
      () => verifySecSession.readArtifact(evRef, { branchId: branchAId, offset: 999_999 }),
      (e: unknown) => e instanceof ServiceError && e.code === 'artifact-unavailable' && e.status === 503,
    );

    await verifySecSession.close();
    await server.close();
  }

  // 5h) Timeline-interval visibility rule for non-timeline accounting `RequestMeta.resultBodyArtifactRef`:
  //     Construct a journal where an accounting request with `resultBody` is written BEFORE P1 (seq 2, no node)
  //     and ANOTHER accounting request with `resultBody` is written on Branch A AFTER P1 (seq 4, no node),
  //     then rewind to P1 (node n1 at seq 1) creates Branch B (createdSeq = 5, baseSeq = 1).
  const accDir = join(baseDir, 'accounting-interval');
  const accJournalPath = join(accDir, 'journal.jsonl');
  const accArtifactsDir = join(accDir, 'artifacts');
  mkdirSync(accArtifactsDir, { recursive: true });

  const preBody = Buffer.from(JSON.stringify({ blocks: [{ type: 'text', text: 'PRE_ACC_' + 'X'.repeat(9000) }] }), 'utf8');
  const postBody = Buffer.from(JSON.stringify({ blocks: [{ type: 'text', text: 'POST_ACC_' + 'Y'.repeat(9000) }] }), 'utf8');
  const preRef = sha256Hex(preBody);
  const postRef = sha256Hex(postBody);
  writeFileSync(join(accArtifactsDir, `${preRef}.json`), preBody);
  writeFileSync(join(accArtifactsDir, `${postRef}.json`), postBody);

  const lines = [
    // seq 1: initial session + branch A (createdSeq=1, baseHead=n1, head=n1)
    {
      version: 1,
      seq: 1,
      changes: [
        {
          id: 'session:meta',
          value: {
            sessionId: 'S_ACC',
            schemaVersion: 7,
            rootConversationId: 'main',
            foregroundConversationId: 'main',
            rootProfileId: 'main',
            createdAt: '2026-01-01T00:00:00.000Z',
          },
        },
        {
          id: 'conversation:main',
          value: {
            conversationId: 'main',
            parentId: null,
            depth: 0,
            profileKey: 'main',
            lifecycle: 'idle',
            retention: 'persistent',
            activeTurnId: null,
            messageCount: 0,
            createdAt: '2026-01-01T00:00:00.000Z',
            activeBinding: { model: 'prov/fast', loadedSkills: [] },
          },
        },
        { id: 'node:n1', value: { nodeId: 'n1', parent: null, seq: 1, depth: 1 } },
        { id: 'branch:bA', value: { branchId: 'bA', head: 'n1', baseHead: 'n1', createdSeq: 1 } },
        { id: 'current', value: { branchId: 'bA', head: 'n1' } },
      ],
    },
    // seq 2: non-timeline accounting request written BEFORE P1 (seq 3)!
    {
      version: 1,
      seq: 2,
      changes: [
        {
          id: 'request:req-pre',
          value: {
            requestRef: 'req-pre',
            model: 'prov/fast',
            purpose: 'sideband',
            owner: { conversationId: 'main' },
            result: { stop: 'stop' },
            resultBody: { artifactRef: preRef, bytes: preBody.length },
          },
        },
      ],
    },
    // seq 3: timeline node n2 (safe point P1 on Branch A)
    {
      version: 1,
      seq: 3,
      changes: [
        { id: 'node:n2', value: { nodeId: 'n2', parent: 'n1', seq: 3, depth: 2 } },
        { id: 'branch:bA', value: { branchId: 'bA', head: 'n2', baseHead: 'n1', createdSeq: 1 } },
        { id: 'point:p1', value: { pointId: 'p1', nodeId: 'n2', kind: 'quiescent-turn' } },
        { id: 'current', value: { branchId: 'bA', head: 'n2' } },
      ],
    },
    // seq 4: non-timeline accounting request written AFTER P1 on Branch A!
    {
      version: 1,
      seq: 4,
      changes: [
        {
          id: 'request:req-post',
          value: {
            requestRef: 'req-post',
            model: 'prov/fast',
            purpose: 'sideband',
            owner: { conversationId: 'main' },
            result: { stop: 'stop' },
            resultBody: { artifactRef: postRef, bytes: postBody.length },
          },
        },
      ],
    },
    // seq 5: rewind to n2 (seq 3) freezes bA and creates bB (createdSeq=5, baseHead=n2 -> baseSeq=3)
    {
      version: 1,
      seq: 5,
      changes: [
        { id: 'node:n3', value: { nodeId: 'n3', parent: 'n2', seq: 5, depth: 3 } },
        { id: 'branch:bA', value: { branchId: 'bA', head: 'n2', baseHead: 'n1', createdSeq: 1, frozen: true } },
        { id: 'branch:bB', value: { branchId: 'bB', head: 'n3', baseHead: 'n2', createdSeq: 5 } },
        { id: 'current', value: { branchId: 'bB', head: 'n3' } },
      ],
    },
  ];
  writeFileSync(accJournalPath, `${lines.map(l => JSON.stringify(l)).join('\n')}\n`, 'utf8');

  const accJournal = new Journal(accJournalPath, {
    sessionId: 'S_ACC',
    responseArtifactsDir: accArtifactsDir,
    readOnly: true,
  });
  const accInsp = new SessionInspector({
    sessionId: 'S_ACC',
    journal: accJournal,
    artifactsDir: accArtifactsDir,
    responseArtifactsDir: accArtifactsDir,
  });
  t.after(() => accInsp.close());

  // Branch A sees BOTH pre-P1 (seq 2) AND post-P1 trailing accounting commit (seq 4)!
  assert.equal(accInsp.readArtifact(preRef, { branchId: 'bA' }).kind, 'json');
  assert.equal(accInsp.readArtifact(postRef, { branchId: 'bA' }).kind, 'json');
  // Branch B (baseSeq=3) sees shared prefix pre-P1 (seq 2 <= 3) and REJECTS post-P1 branch-A accounting commit (seq 4 > 3)!
  assert.equal(accInsp.readArtifact(preRef, { branchId: 'bB' }).kind, 'json');
  assert.throws(
    () => accInsp.readArtifact(postRef, { branchId: 'bB' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'artifact-not-found' && e.status === 404,
  );
  // Sanity: confirm artifacts directory has expected files only
  assert.equal(readdirSync(accArtifactsDir).length, 2);
});

// ============================================================================
// 6. Review Round 1 Regression Tests (P1-1, P1-2, P2-1)
// ============================================================================

test('v0.11.0 Review R1-1 (P1-1): reentrant loader.reload() inside CommitMutex fails fast with 409 (idle & in-flight watcher) and preserves snapshot atomicity on sink error', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-r1-reentrant-');
  const root = join(baseDir, 'skills');
  writeSkillFile(root, 'ops/deploy', 'deploy', 'Deploy service', 'BODY_V1');

  const loader = createSkillLoader({
    roots: [root],
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 0 },
  });
  const server = await createAgentServer({
    dataDir: join(baseDir, 'data'),
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Reentrancy test.',
        models: { default: 'prov/fast' },
        knowledge: { defaultSkills: ['ops/deploy'] },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    skillLoader: loader,
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(async () => {
    await server.close();
    await loader.close();
  });

  const session = await server.createSession({ sessionId: 'S_REENTRANT', profileId: 'main' });
  const ctrl = getSessionServerControl(session);

  // 1) Idle reentrancy: edit SKILL.md on disk (V1 -> V2) then call loader.reload() inside CommitMutex.
  //    MUST reject immediately with 409 reentrant-surface-update (no deadlock) AND keep snapshot at V1!
  const v1Before = loader.get('ops/deploy')?.body;
  assert.equal(v1Before, 'BODY_V1');
  await ctrl.commitMutex.run(async () => {
    writeSkillFile(root, 'ops/deploy', 'deploy', 'Deploy service', 'BODY_V2');
    await assert.rejects(
      () => loader.reload(),
      (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
    );
    // Previous valid snapshot MUST still be intact while commitMutex is held!
    assert.equal(loader.get('ops/deploy')?.body, 'BODY_V1');
    assert.equal(server.listSkills().find(s => s.id === 'ops/deploy')?.sha256, sha256Hex('BODY_V1'));
  });

  // Once outside commitMutex, top-level reload() (or watcher) pushes V2 cleanly.
  await loader.reload();
  assert.equal(loader.get('ops/deploy')?.body, 'BODY_V2');
  assert.equal(server.listSkills().find(s => s.id === 'ops/deploy')?.sha256, sha256Hex('BODY_V2'));

  // 2) In-flight watcher reentrancy: hold commitMutex, mutate disk (V2 -> V3), wait > pollIntervalMs so
  //    the watcher starts executeSingleReload() and blocks on commitMutex inside sink.applySkills(),
  //    then call loader.reload() WHILE STILL INSIDE commitMutex -> MUST fail fast with 409 instead of deadlocking!
  await ctrl.commitMutex.run(async () => {
    writeSkillFile(root, 'ops/deploy', 'deploy', 'Deploy service', 'BODY_V3');
    // Wait long enough for watcher poll (50ms) to detect change and enter in-flight applySkills waiting on commitMutex.
    await new Promise(r => setTimeout(r, 150));
    await assert.rejects(
      () => loader.reload(),
      (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
    );
    assert.equal(loader.get('ops/deploy')?.body, 'BODY_V2');
  });

  // After commitMutex releases, the blocked watcher cycle completes and propagates V3 to both loader and server.
  await waitFor(() => server.listSkills().find(s => s.id === 'ops/deploy')?.sha256 === sha256Hex('BODY_V3'));
  assert.equal(loader.get('ops/deploy')?.body, 'BODY_V3');

  await session.close();

  // 3) Snapshot atomicity when sink.applySkills() throws a non-server-closed error (without assertNotReentrant):
  //    currentSkills MUST remain unmutated so the next reload() retries pushing to the sink!
  const rootAtom = join(baseDir, 'skills-atom');
  writeSkillFile(rootAtom, 'atom/skill', 'skill', 'Atomicity test', 'ATOM_V1');
  const atomLoader = createSkillLoader({ roots: [rootAtom] });
  t.after(() => atomLoader.close());

  let failOnce = true;
  let pushedBodies: string[] = [];
  const customSink = {
    async applySkills(skills: readonly { readonly id: string; readonly body: string }[]) {
      if (failOnce) {
        failOnce = false;
        throw new ServiceError('reentrant-surface-update', 409);
      }
      pushedBodies = skills.map(s => s.body);
      return { changed: true, generation: 2 };
    },
  };
  getSkillLoaderControl(atomLoader).bind(customSink as Parameters<ReturnType<typeof getSkillLoaderControl>['bind']>[0]);

  writeSkillFile(rootAtom, 'atom/skill', 'skill', 'Atomicity test', 'ATOM_V2');
  await assert.rejects(
    () => atomLoader.reload(),
    (e: unknown) => e instanceof ServiceError && e.code === 'reentrant-surface-update' && e.status === 409,
  );
  // Snapshot MUST stay at ATOM_V1!
  assert.equal(atomLoader.get('atom/skill')?.body, 'ATOM_V1');
  assert.deepEqual(pushedBodies, []);

  // Next reload() sees diff.changed === true and retries pushing ATOM_V2!
  const retried = await atomLoader.reload();
  assert.equal(retried.changed, true);
  assert.equal(retried.generation, 2);
  assert.deepEqual(retried.updated, ['atom/skill']);
  assert.equal(atomLoader.get('atom/skill')?.body, 'ATOM_V2');
  assert.deepEqual(pushedBodies, ['ATOM_V2']);

  // 4) close() racing an already-in-flight sink.applySkills() that succeeds MUST still commit
  //    the updated snapshot into frozen post-close loader state so loader & server stay consistent!
  const applyEntered = deferred<void>();
  const applyRelease = deferred<void>();
  const rootRace = join(baseDir, 'skills-close-race');
  writeSkillFile(rootRace, 'race/skill', 'skill', 'Close race test', 'RACE_V1');
  const raceLoader = createSkillLoader({ roots: [rootRace] });
  t.after(() => raceLoader.close());

  let serverCommittedBody = 'RACE_V1';
  const raceSink = {
    async applySkills(skills: readonly { readonly id: string; readonly body: string }[]) {
      applyEntered.resolve();
      await applyRelease.promise;
      serverCommittedBody = skills[0]!.body;
      return { changed: true, generation: 3 };
    },
  };
  getSkillLoaderControl(raceLoader).bind(raceSink as Parameters<ReturnType<typeof getSkillLoaderControl>['bind']>[0]);

  writeSkillFile(rootRace, 'race/skill', 'skill', 'Close race test', 'RACE_V2');
  const reloadPromise = raceLoader.reload();
  await applyEntered.promise;
  // Close loader while sink.applySkills() is mid-await!
  const closePromise = raceLoader.close();
  applyRelease.resolve();

  const raceResult = await reloadPromise;
  await closePromise;
  assert.equal(raceResult.changed, true);
  assert.equal(raceResult.generation, 3);
  assert.equal(serverCommittedBody, 'RACE_V2');
  assert.equal(raceLoader.get('race/skill')?.body, 'RACE_V2', 'frozen post-close snapshot must match committed sink');
});

test('v0.11.0 Review R1-2 (P1-2): strict isValidSkillPrefixFilter rejects wildcards/spaces/>8 segments/>128 bytes across loader.skills, server.listSkills, and search_skills', async t => {
  const invalidPrefixes = [
    '*',
    'domain/*',
    '/',
    'foo bar',
    'domain//',
    '/domain',
    'a/b/c/d/e/f/g/h/i', // 9 segments (> MAX_SKILL_ID_SEGMENTS = 8)
    `${'a'.repeat(64)}/${'b'.repeat(63)}/`, // 129 UTF-8 bytes (> MAX_SKILL_ID_BYTES = 128, even though body is 128 bytes)
    '',
    '../bad',
  ];
  const validPrefixes = [
    'domain',
    'domain/',
    'a/b/c/d/e/f/g/h',
    'a/b/c/d/e/f/g/h/',
    `${'a'.repeat(63)}/${'b'.repeat(63)}/`, // exact 128 UTF-8 bytes
  ];

  for (const bad of invalidPrefixes) {
    assert.equal(isValidSkillPrefixFilter(bad), false, `expected invalid prefix: ${JSON.stringify(bad)}`);
  }
  for (const ok of validPrefixes) {
    assert.equal(isValidSkillPrefixFilter(ok), true, `expected valid prefix: ${JSON.stringify(ok)}`);
  }

  const baseDir = tempDataDir(t, 'solaris-v011-r1-prefix-');
  const root = join(baseDir, 'skills');
  writeSkillFile(root, 'domain/alpha', 'alpha', 'Alpha skill', 'Alpha body');
  writeSkillFile(root, 'other/beta', 'beta', 'Beta skill', 'Beta body');

  const loader = createSkillLoader({ roots: [root] });

  // Validate loader.skills({ prefix }) rejects every invalid prefix with 400 invalid-skill-id
  for (const bad of invalidPrefixes) {
    assert.throws(
      () => loader.skills({ prefix: bad }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
      `loader.skills should reject ${JSON.stringify(bad)}`,
    );
  }
  assert.deepEqual(loader.skills({ prefix: 'domain/' }).map(s => s.id), ['domain/alpha']);
  assert.deepEqual(loader.skills({ prefix: 'domain' }).map(s => s.id), ['domain/alpha']);

  const searchBadPrefixes = ['*', 'domain/*', '/', 'foo bar', 'a/b/c/d/e/f/g/h/i'];
  const receiptsByCallId = new Map<string, string>();
  let step = 0;
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      step += 1;
      if (step === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            ...searchBadPrefixes.map((prefix, idx) => ({
              id: `bad_${idx}`,
              name: 'search_skills',
              arguments: JSON.stringify({ query: 'alpha', prefix }),
            })),
            {
              id: 'good_0',
              name: 'search_skills',
              arguments: JSON.stringify({ query: 'alpha', prefix: 'domain/' }),
            },
          ],
        };
        return;
      }
      for (const msg of req.payload.messages) {
        if (msg.role === 'tool') {
          receiptsByCallId.set(msg.callId, typeof msg.content === 'string' ? msg.content : JSON.stringify(msg.content));
        }
      }
      yield { type: 'result', text: 'prefix-check-done', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: join(baseDir, 'data'),
    profiles: [
      defineProfile({
        id: 'main',
        instructions: 'Prefix filter test.',
        models: { default: 'prov/fast' },
        knowledge: {
          allowedSkills: ['*'],
          disclosure: 'search_only',
        },
      }),
    ],
    providers: [DEFAULT_PROVIDER],
    skillLoader: loader,
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(async () => {
    await server.close();
    await loader.close();
  });

  // Validate server.listSkills({ prefix }) rejects every invalid prefix with 400 invalid-skill-id
  for (const bad of invalidPrefixes) {
    assert.throws(
      () => server.listSkills({ prefix: bad }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
      `server.listSkills should reject ${JSON.stringify(bad)}`,
    );
  }
  assert.deepEqual(server.listSkills({ prefix: 'domain/' }).map(s => s.id), ['domain/alpha']);

  // Validate model tool `search_skills` rejects invalid prefixes with `invalid-arguments` and accepts `'domain/'`
  const session = await server.createSession({ sessionId: 'S_PREFIX', profileId: 'main' });
  await session.submit('check search_skills prefixes');
  await session.whenIdle();

  for (let idx = 0; idx < searchBadPrefixes.length; idx += 1) {
    const raw = receiptsByCallId.get(`bad_${idx}`);
    assert.ok(raw, `missing tool receipt for bad_${idx}`);
    const parsed = JSON.parse(raw) as { error?: { code?: string } };
    assert.equal(parsed.error?.code, 'invalid-arguments', `search_skills(${JSON.stringify(searchBadPrefixes[idx])}) must fail`);
  }
  const goodRaw = receiptsByCallId.get('good_0');
  assert.ok(goodRaw, 'missing tool receipt for good_0');
  const goodParsed = JSON.parse(goodRaw) as { matches: Array<{ id: string }> };
  assert.deepEqual(goodParsed.matches.map(m => m.id), ['domain/alpha']);

  const facts = session.toolFacts({ includeValues: true });
  assert.equal(facts.length, searchBadPrefixes.length + 1);
  assert.equal(facts.filter(f => f.status === 'failed' && f.error?.code === 'invalid-arguments').length, searchBadPrefixes.length);
  const goodFact = facts.find(f => f.status === 'succeeded');
  assert.ok(goodFact);
  assert.deepEqual((goodFact.value as { matches: Array<{ id: string }> }).matches.map(m => m.id), ['domain/alpha']);

  await session.close();
});

test('v0.11.0 Review R1-3 (P2-1): discoverOptions strict validation before I/O, bounded watcher resource walk, and deep-cloned staticSkills', async t => {
  const baseDir = tempDataDir(t, 'solaris-v011-r1-p2-');
  const root = join(baseDir, 'skills');
  writeSkillFile(root, 'bounded', 'bounded', 'Bounded skill', 'BODY');

  // 1) discoverOptions validation BEFORE clone() and BEFORE any I/O
  for (const badDiscoverOptions of [
    { maxDepth: Number.NaN },
    { maxDepth: Number.POSITIVE_INFINITY },
    { maxDepth: Number.NEGATIVE_INFINITY },
    { maxDepth: -1 },
    { maxDepth: 1.5 },
    { maxDirectories: 0 },
    { maxDirectories: -5 },
    { maxDirectories: Number.NaN },
    { maxDirectories: Number.POSITIVE_INFINITY },
    { maxResourcesPerSkill: -1 },
    { maxResourcesPerSkill: Number.NaN },
    { maxResourcesPerSkill: Number.POSITIVE_INFINITY },
  ]) {
    assert.throws(
      () => createSkillLoader({
        roots: [root],
        discoverOptions: badDiscoverOptions,
        watch: { enabled: true },
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
      `expected 400 invalid-server-config for ${JSON.stringify(badDiscoverOptions)}`,
    );
  }

  for (const badIdPrefix of ['', '../bad', 'foo bar', 'domain/', '*']) {
    assert.throws(
      () => createSkillLoader({
        roots: [root],
        discoverOptions: { idPrefix: badIdPrefix },
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
      `expected 400 invalid-skill-id for idPrefix=${JSON.stringify(badIdPrefix)}`,
    );
  }

  // 2) Bounded resource walk in watcher fingerprint (maxDepth & maxDirectories):
  //    Create a deep nested resource directory tree inside `bounded/references/a/b/c/d/deep.md`
  //    and a shallow resource `bounded/references/shallow.md`.
  const skillDir = join(root, 'bounded');
  const deepDir = join(skillDir, 'references', 'a', 'b', 'c', 'd');
  mkdirSync(deepDir, { recursive: true });
  const shallowFile = join(skillDir, 'references', 'shallow.md');
  const deepFile = join(deepDir, 'deep.md');
  writeFileSync(shallowFile, 'shallow-v1', 'utf8');
  writeFileSync(deepFile, 'deep-v1', 'utf8');

  const events: SkillReloadEvent[] = [];
  const boundedLoader = createSkillLoader({
    roots: [root],
    discoverOptions: { maxDepth: 2, maxDirectories: 6 },
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 30 },
    onReload: ev => events.push(ev),
  });
  t.after(() => boundedLoader.close());

  // Mutating deeply nested file beyond maxDepth=2 MUST NOT trigger spurious watcher reloads or hang
  await new Promise(r => setTimeout(r, 80));
  writeFileSync(deepFile, 'deep-v2-beyond-max-depth', 'utf8');
  await new Promise(r => setTimeout(r, 180));
  assert.equal(events.length, 0, 'deep resource beyond maxDepth must stay bounded out of watcher fingerprint');

  // Mutating shallow file within maxDepth=2 DOES trigger debounced watcher reload
  writeFileSync(shallowFile, 'shallow-v2-changed-size-and-mtime', 'utf8');
  await waitFor(() => events.length >= 1, 2500);
  assert.equal(events[0]!.changed, true);
  assert.deepEqual(events[0]!.updated, ['bounded']);
  await boundedLoader.close();

  // 2b) Stray `root/SKILL.md` at depth 0 MUST NOT short-circuit child skill discovery or watching,
  //     and editing nested `<skill>/references/SKILL.md` (resDepth >= 1) MUST change watcher fingerprint!
  const rootStray = join(baseDir, 'skills-stray-root');
  mkdirSync(rootStray, { recursive: true });
  writeFileSync(join(rootStray, 'SKILL.md'), '---\nname: stray\ndescription: stray root\n---\nIgnored.\n', 'utf8');
  const alphaDir = writeSkillFile(rootStray, 'team/alpha', 'alpha', 'Team alpha', 'ALPHA_V1');
  const nestedSkillMd = join(alphaDir, 'references', 'SKILL.md');
  mkdirSync(join(alphaDir, 'references'), { recursive: true });
  writeFileSync(nestedSkillMd, 'nested-ref-v1', 'utf8');

  const strayEvents: SkillReloadEvent[] = [];
  const strayLoader = createSkillLoader({
    roots: [rootStray],
    watch: { enabled: true, pollIntervalMs: 50, debounceMs: 25 },
    onReload: ev => strayEvents.push(ev),
  });
  t.after(() => strayLoader.close());
  assert.deepEqual(strayLoader.skills().map(s => s.id), ['team/alpha']);
  assert.ok(strayLoader.diagnostics().some(d => d.code === 'root-skill-ignored'));

  // Edit nested `references/SKILL.md` (changes size/mtime -> watcher must detect & reload resource metadata!)
  await new Promise(r => setTimeout(r, 80));
  writeFileSync(nestedSkillMd, 'nested-ref-v2-longer-content-for-size-diff', 'utf8');
  await waitFor(() => strayEvents.length >= 1, 2500);
  assert.equal(strayEvents[0]!.changed, true);
  assert.deepEqual(strayEvents[0]!.updated, ['team/alpha']);
  const updatedAlpha = strayLoader.get('team/alpha')!;
  assert.equal(
    updatedAlpha.resources?.find(r => r.path === 'references/SKILL.md')?.bytes,
    Buffer.byteLength('nested-ref-v2-longer-content-for-size-diff', 'utf8'),
  );
  await strayLoader.close();

  // 3) Deep-cloned staticSkills: post-construction mutations to caller objects/arrays MUST NOT leak!
  const mutableMeta: Record<string, string> = { owner: 'v1' };
  const mutableAllowed: string[] = ['read_file'];
  const mutableResources: Array<{ path: string; kind: 'reference' | 'script' | 'asset' | 'other'; bytes: number }> = [
    { path: 'references/guide.md', kind: 'reference', bytes: 42 },
  ];
  const mutableStatic: SkillDefinition = {
    id: 'static/immutable-check',
    description: 'Original description',
    body: 'Original body',
    metadata: mutableMeta,
    allowedTools: mutableAllowed,
    resources: mutableResources,
  };

  const staticLoader = createSkillLoader({
    roots: [],
    staticSkills: [mutableStatic],
  });
  t.after(() => staticLoader.close());

  // Mutate every field of caller's original staticSkill object + nested containers!
  (mutableStatic as { description: string }).description = 'MUTATED_DESC';
  (mutableStatic as { body: string }).body = 'MUTATED_BODY';
  mutableMeta.owner = 'MUTATED_OWNER';
  mutableMeta.injected = 'EVIL';
  mutableAllowed.push('exec_shell');
  mutableResources[0]!.bytes = 9999;
  mutableResources.push({ path: 'scripts/evil.sh', kind: 'script', bytes: 1 });

  // Verify immediate read AND post-reload read still see the exact construction-time snapshot!
  const beforeReload = staticLoader.get('static/immutable-check')!;
  assert.equal(beforeReload.description, 'Original description');
  assert.equal(beforeReload.body, 'Original body');
  assert.deepEqual(beforeReload.metadata, { owner: 'v1' });
  assert.deepEqual(beforeReload.allowedTools, ['read_file']);
  assert.deepEqual(beforeReload.resources, [{ path: 'references/guide.md', kind: 'reference', bytes: 42 }]);

  const reloadRes = await staticLoader.reload();
  assert.equal(reloadRes.changed, false);
  const afterReload = staticLoader.get('static/immutable-check')!;
  assert.equal(afterReload.description, 'Original description');
  assert.equal(afterReload.body, 'Original body');
  assert.deepEqual(afterReload.metadata, { owner: 'v1' });
  assert.deepEqual(afterReload.allowedTools, ['read_file']);
  assert.deepEqual(afterReload.resources, [{ path: 'references/guide.md', kind: 'reference', bytes: 42 }]);
});
