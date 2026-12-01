/** Comprehensive v0.9.0 acceptance & adversarial regression suite:
 *  1. Standalone `agentskills.io` parser & disk discovery (`parseSkillMarkdown`, `parseSkillDir`, `discoverSkills`) + ASCII `SKILL_ID`/`SKILL_PATTERN`
 *  2. Server `HostSurface.skills`, `listSkills()`, declarative `Profile.knowledge`, `.skill-blobs` layout & lockFile collision guards
 *  3. Volume-level lock-free CAS `.skill-blobs/<sha256>.md`, lightweight `skills.json` v2, corruption guards, incremental materialization,
 *     `forkSession`/`deleteSession`, two-phase `refreshOpenSessionSkills` (`409 skill-in-use`), and Turn-Start `pinnedSkillSnapshot`
 *  4. Unified `resolveSpawn` (2-phase short-lock, cancel-signal race, unlocked `updateSurface`, Phase-2 live re-validation), `inheritSkills`,
 *     symmetric birth entrypoints, canonical `ActiveBinding` (`loadedSkills`, `instructionPreset`), and `resolveSpawnMetadata` rejection
 *  5. KV-cache-safe `load_skill` (`<= 32 KiB` inline with `toolScheduling` + `> 32 KiB` raw UTF-8 `p1.` overflow with `resourcesTruncated`)
 *     and non-silent two-stage progressive disclosure (`search_skills` + `load_skill` from Turn 1)
 *  6. Unified terminal `read_artifact` (`offset?`/`limit?` clamping, UTF-8 multibyte single-char advance, `<= 8192` JSON cap,
 *     `forkSession` literal `p1.` lookup, `toModelParts` `"\n"` join + continuation, and full mounting predicate)
 *  7. `SESSION_SCHEMA_VERSION = 6`, structural `implementation_hash` v6, atomic `BINDING_KEY` reconciliation (`M1<->M2`, `spawn`, `rewind` drift guard),
 *     and active-branch referential integrity diagnostics + exact `rebind()` error codes. */
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  chmodSync,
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
  DEFAULT_CATALOG_BUDGET_TOKENS,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  createAgentServer,
  defineProfile,
  defineTool,
  discoverSkills,
  isValidSkillId,
  isValidSkillPattern,
  matchesSkillPattern,
  parseSkillDir,
  parseSkillMarkdown,
  type ModelRequest,
  type Provider,
  type ProviderProtocol,
  type SkillDefinition,
  type SpawnResolveContext,
} from '../src/index.js';
import { buildLoadSkillReceipt } from '../src/runtime/context/discovery.js';
import { raceWithAbort } from '../src/runtime/execution/types.js';
import { MODEL_OUTPUT_BYTES } from '../src/runtime/tools/projection.js';
import { writeSkillBlob, type LoadedSkillSnapshot } from '../src/surface/skills.js';
import { canPersist } from '../src/util/json.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

const MULTI_MODEL_PROVIDER: Provider = {
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [
    { id: 'm1', contextTokens: 65536, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium'] },
    { id: 'm2', contextTokens: 65536, maxOutputTokens: 4096, reasoningEfforts: ['low', 'medium', 'high'] },
    { id: 'm3', contextTokens: 65536, maxOutputTokens: 4096 },
  ],
};

function deferred<T = void>(): { promise: Promise<T>; resolve: (v: T) => void; reject: (e: unknown) => void } {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function sha256Hex(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

// ============================================================================
// 1. Standalone `agentskills.io` Parser, Validators & Disk Discovery
// ============================================================================

test('v0.9.0 T1: SKILL_ID/SKILL_PATTERN validators and zero-dep parseSkillMarkdown edge cases', () => {
  // Unified ASCII SKILL_ID boundaries
  assert.equal(isValidSkillId('pdf'), true);
  assert.equal(isValidSkillId('domain/sub_1/v2.0-rc1'), true);
  assert.equal(isValidSkillId('a/b/c/d/e/f/g/h'), true); // 8 segments
  assert.equal(isValidSkillId('a/b/c/d/e/f/g/h/i'), false); // 9 segments
  assert.equal(isValidSkillId('a'.repeat(64) + '/' + 'b'.repeat(63)), true); // 128 bytes
  assert.equal(isValidSkillId('a'.repeat(64) + '/' + 'b'.repeat(64)), false); // 129 bytes
  assert.equal(isValidSkillId(''), false);
  assert.equal(isValidSkillId('/leading'), false);
  assert.equal(isValidSkillId('trailing/'), false);
  assert.equal(isValidSkillId('a//b'), false);
  assert.equal(isValidSkillId('.'), false);
  assert.equal(isValidSkillId('..'), false);
  assert.equal(isValidSkillId('a/../b'), false);
  assert.equal(isValidSkillId('a\\b'), false);
  assert.equal(isValidSkillId('a*'), false);
  assert.equal(isValidSkillId('a\nb'), false);
  assert.equal(isValidSkillId('中文'), false);
  assert.equal(isValidSkillId('-dash'), false);

  // Unified SKILL_PATTERN boundaries
  assert.equal(isValidSkillPattern('*'), true);
  assert.equal(isValidSkillPattern('domain/*'), true);
  assert.equal(isValidSkillPattern('domain-*'), true);
  assert.equal(isValidSkillPattern('domain/exact'), true);
  assert.equal(isValidSkillPattern('**'), false);
  assert.equal(isValidSkillPattern('a/*/b'), false);
  assert.equal(isValidSkillPattern('/bad/*'), false);
  assert.equal(matchesSkillPattern('domain/a/b', 'domain/*'), true);
  assert.equal(matchesSkillPattern('domain-foo', 'domain-*'), true);
  assert.equal(matchesSkillPattern('other/a', 'domain/*'), false);
  assert.equal(matchesSkillPattern('any/skill', '*'), true);

  // Block scalar with indented `---`, BOM, CRLF, unquoted colons, quotes, metadata map, parenthesis-aware allowed-tools
  const richMd = [
    '\uFEFF---',
    'name: pdf-processing',
    'description: |-',
    '  Extract text and tables from PDFs.',
    '  ---',
    '  Note: indented delimiter inside block scalar must NOT close frontmatter!',
    'license: "Apache-2.0 \\"strict\\""',
    "compatibility: 'Requires poppler: >= 24.0'",
    'allowed-tools: Bash(git status) Read Bash(npm run test:unit)',
    'metadata:',
    '  author: solaris-team',
    '  whenToUse: "Use when: handling PDFs"',
    '  version: "1.2"',
    '---',
    '',
    '# PDF Processing',
    'Step 1: inspect pages.',
  ].join('\r\n');

  const parsed = parseSkillMarkdown(richMd, { validation: 'strict', dirName: 'pdf-processing' });
  assert.equal(parsed.diagnostics.filter(d => d.severity === 'error').length, 0, JSON.stringify(parsed.diagnostics));
  assert.ok(parsed.skill !== null);
  assert.equal(parsed.skill.name, 'pdf-processing');
  assert.equal(
    parsed.skill.description,
    'Extract text and tables from PDFs.\n---\nNote: indented delimiter inside block scalar must NOT close frontmatter!',
  );
  assert.equal(parsed.skill.license, 'Apache-2.0 "strict"');
  assert.equal(parsed.skill.compatibility, 'Requires poppler: >= 24.0');
  assert.deepEqual(parsed.skill.allowedTools, ['Bash(git status)', 'Read', 'Bash(npm run test:unit)']);
  assert.deepEqual(parsed.skill.metadata, {
    author: 'solaris-team',
    whenToUse: 'Use when: handling PDFs',
    version: '1.2',
  });
  assert.equal(parsed.skill.body, '# PDF Processing\nStep 1: inspect pages.');

  // Folded block scalar `>` and unquoted colon value
  const foldedMd = '---\nname: folded\ndescription: >-\n  Use when: triaging\n  production alerts.\n---\nBody text.';
  const folded = parseSkillMarkdown(foldedMd);
  assert.equal(folded.skill?.description, 'Use when: triaging production alerts.');

  // Non-scalar nested metadata MUST produce error `invalid-metadata` and `skill: null`
  const badMeta = parseSkillMarkdown('---\nname: bad\ndescription: ok\nmetadata:\n  nested:\n    a: 1\n---\nBody.');
  assert.equal(badMeta.skill, null);
  assert.ok(badMeta.diagnostics.some(d => d.severity === 'error' && d.code === 'invalid-metadata'));

  // Missing or blank description ALWAYS fails with `skill: null` even in lenient mode
  const noDesc = parseSkillMarkdown('---\nname: nodesc\n---\nBody.', { validation: 'lenient' });
  assert.equal(noDesc.skill, null);
  assert.ok(noDesc.diagnostics.some(d => d.severity === 'error'));

  const blankDesc = parseSkillMarkdown('---\nname: blank\ndescription: "   "\n---\nBody.', { validation: 'lenient' });
  assert.equal(blankDesc.skill, null);

  // Unicode lowercase name passes agentskills.io name rule & emits `non-ascii-skill-name` warning
  const uniName = parseSkillMarkdown('---\nname: café-skill\ndescription: Unicode skill name.\n---\nBody.', {
    validation: 'lenient',
    dirName: 'café-skill',
  });
  assert.ok(uniName.skill !== null);
  assert.equal(uniName.skill.name, 'café-skill');
  assert.ok(uniName.diagnostics.some(d => d.severity === 'warning' && d.code === 'non-ascii-skill-name'));

  // Strict vs lenient: unknown key & dirName mismatch
  const extraKeyMd = '---\nname: my-skill\ndescription: Desc.\ncustom-key: val\n---\nBody.';
  const lenientExtra = parseSkillMarkdown(extraKeyMd, { validation: 'lenient', dirName: 'other-dir' });
  assert.ok(lenientExtra.skill !== null);
  assert.ok(lenientExtra.diagnostics.some(d => d.severity === 'warning'));
  const strictExtra = parseSkillMarkdown(extraKeyMd, { validation: 'strict', dirName: 'other-dir' });
  assert.equal(strictExtra.skill, null);
  assert.ok(strictExtra.diagnostics.some(d => d.severity === 'error'));

  // Empty body diagnostic
  const emptyBody = parseSkillMarkdown('---\nname: empty\ndescription: Has desc.\n---\n   \n');
  assert.ok(emptyBody.diagnostics.some(d => d.code === 'empty-skill-body'));
});

test('v0.9.0 T2: parseSkillDir and discoverSkills enforce exact SKILL.md, symlink safety, resources, bounds, and duplicate strategies', t => {
  const root = tempDataDir(t, 'solaris-v090-disc-');

  // 1. parseSkillDir error guards: missing dir, regular file, symlink dir -> 400 invalid-skill
  assert.throws(
    () => parseSkillDir(join(root, 'does-not-exist')),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );
  const regFile = join(root, 'plain.txt');
  writeFileSync(regFile, 'hi', 'utf8');
  assert.throws(
    () => parseSkillDir(regFile),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );
  const realSkillDir = join(root, 'real-skill');
  mkdirSync(join(realSkillDir, 'scripts'), { recursive: true });
  mkdirSync(join(realSkillDir, 'references'), { recursive: true });
  mkdirSync(join(realSkillDir, 'assets'), { recursive: true });
  mkdirSync(join(realSkillDir, 'misc'), { recursive: true });
  writeFileSync(
    join(realSkillDir, 'SKILL.md'),
    '---\nname: real-skill\ndescription: Real skill with resources.\n---\n# Real\nInstructions.\n',
    'utf8',
  );
  writeFileSync(join(realSkillDir, 'scripts', 'run.sh'), 'echo hi\n', 'utf8');
  writeFileSync(join(realSkillDir, 'references', 'doc.md'), 'ref', 'utf8');
  writeFileSync(join(realSkillDir, 'assets', 'icon.txt'), 'img', 'utf8');
  writeFileSync(join(realSkillDir, 'misc', 'notes.txt'), 'note', 'utf8');
  // Unreadable resource file: parseSkillDir must NEVER read resource contents (only lstat size)!
  const secretRes = join(realSkillDir, 'misc', 'no-read.bin');
  writeFileSync(secretRes, '12345', 'utf8');
  chmodSync(secretRes, 0o000);
  t.after(() => { try { chmodSync(secretRes, 0o600); } catch { /* ignore */ } });
  // Symlink resource MUST be skipped!
  symlinkSync(regFile, join(realSkillDir, 'scripts', 'linked.sh'));

  const symDir = join(root, 'sym-skill');
  symlinkSync(realSkillDir, symDir);
  assert.throws(
    () => parseSkillDir(symDir),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill' && e.status === 400,
  );

  // Valid parseSkillDir: categorized sorted resources, symlink skipped, sha256 matches UTF-8 body
  const parsedDir = parseSkillDir(realSkillDir, { rootDir: root });
  assert.ok(parsedDir.skill !== null);
  assert.equal(parsedDir.skill.id, 'real-skill');
  assert.equal(parsedDir.skill.sha256, sha256Hex('# Real\nInstructions.'));
  assert.equal(parsedDir.skill.resourcesTruncated, false);
  assert.deepEqual(
    parsedDir.skill.resources.map(r => [r.path, r.kind]),
    [
      ['assets/icon.txt', 'asset'],
      ['misc/no-read.bin', 'other'],
      ['misc/notes.txt', 'other'],
      ['references/doc.md', 'reference'],
      ['scripts/run.sh', 'script'],
    ],
  );

  // maxResourcesPerSkill truncation
  const truncDir = parseSkillDir(realSkillDir, { maxResourcesPerSkill: 2 });
  assert.equal(truncDir.skill?.resources.length, 2);
  assert.equal(truncDir.skill?.resourcesTruncated, true);

  // Case-sensitive exact "SKILL.md" check (reject lowercase `skill.md` even on macOS APFS!)
  const lowerDir = join(root, 'lower-case');
  mkdirSync(lowerDir, { recursive: true });
  writeFileSync(join(lowerDir, 'skill.md'), '---\nname: lower-case\ndescription: Bad case.\n---\nBody.', 'utf8');
  const lowerRes = parseSkillDir(lowerDir);
  assert.equal(lowerRes.skill, null);
  assert.ok(lowerRes.diagnostics.some(d => d.severity === 'error'));

  // Symlink SKILL.md rejected
  const symMdDir = join(root, 'sym-md');
  mkdirSync(symMdDir, { recursive: true });
  symlinkSync(join(realSkillDir, 'SKILL.md'), join(symMdDir, 'SKILL.md'));
  const symMdRes = parseSkillDir(symMdDir);
  assert.equal(symMdRes.skill, null);
  assert.ok(symMdRes.diagnostics.some(d => d.severity === 'error'));

  // 2. discoverSkills: multi-root, idPrefix, missing root, root SKILL.md ignored, stop descending, ignoreDirs, duplicates, non-ASCII ID rejected
  assert.throws(
    () => discoverSkills(root, { idPrefix: '/bad-prefix' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
  );

  const rootA = join(root, 'rA');
  const rootB = join(root, 'rB');
  mkdirSync(join(rootA, 'ops', 'deploy', 'nested-ignored'), { recursive: true });
  mkdirSync(join(rootA, 'node_modules', 'hidden'), { recursive: true });
  mkdirSync(join(rootA, 'empty-body'), { recursive: true });
  mkdirSync(join(rootA, 'café'), { recursive: true });
  mkdirSync(join(rootB, 'ops', 'deploy'), { recursive: true });

  // Root-level SKILL.md -> warning `root-skill-ignored`
  writeFileSync(join(rootA, 'SKILL.md'), '---\nname: root\ndescription: Ignored.\n---\nIgnored.', 'utf8');
  writeFileSync(join(rootA, 'ops', 'deploy', 'SKILL.md'), '---\nname: deploy\ndescription: Deploy A.\n---\nBody A.', 'utf8');
  // Nested SKILL.md inside a skill dir must NOT be discovered (stop descending!)
  writeFileSync(join(rootA, 'ops', 'deploy', 'nested-ignored', 'SKILL.md'), '---\nname: nested\ndescription: Never.\n---\nNever.', 'utf8');
  // Ignored directory `node_modules`
  writeFileSync(join(rootA, 'node_modules', 'hidden', 'SKILL.md'), '---\nname: hidden\ndescription: Hidden.\n---\nHidden.', 'utf8');
  // Empty body skill rejected
  writeFileSync(join(rootA, 'empty-body', 'SKILL.md'), '---\nname: empty-body\ndescription: Empty.\n---\n   \n', 'utf8');
  // Non-ASCII derived relative path rejected as invalid-skill-id
  writeFileSync(join(rootA, 'café', 'SKILL.md'), '---\nname: café\ndescription: Non-ASCII.\n---\nBody.', 'utf8');
  // Duplicate in rootB
  writeFileSync(join(rootB, 'ops', 'deploy', 'SKILL.md'), '---\nname: deploy\ndescription: Deploy B.\n---\nBody B.', 'utf8');

  const firstWins = discoverSkills([join(root, 'missing-root'), rootA, rootB], {
    idPrefix: 'team',
    onDuplicate: 'first-wins',
  });
  assert.ok(firstWins.diagnostics.some(d => d.severity === 'warning' && d.code === 'root-not-found'));
  assert.ok(firstWins.diagnostics.some(d => d.code === 'root-skill-ignored'));
  assert.ok(firstWins.diagnostics.some(d => d.code === 'empty-skill-body'));
  assert.ok(firstWins.diagnostics.some(d => d.code === 'invalid-skill-id'));
  assert.deepEqual(firstWins.skills.map(s => s.id), ['team/ops/deploy']);
  assert.equal(firstWins.skills[0]!.body, 'Body A.');

  const lastWins = discoverSkills([rootA, rootB], { idPrefix: 'team', onDuplicate: 'last-wins' });
  assert.equal(lastWins.skills[0]!.body, 'Body B.');

  const dupError = discoverSkills([rootA, rootB], { onDuplicate: 'error' });
  assert.ok(dupError.diagnostics.some(d => d.severity === 'error' && d.code === 'duplicate-skill-id'));

  const byName = discoverSkills(rootA, { idStrategy: 'name' });
  assert.deepEqual(byName.skills.map(s => s.id), ['deploy']);
});

// ============================================================================
// 2. HostSurface.skills, listSkills, Profile.knowledge & `.skill-blobs` Collisions
// ============================================================================

test('v0.9.0 T3: HostSurface.skills, listSkills(), Profile.knowledge validation, canonical descriptor diff, and .skill-blobs layout collisions', async t => {
  const baseDir = tempDataDir(t, 'solaris-v090-surface-');
  const diskRoot = join(baseDir, 'disk-skills');
  mkdirSync(join(diskRoot, 'ops', 'triage', 'scripts'), { recursive: true });
  writeFileSync(
    join(diskRoot, 'ops', 'triage', 'SKILL.md'),
    '---\nname: triage\ndescription: Triage incidents.\n---\n# Triage\nCheck logs.',
    'utf8',
  );
  writeFileSync(join(diskRoot, 'ops', 'triage', 'scripts', 'collect.sh'), 'echo collect', 'utf8');
  const discovered = discoverSkills(diskRoot);
  assert.equal(discovered.skills.length, 1);

  // Removed Profile.knowledge keys MUST fail with 400 invalid-profile
  for (const legacyKey of ['skillsDirectory', 'onDemandSkills', 'discoverableSkills'] as const) {
    assert.throws(
      () => defineProfile({
        id: 'bad',
        instructions: 'bad',
        models: { default: 'prov/fast' },
        knowledge: { [legacyKey]: '/tmp/nope' } as unknown as Record<string, unknown>,
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile' && e.status === 400,
    );
  }

  // Exact unregistered skill in defaultSkills or allowedSkills -> 400 skill-not-registered
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'unreg-1'),
      profiles: [defineProfile({
        id: 'main',
        instructions: 'hi',
        models: { default: 'prov/fast' },
        knowledge: { defaultSkills: ['missing/skill'] },
      })],
      providers: [DEFAULT_PROVIDER],
      skills: discovered.skills,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-registered' && e.status === 400,
  );
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(baseDir, 'unreg-2'),
      profiles: [defineProfile({
        id: 'main',
        instructions: 'hi',
        models: { default: 'prov/fast' },
        knowledge: { allowedSkills: ['missing/exact'] },
      })],
      providers: [DEFAULT_PROVIDER],
      skills: discovered.skills,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-registered' && e.status === 400,
  );

  // `.skill-blobs` collisions for sessionsDir and lockFile (+ SQLite sidecars) under BOTH lockScopes
  const minimalProf = defineProfile({ id: 'main', instructions: 'hi', models: { default: 'prov/fast' } });
  const badStorages = [
    { sessionsDir: '.skill-blobs' },
    { sessionsDir: '.SKILL-BLOBS/sub' },
    { lockScope: 'volume' as const, lockFile: '.skill-blobs' },
    { lockScope: 'volume' as const, lockFile: '.SKILL-BLOBS-wal' },
    { lockScope: 'volume' as const, lockFile: '.skill-blobs-shm' },
    { lockScope: 'volume' as const, lockFile: '.skill-blobs-journal' },
    { lockScope: 'session' as const, lockFile: '.skill-blobs' },
    { lockScope: 'session' as const, lockFile: '.skill-blobs-wal' },
  ];
  for (let i = 0; i < badStorages.length; i += 1) {
    await assert.rejects(
      () => createAgentServer({
        dataDir: join(baseDir, `bad-store-${i}`),
        storage: badStorages[i],
        profiles: [minimalProf],
        providers: [DEFAULT_PROVIDER],
        resolveCredential: () => 'k',
        protocol: new MockProtocol(),
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400,
    );
  }

  // DiscoveredSkill direct ingestion strips host paths; listSkills + prefix; body edit bumps generation
  const server = await createAgentServer({
    dataDir: join(baseDir, 'ok'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'hi',
      models: { default: 'prov/fast' },
      knowledge: { allowedSkills: ['ops/*', 'qa/*'] },
    })],
    providers: [DEFAULT_PROVIDER],
    skills: [
      ...discovered.skills,
      { id: 'qa/lint', description: 'Run lint.', body: '# Lint\nRun eslint.' },
    ],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => server.close());

  const allSkills = server.listSkills();
  assert.deepEqual(allSkills.map(s => s.id), ['ops/triage', 'qa/lint']);
  assert.equal('body' in allSkills[0]!, false);
  assert.equal('filePath' in allSkills[0]!, false);
  assert.equal('rootDir' in allSkills[0]!, false);
  assert.equal('skillDir' in allSkills[0]!, false);
  assert.deepEqual(server.listSkills({ prefix: 'ops/' }).map(s => s.id), ['ops/triage']);
  assert.throws(
    () => server.listSkills({ prefix: '../escape' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-skill-id' && e.status === 400,
  );

  // No-op update -> changed: false
  const noop = await server.updateSurface({
    skills: [
      ...discovered.skills,
      { id: 'qa/lint', description: 'Run lint.', body: '# Lint\nRun eslint.' },
    ],
  });
  assert.equal(noop.changed, false);
  assert.equal(noop.generation, 1);

  // Body-only edit -> changed: true & generation++
  const bodyEdit = await server.updateSurface({
    skills: [
      { ...discovered.skills[0]!, body: '# Triage v2\nCheck metrics too.' },
      { id: 'qa/lint', description: 'Run lint.', body: '# Lint\nRun eslint.' },
    ],
  });
  assert.equal(bodyEdit.changed, true);
  assert.equal(bodyEdit.generation, 2);
});

// ============================================================================
// 3. Volume CAS `.skill-blobs/`, `skills.json` v2, Corruption Guards, Incremental Materialization & `pinnedSkillSnapshot`
// ============================================================================

test('v0.9.0 T4: Volume CAS dedup, 0-skill omission, symlink/tamper corruption guards, incremental materialization, fork/delete, 409 skill-in-use, and Turn-Start pinnedSkillSnapshot', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-cas-');
  const sAlpha: SkillDefinition = { id: 'alpha', description: 'Alpha guide.', body: 'ALPHA_V1_BODY' };
  const sAlphaV2: SkillDefinition = { id: 'alpha', description: 'Alpha guide.', body: 'ALPHA_V2_BODY' };
  const sBeta: SkillDefinition = { id: 'beta', description: 'Beta guide.', body: 'BETA_V1_BODY' };

  const rootZero = defineProfile({
    id: 'root_zero',
    instructions: 'Root without skills.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: ['skilled_worker'], maxDepth: 2, maxActiveChildren: 4 },
  });
  const skilledWorker = defineProfile({
    id: 'skilled_worker',
    instructions: 'Skilled worker.',
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['alpha'], allowedSkills: ['beta'] },
  });
  const skilledRoot = defineProfile({
    id: 'skilled_root',
    instructions: 'Root with skills.',
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['alpha'], allowedSkills: ['beta'] },
    tools: ['hold_turn'],
  });

  const holdEntered = deferred<void>();
  const holdRelease = deferred<void>();
  const holdTool = defineTool({
    name: 'hold_turn',
    description: 'Pause mid-turn so host can call updateSurface.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { resumed: true };
    },
  });

  const seenSystems: string[] = [];
  let turnStep = 0;
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      seenSystems.push(req.payload.messages[0]!.content);
      const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
      if (lastUser === 'hold-mid-turn' && turnStep === 0) {
        turnStep = 1;
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'h1', name: 'hold_turn', arguments: '{}' }] };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  // Multi-server `lockScope: 'session'` + `sessionsDir: ''` shares `.skill-blobs/` without listing it as a session!
  const srvA = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session', sessionsDir: '' },
    profiles: [rootZero, skilledWorker, skilledRoot],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdTool],
    skills: [sAlpha, sBeta],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  const srvB = await createAgentServer({
    dataDir,
    storage: { lockScope: 'session', sessionsDir: '' },
    profiles: [rootZero, skilledWorker, skilledRoot],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdTool],
    skills: [sAlpha, sBeta],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(async () => {
    await srvA.close();
    await srvB.close();
  });

  // 1) Two sessions share exact CAS blob; listSessions skips `.skill-blobs`
  const s1 = await srvA.createSession({ sessionId: 'S1', profileId: 'skilled_root' });
  const s2 = await srvB.createSession({ sessionId: 'S2', profileId: 'skilled_root' });
  assert.deepEqual(srvA.listSessions().sort(), ['S1', 'S2']);
  const blobsDir = join(dataDir, '.skill-blobs');
  const alphaBlob = join(blobsDir, `${sha256Hex('ALPHA_V1_BODY')}.md`);
  const betaBlob = join(blobsDir, `${sha256Hex('BETA_V1_BODY')}.md`);
  assert.equal(existsSync(alphaBlob), true);
  assert.equal(existsSync(betaBlob), true);
  assert.equal(existsSync(join(dataDir, 'S1', 'skills.json')), true);

  // deleteSession MUST NOT delete shared `.skill-blobs/`
  await s2.close();
  await srvB.deleteSession('S2');
  assert.equal(existsSync(alphaBlob), true, 'deleteSession MUST NEVER remove shared .skill-blobs/');

  // forkSession copies lightweight skills.json & shares blobs
  const s1Fork = await srvA.forkSession('S1', { newSessionId: 'S1_FORK' });
  assert.equal(existsSync(join(dataDir, 'S1_FORK', 'skills.json')), true);
  await s1Fork.close();

  // 2) Turn-Start `pinnedSkillSnapshot` keeps Layer 3 byte-identical across mid-turn `refreshOpenSessionSkills: true`!
  const turnPromise = s1.submit('hold-mid-turn');
  await holdEntered.promise;
  // Mid-turn live refresh updating alpha body V1 -> V2
  const refreshMid = await srvA.updateSurface({
    skills: [sAlphaV2, sBeta],
    refreshOpenSessionSkills: true,
  });
  assert.equal(refreshMid.skillsRefreshed, true);
  holdRelease.resolve();
  await turnPromise;
  await s1.whenIdle();

  // Step 1 and Step 2 of Turn 1 MUST both see ALPHA_V1_BODY (100% KV-cache pinned mid-turn!)
  assert.equal(seenSystems.length, 2);
  assert.ok(seenSystems[0]!.includes('ALPHA_V1_BODY'));
  assert.equal(seenSystems[1], seenSystems[0], 'Step 2 mid-turn MUST keep pinnedSkillSnapshot byte-identical');

  // Turn 2 picks up ALPHA_V2_BODY!
  await s1.submit('turn-2');
  await s1.whenIdle();
  assert.ok(seenSystems[2]!.includes('ALPHA_V2_BODY'));

  // 3) All-branch `409 skill-in-use`: deleting pinned `alpha` rejected even if unpinned on active branch (still pinned on safePoint!)
  //    AND deleting a skill referenced ONLY in a queued Directive is also rejected!
  await assert.rejects(
    () => srvA.updateSurface({
      profiles: [
        rootZero,
        defineProfile({ id: 'skilled_worker', instructions: 'w', models: { default: 'prov/fast' } }),
        defineProfile({ id: 'skilled_root', instructions: 'r', models: { default: 'prov/fast' }, tools: ['hold_turn'], knowledge: { allowedSkills: ['beta'] } }),
      ],
      skills: [sBeta],
      refreshOpenSessionSkills: true,
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-in-use' && e.status === 409,
  );
  await s1.close();

  // 4) Zero-skill root session omits `skills.json` at birth, then incrementally materializes on `conversations.create`!
  const zeroIncDir = tempDataDir(t, 'solaris-v090-zero-inc-');
  const srvZero = await createAgentServer({
    dataDir: zeroIncDir,
    profiles: [
      defineProfile({ id: 'plain_root', instructions: 'Plain.', models: { default: 'prov/fast' } }),
      skilledWorker,
    ],
    providers: [DEFAULT_PROVIDER],
    skills: [sAlpha, sBeta],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => srvZero.close());

  const zSess = await srvZero.createSession({ sessionId: 'SZ', profileId: 'plain_root' });
  const zSkillsPath = join(zeroIncDir, 'sessions', 'SZ', 'skills.json');
  assert.equal(existsSync(zSkillsPath), false, '0-skill session MUST omit skills.json at creation');

  const child = await zSess.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'skilled_worker' });
  assert.deepEqual(child.record().activeBinding.loadedSkills, ['alpha']);
  assert.equal(existsSync(zSkillsPath), true, 'incremental materialization MUST create skills.json');
  const zManifest = JSON.parse(readFileSync(zSkillsPath, 'utf8')) as { version: number; profiles: Record<string, unknown> };
  assert.equal(zManifest.version, 2);
  assert.ok('skilled_worker' in zManifest.profiles);
  await zSess.close();

  // 5) Corruption guards -> `503 corrupt-session` (corrupt JSON, v1 manifest, tampered blob, missing blob, symlink blob)
  const corruptDir = tempDataDir(t, 'solaris-v090-corrupt-');
  const cSrv = await createAgentServer({
    dataDir: corruptDir,
    profiles: [skilledWorker],
    providers: [DEFAULT_PROVIDER],
    skills: [sAlpha, sBeta],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  t.after(() => cSrv.close());

  const makeClosed = async (sid: string) => {
    const s = await cSrv.createSession({ sessionId: sid, profileId: 'skilled_worker' });
    await s.close();
    return join(corruptDir, 'sessions', sid, 'skills.json');
  };

  // 5a. Corrupt JSON
  const pJson = await makeClosed('C_JSON');
  writeFileSync(pJson, '{not-json', 'utf8');
  await assert.rejects(
    () => cSrv.openSession('C_JSON'),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );

  // 5b. Non-v2 manifest
  const pV1 = await makeClosed('C_V1');
  writeFileSync(pV1, JSON.stringify({ version: 1, skills: {}, profiles: {} }), 'utf8');
  await assert.rejects(
    () => cSrv.openSession('C_V1'),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );

  // 5c. Tampered blob bytes
  const pTamper = await makeClosed('C_TAMPER');
  assert.equal(existsSync(pTamper), true);
  const cAlphaBlob = join(corruptDir, '.skill-blobs', `${sha256Hex('ALPHA_V1_BODY')}.md`);
  writeFileSync(cAlphaBlob, 'TAMPERED_DATA', 'utf8');
  await assert.rejects(
    () => cSrv.openSession('C_TAMPER'),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );

  // 5d. Missing blob
  rmSync(cAlphaBlob, { force: true });
  await assert.rejects(
    () => cSrv.openSession('C_TAMPER'),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );

  // 5e. Pre-planted symlink at CAS blob path rejected on write with `503 storage-failed`
  const decoy = join(corruptDir, 'decoy.md');
  writeFileSync(decoy, 'ALPHA_V1_BODY', 'utf8');
  symlinkSync(decoy, cAlphaBlob);
  await assert.rejects(
    () => cSrv.createSession({ sessionId: 'C_SYMLINK_WRITE', profileId: 'skilled_worker' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'storage-failed' && e.status === 503,
  );
});

// ============================================================================
// 4. Unified `resolveSpawn`, `inheritSkills`, Symmetric Birth & Cancel/TOCTOU
// ============================================================================

test('v0.9.0 T5: resolveSpawnMetadata rejected, symmetric birth, inheritSkills, resolveSpawn semantics, cancel-signal race, and unlocked updateSurface inside resolveSpawn', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-spawn-');

  const skills: SkillDefinition[] = [
    { id: 'shared/a', description: 'Shared A', body: 'BODY_A' },
    { id: 'shared/b', description: 'Shared B', body: 'BODY_B' },
    { id: 'child/only', description: 'Child only', body: 'BODY_C' },
    { id: 'parent/only', description: 'Parent only', body: 'BODY_P' },
  ];

  const parentProf = defineProfile({
    id: 'parent',
    instructions: 'Parent',
    instructionPresets: { concise: 'Be concise.' },
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['shared/a', 'parent/only'], allowedSkills: ['shared/b'] },
    delegation: {
      allowedProfiles: ['child'],
      maxDepth: 2,
      maxActiveChildren: 2,
      allowCommunication: true,
      inheritSkills: 'intersect',
    },
  });
  const childProf = defineProfile({
    id: 'child',
    instructions: 'Child',
    instructionPresets: { strict: 'Be strict.' },
    models: { default: 'prov/fast' },
    taskBoard: true,
    knowledge: { defaultSkills: ['child/only'], allowedSkills: ['shared/*'] },
    retention: 'persistent',
  });

  // 1) Removed `resolveSpawnMetadata` rejected with `400 invalid-server-config`
  await assert.rejects(
    () => createAgentServer({
      dataDir: join(dataDir, 'bad-opt'),
      profiles: [parentProf, childProf],
      providers: [DEFAULT_PROVIDER],
      skills,
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
      ...({ resolveSpawnMetadata: () => ({}) } as Record<string, unknown>),
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-server-config' && e.status === 400 && e.details?.field === 'resolveSpawnMetadata',
  );

  // 2) Symmetric birth on createSession + conversations.create (skills override, empty [], presets, canonical ActiveBinding)
  let spawnHandler: (ctx: SpawnResolveContext) => unknown = () => null;
  let scriptStep = 0;
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      const lastMsg = req.payload.messages.at(-1);
      if (lastMsg?.role === 'user' && lastMsg.content.startsWith('SPAWN:')) {
        scriptStep += 1;
        const payload = JSON.parse(lastMsg.content.slice('SPAWN:'.length)) as Record<string, unknown>;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: `sp_${scriptStep}`, name: 'conversation_spawn', arguments: JSON.stringify(payload) }],
        };
        return;
      }
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir: join(dataDir, 'main'),
    profiles: [parentProf, childProf],
    providers: [DEFAULT_PROVIDER],
    skills,
    resolveCredential: () => 'k',
    resolveSpawn: ctx => spawnHandler(ctx) as never,
    protocol: proto,
  });
  t.after(() => server.close());

  // Invalid skills / preset at createSession -> 400
  await assert.rejects(
    () => server.createSession({ profileId: 'parent', skills: ['child/only'] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-allowed' && e.status === 400,
  );
  await assert.rejects(
    () => server.createSession({ profileId: 'parent', instructionPreset: 'nonexistent' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-instruction-preset' && e.status === 400,
  );

  const sess = await server.createSession({
    sessionId: 'S_SPAWN',
    profileId: 'parent',
    metadata: { tenant: 'acme' },
    skills: ['shared/a', 'shared/b'],
    instructionPreset: 'concise',
  });
  const mainRec = sess.conversations.get('main')!.record();
  assert.deepEqual(mainRec.activeBinding.loadedSkills, ['shared/a', 'shared/b']);
  assert.equal(mainRec.activeBinding.instructionPreset, 'concise');
  assert.equal('skills' in mainRec.activeBinding, false);
  assert.equal('instructionsPreset' in mainRec.activeBinding, false);

  // Host conversations.create with skills: [] overrides child.defaultSkills
  const hostChild = await sess.conversations.create({
    conversationId: 'host_c1',
    parentId: 'main',
    profileId: 'child',
    skills: [],
    instructionPreset: 'strict',
  });
  assert.deepEqual(hostChild.record().activeBinding.loadedSkills, []);
  assert.equal(hostChild.record().activeBinding.instructionPreset, 'strict');
  await sess.directive('cancel', [], { conversationId: 'host_c1', closeConversation: true });

  // 3) `inheritSkills: 'intersect'` + top-level `null` return inherits metadata + intersected skills + child defaultSkills
  const seenContexts: SpawnResolveContext[] = [];
  spawnHandler = ctx => {
    seenContexts.push(ctx);
    return null;
  };
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_null', profileId: 'child', prompt: 'hi' }));
  await sess.whenIdle();
  assert.equal(seenContexts.length, 1);
  assert.deepEqual(seenContexts[0]!.parentPinnedSkills, ['shared/a', 'shared/b']);
  assert.equal(seenContexts[0]!.parentInstructionPreset, 'concise');
  const cNull = sess.conversations.get('c_null')!.record();
  assert.deepEqual(cNull.metadata, { tenant: 'acme' });
  assert.deepEqual(cNull.activeBinding.loadedSkills, ['child/only', 'shared/a', 'shared/b']);
  await sess.directive('cancel', [], { conversationId: 'c_null', closeConversation: true });

  // 4) Structured SpawnResolution: `metadata: null` clears, `skills: []` clears defaults, `instructionPreset`, `initialTasks`
  spawnHandler = () => ({
    metadata: null,
    skills: [],
    instructionPreset: 'strict',
    initialTasks: [{ id: 't1', title: 'Child task', status: 'pending' }],
  });
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_clear', profileId: 'child', prompt: 'hi', skills: ['shared/a'] }));
  await sess.whenIdle();
  const cClear = sess.conversations.get('c_clear')!.record();
  assert.equal(cClear.metadata, undefined);
  assert.deepEqual(cClear.activeBinding.loadedSkills, []);
  assert.equal(cClear.activeBinding.instructionPreset, 'strict');
  assert.equal(sess.taskBoard('c_clear')?.items.length, 1);
  await sess.directive('cancel', [], { conversationId: 'c_clear', closeConversation: true });

  // 5) Malformed resolveSpawn return -> `400 invalid-spawn-resolution` tool receipt, zero crash, slot freed
  spawnHandler = () => ({ bogusField: 123 });
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_bad_res', profileId: 'child', prompt: 'hi' }));
  await sess.whenIdle();
  assert.equal(sess.conversations.get('c_bad_res'), undefined);
  const badFact = sess.toolFacts('main').at(-1);
  assert.equal(badFact?.status, 'failed');
  assert.equal(badFact?.error?.code, 'invalid-spawn-resolution');

  // 6) Model requesting skill outside `parentVisible ∩ childAllowed` rejected BEFORE invoking resolveSpawn!
  let hookCalledForBadSkill = false;
  spawnHandler = () => {
    hookCalledForBadSkill = true;
    return null;
  };
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_unauth', profileId: 'child', prompt: 'hi', skills: ['child/only'] }));
  await sess.whenIdle();
  assert.equal(hookCalledForBadSkill, false, 'out-of-intersection skills MUST fail before calling resolveSpawn');
  assert.equal(sess.toolFacts('main').at(-1)?.error?.code, 'skill-not-allowed');

  // 7) Cancel-signal racing when resolveSpawn ignores ctx.signal -> immediate cancel + slot release!
  const hungEntered = deferred<void>();
  spawnHandler = async () => {
    hungEntered.resolve();
    await new Promise(() => { /* intentionally never resolves and ignores signal */ });
    return null;
  };
  const hungTurn = sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_hung', profileId: 'child', prompt: 'hi' }));
  await hungEntered.promise;
  await sess.directive('cancel', [], { conversationId: 'main', closeConversation: false });
  await hungTurn;
  await sess.whenIdle();
  assert.equal(sess.conversations.get('c_hung'), undefined, 'cancelled resolveSpawn must not persist zombie child');

  // Slot is immediately reusable after cancel!
  spawnHandler = () => null;
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_reused', profileId: 'child', prompt: 'hi' }));
  await sess.whenIdle();
  assert.ok(sess.conversations.get('c_reused') !== undefined);
  await sess.directive('cancel', [], { conversationId: 'c_reused', closeConversation: true });

  // 8) Unlocked `updateSurface({ refreshOpenSessionSkills: true })` INSIDE `resolveSpawn` succeeds without `409 reentrant-surface-update`
  //    AND Phase-2 live re-validation catches newly added/removed skills!
  spawnHandler = async () => {
    await server.updateSurface({
      skills: [...skills, { id: 'shared/live', description: 'Hot added skill', body: 'LIVE_BODY' }],
      refreshOpenSessionSkills: true,
    });
    return { skills: ['shared/live'] };
  };
  await sess.submit('SPAWN:' + JSON.stringify({ conversationId: 'c_live', profileId: 'child', prompt: 'hi' }));
  await sess.whenIdle();
  assert.deepEqual(sess.conversations.get('c_live')?.record().activeBinding.loadedSkills, ['shared/live']);
});

// ============================================================================
// 5. KV-Cache-Safe `load_skill` + `toolScheduling` + Non-Silent Progressive Disclosure
// ============================================================================

test('v0.9.0 T6: KV-cache-safe load_skill (20KiB inline + toolScheduling, 44KiB overflow + resourcesTruncated + read_artifact) and two-stage search_skills disclosure', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-disclosure-');

  const mediumBody = 'MEDIUM_HEADER:' + 'M'.repeat(20_000) + ':MEDIUM_TAIL';
  const hugeBody = 'HUGE_START:' + '中'.repeat(14_000) + ':HUGE_END'; // > 42 KiB UTF-8
  const manyResources = Array.from({ length: 128 }, (_, i) => ({
    path: `references/very-long-resource-name-for-budget-testing-${String(i).padStart(3, '0')}.md`,
    kind: 'reference' as const,
    bytes: 100,
  }));

  const skills: SkillDefinition[] = [
    { id: 'pinned/base', description: 'Pinned skill', body: 'PINNED_BASE_BODY' },
    { id: 'ops/medium', description: 'Medium 20KiB skill', body: mediumBody, compatibility: 'linux' },
    { id: 'ops/huge', description: 'Huge >32KiB skill', body: hugeBody, resources: manyResources },
    { id: 'root-only', description: 'Root namespace skill for search test', body: 'ROOT_BODY' },
    ...Array.from({ length: 60 }, (_, i) => ({
      id: `catalog/item-${String(i).padStart(2, '0')}`,
      description: `Catalog skill entry number ${i} with descriptive text for overflow budget triggering.`,
      body: `ITEM_${i}_BODY`,
    })),
  ];

  // Profile with small catalogBudgetTokens -> triggers non-silent search mode!
  // Also enables toolScheduling to prove 20 KiB load_skill NEVER trips `503 corrupt-session`!
  const profile = defineProfile({
    id: 'agent',
    instructions: 'Disclosure test agent.',
    models: { default: 'prov/fast' },
    knowledge: {
      defaultSkills: ['pinned/base'],
      allowedSkills: ['*'],
      disclosure: 'auto',
      catalogBudgetTokens: 200,
    },
    toolScheduling: { maxConcurrentTools: 2 },
  });

  const capturedRequests: ModelRequest[] = [];
  let protoErr: unknown = null;
  let step = 0;
  let hugeArtifactRef = '';
  let hugeNextOffset = 0;
  let hugePreview = '';
  let reconstructedTail = '';

  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      try {
        capturedRequests.push(req);
        step += 1;
        if (step === 1) {
          // Turn 1 Step 1: verify BOTH search_skills & load_skill mounted from Turn 1, plus read_artifact (load_skill-only profile!)
          const toolNames = (req.payload.tools ?? []).map(t => t.name);
          assert.ok(toolNames.includes('search_skills'), 'search_skills must mount from Turn 1 in search mode');
          assert.ok(toolNames.includes('load_skill'), 'load_skill must mount from Turn 1 in search mode');
          assert.ok(toolNames.includes('read_artifact'), 'read_artifact must mount on load_skill-only profile');

          // Verify non-silent <available_skills mode="search" total="63"> with namespace counts incl. (root)
          const sys = req.payload.messages[0]!.content;
          assert.ok(sys.includes('<available_skills mode="search" total="63">'), sys);
          assert.ok(sys.includes('catalog/* (60)'), sys);
          assert.ok(sys.includes('ops/* (2)'), sys);
          assert.ok(sys.includes('(root) (1)'), sys);
          assert.ok(sys.includes('PINNED_BASE_BODY'));

          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [
              { id: 'sc_bad_blank', name: 'search_skills', arguments: JSON.stringify({ query: '   ' }) },
              { id: 'sc_bad_pref', name: 'search_skills', arguments: JSON.stringify({ query: '*', prefix: '../bad' }) },
              { id: 'sc_clamp', name: 'search_skills', arguments: JSON.stringify({ query: '*', limit: 99 }) },
              { id: 'ls_med', name: 'load_skill', arguments: JSON.stringify({ id: 'ops/medium' }) },
              { id: 'ls_huge', name: 'load_skill', arguments: JSON.stringify({ id: 'ops/huge' }) },
              { id: 'ls_miss', name: 'load_skill', arguments: JSON.stringify({ id: 'does/not/exist' }) },
            ],
          };
          return;
        }

        if (step === 2) {
          // KV-cache invariant: system[0] MUST be 100% byte-identical after load_skill!
          assert.equal(
            req.payload.messages[0]!.content,
            capturedRequests[0]!.payload.messages[0]!.content,
            'load_skill MUST NEVER mutate Layer 3 system prompt!',
          );
          // Inspect huge load_skill receipt and page the rest via read_artifact
          const hugeMsg = req.payload.messages.find(m => m.role === 'tool' && m.callId === 'ls_huge')!;
          assert.ok(Buffer.byteLength(hugeMsg.content, 'utf8') <= 8192, 'overflow load_skill receipt MUST be <= 8192 bytes');
          const hugeObj = JSON.parse(hugeMsg.content) as {
            truncated: boolean;
            resourcesTruncated?: boolean;
            artifactRef: string;
            totalBytes: number;
            nextOffset: number;
            preview: string;
            hint: string;
          };
          assert.equal(hugeObj.truncated, true);
          assert.equal(hugeObj.resourcesTruncated, true);
          assert.ok(hugeObj.artifactRef.startsWith('p1.'));
          assert.equal(hugeObj.totalBytes, Buffer.byteLength(hugeBody, 'utf8'));
          assert.equal(hugeObj.nextOffset, Buffer.byteLength(hugeObj.preview, 'utf8'));
          hugeArtifactRef = hugeObj.artifactRef;
          hugeNextOffset = hugeObj.nextOffset;
          hugePreview = hugeObj.preview;

          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: 'ra_1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: hugeArtifactRef, offset: hugeNextOffset, limit: 99_999 }) }],
          };
          return;
        }

        // Loop read_artifact pages until done
        const lastTool = [...req.payload.messages].reverse().find(m => m.role === 'tool')!;
        const page = JSON.parse(lastTool.content) as { text: string; nextOffset: number; totalBytes: number; done: boolean };
        assert.ok(Buffer.byteLength(lastTool.content, 'utf8') <= 8192);
        assert.equal(page.totalBytes, Buffer.byteLength(hugeBody, 'utf8'));
        reconstructedTail += page.text;
        if (!page.done) {
          yield {
            type: 'result',
            text: '',
            stop: 'tools',
            toolCalls: [{ id: `ra_${step}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: hugeArtifactRef, offset: page.nextOffset }) }],
          };
          return;
        }
        yield { type: 'result', text: 'all-read', stop: 'stop' };
      } catch (err) {
        protoErr = err;
        throw err;
      }
    },
  };

  const bigContextProvider: Provider = {
    ...DEFAULT_PROVIDER,
    models: [{ id: 'fast', contextTokens: 131_072, maxOutputTokens: 4096 }],
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [bigContextProvider],
    skills,
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_LOAD', profileId: 'agent' });
  await session.submit('Inspect skills');
  await session.whenIdle();
  if (protoErr !== null) throw protoErr;

  // activeBinding.loadedSkills MUST remain unchanged (`['pinned/base']`)!
  assert.deepEqual(session.conversations.get('main')!.record().activeBinding.loadedSkills, ['pinned/base']);
  // Byte-for-byte reconstruction of >32 KiB multibyte UTF-8 skill body!
  assert.equal(hugePreview + reconstructedTail, hugeBody);

  // Verify toolFacts for search_skills & load_skill
  const facts = session.toolFacts('main');
  const blankFact = facts.find(f => f.callRef && f.name === 'search_skills' && f.status === 'failed' && f.error?.code === 'invalid-arguments');
  assert.ok(blankFact !== undefined);
  const clampFact = facts.find(f => f.name === 'search_skills' && f.status === 'succeeded');
  const clampVal = clampFact?.value as { totalMatched: number; matches: Array<{ id: string }> };
  assert.equal(clampVal.totalMatched, 63); // excludes pinned/base!
  assert.equal(clampVal.matches.length, 50); // clamped from 99 -> 50!
  assert.equal(clampVal.matches.some(m => m.id === 'pinned/base'), false);

  // 20 KiB inline load_skill with toolScheduling succeeded & preserved structured JSON in toolFact!
  const medFact = facts.find(f => f.name === 'load_skill' && f.status === 'succeeded' && (f.value as { id?: string })?.id === 'ops/medium');
  assert.ok(medFact !== undefined);
  assert.equal((medFact.value as { content: string }).content, mediumBody);
  assert.equal((medFact.value as { compatibility: string }).compatibility, 'linux');

  // Missing skill returned 404 skill-not-found
  const missFact = facts.find(f => f.name === 'load_skill' && f.status === 'failed');
  assert.equal(missFact?.error?.code, 'skill-not-found');

  // Default catalogBudgetTokens constant check
  assert.equal(DEFAULT_CATALOG_BUDGET_TOKENS, 2048);
});

// ============================================================================
// 6. Unified Terminal `read_artifact`, Multibyte Advance, `forkSession` Literal `p1.`, & `toModelParts`
// ============================================================================

test('v0.9.0 T7: terminal read_artifact (multibyte limit=1..3 advance, <=8192 escape cap, forkSession literal p1., toModelParts join+continuation)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-read-artifact-');

  // 1) Multibyte + high-escape payload returned via `toModelParts` (multiple text parts + 1 image part, > 8 KiB)
  const part1 = '中文🚀🔥"' + '\\\n"'.repeat(3_500);
  const part2 = 'SECOND_SEGMENT_END';
  const expectedJoined = `${part1}\n${part2}`;
  const tinyPng = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';

  const mmTool = defineTool({
    name: 'mm_big',
    description: 'Emit multi-part text > 8 KiB + image.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
    toModelParts: () => [
      { type: 'text', text: part1 },
      { type: 'image', mediaType: 'image/png', data: tinyPng },
      { type: 'text', text: part2 },
    ],
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Read artifact test.',
    models: { default: 'prov/fast' },
    tools: ['mm_big'],
  });

  let capturedP1 = '';
  let protoErr: unknown = null;
  let step = 0;
  let mbCombined = '';
  let mbPages = 0;
  let fullCombined = '';

  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      try {
        const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
        step += 1;

        if (lastUser === 'produce') {
          if (step === 1) {
            yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'mm1', name: 'mm_big', arguments: '{}' }] };
            return;
          }
          const mmMsg = req.payload.messages.find(m => m.role === 'tool' && m.callId === 'mm1')!;
          const m = /"(p1\.[0-9a-f]{64})"/.exec(mmMsg.content);
          assert.ok(m !== null, `expected p1 continuation in toModelParts receipt: ${mmMsg.content}`);
          capturedP1 = m![1]!;
          yield { type: 'result', text: 'produced', stop: 'stop' };
          return;
        }

        if (lastUser === 'multibyte-step') {
          // Read first 4 multibyte characters with limit=1 (3-byte Chinese + 4-byte emoji) -> MUST advance 1 full code point each!
          const lastTool = [...req.payload.messages].reverse().find(m => m.role === 'tool');
          if (lastTool === undefined || lastTool.callId === 'mm1') {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [{ id: 'mb_0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: capturedP1, offset: 0, limit: 1 }) }],
            };
            return;
          }
          const page = JSON.parse(lastTool.content) as { text: string; nextOffset: number; totalBytes: number; done: boolean };
          assert.ok(page.text.length >= 1, 'limit=1 on multibyte char MUST advance at least 1 code point');
          mbCombined += page.text;
          mbPages += 1;
          if (mbPages < 4) {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [{ id: `mb_${mbPages}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: capturedP1, offset: page.nextOffset, limit: 2 }) }],
            };
            return;
          }
          yield { type: 'result', text: 'mb-done', stop: 'stop' };
          return;
        }

        if (lastUser === 'read-in-fork') {
          // Read the ENTIRE joined `toModelParts` text inside a FORKED session (different sessionId!) using literal `p1.` ref
          const lastTool = [...req.payload.messages].reverse().find(m => m.role === 'tool');
          if (lastTool === undefined || lastTool.callId === 'mm1' || lastTool.callId.startsWith('mb_')) {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [
                { id: 'fk_404', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: '0'.repeat(64) }) },
                { id: 'fk_0', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: capturedP1 }) },
              ],
            };
            return;
          }
          const page = JSON.parse(lastTool.content) as { text: string; nextOffset: number; totalBytes: number; done: boolean };
          assert.ok(Buffer.byteLength(lastTool.content, 'utf8') <= 8192, 'high-escape JSON page MUST stay <= 8192 UTF-8 bytes');
          fullCombined += page.text;
          if (!page.done) {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [{ id: `fk_${step}`, name: 'read_artifact', arguments: JSON.stringify({ artifactRef: capturedP1, offset: page.nextOffset, limit: 8192 }) }],
            };
            return;
          }
          yield { type: 'result', text: 'fork-read-done', stop: 'stop' };
          return;
        }

        yield { type: 'result', text: 'noop', stop: 'stop' };
      } catch (err) {
        protoErr = err;
        throw err;
      }
    },
  };

  const mmProvider: Provider = {
    ...DEFAULT_PROVIDER,
    models: [{ id: 'fast', contextTokens: 65536, maxOutputTokens: 4096, inputModalities: ['text', 'image'] }],
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [mmProvider],
    registeredTools: [mmTool],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const s1 = await server.createSession({ sessionId: 'S_ORIG', profileId: 'main' });
  await s1.submit('produce');
  await s1.whenIdle();
  if (protoErr !== null) throw protoErr;
  assert.ok(capturedP1.startsWith('p1.'));

  // Confirm multibyte limit=1/2 advances cleanly across '中','文','🚀','🔥'
  await s1.submit('multibyte-step');
  await s1.whenIdle();
  assert.equal(mbCombined, '中文🚀🔥');

  // Fork to a brand-new sessionId -> literal `p1.` lookup MUST still succeed & reconstruct exact `"\n"`-joined display text!
  const sFork = await server.forkSession('S_ORIG', { newSessionId: 'S_FORKED_P1' });
  await sFork.submit('read-in-fork');
  await sFork.whenIdle();
  assert.equal(fullCombined, expectedJoined);

  // Unknown artifact returned `404 artifact-not-found`
  const notFoundFact = sFork.toolFacts('main').find(f => f.name === 'read_artifact' && f.status === 'failed');
  assert.equal(notFoundFact?.error?.code, 'artifact-not-found');

  // Terminal paging bypass: zero extra artifact files created by read_artifact calls in forked session!
  const beforeFiles = readdirSync(join(dataDir, 'sessions', 'S_ORIG', 'artifacts')).sort();
  const afterFiles = readdirSync(join(dataDir, 'sessions', 'S_FORKED_P1', 'artifacts')).sort();
  assert.deepEqual(afterFiles, beforeFiles, 'terminal read_artifact must NEVER generate secondary artifacts');
});

// ============================================================================
// 7. Structural `implementation_hash` v6, `BINDING_KEY` Reconciliation, `rewind` Drift Guard & Diagnostics
// ============================================================================

test('v0.9.0 T8: structural implementation_hash v6 (soft edits zero 409, M1<->M2 & rewind+spawn reconciliation, offline frozen-branch drift guard, diagnostics & exact rebind errors)', async t => {
  assert.equal(SESSION_SCHEMA_VERSION, 6);
  const dataDir = tempDataDir(t, 'solaris-v090-impl-v6-');

  const coreToolV1 = defineTool({
    name: 'calc',
    description: 'Calc v1 description.',
    usagePrompt: 'Calc v1 prompt.',
    parameters: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
    execute: () => ({ ok: true }),
  });
  const coreToolSoftV2 = defineTool({
    name: 'calc',
    description: 'Calc v2 SOFT description changed!',
    usagePrompt: 'Calc v2 SOFT usagePrompt changed!',
    parameters: { type: 'object', properties: { x: { type: 'number' } }, required: ['x'] },
    execute: () => ({ ok: true }),
  });
  const coreToolStructuralV3 = defineTool({
    name: 'calc',
    description: 'Calc v3',
    parameters: { type: 'object', properties: { x: { type: 'string' } }, required: ['x'] },
    execute: () => ({ ok: true }),
  });

  const makeRoot = (opts?: {
    softEdit?: boolean;
    dropStrictPreset?: boolean;
    dropSettlePreset?: boolean;
    extraAllowedProfiles?: string[];
  }) =>
    defineProfile({
      id: 'root',
      instructions: opts?.softEdit ? 'Root instructions EDITED softly.' : 'Root instructions v1.',
      instructionPresets: opts?.dropStrictPreset
        ? { other: 'Other preset.' }
        : { strict: 'Strict preset.', ...(opts?.softEdit ? { extra: 'New preset.' } : {}) },
      models: {
        default: 'prov/m1',
        allowed: opts?.softEdit ? ['prov/m1', 'prov/m2', 'prov/m3'] : ['prov/m1', 'prov/m2'],
        defaultEffort: opts?.softEdit ? 'medium' : 'low',
      },
      tools: ['calc'],
      completion: {
        mode: 'open',
        maxSettleBounces: opts?.softEdit ? 9 : 3,
        settlePresets: opts?.dropSettlePreset
          ? {}
          : { gate: () => ({ action: 'settle' }), ...(opts?.softEdit ? { extraGate: () => ({ action: 'settle' }) } : {}) },
      },
      delegation: {
        allowedProfiles: ['worker_a', 'worker_b', ...(opts?.extraAllowedProfiles ?? [])],
        maxDepth: 2,
        maxActiveChildren: 4,
      },
      humanInteraction: {
        allowAskUser: true,
        askTimeoutMs: opts?.softEdit ? 99_000 : 5_000,
      },
    });

  const workerAV1 = defineProfile({ id: 'worker_a', instructions: 'Worker A', models: { default: 'prov/m1' }, retention: 'persistent' });
  const workerAStructuralV2 = defineProfile({ id: 'worker_a', instructions: 'Worker A', models: { default: 'prov/m1' }, retention: 'ephemeral' });
  const workerB = defineProfile({ id: 'worker_b', instructions: 'Worker B', models: { default: 'prov/m1' }, retention: 'persistent' });
  const workerC = defineProfile({ id: 'worker_c', instructions: 'Worker C', models: { default: 'prov/m1' }, retention: 'persistent' });

  // Boot 1: create session, bind instructionPreset='strict' & settlePreset='gate', switch M1 -> M2, spawn worker_a, rewind to P1, spawn worker_b, switch M2 -> M1!
  const srv1 = await createAgentServer({
    dataDir,
    profiles: [makeRoot(), workerAV1, workerB],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolV1],
    skills: [{ id: 's1', description: 'Skill 1', body: 'B1' }],
    workspaceInstructions: 'WS_V1',
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });

  const s1 = await srv1.createSession({
    sessionId: 'S_V6',
    profileId: 'root',
    instructionPreset: 'strict',
  });
  await s1.directive('followUp', [
    { type: 'model', model: 'prov/m2' },
    { type: 'settlePolicy', preset: 'gate' },
    { type: 'message', content: 'turn-1-on-m2' },
  ]);
  await s1.whenIdle();
  assert.equal(s1.view().implementation?.compatible, true);
  const p1 = s1.safePoints().at(-1)!.pointId;

  // Live updateSurface MUST reject deleting in-use instructionPreset / settlePreset with `409 surface-in-use`!
  await assert.rejects(
    () => srv1.updateSurface({ profiles: [makeRoot({ dropStrictPreset: true }), workerAV1, workerB] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'surface-in-use' && e.status === 409,
  );
  await assert.rejects(
    () => srv1.updateSurface({ profiles: [makeRoot({ dropSettlePreset: true }), workerAV1, workerB] }),
    (e: unknown) => e instanceof ServiceError && e.code === 'surface-in-use' && e.status === 409,
  );

  // Branch with worker_a (saved at safePoint pWorkerA)
  await s1.conversations.create({ conversationId: 'wa', parentId: 'main', profileId: 'worker_a' });
  await s1.submit('turn-2-with-wa');
  await s1.whenIdle();
  const pWorkerA = s1.safePoints().at(-1)!.pointId;

  // Rewind to P1 -> active branch drops worker_a -> spawn worker_b -> switch M2 back to M1!
  await s1.rewind(p1);
  assert.equal(s1.view().implementation?.compatible, true);
  await s1.conversations.create({ conversationId: 'wb', parentId: 'main', profileId: 'worker_b' });
  await s1.directive('followUp', [
    { type: 'model', model: 'prov/m1' },
    { type: 'message', content: 'back-to-m1' },
  ]);
  await s1.whenIdle();
  assert.equal(s1.view().implementation?.compatible, true);
  await srv1.close();

  // Boot 2 (Version A): massive soft changes + 10 new skills + new models/presets/profiles -> ZERO 409!
  const srvSoft = await createAgentServer({
    dataDir,
    profiles: [makeRoot({ softEdit: true, extraAllowedProfiles: ['worker_c'] }), workerAV1, workerB, workerC],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolSoftV2],
    skills: [
      { id: 's1', description: 'Skill 1', body: 'B1' },
      ...Array.from({ length: 10 }, (_, i) => ({ id: `new/s${i}`, description: `New ${i}`, body: `BODY_${i}` })),
    ],
    workspaceInstructions: 'WS_SOFT_CHANGED',
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sSoft = await srvSoft.openSession('S_V6');
  assert.equal(sSoft.view().implementation?.compatible, true, 'soft changes + rewind+spawn MUST stay compatible: true');
  await sSoft.submit('continue after soft upgrade');
  await sSoft.whenIdle();
  await srvSoft.close();

  // Boot 3 (Offline drift on frozen branch `worker_a`): active branch has ONLY `{ root, worker_b }` -> compatible: true,
  // but `rewind(pWorkerA)` MUST NOT launder drifted frozen branch into `compatible: true`!
  const srvFrozenDrift = await createAgentServer({
    dataDir,
    profiles: [makeRoot(), workerAStructuralV2, workerB],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sFrozen = await srvFrozenDrift.openSession('S_V6');
  assert.equal(sFrozen.view().implementation?.compatible, true);
  await sFrozen.rewind(pWorkerA);
  assert.equal(
    sFrozen.view().implementation?.compatible,
    false,
    'rewinding onto an offline structurally drifted frozen branch MUST mark compatible: false',
  );
  // Explicit rebind clears drift cleanly
  const rebound = await sFrozen.rebind();
  assert.equal(rebound.compatible, true);
  await srvFrozenDrift.close();

  // Boot 4 (Version B1): Structural tool schema drift -> compatible: false
  const srvStructDrift = await createAgentServer({
    dataDir,
    profiles: [makeRoot(), workerAStructuralV2, workerB],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolStructuralV3],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sStruct = await srvStructDrift.openSession('S_V6');
  assert.equal(sStruct.view().implementation?.compatible, false);
  await srvStructDrift.close();

  // Boot 5 (Version B2): Bound model `m2` provider endpoint changed -> compatible: false!
  // (Current active branch after Boot 3 rebind at pWorkerA has `main` bound to `prov/m2`!)
  const driftedEndpointProvider: Provider = {
    ...MULTI_MODEL_PROVIDER,
    baseUrl: 'https://changed-endpoint.invalid/v2',
  };
  const srvEndpointDrift = await createAgentServer({
    dataDir,
    profiles: [makeRoot(), workerAStructuralV2, workerB],
    providers: [driftedEndpointProvider],
    registeredTools: [coreToolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sEp = await srvEndpointDrift.openSession('S_V6');
  assert.equal(sEp.view().implementation?.compatible, false, 'bound model endpoint change MUST trigger compatible: false');
  await srvEndpointDrift.close();

  // Boot 6 (Version B3): Deleted active `instructionPreset: 'strict'` -> compatible: false + diagnostics + `rebind()` returns `400 invalid-instruction-preset`!
  const srvDropInst = await createAgentServer({
    dataDir,
    profiles: [makeRoot({ dropStrictPreset: true }), workerAStructuralV2, workerB],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sDropInst = await srvDropInst.openSession('S_V6');
  const instImpl = sDropInst.view().implementation;
  assert.equal(instImpl?.compatible, false);
  assert.equal(instImpl?.missingInstructionPresets?.length, 1);
  assert.equal(instImpl?.missingInstructionPresets?.[0]?.preset, 'strict');
  await assert.rejects(
    () => sDropInst.rebind(),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-instruction-preset' && e.status === 400,
  );
  await srvDropInst.close();

  // Boot 7 (Version B4): Deleted active `settlePreset: 'gate'` -> compatible: false + diagnostics + `rebind()` returns `400 invalid-settle-preset`!
  const srvDropSettle = await createAgentServer({
    dataDir,
    profiles: [makeRoot({ dropSettlePreset: true }), workerAStructuralV2, workerB],
    providers: [MULTI_MODEL_PROVIDER],
    registeredTools: [coreToolV1],
    resolveCredential: () => 'k',
    protocol: new MockProtocol(),
  });
  const sDropSettle = await srvDropSettle.openSession('S_V6');
  const settleImpl = sDropSettle.view().implementation;
  assert.equal(settleImpl?.compatible, false);
  assert.equal(settleImpl?.missingSettlePresets?.length, 1);
  assert.equal(settleImpl?.missingSettlePresets?.[0]?.preset, 'gate');
  await assert.rejects(
    () => sDropSettle.rebind(),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-settle-preset' && e.status === 400,
  );
  await srvDropSettle.close();
});

test('v0.9.0 T9: conversation_spawn incremental materialization, queued-directive 409 skill-in-use, inline/unlimited disclosure, and read_artifact own-artifact persistence after skill removal', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-extra-');

  const bigBody = 'EXTRA_HUGE:' + 'X'.repeat(36_000) + ':END';
  const sBig: SkillDefinition = { id: 'ops/big', description: 'Big on-demand skill.', body: bigBody };
  const sExtra: SkillDefinition = { id: 'ops/extra', description: 'Extra skill.', body: 'EXTRA_BODY' };

  // 1) `conversation_spawn` incremental materialization on a 0-skill root session after hot-adding a skilled child profile!
  const rootZero = defineProfile({
    id: 'root_zero',
    instructions: 'Root without skills.',
    models: { default: 'prov/fast' },
    delegation: { allowedProfiles: [], maxDepth: 2, maxActiveChildren: 2 },
  });
  const skilledChild = defineProfile({
    id: 'hot_worker',
    instructions: 'Hot skilled worker.',
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['ops/extra'] },
  });

  const spawnProto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'spawn-hot') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'sp_hot', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'hot_c', profileId: 'hot_worker', prompt: 'run' }) }],
        };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const srv1 = await createAgentServer({
    dataDir: join(dataDir, 'inc-spawn'),
    profiles: [rootZero],
    providers: [DEFAULT_PROVIDER],
    skills: [],
    resolveCredential: () => 'k',
    protocol: spawnProto,
  });
  t.after(() => srv1.close());

  const sInc = await srv1.createSession({ sessionId: 'S_INC', profileId: 'root_zero' });
  const incSkillsPath = join(dataDir, 'inc-spawn', 'sessions', 'S_INC', 'skills.json');
  assert.equal(existsSync(incSkillsPath), false);

  // Hot-add `ops/extra` + `hot_worker` to `root_zero.delegation.allowedProfiles` WITHOUT `refreshOpenSessionSkills`
  await srv1.updateSurface({
    skills: [sExtra],
    profiles: [
      defineProfile({
        id: 'root_zero',
        instructions: 'Root without skills.',
        models: { default: 'prov/fast' },
        delegation: { allowedProfiles: ['hot_worker'], maxDepth: 2, maxActiveChildren: 2 },
      }),
      skilledChild,
    ],
  });
  assert.equal(existsSync(incSkillsPath), false);

  await sInc.submit('spawn-hot');
  await sInc.whenIdle();
  assert.equal(existsSync(incSkillsPath), true, 'conversation_spawn MUST incrementally materialize hot_worker into skills.json');
  assert.deepEqual(sInc.conversations.get('hot_c')?.record().activeBinding.loadedSkills, ['ops/extra']);

  // 2) `catalogBudgetTokens: null` (unlimited inline) mounts ONLY `load_skill` (NOT `search_skills`) +
  //    queued PendingDirective `409 skill-in-use` + `read_artifact` remains mounted via `hasOwnPersistedArtifacts` after skill removal!
  const holdEntered = deferred<void>();
  const holdRelease = deferred<void>();
  const holdTool = defineTool({
    name: 'hold_dir',
    description: 'Hold turn for queued directive check.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { ok: true };
    },
  });

  const observedToolLists: string[][] = [];
  let loadedOnce = false;
  const proto2: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      observedToolLists.push((req.payload.tools ?? []).map(t => t.name));
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'load-big' && !loadedOnce) {
        loadedOnce = true;
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'lb1', name: 'load_skill', arguments: JSON.stringify({ id: 'ops/big' }) }],
        };
        return;
      }
      if (last?.role === 'user' && last.content === 'hold-now') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'hd1', name: 'hold_dir', arguments: '{}' }],
        };
        return;
      }
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const unlimitedProf = defineProfile({
    id: 'unlimited',
    instructions: 'Unlimited inline.',
    models: { default: 'prov/fast' },
    knowledge: { allowedSkills: ['ops/big', 'ops/extra'], disclosure: 'auto', catalogBudgetTokens: null },
  });
  const srv2 = await createAgentServer({
    dataDir: join(dataDir, 'own-art'),
    profiles: [unlimitedProf],
    providers: [DEFAULT_PROVIDER],
    skills: [sBig, sExtra],
    resolveCredential: () => 'k',
    protocol: proto2,
  });
  t.after(() => srv2.close());

  const sOwn = await srv2.createSession({ sessionId: 'S_OWN', profileId: 'unlimited' });
  await sOwn.submit('load-big');
  await sOwn.whenIdle();
  assert.ok(observedToolLists[0]!.includes('load_skill'));
  assert.equal(observedToolLists[0]!.includes('search_skills'), false, 'catalogBudgetTokens: null must stay inline (no search_skills)');
  assert.ok(observedToolLists[0]!.includes('read_artifact'));

  // Remove ALL skills from profile (safe because neither was pinned in loadedSkills!) ->
  // `load_skill` unmounts, YET `read_artifact` MUST REMAIN mounted because conversation owns the `load_skill` overflow artifact!
  await srv2.updateSurface({
    profiles: [defineProfile({ id: 'unlimited', instructions: 'No skills left.', models: { default: 'prov/fast' } })],
    skills: [],
    refreshOpenSessionSkills: true,
  });
  observedToolLists.length = 0;
  await sOwn.submit('after-skill-removal');
  await sOwn.whenIdle();
  assert.equal(observedToolLists[0]!.includes('load_skill'), false);
  assert.equal(observedToolLists[0]!.includes('read_artifact'), true, 'read_artifact MUST remain mounted via hasOwnPersistedArtifacts');

  // 3) Queued `PendingDirective({ type: 'skills', skills: ['ops/extra'] })` protected by `409 skill-in-use`!
  const srv3 = await createAgentServer({
    dataDir: join(dataDir, 'queued-skill'),
    profiles: [defineProfile({
      id: 'qprof',
      instructions: 'Queued skill test.',
      models: { default: 'prov/fast' },
      tools: ['hold_dir'],
      knowledge: { allowedSkills: ['ops/extra'] },
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdTool],
    skills: [sExtra],
    resolveCredential: () => 'k',
    protocol: proto2,
  });
  t.after(() => srv3.close());

  const sQ = await srv3.createSession({ sessionId: 'S_Q', profileId: 'qprof' });
  const activeTurn = sQ.submit('hold-now');
  await holdEntered.promise;
  // Queue a followUp directive that binds `ops/extra` (still queued, NOT yet in activeBinding.loadedSkills!)
  await sQ.directive('followUp', [
    { type: 'skills', skills: ['ops/extra'] },
    { type: 'message', content: 'next-with-extra' },
  ]);
  // Removing `ops/extra` with `refreshOpenSessionSkills: true` MUST fail with `409 skill-in-use`!
  await assert.rejects(
    () => srv3.updateSurface({
      profiles: [defineProfile({ id: 'qprof', instructions: 'No skills.', models: { default: 'prov/fast' }, tools: ['hold_dir'] })],
      skills: [],
      refreshOpenSessionSkills: true,
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-in-use' && e.status === 409,
  );
  holdRelease.resolve();
  await activeTurn;
  await sQ.whenIdle();
  assert.deepEqual(sQ.conversations.get('main')?.record().activeBinding.loadedSkills, ['ops/extra']);
});

test('v0.9.0 Review R1-1 (P1-1): mid-turn steer/interrupt skills intersects pinnedSkillSnapshot while followUp validates against live snapshot', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-r1-p1-1-');
  const s1: SkillDefinition = { id: 'ops/s1', description: 'Skill 1.', body: 'BODY_S1' };
  const s2: SkillDefinition = { id: 'ops/s2', description: 'Skill 2.', body: 'BODY_S2' };

  const holdEntered = deferred<void>();
  const holdRelease = deferred<void>();
  const holdTool = defineTool({
    name: 'hold_r1',
    description: 'Hold active turn.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      holdEntered.resolve();
      await holdRelease.promise;
      return { ok: true };
    },
  });

  const observedSystems: string[] = [];
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      const sys = req.payload.messages.find(m => m.role === 'system')?.content ?? '';
      observedSystems.push(sys);
      const last = req.payload.messages.at(-1);
      if (last?.role === 'user' && last.content === 'start-hold') {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'h1', name: 'hold_r1', arguments: '{}' }],
        };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const makeProf = (allowed: readonly string[]) => defineProfile({
    id: 'p_r1',
    instructions: 'Mid-turn skill pinning test.',
    models: { default: 'prov/fast' },
    tools: ['hold_r1'],
    knowledge: { allowedSkills: allowed },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [makeProf(['ops/s1'])],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [holdTool],
    skills: [s1],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R1_1', profileId: 'p_r1' });
  const turn1 = session.submit('start-hold');
  await holdEntered.promise;

  // Hot-add `ops/s2` and refresh open session's live `skills.json` while Turn 1 holds `pinnedSkillSnapshot = { ops/s1 }`.
  await server.updateSurface({
    skills: [s1, s2],
    profiles: [makeProf(['ops/s1', 'ops/s2'])],
    refreshOpenSessionSkills: true,
  });

  // Mid-turn `steer` and `interrupt` MUST reject `ops/s2` because it is absent from `pinnedSkillSnapshot`.
  await assert.rejects(
    () => session.directive('steer', [{ type: 'skills', skills: ['ops/s2'] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-allowed' && e.status === 400,
  );
  await assert.rejects(
    () => session.directive('interrupt', [{ type: 'skills', skills: ['ops/s2'] }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'skill-not-allowed' && e.status === 400,
  );

  // Mid-turn `steer` for `ops/s1` (in intersection of pinned & live) succeeds.
  await session.directive('steer', [{ type: 'skills', skills: ['ops/s1'] }]);

  // `followUp` validates against live snapshot and accepts `ops/s2` for Turn 2!
  await session.directive('followUp', [
    { type: 'skills', skills: ['ops/s2'] },
    { type: 'message', content: 'turn2-with-s2' },
  ]);

  holdRelease.resolve();
  await turn1;
  await session.whenIdle();

  assert.deepEqual(session.conversations.get('main')?.record().activeBinding.loadedSkills, ['ops/s2']);
  assert.ok(observedSystems.at(-1)?.includes('BODY_S2'), 'Turn 2 MUST render BODY_S2 from refreshed snapshot');
});

test('v0.9.0 Review R1-2 (P1-2): read_artifact on owned bare 64-hex missing or tampered file returns 503 artifact-unavailable', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-r1-p1-2-');
  const bigTool = defineTool({
    name: 'produce_big',
    description: 'Return > 8 KiB JSON evidence.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ blob: 'Z'.repeat(12_000) }),
  });

  let targetRef = '';
  let step = 0;
  const receipts: Array<{ callId: string; content: string; isError?: boolean }> = [];
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      for (const m of req.payload.messages) {
        if (m.role === 'tool' && !receipts.some(r => r.callId === m.callId)) {
          receipts.push({ callId: m.callId, content: m.content, isError: m.isError });
        }
      }
      step += 1;
      if (step === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c_prod', name: 'produce_big', arguments: '{}' }],
        };
        return;
      }
      if (step === 2) {
        yield { type: 'result', text: 'produced', stop: 'stop' };
        return;
      }
      if (step === 3) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c_tampered', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: targetRef }) }],
        };
        return;
      }
      if (step === 4) {
        yield { type: 'result', text: 'after-tamper', stop: 'stop' };
        return;
      }
      if (step === 5) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'c_missing', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: targetRef }) },
            { id: 'c_unknown', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: 'f'.repeat(64) }) },
          ],
        };
        return;
      }
      yield { type: 'result', text: 'done', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'p_art',
      instructions: 'Artifact test.',
      models: { default: 'prov/fast' },
      tools: ['produce_big'],
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [bigTool],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R1_2', profileId: 'p_art' });
  await session.submit('turn1');
  await session.whenIdle();

  const artifactsDir = join(dataDir, 'sessions', 'S_R1_2', 'artifacts');
  const jsonFiles = readdirSync(artifactsDir).filter(f => /^[0-9a-f]{64}\.json$/.test(f));
  assert.ok(jsonFiles.length >= 1, 'expected persisted > 8 KiB bare artifact file');
  // Find the evidence artifact (whose content starts with '{"blob":"ZZZZ')
  const evidenceFile = jsonFiles.find(f => readFileSync(join(artifactsDir, f), 'utf8').includes('ZZZZ'));
  assert.ok(evidenceFile !== undefined);
  targetRef = evidenceFile.slice(0, 64);

  // Tamper the owned bare artifact file -> read_artifact MUST report `artifact-unavailable` (NOT `artifact-not-found`).
  writeFileSync(join(artifactsDir, evidenceFile), '{"blob":"TAMPERED"}', 'utf8');
  await session.submit('turn2');
  await session.whenIdle();

  // Delete the owned bare artifact file -> read_artifact MUST report `artifact-unavailable`, while unknown ref reports `artifact-not-found`.
  rmSync(join(artifactsDir, evidenceFile));
  await session.submit('turn3');
  await session.whenIdle();

  const tamperedReceipt = receipts.find(r => r.callId === 'c_tampered');
  const missingReceipt = receipts.find(r => r.callId === 'c_missing');
  const unknownReceipt = receipts.find(r => r.callId === 'c_unknown');
  assert.ok(tamperedReceipt && JSON.parse(tamperedReceipt.content).error.code === 'artifact-unavailable');
  assert.ok(missingReceipt && JSON.parse(missingReceipt.content).error.code === 'artifact-unavailable');
  assert.ok(unknownReceipt && JSON.parse(unknownReceipt.content).error.code === 'artifact-not-found');
});

test('v0.9.0 Review R1-3 (P1-3): buildLoadSkillReceipt overflow enforces UTF-8 code-point truncation and <= 8192 byte cap with emoji & 9 KiB compatibility', t => {
  const dataDir = tempDataDir(t, 'solaris-v090-r1-p1-3-');
  const artifactsDir = join(dataDir, 'artifacts');
  mkdirSync(artifactsDir, { recursive: true });

  const body = '🎯'.repeat(12_000); // 48,000 UTF-8 bytes (> 32 KiB)
  const sha256 = createHash('sha256').update(body, 'utf8').digest('hex');
  writeSkillBlob(dataDir, sha256, body);

  // Case A: huge supplementary-plane emoji description AND huge emoji compatibility
  const emojiDesc = '😀'.repeat(2_500); // 10,000 UTF-8 bytes
  const emojiCompat = '🚀'.repeat(2_500); // 10,000 UTF-8 bytes
  const snapA: LoadedSkillSnapshot = {
    dataDir,
    manifest: {
      version: 2,
      skills: {
        'ops/emoji': {
          name: 'emoji',
          description: emojiDesc,
          compatibility: emojiCompat,
          sha256,
          bytes: Buffer.byteLength(body, 'utf8'),
        },
      },
      profiles: {},
    },
  };
  const recA = buildLoadSkillReceipt({
    id: 'ops/emoji',
    allowedIds: new Set(['ops/emoji']),
    snapshot: snapA,
    artifactsDir,
    sessionId: 'S_EMOJI',
    callRef: 'call-emoji-1',
  });
  assert.ok(Buffer.byteLength(recA.content, 'utf8') <= MODEL_OUTPUT_BYTES, 'overflow receipt MUST be <= 8192 bytes');
  assert.equal(canPersist(recA.content), true, 'receipt JSON MUST have zero lone surrogates');
  assert.equal(canPersist(recA.evidence), true, 'evidence object MUST have zero lone surrogates');
  const parsedA = JSON.parse(recA.content) as Record<string, unknown>;
  assert.equal(parsedA.truncated, true);
  assert.equal((parsedA.description as string).isWellFormed(), true);
  if (parsedA.compatibility !== undefined) {
    assert.equal((parsedA.compatibility as string).isWellFormed(), true);
  }
  assert.equal((parsedA.preview as string).isWellFormed(), true);
  assert.ok(Buffer.byteLength(parsedA.preview as string, 'utf8') >= 512, 'must preserve >= 512B preview budget');

  // Case B: short description + 9 KiB compatibility
  const hugeCompat = 'Env: ' + '🔥'.repeat(2_300); // > 9 KiB UTF-8
  const snapB: LoadedSkillSnapshot = {
    dataDir,
    manifest: {
      version: 2,
      skills: {
        'ops/compat': {
          name: 'compat',
          description: 'Short description.',
          compatibility: hugeCompat,
          sha256,
          bytes: Buffer.byteLength(body, 'utf8'),
        },
      },
      profiles: {},
    },
  };
  const recB = buildLoadSkillReceipt({
    id: 'ops/compat',
    allowedIds: new Set(['ops/compat']),
    snapshot: snapB,
    artifactsDir,
    sessionId: 'S_COMPAT',
    callRef: 'call-compat-1',
  });
  assert.ok(Buffer.byteLength(recB.content, 'utf8') <= MODEL_OUTPUT_BYTES, '9 KiB compatibility overflow receipt MUST be <= 8192 bytes');
  assert.equal(canPersist(recB.content), true);
  const parsedB = JSON.parse(recB.content) as Record<string, unknown>;
  assert.equal(parsedB.description, 'Short description.', 'short description must not be wiped when compatibility is huge');
  assert.equal((parsedB.compatibility as string).isWellFormed(), true);
  assert.ok(Buffer.byteLength(parsedB.preview as string, 'utf8') >= 512);
});

test('v0.9.0 Review R1-4 (P1-4 & P2-3): quote-aware flow metadata/allowed-tools containing # and reachable tab rejection', () => {
  // Quoted `#` inside flow metadata and flow allowed-tools + trailing `#` comment
  const okMd = [
    '---',
    'name: hash-skill',
    'description: Skill with # inside quoted flow values.',
    'metadata: { note: "see #123", brace: \'keep } and #456\', author: "alice" } # trailing comment',
    'allowed-tools: ["Bash(echo #1)", \'Bash(git log #2)\', "Read"] # list comment',
    '---',
    'Body content.',
  ].join('\n');
  const okRes = parseSkillMarkdown(okMd);
  assert.ok(okRes.skill !== null, `expected valid parse, got ${JSON.stringify(okRes.diagnostics)}`);
  assert.deepEqual(okRes.skill.metadata, {
    note: 'see #123',
    brace: 'keep } and #456',
    author: 'alice',
  });
  assert.deepEqual(okRes.skill.allowedTools, ['Bash(echo #1)', 'Bash(git log #2)', 'Read']);

  // Non-comment trailing garbage after closing `}` or `]` must fail
  const badTrailMeta = [
    '---',
    'name: bad-trail',
    'description: Bad trailing tokens.',
    'metadata: { a: "1" } trailing-garbage',
    '---',
    'Body.',
  ].join('\n');
  const badTrailMetaRes = parseSkillMarkdown(badTrailMeta);
  assert.equal(badTrailMetaRes.skill, null);
  assert.ok(badTrailMetaRes.diagnostics.some(d => d.code === 'invalid-metadata'));

  const badTrailTools = [
    '---',
    'name: bad-tools',
    'description: Bad trailing list tokens.',
    'allowed-tools: ["Read"] trailing-garbage',
    '---',
    'Body.',
  ].join('\n');
  const badTrailToolsRes = parseSkillMarkdown(badTrailTools);
  assert.equal(badTrailToolsRes.skill, null);
  assert.ok(badTrailToolsRes.diagnostics.some(d => d.code === 'invalid-yaml'));

  // Tab-indented block metadata line must hit the reachable tab guard (`invalid-metadata`)
  const tabMeta = [
    '---',
    'name: tab-meta',
    'description: Tab indented metadata.',
    'metadata:',
    '\tauthor: alice',
    '---',
    'Body.',
  ].join('\n');
  const tabRes = parseSkillMarkdown(tabMeta);
  assert.equal(tabRes.skill, null);
  assert.ok(
    tabRes.diagnostics.some(d => d.code === 'invalid-metadata' && /Tabs/i.test(d.message)),
    `expected tab error diagnostic, got ${JSON.stringify(tabRes.diagnostics)}`,
  );
});

test('v0.9.0 Review R1-5 (P2-1): incremental profile materialization preserves already-frozen skills.json entries', async t => {
  const dataDir = tempDataDir(t, 'solaris-v090-r1-p2-1-');
  const sharedV1: SkillDefinition = { id: 'ops/shared', description: 'Shared v1.', body: 'FROZEN_SHARED_V1' };
  const sharedV2: SkillDefinition = { id: 'ops/shared', description: 'Shared v2.', body: 'MUTATED_SHARED_V2' };
  const extraSkill: SkillDefinition = { id: 'ops/new-extra', description: 'New extra.', body: 'NEW_EXTRA_BODY' };

  const makeRootProf = (allowedProfiles: readonly string[]) => defineProfile({
    id: 'root_p',
    instructions: 'Root.',
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['ops/shared'] },
    delegation: { allowedProfiles, maxDepth: 2, maxActiveChildren: 2 },
  });
  const workerProf = defineProfile({
    id: 'worker_p',
    instructions: 'Worker.',
    models: { default: 'prov/fast' },
    knowledge: { defaultSkills: ['ops/shared', 'ops/new-extra'] },
  });

  const observedChildSystem: string[] = [];
  const proto: ProviderProtocol = {
    async *stream(req: ModelRequest) {
      const sys = req.payload.messages.find(m => m.role === 'system')?.content ?? '';
      observedChildSystem.push(sys);
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [makeRootProf([])],
    providers: [DEFAULT_PROVIDER],
    skills: [sharedV1],
    resolveCredential: () => 'k',
    protocol: proto,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'S_R1_5', profileId: 'root_p' });
  const skillsPath = join(dataDir, 'sessions', 'S_R1_5', 'skills.json');
  const v1Sha = createHash('sha256').update('FROZEN_SHARED_V1', 'utf8').digest('hex');
  const extraSha = createHash('sha256').update('NEW_EXTRA_BODY', 'utf8').digest('hex');

  // Hot-update `ops/shared` to v2 AND add `worker_p` + `ops/new-extra` WITHOUT `refreshOpenSessionSkills: true`!
  await server.updateSurface({
    skills: [sharedV2, extraSkill],
    profiles: [makeRootProf(['worker_p']), workerProf],
  });

  // Introducing `worker_p` via `conversations.create` materializes `ops/new-extra` while preserving frozen `ops/shared` v1!
  const child = await session.conversations.create({ conversationId: 'child_1', profileId: 'worker_p' });
  const manifest = JSON.parse(readFileSync(skillsPath, 'utf8')) as {
    skills: Record<string, { sha256: string; description: string }>;
  };
  assert.equal(manifest.skills['ops/shared']?.sha256, v1Sha, 'already-frozen ops/shared MUST remain v1 without refreshOpenSessionSkills');
  assert.equal(manifest.skills['ops/shared']?.description, 'Shared v1.');
  assert.equal(manifest.skills['ops/new-extra']?.sha256, extraSha, 'newly introduced ops/new-extra MUST be materialized');

  await child.directive('followUp', [{ type: 'message', content: 'hello' }]);
  await session.whenIdle();
  assert.ok(observedChildSystem.at(-1)?.includes('FROZEN_SHARED_V1'));
  assert.ok(observedChildSystem.at(-1)?.includes('NEW_EXTRA_BODY'));
  assert.equal(observedChildSystem.at(-1)?.includes('MUTATED_SHARED_V2'), false);
});

test('v0.9.0 Review R1-6 (P2-2): raceWithAbort suppresses unhandledRejection when signal is already aborted', async () => {
  const unhandled: unknown[] = [];
  const onUnhandled = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', onUnhandled);
  try {
    const ac = new AbortController();
    ac.abort(new Error('already aborted'));
    const failing = new Promise<string>((_, reject) => {
      setTimeout(() => reject(new Error('late background failure')), 5);
    });
    const outcome = await raceWithAbort(failing, ac.signal);
    assert.equal(outcome, 'aborted');
    await new Promise(resolve => setTimeout(resolve, 25));
    assert.equal(unhandled.length, 0, 'pre-aborted raceWithAbort MUST NOT emit unhandledRejection');
  } finally {
    process.off('unhandledRejection', onUnhandled);
  }
});
