#!/usr/bin/env node
/** Package-boundary check: consume the real tarball from outside the source tree.

    `npm pack` writes `solaris-agent-<version>.tgz` into a temporary directory
    (its `prepack` hook builds `dist/` first), the published file list is read
    back from the archive bytes, and a throwaway consumer installs that tarball
    with `npm install`. The ESM consumer and the `tsc --noEmit --strict`
    consumer file both import only the bare `solaris-agent` specifier, so a
    stale `dist/`, a missing runtime asset or an unpublished file fails here
    instead of at a downstream install. Every assertion exits non-zero with
    its own message; success prints exactly one result line. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';

const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');

/** Files npm may publish besides the compiled tree. */
const ALLOWED_FILES = new Set(['package/package.json', 'package/README.md', 'package/LICENSE']);
/** Every published entry has to sit under one of these prefixes. */
const ALLOWED_PREFIXES = ['package/dist/src/'];
/** Source, test and specification trees never cross the package boundary. */
const FORBIDDEN_PREFIXES = ['package/src/', 'package/test/', 'package/openspec/'];

/** The ESM consumer: public entry only, injected protocol, no network. */
const CONSUMER_ESM = `/** Installed-package consumer: imports nothing but the bare package specifier. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createAgentServer, defineGenerationChannel } from 'solaris-agent';

const installed = new URL('./node_modules/solaris-agent/', import.meta.url).href;
assert.ok(import.meta.resolve('solaris-agent').startsWith(installed), 'solaris-agent must resolve from the consumer install');

const dataDir = process.argv[2];
assert.ok(typeof dataDir === 'string' && dataDir !== '', 'usage: node consumer.mjs <dataDir>');

const channel = defineGenerationChannel({
  name: 'gen',
  version: '1',
  model: 'prov/text',
  instructions: 'Answer briefly.',
  sampling: { maxOutputTokens: 256 },
  readOutput: text => ({ text }),
});

const providers = [{
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
}];

/** Injected double: counts dispatches and never opens a socket. */
class FakeProtocol {
  calls = 0;
  async *stream(_request) {
    this.calls += 1;
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

function assemble(protocol) {
  return createAgentServer({
    dataDir,
    channels: [channel],
    providers,
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  });
}

const principal = { namespace: 'consumer', id: 'alice' };
const sessionId = randomUUID();

const first = new FakeProtocol();
const server = assemble(first);
const session = server.createSession({ channel: 'gen', sessionId, principal });
const submission = await session.submit('r1', 'hello');
assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'answer' } }, 'first submit must complete');
await server.close();
assert.equal(first.calls, 1, 'the first submit must call the model exactly once');

const replay = new FakeProtocol();
const reopened = assemble(replay);
const cold = reopened.openSession({ channel: 'gen', sessionId, principal });
const repeated = await cold.submit('r1', 'hello');
assert.deepEqual(await repeated.wait(), { status: 'completed', output: { text: 'answer' } }, 'reopened submit must return the original result');
await reopened.close();
assert.equal(replay.calls, 0, 'a reopened session must replay the saved result without calling the model');

console.log(JSON.stringify({ firstCalls: first.calls, replayCalls: replay.calls }));
`;

/** The type-only consumer: one bare import, every required name exercised. */
const CONSUMER_TS = `/** Strict consumer of the published declarations: only 'solaris-agent' is imported. */
import { createAgentServer, defineGenerationChannel } from 'solaris-agent';
import type { AgentServerHandle, SessionHandle, SubmissionHandle } from 'solaris-agent';

/** Assembly options exactly as the package root types them for createAgentServer. */
type ServerOptions = Parameters<typeof createAgentServer>[0];

/** Injected double, structurally checked against the package's protocol type. */
class FakeProtocol {
  calls = 0;
  async *stream(_request: unknown, _signal: AbortSignal): AsyncGenerator<{ type: 'result'; text: string; stop: 'stop' }> {
    this.calls += 1;
    yield { type: 'result', text: 'answer', stop: 'stop' };
  }
}

const channel = defineGenerationChannel({
  name: 'gen',
  version: '1',
  model: 'prov/text',
  instructions: 'Answer briefly.',
  sampling: { maxOutputTokens: 256 },
  readOutput: (text: string) => ({ text }),
});

const options: ServerOptions = {
  dataDir: '/tmp/solaris-agent-consumer',
  channels: [channel],
  providers: [{
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
  }],
  authorize: () => true,
  resolveCredential: () => 'secret',
  protocol: new FakeProtocol(),
};

export const server: AgentServerHandle = createAgentServer(options);
export const session: SessionHandle = server.createSession({
  channel: 'gen',
  sessionId: '5f0f8f1c-2b7a-4d59-9a4e-3c1d2e7b8a90',
  principal: { namespace: 'consumer', id: 'alice' },
});

export async function run(): Promise<string> {
  const submission: SubmissionHandle = await session.submit('r1', 'hello');
  const result = await submission.wait();
  return result.status === 'completed' ? JSON.stringify(result.output) : result.status;
}
`;

/** Report one command failure with the tail of both pipes. */
function run(command, args, options) {
  const result = spawnSync(command, args, {
    cwd: options.cwd,
    encoding: 'utf8',
    env: process.env,
    maxBuffer: 64 * 1024 * 1024,
    timeout: options.timeout ?? 600_000,
  });
  assert.equal(result.error, undefined, `${command} ${args.join(' ')} failed to start: ${result.error?.message}`);
  if (result.status !== 0) {
    const tail = value => (value ?? '').trim().split('\n').slice(-40).join('\n');
    throw new Error(`${command} ${args.join(' ')} exited ${String(result.status)}\n--- stdout ---\n${tail(result.stdout)}\n--- stderr ---\n${tail(result.stderr)}`);
  }
  return result.stdout ?? '';
}

/** Read one NUL-terminated header field. */
function field(header, start, length) {
  const slice = header.subarray(start, start + length);
  const end = slice.indexOf(0);
  return slice.subarray(0, end < 0 ? slice.length : end).toString('utf8');
}

/** The `path=` record of a pax extended header, if it carries one. */
function paxPath(body) {
  for (const record of body.toString('utf8').split('\n')) {
    const space = record.indexOf(' ');
    if (space < 0) continue;
    const pair = record.slice(space + 1);
    const equals = pair.indexOf('=');
    if (equals > 0 && pair.slice(0, equals) === 'path') return pair.slice(equals + 1);
  }
  return undefined;
}

/** Enumerate regular files in a `.tgz` by reading its 512-byte headers. */
function tarEntries(tarball) {
  const archive = gunzipSync(readFileSync(tarball));
  const entries = [];
  let pending;
  for (let offset = 0; offset + 512 <= archive.length;) {
    const at = offset;
    const header = archive.subarray(offset, offset + 512);
    if (field(header, 0, 100) === '') break;
    const size = Number.parseInt(field(header, 124, 12).trim() || '0', 8);
    assert.ok(Number.isSafeInteger(size) && size >= 0, `unreadable tar header at byte ${String(at)}`);
    const type = String.fromCharCode(header[156]);
    const body = archive.subarray(offset + 512, offset + 512 + size);
    offset += 512 + Math.ceil(size / 512) * 512;
    if (type === 'x' || type === 'X') {
      pending = paxPath(body);
      continue;
    }
    if (type === 'L') {
      pending = body.toString('utf8').replace(/\0+$/u, '');
      continue;
    }
    if (type !== '0' && type !== '\0' && type !== '7') continue;
    const prefix = field(header, 345, 155);
    const name = field(header, 0, 100);
    entries.push({ path: pending ?? (prefix === '' ? name : `${prefix}/${name}`), size });
    pending = undefined;
  }
  return entries;
}

/** Every string leaf of the `exports` field, as a path inside the archive. */
function exportTargets(exportsField) {
  const targets = [];
  const walk = value => {
    if (typeof value === 'string') targets.push(value);
    else if (value !== null && typeof value === 'object') Object.values(value).forEach(walk);
  };
  walk(exportsField);
  return targets.map(target => `package/${target.replace(/^\.\//u, '')}`);
}

/** Resolve the repository toolchain without crossing the package boundary.

    The type check runs on the monorepo's installed `typescript` and
    `@types/node` — the versions `package.json` declares as devDependencies —
    so the check needs no registry access and never borrows the package's own
    source types. */
function toolchain(devDependencies) {
  const tsc = join(packageDir, 'node_modules', 'typescript', 'bin', 'tsc');
  assert.ok(existsSync(tsc), `typescript is not installed at ${tsc}; run npm ci in typescript/ first`);
  const version = JSON.parse(readFileSync(join(packageDir, 'node_modules', 'typescript', 'package.json'), 'utf8')).version;
  const declaredTypeScript = devDependencies.typescript;
  const major = /(\d+)/u.exec(declaredTypeScript ?? '')?.[1];
  assert.ok(major === undefined || version.split('.')[0] === major, `typescript ${version} does not satisfy the declared ${String(declaredTypeScript)}; run npm ci in typescript/ first`);

  const typesDir = join(packageDir, 'node_modules', '@types');
  const nodeTypes = join(typesDir, 'node', 'package.json');
  assert.ok(existsSync(nodeTypes), `@types/node is not installed at ${join(typesDir, 'node')}; run npm ci in typescript/ first`);
  const nodeVersion = JSON.parse(readFileSync(nodeTypes, 'utf8')).version;
  const declaredNode = devDependencies['@types/node'];
  if (declaredNode !== undefined && /^\d+\.\d+\.\d+$/u.test(declaredNode)) {
    assert.equal(nodeVersion, declaredNode, `@types/node ${nodeVersion} does not match the declared ${declaredNode}; run npm ci in typescript/ first`);
  }
  return { tsc, typesDir, version };
}

/** One line with the evidence this check exists to produce. */
function report(filename, manifest, entryCount, tarballSize, evidence) {
  const kib = (tarballSize / 1024).toFixed(1);
  return `${filename} (${manifest.name}@${manifest.version}, ${String(entryCount)} entries, ${kib} KiB, LICENSE included): `
    + `ESM consumer completed in ${String(evidence.firstCalls)} model call, replay ${String(evidence.replayCalls)}, `
    + `tsc ${evidence.tsc} --noEmit --strict ok against ${evidence.resolved}`;
}

async function main() {
  const manifest = JSON.parse(readFileSync(join(packageDir, 'package.json'), 'utf8'));
  const work = mkdtempSync(join(tmpdir(), 'solaris-agent-package-'));
  try {
    const packDir = join(work, 'pack');
    const consumerDir = join(work, 'consumer');
    const dataDir = join(work, 'data');
    mkdirSync(packDir);
    mkdirSync(consumerDir);
    mkdirSync(dataDir);

    // Pack the real artifact. `prepack` builds dist/, so the tarball carries
    // whatever the current sources produce rather than a leftover tree.
    const packed = packJson(run('npm', ['pack', '--json', '--pack-destination', packDir], { cwd: packageDir, timeout: 600_000 }));
    assert.equal(packed.filename, `solaris-agent-${manifest.version}.tgz`, `npm pack must produce solaris-agent-${manifest.version}.tgz, got ${String(packed.filename)}`);
    assert.equal(packed.name, manifest.name, 'the packed name must match package.json');
    assert.equal(packed.version, manifest.version, 'the packed version must match package.json');
    const tarball = join(packDir, packed.filename);
    assert.ok(existsSync(tarball), `npm pack reported ${packed.filename} but it is not in ${packDir}`);

    // Read the archive itself instead of trusting the packer's own summary.
    const entries = tarEntries(tarball);
    const paths = entries.map(entry => entry.path);
    for (const forbidden of FORBIDDEN_PREFIXES) {
      const leaked = paths.filter(path => path.startsWith(forbidden));
      assert.ok(leaked.length === 0, `tarball must not contain ${forbidden}: ${leaked.slice(0, 5).join(', ')}`);
    }
    const unexpected = paths.filter(path => !ALLOWED_FILES.has(path) && !ALLOWED_PREFIXES.some(prefix => path.startsWith(prefix)));
    assert.ok(unexpected.length === 0, `tarball contains entries outside dist/src, package.json, README.md and LICENSE: ${unexpected.slice(0, 5).join(', ')}`);
    for (const required of ALLOWED_FILES) {
      assert.ok(paths.includes(required), `tarball must contain ${required}`);
    }
    for (const target of exportTargets(manifest.exports)) {
      assert.ok(paths.includes(target), `package.json exports points at ${target}, which the tarball does not contain`);
    }
    assert.ok(paths.some(path => path.startsWith('package/dist/src/core/prompts/')), 'tarball must carry the runtime prompt assets under dist/src/core/prompts');

    // Install that tarball in a throwaway consumer outside the source tree.
    writeFileSync(join(consumerDir, 'package.json'), `${JSON.stringify({ name: 'solaris-agent-consumer', version: '0.0.0', private: true, type: 'module' }, null, 2)}\n`);
    run('npm', ['install', tarball, '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: consumerDir });
    const installedDir = join(consumerDir, 'node_modules', 'solaris-agent');
    assert.ok(existsSync(join(installedDir, 'package.json')), 'npm install must place solaris-agent in the consumer node_modules');
    const installed = JSON.parse(readFileSync(join(installedDir, 'package.json'), 'utf8'));
    assert.equal(installed.version, manifest.version, 'the installed package version must match package.json');
    assert.ok(existsSync(join(installedDir, 'LICENSE')), 'the installed package must carry LICENSE');
    assert.ok(!existsSync(join(installedDir, 'src')), 'the installed package must not carry src/');

    // Drive the public entry from the installed location.
    writeFileSync(join(consumerDir, 'consumer.mjs'), CONSUMER_ESM);
    const output = run(process.execPath, ['consumer.mjs', dataDir], { cwd: consumerDir });
    const evidence = JSON.parse(output.trim().split('\n').at(-1));
    assert.deepEqual(evidence, { firstCalls: 1, replayCalls: 0 }, 'consumer evidence must report one model call and a replay without a second call');

    // Compile a consumer file against the installed declarations only.
    const { tsc, typesDir, version } = toolchain(manifest.devDependencies ?? {});
    writeFileSync(join(consumerDir, 'consumer-types.ts'), CONSUMER_TS);
    writeFileSync(join(consumerDir, 'tsconfig.json'), `${JSON.stringify({
      compilerOptions: {
        target: 'ES2022',
        lib: ['ES2022'],
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        strict: true,
        noEmit: true,
        types: ['node'],
        typeRoots: [typesDir],
      },
      files: ['consumer-types.ts'],
    }, null, 2)}\n`);
    const diagnostics = run(process.execPath, [tsc, '--project', 'tsconfig.json', '--noEmit', '--strict', '--traceResolution'], { cwd: consumerDir });
    const resolved = /Module name 'solaris-agent' was successfully resolved to '([^']+)'/u.exec(diagnostics)?.[1];
    // tsc reports real paths: on macOS the temporary directory resolves through /private.
    const installedRoot = realpathSync(installedDir);
    assert.ok(resolved !== undefined, 'tsc must resolve solaris-agent from the consumer install: no resolution record in --traceResolution output');
    assert.ok(resolved.startsWith(installedRoot), `tsc resolved solaris-agent to ${resolved}, outside ${installedRoot}`);
    assert.ok(resolved.endsWith(join('dist', 'src', 'index.d.ts')), `tsc must consume the published declarations, resolved ${resolved}`);
    assert.ok(!diagnostics.includes(`${join(packageDir, 'src')}`), 'tsc must not read the repository sources');

    const tarballSize = statSync(tarball).size;
    console.log(report(packed.filename, manifest, entries.length, tarballSize, { ...evidence, tsc: `typescript ${version}`, resolved: 'dist/src/index.d.ts' }));
  } finally {
    rmSync(work, { recursive: true, force: true });
  }
}

/** The single pack record, found after any lifecycle output npm echoed first. */
function packJson(stdout) {
  const text = stdout.trim();
  for (let index = text.lastIndexOf('['); index >= 0; index = text.lastIndexOf('[', index - 1)) {
    let parsed;
    try {
      parsed = JSON.parse(text.slice(index).trim());
    } catch {
      // keep scanning: the array starts earlier than this bracket
      continue;
    }
    if (!Array.isArray(parsed)) continue;
    assert.equal(parsed.length, 1, `npm pack --json must report exactly one package, got ${String(parsed.length)}`);
    return parsed[0];
  }
  throw new Error(`npm pack --json printed no JSON array:\n${text.split('\n').slice(-20).join('\n')}`);
}

main().catch(error => {
  console.error(`check-package: ${error instanceof Error ? error.message : String(error)}`);
  process.exitCode = 1;
});
