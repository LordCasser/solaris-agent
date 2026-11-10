import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { cp, mkdir, mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const root = fileURLToPath(new URL('../', import.meta.url));
const consumer = await mkdtemp(join(tmpdir(), 'solaris-macro-consumer-'));
try {
  for (const file of ['package.json', 'package-lock.json', 'vendor', 'third_party', 'dist/src/macro']) {
    await cp(join(root, file), join(consumer, file), { recursive: true });
  }
  await mkdir(join(consumer, 'dist/test'), { recursive: true });
  const tests = (await readdir(join(root, 'dist/test'))).filter(file => /^macro-.*\.test\.js$/.test(file));
  assert.ok(tests.length > 0, 'Build the financial tests first');
  for (const file of tests) await cp(join(root, 'dist/test', file), join(consumer, 'dist/test', file));

  const env = { ...process.env };
  delete env.NODE_PATH;
  await execute('npm', ['ci', '--omit=dev', '--ignore-scripts', '--no-audit', '--no-fund'], { cwd: consumer, env });
  const result = await execute(process.execPath, ['--test', ...tests.map(file => `dist/test/${file}`)], { cwd: consumer, env });
  process.stdout.write(result.stdout);
  process.stderr.write(result.stderr);

  await execute(process.execPath, ['--input-type=module', '-e', `
    import assert from 'node:assert/strict';
    import { existsSync, realpathSync } from 'node:fs';
    import { appendFile } from 'node:fs/promises';
    import { join } from 'node:path';
    import { fileURLToPath } from 'node:url';
    import { macroImplementationHash } from './dist/src/macro/service.js';
    assert.equal(existsSync('dist/src/core.js'), false);
    const sdk = fileURLToPath(new URL('./', import.meta.resolve('solaris-agent')));
    assert.ok(realpathSync(sdk).startsWith(join(process.cwd(), 'node_modules/solaris-agent/')));
    const before = await macroImplementationHash();
    await appendFile(join(sdk, 'index.js'), '\\n// isolated consumer hash probe\\n');
    assert.notEqual(await macroImplementationHash(), before);
  `], { cwd: consumer, env });
  console.log('Financial consumer passed with production dependencies and no repository SDK source; installed SDK bytes affect implementationHash.');
} catch (error) {
  process.stderr.write(error.stdout ?? '');
  process.stderr.write(error.stderr ?? '');
  throw error;
} finally {
  await rm(consumer, { recursive: true, force: true });
}
