/** Missing packaged prompt assets fail closed; restoring the file works again.

    The runtime reads `dist/src/core/prompts` through `import.meta.dirname`.
    This test copies that tree and renames files only in the copy, so a
    parallel run is not sharing the live assets. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, mkdtempSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { pathToFileURL } from 'node:url';

import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';

type MessagesModule = {
  loadFence: () => string;
  buildGenerationMessages: (instructions: string, content: string) => { role: string; content: string }[];
};

type CompactionModule = {
  summaryInstructions: () => string;
  summaryInput: (
    original: readonly unknown[],
    conversationId: string,
    span: { historyId: string; from: number; to: number },
  ) => { messages: { role: string; content: string }[] };
};

type JournalLine = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

type Drive = {
  wait: { status: string; code?: string; output?: unknown };
  calls: number;
  system: string | null;
  user: string | null;
  journal: JournalLine[];
};

const PROVIDER = {
  id: 'prov',
  type: 'chat-completions' as const,
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer' as const, credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
};

const SPAN = { historyId: 'conv', from: 0, to: 1 };

/** `ENOENT` from the asset reader, not a service code and not an empty string. */
function assertMissing(error: unknown): boolean {
  assert.ok(error instanceof Error);
  assert.equal((error as NodeJS.ErrnoException).code, 'ENOENT');
  assert.equal((error as NodeJS.ErrnoException).syscall, 'open');
  assert.equal(error.name, 'Error');
  return true;
}

test('missing fence and summary assets fail closed and work again once restored', async (t: TestContext) => {
  const root = mkdtempSync(join(tmpdir(), 'solaris-prompts-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  const runtime = join(root, 'dist', 'src');
  cpSync(join(import.meta.dirname, '..', 'src'), runtime, { recursive: true });
  writeFileSync(join(root, 'package.json'), '{"type":"module"}\n');
  const messages = await import(pathToFileURL(join(runtime, 'core/context/messages.js')).href) as MessagesModule;
  const compaction = await import(pathToFileURL(join(runtime, 'core/context/compaction.js')).href) as CompactionModule;
  const api = await import(pathToFileURL(join(runtime, 'index.js')).href) as typeof import('../src/index.js');
  const baseline = join(runtime, 'core/prompts/foundation/baseline.md');
  const summary = join(runtime, 'core/prompts/compaction/summary.md');
  const hiddenBaseline = `${baseline}.missing`;
  const hiddenSummary = `${summary}.missing`;

  const present = await drive(api, root, 'hello-present');
  assert.deepEqual(present.wait, { status: 'completed', output: { text: 'answer', echoed: 'hello-present' } });
  assert.equal(present.calls, 1);
  const fence = messages.loadFence();
  assert.ok(fence.startsWith('<baseline_conduct>'));
  assert.ok(present.system?.startsWith(fence));
  assert.ok(present.system?.includes('Answer briefly.'));
  assert.equal(present.user, 'hello-present');
  const summaryText = compaction.summaryInstructions();
  assert.ok(summaryText.startsWith('<summary_task>'));
  assert.equal(compaction.summaryInput([], 'conv', SPAN).messages[0]?.content, summaryText);

  renameSync(baseline, hiddenBaseline);
  try {
    assert.throws(() => messages.loadFence(), assertMissing);
    assert.throws(() => messages.buildGenerationMessages('Answer briefly.', 'hello'), assertMissing);
    const failed = await drive(api, root, 'hello-missing');
    assert.deepEqual(failed.wait, { status: 'failed', code: 'internal-error' });
    assert.equal(failed.calls, 0);
    assert.equal(failed.system, null);
    assertJournal(failed.journal);
  } finally {
    renameSync(hiddenBaseline, baseline);
  }

  const restoredFence = messages.loadFence();
  assert.equal(restoredFence, fence);
  const restored = await drive(api, root, 'hello-restored');
  assert.deepEqual(restored.wait, { status: 'completed', output: { text: 'answer', echoed: 'hello-restored' } });
  assert.equal(restored.calls, 1);
  assert.ok(restored.system?.startsWith(restoredFence));
  assert.equal(restored.user, 'hello-restored');

  renameSync(summary, hiddenSummary);
  try {
    assert.throws(() => compaction.summaryInstructions(), assertMissing);
    assert.throws(() => compaction.summaryInput([], 'conv', SPAN), assertMissing);
  } finally {
    renameSync(hiddenSummary, summary);
  }
  const restoredSummary = compaction.summaryInstructions();
  assert.equal(restoredSummary, summaryText);
  assert.equal(compaction.summaryInput([], 'conv', SPAN).messages[0]?.content, restoredSummary);
});

/** One generation against the copied runtime, including the journal it wrote. */
async function drive(api: typeof import('../src/index.js'), root: string, content: string): Promise<Drive> {
  const dataDir = mkdtempSync(join(root, 'data-'));
  let calls = 0;
  let system: string | null = null;
  let user: string | null = null;
  const protocol = {
    async *stream(request: { payload: { messages: { content: string }[] } }): AsyncGenerator<{ type: 'result'; text: string; stop: 'stop' }> {
      calls += 1;
      system = request.payload.messages[0]?.content ?? null;
      user = request.payload.messages.at(-1)?.content ?? null;
      yield { type: 'result', text: 'answer', stop: 'stop' };
    },
  };
  const channel = api.defineGenerationChannel({
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    sampling: { maxOutputTokens: 256 },
    readOutput: (text, echoed) => ({ text, echoed }),
  });
  const server = api.createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  try {
    const session = server.createSession({
      channel: 'gen',
      sessionId: randomUUID(),
      principal: { namespace: 'test', id: 'alice' },
    }) as Session;
    const wait = await (await session.submit('r1', content)).wait() as Drive['wait'];
    const journal = readFileSync(join(dataDir, 'gen', `${session.sessionId}.jsonl`), 'utf8')
      .trimEnd()
      .split('\n')
      .map(line => JSON.parse(line) as JournalLine);
    return { wait, calls, system, user, journal };
  } finally {
    await server.close();
  }
}

/** Admission plus the crash terminal, and nothing from a frozen model request. */
function assertJournal(lines: JournalLine[]): void {
  assert.deepEqual(lines.map(line => line.seq), [1, 2, 3]);
  assert.deepEqual(lines[0]?.changes.map(change => change.id), ['session', 'binding']);
  assert.equal(lines[1]?.changes.length, 1);
  assert.equal(lines[1]?.changes[0]?.id, 'input:r1');
  assert.equal(lines[1]?.changes[0]?.value.status, 'accepted');
  assert.equal(Object.hasOwn(lines[1]?.changes[0]?.value ?? {}, 'code'), false);
  assert.equal(lines[2]?.changes.length, 1);
  assert.equal(lines[2]?.changes[0]?.id, 'input:r1');
  assert.equal(lines[2]?.changes[0]?.value.status, 'failed');
  assert.equal(lines[2]?.changes[0]?.value.code, 'internal-error');
  const ids = lines.flatMap(line => line.changes.map(change => change.id));
  assert.equal(ids.some(id => id.startsWith('request:') || id.startsWith('attempt:')), false);
}
