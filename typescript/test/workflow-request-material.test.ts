/** Direct-sample and investigation material must be a string or omitted. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { Authorize } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

function cleanup(t: TestContext, dataDir: string): void {
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
}

/** One workflow input. `material` is typed `string`; the cast is the host probe. */
async function run(
  t: TestContext,
  advance: (ctx: WorkflowContext) => Promise<void> | void,
  authorize: Authorize = () => true,
  provider = PROVIDER,
): Promise<{ outcome: { status: string; code?: string; output?: unknown }; journal: string; calls: number }> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-request-material-'));
  cleanup(t, dataDir);
  const protocol = new ScriptedProtocol([{ text: 'direct' }]);
  const server = createAgentServer({
    dataDir,
    channels: [defineWorkflowChannel({
      name: 'flow',
      version: '1',
      execute: { configurations: {
        ask: { model: 'prov/text', instructions: 'Ask.' },
        probe: { model: 'prov/text', instructions: 'Probe.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } },
      } },
      initial: () => ({}),
      advance: (_progress, ctx) => advance(ctx),
    })],
    providers: [provider],
    authorize,
    resolveCredential: () => 'secret',
    protocol,
  });
  t.after(async () => { await server.close(); });
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', '{}')).wait();
  const journal = readFileSync(join(dataDir, 'flow', `${session.sessionId}.jsonl`), 'utf8');
  return { outcome, journal, calls: protocol.calls };
}

function requestUser(journal: string): unknown {
  const change = journal.trimEnd().split('\n')
    .flatMap(line => (JSON.parse(line) as JournalLine).changes)
    .find(entry => entry.id.startsWith('request:'));
  const messages = change?.value.messages as { role: string; content: unknown }[] | undefined;
  return messages?.find(message => message.role === 'user')?.content;
}

/** The user content spelling inside the frozen request, as the journal wrote it. */
function userSpelling(journal: string): string {
  const marker = '"role":"user","content":';
  const at = journal.indexOf(marker);
  assert.notEqual(at, -1);
  return journal.slice(at, at + marker.length + JSON.stringify(requestUser(journal)).length);
}

const ask = (ctx: WorkflowContext, key: string, material?: unknown): Promise<string> =>
  (ctx.request as (key: string, configuration: string, material?: unknown) => Promise<string>)(key, 'ask', material);

const probe = (ctx: WorkflowContext, key: string, material?: unknown): Promise<unknown> =>
  (ctx.investigate as (key: string, configuration: string, material?: unknown) => Promise<unknown>)(key, 'probe', material);

/** A non-string is `invalid-input` / 400, with no model call and no frozen user body. */
function refused(error: unknown): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, 'invalid-input');
  assert.equal(error.status, 400);
  return true;
}

/** No user message was persisted without a content field, and no empty-object stand-in. */
function clean(journal: string): void {
  assert.equal(journal.includes('request:'), false);
  assert.equal(journal.includes('"content":{}'), false);
  assert.equal(journal.includes('"role":"user"'), false);
}

const NON_STRINGS = [
  ['map', new Map([['a', 1]])],
  ['date', new Date('2020-01-02T03:04:05.000Z')],
  ['toJSON undefined', { secret: 'keep', toJSON: () => undefined }],
  ['toJSON function', { secret: 'keep', toJSON: () => function hidden() { return 'x'; } }],
  ['nan object', { n: Number.NaN }],
  ['infinity object', { n: Number.POSITIVE_INFINITY }],
  ['boxed number', new Number(Number.NaN)],
  ['nested infinity', { a: { b: [1, Number.POSITIVE_INFINITY] } }],
  ['toJSON nan', { toJSON: () => Number.NaN }],
  ['persistable object', { n: 1.5, ok: true }],
] as const;

test('a non-string direct sample is invalid-input before the request freezes', async t => {
  for (const [name, material] of NON_STRINGS) {
    const result = await run(t, async ctx => {
      await assert.rejects(ask(ctx, 'k', material), refused, name);
      ctx.finish('stopped');
    });
    assert.deepEqual(result.outcome, { status: 'completed', output: 'stopped' }, name);
    assert.equal(result.calls, 0, name);
    clean(result.journal);
  }
});

test('key, configuration, execute, and cache checks still precede material', async t => {
  const ordered = await run(t, async ctx => {
    await assert.rejects(ask(ctx, 'bad key', { n: Number.NaN }), (error: unknown) => error instanceof ServiceError && error.code === 'invalid-workflow-call');
    await assert.rejects(
      (ctx.request as (key: string, configuration: string, material?: unknown) => Promise<string>)('k', 'missing', { n: Number.NaN }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-workflow-call',
    );
    const text = await ask(ctx, 'k', 'first');
    assert.equal(await ask(ctx, 'k', { n: Number.NaN }), text);
    ctx.finish(text);
  });
  assert.deepEqual(ordered.outcome, { status: 'completed', output: 'direct' });
  assert.equal(userSpelling(ordered.journal), '"role":"user","content":"first"');

  const denied = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k', { n: Number.NaN })); }, access => access.action !== 'execute');
  assert.deepEqual(denied.outcome, { status: 'failed', code: 'forbidden' });
  assert.equal(denied.journal.includes('"n":null'), false);
  assert.equal(denied.calls, 0);
});

test('string material keeps the previous user content bytes', async t => {
  // Allow the 100,000-byte sample and the reserved model output to fit.
  const provider = { ...PROVIDER, models: PROVIDER.models.map(model => ({ ...model, contextTokens: 40_000 })) };
  const samples: [string, string | undefined, string][] = [
    ['omitted', undefined, ''],
    ['empty', '', ''],
    ['plain', 'plain', 'plain'],
    ['emoji', '界😀', '界😀'],
    ['surrogate', 'a\uD83D\uDE00b', 'a\uD83D\uDE00b'],
    ['multiline', 'one\ntwo\r\nthree', 'one\ntwo\r\nthree'],
    ['large', 'x'.repeat(100_000), 'x'.repeat(100_000)],
  ];
  for (const [name, material, expected] of samples) {
    const result = await run(t, async ctx => { ctx.finish(await ask(ctx, name, material)); }, undefined, provider);
    assert.deepEqual(result.outcome, { status: 'completed', output: 'direct' }, name);
    assert.equal(result.calls, 1, name);
    assert.equal(requestUser(result.journal), expected, name);
    assert.equal(userSpelling(result.journal), `"role":"user","content":${JSON.stringify(expected)}`, name);
  }
});

test('a non-string investigation is invalid-input before it is opened', async t => {
  for (const [name, material] of NON_STRINGS) {
    const result = await run(t, async ctx => {
      await assert.rejects(probe(ctx, 'k', material), refused, name);
      ctx.finish('stopped');
    });
    assert.deepEqual(result.outcome, { status: 'completed', output: 'stopped' }, name);
    assert.equal(result.calls, 0, name);
    clean(result.journal);
    assert.equal(result.journal.includes('message:'), false, name);
    assert.equal(result.journal.includes('conversation:'), false, name);
  }
});
