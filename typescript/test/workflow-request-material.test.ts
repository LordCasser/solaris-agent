/** Direct-sample material must not be frozen as a null stand-in for NaN. */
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
async function run(t: TestContext, advance: (ctx: WorkflowContext) => Promise<void> | void, authorize: Authorize = () => true): Promise<{ outcome: { status: string; code?: string; output?: unknown }; journal: string; calls: number }> {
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
    providers: [PROVIDER],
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

test('a non-finite direct sample is not frozen as null', async t => {
  const nan = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k1', { n: Number.NaN })); });
  assert.deepEqual(nan.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(nan.journal.includes('"n":null'), false);
  assert.equal(nan.journal.includes('request:'), false);
  assert.equal(nan.calls, 0);

  const infinite = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k1', { n: Number.POSITIVE_INFINITY })); });
  assert.deepEqual(infinite.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(infinite.journal.includes('"n":null'), false);
  assert.equal(infinite.calls, 0);
});

test('boxed, nested, and toJSON material are refused before the request freezes', async t => {
  const boxed = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k', new Number(Number.NaN))); });
  assert.deepEqual(boxed.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(boxed.journal.includes('"content":null'), false);
  assert.equal(boxed.calls, 0);

  const nested = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k', { a: { b: [1, Number.POSITIVE_INFINITY] } })); });
  assert.deepEqual(nested.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(nested.journal.includes('[1,null]'), false);

  const rewritten = await run(t, async ctx => { ctx.finish(await ask(ctx, 'k', { toJSON: () => Number.NaN })); });
  assert.deepEqual(rewritten.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(rewritten.journal.includes('"content":null'), false);
  assert.equal(rewritten.calls, 0);
});

test('persistable direct-sample material keeps the previous user content bytes', async t => {
  const legal = {
    n: 1.5,
    z: -0,
    big: Number.MAX_SAFE_INTEGER,
    nil: null,
    deep: { a: [1, false, 'ok'] },
    '😀': 'kept',
  };
  const object = await run(t, async ctx => { ctx.finish(await ask(ctx, 'obj', legal)); });
  assert.deepEqual(object.outcome, { status: 'completed', output: 'direct' });
  assert.equal(userSpelling(object.journal), `"role":"user","content":${JSON.stringify(JSON.parse(JSON.stringify(legal)))}`);

  const text = await run(t, async ctx => { ctx.finish(await ask(ctx, 'text', 'plain')); });
  assert.deepEqual(text.outcome, { status: 'completed', output: 'direct' });
  assert.equal(userSpelling(text.journal), '"role":"user","content":"plain"');

  let spelled = 0;
  const viaToJSON = { toJSON: () => { spelled += 1; return { n: 1, ok: true }; } };
  const rewritten = await run(t, async ctx => { ctx.finish(await ask(ctx, 'json', viaToJSON)); });
  assert.equal(spelled, 1);
  assert.deepEqual(rewritten.outcome, { status: 'completed', output: 'direct' });
  assert.equal(userSpelling(rewritten.journal), '"role":"user","content":{"n":1,"ok":true}');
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

test('an investigation still rejects non-finite material at the journal', async t => {
  const investigated = await run(t, async ctx => {
    await (ctx.investigate as (key: string, configuration: string, material?: unknown) => Promise<unknown>)('k', 'probe', { n: Number.NaN });
  });
  assert.deepEqual(investigated.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(investigated.journal.includes('"n":null'), false);
  assert.equal(investigated.journal.includes('message:'), false);
  assert.equal(investigated.calls, 0);
});
