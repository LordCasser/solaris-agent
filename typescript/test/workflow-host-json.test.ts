/** Host checkpoint values must not be persisted as a null stand-in for NaN. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

/** One workflow whose advance either saves or finishes the supplied value. */
async function run(t: TestContext, body: (ctx: WorkflowContext) => void, initial: () => unknown = () => ({}), readOutput?: (output: unknown) => unknown): Promise<{ outcome: { status: string; code?: string; output?: unknown }; journal: string }> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-host-json-'));
  const servers = cleanup(t, dataDir);
  const server = createAgentServer({
    dataDir,
    channels: [defineWorkflowChannel({
      name: 'flow',
      version: '1',
      execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
      initial,
      advance: (_progress, ctx) => { body(ctx); },
      ...(readOutput === undefined ? {} : { readOutput }),
    })],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: { async *stream() { /* no model call */ } },
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  const outcome = await (await session.submit('r1', '{}')).wait();
  const journal = readFileSync(join(dataDir, 'flow', `${session.sessionId}.jsonl`), 'utf8');
  return { outcome, journal };
}

function saved(journal: string): unknown {
  const values = journal.trimEnd().split('\n').flatMap(line => (JSON.parse(line) as JournalLine).changes)
    .filter(change => change.id === 'workflow')
    .map(change => change.value);
  return (values.at(-1)?.saved as Record<string, unknown> | undefined)?.['1'];
}

test('save rejects a non-finite phase value instead of writing null', async t => {
  const savedNaN = await run(t, ctx => ctx.save({ n: Number.NaN }));
  assert.deepEqual(savedNaN.outcome, { status: 'failed', code: 'internal-error' });
  assert.equal(savedNaN.journal.includes('"n":null'), false);

  const boxed = await run(t, ctx => ctx.save({ n: new Number(Number.NaN) }));
  assert.deepEqual(boxed.outcome, { status: 'failed', code: 'internal-error' });
  assert.equal(boxed.journal.includes('"n":null'), false);

  const nested = await run(t, ctx => ctx.save({ a: { b: [1, Number.POSITIVE_INFINITY] } }));
  assert.deepEqual(nested.outcome, { status: 'failed', code: 'internal-error' });
  assert.equal(nested.journal.includes('[1,null]'), false);
});

test('finish rejects a non-finite output instead of delivering null', async t => {
  const finished = await run(t, ctx => ctx.finish({ n: Number.NaN }));
  assert.deepEqual(finished.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(finished.journal.includes('"n":null'), false);

  const boxed = await run(t, ctx => ctx.finish({ n: new Number(Number.NaN) }));
  assert.deepEqual(boxed.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(boxed.journal.includes('"n":null'), false);

  const nested = await run(t, ctx => ctx.finish({ a: { b: [1, Number.POSITIVE_INFINITY] } }));
  assert.deepEqual(nested.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(nested.journal.includes('[1,null]'), false);

  const rewritten = await run(t, ctx => ctx.finish({ ok: true }), () => ({}), () => ({ n: Number.NaN }));
  assert.deepEqual(rewritten.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(rewritten.journal.includes('"n":null'), false);

  const cycle: { self?: unknown } = {};
  cycle.self = cycle;
  const cyclic = await run(t, ctx => ctx.finish(cycle));
  assert.deepEqual(cyclic.outcome, { status: 'failed', code: 'invalid-json' });
});

test('a toJSON result that is non-finite is refused at the one materialization', async t => {
  const saved = await run(t, ctx => ctx.save({ toJSON: () => ({ n: Number.NaN }) }));
  assert.deepEqual(saved.outcome, { status: 'failed', code: 'internal-error' });
  assert.equal(saved.journal.includes('"n":null'), false);

  const finished = await run(t, ctx => ctx.finish({ toJSON: () => ({ n: Number.NaN }) }));
  assert.deepEqual(finished.outcome, { status: 'failed', code: 'invalid-json' });
  assert.equal(finished.journal.includes('"n":null'), false);
});

test('ordinary host state still saves and finishes', async t => {
  const value = {
    n: 1.5,
    z: -0,
    big: Number.MAX_SAFE_INTEGER,
    nil: null,
    deep: { a: [1, false, 'ok'] },
    '😀': 'ok',
  };
  const result = await run(t, ctx => {
    ctx.save(value);
    ctx.finish({ done: true, n: 1.5, nil: null });
  });
  assert.deepEqual(result.outcome, { status: 'completed', output: { done: true, n: 1.5, nil: null } });
  assert.deepEqual(saved(result.journal), {
    n: 1.5,
    z: 0,
    big: Number.MAX_SAFE_INTEGER,
    nil: null,
    deep: { a: [1, false, 'ok'] },
    '😀': 'ok',
  });
});
