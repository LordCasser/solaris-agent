/** `initial` must refuse a non-persistable host value before any admission write. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import { PROVIDER, PRINCIPAL } from './fakes.js';

const LEGAL_STATE = '{"n":1.5,"z":0,"big":9007199254740991,"nil":null,"deep":{"a":[1,false,"ok"]},"😀":"ok","boxed":1.5}';
const TOJSON_STATE = '{"ok":true,"n":0,"😀":"kept"}';

function legal(): unknown {
  return {
    n: 1.5,
    z: -0,
    big: Number.MAX_SAFE_INTEGER,
    nil: null,
    deep: { a: [1, false, 'ok'] },
    '😀': 'ok',
    boxed: new Number(1.5),
  };
}

function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function open(t: TestContext, kind: 'workflow' | 'loop', initial: () => unknown): { session: Session; advanced: { n: number } } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-initial-persist-'));
  const servers = cleanup(t, dataDir);
  const advanced = { n: 0 };
  const execute = { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } };
  const advance = (_progress: unknown, ctx: WorkflowContext): void => {
    advanced.n += 1;
    ctx.finish({ ok: true });
  };
  const channel = kind === 'workflow'
    ? defineWorkflowChannel({ name: 'flow', version: '1', execute, initial, advance })
    : defineLoopChannel({ name: 'tick', version: '1', intervalMs: 3_600_000, execute, initial, advance });
  if (kind === 'loop') {
    const previous = useClock({ now: () => '2026-01-01T10:00:00.000Z', callLater: () => ({ cancel() {} }) });
    t.after(() => useClock(previous));
  }
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: { async *stream() { /* no model call */ } },
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  return { session, advanced };
}

function journal(session: Session): Buffer {
  return readFileSync(session.journal.path);
}

function stateOf(text: string): string | undefined {
  for (const line of text.trimEnd().split('\n')) {
    for (const change of (JSON.parse(line) as { changes: { id: string; value: { state?: unknown } }[] }).changes) {
      if (change.id === 'workflow') return JSON.stringify(change.value.state);
    }
  }
  return undefined;
}

async function rejected(t: TestContext, kind: 'workflow' | 'loop', initial: () => unknown): Promise<void> {
  const { session, advanced } = open(t, kind, initial);
  const before = journal(session);
  await assert.rejects(session.submit(kind === 'workflow' ? 'r1' : 'daily-id', 'body'), (error: unknown) => (
    error instanceof ServiceError && error.code === 'invalid-input' && error.status === 400
  ));
  const after = journal(session);
  assert.equal(before.equals(after), true);
  assert.equal(after.toString('utf8').includes('"id":"input:'), false);
  assert.equal(after.toString('utf8').includes('"id":"workflow"'), false);
  assert.equal(session.inputs.size, 0);
  assert.equal(advanced.n, 0);
}

test('workflow submit rejects a non-finite initial and writes nothing', async t => {
  await rejected(t, 'workflow', () => ({ n: Number.NaN }));
});

test('loop submit rejects a non-finite initial and writes nothing', async t => {
  await rejected(t, 'loop', () => ({ n: Number.NaN }));
});

test('boxed, nested, and toJSON non-finite initials are refused the same way', async t => {
  for (const kind of ['workflow', 'loop'] as const) {
    await rejected(t, kind, () => ({ n: new Number(Number.NaN) }));
    await rejected(t, kind, () => ({ a: { b: [1, Number.POSITIVE_INFINITY] } }));
    await rejected(t, kind, () => ({ toJSON: () => Number.NaN }));
  }
});

test('a persistable initial keeps the previous state spelling', async t => {
  for (const kind of ['workflow', 'loop'] as const) {
    const plain = open(t, kind, legal);
    assert.deepEqual(await (await plain.session.submit('r1', 'body')).wait(), { status: 'completed', output: { ok: true } });
    assert.equal(stateOf(journal(plain.session).toString('utf8')), LEGAL_STATE);
    assert.equal(journal(plain.session).toString('utf8').includes(`"state":${LEGAL_STATE}`), true);

    const rewritten = open(t, kind, () => ({ toJSON: () => ({ ok: true, n: -0, '😀': 'kept' }) }));
    assert.deepEqual(await (await rewritten.session.submit('r1', 'body')).wait(), { status: 'completed', output: { ok: true } });
    assert.equal(stateOf(journal(rewritten.session).toString('utf8')), TOJSON_STATE);
    assert.equal(journal(rewritten.session).toString('utf8').includes(`"state":${TOJSON_STATE}`), true);
  }
});
