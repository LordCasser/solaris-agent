/** First loop admission survives synchronous host initial reentry through the public API. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, ServiceError } from '../src/index.js';
import type { Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import { useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

function snapshot(session: Session) {
  // 片 4 hydrate：冷开的记录视图在恢复窗口内迭代给出物理值，先做一次公开读
  // 翻转到稳态，再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return {
    bytes: readFileSync(session.journal.path),
    seq: session.journal.seq,
    records: structuredClone([...session.journal.records]),
    inputs: structuredClone([...session.inputs]),
    submissions: [...session.submissions],
    schedule: structuredClone(session.loop?.record),
  };
}

function setup(t: TestContext, sameId: boolean, readDecision: boolean | null | undefined) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-loop-reentry-'));
  let instant = '2026-01-01T10:00:00.000Z';
  const timers: { callback: () => void; cancelled: boolean }[] = [];
  const previous = useClock({
    now: () => instant,
    callLater: (_milliseconds, callback) => {
      const timer = { callback, cancelled: false };
      timers.push(timer);
      return { cancel: () => { timer.cancelled = true; } };
    },
  });
  let session: Session;
  let inner: Promise<Submission>;
  let committed: ReturnType<typeof snapshot>;
  let reads = 0;
  const advanced: unknown[] = [];
  const calls: string[] = [];
  const server = createAgentServer({
    dataDir,
    channels: [defineLoopChannel({
      name: 'tick', version: '1', intervalMs: 3600000,
      execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
      initial: content => {
        calls.push(content);
        if (content === 'outer') {
          inner = session.submit(sameId ? 'same' : 'inner', 'fixed');
          committed = snapshot(session);
        }
        return { input: content };
      },
      advance: (progress, ctx) => {
        advanced.push([progress.round, progress.state]);
        ctx.finish(progress.state);
      },
    })],
    providers: [PROVIDER], protocol: new ScriptedProtocol([]),
    authorize: access => {
      if (access.action !== 'read') return true;
      reads += 1;
      return readDecision;
    },
    resolveCredential: () => 'secret',
  }) as AgentServer;
  session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  t.after(async () => {
    await server.close();
    useClock(previous);
    rmSync(dataDir, { recursive: true, force: true });
  });
  return {
    session, advanced, calls,
    inner: () => inner,
    committed: () => committed,
    reads: () => reads,
    fire: () => {
      instant = '2026-01-01T11:00:00.000Z';
      const due = timers.filter(timer => !timer.cancelled);
      assert.equal(due.length, 1);
      due[0]!.cancelled = true;
      due[0]!.callback();
    },
  };
}

function isCode(error: unknown, code: string, status: number): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

test('different-id initial reentry admits only the inner fixed input and preserves its next round', async t => {
  const h = setup(t, false, true);
  await assert.rejects(h.session.submit('outer', 'outer'), error => isCode(error, 'input-limit', 409));
  assert.deepEqual(snapshot(h.session), h.committed(), 'outer adds no bytes, records, handles or schedule after nested submit');
  assert.deepEqual(h.calls, ['outer', 'fixed']);
  assert.deepEqual([...h.session.inputs.keys()], ['inner']);
  assert.equal(h.session.loop?.record?.first, 'inner');
  assert.deepEqual(h.advanced, [[1, { input: 'fixed' }]], 'the real binding may finish during nested submit');
  const inner = await h.inner();
  assert.deepEqual(await inner.wait(), { status: 'completed', output: { input: 'fixed' } });
  await h.session.whenIdle();
  h.fire();
  const next = [...h.session.submissions.values()].find(value => value !== inner);
  assert.ok(next !== undefined);
  assert.deepEqual(await next.wait(), { status: 'completed', output: { input: 'fixed' } });
  assert.deepEqual(h.advanced, [[1, { input: 'fixed' }], [2, { input: 'fixed' }]]);
  assert.deepEqual(h.calls, ['outer', 'fixed', 'fixed']);
});

for (const decision of [true, false, null, undefined]) {
  test(`same-id initial reentry uses current read authority: ${String(decision)}`, async t => {
    const h = setup(t, true, decision);
    const outer = h.session.submit('same', 'outer');
    if (decision === true) {
      assert.notEqual(outer, h.inner(), 'async submit promises have separate identities');
      assert.equal(await outer, await h.inner(), 'both promises return the original Submission');
    } else {
      await assert.rejects(outer, error => isCode(error, decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    }
    assert.equal(h.reads(), 1);
    assert.deepEqual(snapshot(h.session), h.committed());
    assert.deepEqual(h.calls, ['outer', 'fixed']);
    assert.equal(h.session.submissions.get('same'), await h.inner());
    assert.equal(h.session.inputs.get('same')?.content, 'fixed');
    assert.deepEqual(await (await h.inner()).wait(), { status: 'completed', output: { input: 'fixed' } });
    assert.deepEqual(h.advanced, [[1, { input: 'fixed' }]]);
  });
}
