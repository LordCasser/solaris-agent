/** Public request ids retain their full length across internal Journal namespaces. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { Channel } from '../src/definitions/channel.js';
import { checkedRecord } from '../src/records/checkpoint.js';
import type { Session } from '../src/session/session.js';
import { Journal, MAX_RECORD_BYTES } from '../src/storage/journal.js';
import { FakeProtocol, makeInteractiveServer, makeServer, PRINCIPAL, PROVIDER, ScriptedProtocol, ScriptProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function directory(t: TestContext): string {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-request-id-length-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  return dataDir;
}

function rows(path: string): Row[] {
  return readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}

function isCode(error: unknown, code: string, status = 400): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  assert.equal(error.status, status);
  return true;
}

function channels(parsed: () => void = () => undefined): Channel[] {
  const workflow = {
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Answer.' } } },
    initial: (content: string) => { parsed(); return { content }; },
    advance: (_progress: unknown, ctx: WorkflowContext) => ctx.finish('done'),
  };
  return [
    defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer.', readOutput: text => { parsed(); return text; } }),
    defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Answer.' }),
    defineWorkflowChannel({ name: 'flow', ...workflow }),
    defineLoopChannel({ name: 'tick', intervalMs: 86_400_000, ...workflow }),
  ];
}

function facts(session: Session) {
  // 片 4 hydrate：先翻转恢复窗口（见 loop-admission-reentry 的同注），再取逻辑记录。
  session.journal.snapshot();
  return {
    bytes: readFileSync(session.journal.path),
    seq: session.journal.seq,
    records: structuredClone([...session.journal.records]),
    inputs: structuredClone([...session.inputs]),
    interactiveInputs: structuredClone([...(session.interactive?.inputs ?? [])]),
    handles: [...session.submissions],
  };
}

test('128-character SDK submit is durably admitted and completes', { timeout: 5_000 }, async t => {
  const protocol = new FakeProtocol({ text: 'original answer' });
  const server = makeServer(directory(t), protocol);
  t.after(() => server.close());
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const requestId = 'r'.repeat(128);
  const submission = await session.submit(requestId, 'original body');
  assert.equal(submission.requestId, requestId);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'original answer' });
  const accepted = rows(session.journal.path).flatMap(row => row.changes).filter(change => change.value.status === 'accepted');
  assert.deepEqual(accepted.map(change => change.id), [`input:${requestId}`]);
  assert.equal(accepted[0].value.requestId, requestId);
  assert.equal(protocol.calls, 1);
});

test('all channel kinds admit 1/122/123/128 characters and reject 129 before new facts', { timeout: 5_000 }, async t => {
  const protocol = new FakeProtocol();
  const declarations = channels();
  const server = createAgentServer({ dataDir: directory(t), channels: declarations, providers: [PROVIDER], protocol,
    authorize: () => true, resolveCredential: () => 'secret' }) as AgentServer;
  t.after(() => server.close());
  for (const channel of declarations) {
    for (const length of [1, 122, 123, 128, 129]) {
      const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
      const requestId = 'r'.repeat(length);
      const before = facts(session);
      const dispatched = protocol.calls;
      if (length === 129) {
        await assert.rejects(() => session.submit(requestId, 'body'), error => isCode(error, 'invalid-request-id'));
        assert.deepEqual(facts(session), before, `${channel.kind}: refusal publishes no facts or handles`);
        assert.equal(protocol.calls, dispatched);
        continue;
      }
      const submission = await session.submit(requestId, 'body');
      assert.equal((await submission.wait()).status, 'completed', `${channel.kind}/${length}`);
      assert.equal(submission.requestId, requestId);
      const accepted = rows(session.journal.path).flatMap(row => row.changes)
        .filter(change => change.id === `input:${requestId}` && ['accepted', 'included'].includes(String(change.value.status)));
      assert.ok(accepted.length > 0, `${channel.kind}/${length} persists the original identity`);
      assert.equal(accepted[0].value.requestId, requestId);
    }
  }
});

test('cold 128-character ids check current read before parsing or dispatch through every retry entry', { timeout: 5_000 }, async t => {
  const dataDir = directory(t);
  let parsed = 0;
  let decision: boolean | null | undefined = true;
  let reads = 0;
  const declarations = channels(() => { parsed += 1; });
  const build = (protocol: FakeProtocol) => createAgentServer({ dataDir, channels: declarations, providers: [PROVIDER], protocol,
    authorize: access => { if (access.action === 'read') { reads += 1; return decision; } return true; },
    resolveCredential: () => 'secret' }) as AgentServer;
  let server = build(new FakeProtocol());
  t.after(() => server.close());
  const requestId = 'r'.repeat(128);
  const originals = [];
  for (const channel of declarations) {
    const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
    const submission = await session.submit(requestId, 'original body');
    originals.push({ channel: channel.name, sessionId: session.sessionId, result: await submission.wait() });
  }
  await server.close();
  const callbacks = parsed;
  const coldProtocol = new FakeProtocol({ text: 'must not dispatch' });
  server = build(coldProtocol);
  for (const original of originals) {
    const session = server.createSession({ channel: original.channel, sessionId: original.sessionId, principal: PRINCIPAL });
    const before = facts(session);
    const handle = session.submissions.get(requestId);
    assert.ok(handle !== undefined);
    const retries = [
      () => session.submit(requestId, '', { branchId: '' }),
      () => session.interruptAndSend(requestId, '', { branchId: '', turnId: 'invalid' }),
      () => session.continueWorkflow(requestId, { branchId: '' }),
    ];
    for (const current of [true, false, null, undefined] as const) {
      decision = current;
      for (const retry of retries) {
        reads = 0;
        if (current === true) {
          assert.equal(await retry(), handle);
          assert.deepEqual(await handle.wait(), original.result);
        } else {
          await assert.rejects(retry, error => isCode(error,
            current === false ? 'forbidden' : 'authorization-unavailable', current === false ? 403 : 503));
        }
        assert.equal(reads, 1, 'each retry checks current read exactly once');
        assert.deepEqual(facts(session), before);
      }
    }
    decision = true;
  }
  assert.equal(parsed, callbacks, 'cold open and retries never invoke initial/readOutput again');
  assert.equal(coldProtocol.calls, 0);
});

test('busy interrupt admits 128 with its stop in one batch; 129 creates neither input nor stop', { timeout: 5_000 }, async t => {
  for (const length of [128, 129]) {
    const protocol = new ScriptProtocol({ holdFirst: true });
    const server = makeInteractiveServer(directory(t), protocol);
    t.after(async () => { protocol.release(); await server.close(); });
    const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
    const active = await session.submit('active', 'old body');
    await protocol.started.promise;
    const before = facts(session);
    const requestId = 'r'.repeat(length);
    if (length === 129) {
      await assert.rejects(() => session.interruptAndSend(requestId, 'new body'), error => isCode(error, 'invalid-request-id'));
      assert.deepEqual(facts(session), before);
      assert.equal(rows(session.journal.path).some(row => row.changes.some(change => change.id === 'stop')), false);
      protocol.release();
      assert.deepEqual(await active.wait(), { status: 'completed', output: 'echo:old body' });
      assert.equal(protocol.requests.length, 1);
    } else {
      const interrupt = session.interruptAndSend(requestId, 'new body');
      protocol.release();
      const next = await interrupt;
      assert.deepEqual(await active.wait(), { status: 'cancelled' });
      assert.deepEqual(await next.wait(), { status: 'completed', output: 'echo:new body' });
      await session.whenIdle();
      const admissions = rows(session.journal.path).filter(row => row.changes.some(change => change.id === `input:${requestId}` && change.value.status === 'queued'));
      assert.equal(admissions.length, 1);
      assert.equal(admissions[0].changes.find(change => change.id === `input:${requestId}`)?.value.requestId, requestId);
      assert.equal(admissions[0].changes.filter(change => change.id === 'stop').length, 1);
      assert.equal(admissions[0].changes.find(change => change.id === 'stop')?.value.requestId, 'active');
      const bytes = readFileSync(session.journal.path);
      assert.equal(await session.interruptAndSend(requestId, ''), next);
      assert.deepEqual(readFileSync(session.journal.path), bytes, 'replay adds no second stop');
      assert.equal(protocol.requests.length, 2);
    }
  }
});

test('rewind continuation admits 128 and a fresh scoped investigation; 129 leaves the branch untouched', { timeout: 5_000 }, async t => {
  const dataDir = directory(t);
  let continuing = false;
  let initials = 0;
  const stableKey = 'k'.repeat(64);
  const channel = defineWorkflowChannel({ name: 'flow', version: '1',
    execute: { configurations: { probe: { model: 'prov/text', instructions: 'Probe.', end: {
      type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'],
    } } } },
    initial: content => { initials += 1; return { content }; },
    advance: async (progress, ctx) => {
      if (progress.saved['1'] === undefined) ctx.save('checkpoint');
      else if (continuing) ctx.finish(await ctx.investigate(stableKey, 'probe', 'new scoped material'));
      else ctx.finish('root result');
    },
  });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: randomUUID(), name: 'end', arguments: '{"answer":"continued"}' }] }]);
  const build = (next: ScriptedProtocol) => createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol: next,
    authorize: () => true, resolveCredential: () => 'secret' }) as AgentServer;
  let server = build(protocol);
  t.after(() => server.close());
  let session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const old = await session.submit('source', 'original body');
  assert.deepEqual(await old.wait(), { status: 'completed', output: 'root result' });
  await session.whenIdle();
  const page = session.safePoints();
  const point = page.items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined && page.branch !== null);
  const branch = session.rewind({ operationId: randomUUID(), pointId: point.pointId, expectedHead: page.branch }).branch;
  const before = facts(session);
  await assert.rejects(() => session.continueWorkflow('r'.repeat(129), { branchId: branch.branchId }), error => isCode(error, 'invalid-request-id'));
  assert.deepEqual(facts(session), before);
  assert.equal(protocol.calls, 0);
  continuing = true;
  const requestId = 'r'.repeat(128);
  const continued = await session.continueWorkflow(requestId, { branchId: branch.branchId });
  assert.deepEqual(await continued.wait(), { status: 'completed', output: { answer: 'continued' } });
  await session.whenIdle();
  const checkpoint = checkedRecord(session.journal.records.get('workflow'));
  assert.match(checkpoint.scope ?? '', /^[0-9a-f-]{36}$/);
  const conversationKey = `conversation:investigation:${checkpoint.scope}:${stableKey}`;
  assert.equal(checkpoint.investigations[stableKey].conversationKey, conversationKey);
  assert.ok(session.journal.records.has(conversationKey));
  assert.equal(checkpoint.investigations[stableKey].status, 'completed');
  assert.equal(protocol.requests[0].payload.messages.at(-1)?.content, 'new scoped material');
  assert.deepEqual(session.inputs.get(requestId)?.continuation, { requestId: 'source', head: branch.head });
  assert.equal(session.inputs.get(requestId)?.content, 'original body');
  const admission = rows(session.journal.path).find(row => row.changes.some(change => change.id === `input:${requestId}` && change.value.status === 'accepted'));
  assert.ok(admission !== undefined);
  assert.ok(admission.changes.some(change => change.id === 'workflow'));
  assert.equal(admission.changes.some(change => change.id.startsWith('point:')), false);
  assert.equal(initials, 1);
  assert.equal(protocol.calls, 1);
  assert.deepEqual(await old.wait(), { status: 'completed', output: 'root result' });
  const sessionId = session.sessionId;
  const bytes = readFileSync(session.journal.path);
  await server.close();
  const coldProtocol = new ScriptedProtocol([]);
  server = build(coldProtocol);
  session = server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await session.continueWorkflow(requestId, { branchId: '' })).wait(), { status: 'completed', output: { answer: 'continued' } });
  assert.deepEqual(readFileSync(session.journal.path), bytes);
  assert.equal(checkedRecord(session.journal.records.get('workflow')).scope, checkpoint.scope);
  assert.equal(initials, 1);
  assert.equal(coldProtocol.calls, 0);
});

test('Journal keeps long multipart ASCII keys through snapshots and cold read with existing rejection limits', t => {
  const path = join(directory(t), 'journal.jsonl');
  const journal = new Journal(path);
  t.after(() => journal.close());
  const id = `record:${'Ab09_.:-'.repeat(80)}:leaf`;
  journal.append([{ id, value: { version: 1 } }]);
  const first = journal.snapshot({ untilSeq: 1 });
  journal.append([{ id, value: { version: 2 } }, { id: `${id}:child`, value: true }]);
  assert.deepEqual(first, new Map([[id, { version: 1 }]]));
  const snapshot = journal.snapshot();
  assert.deepEqual(snapshot.get(id), { version: 2 });
  assert.equal(snapshot.get(`${id}:child`), true);
  const before = readFileSync(path);
  for (const invalid of ['', '.', '..', '_start', ':start', 'bad/slash', 'bad space', 'bad\\slash', 'bäd', 'bad\nline']) {
    assert.throws(() => journal.append([{ id: invalid, value: true }]), error => isCode(error, 'invalid-change'));
  }
  assert.throws(() => journal.append([{ id, value: 3 }, { id, value: 4 }]), error => isCode(error, 'invalid-change'));
  for (const change of [{ id, value: 'x'.repeat(MAX_RECORD_BYTES) }, { id: 'a'.repeat(MAX_RECORD_BYTES), value: true }]) {
    assert.throws(() => journal.append([change]), error => isCode(error, 'record-too-large', 413));
  }
  assert.equal(journal.seq, 2);
  assert.deepEqual(journal.records, snapshot);
  assert.deepEqual(journal.snapshot(), snapshot);
  assert.deepEqual(readFileSync(path), before);
  journal.close();
  const cold = new Journal(path);
  t.after(() => cold.close());
  assert.equal(cold.seq, 2);
  assert.deepEqual(cold.records, snapshot);
  assert.deepEqual(cold.snapshot({ untilSeq: 1 }), first);
  assert.deepEqual(cold.snapshot(), snapshot);
  assert.deepEqual(readFileSync(path), before);
});
