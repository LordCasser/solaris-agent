import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { cpSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';

const notice = '本轮回答采样已被打断。';
const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'p/m', instructions: 'Investigate.',
  tools: ['evidence'], delegation: { maxGeneration: 1, maxChildren: 1, targets: { probe: { model: 'p/m',
    instructions: 'Research independently.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } } } } });

function call(name: string, args: object = {}) {
  return { type: 'result' as const, text: '', stop: 'tools' as const, toolCalls: [{ id: name, name, arguments: JSON.stringify(args) }] };
}

function scenario(dataDir: string) {
  const slow = Promise.withResolvers<void>();
  const sent = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const finishChild = Promise.withResolvers<void>();
  const continued = Promise.withResolvers<string[]>();
  const trace = { calls: 0, executions: 0 };
  const evidence = defineTool({ name: 'evidence', description: 'Read document', parameters: { type: 'object' },
    execute() { trace.executions++; return 'document read'; }, toModel: () => 'document read' });
  const server = createAgentServer({ dataDir, channels: [channel], registeredTools: [evidence], authorize: () => true,
    resolveCredential: () => 'fixture', providers: [{ id: 'p', type: 'chat-completions', baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'fixture' }, models: [{ id: 'm', contextTokens: 8192, maxOutputTokens: 512 }] }],
    protocol: { async *stream(request) {
      trace.calls++;
      const messages = request.payload.messages;
      const last = messages.at(-1)!;
      if (messages[0].content.includes('Research independently.')) {
        if (last.role === 'user') {
          await slow.promise;
          yield call('conversation_message', { mode: 'send', conversationId: 'main', content: 'child finding' });
        } else {
          sent.resolve();
          await finishChild.promise;
          yield call('end', { answer: 'investigation complete' });
        }
      } else if (last.content === 'investigate') yield call('evidence');
      else if (last.role === 'tool' && last.callId === 'evidence') yield call('conversation_create', { key: 'worker', target: 'probe', material: 'inspect' });
      else if (last.content === 'use correction') {
        continued.resolve(messages.map(m => m.content));
        yield { type: 'result', text: 'complete answer', stop: 'stop', usage: { input: 15, output: 3 }, finalFields: ['input', 'output'] };
      } else {
        yield { type: 'usage', usage: { input: 10 }, finalFields: ['input'] };
        yield { type: 'delta', kind: 'text', text: 'obsolete preview' };
        slow.resolve();
        await release.promise;
        yield { ...call('evidence'), text: 'obsolete answer' };
      }
    } },
  });
  return { server, slow, sent, release, finishChild, continued, trace };
}

for (const child of [true, false]) {
  test(child ? 'interrupt milestone with live child' : 'interrupt milestone with unclaimed cold recovery', { timeout: 10_000 }, async t => {
    const root = mkdtempSync(join(tmpdir(), 'solaris-g-'));
    const live = join(root, 'live');
    const cold = join(root, 'cold');
    const driver = scenario(live);
    const hosts = [driver.server];
    t.after(async () => {
      driver.release.resolve(); driver.finishChild.resolve();
      try { for (const host of hosts) await host.close(); } finally { rmSync(root, { force: true, recursive: true }); }
    });
    const identity = { channel: 'chat', sessionId: randomUUID(), principal: { namespace: 'test', id: 'reader' } };
    const session = driver.server.createSession(identity);
    const original = await session.submit('root', child ? 'investigate' : 'hold');
    await driver.slow.promise;
    if (child) await driver.sent.promise;
    assert.match(JSON.stringify(session.activity().partials), /obsolete preview/);
    const turnId = session.findInput('root')!.turnId!;
    await assert.rejects(session.submit('fix', 'use correction', { mode: 'interrupt', turnId, submitter: identity.principal }), { code: 'unsupported-capability', status: 400 });
    const fix = await session.submit('fix', 'use correction', { mode: 'interrupt', turnId });
    await assert.rejects(session.submit('fix', 'ignored', { submitter: identity.principal }), { code: 'submitter-conflict', status: 409 });
    const pending = session.findInput('fix')!;
    assert.deepEqual([pending.status, pending.progress.phase, pending.delivery, pending.turnId], ['accepted', 'pending', 'pending', turnId]);
    assert.equal(pending.output, undefined);
    assert.equal(session.usage({ requestId: 'fix' }).totals.attempts, 0);
    assert.doesNotMatch(JSON.stringify(session.activity()), /obsolete preview/);
    const conversationId = session.activity().conversations.find(c => c.generation === 0)!.conversationId;
    assert.throws(() => session.toolFacts({ requestId: 'fix', conversationId }), { code: 'investigation-forbidden', status: 403 });
    let page = session.messages({ limit: 1 });
    let cursor: string | undefined;
    while (page.messages[0]?.kind !== 'interrupt') {
      assert.ok(page.nextCursor);
      cursor = page.nextCursor;
      page = session.messages({ limit: 1, cursor });
    }
    const notes = page.messages;
    assert.deepEqual(notes.map(m => [m.role, m.content, m.requestId]), [['system', notice, 'fix']]);
    if (!child) cpSync(live, cold, { recursive: true, filter: file => !file.includes('.solaris-agent.lock') });
    driver.release.resolve();
    const messages = await driver.continued.promise;
    assert.ok(!messages.join('\n').includes(notice));
    if (child) {
      const finding = messages.findIndex(m => m.includes('child finding'));
      assert.ok(finding >= 0 && finding < messages.indexOf('use correction'));
      assert.equal(session.view().active, true);
      driver.finishChild.resolve();
    }
    const expected = { status: 'completed', output: 'complete answer' };
    assert.deepEqual(await fix.wait(), expected);
    assert.deepEqual(await original.wait(), expected);
    await session.whenIdle();
    assert.equal(driver.trace.executions, Number(child));
    assert.equal(session.findInput('fix')!.output, expected.output);
    assert.deepEqual(session.messages().messages.filter(m => m.kind === 'interrupt'), notes);
    assert.doesNotMatch(JSON.stringify(session.messages()), /obsolete/);
    assert.equal(session.activity().requests.filter(r => r.status === 'cancelled').length, 1);
    const usage = session.usage({ requestId: 'fix' }).totals;
    assert.deepEqual([usage.tokens.input.observed, usage.tokens.output.observed], [25, 3]);
    await driver.server.close();
    const reopened = scenario(child ? live : cold);
    hosts.push(reopened.server);
    const restored = reopened.server.openSession(identity);
    const replay = await restored.submit('fix', 'ignored');
    assert.deepEqual(restored.messages().messages.filter(m => m.kind === 'interrupt'), notes);
    assert.deepEqual(restored.messages({ limit: 1, cursor }).messages, notes);
    assert.equal(reopened.trace.calls, 0);
    if (!child) {
      assert.equal(restored.findInput('fix')!.delivery, 'pending');
      assert.equal(restored.recover(), true);
    }
    assert.deepEqual(await replay.wait(), expected);
    assert.equal(reopened.trace.calls, Number(!child));
  });
}
