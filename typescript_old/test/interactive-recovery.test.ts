import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { appendFile, mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { defineInteractiveChannel } from '../src/index.js';
import type { ProviderProtocol } from '../src/types.js';
import { setup, owner, provider, readRecords, values } from './workflow-fixture.js';
import { readHistory, readPayload } from '../src/core/context/history.js';

function interactive() {
  return defineInteractiveChannel({
    name: 'investigation', version: '1',
    conversation: { model: (provider.id + '/' + 'text'), instructions: 'Answer from the supplied evidence.', sampling: { maxOutputTokens: 128 } },
    limits: { timeoutMs: 20_000, maxModelCalls: 4, maxQueuedInputs: 4 },
  });
}

async function crashAt(t: TestContext, point: 'stream' | 'completed') {
  const dataDir = await mkdtemp(join(tmpdir(), 'solaris-interactive-crash-'));
  const sessionId = randomUUID();
  const child = spawn(process.execPath, [fileURLToPath(new URL('./fixtures/interactive-crash-child.js', import.meta.url)), dataDir, sessionId, point], { stdio: ['ignore', 'pipe', 'pipe'] });
  let errors = '';
  child.stderr.on('data', chunk => { errors += String(chunk); });
  t.after(async () => { if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL'); await rm(dataDir, { recursive: true, force: true }); });
  const ready = new Promise<void>((resolve, reject) => {
    child.stdout.on('data', chunk => { if (String(chunk).includes('ready')) resolve(); });
    child.once('exit', code => reject(new Error(`Premature exit ${code}: ${errors}`)));
  });
  await Promise.race([ready, new Promise<never>((_, reject) => { const timer = setTimeout(() => reject(new Error('Child did not reach checkpoint')), 5_000); timer.unref(); })]);
  const exited = once(child, 'exit');
  child.kill('SIGKILL');
  await exited;
  return { dataDir, sessionId };
}

function lineCount(text: string) { return text.trim().split('\n').filter(Boolean).length; }

test('a stream crash reuses the active turn and request, drops partial text, then includes the queued input once', async t => {
  const { dataDir, sessionId } = await crashAt(t, 'stream');
  const before = await readRecords(dataDir, sessionId);
  const oldMain = before.get('conversation:main') as any;
  const oldTurnId = oldMain.turn.id, oldRequestRef = values(before, 'request:')[0].requestRef;
  const oldQ1 = before.get('input:q1') as any, oldQ2 = before.get('input:q2') as any;
  assert.equal(oldMain.key, 'main');
  assert.equal(oldQ1.delivery, 'included');
  assert.equal(oldQ2.delivery, 'queued');
  assert.equal(oldMain.turn.deadlineAt, oldQ1.deadlineAt);
  assert.equal(readHistory(before,{id:oldMain.id,count:oldMain.messageCount}).some(message => message.content.includes('uncommitted partial')), false);
  assert.equal(values(before, 'attempt:').filter((attempt: any) => attempt.requestRef === oldRequestRef).length, 1);

  const callsFile = join(dataDir, 'model-calls');
  const protocol: ProviderProtocol = { async *stream(request) {
    await appendFile(callsFile, 'call\n');
    const userMessages = request.payload.messages.filter(message => message.role === 'user');
    const lastUser = userMessages.at(-1)?.content ?? '';
    yield { type: 'result', text: lastUser === 'first question' ? 'first answer' : 'second answer', stop: 'stop' };
  } };
  const f = await setup(t, { dataDir, implementationHashes:{investigation:'c'.repeat(64)}, channels: [interactive()], protocol });
  const session = await f.core.openSession({ channel: 'investigation', sessionId, principal: owner });
  await session.resume();
  assert.deepEqual(await session.submission('q1').wait(), { status: 'completed', output: 'first answer' });
  assert.deepEqual(await session.submission('q2').wait(), { status: 'completed', output: 'second answer' });

  const after = await f.records(sessionId);
  const main = after.get('conversation:main') as any;
  const q1 = after.get('input:q1') as any, q2 = after.get('input:q2') as any;
  assert.equal(main.id, oldMain.id);
  assert.equal(main.key, 'main');
  assert.equal(values(after, 'conversation:').length, 1);
  assert.equal(q1.deadlineAt, oldQ1.deadlineAt);
  assert.equal(q2.deadlineAt, oldQ2.deadlineAt);
  assert.equal(after.get(`turn:${oldTurnId}`).id, oldTurnId);
  assert.equal((after.get(`turn:${oldTurnId}`) as any).deadlineAt, oldMain.turn.deadlineAt);
  assert.equal((after.get(`turn:${oldTurnId}`) as any).terminal.status, 'completed');
  assert.equal(q2.delivery, 'included');
  const messages=readHistory(after,{id:main.id,count:main.messageCount});
  assert.equal(messages.filter(message => message.role === 'user' && message.content === 'second question').length, 1);
  assert.deepEqual(messages.filter(message => message.role !== 'system').map(message => [message.role, message.content]), [
    ['user', 'first question'], ['assistant', 'first answer'], ['user', 'second question'], ['assistant', 'second answer'],
  ]);
  const requests = values(after, 'request:');
  const q1Request = requests.find((request: any) => request.requestRef === oldRequestRef);
  assert.ok(q1Request);
  assert.ok(requests.some((request: any) => request.owner?.material === 'second question' && readPayload(after,request.payload).messages.some(message => message.role === 'assistant' && message.content === 'first answer')));
  assert.equal(values(after, 'attempt:').filter((attempt: any) => attempt.requestRef === oldRequestRef).length, 2);
  assert.equal(lineCount(await readFile(callsFile, 'utf8')), 3);
  assert.equal(messages.some(message => message.content.includes('uncommitted partial')), false);
});

test('a crash after completion keeps the completed turn and runs only its already queued successor', async t => {
  const { dataDir, sessionId } = await crashAt(t, 'completed');
  const before = await readRecords(dataDir, sessionId);
  const oldMain = before.get('conversation:main') as any;
  const oldTurnId = oldMain.turn.id;
  const oldQ1 = before.get('input:q1') as any, oldQ2 = before.get('input:q2') as any;
  const oldQ1Request = values(before, 'request:').find((request: any) => request.owner?.material === 'first question');
  assert.equal(oldMain.turn.terminal.status, 'completed');
  assert.equal(oldQ1.terminal.status, 'completed');
  assert.equal(oldQ2.delivery, 'queued');

  const callsFile = join(dataDir, 'model-calls');
  const protocol: ProviderProtocol = { async *stream(request) {
    await appendFile(callsFile, 'call\n');
    const lastUser = request.payload.messages.filter(message => message.role === 'user').at(-1)?.content ?? '';
    yield { type: 'result', text: lastUser === 'first question' ? 'first answer' : 'second answer', stop: 'stop' };
  } };
  const f = await setup(t, { dataDir, implementationHashes:{investigation:'c'.repeat(64)}, channels: [interactive()], protocol });
  const session = await f.core.openSession({ channel: 'investigation', sessionId, principal: owner });
  await session.resume();
  assert.deepEqual(await session.submission('q1').wait(), { status: 'completed', output: 'first answer' });
  assert.deepEqual(await session.submission('q2').wait(), { status: 'completed', output: 'second answer' });

  const after = await f.records(sessionId);
  const main = after.get('conversation:main') as any;
  assert.equal(main.id, oldMain.id);
  assert.equal(values(after, 'conversation:').length, 1);
  assert.equal((after.get(`turn:${oldTurnId}`) as any).id, oldTurnId);
  assert.equal((after.get(`turn:${oldTurnId}`) as any).deadlineAt, oldMain.turn.deadlineAt);
  assert.equal((after.get(`turn:${oldTurnId}`) as any).terminal.status, 'completed');
  assert.equal((after.get('input:q1') as any).requestId, 'q1');
  assert.equal((after.get('input:q1') as any).deadlineAt, oldQ1.deadlineAt);
  assert.equal((after.get('input:q2') as any).requestId, 'q2');
  assert.equal((after.get('input:q2') as any).deadlineAt, oldQ2.deadlineAt);
  assert.equal((after.get('input:q2') as any).delivery, 'included');
  const q1After = values(after, 'request:').find((request: any) => request.requestRef === oldQ1Request?.requestRef)!;
  assert.ok(q1After.result);
  assert.equal(values(after, 'attempt:').filter((attempt: any) => attempt.requestRef === oldQ1Request?.requestRef).length, 1);
  assert.equal(lineCount(await readFile(callsFile, 'utf8')), 2);
  assert.deepEqual(readHistory(after,{id:main.id,count:main.messageCount}).filter(message => message.role !== 'system').map(message => [message.role, message.content]), [
    ['user', 'first question'], ['assistant', 'first answer'], ['user', 'second question'], ['assistant', 'second answer'],
  ]);
});
