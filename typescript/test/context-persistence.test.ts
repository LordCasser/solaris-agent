import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { createHash } from 'node:crypto';
import { defineInteractiveChannel } from '../src/index.js';
import type { InteractiveConfig, ModelPayload } from '../src/index.js';
import { setup, owner, role, provider, deferred } from './workflow-fixture.js';

const chat = (options: Partial<InteractiveConfig> = {}) => defineInteractiveChannel({
  name: 'investigation', version: '1', conversation: role,
  limits: { timeoutMs: 20_000, requestTimeoutMs: 10_000 }, ...options,
});
const path = (dir: string, id: string) => join(dir, 'investigation', 'sessions', id, 'main.jsonl');
const nonSystem = (messages: ModelPayload['messages']) => messages.filter(message => message.role !== 'system').map(message => [message.role, message.content] as [string, string]);
const summary = (pairs: [string, string][]) => pairs.map(([role, content]) => [role, content.length, createHash('sha256').update(content).digest('hex')]);

test('large multi-turn history uses immutable message records and frozen request prefixes', async t => {
  const input = (index: number) => `input-${index}:` + 'i'.repeat(20_000);
  const answer = 'a'.repeat(80_000);
  const payloads: ModelPayload[] = [];
  const protocol = { async *stream(request: { payload: ModelPayload }) {
    payloads.push(request.payload);
    yield { type: 'result' as const, text: payloads.length <= 8 ? answer : 'small-answer', stop: 'stop' as const };
  } };
  const longRole = { ...role, sampling: { maxOutputTokens: 32_768 } };
  const f = await setup(t, {
    channels: [chat({ conversation: longRole })],
    providers: [{ ...provider, models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 32_768 }] }],
    protocol,
  });
  const s = await f.create();
  const expected: [string, string][] = [];
  for (let index = 1; index <= 8; index++) {
    const text = input(index);
    assert.equal((await (await s.submit({branchId:'main', requestId: `q${index}`, content: text })).wait()).status, 'completed');
    expected.push(['user', text], ['assistant', answer]);
  }
  assert.ok(expected.reduce((total, [, content]) => total + Buffer.byteLength(content), 0) > 520_000);
  const file = path(f.dataDir, s.sessionId);
  const afterLongTurns = Buffer.byteLength(await readFile(file));
  await f.core.close();
  const reopened = await f.open();
  await reopened.recover();
  const restored = await reopened.openSession({ channel: 'investigation', sessionId: s.sessionId, principal: owner });
  assert.equal((await (await restored.submit({branchId:'main', requestId: 'q9', content: 'small-input' })).wait()).status, 'completed');
  expected.push(['user', 'small-input'], ['assistant', 'small-answer']);

  const raw = await readFile(file, 'utf8');
  const lines = raw.trim().split('\n'), rows = lines.map(line => JSON.parse(line));
  const records = await f.records(s.sessionId);
  const conversation = records.get('conversation:main') as any;
  assert.equal('messages' in conversation, false);
  assert.equal(conversation.messageCount, 19);
  const messageIds = rows.flatMap(row => row.changes.map((change: any) => change.id).filter((id: string) => id.startsWith(`message:${conversation.id}:`)));
  assert.equal(messageIds.length, conversation.messageCount);
  assert.equal(new Set(messageIds).size, messageIds.length);
  const savedMessages = [...records.entries()]
    .filter(([id]) => id.startsWith(`message:${conversation.id}:`))
    .sort(([a], [b]) => Number(a.slice(a.lastIndexOf(':') + 1)) - Number(b.slice(b.lastIndexOf(':') + 1)))
    .map(([, value]: [string, any]) => [value.role, value.content] as [string, string]).filter(([role]) => role !== 'system');
  assert.deepEqual(summary(savedMessages), summary(expected));
  const requests = [...records.entries()].filter(([id]) => id.startsWith('request:')).map(([, value]) => value as any);
  assert.equal(requests.length, 9);
  assert.ok(requests.every(request => !('messages' in request.payload) && request.payload.history.id === conversation.id && Number.isSafeInteger(request.payload.history.count)));
  for (const row of rows) for (const change of row.changes) {
    if (change.id.startsWith('conversation:')) assert.equal('messages' in change.value, false);
    if (change.id.startsWith('request:')) assert.ok(!('messages' in change.value.payload) && change.value.payload.history);
  }
  assert.ok(Buffer.byteLength(raw) - afterLongTurns < 150_000, `reopened turn added ${Buffer.byteLength(raw) - afterLongTurns} bytes`);
  assert.ok(lines.every(line => Buffer.byteLength(line) <= 1024 * 1024));
  assert.deepEqual(summary(nonSystem(payloads[8].messages)), summary([...expected.slice(0, -2), ['user', 'small-input'] as [string, string]]));
  for (let index = 0; index < 8; index++) {
    const prefix = expected.slice(0, index * 2);
    assert.deepEqual(summary(nonSystem(payloads[index].messages)), summary([...prefix, ['user', input(index + 1)] as [string, string]]));
  }
});

test('close and recovery replay the frozen active prefix before including queued input', async t => {
  const started = deferred(), release = deferred();
  const payloads: ModelPayload[] = [];
  const protocol = { async *stream(request: { payload: ModelPayload }) {
    payloads.push(JSON.parse(JSON.stringify(request.payload)));
    if (payloads.length === 1) { started.resolve(); await release.promise; }
    yield { type: 'result' as const, text: payloads.length === 2 ? 'first-answer' : 'second-answer', stop: 'stop' as const };
  } };
  const f = await setup(t, {
    channels: [chat({ conversation: { ...role, sampling: { maxOutputTokens: 32_768 } } })],
    providers: [{ ...provider, models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 32_768 }] }],
    protocol,
  });
  const s = await f.create();
  await s.submit({branchId:'main', requestId: 'q1', content: 'first-input' });
  await started.promise;
  const queued = await s.submit({branchId:'main', requestId: 'q2', content: 'queued-input' });
  assert.equal(queued.input?.delivery, 'queued');
  const before = await f.records(s.sessionId);
  const originalRequest = [...before.entries()].find(([id]) => id.startsWith('request:'))![1] as any;
  const originalInput = before.get('input:q1') as any;
  const originalTurn = (before.get('conversation:main') as any).turn;
  const firstRequestRef = originalRequest.requestRef;
  await f.core.close();
  release.resolve();
  const reopened = await f.open();
  await reopened.recover();
  const restored = await reopened.openSession({ channel: 'investigation', sessionId: s.sessionId, principal: owner });
  assert.equal((await restored.submission('q1').wait()).status, 'completed');
  assert.equal((await restored.submission('q2').wait()).status, 'completed');

  assert.deepEqual(payloads[1], payloads[0]);
  const after = await f.records(s.sessionId);
  const requestAfter = after.get(`request:${firstRequestRef}`) as any;
  assert.equal(requestAfter.requestRef, firstRequestRef);
  assert.deepEqual(requestAfter.payload, originalRequest.payload);
  assert.equal(requestAfter.estimatedInputTokens, originalRequest.estimatedInputTokens);
  assert.equal(requestAfter.owner.deadlineAt, originalRequest.owner.deadlineAt);
  assert.equal((after.get('input:q1') as any).deadlineAt, originalInput.deadlineAt);
  assert.equal((after.get('turn:' + originalTurn.id) as any).deadlineAt, originalTurn.deadlineAt);
  assert.deepEqual([...after.entries()].filter(([id]) => id.startsWith('attempt:') && (after.get(id) as any).requestRef === firstRequestRef)
    .map(([, value]: [string, any]) => value.number), [1, 2]);
  assert.equal(nonSystem(payloads[1].messages).some(([, content]) => content === 'queued-input'), false);
  assert.deepEqual(nonSystem(payloads[2].messages), [['user', 'first-input'], ['assistant', 'first-answer'], ['user', 'queued-input']]);
  assert.equal(nonSystem(payloads[2].messages).filter(([, content]) => content === 'queued-input').length, 1);
});
