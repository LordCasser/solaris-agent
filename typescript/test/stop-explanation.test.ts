/** Stop-explanation projection for the turn that follows a cancelled one.

    The note is a model-payload projection of persisted turn facts. It is not a
    committed message, a forged assistant answer, or a replay of discarded input.
 */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';

import { defineTool } from '../src/index.js';
import { sourceMessages } from '../src/core/context/compaction.js';
import { buildInteractiveMessages, isStopExplanation } from '../src/core/context/messages.js';
import type { HistoryMessage } from '../src/core/context/messages.js';
import type { ModelMessage } from '../src/llm/types.js';
import { checkedTimeline } from '../src/records/timeline.js';
import { path } from '../src/session/facts.js';
import { captureHistory, readContext } from '../src/session/history.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { makeInteractiveServer, makeToolsServer, PendingProtocol, PRINCIPAL, ScriptedProtocol, ScriptProtocol } from './fakes.js';

function table(entries: Record<string, unknown>): Map<string, unknown> {
  return new Map(Object.entries(entries));
}

function history(): HistoryMessage[] {
  return [
    { role: 'system', content: 'prefix' },
    { role: 'user', content: 'question-1', turnId: 't1' },
    {
      role: 'assistant', content: 'partial', turnId: 't1', responseRef: 'req-1',
      blocks: [{ type: 'reasoning', text: 'think' }, { type: 'text', text: 'partial' }],
      toolCalls: [{ callRef: 'c1', id: 'call_1', name: 'echo', arguments: '{}' }],
    },
    {
      role: 'tool', turnId: 't1', callRef: 'c1', isError: true,
      content: '{"error":{"code":"cancelled","message":"Tool error: cancelled.","details":{"phase":"execute"}}}',
    },
    { role: 'user', content: 'question-3', turnId: 't2' },
  ];
}

function turns(): Map<string, unknown> {
  return table({
    t1: { turnId: 't1', requestId: 'r1', status: 'cancelled', code: 'cancelled', output: 'CANDIDATE-ANSWER' },
    t2: { turnId: 't2', requestId: 'r3', status: 'running' },
  });
}

function calls(): Map<string, unknown> {
  return table({
    c1: { callRef: 'c1', turnId: 't1', status: 'failed', error: { code: 'cancelled', message: 'Tool error: cancelled.', details: { phase: 'execute' } } },
  });
}

test('a cancelled turn projects one stop note and keeps committed identity', () => {
  const source = history();
  const before = structuredClone(source);
  const baseline = buildInteractiveMessages(source);
  const projected = buildInteractiveMessages(source, turns(), calls());
  assert.deepEqual(projected.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'system', 'user']);
  const note = projected[4];
  assert.deepEqual(note, { role: 'system', content: '停止说明 turnId=t1 code=cancelled stopReceipts=1' });
  assert.deepEqual(Object.keys(note), ['role', 'content']);
  assert.equal(JSON.stringify(projected).includes('CANDIDATE-ANSWER'), false);
  assert.equal(JSON.stringify(projected).includes('DISCARDED-INPUT'), false);
  assert.deepEqual(projected.slice(0, 4), baseline.slice(0, 4));
  assert.deepEqual(projected[5], baseline[4]);
  assert.equal(JSON.stringify(projected[2]).includes('req-1'), true);
  assert.deepEqual(source, before);
});

test('normal, failed, running, and unpaired history insert no stop note', () => {
  const source = history();
  const baseline = buildInteractiveMessages(source);
  const completed = table({
    t1: { turnId: 't1', status: 'completed', code: 'cancelled' },
    t2: { turnId: 't2', status: 'running' },
  });
  const failed = table({
    t1: { turnId: 't1', status: 'failed', code: 'result-unknown' },
    t2: { turnId: 't2', status: 'running' },
  });
  const running = table({
    t1: { turnId: 't1', status: 'running' },
    t2: { turnId: 't2', status: 'running' },
  });
  const unpaired = history();
  unpaired.splice(3, 1);
  assert.deepEqual(buildInteractiveMessages(source), baseline);
  assert.deepEqual(buildInteractiveMessages(source, completed, calls()), baseline);
  assert.deepEqual(buildInteractiveMessages(source, failed, calls()), baseline);
  assert.deepEqual(buildInteractiveMessages(source, running, calls()), baseline);
  assert.deepEqual(buildInteractiveMessages(unpaired, turns(), calls()), buildInteractiveMessages(unpaired));
  assert.deepEqual(buildInteractiveMessages(source.slice(0, 2), turns()).map(message => message.role), ['system', 'user']);
});

test('details and plain receipts count by the committed call error, not the body', () => {
  const source: HistoryMessage[] = [
    { role: 'system', content: 'prefix' },
    {
      role: 'assistant', turnId: 't1', content: '',
      toolCalls: [
        { callRef: 'stop-json', id: 'a', name: 'echo', arguments: '{}' },
        { callRef: 'stop-text', id: 'b', name: 'echo', arguments: '{}' },
        { callRef: 'other', id: 'c', name: 'echo', arguments: '{}' },
        { callRef: 'ok', id: 'd', name: 'echo', arguments: '{}' },
        { callRef: 'orphan', id: 'e', name: 'echo', arguments: '{}' },
      ],
    },
    { role: 'tool', turnId: 't1', callRef: 'stop-json', isError: true, content: '{"error":{"code":"cancelled","details":{"why":"x"}}}' },
    { role: 'tool', turnId: 't1', callRef: 'stop-text', isError: true, content: 'Tool error: cancelled.' },
    { role: 'tool', turnId: 't1', callRef: 'other', isError: true, content: '{"error":{"code":"cancelled","details":{"why":"x"}}}' },
    { role: 'tool', turnId: 't1', callRef: 'ok', isError: false, content: 'ok' },
    { role: 'tool', turnId: 't1', callRef: 'orphan', isError: true, content: '{"error":{"code":"cancelled","details":{"why":"x"}}}' },
    { role: 'user', turnId: 't2', content: 'next' },
  ];
  const recorded = table({
    'stop-json': { callRef: 'stop-json', error: { code: 'cancelled', details: { why: 'x' } } },
    'stop-text': { callRef: 'stop-text', error: { code: 'cancelled' } },
    other: { callRef: 'other', error: { code: 'tool-failed', details: { why: 'x' } } },
    ok: { callRef: 'ok', error: { code: 'cancelled' } },
  });
  const recordedTurns = table({
    t1: { turnId: 't1', status: 'cancelled' },
    t2: { turnId: 't2', status: 'running' },
  });
  const projected = buildInteractiveMessages(source, recordedTurns, recorded);
  const note = projected.slice(1).find(message => message.role === 'system');
  assert.deepEqual(note, { role: 'system', content: '停止说明 turnId=t1 code=cancelled stopReceipts=2' });
});

test('only the cancelled turn adjacent to the current one is explained', () => {
  const source: HistoryMessage[] = [
    { role: 'system', content: 'prefix' },
    { role: 'user', content: 'old', turnId: 't0' },
    { role: 'user', content: 'mid', turnId: 't1' },
    { role: 'user', content: 'new', turnId: 't2' },
  ];
  const recorded = table({
    t0: { turnId: 't0', status: 'cancelled' },
    t1: { turnId: 't1', status: 'cancelled', code: '' },
    t2: { turnId: 't2', status: 'running' },
  });
  const projected = buildInteractiveMessages(source, recorded);
  const notes = projected.slice(1).filter(message => message.role === 'system');
  assert.deepEqual(notes.map(message => message.content), ['停止说明 turnId=t1 code=cancelled stopReceipts=0']);
  recorded.set('t1', { turnId: 't1', status: 'completed' });
  assert.deepEqual(buildInteractiveMessages(source, recorded), buildInteractiveMessages(source));
});

test('rebuilding the same history is byte-identical and does not keep the note', () => {
  const source = history();
  const recorded = turns();
  const recordedCalls = calls();
  const first = buildInteractiveMessages(source, recorded, recordedCalls);
  const second = buildInteractiveMessages(source, recorded, recordedCalls);
  assert.equal(JSON.stringify(first), JSON.stringify(second));
  assert.notEqual(first, second);
  assert.equal(source.some(message => message.content.startsWith('停止说明')), false);
});

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

function cleanup(t: TestContext, dataDir: string): AgentServer[] {
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return servers;
}

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const text = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function turnIdOf(lines: JournalLine[], requestId: string): string {
  const input = lines.flatMap(line => line.changes).filter(change => change.id === `input:${requestId}`).at(-1)?.value;
  assert.ok(input !== undefined && typeof input.turnId === 'string');
  return input.turnId;
}

test('cold reopen projects the cancelled turn and leaves discarded input out', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stop-note-'));
  const servers = cleanup(t, dataDir);
  const sessionId = randomUUID();
  const held = new PendingProtocol({ swallowCancel: true, text: 'CANDIDATE-ANSWER' });
  const server = makeInteractiveServer(dataDir, held);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  const first = await session.submit('r1', 'question-1');
  await held.started.promise;
  const queued = await session.submit('r2', 'DISCARDED-INPUT');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await queued.wait(), { status: 'discarded', code: 'cancelled' });
  held.release();
  await server.close();
  const protocol = new ScriptProtocol({ answer: () => 'fresh' });
  const reopened = makeInteractiveServer(dataDir, protocol);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await restored.submit('r3', 'question-3')).wait(), { status: 'completed', output: 'fresh' });
  const payload = protocol.requests[0].payload.messages;
  assert.deepEqual(payload.map(message => message.role), ['system', 'user', 'system', 'user']);
  const turnId = turnIdOf(journalLines(dataDir, restored), 'r1');
  assert.deepEqual(payload[2], { role: 'system', content: `停止说明 turnId=${turnId} code=cancelled stopReceipts=0` });
  assert.deepEqual([payload[1].content, payload[3].content], ['question-1', 'question-3']);
  const body = JSON.stringify(payload);
  assert.equal(body.includes('DISCARDED-INPUT'), false);
  assert.equal(body.includes('CANDIDATE-ANSWER'), false);
  assert.equal(payload[2].content.includes('question-1'), false);
  const visible = restored.messages().messages.map(message => message.content).join('\n');
  assert.equal(visible.includes('停止说明'), false);
  assert.equal(visible.includes('DISCARDED-INPUT'), false);
});

test('a closed tool batch counts stop receipts from the call record', async t => {
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const ran: string[] = [];
  const slow = defineTool({
    name: 'slow',
    description: 'Wait until released.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    execute: async () => {
      entered.resolve();
      await release.promise;
      ran.push('slow');
      return { echoed: 'late' };
    },
  });
  const echo = defineTool({
    name: 'echo',
    description: 'Echo the query.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    execute: () => {
      ran.push('echo');
      return { echoed: 'ran' };
    },
  });
  const protocol = new ScriptedProtocol([
    { toolCalls: [
      { id: 'c1', name: 'slow', arguments: '{"query":"hang"}' },
      { id: 'c2', name: 'echo', arguments: '{"query":"next"}' },
    ] },
    { text: 'fresh' },
  ]);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stop-note-'));
  const servers = cleanup(t, dataDir);
  const server = makeToolsServer(dataDir, protocol, { tools: [slow, echo], channelTools: ['slow', 'echo'] });
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = await session.submit('r1', 'question-1');
  await entered.promise;
  const cancelling = session.cancel();
  await Promise.race([cancelling, delay(2_000)]);
  release.resolve();
  await delay(50);
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await (await session.submit('r2', 'question-2')).wait(), { status: 'completed', output: 'fresh' });
  const payload = protocol.requests[1].payload.messages;
  assert.deepEqual(payload.map(message => message.role), ['system', 'user', 'assistant', 'tool', 'tool', 'system', 'user']);
  const turnId = turnIdOf(journalLines(dataDir, session), 'r1');
  assert.deepEqual(payload[5], { role: 'system', content: `停止说明 turnId=${turnId} code=cancelled stopReceipts=1` });
  assert.equal(payload[5].content.includes('question-1'), false);
  assert.deepEqual(ran, ['slow']);
  assert.equal(session.messages().messages.some(message => message.content.includes('停止说明')), false);
});

test('reading the next frozen answer ignores the stop note and keeps the original sources', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stop-note-'));
  const servers = cleanup(t, dataDir);
  const held = new PendingProtocol({ swallowCancel: true, text: 'CANDIDATE-ANSWER' });
  const server = makeInteractiveServer(dataDir, held);
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = await session.submit('r1', 'question-1');
  await held.started.promise;
  const queued = await session.submit('r2', 'DISCARDED-INPUT');
  assert.deepEqual(await session.cancel(), { status: 'cancelled' });
  assert.deepEqual(await first.wait(), { status: 'cancelled' });
  assert.deepEqual(await queued.wait(), { status: 'discarded', code: 'cancelled' });
  held.release();
  await server.close();
  const protocol = new ScriptProtocol({ answer: () => 'fresh' });
  const reopened = makeInteractiveServer(dataDir, protocol);
  servers.push(reopened);
  const restored = reopened.createSession({ channel: 'chat', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.deepEqual(await (await restored.submit('r3', 'question-3')).wait(), { status: 'completed', output: 'fresh' });
  const answers = [...restored.journal.records].flatMap(([id, value]) => {
    if (!id.startsWith('request:') || !isRecord(value) || value.purpose !== 'answer' || !Array.isArray(value.messages)) return [];
    const messages = value.messages.filter(isMessage);
    if (!messages.some(isStopExplanation)) return [];
    return [{ ref: id.slice('request:'.length), messages }];
  });
  assert.equal(answers.length, 1);
  const { ref, messages } = answers[0];
  assert.equal(messages.filter(isStopExplanation).length, 1);
  assert.equal(restored.response(ref).text, 'fresh');
  const request = restored.journal.records.get(`request:${ref}`);
  assert.ok(isRecord(request) && isRecord(request.historySource));
  const source = request.historySource;
  assert.equal(typeof source.untilCommit, 'number');
  assert.equal(typeof source.conversationKey, 'string');
  assert.equal(typeof source.conversationId, 'string');
  assert.ok(source.branchId === null || typeof source.branchId === 'string');
  assert.ok(source.head === null || typeof source.head === 'string');
  const snapshot = path(
    restored,
    checkedTimeline(restored.journal.records),
    source.branchId as string | null,
    source.untilCommit as number,
    source.head === null ? undefined : source.head as string,
  );
  const prepared = readContext(restored, snapshot, source.conversationKey as string);
  const selected = sourceMessages(snapshot.records, prepared.original, messages, source.conversationId as string);
  assert.deepEqual(selected, prepared.original);
  assert.deepEqual(selected.filter(message => message.role === 'user').map(message => message.content), ['question-1', 'question-3']);
  assert.equal(selected.some(message => message.content.includes('停止说明') || message.content.includes('DISCARDED-INPUT') || message.content === 'fresh'), false);
  const later = readContext(restored, captureHistory(restored));
  const extended = sourceMessages(later.records, later.original, messages, source.conversationId as string);
  assert.deepEqual(extended.map(message => [message.role, message.content]), selected.map(message => [message.role, message.content]));
  assert.equal(later.original.some(message => message.content === 'fresh'), true);
});

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function isMessage(value: unknown): value is ModelMessage {
  return isRecord(value) && (value.role === 'system' || value.role === 'user' || value.role === 'assistant' || value.role === 'tool');
}
