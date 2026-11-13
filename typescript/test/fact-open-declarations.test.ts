/** Unsafe dispatch accounts for every declared call before external work. */
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import { toolFacts } from '../src/core/surface/facts.js';
import type { CallRecord } from '../src/core/tool/records.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { captureHistory } from '../src/session/history.js';
import type { HistorySnapshot } from '../src/session/history.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

const scope = { requestId: 'r1', conversationId: 'main' };
const declaration = (callRef: string, name = 'first') => ({ callRef, id: `provider-${callRef}`, name, arguments: '{}' });
function prefix(): Map<string, unknown> {
  return new Map<string, unknown>([
    ['session', { kind: 'interactive' }], ['conversation', { conversationId: 'main' }],
    ['input:r1', { requestId: 'r1', status: 'included', turnId: 't1' }],
    ['turn:t1', { turnId: 't1', requestId: 'r1', status: 'running' }],
    ['request:q1', { purpose: 'answer', owner: { submissionId: 'r1', turnId: 't1', conversationKey: 'conversation' } }],
    ['call:current', { callRef: 'current', name: 'first', rawArguments: '{}', prepared: {}, status: 'running', turnId: 't1', requestId: 'r1' }],
    ['message:2', { index: 2, role: 'assistant', turnId: 't1', toolCalls: [declaration('current'), declaration('future', 'second')] }],
  ]);
}
const corrupt = (value: unknown) => value instanceof ServiceError && value.code === 'corrupt-session' && value.status === 503;

test('a synthetic missing-call prefix is corrupt; the native unsafe writer does not produce it', () => {
  const records = prefix();
  const before = structuredClone(records);
  assert.throws(() => toolFacts(records, 7, { scope, runtime: { activeToolCalls: ['current'] } }), corrupt);
  assert.throws(() => toolFacts(records, 7, { scope }), corrupt);
  assert.deepEqual(records, before);
  assert.equal(records.has('call:future'), false);
});

function accountForFuture(records: Map<string, unknown>): void {
  records.set('call:future', { callRef: 'future', name: 'second', rawArguments: '{}', prepared: null, status: 'running', turnId: 't1', requestId: 'r1' });
}

test('an existing foreign or corrupt call is not an unexplained future declaration', () => {
  for (const value of [
    { callRef: 'future', name: 'second', rawArguments: '{}', prepared: {}, status: 'running', turnId: 'foreign', requestId: 'r2' },
    { callRef: 'wrong', name: 'second', rawArguments: '{}', status: 'running', turnId: 't1', requestId: 'r1' },
    undefined,
  ]) {
    const records = prefix();
    records.set('call:future', value);
    assert.throws(() => toolFacts(records, 7, { scope }), corrupt);
  }
});

test('selected call identity mismatches and unowned receipts remain corrupt with fully accounted declarations', () => {
  for (const patch of [
    { index: 2, role: 'assistant', turnId: 'foreign', toolCalls: [declaration('current'), declaration('future', 'second')] },
    { index: 2, role: 'assistant', turnId: 't1', toolCalls: [declaration('current', 'wrong'), declaration('future', 'second')] },
  ]) {
    const records = prefix();
    accountForFuture(records);
    records.set('message:2', patch);
    assert.throws(() => toolFacts(records, 7, { scope }), corrupt);
  }
  const records = prefix();
  accountForFuture(records);
  records.set('message:3', { index: 3, role: 'tool', turnId: 't1', callRef: 'unowned', name: 'second', isError: false });
  assert.throws(() => toolFacts(records, 7, { scope }), corrupt);
});

test('unknown declarations and receipts in another history do not expand the selected scope', () => {
  const records = prefix();
  accountForFuture(records);
  records.set('message:other:2', { index: 2, role: 'assistant', turnId: 'other', toolCalls: [declaration('other')] });
  records.set('message:other:3', { index: 3, role: 'tool', turnId: 'other', callRef: 'other', name: 'first', isError: false });
  assert.deepEqual(toolFacts(records, 7, { scope }).items.map(item => item.callRef), ['current', 'future']);
});

test('unsafe dispatch accounts for every declared call before external work and preserves fixed facts', { timeout: 5000 }, async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-fact-open-'));
  let session: Session;
  let fixed: HistorySnapshot | undefined;
  let firstRef = '';
  let futureRef = '';
  let readError: unknown;
  const executed: string[] = [];
  const first = defineTool({ name: 'first', description: 'First.', parameters: { type: 'object' }, replay: 'unsafe', execute: (_args, context) => {
    try {
      executed.push('first');
      firstRef = context.callRef;
      fixed = captureHistory(session);
      const assistant = [...fixed.records].find(([id, value]) => id.startsWith('message:') && typeof value === 'object' && value !== null && 'role' in value && value.role === 'assistant' && 'toolCalls' in value)?.[1] as { toolCalls: { callRef: string; name: string }[] };
      assert.deepEqual(assistant.toolCalls.map(entry => entry.name), ['first', 'second']);
      futureRef = assistant.toolCalls[1].callRef;
      const current = fixed.records.get(`call:${firstRef}`) as CallRecord;
      const future = fixed.records.get(`call:${futureRef}`) as CallRecord;
      assert.deepEqual([current.status, current.prepared], ['running', {}]);
      assert.deepEqual([future.status, future.prepared], ['running', null]);
      assert.deepEqual([...session.activeToolCalls], [firstRef]);
      const live = toolFacts(fixed.records, fixed.untilCommit, { scope, runtime: { activeToolCalls: [...session.activeToolCalls] } });
      assert.deepEqual(Object.fromEntries(live.items.map(item => [item.callRef, item.status])), { [firstRef]: 'running', [futureRef]: 'not-executed' });
      const cold = toolFacts(fixed.records, fixed.untilCommit, { scope });
      assert.deepEqual(Object.fromEntries(cold.items.map(item => [item.callRef, item.status])), { [firstRef]: 'unknown', [futureRef]: 'not-executed' });
      return { first: true };
    } catch (error) {
      readError = error;
      throw error;
    }
  } });
  const second = defineTool({ name: 'second', description: 'Second.', parameters: { type: 'object' }, replay: 'unsafe', execute: () => {
    executed.push('second');
    return { second: true };
  } });
  const protocol = new ScriptedProtocol([{ toolCalls: [{ id: 'a', name: 'first', arguments: '{}' }, { id: 'b', name: 'second', arguments: '{}' }] }, { text: 'done' }]);
  const channel = defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Main.', tools: ['first', 'second'] });
  const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [first, second], authorize: () => true, resolveCredential: () => 'secret', protocol }) as AgentServer;
  t.after(async () => { await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  session = server.createSession({ channel: 'chat', sessionId: '00000000-0000-4000-8000-000000000001', principal: PRINCIPAL });
  const result = await (await session.submit('r1', 'go')).wait();
  assert.ifError(readError);
  assert.equal(result.status, 'completed');
  assert.deepEqual(executed, ['first', 'second']);
  assert.ok(fixed);
  assert.deepEqual(Object.fromEntries(toolFacts(fixed.records, fixed.untilCommit, { scope }).items.map(item => [item.callRef, item.status])), { [firstRef]: 'unknown', [futureRef]: 'not-executed' });
  assert.deepEqual((fixed.records.get(`call:${futureRef}`) as CallRecord).prepared, null);
  const closed = captureHistory(session);
  assert.deepEqual(Object.fromEntries(toolFacts(closed.records, closed.untilCommit, { scope }).items.map(item => [item.name, item.status])), { first: 'completed', second: 'completed' });
  assert.equal((closed.records.get(`call:${futureRef}`) as CallRecord).status, 'succeeded');
});
