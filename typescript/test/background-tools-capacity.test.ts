import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER, type ToolStep } from './fakes.js';

function call(id: string, name: string, args: Record<string, unknown> = {}): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function receiptOf(request: ModelRequest, callId: string): string {
  const receipts = request.payload.messages.flatMap(message =>
    message.role === 'tool' && message.callId === callId ? [message.content] : []);
  assert.equal(receipts.length, 1, `exactly one model receipt for ${callId}`);
  return receipts[0];
}

function jsonReceiptOf(request: ModelRequest, callId: string): Record<string, unknown> {
  const body: unknown = JSON.parse(receiptOf(request, callId));
  assert.ok(typeof body === 'object' && body !== null && !Array.isArray(body));
  return body as Record<string, unknown>;
}

function taskIdOf(request: ModelRequest): string {
  const { status, taskId } = jsonReceiptOf(request, 'start');
  assert.equal(status, 'backgrounded');
  assert.ok(typeof taskId === 'string');
  return taskId;
}

test('a detached task holds session capacity across turns until its result is collected', { timeout: 20_000 }, async t => {
  const gate = Promise.withResolvers<void>();
  let executions = 0;
  let originalFinished = false;
  let lookups = 0;
  const work = defineTool({
    name: 'work', description: 'Perform background-capable work.',
    parameters: { type: 'object', properties: { hold: { type: 'boolean' } }, required: ['hold'] },
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 60_000, allowDetach: true },
    execute: async ({ hold }: { hold: boolean }) => {
      executions += 1;
      if (hold) {
        await gate.promise;
        originalFinished = true;
      }
      return { value: hold ? 'original' : 'replacement' };
    },
  });
  const lookup = defineTool({
    name: 'lookup', description: 'Look up an independent value.', parameters: { type: 'object' },
    execute: () => {
      lookups += 1;
      return { found: true };
    },
  });

  const steps: readonly ((request: ModelRequest) => ToolStep)[] = [
    () => ({ toolCalls: [call('start', 'work', { hold: true })] }),
    request => ({ toolCalls: [call('detach', 'background_task', { action: 'detach', taskId: taskIdOf(request) })] }),
    () => ({ text: 'detached' }),
    () => ({ toolCalls: [call('at-capacity', 'work', { hold: false }), call('lookup', 'lookup')] }),
    () => ({ text: 'capacity checked' }),
    request => ({ toolCalls: [call('collect', 'background_task', {
      action: 'wait', taskIds: [taskIdOf(request)], timeoutMs: 5_000,
    })] }),
    () => ({ text: 'collected' }),
    () => ({ toolCalls: [call('after-release', 'work', { hold: false })] }),
    () => ({ text: 'replacement finished' }),
  ];
  const requests: ModelRequest[] = [];
  const protocol: ProviderProtocol = {
    async *stream(request) {
      const step = steps[requests.length];
      assert.ok(step, 'unexpected model request');
      requests.push(request);
      const { text = '', toolCalls } = step(request);
      yield toolCalls === undefined
        ? { type: 'result', text, stop: 'stop' }
        : { type: 'result', text, stop: 'tools', toolCalls };
    },
  };
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-background-capacity-'));
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
      tools: ['work', 'lookup'], limits: { maxConcurrentTools: 2 },
      background: { maxTasks: 1, allowDetach: true },
    })],
    providers: [PROVIDER], registeredTools: [work, lookup],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  });
  t.after(async () => {
    gate.resolve();
    try {
      await server.close();
    } finally {
      rmSync(dataDir, { recursive: true, force: true });
    }
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });

  async function runTurn(id: string, input: string, output: string): Promise<ModelRequest> {
    const submission = await session.submit(id, input);
    assert.deepEqual(await submission.wait(), { status: 'completed', output });
    await session.whenIdle();
    const request = requests.at(-1);
    assert.ok(request);
    return request;
  }

  const first = await runTurn('first', 'Start and detach the work.', 'detached');
  const taskId = taskIdOf(first);
  const detach = jsonReceiptOf(first, 'detach');
  assert.deepEqual([detach.taskId, detach.status, detach.retention], [taskId, 'running', 'session']);
  assert.equal(executions, 1);

  const second = await runTurn('second', 'Start another job and run the lookup.', 'capacity checked');
  assert.equal(originalFinished, false);
  assert.equal(executions, 1, 'the full quota prevented a second host execution');
  assert.equal(lookups, 1);
  assert.match(receiptOf(second, 'at-capacity'), /^background-capacity: /);
  assert.deepEqual(jsonReceiptOf(second, 'lookup'), { found: true });
  const batchReceipts = second.payload.messages.flatMap(message =>
    message.role === 'tool' ? [message.callId] : []).slice(-2);
  assert.deepEqual(batchReceipts, ['at-capacity', 'lookup']);

  gate.resolve();
  const third = await runTurn('third', 'Wait for the detached work and collect it.', 'collected');
  const collected = jsonReceiptOf(third, 'collect');
  assert.equal(collected.reason, 'terminal');
  assert.deepEqual(collected.result, { state: 'available', value: { value: 'original' } });
  assert.equal(originalFinished, true);
  assert.equal(executions, 1);

  const fourth = await runTurn('fourth', 'Start another job now.', 'replacement finished');
  assert.deepEqual(jsonReceiptOf(fourth, 'after-release'), { value: 'replacement' });
  assert.equal(executions, 2, 'the collected task freed a slot');
  const history = session.messages().messages;
  const calls = history.flatMap(message => message.toolCalls ?? []);
  const receipts = history.filter(message => message.role === 'tool');
  assert.deepEqual(receipts.map(({ callId, callRef }) => [callId, callRef]), calls.map(({ id, callRef }) => [id, callRef]));
  assert.deepEqual(receipts.filter(message => message.isError).map(message => message.callId), ['at-capacity']);
});
