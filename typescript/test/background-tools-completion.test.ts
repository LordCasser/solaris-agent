/** The public interactive turn waits for its handed-off work before accepting a final answer. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

test('the main completion gate waits without sampling and announces the terminal once', { timeout: 15_000 }, async t => {
  const workerRelease = Promise.withResolvers<void>();
  const candidateSent = Promise.withResolvers<void>();
  const requests: ModelRequest[] = [];
  const candidate = 'first candidate';
  const answer = 'answer after the task settled';
  const body = 'private task result';
  const callId = 'slow-call';
  let executions = 0;
  const protocol: ProviderProtocol = {
    async *stream(request): AsyncGenerator<ModelEvent> {
      requests.push(request);
      if (requests.length === 1) {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: callId, name: 'slow', arguments: '{}' }] };
      } else if (requests.length === 2) {
        candidateSent.resolve();
        yield { type: 'result', text: candidate, stop: 'stop' };
      } else {
        yield { type: 'result', text: answer, stop: 'stop' };
      }
    },
  };
  const slow = defineTool({
    name: 'slow', description: 'Run work until the host releases it.', parameters: { type: 'object' },
    background: { foregroundTimeoutMs: 100, maxLifetimeMs: 10_000 },
    execute: async () => {
      executions += 1;
      await workerRelease.promise;
      return body;
    },
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-background-completion-'));
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
    tools: [slow.name], background: {},
  });
  const server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [slow],
    authorize: () => true, resolveCredential: () => 'secret', protocol,
  });
  t.after(async () => {
    workerRelease.resolve();
    try { await server.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('background-completion', 'Run the slow tool.');
  const outcome = submission.wait();
  await Promise.race([
    candidateSent.promise,
    outcome.then(() => { throw new Error('The turn settled before issuing its completion candidate.'); }),
  ]);
  const receipt = requests[1].payload.messages.find(message => message.role === 'tool' && message.callId === callId);
  assert.ok(receipt);
  const handoff: unknown = JSON.parse(receipt.content);
  assert.ok(handoff !== null && typeof handoff === 'object' && 'taskId' in handoff && typeof handoff.taskId === 'string');
  assert.ok('status' in handoff && handoff.status === 'backgrounded');

  const waiting = await Promise.race([outcome.then(() => false), delay(200, true)]);
  assert.equal(waiting, true, 'the candidate cannot complete while its tool still runs');
  assert.equal(requests.length, 2, 'the completion gate issues no request while waiting');
  assert.equal(session.messages().messages.some(message => message.content === candidate), false);

  workerRelease.resolve();
  assert.deepEqual(await outcome, { status: 'completed', output: answer });
  await session.whenIdle();
  assert.equal(executions, 1);
  assert.equal(requests.length, 3, 'the terminal task causes exactly one further sample');
  const terminalLine = `- ${handoff.taskId}: completed, turn`;
  const notes = requests[2].payload.messages.filter(message => message.role === 'system' && message.content.includes(terminalLine));
  assert.equal(notes.length, 1);
  assert.equal(notes[0].content.includes(body), false);
  const assistants = session.messages().messages.filter(message => message.role === 'assistant');
  assert.equal(assistants.some(message => message.content === candidate), false);
  assert.equal(assistants.at(-1)?.content, answer);
});
