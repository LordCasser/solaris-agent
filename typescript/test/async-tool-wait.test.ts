/** Public SDK: `background_task(wait)` suspends on an ordinary task that has not
    been bound to a queue, addressed by the original provider tool-call id.

    N=2, one declaration: slowA, fast, slowB, then the unbound target. fast's
    completion frees a slot, slowB enters it, and that terminal is what opens
    the next model request. The request waits on the target's provider id.
    While that wait is suspended the model is not called again; releasing slowA
    lets the target run, and only the target's result advances the next request. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { isDeepStrictEqual } from 'node:util';
import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { AgentServerHandle } from '../src/index.js';
import type { ModelEvent, ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';

const SLOW_A = 'call_slow_a';
const FAST = 'call_fast';
const SLOW_B = 'call_slow_b';
const TARGET = 'call_target';
const WAIT = 'call_wait';
const TARGET_ERROR = 'report-unavailable';

const STEP = { type: 'object', properties: { step: { type: 'string' } }, required: ['step'] };
/** Under the 15s handback, so a late "tasks are running" sample cannot pass. */
const REASONING_MS = 2_000;
const ADMIT_MS = 3_000;
const STEP_MS = 4_000;
const TEST_TIMEOUT_MS = 15_000;
const WAIT_MS = 10_000;
const WAIT_ARGUMENTS = { action: 'wait', taskIds: [TARGET], timeoutMs: WAIT_MS };
const PREPARED_WAIT = {
  action: 'wait', targets: [{ ref: 'raw', id: TARGET }], mode: 'all', until: 'terminal', timeoutMs: WAIT_MS,
};

type Gate = { entered: boolean; finished: boolean; release: ReturnType<typeof Promise.withResolvers<void>> };

function gate(): Gate {
  return { entered: false, finished: false, release: Promise.withResolvers<void>() };
}

function call(id: string, name: string, args: unknown): ModelToolCall {
  return { id, name, arguments: JSON.stringify(args) };
}

function bounded<T>(work: Promise<T>, label: string, limitMs: number): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} exceeded ${limitMs} ms`)), limitMs);
  });
  return Promise.race([work, timeout]).finally(() => clearTimeout(timer));
}

function receiptOf(request: ModelRequest, callId: string): Record<string, unknown> {
  const receipts = request.payload.messages.flatMap(message =>
    message.role === 'tool' && message.callId === callId ? [message.content] : []);
  assert.equal(receipts.length, 1, `exactly one receipt is paired with ${callId}`);
  const receipt: unknown = JSON.parse(receipts[0]);
  assert.ok(receipt && typeof receipt === 'object' && !Array.isArray(receipt), `expected a JSON object for ${callId}`);
  return receipt as Record<string, unknown>;
}

type Occupancy = { slowA: boolean; fastFinished: boolean; slowB: boolean; target: boolean };

class Playbook implements ProviderProtocol {
  calls = 0;
  readonly requests: ModelRequest[] = [];
  readonly failures: unknown[] = [];
  readonly reasoning = Promise.withResolvers<Occupancy>();

  constructor(private readonly gates: { slowA: Gate; fast: Gate; slowB: Gate; target: Gate }) {}

  async *stream(request: ModelRequest): AsyncGenerator<ModelEvent> {
    this.calls += 1;
    this.requests.push(request);
    try {
      if (this.calls === 1) {
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [
            call(SLOW_A, 'work', { step: 'slowA' }),
            call(FAST, 'work', { step: 'fast' }),
            call(SLOW_B, 'work', { step: 'slowB' }),
            call(TARGET, 'target_work', {}),
          ],
        };
        return;
      }
      if (this.calls === 2) {
        const { slowA, fast, slowB, target } = this.gates;
        this.reasoning.resolve({ slowA: slowA.entered, fastFinished: fast.finished, slowB: slowB.entered, target: target.entered });
        yield {
          type: 'result', text: '', stop: 'tools',
          toolCalls: [call(WAIT, 'background_task', WAIT_ARGUMENTS)],
        };
        return;
      }
      if (this.calls === 3) {
        if (!this.gates.target.finished) throw new Error('the model was sampled before the waited task finished');
        yield { type: 'result', text: 'collected', stop: 'stop' };
        return;
      }
      throw new Error(`model call ${this.calls} is not part of this wait`);
    } catch (error) {
      this.failures.push(error);
      throw error;
    }
  }
}

async function waitOnUnboundTask(t: TestContext, fails: boolean): Promise<void> {
  const ordinary = { slowA: gate(), fast: gate(), slowB: gate() };
  const gates = { ...ordinary, target: gate() };
  const targetEntered = Promise.withResolvers<void>();
  const slowBFinished = Promise.withResolvers<void>();
  const unboundTargetRead = Promise.withResolvers<void>();
  let authorizingWait = false;
  const targetResult = { output: 'target-ready' };
  const work = defineTool({
    name: 'work', description: 'One ordinary step.', parameters: STEP,
    execute: async ({ step }: { step: keyof typeof ordinary }) => {
      const current = ordinary[step];
      current.entered = true;
      if (step !== 'fast') await current.release.promise;
      current.finished = true;
      if (step === 'slowB') slowBFinished.resolve();
      return { step, output: step === 'fast' ? 'fast-done' : 'held' };
    },
  });
  const target = defineTool({
    name: 'target_work', description: 'The target ordinary step.', parameters: { type: 'object', properties: {} },
    execute: async () => {
      gates.target.entered = true;
      targetEntered.resolve();
      await gates.target.release.promise;
      gates.target.finished = true;
      if (fails) throw new ServiceError(TARGET_ERROR);
      return targetResult;
    },
  });
  const protocol = new Playbook(gates);
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
    tools: [work.name, target.name], limits: { maxConcurrentTools: 2, timeoutMs: 60_000 }, toolScheduling: {},
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-async-tool-wait-'));
  let server: AgentServerHandle | undefined;
  t.after(async () => {
    for (const current of Object.values(gates)) current.release.resolve();
    try { await server?.close(); }
    finally { rmSync(dataDir, { recursive: true, force: true }); }
  });
  server = createAgentServer({
    dataDir, channels: [channel], providers: [PROVIDER], registeredTools: [work, target],
    authorize: ({ action, tool }) => {
      if (action === 'read' && tool?.name === target.name && tool.arguments === null && authorizingWait) {
        unboundTargetRead.resolve();
      }
      authorizingWait = action === 'read' && tool?.name === 'background_task'
        && isDeepStrictEqual(tool.arguments, PREPARED_WAIT);
      return true;
    },
    resolveCredential: () => 'secret', protocol,
  });
  const session = server.createSession({ channel: channel.name, sessionId: randomUUID(), principal: PRINCIPAL });
  const waitReceipts = () => session.messages().messages.filter(message => message.role === 'tool' && message.callId === WAIT);
  const submission = await session.submit('question', 'run the chain');
  const occupancy = await bounded(protocol.reasoning.promise, 'reasoning while ordinary slots stay held', REASONING_MS);

  assert.equal(protocol.calls, 2, 'fast completion is the only sample after the declaration');
  assert.deepEqual(occupancy, { slowA: true, fastFinished: true, slowB: true, target: false });
  const reasoning = protocol.requests[1];
  assert.ok(reasoning !== undefined);
  assert.deepEqual(receiptOf(reasoning, FAST), { step: 'fast', output: 'fast-done' });
  const occupied = receiptOf(reasoning, SLOW_A);
  assert.equal(occupied.status, 'running');
  assert.equal(typeof occupied.queue_id, 'number');
  const queued = receiptOf(reasoning, TARGET);
  assert.equal(queued.status, 'queued');
  assert.equal(Object.hasOwn(queued, 'queue_id'), false, 'the queued target has no queue binding');
  assert.ok(queued.taskId && typeof queued.taskId === 'object' && 'call_id' in queued.taskId);
  assert.equal(queued.taskId.call_id, TARGET);

  await bounded(unboundTargetRead.promise, 'the original wait authorizes its unbound target', ADMIT_MS);
  // Let the authorization stack finish and the wait park before releasing either slot.
  await setImmediate();
  assert.equal(waitReceipts().length, 0, 'the original wait is pending after authorizing its queued target');
  assert.equal(protocol.calls, 2, 'parking the wait does not sample');
  assert.equal(gates.target.entered, false, 'the target stays unbound while both slots are held');
  assert.equal(gates.slowA.finished, false);
  assert.equal(gates.slowB.finished, false);

  gates.slowA.release.resolve();
  await bounded(targetEntered.promise, 'the unbound target starts after slowA releases', STEP_MS);
  assert.equal(gates.slowA.finished, true, 'the held predecessor completed');
  assert.equal(gates.slowB.finished, false, 'the other ordinary slot stays occupied when the target starts');
  assert.equal(gates.target.finished, false);

  gates.slowB.release.resolve();
  await bounded(slowBFinished.promise, 'slowB completes while the target is held', STEP_MS);
  await setImmediate();
  assert.equal(waitReceipts().length, 0, 'predecessor completion leaves the original wait pending');
  assert.equal(protocol.calls, 2, 'the predecessors and target advance without a model request');
  gates.target.release.resolve();
  const result = await bounded(submission.wait(), 'turn completion', STEP_MS);
  assert.deepEqual(protocol.failures, []);
  assert.deepEqual(result, { status: 'completed', output: 'collected' },
    `turn outcome after ${protocol.calls} model requests`);
  await bounded(session.whenIdle(), 'idle', STEP_MS);

  assert.equal(protocol.calls, 3, 'the waited result advances exactly one request');
  const advanced = protocol.requests[2];
  assert.ok(advanced !== undefined);
  const collected = receiptOf(advanced, WAIT);
  assert.equal(collected.reason, 'terminal');
  assert.deepEqual(collected.items, [{
    taskId: queued.taskId, tool: target.name, status: fails ? 'failed' : 'succeeded', queue_id: occupied.queue_id,
    ...(fails ? { errorCode: TARGET_ERROR } : {}),
  }]);
  const output = collected.result;
  assert.ok(output && typeof output === 'object' && 'content' in output && 'call_ref' in output);
  assert.equal(output.content, fails ? `${TARGET_ERROR}: ${TARGET_ERROR}` : JSON.stringify(targetResult));

  const declared = session.messages().messages.flatMap(message => message.toolCalls ?? []);
  const waitCall = declared.find(entry => entry.id === WAIT);
  const targetCall = declared.find(entry => entry.id === TARGET);
  assert.ok(waitCall !== undefined && targetCall !== undefined);
  assert.deepEqual(JSON.parse(waitCall.arguments), WAIT_ARGUMENTS);
  assert.equal(output.call_ref, targetCall.callRef);
  const receipts = waitReceipts();
  assert.equal(receipts.length, 1);
  assert.equal(receipts[0].callRef, waitCall.callRef);
  assert.equal(receipts[0].isError, false);
  assert.deepEqual(JSON.parse(receipts[0].content), collected);
  assert.deepEqual(receiptOf(advanced, TARGET), queued);
  const lateResults = advanced.payload.messages.flatMap(message => {
    if (message.role !== 'user' || !message.content.startsWith('{"type":"tool_scheduling_results"')) return [];
    return JSON.parse(message.content).results as { call_ref: string }[];
  });
  assert.ok(!lateResults.some(item => item.call_ref === targetCall.callRef), 'the paired wait already carries this terminal');
}

test('background_task(wait) suspends on an unbound ordinary task by its provider call id', { timeout: TEST_TIMEOUT_MS },
  t => waitOnUnboundTask(t, false));

test('a successful wait carries a queued target\'s late failure and original bytes once', { timeout: TEST_TIMEOUT_MS },
  t => waitOnUnboundTask(t, true));
