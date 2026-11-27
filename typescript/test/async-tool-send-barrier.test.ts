/** Project 2 `force_serial` public SDK acceptance: the send barrier releases C only after R1's transport confirmation.

    F declares `force_serial` in the same batch as C. F runs alone, and C must
    stay undispatched while R1 — the request carrying F's actual result — has
    been received but its response headers are still withheld. Once successful
    SSE headers arrive, C may start before the first token. C finishes during
    R1 generation, so R1's frozen body cannot contain C's result; R2 carries it
    as a late tool result. Every declaration keeps exactly one original receipt.

    The sentinels are unique per run and are produced only by the host tool
    bodies. A queued/running ACK or the tool name therefore cannot be mistaken
    for the actual result. All waits are event gates; no sleep-based positive
    assertion is used. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import type { ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';

import { SchedulingTurn } from '../src/core/tool/schedulingTurn.js';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import type { WatchEvent, WatchStream } from '../src/index.js';

type WireMessage = {
  role?: string;
  content?: unknown;
  tool_call_id?: string;
  tool_calls?: unknown[];
};

type WireBody = { messages?: WireMessage[]; tools?: unknown[] };

type Gate = { promise: Promise<void>; resolve: () => void };

function gate(): Gate {
  const { promise, resolve } = Promise.withResolvers<void>();
  return { promise, resolve };
}

/** Fail a stuck wait with a clear message instead of leaving the test to time out. */
function bounded<T>(promise: Promise<T>, ms: number, message: string): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(message)), ms);
    promise.then(
      value => { clearTimeout(timer); resolve(value); },
      error => { clearTimeout(timer); reject(error instanceof Error ? error : new Error(String(error))); },
    );
  });
}

function frame(payload: unknown): string {
  return `data: ${JSON.stringify(payload)}\n\n`;
}

function toolCallFrame(index: number, id: string, name: string, args: string): string {
  return frame({ choices: [{ index: 0, delta: { tool_calls: [{ index, id, type: 'function', function: { name, arguments: args } }] }, finish_reason: null }] });
}

function finishFrame(reason: 'tool_calls' | 'stop'): string {
  return frame({ choices: [{ index: 0, delta: {}, finish_reason: reason }] });
}

function occurrences(text: string, needle: string): number {
  return text.split(needle).length - 1;
}

function receipts(messages: readonly WireMessage[], callId: string): WireMessage[] {
  return messages.filter(message => message.role === 'tool' && message.tool_call_id === callId);
}

function contentText(message: WireMessage): string {
  return typeof message.content === 'string' ? message.content : JSON.stringify(message.content);
}

/** Resolve on the first public observation that satisfies `ready`. */
function observe(stream: WatchStream, ready: (event: WatchEvent) => boolean, label: string): Promise<WatchEvent> {
  const { promise, resolve, reject } = Promise.withResolvers<WatchEvent>();
  void (async () => {
    try {
      for await (const event of stream) {
        if (ready(event)) {
          resolve(event);
          return;
        }
      }
      reject(new Error(`observation ended before ${label}`));
    } catch (error) {
      reject(error instanceof Error ? error : new Error(String(error)));
    }
  })();
  return promise;
}

/** Resolve on the public observation of one tool's committed terminal. */
function terminalOf(stream: WatchStream, name: string): Promise<WatchEvent> {
  return observe(stream, event => event.type === 'tool' && event.name === name && event.status === 'completed', `${name} completed`);
}

const R0 = toolCallFrame(0, 'call-F', 'f_tool', JSON.stringify({ force_serial: true }))
  + toolCallFrame(1, 'call-C', 'c_tool', '{}')
  + finishFrame('tool_calls')
  + 'data: [DONE]\n\n';
const R1 = toolCallFrame(0, 'call-P', 'probe', '{}') + finishFrame('tool_calls') + 'data: [DONE]\n\n';
const FINAL = frame({ choices: [{ index: 0, delta: { content: 'done' }, finish_reason: 'stop' }] }) + 'data: [DONE]\n\n';
const R0_WAIT = toolCallFrame(0, 'call-F', 'f_tool', JSON.stringify({ force_serial: true }))
  + toolCallFrame(1, 'call-C', 'c_tool', '{}')
  + toolCallFrame(2, 'call-W', 'background_task', JSON.stringify({ action: 'wait', taskIds: ['call-C'], timeoutMs: 10_000 }))
  + finishFrame('tool_calls')
  + 'data: [DONE]\n\n';

type Script = { readonly r0: string; readonly r1: string; readonly final: string };

type Gateway = {
  readonly origin: string;
  readonly requests: string[];
  readonly r1Received: Promise<string>;
  readonly r2Received: Promise<string>;
  readonly headersFlushed: Promise<void>;
  readonly releaseHeaders: Gate;
  readonly releaseFirstToken: Gate;
  close(): Promise<void>;
};

/** A real loopback Chat Completions endpoint that scripts R0, R1 and R2.

    R1 is held after its request body is received: first without response
    headers, then with successful SSE headers but without the first token. */
async function startGateway(script: Script): Promise<Gateway> {
  const requests: string[] = [];
  const r1Received = Promise.withResolvers<string>();
  const r2Received = Promise.withResolvers<string>();
  const headersFlushed = Promise.withResolvers<void>();
  const releaseHeaders = gate();
  const releaseFirstToken = gate();
  const headers = { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' };

  const handle = async (response: ServerResponse, body: string): Promise<void> => {
    const index = requests.push(body);
    if (index === 1) {
      response.writeHead(200, headers);
      response.end(script.r0);
      return;
    }
    if (index === 2) {
      r1Received.resolve(body);
      await releaseHeaders.promise;
      response.writeHead(200, headers);
      response.flushHeaders();
      headersFlushed.resolve();
      await releaseFirstToken.promise;
      response.end(script.r1);
      return;
    }
    if (index === 3) {
      r2Received.resolve(body);
      response.writeHead(200, headers);
      response.end(script.final);
      return;
    }
    response.writeHead(200, headers);
    response.end(script.final);
  };

  const server = createServer((request, response) => {
    request.setEncoding('utf8');
    request.on('error', () => response.destroy());
    response.on('error', () => undefined);
    let body = '';
    request.on('data', (chunk: string) => { body += chunk; });
    request.on('end', () => {
      void handle(response, body).catch(() => response.destroy());
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');

  return {
    origin: `http://127.0.0.1:${address.port}`,
    requests,
    r1Received: r1Received.promise,
    r2Received: r2Received.promise,
    headersFlushed: headersFlushed.promise,
    releaseHeaders,
    releaseFirstToken,
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

test('force_serial holds C until R1 transport confirmation and R2 carries the late result', { timeout: 20_000 }, async t => {
  const gateway = await startGateway({ r0: R0, r1: R1, final: FINAL });
  const fSentinel = `F-RESULT-${randomUUID()}`;
  const cSentinel = `C-RESULT-${randomUUID()}`;
  const pSentinel = `P-RESULT-${randomUUID()}`;
  const fEntered = Promise.withResolvers<void>();
  const cEntered = Promise.withResolvers<void>();
  const fGate = gate();
  const cGate = gate();
  let fEntries = 0;
  let cEntries = 0;

  const fTool = defineTool({
    name: 'f_tool',
    description: 'The force_serial call that holds the later item.',
    parameters: { type: 'object' },
    execute: async () => {
      fEntries += 1;
      fEntered.resolve();
      await fGate.promise;
      return fSentinel;
    },
    toModel: value => String(value),
  });
  const cTool = defineTool({
    name: 'c_tool',
    description: 'The later item held by the send barrier.',
    parameters: { type: 'object' },
    execute: async () => {
      cEntries += 1;
      cEntered.resolve();
      await cGate.promise;
      return cSentinel;
    },
    toModel: value => String(value),
  });
  const probe = defineTool({
    name: 'probe',
    description: 'A call declared by R1 so the driver freezes R2.',
    parameters: { type: 'object' },
    execute: async () => pSentinel,
    toModel: value => String(value),
  });

  const channel = defineInteractiveChannel({
    name: 'barrier',
    version: '1',
    model: 'prov/text',
    instructions: 'Use the tools.',
    tools: ['f_tool', 'c_tool', 'probe'],
    limits: { maxConcurrentTools: 1, timeoutMs: 15_000 },
    toolScheduling: {},
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-async-tool-send-barrier-'));
  let server: ReturnType<typeof createAgentServer> | undefined;
  let watch: WatchStream | undefined;
  t.after(async () => {
    gateway.releaseHeaders.resolve();
    gateway.releaseFirstToken.resolve();
    fGate.resolve();
    cGate.resolve();
    void watch?.return().catch(() => undefined);
    try {
      await server?.close();
    } finally {
      await gateway.close();
      rmSync(dataDir, { recursive: true, force: true });
    }
  });

  server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: `${gateway.origin}/v1`,
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 4096 }],
    }],
    registeredTools: [fTool, cTool, probe],
    authorize: () => true,
    resolveCredential: () => 'secret',
  });

  const session = server.createSession({ channel: 'barrier', sessionId: randomUUID(), principal: { namespace: 'test', id: 'alice' } });
  watch = session.watch({});
  const cTerminal = terminalOf(watch, 'c_tool');
  void cTerminal.catch(() => undefined);
  const submission = await session.submit('input-1', 'go');
  const settled = submission.wait();

  await bounded(fEntered.promise, 5_000, 'F did not start');
  assert.equal(fEntries, 1);
  const r0Body = gateway.requests[0];
  assert.ok(r0Body !== undefined);
  assert.ok(r0Body.includes('"force_serial"'), 'the experiment publishes force_serial to the model');
  fGate.resolve();

  const r1Body = await bounded(gateway.r1Received, 5_000, 'R1 was not sent after F completed');
  assert.equal(cEntries, 0, 'C must stay undispatched while R1 headers are withheld');
  assert.equal(occurrences(r1Body, fSentinel), 1, 'R1 carries F actual result');
  assert.equal(occurrences(r1Body, cSentinel), 0, 'R1 must not carry C result');
  const r1 = JSON.parse(r1Body) as WireBody;
  const fReceipts = receipts(r1.messages ?? [], 'call-F');
  const cReceipts = receipts(r1.messages ?? [], 'call-C');
  assert.equal(fReceipts.length, 1, 'F has one original receipt');
  assert.ok(contentText(fReceipts[0]).includes(fSentinel), 'F receipt is the actual result');
  assert.equal(cReceipts.length, 1, 'C declaration is paired once while still queued');
  assert.ok(contentText(cReceipts[0]).includes('"queued"'), 'C receipt is the queued ACK');
  assert.ok(!contentText(cReceipts[0]).includes(cSentinel), 'the queued ACK is not C result');

  gateway.releaseHeaders.resolve();
  await bounded(gateway.headersFlushed, 2_000, 'R1 headers were not flushed');
  await bounded(cEntered.promise, 5_000, 'C did not start after successful SSE headers');
  assert.equal(cEntries, 1, 'C starts at most once');
  assert.equal(occurrences(r1Body, cSentinel), 0, 'R1 was frozen before C completed');
  cGate.resolve();
  // Prove the terminal is durably committed while R1 is still generating,
  // before the first token is released.
  await bounded(cTerminal, 5_000, 'C terminal was not committed during R1 generation');

  gateway.releaseFirstToken.resolve();
  const result = await bounded(settled, 10_000, 'turn did not complete');
  assert.deepEqual(result, { status: 'completed', output: 'done' });

  const r2Body = await bounded(gateway.r2Received, 5_000, 'R2 was not sent');
  assert.equal(occurrences(r2Body, fSentinel), 1, 'F result is not lost or duplicated');
  assert.equal(occurrences(r2Body, cSentinel), 1, 'C result reaches R2 exactly once');
  assert.equal(occurrences(r2Body, pSentinel), 1, 'the post-R1 tool result reaches R2');
  const r2 = JSON.parse(r2Body) as WireBody;
  for (const callId of ['call-F', 'call-C', 'call-P']) {
    assert.equal(receipts(r2.messages ?? [], callId).length, 1, `${callId} keeps exactly one original receipt`);
  }
  const f2 = receipts(r2.messages ?? [], 'call-F');
  const c2 = receipts(r2.messages ?? [], 'call-C');
  assert.ok(contentText(f2[0]).includes(fSentinel), 'R2 keeps the original F receipt, not a duplicate body');
  assert.ok(contentText(c2[0]).includes('"queued"'), 'C original receipt stays the queued ACK');
  assert.ok(!contentText(c2[0]).includes(cSentinel), 'C original receipt is not the late result');
  const late = (r2.messages ?? []).filter(message => message.role === 'user'
    && typeof message.content === 'string'
    && message.content.includes('"tool_scheduling_results"')
    && message.content.includes(cSentinel));
  assert.equal(late.length, 1, 'C late result is one low-trust tool data message');
  assert.equal(gateway.requests.length, 3, 'exactly R0, R1 and R2 were sent');
  assert.equal(fEntries, 1);
  assert.equal(cEntries, 1);
  void watch?.return().catch(() => undefined);
  await session.whenIdle();
});

test('a tail wait on C parks only after R1 is adopted and sends nothing while suspended', { timeout: 20_000 }, async t => {
  const candidate = 'answer before C finishes';
  const r1Response = frame({ choices: [{ index: 0, delta: { content: candidate }, finish_reason: 'stop' }] }) + 'data: [DONE]\n\n';
  const gateway = await startGateway({ r0: R0_WAIT, r1: r1Response, final: FINAL });
  const fSentinel = `F-RESULT-${randomUUID()}`;
  const cSentinel = `C-RESULT-${randomUUID()}`;
  const fEntered = Promise.withResolvers<void>();
  const cEntered = Promise.withResolvers<string>();
  const fGate = gate();
  const cGate = gate();
  let fEntries = 0;
  let cEntries = 0;

  const fTool = defineTool({
    name: 'f_tool',
    description: 'The force_serial call that holds the later item.',
    parameters: { type: 'object' },
    execute: async () => {
      fEntries += 1;
      fEntered.resolve();
      await fGate.promise;
      return fSentinel;
    },
    toModel: value => String(value),
  });
  const cTool = defineTool({
    name: 'c_tool',
    description: 'The later item held by the send barrier.',
    parameters: { type: 'object' },
    execute: async (_args, { callRef }) => {
      cEntries += 1;
      cEntered.resolve(callRef);
      await cGate.promise;
      return cSentinel;
    },
    toModel: value => String(value),
  });

  const channel = defineInteractiveChannel({
    name: 'barrier',
    version: '1',
    model: 'prov/text',
    instructions: 'Use the tools.',
    tools: ['f_tool', 'c_tool'],
    limits: { maxConcurrentTools: 1, timeoutMs: 15_000 },
    toolScheduling: {},
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-async-tool-send-barrier-'));
  let server: ReturnType<typeof createAgentServer> | undefined;
  t.after(async () => {
    gateway.releaseHeaders.resolve();
    gateway.releaseFirstToken.resolve();
    fGate.resolve();
    cGate.resolve();
    try {
      await server?.close();
    } finally {
      await gateway.close();
      rmSync(dataDir, { recursive: true, force: true });
    }
  });

  server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [{
      id: 'prov',
      type: 'chat-completions',
      baseUrl: `${gateway.origin}/v1`,
      auth: { scheme: 'bearer', credentialRef: 'key' },
      models: [{ id: 'text', contextTokens: 1_000_000, maxOutputTokens: 4096 }],
    }],
    registeredTools: [fTool, cTool],
    authorize: () => true,
    resolveCredential: () => 'secret',
  });

  const session = server.createSession({ channel: 'barrier', sessionId: randomUUID(), principal: { namespace: 'test', id: 'alice' } });
  const parked = Promise.withResolvers<ReturnType<typeof session.activity>['requests']>();
  const beginWait = SchedulingTurn.prototype.beginWait;
  const waitSpy = t.mock.method(SchedulingTurn.prototype, 'beginWait', function (this: SchedulingTurn) {
    const release = beginWait.call(this);
    // Capture R1's committed status before the driver can advance again.
    if (release !== undefined) parked.resolve(session.activity().requests);
    return release;
  });
  const submission = await session.submit('input-1', 'go');
  const settled = submission.wait();

  await bounded(fEntered.promise, 5_000, 'F did not start');
  assert.equal(fEntries, 1);
  fGate.resolve();

  const r1Body = await bounded(gateway.r1Received, 5_000, 'R1 was not sent after F completed');
  assert.equal(cEntries, 0, 'C must stay undispatched while R1 headers are withheld');
  assert.equal(occurrences(r1Body, cSentinel), 0, 'R1 must not carry C result');
  const r1 = JSON.parse(r1Body) as WireBody;
  const wReceipts = receipts(r1.messages ?? [], 'call-W');
  assert.equal(wReceipts.length, 1, 'the tail wait is paired once while still queued');
  assert.ok(contentText(wReceipts[0]).includes('"queued"'), 'the wait receipt is the queued ACK');
  assert.ok(!contentText(wReceipts[0]).includes('"reason"'), 'the wait has not completed with a reason while R1 is pending');
  const r1Request = session.activity().requests.find(request => request.purpose === 'answer' && request.status === 'running');
  assert.ok(r1Request, 'R1 is the active answer while its headers are withheld');

  gateway.releaseHeaders.resolve();
  await bounded(gateway.headersFlushed, 2_000, 'R1 headers were not flushed');
  const cRef = await bounded(cEntered.promise, 5_000, 'C did not start after successful SSE headers');
  assert.equal(cEntries, 1, 'C starts at most once');
  assert.equal(waitSpy.mock.calls.some(call => typeof call.result === 'function'), false,
    'the wait must leave the driver to R1 until adoption');

  gateway.releaseFirstToken.resolve();
  const requestsAtPark = await bounded(parked.promise, 5_000, 'the tail wait did not park after R1');
  assert.equal(requestsAtPark.find(request => request.requestRef === r1Request.requestRef)?.status, 'completed',
    'R1 was adopted before the wait parked');
  assert.equal(session.response(r1Request.requestRef).text, candidate);
  const cFact = session.toolFacts({ requestId: submission.requestId, conversationId: 'main' }).items
    .find(fact => fact.callRef === cRef);
  assert.equal(cFact?.status, 'running', 'C is still executing when the wait parks');
  assert.equal(requestsAtPark.length, 2, 'R2 has yet to freeze when the wait parks');
  assert.equal(gateway.requests.length, 2, 'R2 has yet to reach the gateway while the wait holds the driver');

  cGate.resolve();
  const r2Body = await bounded(gateway.r2Received, 5_000, 'R2 was not sent after C finished');
  assert.equal(occurrences(r2Body, fSentinel), 1, 'F result is not lost or duplicated');
  assert.equal(occurrences(r2Body, cSentinel), 1, 'C result reaches R2 exactly once');
  const result = await bounded(settled, 10_000, 'turn did not complete');
  assert.deepEqual(result, { status: 'completed', output: 'done' });
  assert.equal(gateway.requests.length, 3, 'exactly R0, R1 and R2 were sent');
  assert.equal(fEntries, 1);
  assert.equal(cEntries, 1);
  await session.whenIdle();
});
