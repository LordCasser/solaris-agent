/** Transport evidence is one notification per attempt, not local start.

    The built-in adapter confirms a 2xx body whose media type is exactly
    `text/event-stream` before reading the first token. A lookalike type, a
    non-SSE 200, a failed status, cancellation, and deadline do not confirm.
    A custom adapter without the hook confirms on its first provider event.
    `schedulingSignal` fails the dispatch with its ServiceError and is not a
    user cancel; the owning signal and deadline still win. */
import assert from 'node:assert/strict';
import http from 'node:http';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { dispatchAttempt } from '../src/core/execution/dispatch.js';
import type { AttemptDispatch, FailurePolicy } from '../src/core/execution/dispatch.js';
import type { AttemptRecord } from '../src/core/model/attempt.js';
import { AttemptObservation } from '../src/core/model/observation.js';
import { buildRequest } from '../src/core/model/request.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import { buildScheduleProjection } from '../src/core/model/scheduleProjection.js';
import type { Provider } from '../src/definitions/provider.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelEvent, ModelRequest, ProviderProtocol } from '../src/llm/types.js';
const PROVIDER: Provider = {
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
};

const REQUEST_REF = 'req-transport';

const ANSWER = [
  frame({ choices: [{ index: 0, delta: { content: 'hi' }, finish_reason: null }] }),
  frame({ choices: [{ index: 0, delta: {}, finish_reason: 'stop' }] }),
  'data: [DONE]\n\n',
].join('');

type Sink = {
  confirms: Array<[string, number]>;
  failures: string[];
  cancels: number;
  attempts: AttemptRecord[];
};

function frame(payload: unknown): string {
  return `data: ${JSON.stringify(payload)}\n\n`;
}

const PROJECTION = buildScheduleProjection(1, [], new Set());

function frozen(): FrozenRequest {
  return buildRequest(
    { model: 'prov/text', sampling: {} },
    { provider: PROVIDER, entry: PROVIDER.models[0] },
    [{ role: 'user', content: 'hello' }],
    { origin: 'generation', purpose: 'answer', owner: { submissionId: 'sub-1' } },
  ).record;
}

function provider(baseUrl: string): Provider {
  return {
    id: PROVIDER.id,
    type: 'chat-completions',
    baseUrl,
    auth: PROVIDER.auth,
    models: PROVIDER.models,
  };
}

function sink(): Sink {
  return { confirms: [], failures: [], cancels: 0, attempts: [] };
}

function policy(facts: Sink, recordsUnsent = true): FailurePolicy {
  return {
    recordsUnsent,
    keepsCause: true,
    deadlineFirst: true,
    settlesUnknown: false,
    fail: code => { facts.failures.push(code); },
    cancel: () => { facts.cancels += 1; },
  };
}

function dispatch(facts: Sink, protocol: ProviderProtocol, baseUrl: string, extra: Partial<AttemptDispatch> = {}): AttemptDispatch {
  return {
    requestRef: REQUEST_REF,
    request: frozen(),
    protocol,
    provider: provider(baseUrl),
    deadlineAt: undefined,
    signal: new AbortController().signal,
    secret: () => 'secret',
    record: attempt => { facts.attempts.push(attempt); return true; },
    authorizeSources: () => {},
    onTransportConfirmed: (requestRef, attempt) => { facts.confirms.push([requestRef, attempt]); },
    ...extra,
  };
}

function open(t: TestContext, respond: http.RequestListener): Promise<string> {
  const server = http.createServer((request, response) => {
    request.on('error', () => undefined);
    response.on('error', () => undefined);
    respond(request, response);
  });
  return new Promise(resolve => {
    server.listen(0, '127.0.0.1', () => {
      const address = server.address();
      assert.ok(address !== null && typeof address === 'object');
      t.after(() => new Promise<void>(done => {
        server.closeAllConnections();
        server.close(() => done());
      }));
      resolve(`http://127.0.0.1:${address.port}/v1`);
    });
  });
}

function onceEnd(request: http.IncomingMessage): Promise<void> {
  request.resume();
  return new Promise(resolve => request.on('end', () => resolve()));
}

test('built-in SSE confirms before the first token and only once', { timeout: 5_000 }, async t => {
  const facts = sink();
  const observed = new AttemptObservation();
  const received = Promise.withResolvers<void>();
  const releaseHeaders = Promise.withResolvers<void>();
  const releaseBody = Promise.withResolvers<void>();
  let bodyStarted = false;
  const baseUrl = await open(t, (request, response) => {
    void onceEnd(request).then(() => {
      received.resolve();
      return releaseHeaders.promise;
    }).then(() => {
      response.writeHead(200, { 'content-type': ' Text/Event-Stream ; charset=utf-8 ' });
      response.flushHeaders();
      return releaseBody.promise;
    }).then(() => {
      bodyStarted = true;
      response.end(ANSWER);
    });
  });
  const pending = dispatchAttempt(dispatch(facts, chatCompletions, baseUrl, {
    attemptObservation: () => observed,
  }), policy(facts));
  await received.promise;
  assert.equal(facts.confirms.length, 0);
  assert.equal(observed.started, true);
  releaseHeaders.resolve();
  await until(() => facts.confirms.length === 1);
  assert.equal(bodyStarted, false);
  assert.equal(observed.preview, null);
  releaseBody.resolve();
  const result = await pending;
  assert.equal(result?.text, 'hi');
  assert.deepEqual(facts.confirms, [[REQUEST_REF, 1]]);
  assert.deepEqual(facts.failures, []);
  assert.equal(facts.cancels, 0);
});

for (const contentType of ['application/json; note=text/event-stream', 'text/event-stream-bad']) {
  test(`lookalike ${contentType} does not confirm or yield a provider event`, { timeout: 5_000 }, async t => {
    const facts = sink();
    const baseUrl = await open(t, (request, response) => {
      void onceEnd(request).then(() => {
        response.writeHead(200, { 'content-type': contentType, 'content-length': Buffer.byteLength(ANSWER), connection: 'close' });
        response.end(ANSWER);
      });
    });
    const result = await dispatchAttempt(dispatch(facts, chatCompletions, baseUrl), policy(facts));
    assert.equal(result, null);
    assert.deepEqual(facts.confirms, []);
    assert.deepEqual(facts.failures, ['invalid-stream']);
    assert.equal(facts.cancels, 0);
  });
}

test('HTTP 200 that is not SSE does not confirm', { timeout: 5_000 }, async t => {
  const facts = sink();
  const body = '{"error":{"type":"invalid_request_error","message":"no"}}';
  const baseUrl = await open(t, (request, response) => {
    void onceEnd(request).then(() => {
      response.writeHead(200, { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body), connection: 'close' });
      response.end(body);
    });
  });
  assert.equal(await dispatchAttempt(dispatch(facts, chatCompletions, baseUrl), policy(facts)), null);
  assert.deepEqual(facts.confirms, []);
  assert.equal(facts.failures.length, 1);
  assert.notEqual(facts.failures[0], 'stop');
  assert.equal(facts.cancels, 0);
});

test('HTTP failure does not confirm', { timeout: 5_000 }, async t => {
  const facts = sink();
  const baseUrl = await open(t, (request, response) => {
    void onceEnd(request).then(() => {
      response.writeHead(500, { 'content-type': 'text/event-stream', connection: 'close' });
      response.end('no');
    });
  });
  assert.equal(await dispatchAttempt(dispatch(facts, chatCompletions, baseUrl), policy(facts)), null);
  assert.deepEqual(facts.confirms, []);
  assert.deepEqual(facts.failures, ['transport']);
});

test('cancelling before headers does not confirm', { timeout: 5_000 }, async t => {
  const facts = sink();
  const user = new AbortController();
  const received = Promise.withResolvers<void>();
  const baseUrl = await open(t, (request, response) => {
    request.resume();
    received.resolve();
    request.on('close', () => { if (!response.headersSent) response.end(); });
  });
  const pending = dispatchAttempt(dispatch(facts, chatCompletions, baseUrl, { signal: user.signal }), policy(facts));
  await received.promise;
  assert.equal(facts.confirms.length, 0);
  assert.equal(facts.attempts.at(-1)?.status, 'pending');
  user.abort();
  assert.equal(await pending, null);
  assert.deepEqual(facts.confirms, []);
  assert.equal(facts.cancels, 1);
  assert.deepEqual(facts.failures, []);
});

test('deadline before headers does not confirm', { timeout: 5_000 }, async t => {
  const facts = sink();
  const received = Promise.withResolvers<void>();
  const baseUrl = await open(t, request => {
    request.resume();
    received.resolve();
  });
  const pending = dispatchAttempt(dispatch(facts, chatCompletions, baseUrl, {
    deadlineAt: new Date(Date.now() + 80).toISOString(),
  }), policy(facts));
  await received.promise;
  assert.equal(facts.confirms.length, 0);
  assert.equal(await pending, null);
  assert.deepEqual(facts.confirms, []);
  assert.deepEqual(facts.failures, ['deadline']);
  assert.equal(facts.cancels, 0);
});

test('a throwing confirmation hook cancels the response body', { timeout: 5_000 }, async t => {
  const facts = sink();
  const closed = Promise.withResolvers<void>();
  const baseUrl = await open(t, (request, response) => {
    void onceEnd(request).then(() => {
      response.writeHead(200, { 'content-type': 'text/event-stream' });
      response.flushHeaders();
      response.on('close', () => closed.resolve());
    });
  });
  const failure = new Error('hook-failed');
  await assert.rejects(dispatchAttempt(dispatch(facts, chatCompletions, baseUrl, {
    onTransportConfirmed: () => { throw failure; },
  }), policy(facts)), error => error === failure);
  await withTimeout(closed.promise, 'response body was not closed after the hook threw');
  assert.deepEqual(facts.failures, []);
  assert.equal(facts.cancels, 0);
});

test('a custom adapter without the hook confirms on the first event, once', { timeout: 5_000 }, async () => {
  const facts = sink();
  const observed = new AttemptObservation();
  const entered = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream() {
    calls += 1;
    entered.resolve();
    await release.promise;
    yield { type: 'delta', kind: 'text', text: 'hi' };
    yield { type: 'usage', usage: { input: 3 }, finalFields: ['input'] };
    yield { type: 'result', text: 'hi', stop: 'stop' };
  } };
  const pending = dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    attemptNumber: 4,
    attemptObservation: () => observed,
  }), policy(facts));
  await entered.promise;
  assert.equal(observed.started, true);
  assert.deepEqual(facts.confirms, []);
  release.resolve();
  const result = await pending;
  assert.equal(result?.text, 'hi');
  assert.deepEqual(facts.confirms, [[REQUEST_REF, 4]]);
  assert.equal(calls, 1);
});

test('a custom hook confirms before its first event and does not repeat', { timeout: 5_000 }, async () => {
  const facts = sink();
  const entered = Promise.withResolvers<void>();
  const hooked = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const token = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = { async *stream(request: ModelRequest) {
    entered.resolve();
    await release.promise;
    request.onTransportConfirmed?.();
    hooked.resolve();
    await token.promise;
    yield { type: 'delta', kind: 'text', text: 'hi' };
    yield { type: 'result', text: 'hi', stop: 'stop' };
  } };
  const pending = dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', { attemptNumber: 2 }), policy(facts));
  await entered.promise;
  assert.deepEqual(facts.confirms, []);
  release.resolve();
  await hooked.promise;
  assert.deepEqual(facts.confirms, [[REQUEST_REF, 2]]);
  token.resolve();
  assert.equal((await pending)?.text, 'hi');
  assert.deepEqual(facts.confirms, [[REQUEST_REF, 2]]);
});

test('a custom failure before any event does not confirm', { timeout: 5_000 }, async () => {
  const facts = sink();
  const protocol: ProviderProtocol = { async *stream() { throw new ServiceError('model-auth'); } };
  assert.equal(await dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1'), policy(facts)), null);
  assert.deepEqual(facts.confirms, []);
  assert.deepEqual(facts.failures, ['model-auth']);
});

test('schedulingSignal fails a live attempt without confirming or cancelling', { timeout: 5_000 }, async () => {
  const facts = sink();
  const scheduling = new AbortController();
  const reason = new ServiceError('send-unconfirmed');
  const entered = Promise.withResolvers<void>();
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream(_request, signal) {
    calls += 1;
    entered.resolve();
    await new Promise<void>(resolve => {
      if (signal.aborted) resolve();
      else signal.addEventListener('abort', () => resolve(), { once: true });
    });
  } };
  const pending = dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    schedulingSignal: scheduling.signal,
  }), policy(facts, false));
  await entered.promise;
  assert.equal(facts.attempts.at(-1)?.status, 'pending');
  scheduling.abort(reason);
  assert.equal(await pending, null);
  assert.equal(calls, 1);
  assert.deepEqual(facts.confirms, []);
  assert.equal(facts.cancels, 0);
  assert.deepEqual(facts.failures, ['send-unconfirmed']);
  const failed = facts.attempts.at(-1);
  assert.ok(failed?.status === 'failed');
  assert.equal(failed.error.code, 'send-unconfirmed');
});

test('an already aborted schedulingSignal does not call the provider', { timeout: 5_000 }, async () => {
  const facts = sink();
  const scheduling = new AbortController();
  scheduling.abort(new ServiceError('scheduler-fatal'));
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream() { calls += 1; yield { type: 'result', text: 'no', stop: 'stop' }; } };
  assert.equal(await dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    schedulingSignal: scheduling.signal,
  }), policy(facts, false)), null);
  assert.equal(calls, 0);
  assert.deepEqual(facts.confirms, []);
  assert.equal(facts.cancels, 0);
  assert.deepEqual(facts.failures, ['scheduler-fatal']);
  const failed = facts.attempts.at(-1);
  assert.ok(failed?.status === 'failed');
  assert.equal(failed.error.code, 'scheduler-fatal');
});

test('the owning signal wins over schedulingSignal', { timeout: 5_000 }, async () => {
  const facts = sink();
  const user = new AbortController();
  const scheduling = new AbortController();
  const entered = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = { async *stream(_request, signal) {
    entered.resolve();
    await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  } };
  const pending = dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    signal: user.signal,
    schedulingSignal: scheduling.signal,
  }), policy(facts));
  await entered.promise;
  scheduling.abort(new ServiceError('send-unconfirmed'));
  user.abort();
  assert.equal(await pending, null);
  assert.equal(facts.cancels, 1);
  assert.deepEqual(facts.failures, []);
  assert.deepEqual(facts.confirms, []);
});

test('the owning deadline wins over a later schedulingSignal', { timeout: 5_000 }, async () => {
  const facts = sink();
  const scheduling = new AbortController();
  const entered = Promise.withResolvers<void>();
  const protocol: ProviderProtocol = { async *stream(_request, signal) {
    entered.resolve();
    await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
  } };
  const pending = dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    deadlineAt: new Date(Date.now() + 40).toISOString(),
    schedulingSignal: scheduling.signal,
  }), policy(facts));
  await entered.promise;
  assert.equal(await pending, null);
  scheduling.abort(new ServiceError('send-unconfirmed'));
  assert.deepEqual(facts.failures, ['deadline']);
  assert.equal(facts.cancels, 0);
  assert.deepEqual(facts.confirms, []);
});

test('deadline and the owning signal outrank an already aborted schedulingSignal', { timeout: 5_000 }, async () => {
  const facts = sink();
  const scheduling = new AbortController();
  scheduling.abort(new ServiceError('send-unconfirmed'));
  const user = new AbortController();
  user.abort();
  let calls = 0;
  const protocol: ProviderProtocol = { async *stream() { calls += 1; } };
  assert.equal(await dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', {
    signal: user.signal,
    deadlineAt: new Date(Date.now() - 1_000).toISOString(),
    schedulingSignal: scheduling.signal,
  }), policy(facts)), null);
  assert.equal(calls, 0);
  assert.deepEqual(facts.failures, ['deadline']);
  assert.equal(facts.cancels, 0);
});

test('an experimental answer records schedulingAccepted only for an adoptable result', { timeout: 5_000 }, async () => {
  const adoptable = await scheduled([{ type: 'result', text: 'hi', stop: 'stop' }]);
  assert.equal(adoptable.status, 'succeeded');
  assert.equal(adoptable.schedulingAccepted, true);

  const calls = await scheduled([{
    type: 'result', text: '', stop: 'tools',
    toolCalls: [{ id: 'call-1', name: 'lookup', arguments: '{}' }],
  }]);
  assert.equal(calls.status, 'succeeded');
  assert.equal(calls.schedulingAccepted, true);

  const rejectedEvents: Extract<ModelEvent, { type: 'result' }>[] = [
    { type: 'result', text: 'cut', stop: 'length' },
    { type: 'result', text: '', stop: 'tools', toolCalls: [
      { id: 'same', name: 'lookup', arguments: '{}' },
      { id: 'same', name: 'other', arguments: '{}' },
    ] },
    { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: '', name: 'lookup', arguments: '{}' }] },
    { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'call-1', name: '', arguments: '{}' }] },
  ];
  for (const event of rejectedEvents) {
    const rejected = await scheduled([event]);
    assert.equal(rejected.status, 'succeeded');
    assert.equal(Object.hasOwn(rejected, 'schedulingAccepted'), false);
  }
});

test('a request outside the experiment does not record schedulingAccepted', { timeout: 5_000 }, async () => {
  const plain = await scheduled([{ type: 'result', text: 'hi', stop: 'stop' }], frozen());
  assert.equal(plain.status, 'succeeded');
  assert.equal(Object.hasOwn(plain, 'schedulingAccepted'), false);
});

/** One experimental answer through the same dispatch main and child use. */
async function scheduled(events: readonly Extract<ModelEvent, { type: 'result' }>[], request = experimental()): Promise<AttemptRecord> {
  const facts = sink();
  const protocol: ProviderProtocol = { async *stream() {
    for (const event of events) yield event;
  } };
  const result = await dispatchAttempt(dispatch(facts, protocol, 'http://127.0.0.1:9/v1', { request }), policy(facts));
  assert.ok(result !== null);
  const terminal = facts.attempts.at(-1);
  assert.ok(terminal !== undefined);
  return terminal;
}

function experimental(): FrozenRequest {
  const request = frozen();
  request.scheduling = PROJECTION;
  return request;
}

/** Poll until `ready` or the attempt is stuck. */
async function until(ready: () => boolean): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (!ready()) {
    if (Date.now() > deadline) assert.fail('timed out waiting for transport confirmation');
    await new Promise(resolve => setTimeout(resolve, 5));
  }
}

function withTimeout(promise: Promise<void>, message: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(message)), 1_000);
    promise.then(() => { clearTimeout(timer); resolve(); }, error => { clearTimeout(timer); reject(error); });
  });
}
