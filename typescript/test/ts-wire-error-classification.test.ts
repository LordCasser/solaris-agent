/** Wire error classification: one HTTP status table, identical in all three SDKs.

    Python (`allow_redirects=False`) and Rust (`redirect::Policy::none()`) hand a 3xx
    response to the status table, so a redirect is a configuration error
    (`invalid-request`, not retryable) and never a transport failure. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { createAgentServer, defineGenerationChannel, ModelError } from '../src/index.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { ModelRequest } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PRINCIPAL } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };
type Reply = (response: http.ServerResponse) => void;

function provider(baseUrl: string): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
  };
}

function request(baseUrl: string): ModelRequest {
  return {
    provider: provider(baseUrl),
    payload: { model: 'text', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 32 },
    secret: 'sk-test',
  };
}

/** Serve the reply on an ephemeral port and return the base URL the protocol posts to. */
async function serve(t: TestContext, reply: Reply): Promise<string> {
  const server = http.createServer((incoming, response) => {
    incoming.resume();
    reply(response);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    // A kept-alive socket would otherwise hold `close` open until its idle timeout.
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  return `http://127.0.0.1:${address.port}/v1`;
}

/** Run one real wire call to completion and return the failure it raised. */
async function failure(baseUrl: string): Promise<ModelError> {
  try {
    for await (const event of chatCompletions.stream(request(baseUrl), new AbortController().signal)) void event;
  } catch (error) {
    assert.ok(error instanceof ModelError, `expected a ModelError, got ${String(error)}`);
    return error;
  }
  assert.fail('the protocol must report a failure');
}

test('redirect statuses are invalid-request and never retryable transport', async t => {
  const reply = { status: 301 };
  const baseUrl = await serve(t, response => {
    response.writeHead(reply.status, { location: '/moved', 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { code: 'moved' } }));
  });
  for (reply.status of [301, 302, 307, 308]) {
    const error = await failure(baseUrl);
    assert.equal(error.code, 'invalid-request', `status ${reply.status}`);
    assert.equal(error.retryable, false, `status ${reply.status}`);
  }
});

test('a redirect body still carries the provider error code into the classification', async t => {
  const baseUrl = await serve(t, response => {
    response.writeHead(308, { location: '/moved', 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { code: 'context_length_exceeded' } }));
  });
  const error = await failure(baseUrl);
  assert.equal(error.code, 'context-overflow');
  assert.equal(error.retryable, false);
});

test('client error statuses stay invalid-request', async t => {
  const baseUrl = await serve(t, response => {
    response.writeHead(400, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { message: 'bad request' } }));
  });
  const error = await failure(baseUrl);
  assert.equal(error.code, 'invalid-request');
  assert.equal(error.retryable, false);
});

test('server error statuses stay retryable transport', async t => {
  const baseUrl = await serve(t, response => {
    response.writeHead(500, { 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { message: 'boom' } }));
  });
  const error = await failure(baseUrl);
  assert.equal(error.code, 'transport');
  assert.equal(error.retryable, true);
});

test('an unreachable provider stays retryable transport', async () => {
  // Port 1 on loopback has no listener: the connection is refused, not answered.
  const error = await failure('http://127.0.0.1:1/v1');
  assert.equal(error.code, 'transport');
  assert.equal(error.retryable, true);
});

test('a redirect fails the input and its attempt with invalid-request', async t => {
  const baseUrl = await serve(t, response => {
    response.writeHead(302, { location: '/moved', 'content-type': 'application/json' });
    response.end(JSON.stringify({ error: { code: 'moved' } }));
  });
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-wire-errors-'));
  const server: AgentServer = createAgentServer({
    dataDir,
    channels: [defineGenerationChannel({ name: 'gen', version: '1', model: 'prov/text', instructions: 'Answer briefly.' })],
    providers: [provider(baseUrl)],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: chatCompletions,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session: Session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'invalid-request', retryable: false });
  const lines = readFileSync(join(dataDir, 'gen', `${session.sessionId}.jsonl`), 'utf8')
    .trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const attempts = lines.flatMap(line => line.changes)
    .filter(change => change.id.startsWith('attempt:')).map(change => change.value);
  assert.deepEqual(attempts.map(attempt => attempt.status), ['pending', 'failed']);
  assert.deepEqual(attempts[1].error, { code: 'invalid-request' });
});
