/** A plain stop that also carries complete tool calls is a tool round.

    The protocol adapter relabels that finish to `tools` and dispatches the
    calls. An empty id, a repeated id, or a non-string argument is still
    `invalid-stream` and dispatches nothing. Argument text is not parsed
    here, so a non-JSON string follows the same tool round as `tool_calls`
    and fails later as `failed`/`invalid-arguments`. A call the batch never
    attempts — a sibling that does not reach its turn, or a rejected batch —
    stays `not-executed`. `length` and a plain stop stay on their existing
    paths. Frames come from a local Chat Completions server, not an injected
    result. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { Provider } from '../src/definitions/provider.js';
import { createAgentServer, defineInteractiveChannel, defineTool } from '../src/index.js';
import { chatCompletions } from '../src/llm/protocol.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access } from '../src/session/session.js';
import { PRINCIPAL } from './fakes.js';

type JournalLine = { changes: { id: string; value: Record<string, unknown> }[] };

const COMPLETE = {
  tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: 'echo', arguments: '{"query":"hi"}' } }],
};
const INCOMPLETE = {
  tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { arguments: '{"query":"hi' } }],
};
const EMPTY_ID = {
  tool_calls: [{ index: 0, id: '', type: 'function', function: { name: 'echo', arguments: '{"query":"hi"}' } }],
};
const EMPTY_NAME = {
  tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: '', arguments: '{"query":"hi"}' } }],
};
const DUPLICATE_ID = {
  tool_calls: [
    { index: 0, id: 'call-1', type: 'function', function: { name: 'echo', arguments: '{"query":"hi"}' } },
    { index: 1, id: 'call-1', type: 'function', function: { name: 'echo', arguments: '{"query":"yo"}' } },
  ],
};
const BAD_ARGUMENT = {
  tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: 'echo', arguments: 1 } }],
};

function frame(finish: string, delta: Record<string, unknown>): string {
  return `data: ${JSON.stringify({ choices: [{ index: 0, delta, finish_reason: finish }] })}\n\ndata: [DONE]\n\n`;
}

function provider(baseUrl: string): Provider {
  return {
    id: 'prov',
    type: 'chat-completions',
    baseUrl,
    auth: { scheme: 'bearer', credentialRef: 'key' },
    models: [{ id: 'text', contextTokens: 8192, maxOutputTokens: 512 }],
  };
}

/** Serve scripted SSE bodies in order. A later request repeats the last body so a still-open turn cannot hang the test. */
async function serve(t: TestContext, bodies: readonly string[]): Promise<string> {
  let index = 0;
  const server = http.createServer((incoming, response) => {
    incoming.resume();
    const body = bodies[Math.min(index, bodies.length - 1)] ?? '';
    index += 1;
    const bytes = Buffer.from(body, 'utf8');
    response.writeHead(200, { 'content-type': 'text/event-stream', 'content-length': bytes.byteLength, connection: 'close' });
    response.on('error', () => undefined);
    response.end(bytes);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => {
    server.closeAllConnections();
    return new Promise<void>(resolve => server.close(() => resolve()));
  });
  const address = server.address();
  assert.ok(address !== null && typeof address === 'object');
  return `http://127.0.0.1:${address.port}/v1`;
}

type Observed = {
  outcome: unknown;
  executed: number;
  toolInquiries: Access[];
  calls: { id: string; value: Record<string, unknown> }[];
  attempts: Record<string, unknown>[];
};

/** One interactive turn against the real adapter. Tool inquiries are host decisions that name a tool. */
async function turn(
  t: TestContext,
  bodies: readonly string[],
  authorize: (access: Access) => boolean | null | undefined = () => true,
): Promise<Observed> {
  const baseUrl = await serve(t, bodies);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-stop-tools-'));
  let executed = 0;
  const inquiries: Access[] = [];
  const echo = defineTool({
    name: 'echo',
    description: 'Echo one query.',
    parameters: { type: 'object', properties: { query: { type: 'string' } }, required: ['query'] },
    execute: () => {
      executed += 1;
      return { echoed: 'hi' };
    },
  });
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.',
      sampling: { maxOutputTokens: 256 }, tools: ['echo'],
    })],
    providers: [provider(baseUrl)],
    registeredTools: [echo],
    authorize: access => {
      inquiries.push(access);
      return authorize(access);
    },
    resolveCredential: () => 'secret',
    protocol: chatCompletions,
  }) as AgentServer;
  t.after(async () => {
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const outcome = await (await session.submit('r1', 'hello')).wait();
  await session.whenIdle();
  const lines = readFileSync(join(dataDir, 'chat', `${session.sessionId}.jsonl`), 'utf8')
    .trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
  const changes = lines.flatMap(line => line.changes);
  return {
    outcome,
    executed,
    toolInquiries: inquiries.filter(access => access.tool !== undefined),
    calls: changes.filter(change => change.id.startsWith('call:')),
    attempts: changes.filter(change => change.id.startsWith('attempt:')).map(change => change.value),
  };
}

test('a stop that carries a complete tool call dispatches it as a tool round', async t => {
  const seen = await turn(t, [frame('stop', COMPLETE), frame('stop', { content: 'done' })]);
  assert.equal(seen.executed, 1);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'done' });
  const succeeded = seen.attempts.filter(attempt => attempt.status === 'succeeded');
  assert.equal(succeeded[0]?.stop, 'tools');
  assert.equal(succeeded.at(-1)?.stop, 'stop');
});

function assertInvalidStream(seen: Observed): void {
  assert.equal(seen.executed, 0);
  assert.deepEqual(seen.outcome, { status: 'failed', code: 'invalid-stream', retryable: false });
  assert.deepEqual(seen.calls, []);
  assert.deepEqual(seen.toolInquiries, []);
  assert.deepEqual(seen.attempts.map(attempt => attempt.status), ['pending', 'failed']);
  assert.deepEqual(seen.attempts[1]?.error, { code: 'invalid-stream' });
}

test('a stop with an empty call id is invalid-stream and dispatches nothing', async t => {
  assertInvalidStream(await turn(t, [frame('stop', EMPTY_ID)]));
});

test('a stop with an empty call name is invalid-stream and dispatches nothing', async t => {
  assertInvalidStream(await turn(t, [frame('stop', EMPTY_NAME)]));
});

test('a stop with a duplicate call id is invalid-stream and dispatches nothing', async t => {
  assertInvalidStream(await turn(t, [frame('stop', DUPLICATE_ID)]));
});

test('a stop with a non-string tool argument is invalid-stream and dispatches nothing', async t => {
  assertInvalidStream(await turn(t, [frame('stop', BAD_ARGUMENT)]));
});

const BROKEN_ARGUMENTS = {
  tool_calls: [{ index: 0, id: 'call-1', type: 'function', function: { name: 'echo', arguments: '{"query":' } }],
};

function assertInvalidArguments(seen: Observed): void {
  assert.equal(seen.executed, 0);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'done' });
  assert.equal(seen.attempts.find(attempt => attempt.status === 'succeeded')?.stop, 'tools');
  assert.equal(seen.calls[0]?.value.status, 'failed');
  assert.equal((seen.calls[0]?.value.error as { code?: string } | undefined)?.code, 'invalid-arguments');
}

test('a stop with unparseable argument JSON fails as invalid-arguments and does not execute', async t => {
  assertInvalidArguments(await turn(t, [frame('stop', BROKEN_ARGUMENTS), frame('stop', { content: 'done' })]));
});

test('a tool_calls finish with unparseable argument JSON fails the same way', async t => {
  assertInvalidArguments(await turn(t, [frame('tool_calls', BROKEN_ARGUMENTS), frame('stop', { content: 'done' })]));
});

test('a later sibling that never reaches its turn stays not-executed', async t => {
  const pair = {
    tool_calls: [
      { index: 0, id: 'call-1', type: 'function', function: { name: 'echo', arguments: '{"query":"hi"}' } },
      { index: 1, id: 'call-2', type: 'function', function: { name: 'echo', arguments: '{"query":"yo"}' } },
    ],
  };
  const seen = await turn(t, [frame('stop', pair)], access => (
    access.action === 'execute' && access.tool?.name === 'echo' ? null : true
  ));
  assert.equal(seen.executed, 0);
  assert.deepEqual(seen.outcome, { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual(seen.calls.map(call => [call.value.status, (call.value.error as { code?: string }).code]), [
    ['not-executed', 'authorization-unavailable'],
    ['not-executed', 'authorization-unavailable'],
  ]);
});

test('an uninvited end is unknown and the legal sibling still runs', async t => {
  const mixed = {
    tool_calls: [
      { index: 0, id: 'call-1', type: 'function', function: { name: 'end', arguments: '{"answer":"x"}' } },
      { index: 1, id: 'call-2', type: 'function', function: { name: 'echo', arguments: '{"query":"hi"}' } },
    ],
  };
  const seen = await turn(t, [frame('stop', mixed), frame('stop', { content: 'done' })]);
  assert.equal(seen.executed, 1);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'done' });
  const latest = new Map(seen.calls.map(call => [call.id, call.value]));
  assert.deepEqual([...latest.values()].map(value => [value.name, value.status, (value.error as { code?: string } | undefined)?.code]), [
    ['end', 'not-executed', 'tool-not-allowed'],
    ['echo', 'succeeded', undefined],
  ]);
});

test('a tool_calls finish still dispatches the complete call', async t => {
  const seen = await turn(t, [frame('tool_calls', COMPLETE), frame('stop', { content: 'done' })]);
  assert.equal(seen.executed, 1);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'done' });
});

test('a length finish drops an incomplete tool call and does not dispatch it', async t => {
  const seen = await turn(t, [frame('length', INCOMPLETE)]);
  assert.deepEqual(seen.outcome, { status: 'failed', code: 'truncated-output' });
  assert.equal(seen.executed, 0);
  assert.deepEqual(seen.calls, []);
  assert.deepEqual(seen.toolInquiries, []);
});

test('a plain stop without tool calls completes', async t => {
  const seen = await turn(t, [frame('stop', { content: 'done' })]);
  assert.deepEqual(seen.outcome, { status: 'completed', output: 'done' });
  assert.equal(seen.executed, 0);
  assert.deepEqual(seen.calls, []);
  assert.deepEqual(seen.toolInquiries, []);
});
