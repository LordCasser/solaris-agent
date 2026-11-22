/** Milestone: real stdio MCP plus a trusted interactive submitter.

    Default `npm test` skips this file. Set `SOLARIS_SUBMITTER_STDIO=1` to
    spawn `scripts/submitter-mcp-fixture.py`. The model double only emits
    `mcp_register`; signing and projection stay on the host declaration. */
import assert from 'node:assert/strict';
import { createHmac, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { DatabaseSync } from 'node:sqlite';

import { createAgentServer, defineInteractiveChannel, defineMcpTools } from '../src/index.js';
import type { McpSubmitterClaims, McpToolSource } from '../src/index.js';
import type { ModelRequest, ModelToolCall, ProviderProtocol } from '../src/llm/types.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { PROVIDER, PRINCIPAL, ScriptedProtocol } from './fakes.js';

const ENABLED = process.env.SOLARIS_SUBMITTER_STDIO === '1';
const SKIP = ENABLED ? false : 'set SOLARIS_SUBMITTER_STDIO=1 to spawn the stdio fixture';
/** `npm test` runs with cwd `typescript/`, so this is the repo fixture. */
const FIXTURE = join(process.cwd(), '..', 'scripts', 'submitter-mcp-fixture.py');
const AUDIENCE = 'fixture:register';
const HMAC_KEY = 'solaris-submitter-fixture';
const NAMESPACE = 'chat-test';
const SECRET_MARKERS = [NAMESPACE, HMAC_KEY, 'dev.solaris-agent/submitter-attestation', 'party-'];

type Registration = {
  session_id: string;
  request_id: string;
  submitter_id: string;
  arguments_json: string;
};

/** One model step: either a single `mcp_register` call or a final reply. */
class RegisterProtocol implements ProviderProtocol {
  readonly requests: ModelRequest[] = [];
  private readonly steps: { operation?: string; text?: string }[];

  constructor(steps: readonly { operation?: string; text?: string }[]) {
    this.steps = [...steps];
  }

  async *stream(request: ModelRequest): AsyncGenerator<{ type: 'result'; text: string; stop: 'stop' | 'tools'; toolCalls?: ModelToolCall[] }> {
    this.requests.push(request);
    const step = this.steps.shift() ?? { text: 'done' };
    if (step.operation !== undefined) {
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [{ id: `c-${step.operation}`, name: 'mcp_register', arguments: JSON.stringify({ operation: step.operation }) }],
      };
      return;
    }
    yield { type: 'result', text: step.text ?? 'done', stop: 'stop' };
  }
}

function sign(claims: McpSubmitterClaims, argumentsOverride?: Record<string, unknown>): string {
  const payload = {
    ...claims,
    ...(argumentsOverride === undefined ? {} : { arguments: argumentsOverride }),
    exp: Math.floor(Date.now() / 1000) + 120,
  };
  const body = Buffer.from(JSON.stringify(payload), 'utf8').toString('base64url');
  const mac = createHmac('sha256', HMAC_KEY).update(body, 'ascii').digest('hex');
  return `${body}.${mac}`;
}

function projectResult(text: string): string {
  const parsed: unknown = JSON.parse(text);
  if (typeof parsed !== 'object' || parsed === null || !('status' in parsed)) return 'projected';
  const status = (parsed as { status?: unknown }).status;
  return status === 'recorded' ? 'recorded' : 'projected';
}

function attestations(mismatch: { on: boolean }): { register: { audience: string; sign(claims: McpSubmitterClaims): string; projectResult(text: string): string } } {
  return {
    register: {
      audience: AUDIENCE,
      sign: claims => sign(claims, mismatch.on && claims.arguments.operation === 'mismatch' ? { operation: 'other' } : undefined),
      projectResult,
    },
  };
}

function registrations(databasePath: string): Registration[] {
  const database = new DatabaseSync(databasePath, { readOnly: true });
  try {
    const rows = database.prepare(
      'SELECT session_id, request_id, submitter_id, arguments_json FROM registrations ORDER BY request_id',
    ).all() as Registration[];
    return rows.map(row => ({
      session_id: row.session_id,
      request_id: row.request_id,
      submitter_id: row.submitter_id,
      arguments_json: row.arguments_json,
    }));
  } finally {
    database.close();
  }
}

async function workspace(t: TestContext, protocol: ProviderProtocol, mismatch: { on: boolean } = { on: false }): Promise<{ session: Session; sessionId: string; databasePath: string; source: McpToolSource }> {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-submitter-mcp-'));
  const databasePath = join(dataDir, 'registrations.sqlite');
  const sessionId = randomUUID();
  const source = defineMcpTools({
    command: ['python3', FIXTURE, databasePath],
    submitterAttestations: attestations(mismatch),
  });
  await source.connect();
  const server = createAgentServer({
    dataDir,
    channels: [defineInteractiveChannel({
      name: 'chat',
      version: '1',
      model: 'prov/text',
      instructions: 'Chat.',
      tools: ['mcp_register'],
    })],
    providers: [PROVIDER],
    mcpSources: [source],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const session = server.createSession({ channel: 'chat', sessionId, principal: PRINCIPAL });
  t.after(async () => {
    await source.connection?.close();
    await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { session, sessionId, databasePath, source };
}

function publicText(session: Session, protocol: RegisterProtocol, receipts: unknown[]): string {
  return JSON.stringify({
    requests: protocol.requests,
    receipts,
    messages: session.messages(),
  });
}

test('two followUps record distinct registrations and keep submitter material off the model', { skip: SKIP, timeout: 30_000 }, async t => {
  const protocol = new RegisterProtocol([
    { operation: 'alpha' },
    { text: 'done-a' },
    { operation: 'beta' },
    { text: 'done-b' },
  ]);
  const { session, sessionId, databasePath } = await workspace(t, protocol);
  const first = await session.submit('A', 'register-a', { submitter: { namespace: NAMESPACE, id: 'party-a' } });
  const receiptA = await first.wait();
  const second = await session.submit('B', 'register-b', { mode: 'followUp', submitter: { namespace: NAMESPACE, id: 'party-b' } });
  const receiptB = await second.wait();
  await session.whenIdle();
  assert.deepEqual(receiptA, { status: 'completed', output: 'done-a' });
  assert.deepEqual(receiptB, { status: 'completed', output: 'done-b' });
  assert.deepEqual(registrations(databasePath), [
    { session_id: sessionId, request_id: 'A', submitter_id: 'party-a', arguments_json: '{"operation":"alpha"}' },
    { session_id: sessionId, request_id: 'B', submitter_id: 'party-b', arguments_json: '{"operation":"beta"}' },
  ]);
  const visible = publicText(session, protocol, [receiptA, receiptB]);
  for (const marker of SECRET_MARKERS) assert.equal(visible.includes(marker), false, marker);
  assert.equal(visible.includes('done-a'), true);
  assert.equal(visible.includes('recorded'), true);
});

test('a missing submitter or a mismatched argument digest adds no registration', { skip: SKIP, timeout: 30_000 }, async t => {
  const protocol = new RegisterProtocol([
    { operation: 'plain' },
    { text: 'after-plain' },
    { operation: 'mismatch' },
    { text: 'after-bad' },
  ]);
  const mismatch = { on: false };
  const { session, databasePath } = await workspace(t, protocol, mismatch);
  const missing = await (await session.submit('plain', 'no-submitter')).wait();
  assert.deepEqual(registrations(databasePath), []);

  mismatch.on = true;
  const rejected = await (await session.submit('bad', 'wrong-digest', {
    mode: 'followUp',
    submitter: { namespace: NAMESPACE, id: 'party-c' },
  })).wait();
  assert.deepEqual(registrations(databasePath), []);
  assert.equal(missing.status, 'completed');
  assert.equal(rejected.status, 'completed');
  const tools = session.messages().messages.filter(message => message.role === 'tool');
  assert.equal(tools.length, 2);
  assert.equal(tools.every(message => message.isError === true), true);
  const visible = publicText(session, protocol, [missing, rejected]);
  for (const marker of [...SECRET_MARKERS, 'party-c']) assert.equal(visible.includes(marker), false, marker);
});
