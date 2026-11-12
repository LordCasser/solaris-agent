/** End-to-end tests of the minimal generation loop with an injected fake protocol. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import type { GenerationChannelInput } from '../src/definitions/generationChannel.js';
import { defineGenerationChannel, ModelError, ServiceError } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { FakeProtocol, makeServer, PRINCIPAL } from './fakes.js';

type JournalLine = { version: number; seq: number; changes: { id: string; value: Record<string, unknown> }[] };

function journalLines(dataDir: string, session: Session): JournalLine[] {
  const path = join(dataDir, 'gen', `${session.sessionId}.jsonl`);
  const text = readFileSync(path, 'utf8');
  return text.trimEnd().split('\n').map(line => JSON.parse(line) as JournalLine);
}

function changes(lines: JournalLine[], prefix: string): Record<string, unknown>[] {
  return lines.flatMap(line => line.changes).filter(change => change.id.startsWith(prefix)).map(change => change.value);
}

function setup(t: TestContext, protocol: FakeProtocol, readOutput?: (text: string, content: string) => unknown): { server: AgentServer; dataDir: string } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-generation-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const server = makeServer(dataDir, protocol, readOutput);
  return { server, dataDir };
}

function create(server: AgentServer): Session {
  return server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
}

test('completed submission returns validated output and persists JSONL', async t => {
  const protocol = new FakeProtocol({ text: 'answer' });
  const { server, dataDir } = setup(t, protocol, text => ({ text: text.toUpperCase() }));
  const session = create(server);
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { text: 'ANSWER' } });
  assert.equal(session.view().status, 'completed');
  const lines = journalLines(dataDir, session);
  assert.deepEqual(lines.map(line => line.seq), lines.map((_line, index) => index + 1));
  assert.ok(lines.every(line => line.version === 1));
  assert.equal(lines[0].changes[0].id, 'session');
  assert.equal(lines[0].changes[0].value.kind, 'generation');
  const requests = changes(lines, 'request:');
  assert.equal(requests.length, 2);
  const { result, ...metadata } = requests[1];
  assert.deepEqual(metadata, requests[0]);
  assert.deepEqual(result, { blocks: [{ type: 'text', text: 'answer' }], stop: 'stop' });
  assert.equal(requests[0].model, 'prov/text');
  assert.equal(requests[0].wireModel, 'text');
  assert.equal(requests[0].maxOutputTokens, 256);
  const messages = requests[0].messages as { role: string; content: string }[];
  assert.equal(messages.length, 2);
  assert.equal(messages[0].role, 'system');
  assert.ok(messages[0].content.startsWith('<baseline_conduct>'));
  assert.ok(messages[0].content.includes('Answer briefly.'));
  assert.equal(messages[1].content, 'hello');
  const attempts = changes(lines, 'attempt:');
  assert.equal(attempts.length, 2);
  assert.deepEqual(attempts.map(attempt => attempt.status), ['pending', 'succeeded']);
  assert.equal(attempts[1].startedAt, attempts[0].startedAt);
  assert.equal('text' in attempts[1], false);
  assert.equal('blocks' in attempts[1], false);
  const ref = attempts[1].responseRef;
  assert.equal(typeof ref, 'string');
  const adopted = lines.find(line => line.changes.some(change => change.id === `attempt:${String(ref)}:1` && change.value.status === 'succeeded'))!;
  assert.ok(adopted.changes.some(change => change.id === `request:${String(ref)}` && change.value.result !== undefined));
  const logicalAttempt = session.journal.records.get(`attempt:${String(ref)}:1`) as Record<string, unknown>;
  const logicalRequest = session.journal.records.get(`request:${String(ref)}`) as { result: unknown };
  assert.equal(logicalAttempt.text, 'answer');
  assert.deepEqual(logicalAttempt.blocks, [{ type: 'text', text: 'answer' }]);
  assert.deepEqual(logicalRequest.result, { text: logicalAttempt.text, blocks: logicalAttempt.blocks, stop: logicalAttempt.stop });
});

test('generation channel rejects tool configuration at declaration time', () => {
  const declaration: GenerationChannelInput & { tools: unknown[] } = {
    name: 'gen',
    version: '1',
    model: 'prov/text',
    instructions: 'Answer briefly.',
    tools: [],
  };
  assert.throws(() => defineGenerationChannel(declaration), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'invalid-channel');
    return true;
  });
});

test('same request id returns the original submission without a second model call', async t => {
  const protocol = new FakeProtocol();
  const { server } = setup(t, protocol, text => ({ text }));
  const session = create(server);
  const submission = await session.submit('r1', 'hello');
  assert.equal((await submission.wait()).status, 'completed');
  const again = await session.submit('r1', 'hello');
  assert.equal(again, submission);
  assert.deepEqual(await again.wait(), { status: 'completed', output: { text: 'answer' } });
  assert.equal(protocol.calls, 1);
});

test('model error fails the submission and persists a failed attempt', async t => {
  const protocol = new FakeProtocol({ error: new ModelError('model-auth') });
  const { server, dataDir } = setup(t, protocol, text => ({ text }));
  const session = create(server);
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'failed', code: 'model-auth', retryable: false });
  assert.equal(session.view().status, 'failed');
  const attempts = changes(journalLines(dataDir, session), 'attempt:');
  assert.equal(attempts.length, 2);
  assert.deepEqual(attempts.map(attempt => attempt.status), ['pending', 'failed']);
  assert.equal(attempts[1].startedAt, attempts[0].startedAt);
  assert.deepEqual(attempts[1].error, { code: 'model-auth' });
  assert.equal(protocol.calls, 1);
});

test('second request id is rejected with input-limit 409', async t => {
  const { server } = setup(t, new FakeProtocol(), text => ({ text }));
  const session = create(server);
  await session.submit('r1', 'hello');
  await assert.rejects(session.submit('r2', 'again'), (error: unknown) => {
    assert.ok(error instanceof ServiceError);
    assert.equal(error.code, 'input-limit');
    assert.equal(error.status, 409);
    return true;
  });
});

test('same session id returns the original session', async t => {
  const { server } = setup(t, new FakeProtocol(), text => ({ text }));
  const session = create(server);
  const again = server.createSession({ channel: 'gen', sessionId: session.sessionId, principal: PRINCIPAL });
  assert.equal(again, session);
});

test('truncated or tool-call results fail without publishing output', async t => {
  const truncated = setup(t, new FakeProtocol({ text: 'partial', stop: 'length' }), text => ({ text }));
  const truncatedSession = create(truncated.server);
  const truncatedSubmission = await truncatedSession.submit('r1', 'hello');
  assert.deepEqual(await truncatedSubmission.wait(), { status: 'failed', code: 'truncated-output' });
  const withTools = setup(t, new FakeProtocol({ toolCalls: [{ id: 'c1', name: 'lookup', arguments: '{}' }] }), text => ({ text }));
  const toolsSession = create(withTools.server);
  const toolsSubmission = await toolsSession.submit('r1', 'hello');
  assert.deepEqual(await toolsSubmission.wait(), { status: 'failed', code: 'unexpected-tool-call' });
  const terminals = changes(journalLines(withTools.dataDir, toolsSession), 'input:');
  assert.equal(terminals.at(-1)?.status, 'failed');
  assert.equal('output' in (terminals.at(-1) ?? {}), false);
});

test('output validation covers raw text, invalid-output and ServiceError passthrough', async t => {
  const raw = setup(t, new FakeProtocol({ text: 'plain' }));
  const rawSession = create(raw.server);
  const rawSubmission = await rawSession.submit('r1', 'hello');
  assert.deepEqual(await rawSubmission.wait(), { status: 'completed', output: 'plain' });
  const broken = setup(t, new FakeProtocol({ text: 'plain' }), () => {
    throw new Error('bad output');
  });
  const brokenSession = create(broken.server);
  const brokenSubmission = await brokenSession.submit('r1', 'hello');
  assert.deepEqual(await brokenSubmission.wait(), { status: 'failed', code: 'invalid-output' });
  const refused = setup(t, new FakeProtocol({ text: 'plain' }), () => {
    throw new ServiceError('forbidden-output', 403);
  });
  const refusedSession = create(refused.server);
  const refusedSubmission = await refusedSession.submit('r1', 'hello');
  assert.deepEqual(await refusedSubmission.wait(), { status: 'failed', code: 'forbidden-output' });
});
