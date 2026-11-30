/** Layer 1: Three-mode CompletionPolicy (open | strict | collaborative) & in-place submit_turn_output feedback. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineProfile, defineTool, ServiceError } from '../src/index.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const helperTool = defineTool({
  name: 'helper',
  description: 'Helper tool.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ ok: true }),
});

test('defineProfile rejects legacy toolScheduling.mode key', () => {
  assert.throws(
    () => defineProfile({
      id: 'bad',
      instructions: 'x',
      models: { default: 'prov/fast' },
      toolScheduling: { mode: 'async' } as unknown as Record<string, unknown>,
    }),
    (e: unknown) => e instanceof ServiceError && e.code === 'invalid-profile',
  );
});

test('open mode omits submit_turn_output and completes on plain text stop', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-open-');
  const protocol = new MockProtocol([{ text: 'plain answer', stop: 'stop' }]);
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [makeProfile({ id: 'open-p', completion: { mode: 'open' } })],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'open-p' });
  await session.submit('hi');
  await session.whenIdle();

  assert.equal(protocol.requests.length, 1);
  const req = protocol.requests[0]!;
  assert.equal((req.payload.tools ?? []).some(tool => tool.name === 'submit_turn_output'), false);
  assert.equal(req.payload.messages[0]!.content.includes('submit_turn_output'), false);

  const turns = session.turns('main');
  assert.equal(turns.length, 1);
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') {
    assert.equal(turns[0]!.output, 'plain answer');
    assert.equal(turns[0]!.outputKind, 'reply');
  }
  await session.close();
});

test('strict mode enforces submit_turn_output, gives in-place validation feedback without deleting assistant history, and preserves KV prefix', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-strict-');
  let validateCalls = 0;
  const protocol = new MockProtocol([
    // Step 1: Model attempts plain text stop -> rejected by strict gate, reminded
    { text: 'I forgot the schema', stop: 'stop' },
    // Step 2: Model mixes submit_turn_output with sibling tool -> rejected in-place
    {
      text: '',
      stop: 'tools',
      toolCalls: [
        { id: 'c1', name: 'helper', arguments: '{}' },
        { id: 'c2', name: 'submit_turn_output', arguments: '{"score":10}' },
      ],
    },
    // Step 3: Model calls submit_turn_output alone, but host validate() rejects score < 50
    {
      text: 'submitting draft',
      stop: 'tools',
      toolCalls: [{ id: 'c3', name: 'submit_turn_output', arguments: '{"score":10}' }],
    },
    // Step 4: Model revises to score 95 -> accepted & normalized
    {
      text: 'submitting final',
      stop: 'tools',
      toolCalls: [{ id: 'c4', name: 'submit_turn_output', arguments: '{"score":95}' }],
    },
  ]);

  const strictProfile = makeProfile({
    id: 'strict-p',
    tools: ['helper'],
    completion: {
      mode: 'strict',
      outputSchema: {
        type: 'object',
        properties: { score: { type: 'integer' } },
        required: ['score'],
      },
      validate: (candidate: unknown) => {
        validateCalls += 1;
        const c = candidate as { score: number };
        if (c.score < 50) {
          return { accepted: false, feedback: 'Score must be at least 50.', code: 'too-low' };
        }
        return { accepted: true, normalizedOutput: { score: c.score, grade: 'A' } };
      },
    },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [strictProfile],
    registeredTools: [helperTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'strict-p' });
  await session.submit('grade this');
  await session.whenIdle();

  assert.equal(protocol.calls, 4);
  assert.equal(validateCalls, 2);

  // Prefix KV Cache check: system[0] byte-identical across all 4 steps
  const sys0 = protocol.requests[0]!.payload.messages[0]!.content;
  assert.ok(sys0.includes('submit_turn_output'));
  for (const r of protocol.requests) {
    assert.equal(r.payload.messages[0]!.content, sys0);
  }

  // Step 4 request must still retain Step 3's assistant message & rejected in-place tool receipt
  const step4Msgs = protocol.requests[3]!.payload.messages;
  assert.ok(step4Msgs.some(m => m.role === 'assistant' && m.content === 'submitting draft'));
  assert.ok(step4Msgs.some(m => m.role === 'tool' && m.content.includes('Score must be at least 50.')));

  const turns = session.turns('main');
  assert.equal(turns.length, 1);
  assert.equal(turns[0]!.status, 'completed');
  if (turns[0]!.status === 'completed') {
    assert.deepEqual(turns[0]!.output, { score: 95, grade: 'A' });
    assert.equal(turns[0]!.outputKind, 'contract');
  }
  await session.close();
});

test('collaborative mode accepts both plain text reply and structured submit_turn_output', async t => {
  const dataDir = tempDataDir(t, 'solaris-l1-collab-');
  const protocol = new MockProtocol([
    { text: 'let us discuss first', stop: 'stop' },
    {
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 's1', name: 'submit_turn_output', arguments: '{"decision":"go"}' }],
    },
  ]);

  const collabProfile = makeProfile({
    id: 'collab-p',
    completion: {
      mode: 'collaborative',
      outputSchema: {
        type: 'object',
        properties: { decision: { type: 'string' } },
        required: ['decision'],
      },
      validate: (c: unknown) => ({ ok: true, normalizedOutput: c }),
    },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [collabProfile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'collab-p' });
  await session.submit('turn 1');
  await session.whenIdle();
  await session.submit('turn 2');
  await session.whenIdle();

  const turns = session.turns('main');
  assert.equal(turns.length, 2);
  assert.equal(turns[0]!.status, 'completed');
  assert.equal(turns[1]!.status, 'completed');
  if (turns[0]!.status === 'completed' && turns[1]!.status === 'completed') {
    assert.equal(turns[0]!.outputKind, 'reply');
    assert.equal(turns[0]!.output, 'let us discuss first');
    assert.equal(turns[1]!.outputKind, 'contract');
    assert.deepEqual(turns[1]!.output, { decision: 'go' });
  }
  await session.close();
});
