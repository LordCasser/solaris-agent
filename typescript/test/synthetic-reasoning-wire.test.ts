/** Layer 3: Synthetic exchange materialization and DeepSeek/Kimi reasoning-mode wire serialization. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { wireInput } from '../src/llm/protocol.js';
import type { ModelPayload } from '../src/llm/types.js';
import {
  buildConsultedExchange,
  buildInboxDeliveryExchange,
  materializeSyntheticMessages,
} from '../src/records/synthetic.js';
import { buildConversationMessages } from '../src/runtime/context/messages.js';

test('synthetic exchanges materialize as 1 assistant(toolCalls) + k tool receipts in history, NEVER role=user, and project to user <runtime_event> on chat-completions wire', () => {
  const consult = buildConsultedExchange({
    fromConversationId: 'main',
    question: 'What is the ETA?',
    answer: '5 minutes',
    snapshotSeq: 12,
    createdAt: '2026-11-29T00:00:00.000Z',
  });
  const inbox = buildInboxDeliveryExchange({
    messageId: 'msg-1',
    fromConversationId: 'worker-a',
    content: 'Build finished.',
    artifactRef: 'a'.repeat(64),
    createdAt: '2026-11-29T00:00:01.000Z',
  });

  const materialized = materializeSyntheticMessages([consult, inbox], 4, '2026-11-29T00:00:02.000Z');
  assert.equal(materialized.length, 3);
  assert.equal(materialized[0]!.role, 'assistant');
  assert.equal(materialized[0]!.synthetic, true);
  assert.equal(materialized[0]!.toolCalls?.length, 2);
  assert.equal(materialized[1]!.role, 'tool');
  assert.equal(materialized[1]!.synthetic, true);
  assert.equal(materialized[2]!.role, 'tool');
  assert.equal(materialized[2]!.synthetic, true);
  // Zero `role: 'user'` messages generated in durable history!
  assert.equal(materialized.some(m => m.role === 'user'), false);

  const logical = buildConversationMessages(materialized);
  const payload: ModelPayload = {
    model: 'fast',
    messages: [{ role: 'system', content: 'sys' }, ...logical],
    maxOutputTokens: 128,
  };
  const wire = wireInput(payload) as { messages: Record<string, unknown>[] };

  // v0.17.0: chat-completions projects synthetic tool pairs into a merged `role: 'user'` message
  // with ZERO undeclared synthetic `tool_calls` and ZERO synthetic `reasoning_content: ''`.
  assert.equal(wire.messages.length, 2);
  assert.equal(wire.messages[0]!.role, 'system');
  const projectedUser = wire.messages[1]!;
  assert.equal(projectedUser.role, 'user');
  assert.equal('synthetic' in projectedUser, false, 'internal synthetic flag must not leak to provider JSON');
  assert.equal(wire.messages.some(m => 'tool_calls' in m), false);
  assert.equal(wire.messages.some(m => 'reasoning_content' in m), false);
  assert.equal(typeof projectedUser.content, 'string');
  assert.ok((projectedUser.content as string).includes('<runtime_event name="conversation_consulted">'));
  assert.ok((projectedUser.content as string).includes('5 minutes'));
  assert.ok((projectedUser.content as string).includes('<runtime_event name="conversation_inbox_delivery">'));
  assert.ok((projectedUser.content as string).includes('Build finished.'));
});
