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

test('synthetic exchanges materialize as 1 assistant(toolCalls) + k tool receipts, NEVER role=user, with reasoning_content="" on wire', () => {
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
  // Zero `role: 'user'` messages generated!
  assert.equal(materialized.some(m => m.role === 'user'), false);

  const logical = buildConversationMessages(materialized);
  const payload: ModelPayload = {
    model: 'fast',
    messages: [{ role: 'system', content: 'sys' }, ...logical],
    maxOutputTokens: 128,
  };
  const wire = wireInput(payload) as { messages: Record<string, unknown>[] };

  const assistantWire = wire.messages[1]!;
  assert.equal(assistantWire.role, 'assistant');
  assert.equal(assistantWire.reasoning_content, '');
  assert.equal('synthetic' in assistantWire, false, 'internal synthetic flag must not leak to provider JSON');
  assert.ok(Array.isArray(assistantWire.tool_calls) && assistantWire.tool_calls.length === 2);

  const toolWire1 = wire.messages[2]!;
  const toolWire2 = wire.messages[3]!;
  assert.equal(toolWire1.role, 'tool');
  assert.equal(toolWire2.role, 'tool');
  assert.equal('synthetic' in toolWire1, false);
  assert.equal('synthetic' in toolWire2, false);
});
