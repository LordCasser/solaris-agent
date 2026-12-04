/** Layer 3: Native runtime event materialization and chat-completions wire serialization. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { wireInput } from '../src/llm/protocol.js';
import type { ModelPayload } from '../src/llm/types.js';
import {
  buildConsultedEvent,
  buildInboxDeliveryEvent,
  materializeRuntimeEvents,
} from '../src/records/runtimeEvent.js';
import { buildConversationMessages } from '../src/runtime/context/messages.js';

test('runtime events materialize as single native role=event records in history, NEVER role=user, and project to user <runtime_event> on chat-completions wire', () => {
  const consult = buildConsultedEvent({
    fromConversationId: 'main',
    question: 'What is the ETA?',
    answer: '5 minutes',
    createdAt: '2026-11-29T00:00:00.000Z',
  });
  const inbox = buildInboxDeliveryEvent({
    messages: [{
      messageId: 'msg-1',
      fromConversationId: 'worker-a',
      content: 'Build finished.',
      artifactRefs: ['a'.repeat(64)],
      createdAt: '2026-11-29T00:00:01.000Z',
    }],
    createdAt: '2026-11-29T00:00:01.000Z',
  });

  const materialized = materializeRuntimeEvents({
    events: [consult, inbox],
    startIndex: 4,
  });
  assert.equal(materialized.length, 2);
  assert.equal(materialized[0]!.role, 'event');
  assert.equal(materialized[0]!.event, 'conversation_consulted');
  assert.equal(materialized[0]!.index, 4);
  assert.equal(materialized[1]!.role, 'event');
  assert.equal(materialized[1]!.event, 'conversation_inbox_delivery');
  assert.equal(materialized[1]!.index, 5);
  // Zero `role: 'user'` messages generated in durable history!
  assert.equal(materialized.some(m => m.role === 'user'), false);

  const logical = buildConversationMessages(materialized);
  const payload: ModelPayload = {
    model: 'fast',
    messages: [{ role: 'system', content: 'sys' }, ...logical],
    maxOutputTokens: 128,
  };
  const wire = wireInput(payload) as { messages: Record<string, unknown>[] };

  // v0.19.0: chat-completions projects native `role: 'event'` messages into a merged `role: 'user'` message
  // with ZERO undeclared `tool_calls` and ZERO synthetic `reasoning_content: ''`.
  assert.equal(wire.messages.length, 2);
  assert.equal(wire.messages[0]!.role, 'system');
  const projectedUser = wire.messages[1]!;
  assert.equal(projectedUser.role, 'user');
  assert.equal('event' in projectedUser, false, 'internal event field must not leak to provider JSON');
  assert.equal(wire.messages.some(m => 'tool_calls' in m), false);
  assert.equal(wire.messages.some(m => 'reasoning_content' in m), false);
  assert.equal(typeof projectedUser.content, 'string');
  assert.ok((projectedUser.content as string).includes('<runtime_event name="conversation_consulted">'));
  assert.ok((projectedUser.content as string).includes('5 minutes'));
  assert.ok((projectedUser.content as string).includes('<runtime_event name="conversation_inbox_delivery">'));
  assert.ok((projectedUser.content as string).includes('Build finished.'));
});
