/** v0.17.0 Pillar 1: Shared L2 wire projection across chat-completions, anthropic-messages, and openai-responses. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { wireOpenaiResponsesInput } from '../src/llm/openaiResponses.js';
import {
  clearRealToolCalls,
  extractAssistantText,
  hasLiveImagePart,
  liveImagePart,
  recordSyntheticCalls,
  resolveSyntheticToolProjection,
  stripTrailingLayer7Notices,
} from '../src/llm/projection.js';
import { estimateImagePartTokens, estimateInputTokens, wireInput } from '../src/llm/protocol.js';
import type { ImageMediaType, ModelMessage, ModelPayload } from '../src/llm/types.js';

const TINY_PNG_B64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';

test('v0.17.0 L2 projection: Layer 7 stripping, synthetic->user projection, orphan ID anti-hijack, and orphan fallback name across all 3 protocols', () => {
  const messages: ModelMessage[] = [
    { role: 'system', content: 'sys' },
    // Compaction anchor with interleaved [text, image, text]
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: 'syn_cmp', name: 'compacted_context_anchor', arguments: '{"units":"u_1..u_2"}' }],
    },
    {
      role: 'tool',
      synthetic: true,
      callId: 'syn_cmp',
      name: 'compacted_context_anchor',
      content: 'FALLBACK_UNUSED',
      parts: [
        { type: 'text', text: 'Anchor part A' },
        { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 },
        { type: 'text', text: 'Anchor part B' },
      ],
    },
    { role: 'user', content: 'Proceed now' },
    // Orphan synthetic assistant declaring id 'collide_1' (no paired synthetic tool follows!)
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: 'collide_1', name: 'conversation_inbox_delivery', arguments: '{"k":1}' }],
    },
    // Real assistant reuses 'collide_1' -> clearRealToolCalls MUST evict 'collide_1' from syntheticCalls!
    {
      role: 'assistant',
      model: 'prov/m1',
      content: '',
      toolCalls: [{ id: 'collide_1', name: 'real_lookup', arguments: '{"q":"a"}' }],
    },
    {
      role: 'tool',
      callId: 'collide_1',
      name: 'real_lookup',
      content: '{"hit":true}',
    },
    // Synthetic pair with id 'reused_2' consumed & deleted, then real tool reuses 'reused_2'
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: 'reused_2', name: 'conversation_inbox_delivery', arguments: '{"from":"w1"}' }],
    },
    {
      role: 'tool',
      synthetic: true,
      callId: 'reused_2',
      name: 'conversation_inbox_delivery',
      content: '{"msg":"hi"}',
    },
    {
      role: 'assistant',
      model: 'prov/m1',
      content: '',
      toolCalls: [{ id: 'reused_2', name: 'real_lookup', arguments: '{"q":"b"}' }],
    },
    {
      role: 'tool',
      callId: 'reused_2',
      name: 'real_lookup',
      content: '{"hit":2}',
    },
    // Orphan synthetic tool WITH name and WITHOUT name
    {
      role: 'tool',
      synthetic: true,
      callId: 'orphan_named',
      name: 'completion_settle_feedback',
      content: 'Check edge cases',
    },
    {
      role: 'tool',
      synthetic: true,
      callId: 'orphan_unnamed',
      content: 'Generic event payload',
    },
    // Trailing Layer 7 notices (2 consecutive)
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: 'l7_1', name: 'task_board_notice', arguments: '{}' }],
    },
    {
      role: 'tool',
      synthetic: true,
      callId: 'l7_1',
      content: '<task_board>item 1</task_board>',
    },
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: 'l7_2', name: 'tool_changes_notice', arguments: '{}' }],
    },
    {
      role: 'tool',
      synthetic: true,
      callId: 'l7_2',
      content: '<tool_changes>added x</tool_changes>',
    },
  ];

  // Verify stripTrailingLayer7Notices order preservation & non-empty callId requirement
  const stripped = stripTrailingLayer7Notices(messages);
  assert.deepEqual(stripped.trailingNotices, [
    '<task_board>item 1</task_board>',
    '<tool_changes>added x</tool_changes>',
  ]);
  assert.equal(stripped.durableMessages.length, messages.length - 4);

  // Empty callId Layer 7 pair MUST NOT be stripped
  const emptyIdStripped = stripTrailingLayer7Notices([
    { role: 'user', content: 'hi' },
    { role: 'assistant', synthetic: true, content: '', toolCalls: [{ id: '', name: 'task_board_notice', arguments: '{}' }] },
    { role: 'tool', synthetic: true, callId: '', content: 'nope' },
  ]);
  assert.equal(emptyIdStripped.trailingNotices.length, 0);
  assert.equal(emptyIdStripped.durableMessages.length, 3);

  const payload: ModelPayload = { model: 'm1', messages, maxOutputTokens: 2048 };

  // 1) chat-completions
  const chatWire = wireInput(payload) as { messages: Array<Record<string, unknown>> };
  const chatTools = chatWire.messages.filter(m => m.role === 'tool');
  assert.equal(chatTools.length, 2, 'only the 2 real tool receipts stay role:tool');
  assert.equal(chatTools[0]!.tool_call_id, 'collide_1');
  assert.equal(chatTools[1]!.tool_call_id, 'reused_2');
  const chatToolCalls = chatWire.messages.filter(m => Array.isArray(m.tool_calls));
  assert.equal(chatToolCalls.length, 2, 'zero undeclared synthetic tool_calls');
  assert.equal(chatWire.messages.some(m => 'reasoning_content' in m), false, 'zero synthetic reasoning_content');
  // First user message preserves interleaved [text, image, text] + 'Proceed now'
  const chatFirstUser = chatWire.messages[1]!;
  assert.equal(chatFirstUser.role, 'user');
  assert.ok(Array.isArray(chatFirstUser.content));
  const firstBlocks = chatFirstUser.content as Array<Record<string, unknown>>;
  assert.equal(firstBlocks[0]!.text, 'Anchor part A');
  assert.equal(firstBlocks[1]!.type, 'image_url');
  assert.equal(firstBlocks[2]!.text, 'Anchor part B');
  assert.equal(firstBlocks[3]!.text, 'Proceed now');
  // Tail user has orphan named, orphan unnamed, and trailing Layer 7 notices in order
  const chatTailUser = chatWire.messages.at(-1)!;
  assert.equal(chatTailUser.role, 'user');
  const tailText = String(chatTailUser.content);
  assert.ok(tailText.includes('<runtime_event name="completion_settle_feedback">Check edge cases</runtime_event>'));
  assert.ok(tailText.includes('<runtime_event name="runtime_event">Generic event payload</runtime_event>'));
  const tbIdx = tailText.indexOf('<task_board>item 1</task_board>');
  const tcIdx = tailText.indexOf('<tool_changes>added x</tool_changes>');
  assert.ok(tbIdx > 0 && tcIdx > tbIdx, 'Layer 7 notices folded in chronological order');

  // 2) anthropic-messages
  const anthWire = wireAnthropicMessagesInput(payload, undefined, 'prov/m1') as {
    messages: Array<{ role: string; content: Array<Record<string, unknown>> }>;
  };
  const anthToolUses = anthWire.messages.flatMap(m => m.content).filter(b => b.type === 'tool_use');
  const anthToolResults = anthWire.messages.flatMap(m => m.content).filter(b => b.type === 'tool_result');
  assert.equal(anthToolUses.length, 2, 'anthropic emits only real tool_use');
  assert.equal(anthToolResults.length, 2, 'anthropic emits only real tool_result');
  assert.deepEqual(anthToolResults.map(r => r.tool_use_id), ['collide_1', 'reused_2']);
  // First user has anchor text/image/text + Proceed now
  assert.equal(anthWire.messages[0]!.role, 'user');
  assert.equal(anthWire.messages[0]!.content[0]!.text, 'Anchor part A');
  assert.equal(anthWire.messages[0]!.content[1]!.type, 'image');
  assert.equal(anthWire.messages[0]!.content[2]!.text, 'Anchor part B');
  assert.equal(anthWire.messages[0]!.content[3]!.text, 'Proceed now');
  const anthTailTexts = anthWire.messages.at(-1)!.content.filter(b => b.type === 'text').map(b => String(b.text));
  assert.ok(anthTailTexts.some(t => t.includes('<runtime_event name="completion_settle_feedback">')));
  assert.ok(anthTailTexts.some(t => t.includes('<runtime_event name="runtime_event">Generic event payload')));
  assert.equal(anthTailTexts.at(-2), '<task_board>item 1</task_board>');
  assert.equal(anthTailTexts.at(-1), '<tool_changes>added x</tool_changes>');

  // 3) openai-responses
  const respWire = wireOpenaiResponsesInput(payload, 'prov/m1') as { input: Array<Record<string, unknown>> };
  const respFcs = respWire.input.filter(i => i.type === 'function_call');
  const respFcos = respWire.input.filter(i => i.type === 'function_call_output');
  assert.equal(respFcs.length, 2);
  assert.equal(respFcos.length, 2);
  assert.deepEqual(respFcos.map(o => o.call_id), ['collide_1', 'reused_2']);
  const respFirstUser = respWire.input[0]!;
  assert.equal(respFirstUser.role, 'user');
  const respFirstParts = respFirstUser.content as Array<Record<string, unknown>>;
  assert.equal(respFirstParts[0]!.text, 'Anchor part A');
  assert.equal(respFirstParts[1]!.type, 'input_image');
  assert.equal(respFirstParts[2]!.text, 'Anchor part B');
  assert.equal(respFirstParts[3]!.text, 'Proceed now');
  const respTailUser = respWire.input.at(-1)!;
  const respTailTexts = (respTailUser.content as Array<Record<string, unknown>>).map(p => String(p.text));
  assert.ok(respTailTexts.some(t => t.includes('<runtime_event name="completion_settle_feedback">')));
  assert.ok(respTailTexts.some(t => t.includes('<runtime_event name="runtime_event">Generic event payload')));
  assert.equal(respTailTexts.at(-2), '<task_board>item 1</task_board>');
  assert.equal(respTailTexts.at(-1), '<tool_changes>added x</tool_changes>');

  // Direct unit check of helper primitives
  const synMap = new Map();
  recordSyntheticCalls([{ id: 'x1', name: 'ev', arguments: '{}' }], synMap);
  clearRealToolCalls([{ id: 'x1', name: 'real', arguments: '{}' }], synMap);
  assert.equal(resolveSyntheticToolProjection({ role: 'tool', callId: 'x1', content: 'real' }, synMap), null);
  assert.equal(extractAssistantText({ role: 'assistant', content: 'fallback', blocks: [{ type: 'text', text: '' }] }), 'fallback');
  assert.equal(extractAssistantText({ role: 'assistant', content: 'ignored', blocks: [{ type: 'text', text: 'A' }, { type: 'text', text: 'B' }] }), 'AB');
});

test('v0.17.0 chat-completions: consecutive assistant merging, synthetic reasoning suppression, P0-1 real tool image degradation, empty text fallback, and hasLiveImagePart token estimation', () => {
  // 1) Consecutive no-tool_calls assistant merging & synthetic reasoning suppression
  const payload: ModelPayload = {
    model: 'ds-r1',
    activeModelKey: 'ds/ds-r1',
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'Step 1' },
      {
        role: 'assistant',
        model: 'ds/ds-r1',
        content: 'First reply',
        blocks: [{ type: 'reasoning', text: 'Thought 1' }, { type: 'text', text: 'First reply' }],
      },
      // Synthetic assistant with non-empty text + reasoning block -> MUST NOT emit/merge reasoning_content, merges text cleanly
      {
        role: 'assistant',
        synthetic: true,
        content: 'Synthetic note',
        blocks: [{ type: 'reasoning', text: 'SHOULD_NEVER_EMIT' }],
      },
      // Another real assistant with reasoning -> merges content & reasoning with '\n\n'
      {
        role: 'assistant',
        model: 'ds/ds-r1',
        content: 'Second reply',
        blocks: [{ type: 'reasoning', text: 'Thought 2' }, { type: 'text', text: 'Second reply' }],
      },
      // Real assistant WITH toolCalls MUST NOT merge with previous assistant
      {
        role: 'assistant',
        content: '',
        toolCalls: [{ id: 'c1', name: 'snap', arguments: '{}' }],
      },
      // Real tool with image -> P0-1 in-place degradation (NEVER forged user!)
      {
        role: 'tool',
        callId: 'c1',
        content: 'Screenshot taken',
        parts: [
          { type: 'text', text: 'Screenshot taken' },
          { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64, bytes: 68, artifactRef: 'a'.repeat(64) },
        ],
      },
      // User with empty text part + live image -> must fall back to non-empty `content`
      {
        role: 'user',
        content: 'Inspect this fallback text',
        parts: [
          { type: 'text', text: '' },
          { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 },
        ],
      },
    ],
  };

  const wire = wireInput(payload) as { messages: Array<Record<string, unknown>> };
  assert.equal(wire.messages.length, 5);
  assert.equal(wire.messages[0]!.role, 'user');
  assert.equal(wire.messages[1]!.role, 'assistant');
  assert.equal(wire.messages[1]!.content, 'First reply\n\nSynthetic note\n\nSecond reply');
  assert.equal(wire.messages[1]!.reasoning_content, 'Thought 1\n\nThought 2');
  assert.equal(wire.messages[2]!.role, 'assistant');
  assert.ok(Array.isArray(wire.messages[2]!.tool_calls));
  assert.equal(wire.messages[3]!.role, 'tool');
  assert.ok(String(wire.messages[3]!.content).includes('[Image omitted in chat-completions tool result: mediaType=image/png'));
  assert.equal(wire.messages[4]!.role, 'user');
  const userBlocks = wire.messages[4]!.content as Array<Record<string, unknown>>;
  assert.equal(userBlocks[0]!.type, 'text');
  assert.equal(userBlocks[0]!.text, 'Inspect this fallback text');
  assert.equal(userBlocks[1]!.type, 'image_url');

  // Standalone synthetic assistant NEVER emits reasoning_content
  const synthOnly = wireInput({
    model: 'ds-r1',
    maxOutputTokens: 128,
    messages: [
      { role: 'user', content: 'hi' },
      { role: 'assistant', synthetic: true, content: 'note', blocks: [{ type: 'reasoning', text: 'hidden' }] },
    ],
  }) as { messages: Array<Record<string, unknown>> };
  assert.equal('reasoning_content' in synthOnly.messages[1]!, false);

  // 2) Unified liveImagePart / hasLiveImagePart + estimateInputTokens accuracy
  assert.equal(liveImagePart({ type: 'image', mediaType: '' as ImageMediaType, data: TINY_PNG_B64 }), null);
  assert.equal(liveImagePart({ type: 'image', mediaType: 'image/png', data: '' }), null);
  assert.equal(liveImagePart({ type: 'image', mediaType: 'image/png' }), null);
  assert.ok(liveImagePart({ type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 }) !== null);
  assert.equal(hasLiveImagePart([{ type: 'image', mediaType: 'image/png', data: '' }]), false);
  assert.equal(hasLiveImagePart([{ type: 'text', text: 'only text' }]), false);

  // Incomplete image parts MUST NOT add phantom image tile tokens in estimateInputTokens
  const plainTokens = estimateInputTokens({
    model: 'm1',
    maxOutputTokens: 128,
    messages: [{ role: 'user', content: 'Hello world' }],
  });
  const dehydratedTokens = estimateInputTokens({
    model: 'm1',
    maxOutputTokens: 128,
    messages: [{
      role: 'user',
      content: 'Hello world',
      parts: [{ type: 'image', mediaType: 'image/png', data: '', width: 1024, height: 1024 }],
    }],
  });
  assert.equal(dehydratedTokens, plainTokens, 'incomplete/dehydrated image must not inflate token estimate with phantom tiles');

  const liveTokens = estimateInputTokens({
    model: 'm1',
    maxOutputTokens: 128,
    messages: [{
      role: 'user',
      content: 'Hello world',
      parts: [{ type: 'image', mediaType: 'image/png', data: TINY_PNG_B64, width: 1024, height: 1024 }],
    }],
  });
  assert.equal(liveTokens, plainTokens + estimateImagePartTokens(1024, 1024));
});

test('v0.17.0 anthropic-messages: [Conversation context] shim alignment, merged-assistant thinking strip, lastPureUserIdx, BP3 before Layer 7, and empty text fallback', () => {
  // 1) Starts with unsigned assistant (no user) -> shim inserted at index 0 with emittedAsstSigned.unshift(true) -> unsigned assistant detected -> thinking OMITTED
  const shimWire = wireAnthropicMessagesInput(
    {
      model: 'claude-opus-4-6',
      maxOutputTokens: 4096,
      effort: 'high',
      messages: [
        { role: 'assistant', model: 'anthropic/claude-opus-4-6', content: 'Unsigned opening reply' },
      ],
    },
    undefined,
    'anthropic/claude-opus-4-6',
  ) as { messages: Array<{ role: string; content: Array<Record<string, unknown>> }>; thinking?: unknown };
  assert.equal(shimWire.messages[0]!.role, 'user');
  assert.equal(shimWire.messages[0]!.content[0]!.text, '[Conversation context]');
  assert.equal(shimWire.messages[1]!.role, 'assistant');
  assert.equal(shimWire.thinking, undefined, 'unsigned assistant after inserted shim must omit thinking');

  // 2) Adjacent assistants merged: incoming thinking block stripped (zero mid-message thinking) & emittedAsstSigned -> false (omits thinking!)
  const mergedAsstWire = wireAnthropicMessagesInput(
    {
      model: 'claude-opus-4-6',
      maxOutputTokens: 4096,
      effort: 'high',
      messages: [
        { role: 'user', content: 'Solve' },
        {
          role: 'assistant',
          model: 'anthropic/claude-opus-4-6',
          content: 'Part 1',
          blocks: [
            { type: 'reasoning', text: 'Plan 1', signature: 'sig-1' },
            { type: 'text', text: 'Part 1' },
          ],
        },
        {
          role: 'assistant',
          model: 'anthropic/claude-opus-4-6',
          content: 'Part 2',
          blocks: [
            { type: 'reasoning', text: 'Plan 2', signature: 'sig-2' },
            { type: 'text', text: 'Part 2' },
          ],
        },
      ],
    },
    undefined,
    'anthropic/claude-opus-4-6',
  ) as { messages: Array<{ role: string; content: Array<Record<string, unknown>> }>; thinking?: unknown };
  assert.equal(mergedAsstWire.messages.length, 2);
  const asstBlocks = mergedAsstWire.messages[1]!.content;
  assert.equal(asstBlocks[0]!.type, 'thinking');
  assert.equal(asstBlocks.slice(1).some(b => b.type === 'thinking' || b.type === 'redacted_thinking'), false, 'merged assistant must strip mid-message thinking');
  assert.equal(mergedAsstWire.thinking, undefined, 'merged assistant must flip emittedAsstSigned to false and omit thinking');

  // 3) Mixed [tool_result, Layer 7 notice] tail after unsigned assistant:
  //    BP3 placed BEFORE Layer 7 notice, AND Layer 7 notice MUST NOT reset lastPureUserIdx!
  const mixedTailWire = wireAnthropicMessagesInput(
    {
      model: 'claude-opus-4-6',
      maxOutputTokens: 4096,
      effort: 'high',
      messages: [
        { role: 'user', content: 'Run tool' },
        {
          role: 'assistant',
          model: 'anthropic/claude-sonnet-4-6', // foreign model -> signature stripped -> unsigned assistant!
          content: '',
          blocks: [{ type: 'reasoning', text: 'old', signature: 'sig-foreign' }],
          toolCalls: [{ id: 'tc1', name: 'probe', arguments: '{}' }],
        },
        {
          role: 'tool',
          callId: 'tc1',
          content: 'Tool text fallback',
          parts: [
            { type: 'text', text: '' },
            { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 },
          ],
        },
        {
          role: 'assistant',
          synthetic: true,
          content: '',
          toolCalls: [{ id: 'l7_tb', name: 'task_board_notice', arguments: '{}' }],
        },
        {
          role: 'tool',
          synthetic: true,
          callId: 'l7_tb',
          content: '<task_board>pending</task_board>',
        },
      ],
    },
    undefined,
    'anthropic/claude-opus-4-6',
  ) as { messages: Array<{ role: string; content: Array<Record<string, unknown>> }>; thinking?: unknown };

  assert.equal(mixedTailWire.thinking, undefined, 'Layer 7 notice folded onto tool_result user must NOT reset lastPureUserIdx');
  // BP3 on second-to-last durable message (`assistant` at index 1)
  assert.ok(mixedTailWire.messages[1]!.content.some(b => 'cache_control' in b), 'BP3 stays on durable assistant before Layer 7');
  // Empty text part inside real tool_result still falls back to non-empty `content`
  const trBlock = mixedTailWire.messages[2]!.content[0]!;
  assert.equal(trBlock.type, 'tool_result');
  const trContent = trBlock.content as Array<Record<string, unknown>>;
  assert.equal(trContent[0]!.type, 'text');
  assert.equal(trContent[0]!.text, 'Tool text fallback');
  assert.equal(trContent[1]!.type, 'image');
  // Layer 7 notice folded at end of tail user
  assert.equal(mixedTailWire.messages[2]!.content.at(-1)!.text, '<task_board>pending</task_board>');
});

test('v0.17.0 openai-responses: dual-branch orphan encrypted_content reasoning guard, user merging, and liveImagePart tool output', () => {
  const payload: ModelPayload = {
    model: 'o3',
    maxOutputTokens: 2048,
    messages: [
      // Consecutive user messages -> must merge into ONE user item
      { role: 'user', content: 'First user line' },
      { role: 'user', content: 'Second user line' },
      // Truncated official summary+encrypted_content assistant (no text, no toolCalls) -> MUST OMIT orphan reasoning!
      {
        role: 'assistant',
        model: 'openai/o3',
        content: '',
        blocks: [{ type: 'reasoning', text: 'Truncated thought', encryptedContent: 'enc_orphan_summary', reasoningId: 'rs_1' }],
      },
      // Truncated `reasoningFormat: 'content'` WITH encryptedContent (no text, no toolCalls) -> MUST ALSO OMIT orphan reasoning!
      {
        role: 'assistant',
        model: 'openai/o3',
        content: '',
        blocks: [{ type: 'reasoning', text: 'Truncated content thought', encryptedContent: 'enc_orphan_content', reasoningFormat: 'content', reasoningId: 'rs_2' }],
      },
      // DeepSeek `reasoningFormat: 'content'` WITHOUT encryptedContent -> STILL EMITTED even with empty finalText!
      {
        role: 'assistant',
        model: 'openai/o3',
        content: '',
        blocks: [{ type: 'reasoning', text: 'DeepSeek plain reasoning', reasoningFormat: 'content' }],
      },
      // Official summary+encrypted_content WITH following toolCall -> EMITTED!
      {
        role: 'assistant',
        model: 'openai/o3',
        content: '',
        blocks: [{ type: 'reasoning', text: 'Valid thought', encryptedContent: 'enc_valid', reasoningId: 'rs_3' }],
        toolCalls: [{ id: 'fc_1', name: 'inspect', arguments: '{}' }],
      },
      // Real tool output with incomplete image (empty mediaType) -> falls back to plain string content
      {
        role: 'tool',
        callId: 'fc_1',
        content: 'Plain fallback result',
        parts: [{ type: 'image', mediaType: '' as ImageMediaType, data: TINY_PNG_B64 }],
      },
      // Real tool call + output with empty text part + live image -> preserves non-empty `content` fallback
      {
        role: 'assistant',
        model: 'openai/o3',
        content: '',
        toolCalls: [{ id: 'fc_2', name: 'snap', arguments: '{}' }],
      },
      {
        role: 'tool',
        callId: 'fc_2',
        content: 'Snap caption',
        parts: [
          { type: 'text', text: '' },
          { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 },
        ],
      },
    ],
  };

  const wire = wireOpenaiResponsesInput(payload, 'openai/o3') as { input: Array<Record<string, unknown>> };
  // First item merges both consecutive user messages
  assert.equal(wire.input[0]!.role, 'user');
  assert.deepEqual(wire.input[0]!.content, [
    { type: 'input_text', text: 'First user line' },
    { type: 'input_text', text: 'Second user line' },
  ]);

  const reasoningItems = wire.input.filter(i => i.type === 'reasoning');
  assert.equal(reasoningItems.length, 2, 'must omit BOTH orphan encrypted_content items while keeping DeepSeek unencrypted content & valid paired encrypted_content');
  assert.equal(reasoningItems.some(r => r.encrypted_content === 'enc_orphan_summary'), false);
  assert.equal(reasoningItems.some(r => r.encrypted_content === 'enc_orphan_content'), false);
  assert.equal((reasoningItems[0]!.content as Array<{ text: string }>)[0]!.text, 'DeepSeek plain reasoning');
  assert.equal(reasoningItems[1]!.encrypted_content, 'enc_valid');

  const outputs = wire.input.filter(i => i.type === 'function_call_output');
  assert.equal(outputs[0]!.output, 'Plain fallback result', 'incomplete image part must not emit broken input_image');
  assert.deepEqual(outputs[1]!.output, [
    { type: 'input_text', text: 'Snap caption' },
    { type: 'input_image', image_url: `data:image/png;base64,${TINY_PNG_B64}` },
  ]);
});
