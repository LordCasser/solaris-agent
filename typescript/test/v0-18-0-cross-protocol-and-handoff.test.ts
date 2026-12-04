/** v0.18.0 Pillar 2: modelBindingHash persistence, same-key gateway hot-switch origin gating,
 *  cross-protocol tool_call_id normalization, sanitizeWireToolArguments, and single atomic `route_handoff`. */
import assert from 'node:assert/strict';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  type ModelPayload,
  type Provider,
} from '../src/index.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { wireOpenaiResponsesInput } from '../src/llm/openaiResponses.js';
import {
  buildProtocolToolIdMap,
  isSameOriginModel,
  sanitizeWireToolArguments,
} from '../src/llm/projection.js';
import { estimateInputTokens, wireInput } from '../src/llm/protocol.js';
import { MockProtocol, tempDataDir } from './fakes.js';

test('v0.18.0 Pillar 2.1: isSameOriginModel, chat-completions foreign reasoning strip + empty assistant skip, and estimateInputTokens across all 3 protocols', () => {
  const hashA = 'a'.repeat(64);
  const hashB = 'b'.repeat(64);

  // Unit origin checks
  assert.equal(isSameOriginModel({ model: 'p/m1', modelBindingHash: hashA }, 'p/m1', hashA), true);
  assert.equal(isSameOriginModel({ model: 'p/m1', modelBindingHash: hashA }, 'p/m1', hashB), false, 'same key with different gateway hash MUST be foreign');
  assert.equal(isSameOriginModel({ model: 'p/m1', modelBindingHash: hashA }, 'p/m2', hashA), false);
  assert.equal(isSameOriginModel({ model: 'p/m1' }, 'p/m1', hashA), true, 'legacy message without hash falls back to model key');
  assert.equal(isSameOriginModel({ model: 'p/m1', synthetic: true }, 'p/m1', hashA), false, 'synthetic messages are NEVER same-origin');

  const mixedPayload: ModelPayload = {
    model: 'ds-r1',
    activeModelKey: 'p/m1',
    activeModelBindingHash: hashB,
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'hi' },
      // Same model key `p/m1`, OLD gateway `hashA` -> foreign! Reasoning MUST be stripped; empty-after-strip assistant MUST be skipped!
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashA,
        content: '',
        blocks: [{ type: 'reasoning', text: 'FOREIGN_GATEWAY_THOUGHT_ONLY' }],
      },
      // Same model key `p/m1`, OLD gateway `hashA` with real text -> keep text, strip reasoning_content!
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashA,
        content: 'Text from old gateway',
        blocks: [
          { type: 'reasoning', text: 'FOREIGN_GATEWAY_THOUGHT', signature: 'sig_old', encryptedContent: 'enc_old' },
          { type: 'text', text: 'Text from old gateway' },
        ],
      },
      // Same model key `p/m1`, NEW gateway `hashB` -> same-origin! Preserve reasoning!
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashB,
        content: 'Text from new gateway',
        blocks: [
          { type: 'reasoning', text: 'SAME_ORIGIN_THOUGHT', signature: 'sig_new', encryptedContent: 'enc_new' },
          { type: 'text', text: 'Text from new gateway' },
        ],
      },
    ],
  };

  // 1) chat-completions: empty foreign assistant skipped; foreign reasoning stripped; same-origin reasoning kept!
  const chatWire = wireInput(mixedPayload);
  const chatJson = JSON.stringify(chatWire);
  assert.equal(chatJson.includes('FOREIGN_GATEWAY_THOUGHT'), false);
  assert.equal(chatJson.includes('SAME_ORIGIN_THOUGHT'), true);
  const chatAssts = chatWire.messages.filter(m => m.role === 'assistant');
  assert.equal(chatAssts.length, 1, 'consecutive text assistants merged after skipping empty reasoning-only assistant');
  assert.equal(chatAssts[0]!.content, 'Text from old gateway\n\nText from new gateway');
  assert.equal(chatAssts[0]!.reasoning_content, 'SAME_ORIGIN_THOUGHT');

  // 2) openai-responses: foreign reasoning/encryptedContent stripped; same-origin preserved!
  const respWire = wireOpenaiResponsesInput(mixedPayload);
  const respJson = JSON.stringify(respWire);
  assert.equal(respJson.includes('FOREIGN_GATEWAY_THOUGHT'), false);
  assert.equal(respJson.includes('enc_old'), false);
  assert.equal(respJson.includes('enc_new'), true);

  // 3) anthropic-messages: foreign thinking/signature stripped; same-origin preserved (separate turns per Anthropic role alternation)!
  const anthPayload: ModelPayload = {
    model: 'claude-3-7',
    activeModelKey: 'p/m1',
    activeModelBindingHash: hashB,
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'turn 1' },
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashA,
        content: 'Text from old gateway',
        blocks: [
          { type: 'reasoning', text: 'FOREIGN_GATEWAY_THOUGHT', signature: 'sig_old' },
          { type: 'text', text: 'Text from old gateway' },
        ],
      },
      { role: 'user', content: 'turn 2' },
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashB,
        content: 'Text from new gateway',
        blocks: [
          { type: 'reasoning', text: 'SAME_ORIGIN_THOUGHT', signature: 'sig_new' },
          { type: 'text', text: 'Text from new gateway' },
        ],
      },
    ],
  };
  const anthWire = wireAnthropicMessagesInput(anthPayload);
  const anthJson = JSON.stringify(anthWire);
  assert.equal(anthJson.includes('FOREIGN_GATEWAY_THOUGHT'), false);
  assert.equal(anthJson.includes('sig_old'), false);
  assert.equal(anthJson.includes('sig_new'), true);

  // 4) estimateInputTokens excludes foreign reasoning bytes and includes same-origin reasoning bytes!
  const hugeThought = 'R'.repeat(30_000);
  const estForeign = estimateInputTokens({
    model: 'ds-r1',
    activeModelKey: 'p/m1',
    activeModelBindingHash: hashB,
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'q' },
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashA,
        content: 'a',
        blocks: [{ type: 'reasoning', text: hugeThought }, { type: 'text', text: 'a' }],
      },
    ],
  });
  const estSameOrigin = estimateInputTokens({
    model: 'ds-r1',
    activeModelKey: 'p/m1',
    activeModelBindingHash: hashA,
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'q' },
      {
        role: 'assistant',
        model: 'p/m1',
        modelBindingHash: hashA,
        content: 'a',
        blocks: [{ type: 'reasoning', text: hugeThought }, { type: 'text', text: 'a' }],
      },
    ],
  });
  assert.ok(estSameOrigin - estForeign >= 9_000, `same-origin (${estSameOrigin}) must exceed foreign (${estForeign}) by reasoning footprint`);
});

test('v0.18.0 Pillar 2.2: buildProtocolToolIdMap fast/slow paths (ignoring synthetic IDs) & sanitizeWireToolArguments across all 3 protocols', () => {
  // 1) Fast path: compliant real IDs + long synthetic ID -> returns empty map (zero KV cache perturbation!)
  const longSynId = 'syn_compacted_anchor_' + 'x'.repeat(80) + ':special/chars';
  const compliantMessages: ModelPayload['messages'] = [
    { role: 'user', content: 'go' },
    {
      role: 'assistant',
      synthetic: true,
      content: '',
      toolCalls: [{ id: longSynId, name: 'compacted_context_anchor', arguments: '{}' }],
    },
    { role: 'tool', synthetic: true, callId: longSynId, name: 'compacted_context_anchor', content: 'summary' },
    {
      role: 'assistant',
      content: '',
      toolCalls: [{ id: 'call_ok_123', name: 'search', arguments: '{"b":1,  "a":2}' }],
    },
    { role: 'tool', callId: 'call_ok_123', name: 'search', content: 'found' },
  ];
  assert.equal(buildProtocolToolIdMap(compliantMessages, 'chat-completions').size, 0);
  assert.equal(buildProtocolToolIdMap(compliantMessages, 'openai-responses').size, 0);
  assert.equal(buildProtocolToolIdMap(compliantMessages, 'anthropic-messages').size, 0);

  // 2) Slow path: non-compliant real IDs (>40 chars on chat-completions, special chars on anthropic, >64 on responses)
  const over40Id = 'call_' + 'z'.repeat(45);
  const specialId = 'fc:foo/bar baz!@#';
  const badIdPayload: ModelPayload = {
    model: 'm1',
    maxOutputTokens: 1024,
    messages: [
      { role: 'user', content: 'run' },
      {
        role: 'assistant',
        content: '',
        toolCalls: [
          { id: over40Id, name: 'tool_a', arguments: '{ "keep": 1, "ws": true }' }, // verbatim passthrough!
          { id: specialId, name: 'tool_b', arguments: '{"broken": ' }, // truncated invalid JSON -> _raw
          { id: 'ok_nonobj', name: 'tool_c', arguments: '[1,2,3]' }, // non-object JSON -> _value
          { id: 'ok_empty', name: 'tool_d', arguments: '   ' }, // empty -> '{}'
        ],
      },
      { role: 'tool', callId: over40Id, name: 'tool_a', content: 'resA' },
      { role: 'tool', callId: specialId, name: 'tool_b', content: 'resB' },
      { role: 'tool', callId: 'ok_nonobj', name: 'tool_c', content: 'resC' },
      { role: 'tool', callId: 'ok_empty', name: 'tool_d', content: 'resD' },
    ],
  };

  // Verify sanitizeWireToolArguments directly (incl. non-finite JSON & >8192 byte truncation + lone surrogate)
  assert.equal(sanitizeWireToolArguments(''), '{}');
  assert.equal(sanitizeWireToolArguments('  \n\t '), '{}');
  assert.equal(sanitizeWireToolArguments('{ "z": 1,  "a": 2 }'), '{ "z": 1,  "a": 2 }');
  assert.equal(sanitizeWireToolArguments('[1, 2]'), '{"_value":[1,2]}');
  assert.deepEqual(JSON.parse(sanitizeWireToolArguments('{"x": 1e999}')), { _raw: '{"x": 1e999}' });
  const bigBroken = '中'.repeat(4000) + '\uD800tail';
  const sanitizedBig = JSON.parse(sanitizeWireToolArguments(bigBroken)) as { _raw: string };
  assert.ok(Buffer.byteLength(sanitizedBig._raw, 'utf8') <= 8192);
  assert.equal(sanitizedBig._raw.includes('\uD800'), false);

  // Verify paired remapping in ALL 3 protocols without mutating badIdPayload!
  const chatRes = wireInput(badIdPayload);
  const chatAsst = chatRes.messages.find(m => m.role === 'assistant')!;
  const chatCalls = chatAsst.tool_calls as Array<{ id: string; function: { arguments: string } }>;
  assert.ok(/^tc_[0-9a-f]{24}$/.test(chatCalls[0]!.id));
  assert.equal(chatCalls[0]!.function.arguments, '{ "keep": 1, "ws": true }', 'valid JSON object preserved verbatim');
  assert.deepEqual(JSON.parse(chatCalls[1]!.function.arguments), { _raw: '{"broken": ' });
  assert.deepEqual(JSON.parse(chatCalls[2]!.function.arguments), { _value: [1, 2, 3] });
  assert.equal(chatCalls[3]!.function.arguments, '{}');
  const chatToolIds = chatRes.messages.filter(m => m.role === 'tool').map(m => m.tool_call_id);
  assert.deepEqual(chatToolIds, chatCalls.map(c => c.id), 'assistant and tool IDs MUST stay paired in chat-completions');

  const respRes = wireOpenaiResponsesInput(badIdPayload);
  const respItems = respRes.input as Array<Record<string, unknown>>;
  const respCalls = respItems.filter(i => i.type === 'function_call');
  const respOuts = respItems.filter(i => i.type === 'function_call_output');
  assert.deepEqual(respOuts.map(o => o.call_id), respCalls.map(c => c.call_id));
  assert.equal(respCalls[0]!.arguments, '{ "keep": 1, "ws": true }');
  assert.deepEqual(JSON.parse(String(respCalls[1]!.arguments)), { _raw: '{"broken": ' });

  const anthRes = wireAnthropicMessagesInput(badIdPayload);
  const anthMsgs = anthRes.messages as Array<Record<string, unknown>>;
  const anthAsst = anthMsgs.find(m => m.role === 'assistant')!;
  const anthUses = (anthAsst.content as Array<Record<string, unknown>>).filter(b => b.type === 'tool_use');
  const anthUserAfter = anthMsgs[anthMsgs.indexOf(anthAsst) + 1]!;
  const anthResults = (anthUserAfter.content as Array<Record<string, unknown>>).filter(b => b.type === 'tool_result');
  assert.ok(anthUses.every(u => /^[A-Za-z0-9_-]{1,64}$/.test(String(u.id))));
  assert.deepEqual(anthResults.map(r => r.tool_use_id), anthUses.map(u => u.id));
  assert.deepEqual(anthUses[1]!.input, { _raw: '{"broken": ' });
  assert.deepEqual(anthUses[2]!.input, { _value: [1, 2, 3] });
});

test('v0.18.0 Pillar 2.3: single atomic route_handoff on mid-turn route switch & paused->configure->resume, NOT on pure effort switch', async t => {
  const dataDir = tempDataDir(t, 'solaris-v018-handoff-');
  const provider: Provider = {
    id: 'prov',
    type: 'chat-completions',
    baseUrl: 'https://example.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'k' },
    models: [
      { id: 'm1', contextTokens: 64_000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'high'] },
      { id: 'm2', contextTokens: 64_000, maxOutputTokens: 4096, reasoningEfforts: ['low', 'high'] },
    ],
  };

  let entered = Promise.withResolvers<void>();
  let release = Promise.withResolvers<void>();
  const holdTool = defineTool({
    name: 'hold_op',
    description: 'Hold.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      entered.resolve();
      await release.promise;
      return { ok: true };
    },
  });

  let callIdx = 0;
  const capturedPayloads: ModelPayload[] = [];
  const protocol = new MockProtocol(req => {
    callIdx += 1;
    capturedPayloads.push(req.payload);
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && (last.content === 'switch-model' || last.content === 'switch-effort' || last.content === 'paused-switch')) {
      return {
        text: '',
        stop: 'tools',
        blocks: [{ type: 'reasoning', text: `Thought-${callIdx}` }],
        toolCalls: [{ id: `h_${callIdx}`, name: 'hold_op', arguments: '{}' }],
      };
    }
    return { text: `done-${callIdx}`, stop: 'stop' };
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Main',
      models: { default: 'prov/m1', allowed: ['prov/m1', 'prov/m2'], defaultEffort: 'high' },
      tools: ['hold_op'],
    })],
    providers: [provider],
    registeredTools: [holdTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 's-handoff', profileId: 'main' });
  const main = session.conversations.foreground();

  // Case A: Mid-turn model switch (m1 -> m2) -> EXACTLY ONE `route_handoff` synthetic pair + modelBindingHash persisted!
  await main.followUp('switch-model');
  await entered.promise;
  await main.configure({ model: 'prov/m2' });
  release.resolve();
  await session.whenIdle();

  const msgsA = main.rawMessages();
  const handoffToolsA = msgsA.filter(m => m.role === 'tool' && m.synthetic === true && m.name === 'route_handoff');
  assert.equal(handoffToolsA.length, 1, 'mid-turn route switch MUST append exactly 1 route_handoff');
  assert.ok(handoffToolsA[0]!.content.includes('not a new user request or permission'));
  const realAsstsA = msgsA.filter(m => m.role === 'assistant' && m.synthetic !== true);
  assert.ok(realAsstsA.every(a => typeof a.modelBindingHash === 'string' && a.modelBindingHash.length === 64));

  // Verify wire projection of step 2 has `<runtime_event name="route_handoff">` as user message & strips m1 reasoning!
  const step2Wire = wireInput(capturedPayloads[1]!);
  assert.ok(step2Wire.messages.some(m => m.role === 'user' && typeof m.content === 'string' && m.content.includes('<runtime_event name="route_handoff">')));
  assert.equal(JSON.stringify(step2Wire).includes('Thought-1'), false, 'foreign m1 reasoning MUST be stripped on m2 wire');

  // Case B: Mid-turn PURE effort change (high -> low on same model m2) -> ZERO additional route_handoff!
  entered = Promise.withResolvers<void>();
  release = Promise.withResolvers<void>();
  await main.followUp('switch-effort');
  await entered.promise;
  await main.configure({ effort: 'low' });
  release.resolve();
  await session.whenIdle();

  const handoffToolsB = main.rawMessages().filter(m => m.role === 'tool' && m.synthetic === true && m.name === 'route_handoff');
  assert.equal(handoffToolsB.length, 1, 'pure effort switch MUST NOT append route_handoff');

  // Case C: `paused` after tool receipt -> silent `configure({ model: 'prov/m1' })` -> `resume()` (0 new steer/inbox) -> appends 1 route_handoff!
  entered = Promise.withResolvers<void>();
  release = Promise.withResolvers<void>();
  await main.followUp('paused-switch');
  await entered.promise;
  await main.interrupt([]); // parks in Paused after hold_op completes!
  release.resolve();
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'paused');

  await main.configure({ model: 'prov/m1' });
  assert.equal(main.record().lifecycle, 'paused');
  await main.resume();
  await session.whenIdle();

  const handoffToolsC = main.rawMessages().filter(m => m.role === 'tool' && m.synthetic === true && m.name === 'route_handoff');
  assert.equal(handoffToolsC.length, 2, 'paused -> configure(new model) -> resume() MUST emit single route_handoff even with zero steer/inbox');

  // Case D: Same-key gateway hot-switch (`baseUrl` changed on `prov/m1` while paused -> resume) -> appends 1 route_handoff!
  entered = Promise.withResolvers<void>();
  release = Promise.withResolvers<void>();
  await main.followUp('paused-switch');
  await entered.promise;
  await main.interrupt([]);
  release.resolve();
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'paused');

  // Hot-switch `prov` baseUrl (same model key `prov/m1`, different `modelBindingHash`!)
  await server.updateSurface({
    providers: [{ ...provider, baseUrl: 'https://gateway-v2.invalid/v1' }],
  });
  await main.resume();
  await session.whenIdle();

  const handoffToolsD = main.rawMessages().filter(m => m.role === 'tool' && m.synthetic === true && m.name === 'route_handoff');
  assert.equal(handoffToolsD.length, 3, 'same-key gateway hot-switch MUST trigger route_handoff via modelBindingHash mismatch');
});
