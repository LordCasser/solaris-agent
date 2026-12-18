#!/usr/bin/env node
/** Out-of-tree package-boundary check for `solaris-agent` (Layers 1–5).
 *
 *  Runs `npm pack` (triggering `prepack -> npm run build`), validates archive contents
 *  (strict allowlist + all 8 packaged prompt assets), installs the real `.tgz` into a
 *  throwaway consumer outside the source tree, and verifies BOTH ESM runtime execution
 *  across all 5 layers AND `tsc --noEmit --strict` type checking via bare `solaris-agent`. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';

const packageDir = resolve(dirname(fileURLToPath(import.meta.url)), '..');

const ALLOWED_FILES = new Set([
  'package/package.json',
  'package/README.md',
  'package/README.zh-CN.md',
  'package/LICENSE',
]);
const ALLOWED_PREFIXES = ['package/dist/src/'];
const FORBIDDEN_PREFIXES = ['package/src/', 'package/test/', 'package/openspec/'];

const REQUIRED_PROMPT_ASSETS = [
  'package/dist/src/runtime/prompts/foundation/baseline.md',
  'package/dist/src/runtime/prompts/foundation/guard.md',
  'package/dist/src/runtime/prompts/scheduling/base.md',
  'package/dist/src/runtime/prompts/runtime/submit-output.md',
  'package/dist/src/runtime/prompts/runtime/delegation.md',
  'package/dist/src/runtime/prompts/runtime/task-board.md',
  'package/dist/src/runtime/prompts/compaction/selective-plan.md',
  'package/dist/src/runtime/prompts/interaction/ask-user.md',
];

const CONSUMER_ESM = `import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  COLLABORATION_TOOL_NAMES,
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  DEFAULT_MODEL_ERROR_POLICY,
  DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
  DEFAULT_RECALL_MAX_PAGE_BYTES,
  DEFAULT_RECALL_SPINE_MAX_BYTES,
  DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
  DEFAULT_WATCH_QUEUE_BYTES,
  DEFAULT_WATCH_QUEUE_ITEMS,
  ERROR_CONTENT_MAX_BYTES,
  INVALID_STREAM_REASONS,
  LAYER7_NOTICE_NAMES,
  MAX_CONFIGURED_WATCH_QUEUE_BYTES,
  MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
  MAX_PARTIAL_OUTPUT_BLOCKS,
  MAX_PARTIAL_OUTPUT_REASONING_BYTES,
  MAX_PARTIAL_OUTPUT_TEXT_BYTES,
  MAX_RECALL_MAX_PAGE_BYTES,
  MAX_RECALL_SPINE_MAX_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
  MAX_TOOL_OUTPUT_CONTEXT_RATIO,
  MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
  MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
  MIN_RECALL_MAX_PAGE_BYTES,
  MIN_TOOL_OUTPUT_BYTES,
  MIN_WATCH_QUEUE_BYTES,
  MIN_WATCH_QUEUE_ITEMS,
  ModelError,
  RESERVED_TOOL_NAMES,
  RETRYABLE_MODEL_CODES,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  TOOL_OUTPUT_BYTES_PER_TOKEN,
  TRANSPORT_SOURCES,
  WATCH_EVENT_TYPES,
  createAgentServer,
  createDefaultProtocol,
  createSkillLoader,
  defineProfile,
  defineTool,
  discoverSkills,
  estimateInputTokens,
  intersectGroupPatterns,
  isReservedToolName,
  parseSkillMarkdown,
  resolveEffectiveProvider,
  resolveSingleToolOutputLimit,
  resolveToolOutputLimit,
  validateProvider,
} from 'solaris-agent';

assert.equal(SESSION_SCHEMA_VERSION, 8);
assert.equal(DEFAULT_RECALL_MAX_PAGE_BYTES, 16_384);
assert.equal(MIN_RECALL_MAX_PAGE_BYTES, 2_048);
assert.equal(MAX_RECALL_MAX_PAGE_BYTES, 65_536);
assert.equal(DEFAULT_RECALL_SPINE_MAX_BYTES, 2_048);
assert.equal(MAX_RECALL_SPINE_MAX_BYTES, 8_192);
assert.equal(DEFAULT_MODEL_ERROR_POLICY, 'default');
assert.equal(DEFAULT_MODEL_RETRY_MAX_ATTEMPTS, 4);
assert.equal(RETRYABLE_MODEL_CODES.has('stream-idle-timeout'), true);
assert.equal(TRANSPORT_SOURCES.includes('send-exception'), true);
assert.equal(INVALID_STREAM_REASONS.length, 16);
assert.equal(INVALID_STREAM_REASONS.includes('invalid-delta'), true);
assert.equal(MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES, 4096);
// v1.2.0: WatchStream canonical 19-tuple & bounded queue configuration constants
assert.equal(Object.isFrozen(WATCH_EVENT_TYPES), true);
assert.equal(WATCH_EVENT_TYPES.length, 19);
assert.equal(WATCH_EVENT_TYPES.includes('snapshot'), true);
assert.equal(WATCH_EVENT_TYPES.includes('activity'), true);
assert.equal(WATCH_EVENT_TYPES.includes('delta'), true);
assert.equal(DEFAULT_WATCH_QUEUE_ITEMS, 128);
assert.equal(MIN_WATCH_QUEUE_ITEMS, 1);
assert.equal(MAX_CONFIGURED_WATCH_QUEUE_ITEMS, 16_384);
assert.equal(DEFAULT_WATCH_QUEUE_BYTES, 1_048_576);
assert.equal(MIN_WATCH_QUEUE_BYTES, 1_024);
assert.equal(MAX_CONFIGURED_WATCH_QUEUE_BYTES, 67_108_864);
assert.equal(MAX_PARTIAL_OUTPUT_TEXT_BYTES, 65_536);
assert.equal(MAX_PARTIAL_OUTPUT_REASONING_BYTES, 32_768);
assert.equal(MAX_PARTIAL_OUTPUT_BLOCKS, 64);
assert.equal(LAYER7_NOTICE_NAMES.has('tool_changes_notice'), true);
// v0.20.0: conversation_terminate replaces conversation_close (ordered immediately after conversation_cancel); conversation_close still reserved by conversation_* prefix
assert.equal(RESERVED_TOOL_NAMES.includes('conversation_terminate'), true);
assert.equal(RESERVED_TOOL_NAMES.includes('conversation_close'), false);
assert.equal(isReservedToolName('conversation_close'), true);
assert.equal(COLLABORATION_TOOL_NAMES.indexOf('conversation_terminate'), COLLABORATION_TOOL_NAMES.indexOf('conversation_cancel') + 1);
assert.ok(estimateInputTokens({ model: 'm', messages: [{ role: 'user', content: 'hello' }], maxOutputTokens: 64 }, 'openai-responses') > 0);
// v0.18.0: conversation_configure & route_handoff reserved; conversation_configure ordered immediately after conversation_spawn
assert.equal(RESERVED_TOOL_NAMES.includes('conversation_configure'), true);
assert.equal(RESERVED_TOOL_NAMES.includes('route_handoff'), true);
assert.equal(COLLABORATION_TOOL_NAMES.indexOf('conversation_configure'), COLLABORATION_TOOL_NAMES.indexOf('conversation_spawn') + 1);
// v0.19.0: conversation_delegate reserved & ordered immediately before conversation_send; runtime event names reserved
assert.equal(RESERVED_TOOL_NAMES.includes('conversation_delegate'), true);
assert.equal(RESERVED_TOOL_NAMES.includes('delegation_assigned'), true);
assert.equal(RESERVED_TOOL_NAMES.includes('delegation_settled'), true);
assert.equal(COLLABORATION_TOOL_NAMES.indexOf('conversation_delegate'), COLLABORATION_TOOL_NAMES.indexOf('conversation_send') - 1);
// v0.15.0: context-aware tool output limit constants & IEEE-754 resolvers
assert.equal(TOOL_OUTPUT_BYTES_PER_TOKEN, 4);
assert.equal(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, 0.10);
assert.equal(MAX_TOOL_OUTPUT_CONTEXT_RATIO, 0.50);
assert.equal(MIN_TOOL_OUTPUT_BYTES, 8_192);
assert.equal(MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, 4_096);
assert.equal(MAX_TOOL_OUTPUT_BYTES, 262_144);
assert.equal(DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, 65_536);
assert.equal(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, 393_216);
assert.equal(MIN_BATCH_PER_CALL_OUTPUT_BYTES, 1_024);
assert.equal(ERROR_CONTENT_MAX_BYTES, 8_192);
assert.equal(resolveSingleToolOutputLimit(200_000), 80_000);
assert.equal(resolveToolOutputLimit(200_000, undefined, 4), 40_000);
assert.equal(resolveToolOutputLimit(undefined), 65_536);
assert.deepEqual(intersectGroupPatterns(['mcp:*'], ['mcp:gh*']), ['mcp:gh*']);
const parsedSkill = parseSkillMarkdown('---\\nname: smoke\\ndescription: Smoke test skill.\\n---\\n# Smoke\\nBody.');
assert.equal(parsedSkill.skill?.name, 'smoke');
assert.equal(typeof discoverSkills, 'function');

// v0.13.0: createDefaultProtocol proxy constructors & fail-fast 400 invalid-proxy
assert.equal(typeof createDefaultProtocol().stream, 'function');
assert.equal(typeof createDefaultProtocol({ proxy: 'env' }).stream, 'function');
assert.equal(typeof createDefaultProtocol({ proxy: { url: 'http://127.0.0.1:8080', noProxy: ['localhost', '127.0.0.0/8', '::1'] } }).stream, 'function');
assert.throws(
  () => createDefaultProtocol({ proxy: 'socks5://127.0.0.1:1080' }),
  err => err instanceof ServiceError && err.code === 'invalid-proxy' && err.status === 400,
);

// v0.14.0: multi-protocol provider per-model overrides & resolveEffectiveProvider smoke check
const multiProtoProvider = validateProvider({
  id: 'router',
  type: 'chat-completions',
  baseUrl: 'https://router.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
  outputLimitField: 'max_completion_tokens',
  models: [
    { id: 'chat-base', contextTokens: 32768, maxOutputTokens: 2048 },
    {
      id: 'claude-msg',
      type: 'anthropic-messages',
      auth: { scheme: 'x-api-key', credentialRef: 'cred-anthropic' },
      endpoint: { url: 'https://router.invalid/anthropic/v1/messages', headers: { 'X-Route': 'anth' } },
      contextTokens: 200000,
      maxOutputTokens: 4096,
    },
  ],
});
const effClaude = resolveEffectiveProvider(multiProtoProvider, multiProtoProvider.models[1]);
assert.equal(effClaude.id, 'router');
assert.equal(effClaude.type, 'anthropic-messages');
assert.equal(effClaude.auth.scheme, 'x-api-key');
assert.equal(effClaude.auth.credentialRef, 'cred-anthropic');
assert.equal(effClaude.endpoint?.url, 'https://router.invalid/anthropic/v1/messages');
assert.equal(effClaude.outputLimitField, undefined);
assert.doesNotThrow(() => validateProvider(effClaude));

const installed = new URL('./node_modules/solaris-agent/', import.meta.url).href;
assert.ok(import.meta.resolve('solaris-agent').startsWith(installed), 'must resolve from installed tarball');

const dataDir = process.argv[2];
assert.ok(typeof dataDir === 'string' && dataDir !== '');

const providers = [{
  id: 'prov',
  type: 'chat-completions',
  baseUrl: 'https://example.invalid/v1',
  auth: { scheme: 'bearer', credentialRef: 'key' },
  models: [
    { id: 'fast', contextTokens: 32768, maxOutputTokens: 2048, reasoningEfforts: ['low', 'medium'] },
  ],
}];

let approvedExecs = 0;
const riskyTool = defineTool({
  name: 'deploy',
  description: 'Deploy build artifact.',
  usagePrompt: 'DEPLOY_GUIDANCE_PKG_CHECK',
  parameters: { type: 'object', properties: { env: { type: 'string' } }, required: ['env'] },
  approvalPolicy: 'always',
  execute: args => {
    approvedExecs += 1;
    return { deployed: args.env };
  },
});

const safeTool = defineTool({
  name: 'status',
  description: 'Read status.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ healthy: true }),
});

const mainProfile = defineProfile({
  id: 'coordinator',
  instructions: 'Coordinate tasks.',
  models: { default: 'prov/fast', allowed: ['prov/fast'], defaultEffort: 'low' },
  tools: ['deploy', 'status'],
  toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'auto' },
  taskBoard: true,
  completion: {
    mode: 'collaborative',
    outputSchema: {
      type: 'object',
      properties: { summary: { type: 'string' } },
      required: ['summary'],
    },
    onBeforeSettle: () => ({ action: 'settle' }),
    settlePresets: { strictGoal: () => ({ action: 'settle' }) },
  },
  retention: 'persistent',
  delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true },
  toolScheduling: { maxConcurrentTools: 1 },
  humanInteraction: { allowAskUser: true, askTimeoutMs: 5000, approvalTimeoutMs: 5000 },
  limits: { modelRetry: { maxAttempts: 3, initialDelayMs: 0, maxDelayMs: 0 } },
});

const workerProfile = defineProfile({
  id: 'worker',
  instructions: 'Worker agent.',
  models: { default: 'prov/fast' },
  retention: 'persistent',
});

let phase = 0;
let sidebandSeen = false;
let injectedRetryOnce = false;
const protocol = {
  async *stream(request) {
    if (request.payload.responseFormat?.name === 'compaction') {
      const prompt = request.payload.messages.at(-1).content;
      const units = [...prompt.matchAll(/- (u_\\d+) \\[/g)].map(m => m[1]);
      yield {
        type: 'result',
        text: JSON.stringify({
          spans: [{ action: 'compact', startUnitId: units[0], endUnitId: units.at(-1), summary: 'Pkg compacted summary.', preservedRefs: null }],
        }),
        stop: 'stop',
      };
      return;
    }
    if (request.payload.toolChoice === 'none' || request.payload.tools === undefined) {
      sidebandSeen = true;
      yield { type: 'usage', usage: { input: 12, output: 4 }, finalFields: ['input', 'output'] };
      yield { type: 'result', text: JSON.stringify({ ok: true }), stop: 'stop' };
      return;
    }
    if (!injectedRetryOnce) {
      injectedRetryOnce = true;
      throw new ModelError('transport', true, 0, { transport: { source: 'send-exception', elapsedMs: 5 } });
    }
    phase += 1;
    if (phase === 1) {
      assert.ok(request.payload.messages[0].content.includes('DEPLOY_GUIDANCE_PKG_CHECK'));
      assert.ok((request.payload.tools ?? []).some(t => t.name === 'ask_user'));
      assert.ok((request.payload.tools ?? []).some(t => t.name === 'submit_turn_output'));
      assert.ok((request.payload.tools ?? []).some(t => t.name === 'task_board'));
      yield { type: 'usage', usage: { input: 50, output: 10 }, finalFields: ['input', 'output'] };
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'c0', name: 'task_board', arguments: '{"action":"update","items":[{"id":"t1","title":"Deploy staging","status":"done"}]}' },
          { id: 'c1', name: 'deploy', arguments: '{"env":"staging"}' },
          { id: 'c2', name: 'status', arguments: '{}' },
        ],
      };
      return;
    }
    if (phase === 2) {
      yield { type: 'usage', usage: { input: 60, output: 8 }, finalFields: ['input', 'output'] };
      yield {
        type: 'result',
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'c3', name: 'ask_user', arguments: '{"question":"Ship now?"}' }],
      };
      return;
    }
    yield { type: 'usage', usage: { input: 70, output: 12 }, finalFields: ['input', 'output'] };
    yield {
      type: 'result',
      text: '',
      stop: 'tools',
      toolCalls: [{ id: 'c4', name: 'submit_turn_output', arguments: '{"summary":"shipped-staging"}' }],
    };
  },
};

const skillLoader = createSkillLoader({
  roots: [],
  staticSkills: [{ id: 'ops/smoke', description: 'Smoke skill.', body: '# Smoke\\nSteps.' }],
});
assert.equal(skillLoader.get('ops/smoke')?.id, 'ops/smoke');
assert.deepEqual(skillLoader.skills({ prefix: 'ops/' }).map(s => s.id), ['ops/smoke']);

const server = await createAgentServer({
  dataDir,
  profiles: [mainProfile, workerProfile],
  providers,
  registeredTools: [riskyTool, safeTool],
  skillLoader,
  resolveCredential: () => 'secret',
  resolveSpawn: ({ childConversationId }) => ({ metadata: { sandbox: childConversationId } }),
  modelErrorPolicy: ctx => {
    assert.equal(typeof ctx.error.code, 'string');
    return { action: 'default' };
  },
  watch: { maxQueueItems: 256, maxQueueBytes: 2_097_152, coalesceDeltas: false },
  protocol,
});
assert.deepEqual(server.listSkills({ prefix: 'ops/' }).map(s => s.id), ['ops/smoke']);
const frozenProfiles = server.profiles();
assert.equal(Object.isFrozen(frozenProfiles), true);
assert.equal(Object.isFrozen(frozenProfiles[0].models), true);
assert.throws(() => { frozenProfiles[0].models.default = 'mutated'; }, TypeError);
const modelDefaultsSnap = server.modelDefaults();
assert.equal(server.modelDefaults(), modelDefaultsSnap, 'server.modelDefaults() MUST return cached O(1) snapshot');
assert.equal(Object.isFrozen(modelDefaultsSnap), true);
assert.equal(modelDefaultsSnap.defaultProfileId, 'coordinator');
assert.equal(modelDefaultsSnap.profiles.coordinator.defaultModel, 'prov/fast');
assert.equal(modelDefaultsSnap.profiles.coordinator.fallbackEffort, 'low');
assert.equal('effectiveDefaultEffort' in modelDefaultsSnap.profiles.coordinator, false);
assert.equal(modelDefaultsSnap.models['prov/fast'].protocol, 'chat-completions');

const session = await server.createSession({
  sessionId: randomUUID(),
  profileId: 'coordinator',
  initialTasks: [{ id: 't1', title: 'Deploy staging', status: 'in_progress' }],
});
const main = session.conversations.get('main');
assert.ok(main);
assert.equal(main.taskBoard()?.activeHeadline, 'Deploy staging');

// v1.2.0: ConversationHandle.watch smoke check (excludeTypes & reject explicit conversationId)
const handleWatch = main.watch({ excludeTypes: ['delta'], coalesceDeltas: true, maxQueueItems: 32 });
const firstHandleFrame = await handleWatch.next();
assert.equal(firstHandleFrame.done, false);
assert.equal(firstHandleFrame.value.type, 'snapshot');
assert.equal(firstHandleFrame.value.conversations.length, 1);
assert.equal(firstHandleFrame.value.conversations[0].conversationId, 'main');
await handleWatch.return();
assert.throws(
  () => main.watch({ conversationId: 'main' }),
  err => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
);

// v0.12.0: idle binding-only followUp stays idle with zero ghost turns + watch captures usage & tool callId/rawArguments!
const watchEvents = [];
const watchStream = session.watch({ conversationId: 'main' });
const watchPump = (async () => {
  for await (const ev of watchStream) {
    watchEvents.push(ev);
  }
})();

const bindOnly = await main.directive('followUp', [{ type: 'effort', effort: 'medium' }]);
assert.equal(bindOnly.lifecycle, 'idle');
assert.equal(bindOnly.turnId, undefined);
assert.equal(main.turns().length, 0);
// v0.20.0: conversations.configure() & handle.configure() return structured receipt + handle.submit() replaces handle.followUp()
const cfgRec = await session.conversations.configure('main', { effort: 'low' });
assert.equal(cfgRec.applied, 'immediate');
assert.equal(cfgRec.model, 'prov/fast');
assert.equal(cfgRec.effort, 'low');
assert.equal(cfgRec.conversation.activeBinding.effort, 'low');
const cfgRec2 = await main.configure({ effort: 'medium' });
assert.equal(cfgRec2.applied, 'immediate');
assert.equal(cfgRec2.effort, 'medium');
assert.equal('close' in main, false);
assert.equal('followUp' in main, false);
assert.equal('postEvent' in main, false);
assert.equal('postEvent' in session, false);
assert.deepEqual(await session.resumeAll(), []);

// Layer 1 + 2 + 5: start turn -> approve deploy (after slot release) -> answer ask_user -> contract output
await main.submit('run release ' + 'X'.repeat(600));

let approvedId = '';
for (let i = 0; i < 200; i += 1) {
  const list = session.interactions.listPending({ kind: 'tool_approval' });
  if (list.length === 1) {
    approvedId = list[0].interactionId;
    break;
  }
  await new Promise(r => setTimeout(r, 10));
}
assert.ok(approvedId !== '');
assert.equal(approvedExecs, 0);
await session.interactions.resolve(approvedId, { approved: true });

let askId = '';
for (let i = 0; i < 200; i += 1) {
  const list = session.interactions.listPending({ kind: 'ask_user' });
  if (list.length === 1) {
    askId = list[0].interactionId;
    break;
  }
  await new Promise(r => setTimeout(r, 10));
}
assert.ok(askId !== '');
await session.interactions.resolve(askId, { answer: 'Yes' });

await main.whenIdle();
assert.equal(approvedExecs, 1);
const turns = main.turns();
assert.equal(turns[0].status, 'completed');
assert.deepEqual(turns[0].output, { summary: 'shipped-staging' });

// Layer 3: probe via sideband (both 'inherit' KV-cache mode and 'disabled' folded mode)
const probed = await main.probe({
  prompt: 'Return {"ok":true}',
  outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
});
assert.equal(sidebandSeen, true);
assert.deepEqual(probed.output, { ok: true });
const probedDisabled = await main.probe({
  prompt: 'Return {"ok":true}',
  toolsMode: 'disabled',
  outputSchema: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
});
assert.deepEqual(probedDisabled.output, { ok: true });
await watchStream.return();
await watchPump;
assert.ok(watchEvents.some(e => e.type === 'attempt_retry' && e.code === 'transport' && e.failedAttempt === 1 && e.nextAttempt === 2 && e.details?.transport?.source === 'send-exception'));
assert.ok(watchEvents.some(e => e.type === 'usage' && e.purpose === 'turn' && e.usage.input === 50));
assert.ok(watchEvents.some(e => e.type === 'usage' && e.purpose === 'probe' && e.usage.input === 12));
assert.ok(watchEvents.some(e => e.type === 'tool' && e.callId === 'c1' && e.rawArguments === '{"env":"staging"}'));
assert.ok(watchEvents.some(e => e.type === 'conversation_binding' && e.conversationId === 'main' && e.changedFields.includes('effort')));

// v0.8.0: updateSurface dynamic tool group + server/session listTools + setOverrides
const dynMcpTool = defineTool({
  name: 'gh_pkg_check',
  kind: 'mcp',
  description: 'Dynamic MCP tool.',
  parameters: { type: 'object', properties: {} },
  execute: () => ({ ok: true }),
});
const upRes = await server.updateSurface({
  toolGroups: { 'mcp:pkg': { tools: [dynMcpTool] } },
});
assert.equal(upRes.changed, true);
assert.equal(upRes.generation, 2);
await upRes.retired;
assert.deepEqual(server.listTools({ owner: 'system' }), []);
assert.equal(server.listTools({ kind: 'mcp' })[0].name, 'gh_pkg_check');
await session.setOverrides({ toolGroups: { 'mcp:pkg': 'disabled' } }, { scope: 'memory' });
assert.equal(session.listTools(undefined, { kind: 'mcp' })[0].status, 'disabled_by_session');
assert.equal(session.listTools(undefined, { kind: 'mcp' })[0].overrideScope, 'memory');
assert.equal(session.overrides().rev, 1);

// Layer 4: manual selective compaction + rewind inheritance check
const spBefore = session.safePoints().at(-1).pointId;
const compacted = await main.compact();
assert.equal(compacted.compacted, true);
assert.ok(main.activeCompactionView() !== null);
await session.rewind(spBefore);
assert.equal(session.conversations.get('main').activeCompactionView(), null);

// v0.10.0: indexed reads (messagesPage, messageSummaries, toolFactsByRefs), listSessionSummaries & lock-free inspectSession
const pageLatest = main.messagesPage({ mode: 'latest', limit: 3 });
assert.ok(pageLatest.items.length >= 1 && pageLatest.totalMessages >= pageLatest.items.length);
const summariesPage = main.messageSummaries({ roles: ['user', 'assistant', 'tool'], limit: 10, maxPreviewChars: 32 });
assert.equal(summariesPage.totalMessages, pageLatest.totalMessages);
assert.ok(summariesPage.items.some(s => s.role === 'tool' && s.createdAt === null));
const toolSummaryRef = summariesPage.items.find(s => s.role === 'tool' && s.callRef)?.callRef;
assert.ok(toolSummaryRef);
const byRefs = main.toolFactsByRefs([toolSummaryRef, 'missing_call_ref']);
assert.equal(byRefs.items.length, 1);
assert.equal(byRefs.items[0].value, undefined);
assert.equal(byRefs.items[0].rawArguments, undefined);
assert.ok(typeof byRefs.items[0].callId === 'string' && byRefs.items[0].callId.length > 0);
assert.ok(typeof byRefs.items[0].argumentsBytes === 'number');
const byRefsWithArgs = main.toolFactsByRefs([toolSummaryRef], { includeArguments: true });
assert.equal(typeof byRefsWithArgs.items[0].rawArguments, 'string');
assert.deepEqual(byRefs.missing, ['missing_call_ref']);
assert.equal(session.artifactSource('0'.repeat(64)), null);
const srvSummaries = await server.listSessionSummaries();
assert.ok(srvSummaries.some(s => s.sessionId === session.sessionId && s.status === 'ok' && s.isOpen === true));

// Layer 1: child conversation create + v0.20.0 terminate() & 409 cannot-close-root + postToInbox + forkSession + cold reopen
const child = await session.conversations.create({ conversationId: 'w1', parentId: 'main', profileId: 'worker' });
assert.equal(child.record().depth, 1);
const inboxRes = await child.postToInbox({ source: 'pkg-check', content: 'hello inbox', wake: 'never' });
assert.equal(inboxRes.conversationId, 'w1');
await assert.rejects(
  () => session.conversations.terminate('main'),
  err => err instanceof ServiceError && err.code === 'cannot-close-root' && err.status === 409 && err.details?.conversationId === 'main',
);
await assert.rejects(
  () => child.cancel({ closeConversation: true }),
  err => err instanceof ServiceError && err.code === 'invalid-input' && err.status === 400,
);
const closedChild = await session.conversations.terminate('w1');
assert.equal(closedChild.lifecycle, 'closed');
assert.equal(typeof closedChild.closedAt, 'string');
const closedAgain = await child.terminate();
assert.equal(closedAgain.lifecycle, 'closed');
const forked = await server.forkSession(session.sessionId, { metadata: { forkedFromPkg: true } });
assert.notEqual(forked.sessionId, session.sessionId);
assert.equal(forked.taskBoard('main')?.summary.done, 1);
// v0.11.0: updateMetadata + branches + turns/toolFacts with branchId + readArtifact
const updatedMeta = await session.updateMetadata({ title: 'Pkg Smoke', nested: { keepNull: null } });
assert.deepEqual(updatedMeta, { title: 'Pkg Smoke', nested: { keepNull: null } });
assert.deepEqual(session.view().metadata, { title: 'Pkg Smoke', nested: { keepNull: null } });
const branches = session.branches();
assert.equal(branches.length, 2);
assert.equal(branches[0].frozen, true);
assert.equal(branches[1].isCurrent, true);
assert.equal(session.turns({ branchId: branches[0].branchId }).length, 1);
assert.ok(session.toolFacts({ branchId: branches[0].branchId, includeValues: false }).length >= 1);

const inspector = await server.inspectSession(session.sessionId);
const inspView = inspector.view();
assert.equal(inspView.sessionId, session.sessionId);
assert.equal(inspView.schemaVersion, 8);
assert.deepEqual(inspView.metadata, { title: 'Pkg Smoke', nested: { keepNull: null } });
assert.equal(inspector.branches().length, 2);
assert.equal(inspector.turns({ branchId: branches[0].branchId }).length, 1);
assert.ok(inspector.messagesPage({ mode: 'latest', limit: 2 }).items.length >= 1);
assert.ok(inspector.messageSummaries({ limit: 5 }).items.length >= 1);
assert.equal(inspector.toolFactsByRefs([toolSummaryRef], { includeArguments: true }).items.length, 1);
assert.equal(inspector.artifactSource('0'.repeat(64)), null);
assert.notEqual(inspector.toolValue(toolSummaryRef), undefined);
assert.throws(
  () => inspector.readArtifact('0'.repeat(64)),
  err => err instanceof ServiceError && err.code === 'artifact-not-found' && err.status === 404,
);
assert.equal(inspector.usage().snapshot.commitSeq, inspView.commitSeq);
assert.ok(inspector.listSafePoints().items.length >= 1);
inspector.close();
assert.throws(() => inspector.view(), err => err instanceof ServiceError && err.code === 'session-closed' && err.status === 503);
await server.close();
assert.throws(() => server.profiles(), err => err instanceof ServiceError && err.code === 'server-closed' && err.status === 503);
await skillLoader.close();

// v0.7.0: session-scoped multi-server lock + custom neutral lockFile & flat/empty sessionsDir
const sessionScopeDir = dataDir + '-session-scope';
const srvA = await createAgentServer({
  dataDir: sessionScopeDir,
  storage: { lockScope: 'session', layout: 'per-session-dir', sessionsDir: '', lockFile: '.app.lock', journalFile: 'events.jsonl' },
  profiles: [mainProfile, workerProfile],
  providers,
  registeredTools: [riskyTool, safeTool],
  resolveCredential: () => 'secret',
  protocol,
});
const srvB = await createAgentServer({
  dataDir: sessionScopeDir,
  storage: { lockScope: 'session', layout: 'per-session-dir', sessionsDir: '', lockFile: '.app.lock', journalFile: 'events.jsonl' },
  profiles: [mainProfile, workerProfile],
  providers,
  registeredTools: [riskyTool, safeTool],
  resolveCredential: () => 'secret',
  protocol,
});
await srvA.createSession({ sessionId: 'S_PKG_A', profileId: 'coordinator' });
await srvB.createSession({ sessionId: 'S_PKG_B', profileId: 'coordinator' });
await assert.rejects(
  () => srvB.openSession('S_PKG_A'),
  err => err instanceof ServiceError && err.code === 'session-already-open' && err.status === 409,
);
await srvA.close();
await srvB.close();

assert.equal(new ServiceError('x').code, 'x');
console.log('CONSUMER_ESM_OK');
`;

const CONSUMER_TS = `import {
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  DEFAULT_MODEL_ERROR_POLICY,
  DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
  DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
  DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
  DEFAULT_MODEL_RETRY_ON_MID_STREAM,
  DEFAULT_RECALL_MAX_PAGE_BYTES,
  DEFAULT_RECALL_SPINE_MAX_BYTES,
  DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
  ERROR_CONTENT_MAX_BYTES,
  INVALID_STREAM_REASONS,
  LAYER7_NOTICE_NAMES,
  MAX_MODEL_RETRY_ATTEMPTS,
  MAX_MODEL_RETRY_INITIAL_DELAY_MS,
  MAX_MODEL_RETRY_MAX_DELAY_MS,
  MAX_RECALL_MAX_PAGE_BYTES,
  MAX_RECALL_SPINE_MAX_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
  MAX_TOOL_OUTPUT_CONTEXT_RATIO,
  MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
  MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
  MIN_RECALL_MAX_PAGE_BYTES,
  MIN_TOOL_OUTPUT_BYTES,
  ModelError,
  RETRYABLE_MODEL_CODES,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  SessionInspector,
  TOOL_OUTPUT_BYTES_PER_TOKEN,
  TRANSPORT_SOURCES,
  anthropicMessages,
  DEFAULT_WATCH_QUEUE_BYTES,
  DEFAULT_WATCH_QUEUE_ITEMS,
  MAX_CONFIGURED_WATCH_QUEUE_BYTES,
  MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
  MIN_WATCH_QUEUE_BYTES,
  MIN_WATCH_QUEUE_ITEMS,
  WATCH_EVENT_TYPES,
  chatCompletions,
  createAgentServer,
  createDefaultProtocol,
  createSkillLoader,
  defaultProtocol,
  defineProfile,
  defineTool,
  discoverSkills,
  estimateInputTokens,
  intersectGroupPatterns,
  isValidGroupPattern,
  isValidSkillId,
  openaiResponses,
  parseSkillDir,
  parseSkillMarkdown,
  resolveEffectiveProvider,
  resolveSingleToolOutputLimit,
  resolveToolOutputLimit,
  validateProvider,
  type AgentServer,
  type AgentServerOptions,
  type ArtifactKind,
  type ArtifactSlice,
  type ArtifactSource,
  type ArtifactSourceOptions,
  type AttemptRetryWatchEvent,
  type BindingFallbackContext,
  type BindingFallbackDecision,
  type BindingFallbackPhase,
  type BindingFallbackPolicy,
  type BindingFallbackReason,
  type BranchSummary,
  type CompactionOutcome,
  type ConfigureConversationPatch,
  type ConfigureConversationResult,
  type ConversationBindingChangedField,
  type ConversationBindingWatchEvent,
  type ConversationHandle,
  type ConversationMessagesPageOptions,
  type ConversationMessageSummariesOptions,
  type ConversationRecord,
  type ConversationToolPool,
  type ConversationWatchOptions,
  type CustomProxyConfig,
  type DefaultModelErrorDecision,
  type DefaultProtocolOptions,
  type DirectiveBehavior,
  type DiscoveredSkill,
  type ForkSessionOptions,
  type InputContentPart,
  type InspectorConversationSummary,
  type InspectorSessionView,
  type InspectorToolFactsOptions,
  type InspectorToolValueOptions,
  type InteractionChannel,
  type InvalidStreamReason,
  type ListSkillsFilter,
  type ListToolsFilter,
  type MessageRole,
  type MessagesPage,
  type MessagesPageOptions,
  type MessageSummariesOptions,
  type MessageSummary,
  type MessageSummaryPage,
  type ModelCapabilitySummary,
  type ModelDefaultsSnapshot,
  type ModelErrorContext,
  type ModelErrorDecision,
  type ModelErrorDetails,
  type ModelErrorPolicy,
  type ModelErrorSnapshot,
  type ModelMessage,
  type ModelRetryOptions,
  type NormalizedModelRetryPolicy,
  type OpenSessionOptions,
  type OverrideScope,
  type PartialOutputBlock,
  type PostToInboxDelivery,
  type PostToInboxOptions,
  type PostToInboxResult,
  type PostToInboxWakeMode,
  type ProbeResult,
  type ProfileModelDefaults,
  type Provider,
  type ProviderAuth,
  type ProviderEndpoint,
  type ProviderModel,
  type ProxyConfig,
  type ReadArtifactOptions,
  type RecallOptions,
  type RequestPurpose,
  type ResolveBindingFallback,
  type ResolveModelErrorPolicy,
  type ResolveSpawn,
  type ResumeResult,
  type RetryableModelCode,
  type ServerToolView,
  type SessionOverridesPatch,
  type SessionOverridesView,
  type SessionPostToInboxOptions,
  type SessionSummary,
  type SessionSummaryStatus,
  type SessionToolStatus,
  type SessionToolView,
  type SidebandSpec,
  type SidebandToolsMode,
  type SkillDefinition,
  type SkillInheritancePolicy,
  type SkillLoader,
  type SkillLoaderOptions,
  type SkillReloadEvent,
  type SkillReloadResult,
  type SkillSummary,
  type SkillSurfaceSink,
  type SkillWatchOptions,
  type SpawnResolution,
  type SpawnResolveContext,
  type StorageLayoutMode,
  type StorageLockScope,
  type StorageOptions,
  type TaskBoardRecord,
  type ToolDelivery,
  type ToolFactsByRefsOptions,
  type ToolFactsByRefsResult,
  type ToolFactsQueryOptions,
  type ToolGroupUpdate,
  type ToolOwner,
  type ToolPoolOptions,
  type ToolScheduleView,
  type TransportDiagnostic,
  type TransportSource,
  type TurnPartialOutput,
  type TurnSettleContext,
  type TurnsQueryOptions,
  type UpdateMetadataOptions,
  type UpdateSurfacePatch,
  type UpdateSurfaceResult,
  type UpstreamDiagnostic,
  type UpstreamRawError,
  type UsageWatchEvent,
  type WatchEvent,
  type WatchEventType,
  type WatchOptions,
  type WatchServerOptions,
  type WatchStream,
  type WatchUsageAttemptStatus,
} from 'solaris-agent';

export async function typeCheck(server: AgentServer): Promise<void> {
  const spawnHook: ResolveSpawn = (ctx: SpawnResolveContext): SpawnResolution => ({
    metadata: { cid: ctx.childConversationId },
    skills: [],
  });
  const _poBlock: PartialOutputBlock = { type: 'text', text: 'draft' };
  const _po: TurnPartialOutput = {
    text: 'draft',
    blocks: [_poBlock],
    requestRef: 'req-1',
    attempt: 1,
    afterMessageIndex: null,
    truncated: false,
  };
  void _po;
  const skillDef: SkillDefinition = { id: 'ops/smoke', description: 'Smoke', body: '# Smoke' };
  const skillFilter: ListSkillsFilter = { prefix: 'ops/' };
  const skills: SkillSummary[] = server.listSkills(skillFilter);
  const inherit: SkillInheritancePolicy = 'intersect';
  void discoverSkills;
  void parseSkillDir;
  void parseSkillMarkdown;
  void isValidSkillId;
  void skillDef;
  void skills;
  void inherit;
  let _discovered: DiscoveredSkill | undefined;
  void _discovered;
  const storageScope: StorageLockScope = 'session';
  const storageLayout: StorageLayoutMode = 'per-session-dir';
  const storageOpts: StorageOptions = { lockScope: storageScope, layout: storageLayout, lockFile: '.app.lock', sessionsDir: '', journalFile: 'events.jsonl' };
  void storageOpts;
  void spawnHook;
  const tool = defineTool({
    name: 'ping',
    description: 'Ping.',
    usagePrompt: 'Use sparingly.',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'never',
    toModelParts: res => [{ type: 'text', text: JSON.stringify(res) }],
    execute: (_args, ctx) => {
      ctx.reportProgress?.('halfway');
      return { ok: true, meta: ctx.conversationMetadata };
    },
  });
  const profile = defineProfile({
    id: 'p1',
    instructions: 'hi',
    models: { default: 'prov/fast' },
    tools: [tool.name],
    taskBoard: true,
    completion: {
      mode: 'open',
      onBeforeSettle: (ctx: TurnSettleContext) => {
        void ctx.taskBoard;
        void ctx.conversationMetadata;
        return { action: 'settle' };
      },
    },
    humanInteraction: { allowAskUser: true },
  });
  void profile;
  void createAgentServer;
  void defaultProtocol;
  void chatCompletions;
  void openaiResponses;
  void anthropicMessages;
  void ServiceError;
  void ModelError;
  const defaultsSnap: ModelDefaultsSnapshot = server.modelDefaults();
  const profDef: ProfileModelDefaults | undefined = defaultsSnap.profiles.coordinator;
  const modelCap: ModelCapabilitySummary | undefined = defaultsSnap.models['prov/fast'];
  const fbReason: BindingFallbackReason = 'model-unavailable';
  const fbPhase: BindingFallbackPhase = 'execution';
  const fbFn: ResolveBindingFallback = (ctx: BindingFallbackContext): BindingFallbackDecision => {
    void ctx.liveDefaults;
    return { action: 'fallback', effort: null };
  };
  const fbPolicy: BindingFallbackPolicy = fbFn;
  void profDef?.fallbackEffort;
  // @ts-expect-error legacy effectiveDefaultEffort was renamed to fallbackEffort with zero alias
  void profDef?.effectiveDefaultEffort;
  void modelCap;
  void fbReason;
  void fbPhase;
  void fbPolicy;
  const session = await server.createSession({
    metadata: { worktree: '/tmp/wt' },
    initialTasks: [{ id: 'init', title: 'Setup', status: 'pending' }],
  });
  void session.view().implementation?.invalidFallbackBindings;
  // @ts-expect-error legacy invalidFallbacks was renamed to invalidFallbackBindings
  void session.view().implementation?.invalidFallbacks;
  // @ts-expect-error Session.journal is private internal storage and MUST NOT be public API
  void session.journal;
  const _badSideband1: SidebandSpec<string> = {
    kind: 'inspect',
    directivePrompt: 'check',
    // @ts-expect-error snapshotOverride is internal-only and stripped from public SidebandSpec
    snapshotOverride: undefined,
  };
  const _badSideband2: SidebandSpec<string> = {
    kind: 'inspect',
    directivePrompt: 'check',
    // @ts-expect-error explicitFlags is internal-only and stripped from public SidebandSpec
    explicitFlags: undefined,
  };
  void _badSideband1;
  void _badSideband2;
  const handle: ConversationHandle = session.conversations.foreground();
  const terminatedRec: Promise<ConversationRecord> = session.conversations.terminate('w1');
  const terminatedViaHandle: Promise<ConversationRecord> = handle.terminate();
  // @ts-expect-error conversations.close was renamed to conversations.terminate with zero alias
  void session.conversations.close('w1');
  // @ts-expect-error ConversationHandle.close was renamed to terminate with zero alias
  void handle.close();
  // @ts-expect-error ConversationHandle.followUp was replaced by submit with zero alias
  void handle.followUp('hi');
  // @ts-expect-error DirectiveOptions.closeConversation was removed with zero alias
  void handle.cancel({ closeConversation: true });
  // @ts-expect-error Session.postEvent was renamed to postToInbox with zero alias
  void session.postEvent({ source: 's', content: 'c' });
  // @ts-expect-error ConversationHandle.postEvent was renamed to postToInbox with zero alias
  void handle.postEvent({ source: 's', content: 'c' });
  defineProfile({
    id: 'bad-deleg',
    instructions: 'x',
    models: { default: 'prov/fast' },
    // @ts-expect-error DelegationOptions.maxActiveChildren was renamed to maxOpenChildren with zero alias
    delegation: { maxActiveChildren: 2 },
  });
  const recallOpts: RecallOptions = {
    maxPageBytes: DEFAULT_RECALL_MAX_PAGE_BYTES,
    spineMaxBytes: DEFAULT_RECALL_SPINE_MAX_BYTES,
  };
  void recallOpts;
  void MIN_RECALL_MAX_PAGE_BYTES;
  void MAX_RECALL_MAX_PAGE_BYTES;
  void MAX_RECALL_SPINE_MAX_BYTES;
  const _badRecallOpts: RecallOptions = {
    // @ts-expect-error RecallOptions.synthesis was removed in v2.0.0 with zero alias
    synthesis: true,
  };
  void _badRecallOpts;
  // @ts-expect-error 'recall' purpose was removed from RequestPurpose in v2.0.0
  const _badPurpose: RequestPurpose = 'recall';
  void _badPurpose;
  const cfgPatch: ConfigureConversationPatch = { model: 'prov/fast', effort: null, maxOutputTokens: null };
  const configuredRec: Promise<ConfigureConversationResult> = session.conversations.configure('main', cfgPatch);
  const configuredViaHandle: Promise<ConfigureConversationResult> = handle.configure(cfgPatch);
  const resumeSingle: Promise<ResumeResult> = session.resume();
  const resumeHandle: Promise<ResumeResult> = handle.resume();
  const resumeAllRes: Promise<readonly ResumeResult[]> = session.resumeAll();
  const estTok: number = estimateInputTokens({ model: 'm', messages: [], maxOutputTokens: 64 }, 'anthropic-messages');
  const changedField: ConversationBindingChangedField = 'model';
  let _bindEv: ConversationBindingWatchEvent | undefined;
  void configuredRec;
  void configuredViaHandle;
  void resumeSingle;
  void resumeHandle;
  void resumeAllRes;
  void estTok;
  void changedField;
  void _bindEv;
  const eventMsg: ModelMessage = { role: 'event', event: 'delegation_settled', content: '{}' };
  void terminatedRec;
  void terminatedViaHandle;
  void eventMsg;
  const board: TaskBoardRecord | null = handle.taskBoard();
  void board;
  const forkOpts: ForkSessionOptions = { metadata: { forked: true } };
  const forked = await server.forkSession(session.sessionId, forkOpts);
  void forked;
  const parts: InputContentPart[] = [{ type: 'text', text: 'hello' }];
  await handle.submit(parts);
  const behaviors: DirectiveBehavior[] = [
    { type: 'message', content: parts },
    { type: 'settlePolicy', preset: null },
  ];
  await handle.directive('followUp', behaviors);
  const wakeMode: PostToInboxWakeMode = 'if_active';
  const postOpts: PostToInboxOptions = { source: 'monitor', content: 'ready', coalesceKey: 'k1', wake: wakeMode };
  const sessionPostOpts: SessionPostToInboxOptions = { ...postOpts, conversationId: 'main' };
  const postRes: PostToInboxResult = await handle.postToInbox(postOpts);
  const postRes2: PostToInboxResult = await session.postToInbox(sessionPostOpts);
  const delivery: PostToInboxDelivery = postRes.delivery;
  void postRes2;
  void delivery;
  const spec: SidebandSpec<string> = { kind: 'inspect', directivePrompt: 'check' };
  await handle.sideband(spec);
  const probe: ProbeResult<string> = await handle.probe({ prompt: 'status', toolsMode: 'disabled' });
  const compact: CompactionOutcome = await handle.compact({ focus: 'keep errors', toolsMode: 'disabled' });
  const poolOpts: ToolPoolOptions = { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'always' };
  const convPool: ConversationToolPool = { mode: 'locked', tools: ['ping'] };
  const filter: ListToolsFilter = { owner: 'registered', kind: 'mcp', group: 'mcp:gh' };
  const srvTools: ServerToolView[] = server.listTools(filter);
  const sesTools: SessionToolView[] = session.listTools(undefined, filter);
  const handleTools: SessionToolView[] = handle.listTools(filter);
  const ovPatch: SessionOverridesPatch = { toolGroups: { 'mcp:gh': 'disabled' }, tools: { ping: 'inherit' } };
  const ovView: SessionOverridesView = await session.setOverrides(ovPatch, { scope: 'session' });
  const loaderOpts: SkillLoaderOptions = {
    roots: [],
    staticSkills: [skillDef],
    watch: { enabled: false, pollIntervalMs: 100, debounceMs: 50 } satisfies SkillWatchOptions,
    onReload: (ev: SkillReloadEvent) => { void ev.generation; },
  };
  const loader: SkillLoader = createSkillLoader(loaderOpts);
  const reloadRes: Promise<SkillReloadResult> = loader.reload();
  let _sink: SkillSurfaceSink | undefined;
  void reloadRes;
  void _sink;
  const groupUp: ToolGroupUpdate = { tools: [tool], kind: 'mcp', delivery: 'deferred', enabled: true };
  const upPatch: UpdateSurfacePatch = { toolGroups: { 'mcp:gh': groupUp } };
  const upResult: UpdateSurfaceResult = await server.updateSurface(upPatch);
  const toolsMode: SidebandToolsMode = 'disabled';
  const deliv: ToolDelivery = 'deferred';
  const owner: ToolOwner = 'registered';
  const status: SessionToolStatus = 'active';
  const scope: OverrideScope = 'memory';
  void LAYER7_NOTICE_NAMES;
  void SESSION_SCHEMA_VERSION;
  void intersectGroupPatterns;
  void isValidGroupPattern;
  void poolOpts;
  void convPool;
  void srvTools;
  void sesTools;
  void handleTools;
  void ovView;
  void upResult;
  void toolsMode;
  void deliv;
  void owner;
  void status;
  void scope;
  const interactions: InteractionChannel = session.interactions;
  const watchSrvOpts: WatchServerOptions = {
    maxQueueItems: DEFAULT_WATCH_QUEUE_ITEMS,
    maxQueueBytes: DEFAULT_WATCH_QUEUE_BYTES,
    coalesceDeltas: true,
  };
  const srvWatchField: AgentServerOptions['watch'] = watchSrvOpts;
  const watchEvtType: WatchEventType = WATCH_EVENT_TYPES[0];
  const watchOpts: WatchOptions = {
    conversationId: 'main',
    includeTypes: [watchEvtType, 'turn_completed'],
    maxQueueItems: MIN_WATCH_QUEUE_ITEMS,
    maxQueueBytes: MIN_WATCH_QUEUE_BYTES,
    coalesceDeltas: false,
  };
  const convWatchOpts: ConversationWatchOptions = {
    excludeTypes: ['delta'],
    maxQueueItems: MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    maxQueueBytes: MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    coalesceDeltas: true,
  };
  const _badConvWatchOpts: ConversationWatchOptions = {
    // @ts-expect-error ConversationWatchOptions omits conversationId
    conversationId: 'main',
  };
  const handleStream: WatchStream = handle.watch(convWatchOpts);
  void srvWatchField;
  void watchOpts;
  void _badConvWatchOpts;
  void handleStream;
  for await (const ev of session.watch()) {
    const typed: WatchEvent = ev;
    void typed;
    break;
  }
  void postRes;
  void probe;
  void compact;
  void interactions.listPending();
  const openOpts: OpenSessionOptions = {};
  const opened = await server.openSession(session.sessionId, openOpts);
  const mpOpts: MessagesPageOptions = { mode: 'latest', limit: 10, maxBytes: 4096 };
  const cmpOpts: ConversationMessagesPageOptions = { mode: 'before', index: 5, limit: 5 };
  const mp: MessagesPage = opened.messagesPage(mpOpts);
  const cmp: MessagesPage = handle.messagesPage(cmpOpts);
  const roleFilter: MessageRole[] = ['user', 'assistant', 'tool', 'event'];
  const msOpts: MessageSummariesOptions = { roles: roleFilter, cursor: 0, limit: 20, maxPreviewChars: 80 };
  const cmsOpts: ConversationMessageSummariesOptions = { roles: roleFilter, limit: 20 };
  const ms: MessageSummaryPage = opened.messageSummaries(msOpts);
  const cms: MessageSummaryPage = handle.messageSummaries(cmsOpts);
  const firstSummary: MessageSummary | undefined = ms.items[0];
  const tfOpts: ToolFactsByRefsOptions = { includeValues: false, includeArguments: true };
  const tfRes: ToolFactsByRefsResult = opened.toolFactsByRefs(['c1'], tfOpts);
  const hTfRes: ToolFactsByRefsResult = handle.toolFactsByRefs(['c1'], tfOpts);
  const summaries: SessionSummary[] = await server.listSessionSummaries();
  const sStatus: SessionSummaryStatus | undefined = summaries[0]?.status;
  const inspector: SessionInspector = await server.inspectSession(session.sessionId);
  const iv: InspectorSessionView = inspector.view();
  const iconvs: InspectorConversationSummary[] = inspector.conversations();
  const itfOpts: InspectorToolFactsOptions = { includeValues: false, includeArguments: true };
  const itvOpts: InspectorToolValueOptions = {};
  const metaOpts: UpdateMetadataOptions = { touchUpdatedAt: true };
  await opened.updateMetadata({ title: 'typed' }, metaOpts);
  const sBranches: BranchSummary[] = opened.branches();
  const iBranches: BranchSummary[] = inspector.branches();
  const tOpts: TurnsQueryOptions = { branchId: sBranches[0]?.branchId };
  const tfqOpts: ToolFactsQueryOptions = { branchId: sBranches[0]?.branchId, includeValues: false, includeArguments: true };
  const raOpts: ReadArtifactOptions = { branchId: sBranches[0]?.branchId, offset: 0, limit: 1024 };
  const asOpts: ArtifactSourceOptions = { branchId: sBranches[0]?.branchId };
  const sSrc: ArtifactSource | null = opened.artifactSource('0'.repeat(64), asOpts);
  const iSrc: ArtifactSource | null = inspector.artifactSource('0'.repeat(64), asOpts);
  const slice: ArtifactSlice = inspector.readArtifact('0'.repeat(64), raOpts);
  const aKind: ArtifactKind = slice.kind;
  const aSource: ArtifactSource = slice.source;
  const schedView: ToolScheduleView | undefined = tfRes.items[0]?.schedule;
  const purposeVal: RequestPurpose = 'probe';
  const usageStatus: WatchUsageAttemptStatus = 'succeeded';
  let _usageEv: UsageWatchEvent | undefined;
  let _retryEv: AttemptRetryWatchEvent | undefined;
  const retryOpts: ModelRetryOptions = {
    maxAttempts: DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
    initialDelayMs: DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
    maxDelayMs: DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
    retryOnMidStream: DEFAULT_MODEL_RETRY_ON_MID_STREAM,
  };
  let _normRetry: NormalizedModelRetryPolicy | undefined;
  const retryCode: RetryableModelCode = 'stream-idle-timeout';
  const transSrc: TransportSource = 'send-exception';
  const transDiag: TransportDiagnostic = { source: transSrc, elapsedMs: 10 };
  const upDiag: UpstreamDiagnostic = { type: 'api_error' };
  const invalidReason: InvalidStreamReason = 'invalid-delta';
  const errDetails: ModelErrorDetails = { transport: transDiag, upstream: upDiag, reason: invalidReason };
  const customProxy: CustomProxyConfig = { url: 'http://127.0.0.1:8080', noProxy: ['localhost'] };
  const proxyCfg: ProxyConfig = customProxy;
  const protoOpts: DefaultProtocolOptions = { proxy: proxyCfg };
  const proxiedProto = createDefaultProtocol(protoOpts);
  const anthAuth: ProviderAuth = { scheme: 'x-api-key', credentialRef: 'cred-anth' };
  const anthEndpoint: ProviderEndpoint = { url: 'https://router.invalid/v1/messages', headers: { 'x-route': 'anth' } };
  const multiModel: ProviderModel = {
    id: 'claude-msg',
    type: 'anthropic-messages',
    auth: anthAuth,
    endpoint: anthEndpoint,
    contextTokens: 200000,
    maxOutputTokens: 4096,
  };
  const multiProv: Provider = validateProvider({
    id: 'router',
    type: 'chat-completions',
    baseUrl: 'https://router.invalid/v1',
    auth: { scheme: 'bearer', credentialRef: 'cred-chat' },
    models: [multiModel],
  });
  const resolvedProv: Provider = resolveEffectiveProvider(multiProv, multiProv.models[0]!);
  const singleOutLimit: number = resolveSingleToolOutputLimit(200_000, {
    toolOutputContextRatio: DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    maxToolOutputBytes: MAX_TOOL_OUTPUT_BYTES,
  });
  const batchOutLimit: number = resolveToolOutputLimit(200_000, undefined, 4);
  void singleOutLimit;
  void batchOutLimit;
  void TOOL_OUTPUT_BYTES_PER_TOKEN;
  void MAX_TOOL_OUTPUT_CONTEXT_RATIO;
  void MIN_TOOL_OUTPUT_BYTES;
  void MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES;
  void DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES;
  void BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES;
  void MIN_BATCH_PER_CALL_OUTPUT_BYTES;
  void ERROR_CONTENT_MAX_BYTES;
  void resolvedProv;
  void MAX_MODEL_RETRY_ATTEMPTS;
  void MAX_MODEL_RETRY_INITIAL_DELAY_MS;
  void MAX_MODEL_RETRY_MAX_DELAY_MS;
  void RETRYABLE_MODEL_CODES;
  void TRANSPORT_SOURCES;
  void INVALID_STREAM_REASONS;
  void _retryEv;
  void retryOpts;
  void _normRetry;
  void retryCode;
  const errRaw: UpstreamRawError = { httpStatus: 502, requestId: 'req-1', body: '<html>502</html>', truncated: false };
  const errWithRaw = new ModelError('transport', true, 0, errDetails, errRaw);
  const rawRef: UpstreamRawError | undefined = errWithRaw.raw;
  const errPolicyFn: ResolveModelErrorPolicy = (ctx: ModelErrorContext): ModelErrorDecision => {
    const defDec: DefaultModelErrorDecision = ctx.defaultDecision;
    const snap: ModelErrorSnapshot = ctx.error;
    void defDec;
    void snap.raw?.httpStatus;
    return { action: 'default' };
  };
  const errPolicy: ModelErrorPolicy = errPolicyFn;
  const srvErrPolicyField: AgentServerOptions['modelErrorPolicy'] = errPolicy;
  const retryEventWideCode: string = _retryEv?.code ?? 'model-error';
  void DEFAULT_MODEL_ERROR_POLICY;
  void rawRef;
  void srvErrPolicyField;
  void retryEventWideCode;
  void errDetails;
  void proxiedProto;
  void MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES;
  void sSrc;
  void iSrc;
  void aSource;
  void schedView;
  void purposeVal;
  void usageStatus;
  void _usageEv;
  void opened.turns(tOpts);
  void inspector.turns(tOpts);
  void opened.toolFacts(tfqOpts);
  void opened.readArtifact('0'.repeat(64), raOpts);
  void inspector.toolFacts(itfOpts);
  void inspector.toolValue('c1', itvOpts);
  void iBranches;
  void aKind;
  inspector.close();
  void SessionInspector;
  void mp;
  void cmp;
  void cms;
  void firstSummary;
  void tfRes;
  void hTfRes;
  void sStatus;
  void iv;
  void iconvs;
}
`;

function run(cmd, args, cwd) {
  const res = spawnSync(cmd, args, { cwd, encoding: 'utf8', env: process.env });
  if (res.status !== 0) {
    throw new Error(`${cmd} ${args.join(' ')} failed (${res.status}):\n${res.stdout}\n${res.stderr}`);
  }
  return res.stdout;
}

function listTarEntries(tgzPath) {
  const raw = gunzipSync(readFileSync(tgzPath));
  const names = [];
  let offset = 0;
  while (offset + 512 <= raw.length) {
    const header = raw.subarray(offset, offset + 512);
    if (header.every(b => b === 0)) break;
    const name = header.subarray(0, 100).toString('utf8').replace(/\0.*$/, '');
    const sizeOctal = header.subarray(124, 136).toString('utf8').replace(/\0.*$/, '').trim();
    const size = parseInt(sizeOctal || '0', 8);
    if (name) names.push(name);
    offset += 512 + Math.ceil(size / 512) * 512;
  }
  return names;
}

function extractTypeScriptBlocks(markdown) {
  const blocks = [];
  const fenceRe = /```(?:ts|typescript)\r?\n([\s\S]*?)```/g;
  let match;
  while ((match = fenceRe.exec(markdown)) !== null) {
    blocks.push(match[1]);
  }
  return blocks;
}

const workDir = mkdtempSync(join(tmpdir(), 'solaris-pkg-check-'));
try {
  const packOut = run('npm', ['pack', '--pack-destination', workDir], packageDir).trim();
  const tgzName = packOut.split('\n').at(-1).trim();
  const tgzPath = join(workDir, tgzName);
  assert.ok(existsSync(tgzPath), `tarball not found: ${tgzPath}`);

  const entries = listTarEntries(tgzPath);
  for (const entry of entries) {
    if (entry.endsWith('/')) continue;
    for (const bad of FORBIDDEN_PREFIXES) {
      assert.ok(!entry.startsWith(bad), `forbidden file packed: ${entry}`);
    }
    const ok = ALLOWED_FILES.has(entry) || ALLOWED_PREFIXES.some(p => entry.startsWith(p));
    assert.ok(ok, `unexpected file packed: ${entry}`);
  }
  for (const promptAsset of REQUIRED_PROMPT_ASSETS) {
    assert.ok(entries.includes(promptAsset), `missing required prompt asset in tarball: ${promptAsset}`);
  }

  const consumerDir = join(workDir, 'consumer');
  const dataDir = join(workDir, 'data');
  mkdirSync(consumerDir, { recursive: true });
  mkdirSync(dataDir, { recursive: true });
  writeFileSync(
    join(consumerDir, 'package.json'),
    JSON.stringify({ name: 'solaris-consumer-check', version: '0.0.0', private: true, type: 'module' }),
  );
  writeFileSync(join(consumerDir, 'consumer.mjs'), CONSUMER_ESM);
  writeFileSync(join(consumerDir, 'consumer-types.ts'), CONSUMER_TS);
  writeFileSync(
    join(consumerDir, 'tsconfig.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2024',
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        strict: true,
        noEmit: true,
        skipLibCheck: true,
      },
      include: ['consumer-types.ts'],
    }),
  );

  run('npm', ['install', '--no-audit', '--no-fund', tgzPath], consumerDir);
  const esmOut = run(process.execPath, ['consumer.mjs', dataDir], consumerDir);
  assert.ok(esmOut.includes('CONSUMER_ESM_OK'), `unexpected consumer ESM output: ${esmOut}`);

  const tscBin = join(packageDir, 'node_modules', '.bin', 'tsc');
  run(tscBin, ['-p', join(consumerDir, 'tsconfig.json'), '--noEmit'], consumerDir);

  // Compile every TypeScript Quickstart block shipped inside the tarball's README.md & README.zh-CN.md
  // (plus root monorepo README.md & README.zh-CN.md when present) under `--strict`.
  const readmeFiles = [];
  const installedPkgRoot = join(consumerDir, 'node_modules', 'solaris-agent');
  const readmeTargets = [
    ['pkg-readme-en', join(installedPkgRoot, 'README.md'), true],
    ['pkg-readme-zh', join(installedPkgRoot, 'README.zh-CN.md'), true],
  ];
  const repoRoot = resolve(packageDir, '..');
  for (const [label, fileName] of [
    ['root-readme-en', 'README.md'],
    ['root-readme-zh', 'README.zh-CN.md'],
  ]) {
    const candidate = join(repoRoot, fileName);
    if (existsSync(candidate)) {
      readmeTargets.push([label, candidate, false]);
    }
  }
  for (const [label, filePath, required] of readmeTargets) {
    const md = readFileSync(filePath, 'utf8');
    const blocks = extractTypeScriptBlocks(md).filter(
      code => code.includes("'solaris-agent'") || code.includes('"solaris-agent"'),
    );
    if (required) {
      assert.ok(blocks.length >= 1, `expected at least one TypeScript Quickstart block importing 'solaris-agent' in ${filePath}`);
    }
    for (let i = 0; i < blocks.length; i += 1) {
      const outName = `${label}-${i + 1}.ts`;
      writeFileSync(join(consumerDir, outName), blocks[i]);
      readmeFiles.push(outName);
    }
  }
  writeFileSync(
    join(consumerDir, 'tsconfig.readme.json'),
    JSON.stringify({
      compilerOptions: {
        target: 'ES2024',
        module: 'NodeNext',
        moduleResolution: 'NodeNext',
        strict: true,
        noEmit: true,
        skipLibCheck: true,
        types: ['node'],
        typeRoots: [join(packageDir, 'node_modules', '@types')],
      },
      include: readmeFiles,
    }),
  );
  run(tscBin, ['-p', join(consumerDir, 'tsconfig.readme.json'), '--noEmit'], consumerDir);

  const indexDts = readFileSync(join(consumerDir, 'node_modules', 'solaris-agent', 'dist', 'src', 'index.d.ts'), 'utf8');
  for (const forbiddenExport of [
    'CreateConversationOptions',
    'getSessionJournalForInternal',
    'InternalSidebandOptions',
    'effectiveDefaultEffort',
    'invalidFallbacks',
    'PostEventOptions',
    'SessionPostEventOptions',
    'PostEventResult',
    'PostEventDelivery',
    'PostEventWakeMode',
    'MessagePage',
    'WatchHub',
    'SessionWatchObserver',
    'resolveWatchServerOptions',
    'resolveWatchOptions',
    'validateModelErrorPolicy',
    'evaluateModelErrorPolicy',
    'computeDefaultModelErrorDecision',
  ]) {
    assert.equal(new RegExp(`\\b${forbiddenExport}\\b`).test(indexDts), false, `index.d.ts MUST NOT export internal/legacy symbol: ${forbiddenExport}`);
  }

  console.log(`package-check passed (${entries.length} tarball entries, ${REQUIRED_PROMPT_ASSETS.length} prompt assets, ${readmeFiles.length} packaged README TS blocks, ESM + strict TS consumer verified)`);
} finally {
  rmSync(workDir, { recursive: true, force: true });
}
