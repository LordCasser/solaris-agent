/** v0.19.0 (Schema v7 architectural closure) comprehensive adversarial test suite:
 *  - Pillar 1: Schema v7, Index v6, native `role: 'event'` (12 closed kinds), `SidebandCommit.recordEvent`,
 *              `stagedEvents` idle invariant, persisted multimodal `tool_scheduling_results`,
 *              L2 wire projection & Anthropic `lastPureUserIdx` strict rule, `MessageSummary`/`recall_context`/`artifactSource`/`RESERVED_TOOL_NAMES`.
 *  - Pillar 2: Durable `delegation:<callRef>`, `conversation_spawn` optional prompt & single-batch atomic commit,
 *              8th tool `conversation_delegate` (`1 delegation = 1 dedicated Turn`, artifact handoff, validation & waitGraph cycles),
 *              `conversation_send` plural `artifactRefs`, Golden Interleaved Scenarios A/B/C/D,
 *              POSIX `SIGTTIN` (direct + transitive), POSIX `WUNTRACED` (selective delegation reclaim),
 *              QNX late-reply isolation, `ObserveItem.lastTurnId` + dedup/wakeup, OTP `DOWN`, and `recover()` all 4 delegation cases.
 *  - Pillar 3: `usage-statistics@0.4.0` null-tolerance & ASCII sort, `confirmedSessionTokensLowerBound`,
 *              `resume()` 5-state matrix, `directive()` `Joint Preflight` `quota_paused` gate,
 *              and all unified cross-language error codes / HTTP statuses / `effectUncertain`. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { cpSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  COLLABORATION_TOOL_NAMES,
  createAgentServer,
  defineTool,
  PERSISTENT_RUNTIME_EVENT_KINDS,
  RESERVED_TOOL_NAMES,
  RUNTIME_EVENT_KINDS,
  SESSION_SCHEMA_VERSION,
  ServiceError,
  TRANSIENT_RUNTIME_EVENT_KINDS,
  type ModelEvent,
  type ModelPayload,
  type Provider,
  type ProviderProtocol,
} from '../src/index.js';
import { wireAnthropicMessagesInput } from '../src/llm/anthropicMessages.js';
import { wireOpenaiResponsesInput } from '../src/llm/openaiResponses.js';
import { wireInput } from '../src/llm/protocol.js';
import { projectUsageView } from '../src/observation/usage.js';
import {
  conversationChange,
  loadActiveSubtreeCloseIntents,
  subtreeCloseChange,
  subtreeCloseKey,
  type ConversationRecord,
} from '../src/records/conversation.js';
import { loadDelegations } from '../src/records/delegation.js';
import { pointReady } from '../src/records/timeline.js';
import { decorateTimeline } from '../src/session/timeline.js';
import { INDEX_VERSION, VALIDATION_FAMILY } from '../src/storage/journalIndex.js';
import { DEFAULT_PROVIDER, makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const TINY_PNG_B64 = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=';

async function waitFor<T>(fn: () => T | undefined | null | false, timeoutMs = 4_000, label = 'condition'): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = fn();
    if (val) return val;
    await new Promise(r => setTimeout(r, 10));
  }
  throw new Error(`Timed out waiting for ${label} after ${timeoutMs}ms`);
}

// ============================================================================
// 1. Pillar 1 — Schema v7, Index v6, Native `role: 'event'`, `stagedEvents`, Multimodal Late Scheduling
// ============================================================================

test('v0.19.0 Pillar 1.1: Schema v7 / Index v6, closed 12-kind taxonomy, SidebandCommit.recordEvent whitelist, stagedEvents idle invariant, recall/summary/artifactSource & RESERVED_TOOL_NAMES', async t => {
  assert.equal(SESSION_SCHEMA_VERSION, 8);
  assert.equal(INDEX_VERSION, 8);
  assert.equal(VALIDATION_FAMILY, 'journal-dense-v8');
  assert.equal(RUNTIME_EVENT_KINDS.length, 12);
  assert.equal(PERSISTENT_RUNTIME_EVENT_KINDS.length, 9);
  assert.equal(TRANSIENT_RUNTIME_EVENT_KINDS.length, 3);
  assert.deepEqual(
    [...COLLABORATION_TOOL_NAMES],
    [
      'conversation_spawn',
      'conversation_configure',
      'conversation_cancel',
      'conversation_terminate',
      'conversation_observe',
      'conversation_ask',
      'conversation_delegate',
      'conversation_send',
    ],
  );
  for (const name of [
    'conversation_delegate',
    'delegation_assigned',
    'delegation_settled',
    'compacted_context_anchor',
    'tool_scheduling_results',
    'strict_mode_nudge',
    'task_board_settle_reminder',
    'completion_settle_feedback',
    'completion_gate_reminder',
    'completion_output_required',
  ]) {
    assert.ok(RESERVED_TOOL_NAMES.includes(name), `RESERVED_TOOL_NAMES must include ${name}`);
    assert.throws(
      () => defineTool({ name, description: 'Forbidden.', parameters: { type: 'object', properties: {} }, execute: () => ({}) }),
      (e: unknown) => e instanceof ServiceError && e.code === 'reserved-tool-name' && e.status === 400,
    );
  }

  const dataDir = tempDataDir(t, 'solaris-v019-p1-');
  const toolEntered = Promise.withResolvers<void>();
  const toolRelease = Promise.withResolvers<void>();
  const lateImgRelease = Promise.withResolvers<void>();

  const holdTool = defineTool({
    name: 'hold_work',
    description: 'Blocks until released.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      toolEntered.resolve();
      await toolRelease.promise;
      return { ok: true };
    },
  });

  const fastTick = defineTool({
    name: 'fast_tick',
    description: 'Immediate sibling.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  const lateImgTool = defineTool({
    name: 'late_img',
    description: 'Slow tool returning a PNG image.',
    parameters: { type: 'object', properties: {} },
    toModelParts: () => [
      { type: 'text', text: 'late-screenshot-ready' },
      { type: 'image', mediaType: 'image/png', data: TINY_PNG_B64 },
    ],
    execute: async () => {
      await lateImgRelease.promise;
      return { captured: true };
    },
  });

  let mainStep = 0;
  const protocol = new MockProtocol(async req => {
    if (req.payload.toolChoice === 'none' || req.payload.tools === undefined) {
      return { text: 'sideband-ok', stop: 'stop' };
    }
    const last = req.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content === 'run-hold') {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'h1', name: 'hold_work', arguments: '{}' }] };
    }
    if (last.role === 'user' && last.content === 'run-late-img') {
      mainStep = 1;
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'f1', name: 'fast_tick', arguments: '{}' },
          { id: 'li1', name: 'late_img', arguments: '{}' },
        ],
      };
    }
    if (mainStep === 1) {
      mainStep = 2;
      lateImgRelease.resolve();
      return { text: 'wait-for-late-img', stop: 'stop' };
    }
    return { text: 'done-ok', stop: 'stop' };
  });

  const multiModalProvider: Provider = {
    ...DEFAULT_PROVIDER,
    models: [{
      id: 'fast',
      contextTokens: 64_000,
      maxOutputTokens: 4096,
      reasoningEfforts: ['low', 'medium', 'high'],
      inputModalities: ['text', 'image'],
    }],
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [
      makeProfile({
        id: 'main',
        models: { default: 'prov/fast', allowed: ['prov/fast'], defaultEffort: 'low' },
        tools: ['hold_work', 'fast_tick', 'late_img'],
        toolScheduling: { maxConcurrentTools: 2 },
      }),
    ],
    providers: [multiModalProvider],
    registeredTools: [holdTool, fastTick, lateImgTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'p1-sess', profileId: 'main' });
  const main = session.conversations.foreground();

  // 1) SidebandCommit.recordEvent whitelist: rejects unknown & all 3 transient kinds with 400 invalid-input!
  for (const badEvent of ['unknown_event', 'compacted_context_anchor', 'task_board_notice', 'tool_changes_notice']) {
    await assert.rejects(
      () => main.sideband({
        kind: 'custom',
        directivePrompt: 'bad-event',
        onComplete: (_out, commit) => {
          commit.recordEvent({ event: badEvent as never, content: 'x' });
        },
      }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-input' && e.status === 400,
    );
  }

  // 2) Global invariant `lifecycle === 'idle' => stagedEvents.length === 0`:
  //    a) Calling `recordEvent` on `idle` materializes directly to main history!
  await main.sideband({
    kind: 'custom',
    directivePrompt: 'idle-consult',
    onComplete: (_out, commit) => {
      commit.recordEvent({
        event: 'conversation_consulted',
        content: JSON.stringify({ fromConversationId: 'peer', question: 'q?', answer: 'a!' }),
      });
    },
  });
  assert.equal(main.record().lifecycle, 'idle');
  assert.equal(main.record().stagedEvents.length, 0);
  const idleConsultMsg = main.rawMessages().find(m => m.role === 'event' && m.event === 'conversation_consulted');
  assert.ok(idleConsultMsg !== undefined);
  assert.equal('synthetic' in (idleConsultMsg as unknown as Record<string, unknown>), false);
  assert.equal('callId' in (idleConsultMsg as unknown as Record<string, unknown>), false);
  assert.equal('toolCalls' in (idleConsultMsg as unknown as Record<string, unknown>), false);

  //    b) Calling `recordEvent` on `active` stages into `stagedEvents`, then materializes & empties on turn completion!
  await main.submit('run-hold');
  await toolEntered.promise;
  await main.sideband({
    kind: 'custom',
    directivePrompt: 'active-consult',
    onComplete: (_out, commit) => {
      commit.recordEvent({
        event: 'conversation_consulted',
        content: JSON.stringify({ fromConversationId: 'peer2', question: 'q2?', answer: 'a2!' }),
      });
    },
  });
  assert.equal(main.record().stagedEvents.length, 1, 'active conversation stages event in stagedEvents');
  toolRelease.resolve();
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'idle');
  assert.equal(main.record().stagedEvents.length, 0, 'idle conversation MUST have empty stagedEvents');
  assert.equal(main.rawMessages().filter(m => m.role === 'event' && m.event === 'conversation_consulted').length, 2);

  // 3) Persisted multimodal late `tool_scheduling_results` (zero dynamic role=system/role=user) + MessageSummary!
  await main.submit('run-late-img');
  await session.whenIdle();
  const lateEvMsg = main.rawMessages().find(m => m.role === 'event' && m.event === 'tool_scheduling_results');
  assert.ok(lateEvMsg !== undefined, 'late tool result must persist as native role=event tool_scheduling_results');
  assert.ok(lateEvMsg.parts?.some(p => p.type === 'image'), 'persisted tool_scheduling_results must retain multimodal image part');
  assert.equal(main.rawMessages().filter(m => m.role === 'user').length, 2, 'only the 2 genuine human prompts have role=user');

  // MessageSummary: `event` present, no `synthetic`, ISO `createdAt` on `role: 'event'`!
  const summaryPage = main.messageSummaries({ roles: ['event'], limit: 20 });
  assert.ok(summaryPage.items.length >= 3);
  for (const item of summaryPage.items) {
    assert.equal(item.role, 'event');
    assert.ok(typeof item.event === 'string' && item.event.length > 0);
    assert.ok(typeof item.createdAt === 'string' && item.createdAt.length > 0);
    assert.equal('synthetic' in (item as unknown as Record<string, unknown>), false);
  }

  // Warm vs cold reopen parity after wiping `index/`
  const warmSummaries = main.messageSummaries({ limit: 50 }).items;
  await session.close();
  const v6Dir = join(dataDir, 'sessions', 'legacy-v6-vol');
  mkdirSync(v6Dir, { recursive: true });
  writeFileSync(
    join(v6Dir, 'journal.jsonl'),
    JSON.stringify({
      version: 1,
      seq: 1,
      changes: [{
        id: 'session:meta',
        value: {
          sessionId: 'legacy-v6-vol',
          schemaVersion: 6,
          rootConversationId: 'main',
          foregroundConversationId: 'main',
          createdAt: new Date().toISOString(),
        },
      }],
    }) + '\n',
  );
  const checkV6 = (e: unknown): boolean =>
    e instanceof ServiceError
    && e.code === 'session-schema-unsupported'
    && e.status === 409
    && e.details?.found === 6
    && e.details?.supported === 8;
  await assert.rejects(() => server.openSession('legacy-v6-vol'), checkV6);
  await assert.rejects(() => server.forkSession('legacy-v6-vol'), checkV6);
  await assert.rejects(() => server.inspectSession('legacy-v6-vol'), checkV6);
  await assert.rejects(() => server.deleteSession('legacy-v6-vol'), checkV6);
  const listSum = await server.listSessionSummaries();
  assert.equal(listSum.find(s => s.sessionId === 'legacy-v6-vol')?.status, 'unsupported_schema');

  rmSync(join(dataDir, 'sessions', 'p1-sess', 'index'), { recursive: true, force: true });
  const cold = await server.openSession('p1-sess');
  assert.equal(getSessionJournalForInternal(cold).getReadStats().warmIndexUsed, false);
  assert.deepEqual(cold.conversations.foreground().messageSummaries({ limit: 50 }).items, warmSummaries);
  await cold.close();
});

test('v0.19.0 Pillar 1.3: Anthropic lastPureUserIdx strict rule (merged route_handoff after tool_result omits thinking; standalone event refreshes lastPureUserIdx)', () => {
  // Case A: `route_handoff` immediately after `role: 'tool'` following an unsigned foreign assistant -> merged into tool_result user -> MUST NOT refresh lastPureUserIdx -> thinking OMITTED!
  const mergedPayload: ModelPayload = {
    model: 'claude-opus-4-6',
    maxOutputTokens: 4096,
    effort: 'high',
    messages: [
      { role: 'user', content: 'Run tool on old model' },
      {
        role: 'assistant',
        model: 'openai/gpt-5',
        content: '',
        blocks: [{ type: 'reasoning', text: 'foreign thought' }],
        toolCalls: [{ id: 'tc_1', name: 'lookup', arguments: '{}' }],
      },
      { role: 'tool', callId: 'tc_1', name: 'lookup', content: '{"ok":true}' },
      { role: 'event', event: 'route_handoff', content: 'Model route changed.' },
    ],
  };
  const anthMerged = wireAnthropicMessagesInput(mergedPayload, undefined, 'anthropic/claude-opus-4-6') as {
    messages: Array<{ role: string; content: Array<Record<string, unknown>> }>;
    thinking?: unknown;
  };
  assert.equal(anthMerged.thinking, undefined, 'route_handoff merged onto tool_result user MUST NOT refresh lastPureUserIdx');
  const tailMerged = anthMerged.messages.at(-1)!;
  assert.equal(tailMerged.role, 'user');
  assert.equal(tailMerged.content[0]!.type, 'tool_result');
  assert.ok(String(tailMerged.content[1]!.text).includes('<runtime_event name="route_handoff">'));

  // Case B: Standalone `role: 'event'` (`delegation_settled`) AFTER an unsigned plain-text assistant -> pure user (no tool_result) -> DOES refresh lastPureUserIdx -> thinking ENABLED!
  const standalonePayload: ModelPayload = {
    model: 'claude-opus-4-6',
    maxOutputTokens: 4096,
    effort: 'high',
    messages: [
      { role: 'user', content: 'Start' },
      { role: 'assistant', model: 'openai/gpt-5', content: 'Unsigned reply from prior model' },
      { role: 'event', event: 'delegation_settled', content: '{"delegationRef":"d1","status":"completed"}' },
    ],
  };
  const anthStandalone = wireAnthropicMessagesInput(standalonePayload, undefined, 'anthropic/claude-opus-4-6') as {
    messages: Array<{ role: string; content: Array<Record<string, unknown>> }>;
    thinking?: unknown;
  };
  assert.ok(anthStandalone.thinking !== undefined, 'standalone pure-user runtime event MUST refresh lastPureUserIdx so thinking stays enabled');

  // Verify chat-completions & openai-responses project the same event cleanly with zero synthetic tool_calls
  const chatWire = wireInput(standalonePayload);
  assert.ok(chatWire.messages.some(m => m.role === 'user' && String(m.content).includes('<runtime_event name="delegation_settled">')));
  const respWire = wireOpenaiResponsesInput(standalonePayload, 'openai/o3') as {
    input: Array<{ role?: string; content?: Array<{ type?: string; text?: string }> }>;
  };
  assert.ok(
    respWire.input.some(
      item => item.role === 'user' && (item.content ?? []).some(p => (p.text ?? '').includes('<runtime_event name="delegation_settled">')),
    ),
  );
});

// ============================================================================
// 2. Pillar 2 — Golden Interleaved Acceptance Scenarios A, B, C, D & Recovery
// ============================================================================

test('v0.19.0 Pillar 2 Golden Scenario A: spawn(no prompt) creates idle child; spawn(prompt) decouples CompletionGate from child host Turn T_host with zero false deadlock', async t => {
  const dataDir = tempDataDir(t, 'solaris-v019-scen-a-');
  const tHostRunning = Promise.withResolvers<void>();
  const releaseTHost = Promise.withResolvers<void>();
  let childObserveSawNoDeadlock = false;
  let parentTurn1SawDelegationSettled = false;

  const hostHoldTool = defineTool({
    name: 'host_hold',
    description: 'Holds T_host active.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      tHostRunning.resolve();
      await releaseTHost.promise;
      return { held: true };
    },
  });

  let childStep = 0;
  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const msgs = req.payload.messages;
    const last = msgs.at(-1)!;

    if (sys.includes('CHILD_ROLE')) {
      childStep += 1;
      if (last.role === 'user' && last.content === 'do delegated R') {
        return { text: 'R-finished-cleanly', stop: 'stop' };
      }
      if (last.role === 'user' && last.content === 'independent T_host') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            { id: 'c_obs_p', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['main'], wait: true, timeoutMs: 200 }) },
            { id: 'c_hold', name: 'host_hold', arguments: '{}' },
          ],
        };
      }
      const obsTool = msgs.find(m => m.role === 'tool' && m.callId === 'c_obs_p');
      if (obsTool !== undefined && !obsTool.content.includes('deadlock-detected')) {
        childObserveSawNoDeadlock = true;
      }
      return { text: 'T_host-done', stop: 'stop' };
    }

    // PARENT_ROLE
    if (last.role === 'user' && last.content === 'spawn-idle-and-active') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          // Blank prompt must fail 400 invalid-arguments
          { id: 'sp_blank', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'bad-blank', profileId: 'child', prompt: '   ' }) },
          // Omitted prompt creates idle child with zero turn / zero delegation
          { id: 'sp_idle', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'idle-child', profileId: 'child' }) },
          // Non-blank prompt creates active child + atomic delegation:<callRef>
          { id: 'sp_active', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'worker-c', profileId: 'child', prompt: 'do delegated R' }) },
        ],
      };
    }
    if (last.role === 'event' && last.event === 'delegation_settled') {
      parentTurn1SawDelegationSettled = last.content.includes('R-finished-cleanly');
      return { text: 'parent-turn1-integrated-R', stop: 'stop' };
    }
    if (last.role === 'user' && last.content === 'parent turn 2 while T_host runs') {
      return { text: 'parent-turn2-unblocked', stop: 'stop' };
    }
    return { text: 'parent-candidate-before-R', stop: 'stop' };
  });

  const parentProfile = makeProfile({
    id: 'parent',
    instructions: 'PARENT_ROLE',
    tools: ['host_hold'],
    delegation: { allowedProfiles: ['child'], maxDepth: 2, maxOpenChildren: 3, allowCommunication: true },
  });
  const childProfile = makeProfile({
    id: 'child',
    instructions: 'CHILD_ROLE',
    retention: 'persistent',
    tools: ['host_hold'],
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [parentProfile, childProfile],
    registeredTools: [hostHoldTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'parent' });
  const main = session.conversations.foreground();

  // Trigger Turn 1; as soon as `worker-c` finishes Turn 1 (`R`), immediately start independent `T_host` on `worker-c`!
  await main.submit('spawn-idle-and-active');
  const workerC = await waitFor(() => session.conversations.get('worker-c'));
  await waitFor(() => workerC.turns().length >= 1 && workerC.turns()[0]!.status === 'completed', 4_000, 'worker-c R completion');
  await workerC.submit('independent T_host');
  await tHostRunning.promise;

  // Even while `worker-c` is actively running `T_host`, `main` Turn 1 settles cleanly via `delegation_settled`!
  await waitFor(() => main.turns().length === 1 && main.turns()[0]!.status === 'completed', 4_000, 'parent Turn 1 settlement');
  assert.equal(parentTurn1SawDelegationSettled, true);
  const mainT1 = main.turns()[0]!;
  assert.equal(mainT1.status, 'completed');
  if (mainT1.status === 'completed') assert.equal(mainT1.output, 'parent-turn1-integrated-R');

  // Verify `sp_blank` failed with invalid-arguments and `idle-child` has 0 turns and 0 delegations!
  const blankFact = session.toolFacts('main').find(f => f.callId === 'sp_blank');
  assert.equal(blankFact?.status, 'failed');
  assert.equal(blankFact?.error?.code, 'invalid-arguments');
  const idleChild = session.conversations.get('idle-child')!;
  assert.equal(idleChild.record().lifecycle, 'idle');
  assert.equal(idleChild.turns().length, 0);
  const delegations = loadDelegations(getSessionJournalForInternal(session).records);
  assert.equal(delegations.length, 1);
  assert.equal(delegations[0]!.targetConversationId, 'worker-c');
  assert.equal(delegations[0]!.status, 'completed');
  assert.equal(delegations[0]!.deliveredToDelegator, true);

  // `main` Turn 2 completes IMMEDIATELY even while `worker-c` is STILL running `T_host`!
  await main.submit('parent turn 2 while T_host runs');
  await waitFor(() => main.turns().length === 2 && main.turns()[1]!.status === 'completed', 4_000, 'parent Turn 2 unblocked');
  const mainT2 = main.turns()[1]!;
  assert.equal(mainT2.status, 'completed');
  if (mainT2.status === 'completed') assert.equal(mainT2.output, 'parent-turn2-unblocked');

  // Release `T_host` and verify child's `conversation_observe(main, wait=true)` had ZERO false deadlock!
  releaseTHost.resolve();
  await session.whenIdle();
  assert.equal(childObserveSawNoDeadlock, true, 'child observing parent after R settled MUST NOT hit false deadlock-detected');
  await session.close();
});

test('v0.19.0 Pillar 2 Golden Scenario B: conversation_delegate (1 delegation = 1 dedicated Turn), artifact handoff to zero-tool specialist, validation errors, deadlock graph & conversation_send plural artifactRefs', async t => {
  const dataDir = tempDataDir(t, 'solaris-v019-scen-b-');
  const eTurn1Entered = Promise.withResolvers<void>();
  const eTurn1Release = Promise.withResolvers<void>();
  const eTurnAssignedPayloads: string[] = [];
  let eReadArtifactContent = '';
  let childAskParentSucceeded = false;

  const produceBig = defineTool({
    name: 'produce_big',
    description: 'Produces >30KiB evidence artifact.',
    parameters: { type: 'object', properties: { tag: { type: 'string' } } },
    execute: args => ({ tag: (args as { tag?: string }).tag ?? 'X', body: 'SECRET_ARTIFACT_' + 'Z'.repeat(30_000) }),
  });

  const holdSpecTool = defineTool({
    name: 'spec_hold',
    description: 'Holds specialist Turn 1.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      eTurn1Entered.resolve();
      await eTurn1Release.promise;
      return { ok: true };
    },
  });

  let sharedArtifactRef = '';
  const protocol = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const msgs = req.payload.messages;
    const last = msgs.at(-1)!;

    if (sys.includes('CONSULT_RESPONSE') || req.payload.toolChoice === 'none') {
      return { text: 'parent-read-only-answer', stop: 'stop' };
    }

    if (sys.includes('SPEC_ZERO_TOOLS')) {
      const assigned = msgs.filter(m => m.role === 'event' && m.event === 'delegation_assigned');
      const latestAssigned = assigned.at(-1);
      if (latestAssigned !== undefined && !eTurnAssignedPayloads.includes(latestAssigned.content)) {
        eTurnAssignedPayloads.push(latestAssigned.content);
      }
      // Verify read_artifact was auto-mounted on zero-domain-tool specialist because delegation transferred artifactRefs!
      if (latestAssigned?.content.includes('artifactRefs') && !msgs.some(m => m.role === 'tool' && m.callId === 'ra_del')) {
        const parsed = JSON.parse(latestAssigned.content) as { artifactRefs?: string[] };
        assert.ok((req.payload.tools ?? []).some(t => t.name === 'read_artifact'), 'read_artifact must auto-mount via delegation artifactRefs');
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'ra_del', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: parsed.artifactRefs![0]!, offset: 0, limit: 2048 }) }],
        };
      }
      const raTool = msgs.find(m => m.role === 'tool' && m.callId === 'ra_del');
      if (raTool !== undefined) {
        eReadArtifactContent = raTool.content;
      }
      if (latestAssigned?.content.includes('task-from-A') && !msgs.some(m => m.role === 'tool' && m.callId === 'sh1')) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'sh1', name: 'spec_hold', arguments: '{}' }] };
      }
      return { text: latestAssigned?.content.includes('task-from-A') ? 'done-for-A' : 'done-for-B', stop: 'stop' };
    }

    if (sys.includes('CYCLE_WORKER')) {
      if (last.role === 'event' && last.event === 'delegation_assigned') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [
            // Delegation back to delegator -> 409 deadlock-detected!
            { id: 'cyc_del', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'main', prompt: 'reverse cycle' }) },
            // observe(wait=true) on delegator -> 409 deadlock-detected!
            { id: 'cyc_obs', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['main'], wait: true, timeoutMs: 200 }) },
            // conversation_ask to delegator -> SUCCEEDS (explicit-only graph)!
            { id: 'ok_ask', name: 'conversation_ask', arguments: JSON.stringify({ targetId: 'main', question: 'status?' }) },
          ],
        };
      }
      const askTool = msgs.find(m => m.role === 'tool' && m.callId === 'ok_ask');
      childAskParentSucceeded = askTool !== undefined && askTool.content.includes('parent-read-only-answer');
      return { text: 'cycle-checks-complete', stop: 'stop' };
    }

    if (sys.includes('DELEGATOR_A')) {
      if (last.role === 'user' && last.content === 'produce-and-delegate-A') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'mk_a', name: 'produce_big', arguments: '{"tag":"A_ART"}' }] };
      }
      if (last.role === 'tool' && last.callId === 'mk_a') {
        const refMatch = /"artifactRef":"([0-9a-f]{64}|p1\.[0-9a-f]{64})"/.exec(last.content) ?? /artifact:([0-9a-f]{64})/.exec(last.content);
        sharedArtifactRef = refMatch![1]!;
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{
            id: 'del_a',
            name: 'conversation_delegate',
            arguments: JSON.stringify({ targetId: 'spec-e', prompt: 'task-from-A', artifactRefs: [sharedArtifactRef] }),
          }],
        };
      }
      if (last.role === 'event' && last.event === 'delegation_settled') {
        return { text: `A-got:${last.content}`, stop: 'stop' };
      }
      return { text: 'A-wait-settle', stop: 'stop' };
    }

    if (sys.includes('DELEGATOR_B')) {
      if (last.role === 'user' && last.content === 'delegate-B') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{
            id: 'del_b',
            name: 'conversation_delegate',
            arguments: JSON.stringify({ targetId: 'spec-e', prompt: 'task-from-B' }),
          }],
        };
      }
      if (last.role === 'event' && last.event === 'delegation_settled') {
        return { text: `B-got:${last.content}`, stop: 'stop' };
      }
      return { text: 'B-wait-settle', stop: 'stop' };
    }

    // MAIN_ROLE (validation & cycle checks)
    if (last.role === 'user' && last.content === 'run-validations') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'v_self', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'main', prompt: 'self' }) },
          { id: 'v_404', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'missing', prompt: '404' }) },
          { id: 'v_closed', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'closed-t', prompt: 'closed' }) },
          { id: 'v_paused', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'paused-t', prompt: 'paused' }) },
          { id: 'v_old_send', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'spec-e', content: 'hi', artifactRef: 'a'.repeat(64) }) },
          { id: 'v_cycle', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'cyc-w', prompt: 'check cycles' }) },
        ],
      };
    }
    if (last.role === 'event' && last.event === 'delegation_settled') {
      return { text: 'main-validations-done', stop: 'stop' };
    }
    return { text: 'main-candidate', stop: 'stop' };
  });

  const mainProf = makeProfile({
    id: 'main',
    instructions: 'MAIN_ROLE',
    tools: ['produce_big', 'spec_hold'],
    delegation: { allowedProfiles: ['delegA', 'delegB', 'specE', 'cycW'], maxDepth: 2, maxOpenChildren: 8, allowCommunication: true },
  });
  const delegAProf = makeProfile({
    id: 'delegA',
    instructions: 'DELEGATOR_A',
    tools: ['produce_big'],
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });
  const delegBProf = makeProfile({
    id: 'delegB',
    instructions: 'DELEGATOR_B',
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });
  const specEProf = makeProfile({
    id: 'specE',
    instructions: 'SPEC_ZERO_TOOLS',
    tools: ['spec_hold'],
    retention: 'persistent',
  });
  const cycWProf = makeProfile({
    id: 'cycW',
    instructions: 'CYCLE_WORKER',
    retention: 'persistent',
    delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true },
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [mainProf, delegAProf, delegBProf, specEProf, cycWProf],
    registeredTools: [produceBig, holdSpecTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const convA = await session.conversations.create({ conversationId: 'conv-a', parentId: 'main', profileId: 'delegA' });
  const convB = await session.conversations.create({ conversationId: 'conv-b', parentId: 'main', profileId: 'delegB' });
  const specE = await session.conversations.create({ conversationId: 'spec-e', parentId: 'main', profileId: 'specE' });
  const cycW = await session.conversations.create({ conversationId: 'cyc-w', parentId: 'main', profileId: 'cycW' });
  const closedT = await session.conversations.create({ conversationId: 'closed-t', parentId: 'main', profileId: 'specE' });
  const pausedT = await session.conversations.create({ conversationId: 'paused-t', parentId: 'main', profileId: 'specE' });
  await closedT.terminate();
  await pausedT.interrupt([]);
  assert.equal(pausedT.record().lifecycle, 'paused');

  // 1) A delegates with artifactRefs -> E enters dedicated Turn 1 and holds; B delegates while E is busy -> queued!
  await convA.submit('produce-and-delegate-A');
  await eTurn1Entered.promise;
  await convB.submit('delegate-B');
  await waitFor(() => loadDelegations(getSessionJournalForInternal(session).records).some(d => d.delegatorConversationId === 'conv-b' && d.status === 'queued'));

  // Release E Turn 1 -> E runs 2 strictly separate Turns (`1 delegation = 1 dedicated Turn`) and settles A and B separately!
  eTurn1Release.resolve();
  await session.whenIdle();

  assert.equal(specE.turns().length, 2, 'E MUST execute 2 strictly separate dedicated Turns (no batch mixing)');
  assert.equal(eTurnAssignedPayloads.length, 2);
  assert.ok(eReadArtifactContent.includes('SECRET_ARTIFACT_'), 'specialist MUST read transferred artifactRef via auto-mounted read_artifact');
  const aTurn = convA.turns()[0]!;
  const bTurn = convB.turns()[0]!;
  const aOut = aTurn.status === 'completed' ? String(aTurn.output) : '';
  const bOut = bTurn.status === 'completed' ? String(bTurn.output) : '';
  assert.ok(aOut.includes('done-for-A') && !aOut.includes('done-for-B'));
  assert.ok(bOut.includes('done-for-B') && !bOut.includes('done-for-A'));

  // 2) Validation & deadlock matrix on main + cycle worker
  await session.conversations.foreground().submit('run-validations');
  await session.whenIdle();

  const mainFacts = new Map(session.toolFacts('main').map(f => [f.callId, f]));
  assert.equal(mainFacts.get('v_self')?.error?.code, 'self-target-forbidden');
  assert.equal(mainFacts.get('v_404')?.error?.code, 'conversation-not-found');
  assert.equal(mainFacts.get('v_closed')?.error?.code, 'target-closed');
  assert.equal(mainFacts.get('v_paused')?.error?.code, 'target-paused');
  assert.equal(mainFacts.get('v_old_send')?.error?.code, 'invalid-arguments');

  const cycFacts = new Map(session.toolFacts('cyc-w').map(f => [f.callId, f]));
  assert.equal(cycFacts.get('cyc_del')?.error?.code, 'deadlock-detected');
  assert.equal(cycFacts.get('cyc_obs')?.error?.code, 'deadlock-detected');
  assert.equal(childAskParentSucceeded, true, 'read-only conversation_ask from delegatee to delegator MUST NOT deadlock');
  assert.equal(cycW.turns().length, 1);

  await session.close();
});

test('v0.19.0 Pillar 2 Golden Scenario C: POSIX SIGTTIN (direct + transitive HITL clock freeze) & POSIX WUNTRACED (selective delegation reclaim preserving host followUp)', async t => {
  const dataDir = tempDataDir(t, 'solaris-v019-scen-c-');

  // --- Part 1: Transitive SIGTTIN (`P (turnDurationMs=1200ms) -> C -> G (ask_user held 1600ms)`) ---
  const protoHitl = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;

    if (sys.includes('GRANDCHILD_G')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'g_ask', name: 'ask_user', arguments: '{"question":"approve G?"}' }] };
      }
      return { text: 'G-approved', stop: 'stop' };
    }
    if (sys.includes('MIDDLE_C')) {
      if (last.role === 'user') {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'c_sp_g', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'g-leaf', profileId: 'gProf', prompt: 'ask human' }) }],
        };
      }
      if (last.role === 'event' && last.event === 'delegation_settled') {
        return { text: 'C-finished-after-G', stop: 'stop' };
      }
      return { text: 'C-waiting-G', stop: 'stop' };
    }
    // ROOT_P
    if (last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'p_sp_c', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'c-mid', profileId: 'cProf', prompt: 'run G' }) }],
      };
    }
    if (last.role === 'event' && last.event === 'delegation_settled') {
      return { text: 'P-survived-transitive-SIGTTIN', stop: 'stop' };
    }
    return { text: 'P-waiting-C', stop: 'stop' };
  });

  const srv1 = await makeTestServer(join(dataDir, 'sigttin'), protoHitl, {
    profiles: [
      makeProfile({
        id: 'pProf',
        instructions: 'ROOT_P',
        delegation: { allowedProfiles: ['cProf'], maxDepth: 3, maxOpenChildren: 2, allowCommunication: true },
        limits: { turnDurationMs: 1_200 },
      }),
      makeProfile({
        id: 'cProf',
        instructions: 'MIDDLE_C',
        delegation: { allowedProfiles: ['gProf'], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true },
        limits: { turnDurationMs: 1_200 },
      }),
      makeProfile({
        id: 'gProf',
        instructions: 'GRANDCHILD_G',
        humanInteraction: { allowAskUser: true, askTimeoutMs: 5_000 },
      }),
    ],
  });
  t.after(() => srv1.close());

  const s1 = await srv1.createSession({ profileId: 'pProf' });
  const tStart = Date.now();
  await s1.submit('start transitive chain');
  const gAsk = await waitFor(() => s1.interactions.listPending({ conversationId: 'g-leaf', kind: 'ask_user' })[0]);
  // Hold 1600ms (> 1200ms turnDurationMs on BOTH C and P!) while G is awaiting HITL -> BOTH C and P freeze clocks transitively!
  await new Promise(r => setTimeout(r, 1_600));
  await s1.interactions.resolve(gAsk.interactionId, { answer: 'yes-go' });
  await s1.whenIdle();
  assert.ok(Date.now() - tStart >= 1_600, 'total wall time exceeded turnDurationMs (1200ms)');

  const pTurn = s1.turns('main')[0]!;
  const cTurn = s1.turns('c-mid')[0]!;
  assert.equal(cTurn.status, 'completed', `C MUST NOT timeout while blocked on G ask_user (got ${JSON.stringify(cTurn)})`);
  assert.equal(pTurn.status, 'completed', `P MUST NOT timeout while transitively blocked on G ask_user (got ${JSON.stringify(pTurn)}, cTurn=${JSON.stringify(cTurn)}, gTurn=${JSON.stringify(s1.turns('g-leaf')[0])})`);
  if (pTurn.status === 'completed') {
    assert.equal(pTurn.output, 'P-survived-transitive-SIGTTIN');
  }
  await s1.close();

  // --- Part 2: POSIX WUNTRACED pause with selective delegation queue reclaim (preserving normal host followUp!) ---
  const targetToolEntered = Promise.withResolvers<void>();
  const targetToolRelease = Promise.withResolvers<void>();
  let hostFollowUpRan = false;
  let delegator1SettledEvents = 0;

  const slowW = defineTool({
    name: 'slow_w',
    description: 'Slow tool.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      targetToolEntered.resolve();
      await targetToolRelease.promise;
      return { ok: true };
    },
  });

  const protoW = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('TARGET_T')) {
      if (last.role === 'event' && last.event === 'delegation_assigned') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'sw_t', name: 'slow_w', arguments: '{}' }] };
      }
      if (last.role === 'user' && last.content === 'host-keep-me') {
        hostFollowUpRan = true;
        return { text: 'host-followup-executed', stop: 'stop' };
      }
      return { text: 'target-turn-finished', stop: 'stop' };
    }
    if (sys.includes('DEL_P1')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'd1', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'target-t', prompt: 'work-1' }) }] };
      }
      if (last.role === 'event' && last.event === 'delegation_settled') {
        delegator1SettledEvents += 1;
        return { text: `P1-saw-pause:${last.content}`, stop: 'stop' };
      }
      return { text: 'P1-wait', stop: 'stop' };
    }
    if (sys.includes('DEL_P2')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'd2', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'target-t', prompt: 'work-2' }) }] };
      }
      if (last.role === 'event' && last.event === 'delegation_settled') {
        return { text: `P2-saw-pause:${last.content}`, stop: 'stop' };
      }
      return { text: 'P2-wait', stop: 'stop' };
    }
    return { text: 'root-ok', stop: 'stop' };
  });

  const srv2 = await makeTestServer(join(dataDir, 'wuntraced'), protoW, {
    profiles: [
      makeProfile({ id: 'root', instructions: 'ROOT', tools: ['slow_w'], delegation: { allowedProfiles: ['p1', 'p2', 'tgt'], maxDepth: 2, maxOpenChildren: 5, allowCommunication: true } }),
      makeProfile({ id: 'p1', instructions: 'DEL_P1', delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true } }),
      makeProfile({ id: 'p2', instructions: 'DEL_P2', delegation: { allowedProfiles: [], maxDepth: 0, maxOpenChildren: 0, allowCommunication: true } }),
      makeProfile({ id: 'tgt', instructions: 'TARGET_T', retention: 'persistent', tools: ['slow_w'] }),
    ],
    registeredTools: [slowW],
  });
  t.after(() => srv2.close());

  const s2 = await srv2.createSession({ profileId: 'root' });
  const p1 = await s2.conversations.create({ conversationId: 'p1', parentId: 'main', profileId: 'p1' });
  const p2 = await s2.conversations.create({ conversationId: 'p2', parentId: 'main', profileId: 'p2' });
  const tgt = await s2.conversations.create({ conversationId: 'target-t', parentId: 'main', profileId: 'tgt' });

  await p1.submit('delegate 1');
  await targetToolEntered.promise;
  // Queue BOTH a second delegation (from P2) AND a normal host followUp on target-t!
  await p2.submit('delegate 2');
  await waitFor(() => loadDelegations(getSessionJournalForInternal(s2).records).some(d => d.delegatorConversationId === 'p2' && d.status === 'queued'));
  await tgt.submit('host-keep-me');

  // Pause target-t via empty interrupt([]) -> WUNTRACED settles BOTH running D1 & queued D2 as paused(user_interrupt)
  // while preserving 'host-keep-me' in target-t's queue!
  await tgt.interrupt([]);
  targetToolRelease.resolve();

  await waitFor(() => p1.turns()[0]?.status === 'completed' && p2.turns()[0]?.status === 'completed', 4_000, 'P1 and P2 WUNTRACED wakeup');
  assert.equal(tgt.record().lifecycle, 'paused');
  assert.equal(tgt.record().pauseReason, 'user_interrupt');
  assert.equal(delegator1SettledEvents, 1);
  const p1T0 = p1.turns()[0]!;
  const p2T0 = p2.turns()[0]!;
  assert.ok(p1T0.status === 'completed' && String(p1T0.output).includes('"status":"paused"'));
  assert.ok(p2T0.status === 'completed' && String(p2T0.output).includes('"status":"paused"'));

  // Resume target-t -> finishes Turn 1 AND runs preserved 'host-keep-me', WITHOUT double-waking P1!
  await tgt.resume();
  await s2.whenIdle();
  assert.equal(hostFollowUpRan, true, 'selective delegation reclaim on pause MUST preserve normal host followUp');
  assert.equal(delegator1SettledEvents, 1, 'resuming paused target MUST NOT double-wake already-settled delegator P1');
  assert.equal(p1.turns().length, 1);
  await s2.close();
});

test('v0.19.0 Pillar 2 Golden Scenario D: QNX late-reply isolation, ObserveItem.lastTurnId + observe dedup, and recover() all 4 delegation cases', { timeout: 30_000 }, async t => {
  const dataDir = tempDataDir(t, 'solaris-v019-scen-d-');

  // --- Part 1: QNX late-reply isolation + ObserveItem.lastTurnId dedup ---
  const slowChildRelease = Promise.withResolvers<void>();
  const slowChildStarted = Promise.withResolvers<void>();
  let parentTurn2SawLeakedDelegation = false;
  let dedupParentSteps = 0;

  const holdChild = defineTool({
    name: 'hold_child',
    description: 'Holds child.',
    parameters: { type: 'object', properties: {} },
    execute: async () => {
      slowChildStarted.resolve();
      await slowChildRelease.promise;
      return { ok: true };
    },
  });

  const protoQnx = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const msgs = req.payload.messages;
    const last = msgs.at(-1)!;
    if (sys.includes('SLOW_C')) {
      if (last.role === 'user') {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'hc1', name: 'hold_child', arguments: '{}' }] };
      }
      return { text: 'late-child-finished', stop: 'stop' };
    }
    if (sys.includes('FAST_C')) {
      return { text: 'fast-child-done', stop: 'stop' };
    }
    if (sys.includes('DEDUP_P')) {
      dedupParentSteps += 1;
      if (dedupParentSteps === 1) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'sp_f', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'fast-c', profileId: 'fastC', prompt: 'quick' }) }],
        };
      }
      if (dedupParentSteps === 2) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'obs_f', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['fast-c'], wait: true, timeoutMs: 2_000 }) }],
        };
      }
      return { text: 'dedup-done-zero-extra-step', stop: 'stop' };
    }
    // QNX_P
    if (last.role === 'user' && last.content === 'qnx-turn-1') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'sp_slow', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'slow-c', profileId: 'slowC', prompt: 'run slow' }) }],
      };
    }
    if (last.role === 'user' && last.content === 'qnx-turn-2') {
      parentTurn2SawLeakedDelegation = msgs.some(m => m.role === 'event' && m.event === 'delegation_settled');
      return { text: 'qnx-turn-2-clean', stop: 'stop' };
    }
    return { text: 'qnx-wait', stop: 'stop' };
  });

  const srv1 = await makeTestServer(join(dataDir, 'qnx'), protoQnx, {
    profiles: [
      makeProfile({ id: 'qnxP', instructions: 'QNX_P', tools: ['hold_child'], delegation: { allowedProfiles: ['slowC', 'dedupP', 'fastC'], maxDepth: 3, maxOpenChildren: 4, allowCommunication: true }, limits: { turnDurationMs: 800 } }),
      makeProfile({ id: 'dedupP', instructions: 'DEDUP_P', delegation: { allowedProfiles: ['fastC'], maxDepth: 2, maxOpenChildren: 2, allowCommunication: true } }),
      makeProfile({ id: 'slowC', instructions: 'SLOW_C', retention: 'persistent', tools: ['hold_child'] }),
      makeProfile({ id: 'fastC', instructions: 'FAST_C', retention: 'persistent' }),
    ],
    registeredTools: [holdChild],
  });
  t.after(() => srv1.close());

  const s1 = await srv1.createSession({ profileId: 'qnxP' });
  const main = s1.conversations.foreground();
  await main.submit('qnx-turn-1');
  await Promise.race([
    slowChildStarted.promise,
    new Promise<never>((_, reject) => {
      const timer = setTimeout(() => reject(new Error('timed out waiting for slowChildStarted')), 5_000);
      timer.unref();
    }),
  ]);
  // Wait for QNX_P Turn 1 to fail with 408 turn-duration-exceeded while slow-c is STILL running!
  await waitFor(() => main.turns().length === 1 && main.turns()[0]!.status === 'failed', 6_000, 'P Turn 1 408 timeout');
  const qnxT1 = main.turns()[0]!;
  assert.equal(qnxT1.status, 'failed');
  if (qnxT1.status === 'failed') assert.equal(qnxT1.code, 'turn-duration-exceeded');

  // Now let slow-c finish -> MUST NOT wake idle main and MUST NOT leak delegation_settled into main Turn 2!
  slowChildRelease.resolve();
  await s1.whenIdle();
  assert.equal(main.turns().length, 1, 'late child completion MUST NOT wake idle parent');
  assert.equal(main.rawMessages().some(m => m.role === 'event' && m.event === 'delegation_settled'), false);
  await main.submit('qnx-turn-2');
  await s1.whenIdle();
  assert.equal(parentTurn2SawLeakedDelegation, false, 'late delegation from dead Turn 1 MUST NOT leak into Turn 2');

  // ObserveItem.lastTurnId + observedByDelegator dedup (zero extra sampling step!)
  const dedupP = await s1.conversations.create({ conversationId: 'dedup-p', parentId: 'main', profileId: 'dedupP' });
  await dedupP.submit('spawn and observe');
  await s1.whenIdle();
  assert.equal(dedupParentSteps, 3, 'observed delegation MUST NOT trigger extra Step 2 resampling');
  const obsFact = s1.toolFacts('dedup-p').find(f => f.callId === 'obs_f');
  const obsItems = (obsFact?.value as { conversations: Array<{ lastTurnId?: string; lastTurnStatus?: string }> }).conversations;
  assert.ok(typeof obsItems[0]?.lastTurnId === 'string' && obsItems[0].lastTurnId.length > 0, 'ObserveItem MUST include lastTurnId');
  const fastDel = loadDelegations(getSessionJournalForInternal(s1).records).find(d => d.targetConversationId === 'fast-c')!;
  assert.equal(fastDel.observedByDelegator, true);
  assert.equal(fastDel.deliveredToDelegator, false);
  await s1.close();

  // --- Part 2: recover() all 4 delegation cases (crashed running, ephemeral queued -> closed, drifted pending HITL -> paused(implementation-drift), orphan queued -> cancelled) ---
  const crashVolDir = join(dataDir, 'crash-rec');
  const liveDir = join(crashVolDir, 'live');
  const copyDir = join(crashVolDir, 'copy');
  const runToolHold = Promise.withResolvers<void>();
  const runToolIn = Promise.withResolvers<void>();

  const makeCrashTools = (v2: boolean) => [
    defineTool({
      name: 'crash_hold',
      description: 'Holds running child.',
      parameters: { type: 'object', properties: v2 ? { extra: { type: 'number' } } : {} },
      execute: async (_a, ctx) => {
        runToolIn.resolve();
        await Promise.race([
          runToolHold.promise,
          new Promise<void>(r => { ctx.signal.addEventListener('abort', () => r(), { once: true }); }),
        ]);
        return { ok: true };
      },
    }),
  ];

  const makeCrashProfiles = () => [
    makeProfile({ id: 'root', instructions: 'R', tools: ['crash_hold'], delegation: { allowedProfiles: ['runC', 'ephC', 'hitlC'], maxDepth: 2, maxOpenChildren: 6, allowCommunication: true } }),
    makeProfile({ id: 'runC', instructions: 'RUN_C', retention: 'persistent', tools: ['crash_hold'] }),
    makeProfile({ id: 'ephC', instructions: 'EPH_C', retention: 'ephemeral', tools: ['crash_hold'] }),
    makeProfile({ id: 'hitlC', instructions: 'HITL_C', retention: 'persistent', tools: ['crash_hold'], humanInteraction: { allowAskUser: true, askTimeoutMs: 60_000 } }),
  ];

  const protoCrash = new MockProtocol(async req => {
    const sys = req.payload.messages[0]!.content;
    const last = req.payload.messages.at(-1)!;
    if (sys.includes('RUN_C') || sys.includes('EPH_C')) {
      if (last.role === 'user' || (last.role === 'event' && last.event === 'delegation_assigned')) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'ch_1', name: 'crash_hold', arguments: '{}' }] };
      }
      return { text: 'c-done', stop: 'stop' };
    }
    if (sys.includes('HITL_C')) {
      if (last.role === 'user' || (last.role === 'event' && last.event === 'delegation_assigned')) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'ask_h', name: 'ask_user', arguments: '{"question":"wait?"}' }] };
      }
      return { text: 'h-done', stop: 'stop' };
    }
    // Root spawns run-c, eph-c, hitl-c, and queues extra delegation to eph-c & run-c
    if (last.role === 'user') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'sp_r', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'run-c', profileId: 'runC', prompt: 'run' }) },
          { id: 'sp_e', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'eph-c', profileId: 'ephC', prompt: 'eph' }) },
          { id: 'sp_h', name: 'conversation_spawn', arguments: JSON.stringify({ conversationId: 'hitl-c', profileId: 'hitlC', prompt: 'hitl' }) },
        ],
      };
    }
    if (last.role === 'tool' && last.callId === 'sp_h') {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'q_eph', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'eph-c', prompt: 'queued-on-eph' }) },
          { id: 'q_run', name: 'conversation_delegate', arguments: JSON.stringify({ targetId: 'run-c', prompt: 'queued-orphan' }) },
        ],
      };
    }
    return { text: 'root-waiting', stop: 'stop' };
  });

  const liveSrv = await makeTestServer(liveDir, protoCrash, {
    profiles: makeCrashProfiles(),
    registeredTools: makeCrashTools(false),
  });
  t.after(() => liveSrv.close());

  const sLive = await liveSrv.createSession({ sessionId: 'S_CRASH_DEL', profileId: 'root' });
  await sLive.submit('launch all 4');
  await runToolIn.promise;
  await waitFor(() =>
    sLive.interactions.listPending({ conversationId: 'hitl-c' }).length === 1
    && loadDelegations(getSessionJournalForInternal(sLive).records).length === 5,
    4_000,
    'all 5 delegations + pending HITL durable before crash',
  );

  // Snapshot journal BEFORE close to simulate hard crash, then open with DRIFTED tool schema (v2)!
  cpSync(join(liveDir, 'sessions', 'S_CRASH_DEL'), join(copyDir, 'sessions', 'S_CRASH_DEL'), { recursive: true });
  rmSync(join(copyDir, 'sessions', 'S_CRASH_DEL', 'index'), { recursive: true, force: true });
  runToolHold.resolve();
  await sLive.close();

  const driftedSrv = await makeTestServer(copyDir, new MockProtocol(), {
    profiles: makeCrashProfiles(),
    registeredTools: makeCrashTools(true),
  });
  t.after(() => driftedSrv.close());

  const sRec = await driftedSrv.openSession('S_CRASH_DEL');
  assert.equal(sRec.view().implementation?.compatible, false);
  await sRec.recover();

  const allRecDels = loadDelegations(getSessionJournalForInternal(sRec).records);
  const recDels = new Map(allRecDels.map(d => [d.targetConversationId + ':' + d.kind, d]));
  // Case 1: running `run-c` spawn settled `failed(interrupted-by-crash)`
  assert.equal(recDels.get('run-c:spawn')?.status, 'failed');
  assert.equal(recDels.get('run-c:spawn')?.outcome?.error?.code, 'interrupted-by-crash');
  // Case 2: queued `eph-c` delegate settled `closed` (ephemeral auto-close during recovery)
  assert.equal(recDels.get('eph-c:delegate')?.status, 'closed');
  // Case 3: drifted pending HITL `hitl-c` parked as `paused(implementation-drift)` & delegation settled `paused(implementation-drift)`
  assert.equal(sRec.conversations.get('hitl-c')?.record().lifecycle, 'paused');
  assert.equal(sRec.conversations.get('hitl-c')?.record().pauseReason, 'implementation-drift');
  assert.equal(recDels.get('hitl-c:spawn')?.status, 'paused');
  assert.equal(recDels.get('hitl-c:spawn')?.pauseReason, 'implementation-drift');
  // Case 4: orphan queued `run-c` delegate whose delegator turn crashed -> settled `cancelled`!
  assert.equal(recDels.get('run-c:delegate')?.status, 'cancelled');
  assert.ok(allRecDels.every(d => d.status !== 'queued' && d.status !== 'running'), 'all delegations settled after recovery');
  await sRec.close();
});

// ============================================================================
// 3. Pillar 3 — usage-statistics@0.4.0, confirmed lower bound, resume/directive gates & unified error codes
// ============================================================================

test('v0.19.0 Pillar 3.1: usage() tolerates top-level null usage/finalFields, rejects subfield null (503), and sorts by ASCII code-point order', () => {
  const records = new Map<string, unknown>([
    ['request:r1', { requestRef: 'r1', purpose: 'turn', model: 'prov/zeta', owner: { conversationId: 'z_conv', turnId: 't1' } }],
    ['attempt:r1:1', {
      number: 1,
      status: 'succeeded',
      startedAt: '2026-12-04T00:00:00.000Z',
      endedAt: '2026-12-04T00:00:01.000Z',
      usage: { input: 100, output: 20 },
      finalFields: ['input', 'output'],
    }],
    ['request:r2', { requestRef: 'r2', purpose: 'probe', model: 'prov/Alpha', owner: { conversationId: 'A_conv', turnId: 't1' } }],
    // Top-level `usage: null` & `finalFields: null` MUST be tolerated (NOT 503)!
    ['attempt:r2:1', {
      number: 1,
      status: 'failed',
      startedAt: '2026-12-04T00:00:01.000Z',
      endedAt: '2026-12-04T00:00:02.000Z',
      usage: null,
      finalFields: null,
    }],
  ]);

  const agg = projectUsageView(records, 2, {});
  assert.equal(agg.totals.attempts, 2);
  assert.equal(agg.totals.incompleteAttempts, 1);
  // Strict ASCII order: uppercase 'A' (65) < lowercase 'z' (122)
  assert.deepEqual(agg.byModel.map(m => m.model), ['prov/Alpha', 'prov/zeta']);
  assert.deepEqual(agg.byConversation.map(c => c.conversationId), ['A_conv', 'z_conv']);
  assert.deepEqual(agg.byPurpose.map(p => p.purpose), ['probe', 'turn']);

  // Subfield null inside `usage` MUST still throw 503 corrupt-session!
  const corruptRecords = new Map<string, unknown>([
    ['request:r_bad', { requestRef: 'r_bad', purpose: 'turn', model: 'prov/m', owner: { conversationId: 'main' } }],
    ['attempt:r_bad:1', { status: 'succeeded', usage: { input: null, output: 10 }, finalFields: ['output'] }],
  ]);
  assert.throws(
    () => projectUsageView(corruptRecords, 1, {}),
    (e: unknown) => e instanceof ServiceError && e.code === 'corrupt-session' && e.status === 503,
  );
});

test('v0.19.0 Pillar 3.2 & 3.3: confirmedSessionTokensLowerBound, resume() 5-state matrix, directive() Joint Preflight quota gate, rewind/profile/cancel/close unified error codes & effectUncertain', async t => {
  const dataDir = tempDataDir(t, 'solaris-v019-p3-');
  const nonIdempEntered = Promise.withResolvers<void>();
  const nonIdempRelease = Promise.withResolvers<void>();

  const sideEffectTool = defineTool({
    name: 'charge_card',
    description: 'Non-idempotent side effect.',
    parameters: { type: 'object', properties: {} },
    idempotent: false,
    execute: async (_a, ctx) => {
      nonIdempEntered.resolve();
      await Promise.race([
        nonIdempRelease.promise,
        new Promise<void>(r => { ctx.signal.addEventListener('abort', () => r(), { once: true }); }),
      ]);
      return { charged: true };
    },
  });

  const pingTool = defineTool({
    name: 'ping',
    description: 'Fast ping.',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });

  let callCount = 0;
  const proto: ProviderProtocol = {
    async *stream(req): AsyncIterable<ModelEvent> {
      callCount += 1;
      const last = req.payload.messages.at(-1)!;
      if (last.role === 'user' && last.content === 'unconfirmed-spike') {
        // Streaming unconfirmed snapshot > limit (500) WITHOUT finalFields -> MUST NOT trigger quota_paused!
        yield { type: 'usage', usage: { input: 999, output: 999 } };
        yield { type: 'result', text: 'unconfirmed-ok', stop: 'stop' };
        return;
      }
      if (last.role === 'user' && last.content === 'confirmed-incomplete-hit') {
        // Step 1: emits confirmed input=600 (NO output in finalFields -> totals.tokens.total === null!) + tool call -> next BoundaryCommit hits quota_paused!
        yield { type: 'usage', usage: { input: 600 }, finalFields: ['input'] };
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'p_q', name: 'ping', arguments: '{}' }] };
        return;
      }
      if (last.role === 'user' && last.content === 'run-non-idempotent') {
        yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'cc_1', name: 'charge_card', arguments: '{}' }] };
        return;
      }
      yield { type: 'result', text: `reply-${callCount}`, stop: 'stop' };
    },
  };

  const server = await makeTestServer(dataDir, proto, {
    profiles: [
      makeProfile({
        id: 'quotaP',
        tools: ['ping', 'charge_card'],
        limits: { maxSessionTokens: 500 },
        delegation: { allowedProfiles: ['childP'], maxDepth: 1, maxOpenChildren: 2, allowCommunication: true },
      }),
      makeProfile({ id: 'childP', tools: ['charge_card'], retention: 'persistent' }),
    ],
    registeredTools: [pingTool, sideEffectTool],
  });
  t.after(() => server.close());

  // 404 profile-not-found on createSession & conversations.create!
  await assert.rejects(
    () => server.createSession({ profileId: 'does-not-exist' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'profile-not-found' && e.status === 404,
  );

  const session = await server.createSession({ sessionId: 'p3-sess', profileId: 'quotaP' });
  const main = session.conversations.foreground();
  await assert.rejects(
    () => session.conversations.create({ conversationId: 'bad-p', parentId: 'main', profileId: 'missing-prof' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'profile-not-found' && e.status === 404,
  );

  // 400 conflicting-behaviors (NOT 409) on duplicate Directive slot!
  await assert.rejects(
    () => main.directive('followUp', [{ type: 'effort', effort: 'low' }, { type: 'effort', effort: 'high' }]),
    (e: unknown) => e instanceof ServiceError && e.code === 'conflicting-behaviors' && e.status === 400,
  );

  // `resume()` on clean idle -> 409 not-paused!
  await assert.rejects(
    () => main.resume(),
    (e: unknown) => e instanceof ServiceError && e.code === 'not-paused' && e.status === 409,
  );

  // Rewind unified errors: 404 rewind-point-not-found, 400 invalid-request-id (invalid char & >128 chars)!
  await assert.rejects(
    () => session.rewind('no-such-point'),
    (e: unknown) => e instanceof ServiceError && e.code === 'rewind-point-not-found' && e.status === 404,
  );
  const sp0 = session.safePoints()[0]!.pointId;
  for (const badOpId of ['', 'bad space!', 'a'.repeat(129)]) {
    await assert.rejects(
      () => session.rewind({ pointId: sp0, operationId: badOpId }),
      (e: unknown) => e instanceof ServiceError && e.code === 'invalid-request-id' && e.status === 400,
    );
  }

  // Unconfirmed streaming usage > 500 does NOT trigger quota_paused!
  await main.submit('unconfirmed-spike');
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'idle');

  // Confirmed incomplete attempt (`input: 600`, `totals.tokens.total === null`) DOES trigger `paused(quota_paused)`!
  await main.submit('confirmed-incomplete-hit');
  await waitFor(() => main.record().lifecycle === 'paused', 4_000, 'quota_paused');
  assert.equal(main.record().pauseReason, 'quota_paused');
  assert.equal(session.usage().totals.tokens.total, null, 'totals.tokens.total is null due to incomplete attempt');

  const checkQuota429 = (e: unknown): boolean =>
    e instanceof ServiceError
    && e.code === 'session-token-quota-reached'
    && e.status === 429
    && e.details?.limit === 500
    && e.details?.actual === 600;

  // `resume()` at/above limit -> 429 session-token-quota-reached { limit: 500, actual: 600 }!
  await assert.rejects(() => main.resume(), checkQuota429);
  // `directive()` Joint Preflight rejects waking followUp/steer/non-empty interrupt with 429 (zero side effects)!
  await assert.rejects(() => main.submit('blocked-follow'), checkQuota429);
  await assert.rejects(() => main.directive('steer', [{ type: 'message', content: 'blocked-steer' }]), checkQuota429);
  await assert.rejects(() => main.interrupt([{ type: 'message', content: 'blocked-int' }]), checkQuota429);
  // Empty `interrupt([])` on `paused(quota_paused)` is allowed (does NOT wake)!
  await main.interrupt([]);
  assert.equal(main.record().lifecycle, 'paused');

  // Raise limit -> resume() succeeds and finishes turn!
  await session.updateLimits({ maxSessionTokens: 2_000 });
  await main.resume();
  await session.whenIdle();
  assert.equal(main.record().lifecycle, 'idle');

  // Live cancel & close of dispatched non-idempotent tool call -> `result-unknown` + `effectUncertain: true` + `409 rewind-busy` while active!
  const child = await session.conversations.create({ conversationId: 'c-live', parentId: 'main', profileId: 'childP' });
  await child.submit('run-non-idempotent');
  await nonIdempEntered.promise;
  // Active child blocks rewind with 409 rewind-busy AND resume() with 409 not-paused!
  await assert.rejects(
    () => session.rewind(sp0),
    (e: unknown) => e instanceof ServiceError && e.code === 'rewind-busy' && e.status === 409,
  );
  await assert.rejects(
    () => child.resume(),
    (e: unknown) => e instanceof ServiceError && e.code === 'not-paused' && e.status === 409,
  );

  // Close active child while `charge_card` is in flight -> `result-unknown` + `effectUncertain: true`!
  const closeP = child.terminate();
  nonIdempRelease.resolve();
  await closeP;
  await session.whenIdle();
  const ccFact = session.toolFacts('c-live').find(f => f.callId === 'cc_1');
  assert.equal(ccFact?.status, 'failed');
  assert.equal(ccFact?.error?.code, 'result-unknown');
  assert.equal(ccFact?.effectUncertain, true);
  // `resume()` on closed child -> 409 conversation-closed!
  await assert.rejects(
    () => child.resume(),
    (e: unknown) => e instanceof ServiceError && e.code === 'conversation-closed' && e.status === 409,
  );
  // `ServiceError('cancelled')` defaults to HTTP 499!
  assert.equal(new ServiceError('cancelled').status, 499);

  // Verify Journal file on disk contains zero `synthetic` keys in schema v7!
  await session.close();
  const rawJournal = readFileSync(join(dataDir, 'sessions', 'p3-sess', 'journal.jsonl'), 'utf8');
  assert.equal(rawJournal.includes('"synthetic":true'), false, 'Schema v7 journal MUST NEVER write synthetic:true');
});

// ============================================================================
// 9. Ancestor & Re-Close Convergence Over Lingering Nested `subtree-close:*`
// ============================================================================

test('Pillar 4 / Horizontal Audit: closing ancestor (or re-closing target) settles lingering crashed nested subtree-close:* intent, emits safePoint, and unblocks forkSession', async t => {
  const dataDir = tempDataDir(t, 'solaris-v19-nested-close-intent-');

  const toolEntered = Promise.withResolvers<void>();
  const holdTool = defineTool({
    name: 'hold_nested_tool',
    description: 'Blocks until aborted to simulate mid-close crash snapshot.',
    parameters: { type: 'object', properties: {} },
    execute: async (_args, ctx) => {
      toolEntered.resolve();
      await new Promise<void>(resolve => {
        if (ctx.signal.aborted) {
          resolve();
          return;
        }
        ctx.signal.addEventListener('abort', () => resolve(), { once: true });
      });
      return { ok: true };
    },
  });

  const makeProfiles = () => [
    makeProfile({
      id: 'coord',
      tools: ['hold_nested_tool'],
      delegation: { allowedProfiles: ['coord'], maxDepth: 4, maxOpenChildren: 10 },
    }),
  ];

  // --- Case A: `main -> outer -> inner -> leaf`, `inner` crashed mid-close (`inner` closed + `subtree-close:inner` closing + unsettled running call/turn + `leaf` idle) -> `close('outer')` ---
  {
    const dirA = join(dataDir, 'case-a');
    const srv1 = await createAgentServer({
      dataDir: dirA,
      profiles: makeProfiles(),
      providers: [DEFAULT_PROVIDER],
      registeredTools: [holdTool],
      resolveCredential: () => 'k',
      protocol: {
        async *stream(req): AsyncIterable<ModelEvent> {
          if (req.payload.messages.at(-1)?.role === 'user') {
            yield {
              type: 'result',
              text: '',
              stop: 'tools',
              toolCalls: [{ id: 'tc_inner_run', name: 'hold_nested_tool', arguments: '{}' }],
            };
            return;
          }
          yield { type: 'result', text: 'done', stop: 'stop' };
        },
      },
    });
    const s1 = await srv1.createSession({ sessionId: 's-nested-a', profileId: 'coord' });
    await s1.conversations.create({ conversationId: 'outer', parentId: 'main', profileId: 'coord' });
    const inner = await s1.conversations.create({ conversationId: 'inner', parentId: 'outer', profileId: 'coord' });
    await s1.conversations.create({ conversationId: 'leaf', parentId: 'inner', profileId: 'coord' });

    // Start a real running turn + running tool call on `inner`, then close server mid-tool (leaving running call/turn on disk).
    await inner.submit('start-inner-work');
    await toolEntered.promise;
    const innerOrigRec = inner.record();
    await srv1.close();

    // Inject Batch 1 of a crashed multi-batch close on `inner`: `subtree-close:inner(closing)` + `conversation:inner(closed)`
    // while `inner`'s running turn/call and `leaf` (`idle`) remain unsettled on disk!
    const srvPatch = await createAgentServer({
      dataDir: dirA,
      profiles: makeProfiles(),
      providers: [DEFAULT_PROVIDER],
      registeredTools: [holdTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    const sPatch = await srvPatch.openSession('s-nested-a');
    const jPatch = getSessionJournalForInternal(sPatch);
    const crashedClosedAt = '2026-06-01T00:00:00.000Z';
    const sealedInner: ConversationRecord = {
      ...innerOrigRec,
      lifecycle: 'closed',
      activeTurnId: null,
      pauseReason: undefined,
      pauseNote: undefined,
      stagedEvents: [],
      closedAt: crashedClosedAt,
    };
    const dec = decorateTimeline(
      jPatch.records,
      jPatch.records,
      jPatch.seq + 1,
      [
        subtreeCloseChange({ targetConversationId: 'inner', status: 'closing', startedAt: crashedClosedAt }),
        conversationChange(sealedInner),
      ],
    );
    jPatch.append(dec.changes);
    await srvPatch.close();

    // Reopen fresh server and close ancestor `outer` WITHOUT calling `recover()` first!
    const srv2 = await createAgentServer({
      dataDir: dirA,
      profiles: makeProfiles(),
      providers: [DEFAULT_PROVIDER],
      registeredTools: [holdTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    t.after(() => srv2.close());
    const s2 = await srv2.openSession('s-nested-a');
    const j2 = getSessionJournalForInternal(s2);
    assert.equal(s2.conversations.get('outer')!.record().lifecycle, 'idle');
    assert.equal(s2.conversations.get('inner')!.record().lifecycle, 'closed');
    assert.equal(s2.conversations.get('leaf')!.record().lifecycle, 'idle');
    assert.equal(pointReady(j2.records), false, 'crashed nested subtree-close:inner keeps pointReady() === false');
    await assert.rejects(
      () => srv2.forkSession('s-nested-a'),
      (e: unknown) => e instanceof ServiceError && e.code === 'session-busy' && e.status === 409,
    );

    const safePointsBefore = s2.listSafePoints().items.length;
    const closedOuter = await s2.conversations.terminate('outer');
    assert.equal(closedOuter.lifecycle, 'closed');

    // All 3 nodes closed, `inner`'s original `closedAt` preserved, unsettled call/turn paired & settled, zero active intents!
    assert.equal(s2.conversations.get('outer')!.record().lifecycle, 'closed');
    assert.equal(s2.conversations.get('inner')!.record().lifecycle, 'closed');
    assert.equal(s2.conversations.get('inner')!.record().closedAt, crashedClosedAt, 'existing closedAt on already-closed inner MUST be preserved');
    assert.equal(s2.conversations.get('leaf')!.record().lifecycle, 'closed');
    assert.equal(s2.conversations.get('inner')!.turns().every(tr => tr.status !== 'running'), true, 'inner running turn MUST be settled');
    assert.equal(
      s2.conversations.get('inner')!.rawMessages().some(m => m.role === 'tool' && m.callId === 'tc_inner_run'),
      true,
      'inner unpaired running tool call MUST receive paired tool receipt',
    );
    assert.deepEqual(loadActiveSubtreeCloseIntents(j2.records), [], 'zero active subtree-close:* intents may remain');
    assert.equal((j2.records.get(subtreeCloseKey('inner')) as { status?: string } | undefined)?.status, 'completed');
    assert.equal(pointReady(j2.records), true, 'pointReady() MUST be true after ancestor close converges nested intent');
    assert.ok(s2.listSafePoints().items.length > safePointsBefore, 'final commit MUST emit a quiescent safePoint');

    // `forkSession` MUST now succeed!
    const forked = await srv2.forkSession('s-nested-a', { newSessionId: 's-nested-a-fork' });
    assert.equal(forked.conversations.get('outer')!.record().lifecycle, 'closed');
    assert.equal(forked.conversations.get('inner')!.record().lifecycle, 'closed');
    assert.equal(forked.conversations.get('leaf')!.record().lifecycle, 'closed');
    await forked.close();
    await s2.close();
  }

  // --- Case B: Re-closing target directly when all nodes are already `closed` (`newlyClosedIds.length === 0`) yet `subtree-close:inner` is still `closing` ---
  {
    const dirB = join(dataDir, 'case-b');
    const srvB1 = await createAgentServer({
      dataDir: dirB,
      profiles: makeProfiles(),
      providers: [DEFAULT_PROVIDER],
      registeredTools: [holdTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    const sB1 = await srvB1.createSession({ sessionId: 's-nested-b', profileId: 'coord' });
    const innerB = await sB1.conversations.create({ conversationId: 'inner-b', parentId: 'main', profileId: 'coord' });
    const leafB = await sB1.conversations.create({ conversationId: 'leaf-b', parentId: 'inner-b', profileId: 'coord' });
    const jB1 = getSessionJournalForInternal(sB1);
    const stampB = '2026-06-01T00:00:00.000Z';
    const decB = decorateTimeline(
      jB1.records,
      jB1.records,
      jB1.seq + 1,
      [
        subtreeCloseChange({ targetConversationId: 'inner-b', status: 'closing', startedAt: stampB }),
        conversationChange({ ...innerB.record(), lifecycle: 'closed', closedAt: stampB }),
        conversationChange({ ...leafB.record(), lifecycle: 'closed', closedAt: stampB }),
      ],
    );
    jB1.append(decB.changes);
    await srvB1.close();

    const srvB2 = await createAgentServer({
      dataDir: dirB,
      profiles: makeProfiles(),
      providers: [DEFAULT_PROVIDER],
      registeredTools: [holdTool],
      resolveCredential: () => 'k',
      protocol: new MockProtocol(),
    });
    t.after(() => srvB2.close());
    const sB2 = await srvB2.openSession('s-nested-b');
    const jB2 = getSessionJournalForInternal(sB2);
    assert.equal(pointReady(jB2.records), false);
    const spBeforeB = sB2.listSafePoints().items.length;

    // Must NOT early-return while `subtree-close:inner-b` is still `closing`!
    await sB2.conversations.terminate('inner-b');
    assert.deepEqual(loadActiveSubtreeCloseIntents(jB2.records), []);
    assert.equal((jB2.records.get(subtreeCloseKey('inner-b')) as { status?: string } | undefined)?.status, 'completed');
    assert.equal(pointReady(jB2.records), true);
    assert.ok(sB2.listSafePoints().items.length > spBeforeB);
    const forkedB = await srvB2.forkSession('s-nested-b', { newSessionId: 's-nested-b-fork' });
    await forkedB.close();
    await sB2.close();
  }
});
