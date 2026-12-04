/** Adversarial regression suite for Layers 3–5 covering every Carbon review P0/P1/P2 & Section 3 gap. */
import assert from 'node:assert/strict';
import { getSessionJournalForInternal } from '../src/session/session.js';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  ServiceError,
  type InteractionRecord,
  type ModelRequest,
} from '../src/index.js';
import { schedulingGuidance } from '../src/runtime/scheduler/scheduleProjection.js';
import { DEFAULT_PROVIDER, MockProtocol, tempDataDir } from './fakes.js';

function commitSeqsOf(journalPath: string, predicate: (id: string) => boolean): number[] {
  const lines = readFileSync(journalPath, 'utf8').trim().split('\n').filter(Boolean);
  const out: number[] = [];
  for (const line of lines) {
    const row = JSON.parse(line) as { seq?: number; changes?: Array<{ id: string }> };
    if (typeof row.seq !== 'number' || !Array.isArray(row.changes)) continue;
    if (row.changes.some(c => predicate(c.id))) out.push(row.seq);
  }
  return out;
}

test('P0-5 & P2-2: toolScheduling + unstructured tool error produces single schedulingGuidance & 100% byte-identical KV prefix on sideband', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-5-');
  const failingTool = defineTool({
    name: 'flaky_tool',
    description: 'Throws raw error.',
    parameters: { type: 'object', properties: {} },
    execute: () => {
      throw new Error('raw-unstructured-boom');
    },
  });

  const mainReqs: ModelRequest[] = [];
  const sidebandReqs: ModelRequest[] = [];
  let turnStep = 0;

  const protocol = new MockProtocol(req => {
    if (req.payload.toolChoice === 'none') {
      sidebandReqs.push(req);
      return { text: 'sideband-answer', stop: 'stop' };
    }
    mainReqs.push(req);
    turnStep += 1;
    if (turnStep === 1) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'f1', name: 'flaky_tool', arguments: '{}' }] };
    }
    return { text: 'turn-complete', stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'KV prefix test.',
    models: { default: 'prov/fast' },
    tools: ['flaky_tool'],
    toolScheduling: { maxConcurrentTools: 2 },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [failingTool],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  await session.submit('trigger flaky');
  await session.whenIdle();

  // Turn 2 to capture main loop request AFTER the unstructured tool error & assistant reply
  await session.submit('follow up question');
  await session.whenIdle();

  const probe = await session.conversations.foreground().probe({ prompt: 'inspect state' });
  assert.equal(probe.output, 'sideband-answer');

  const guidance = schedulingGuidance(2);
  const lastMain = mainReqs.at(-1)!;
  const lastSideband = sidebandReqs.at(-1)!;

  // Guidance MUST appear ONCE (never duplicated!) in main system prompt
  const occurrences = lastMain.payload.messages[0]!.content.split(guidance).length - 1;
  assert.equal(occurrences, 1, 'schedulingGuidance MUST appear exactly once in messages[0]');

  // Sideband prefix messages[0..k] MUST be 100% byte-identical to main loop's messages[0..k]!
  const mainPrefixLen = lastMain.payload.messages.length - 1; // exclude Turn 2's final user message
  assert.equal(lastSideband.payload.messages[0]!.content, lastMain.payload.messages[0]!.content);
  for (let i = 0; i < mainPrefixLen; i++) {
    assert.deepEqual(
      lastSideband.payload.messages[i],
      lastMain.payload.messages[i],
      `KV prefix diverged at message[${i}]`,
    );
  }
  await session.close();
});

test('P0-9 & P1-9: self-target ask/send rejected, read-only ask on closed ephemeral child succeeds, onComplete does not deadlock, sideband model whitelist & artifactRef ownership enforced, 3-node cycle detected', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-9-');
  const makeLarge = defineTool({
    name: 'make_big',
    description: 'Produces offloaded artifact.',
    parameters: { type: 'object', properties: { tag: { type: 'string' } }, required: ['tag'] },
    execute: args => ({ tag: (args as { tag?: string }).tag, blob: 'Z'.repeat(80_000) }),
  });

  let sawSelfAskErr = false;
  let sawSelfSendErr = false;
  let sawClosedAskOk = false;
  let sawForeignArtifactErr = false;
  let sawLegitArtifactRead = false;
  let sawCycleErr = false;

  const coordProfile = defineProfile({
    id: 'coord',
    instructions: 'Coordinator',
    models: { default: 'prov/fast', allowed: ['prov/fast'] },
    tools: ['make_big'],
    delegation: { allowedProfiles: ['ephem', 'peer'], maxDepth: 3, maxActiveChildren: 6, allowCommunication: true },
  });
  const ephemProfile = defineProfile({
    id: 'ephem',
    instructions: 'Ephemeral child',
    models: { default: 'prov/fast' },
    retention: 'ephemeral',
  });
  const peerProfile = defineProfile({
    id: 'peer',
    instructions: 'Peer worker',
    models: { default: 'prov/fast' },
    tools: ['make_big'],
    retention: 'persistent',
    delegation: { allowedProfiles: ['peer'], maxDepth: 2, maxActiveChildren: 4, allowCommunication: true },
  });

  // 1) Self-ask, self-send, closed ephemeral read-only ask, sideband onComplete reentrancy, sideband model allowlist!
  let mainStep = 0;
  const proto1 = new MockProtocol(req => {
    const lastPrompt = req.payload.messages.at(-1)?.content ?? '';
    if (req.payload.toolChoice === 'none' || lastPrompt.includes('<peer_consultation')) {
      if (lastPrompt.includes('reenter')) return { text: 'sideband-reenter-ok', stop: 'stop' };
      return { text: 'consulted-closed-child-ok', stop: 'stop' };
    }
    const isEphem = req.payload.messages[0]!.content.includes('Ephemeral child');
    if (isEphem) return { text: 'ephem-done', stop: 'stop' };

    mainStep += 1;
    if (mainStep === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'sa', name: 'conversation_ask', arguments: JSON.stringify({ targetId: 'main', question: 'self?' }) },
          { id: 'ss', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'main', content: 'self!' }) },
          { id: 'sp', name: 'conversation_spawn', arguments: JSON.stringify({ profileId: 'ephem', prompt: 'finish quick', conversationId: 'eph1' }) },
        ],
      };
    }
    if (mainStep === 2) {
      const tools = req.payload.messages.filter(m => m.role === 'tool');
      sawSelfAskErr = tools.some(m => m.content.includes('self-target-forbidden') && m.callId === 'sa');
      sawSelfSendErr = tools.some(m => m.content.includes('self-target-forbidden') && m.callId === 'ss');
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ob', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['eph1'], wait: true, timeoutMs: 2000 }) }],
      };
    }
    if (mainStep === 3) {
      // eph1 is now closed! Read-only conversation_ask MUST succeed without mutating eph1!
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'ac', name: 'conversation_ask', arguments: JSON.stringify({ targetId: 'eph1', question: 'what did you find?' }) }],
      };
    }
    const askClosedMsg = req.payload.messages.find(m => m.role === 'tool' && m.callId === 'ac');
    sawClosedAskOk = askClosedMsg !== undefined && askClosedMsg.content.includes('consulted-closed-child-ok');
    return { text: 'all-checks-done', stop: 'stop' };
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [coordProfile, ephemProfile, peerProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLarge],
    resolveCredential: () => 'k',
    protocol: proto1,
  });
  t.after(() => server1.close());

  const s1 = await server1.createSession({ profileId: 'coord' });
  await s1.submit('run collaboration checks');
  await s1.whenIdle();

  assert.equal(sawSelfAskErr, true);
  assert.equal(sawSelfSendErr, true);
  assert.equal(sawClosedAskOk, true);
  assert.equal(s1.conversations.get('eph1')?.record().lifecycle, 'closed');
  assert.equal(s1.conversations.get('eph1')?.record().stagedEvents.length, 0, 'read-only ask on closed target MUST NOT mutate stagedEvents');

  // P1-9a: sideband `onComplete` calling `directive()` MUST NOT deadlock!
  const sbOutcome = await s1.conversations.foreground().sideband({
    kind: 'custom',
    directivePrompt: 'reenter check',
    onComplete: async () => {
      await s1.conversations.foreground().directive('steer', [{ type: 'effort', effort: 'medium' }]);
    },
  });
  assert.equal(sbOutcome.output, 'sideband-reenter-ok');
  await s1.whenIdle();

  // P1-9b: sideband requesting model outside `profile.models.allowed` MUST fail with 400 model-not-allowed!
  await assert.rejects(
    s1.conversations.foreground().sideband({ kind: 'custom', directivePrompt: 'blocked', model: 'prov/smart' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'model-not-allowed' && e.status === 400,
  );

  // P1-9c: Sibling artifactRef hijacking MUST fail, while legitimate producer -> peer transfer allows cross-conv read_artifact!
  const bConv = await s1.conversations.create({ conversationId: 'peerB', parentId: 'main', profileId: 'peer' });
  const cConv = await s1.conversations.create({ conversationId: 'peerC', parentId: 'main', profileId: 'peer' });
  await s1.close();

  // Fresh session for clean artifact ownership + 3-node cycle tests
  let producedArtifactRef = '';
  const proto2 = new MockProtocol(req => {
    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    const tools = req.payload.messages.filter(m => m.role === 'tool');
    const events = req.payload.messages.filter(m => m.role === 'event');
    // peerB auto-woken via inbox with legit artifactRefs -> reads artifact via read_artifact!
    if (tools.some(m => m.callId === 'rd1')) {
      sawLegitArtifactRead = tools.some(m => m.callId === 'rd1' && m.content.includes('C_SECRET'));
      return { text: 'b-read-ok', stop: 'stop' };
    }
    if (events.some(m => m.event === 'conversation_inbox_delivery' && m.content.includes('legit share'))) {
      return { text: '', stop: 'tools', toolCalls: [{ id: 'rd1', name: 'read_artifact', arguments: JSON.stringify({ artifactRef: producedArtifactRef, offset: 0, limit: 200 }) }] };
    }
    if (lastUser === 'c-produce') {
      if (tools.length === 0) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'mk1', name: 'make_big', arguments: JSON.stringify({ tag: 'C_SECRET' }) }] };
      }
      return { text: 'c-produced', stop: 'stop' };
    }
    if (lastUser.startsWith('b-hijack:')) {
      const ref = lastUser.slice('b-hijack:'.length);
      if (tools.length === 0) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'hj1', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'main', content: 'stolen', artifactRefs: [ref] }) }] };
      }
      sawForeignArtifactErr = tools.some(m => m.callId === 'hj1' && m.content.includes('artifact-not-found'));
      return { text: 'b-done', stop: 'stop' };
    }
    if (lastUser.startsWith('c-legit-send:')) {
      const ref = lastUser.slice('c-legit-send:'.length);
      if (!tools.some(m => m.callId === 'lg1')) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'lg1', name: 'conversation_send', arguments: JSON.stringify({ targetId: 'peerB', content: 'legit share', artifactRefs: [ref] }) }] };
      }
      return { text: 'c-sent', stop: 'stop' };
    }
    return { text: 'idle', stop: 'stop' };
  });

  const server2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-9-art-'),
    profiles: [coordProfile, ephemProfile, peerProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLarge],
    resolveCredential: () => 'k',
    protocol: proto2,
  });
  t.after(() => server2.close());

  const s2 = await server2.createSession({ profileId: 'coord' });
  const pb = await s2.conversations.create({ conversationId: 'peerB', parentId: 'main', profileId: 'peer' });
  const pc = await s2.conversations.create({ conversationId: 'peerC', parentId: 'main', profileId: 'peer' });
  await pc.followUp('c-produce');
  await pc.whenIdle();

  const cFact = s2.toolFacts('peerC').find(f => f.name === 'make_big')!;
  const rawCall = getSessionJournalForInternal(s2).records.get(`call:${cFact.callRef}`) as { continuation?: { p1?: string }; evidence?: { artifactRef?: string } };
  producedArtifactRef = rawCall?.continuation?.p1 ?? rawCall?.evidence?.artifactRef ?? '';
  assert.ok(producedArtifactRef.length > 0, 'large tool output should offload to artifactRef');

  // Sibling peerB tries to forward peerC's artifactRef -> MUST be rejected!
  await pb.followUp(`b-hijack:${producedArtifactRef}`);
  await pb.whenIdle();
  assert.equal(sawForeignArtifactErr, true, 'sibling MUST NOT forward unowned artifactRef');

  // Producer peerC legitimately sends artifactRef to peerB -> peerB auto-wakes & reads via read_artifact!
  await pc.followUp(`c-legit-send:${producedArtifactRef}`);
  await s2.whenIdle();
  assert.equal(sawLegitArtifactRead, true, 'recipient MUST be able to read legitimately transferred artifactRef');
  await s2.close();

  // P0-9d: 3-node mixed wait cycle A -(observe)-> B -(observe)-> C -(ask)-> A detects deadlock-detected synchronously!
  let releaseC!: () => void;
  const cGate = new Promise<void>(r => { releaseC = r; });

  const proto3 = new MockProtocol(req => {
    const prompt = req.payload.messages.find(m => m.role === 'user')?.content ?? '';
    const tools = req.payload.messages.filter(m => m.role === 'tool');
    if (prompt === 'start-A') {
      if (tools.length === 0) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'obA', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['nodeB'], wait: true, timeoutMs: 2000 }) }] };
      }
      return { text: 'A-done', stop: 'stop' };
    }
    if (prompt === 'start-B') {
      if (tools.length === 0) {
        return { text: '', stop: 'tools', toolCalls: [{ id: 'obB', name: 'conversation_observe', arguments: JSON.stringify({ conversationIds: ['nodeC'], wait: true, timeoutMs: 2000 }) }] };
      }
      return { text: 'B-done', stop: 'stop' };
    }
    if (prompt === 'start-C') {
      if (tools.length === 0) {
        return {
          gate: cGate,
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'askC', name: 'conversation_ask', arguments: JSON.stringify({ targetId: 'nodeA', question: 'cycle?' }) }],
        };
      }
      sawCycleErr = tools.some(m => m.callId === 'askC' && m.content.includes('deadlock-detected'));
      return { text: 'C-done', stop: 'stop' };
    }
    return { text: 'ok', stop: 'stop' };
  });

  const server3 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p0-9-cycle-'),
    profiles: [coordProfile, ephemProfile, peerProfile],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [makeLarge],
    resolveCredential: () => 'k',
    protocol: proto3,
  });
  t.after(() => server3.close());
  const s3 = await server3.createSession({ profileId: 'coord' });
  const nodeA = await s3.conversations.create({ conversationId: 'nodeA', parentId: 'main', profileId: 'peer' });
  const nodeB = await s3.conversations.create({ conversationId: 'nodeB', parentId: 'main', profileId: 'peer' });
  const nodeC = await s3.conversations.create({ conversationId: 'nodeC', parentId: 'main', profileId: 'peer' });

  // Start C (active, gated), then B observes active C, then A observes active B!
  await nodeC.followUp('start-C');
  await nodeB.followUp('start-B');
  for (let i = 0; i < 40 && nodeB.phase() !== 'SuspendedWait'; i++) await new Promise(r => setTimeout(r, 15));
  await nodeA.followUp('start-A');
  for (let i = 0; i < 40 && nodeA.phase() !== 'SuspendedWait'; i++) await new Promise(r => setTimeout(r, 15));
  assert.equal(nodeB.phase(), 'SuspendedWait');
  assert.equal(nodeA.phase(), 'SuspendedWait');

  // Now release C so C attempts `conversation_ask('nodeA')`, closing the 3-node cycle A -> B -> C -> A!
  releaseC();
  await nodeC.whenIdle();
  assert.equal(sawCycleErr, true, '3-node cycle A->B->C->A across observe + ask MUST detect deadlock-detected');
  await nodeA.cancel();
  await nodeB.cancel();
  await s3.close();
});

test('P0-10, P1-10, P2-1: 2-generation progressive compaction keeps monotonic IDs, zero mid-history role:system, exact sub-unit recall, 0-LLM-call skip when covered, single-flight, and graceful BlockingCompact degradation', async t => {
  const dataDir = tempDataDir(t, 'solaris-p0-10-');
  let compactionCalls = 0;
  let badJsonMode = false;
  let sawMidHistorySystem = false;
  let sawRecallContent = false;

  const protocol = new MockProtocol(req => {
    if (req.payload.responseFormat?.name === 'compaction') {
      compactionCalls += 1;
      if (badJsonMode) return { text: 'NOT_VALID_JSON{{{', stop: 'stop' };
      const prompt = req.payload.messages.at(-1)!.content;
      const ids = [...prompt.matchAll(/- ([uc]_\d+) \[/g)].map(m => m[1]!);
      return {
        text: JSON.stringify({
          spans: [
            { action: 'compact', startUnitId: ids[0], endUnitId: ids[ids.length - 2], summary: `Gen${compactionCalls} summary of ${ids[0]}..${ids[ids.length - 2]}`, preservedRefs: null },
            { action: 'keep', startUnitId: ids[ids.length - 1], endUnitId: ids[ids.length - 1], summary: null, preservedRefs: null },
          ],
        }),
        stop: 'stop',
      };
    }

    // Verify ZERO mid-history role: 'system' messages on wire!
    if (req.payload.messages.slice(1).some(m => m.role === 'system')) {
      sawMidHistorySystem = true;
    }

    const lastUser = [...req.payload.messages].reverse().find(m => m.role === 'user')?.content ?? '';
    if (lastUser === 'recall-gen1') {
      const toolMsgs = req.payload.messages.filter(m => m.role === 'tool');
      if (!toolMsgs.some(m => m.callId === 'rc1')) {
        return {
          text: '',
          stop: 'tools',
          toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: JSON.stringify({ startUnitId: 'u_1', endUnitId: 'u_2' }) }],
        };
      }
      sawRecallContent = toolMsgs.some(m => m.callId === 'rc1' && m.content.includes('GEN1_UNIQUE_TOKEN_ALPHA'));
      return { text: 'recalled-ok', stop: 'stop' };
    }
    return { text: `reply: ${'B'.repeat(450)}`, stop: 'stop' };
  });

  const profile = defineProfile({
    id: 'main',
    instructions: 'Compaction test',
    models: { default: 'prov/fast' },
    context: { compaction: { backgroundTriggerRatio: 0.98, blockingLimitRatio: 0.99 } },
  });

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'main' });
  const main = session.conversations.foreground();
  await main.followUp('GEN1_UNIQUE_TOKEN_ALPHA ' + 'Q'.repeat(450));
  await main.whenIdle();
  await main.followUp('GEN1_SECOND_MSG ' + 'W'.repeat(450));
  await main.whenIdle();

  // Gen 1 compaction (and concurrent single-flight check!)
  const [c1, c2] = await Promise.all([main.compact(), main.compact()]);
  assert.equal(compactionCalls, 1, 'concurrent compact() MUST run strictly single-flight');
  assert.equal(c1.compacted || c2.compacted, true);
  const v1 = main.activeCompactionView()!;
  assert.ok(v1.nextUnitOrdinal !== undefined && v1.nextUnitOrdinal > 4);

  // Calling compact() again with NO new closed units MUST skip with 0 LLM calls!
  const skipped = await main.compact();
  assert.equal(skipped.compacted, false);
  assert.equal(compactionCalls, 1, 'already-covered history MUST skip with 0 LLM calls');

  // Add more messages -> Gen 2 progressive compaction!
  await main.followUp('GEN2_THIRD_MSG ' + 'E'.repeat(450));
  await main.whenIdle();
  await main.followUp('GEN2_FOURTH_MSG ' + 'R'.repeat(450));
  await main.whenIdle();

  const gen2Outcome = await main.compact();
  assert.equal(gen2Outcome.compacted, true);
  assert.equal(compactionCalls, 2);
  const v2 = main.activeCompactionView()!;
  assert.ok(v2.nextUnitOrdinal! > v1.nextUnitOrdinal!, 'atomic unit ordinals MUST be strictly monotonic across generations');
  assert.ok(v2.nextSummaryOrdinal! > v1.nextSummaryOrdinal!, 'summary anchor ordinals MUST be strictly monotonic across generations');

  // Now ask model to call recall_context({ startUnitId: 'u_1', endUnitId: 'u_2' }) -> exact Gen 1 content restored!
  await main.followUp('recall-gen1');
  await main.whenIdle();
  assert.equal(sawMidHistorySystem, false, 'MUST NEVER emit mid-history role: system on wire');
  assert.equal(sawRecallContent, true, 'sub-unit recall after 2-gen compaction MUST recover exact Gen 1 messages');
  await session.close();

  // P1-10: BlockingCompact bad JSON at 96% utilization (still remainingInputTokens >= 0) degrades gracefully!
  badJsonMode = true;
  const degradeProfile = defineProfile({
    id: 'degrade',
    instructions: 'Degrade test',
    models: { default: 'prov/fast' },
    context: { compaction: { backgroundTriggerRatio: 0.005, blockingLimitRatio: 0.01 } },
  });
  const server2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-10-deg-'),
    profiles: [degradeProfile],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol,
  });
  t.after(() => server2.close());
  const s2 = await server2.createSession({ profileId: 'degrade' });
  await s2.submit('trigger blocking compact with plenty of real headroom ' + 'D'.repeat(400));
  await s2.whenIdle();
  assert.equal(s2.turns('main').at(-1)?.status, 'completed', 'BlockingCompact failure with remainingInputTokens >= 0 MUST degrade gracefully');
  await s2.close();
});

test('P0-11, P1-11, P1-12: synchronous onInteraction resolve, toolScheduling + tool_approval holds >250ms without premature queued ACK, Profile approvalPolicy override, subscribe() terminal events, and atomic cancel commitSeq', async t => {
  const dataDir = tempDataDir(t, 'solaris-l5-adv-');
  let riskyExecs = 0;
  let fastExecs = 0;
  const riskyTool = defineTool({
    name: 'risky',
    description: 'Needs profile approval',
    parameters: { type: 'object', properties: {} },
    execute: () => { riskyExecs += 1; return { risky: true }; },
  });
  const fastTool = defineTool({
    name: 'fast_sibling',
    description: 'Fast sibling',
    parameters: { type: 'object', properties: {} },
    approvalPolicy: 'never', // Tool 'never' overrides Profile 'always'!
    execute: () => { fastExecs += 1; return { fast: true }; },
  });

  // 1) Profile-level approvalPolicy: 'always' overrides riskyTool's default, while fastTool's 'never' overrides Profile;
  //    Under toolScheduling, waiting 380ms (>250ms quiet window) MUST NOT send queued ACK or extra LLM call!
  let modelCalls = 0;
  let pendingId = '';
  const proto1 = new MockProtocol(req => {
    modelCalls += 1;
    if (modelCalls === 1) {
      return {
        text: '',
        stop: 'tools',
        toolCalls: [
          { id: 'f1', name: 'fast_sibling', arguments: '{}' },
          { id: 'r1', name: 'risky', arguments: '{}' },
        ],
      };
    }
    const toolMsgs = req.payload.messages.filter(m => m.role === 'tool');
    assert.equal(toolMsgs.some(m => m.content.includes('"status":"queued"')), false, 'MUST NOT emit queued ACK for pending tool_approval');
    return { text: 'both-settled', stop: 'stop' };
  });

  const server1 = await createAgentServer({
    dataDir,
    profiles: [defineProfile({
      id: 'main',
      instructions: 'L5 scheduling + profile policy',
      models: { default: 'prov/fast' },
      tools: ['risky', 'fast_sibling'],
      toolScheduling: { maxConcurrentTools: 2 },
      humanInteraction: { approvalPolicy: 'always', approvalTimeoutMs: 10_000 },
    })],
    providers: [DEFAULT_PROVIDER],
    registeredTools: [riskyTool, fastTool],
    resolveCredential: () => 'k',
    protocol: proto1,
    onInteraction: inter => {
      pendingId = inter.interactionId;
    },
  });
  t.after(() => server1.close());

  const s1 = await server1.createSession({ sessionId: 'l5-sched', profileId: 'main' });

  // Subscribe to interaction lifecycle events (MUST receive BOTH 'pending' AND 'resolved'!)
  const observedStatuses: Array<InteractionRecord['status']> = [];
  const subAbort = new AbortController();
  const subPromise = (async () => {
    for await (const ev of s1.interactions.subscribe({ replayPending: true, signal: subAbort.signal })) {
      observedStatuses.push(ev.status);
      if (ev.status === 'resolved') subAbort.abort();
    }
  })();

  await s1.submit('run sibling + approval');
  for (let i = 0; i < 40 && pendingId === ''; i++) await new Promise(r => setTimeout(r, 15));
  assert.ok(pendingId !== '');

  // Wait 380ms (> 250ms quiet window!) without approving -> modelCalls MUST remain 1!
  await new Promise(r => setTimeout(r, 380));
  assert.equal(modelCalls, 1, 'tool_approval pending >250ms MUST NOT trigger premature queued ACK or extra LLM call');
  assert.equal(fastExecs, 1, 'fast_sibling with Tool approvalPolicy:never MUST execute without approval');
  assert.equal(riskyExecs, 0);

  await s1.interactions.resolve(pendingId, { approved: true });
  await s1.whenIdle();
  await subPromise;

  assert.equal(riskyExecs, 1);
  assert.equal(modelCalls, 2);
  assert.deepEqual(observedStatuses, ['pending', 'resolved']);
  await s1.close();

  // 2) Synchronous resolve inside `onInteraction` hook works cleanly (P0-11)!
  let syncSession!: Awaited<ReturnType<typeof server1.createSession>>;
  const server2 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p0-11-sync-'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Sync hook',
      models: { default: 'prov/fast' },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 5000 },
    })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'a1', name: 'ask_user', arguments: JSON.stringify({ question: 'instant?' }) }] },
      { text: 'got-instant', stop: 'stop' },
    ]),
    onInteraction: inter => {
      void syncSession.interactions.resolve(inter.interactionId, { answer: 'instant-yes' });
    },
  });
  t.after(() => server2.close());
  syncSession = await server2.createSession({ profileId: 'main' });
  await syncSession.submit('ask instantly');
  await syncSession.whenIdle();
  assert.equal(syncSession.turns('main').at(-1)?.status, 'completed');
  await syncSession.close();

  // 3) P1-12: cancel() commits interaction:<id> cancellation & turn cancellation in ONE atomic commitSeq AND publishes 'cancelled' to subscribe()!
  let cancelInterId = '';
  const server3 = await createAgentServer({
    dataDir: tempDataDir(t, 'solaris-p1-12-cancel-'),
    profiles: [defineProfile({
      id: 'main',
      instructions: 'Cancel atomic',
      models: { default: 'prov/fast' },
      humanInteraction: { allowAskUser: true, askTimeoutMs: 30_000 },
    })],
    providers: [DEFAULT_PROVIDER],
    resolveCredential: () => 'k',
    protocol: new MockProtocol([
      { text: '', stop: 'tools', toolCalls: [{ id: 'ac1', name: 'ask_user', arguments: JSON.stringify({ question: 'wait?' }) }] },
    ]),
    onInteraction: inter => {
      cancelInterId = inter.interactionId;
    },
  });
  t.after(() => server3.close());
  const s3 = await server3.createSession({ sessionId: 'cancel-atomic', profileId: 'main' });
  const cancelStatuses: Array<InteractionRecord['status']> = [];
  const sub3Abort = new AbortController();
  const sub3P = (async () => {
    for await (const ev of s3.interactions.subscribe({ signal: sub3Abort.signal })) {
      cancelStatuses.push(ev.status);
      if (ev.status === 'cancelled') sub3Abort.abort();
    }
  })();

  const subRes = await s3.submit('start ask');
  for (let i = 0; i < 40 && cancelInterId === ''; i++) await new Promise(r => setTimeout(r, 15));
  assert.ok(cancelInterId !== '');

  await s3.conversations.foreground().cancel();
  await sub3P;

  assert.deepEqual(cancelStatuses, ['pending', 'cancelled']);
  const interSeqs = commitSeqsOf(getSessionJournalForInternal(s3).path, id => id === `interaction:${cancelInterId}`);
  const turnSeqs = commitSeqsOf(getSessionJournalForInternal(s3).path, id => id === `conv:main:turn:${subRes.turnId}`);
  // Final seq of interaction cancellation MUST equal final seq of turn cancellation!
  assert.equal(interSeqs.at(-1), turnSeqs.at(-1), 'interaction cancellation and turn cancellation MUST share one atomic commitSeq');
  await s3.close();
});
