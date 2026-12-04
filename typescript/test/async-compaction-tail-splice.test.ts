/** Layer 4: Async background compaction at soft watermark (75%), lock-free tail splicing, fault isolation, and 0-call recall_context. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('background compaction runs detached at soft watermark, splices concurrent tail losslessly, and unlocks 0-call recall_context', async t => {
  const dataDir = tempDataDir(t, 'solaris-l4-async-');
  const compactionStarted = Promise.withResolvers<void>();
  const releaseCompaction = Promise.withResolvers<void>();
  let compactionCalls = 0;
  let recallSynthCalls = 0;

  const protocol = new MockProtocol(async request => {
    // Compaction sideband call (toolChoice === 'none' + json_schema responseFormat)
    if (request.payload.responseFormat?.name === 'compaction') {
      compactionCalls += 1;
      compactionStarted.resolve();
      await releaseCompaction.promise;
      // Parse unit catalog bounds from directive prompt to build valid contiguous plan
      const prompt = request.payload.messages.at(-1)!.content;
      const matches = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
      const first = matches[0]!;
      const last = matches.at(-1)!;
      assert.ok(matches.length >= 2);
      const compactEnd = matches[matches.length - 2]!;
      return {
        text: JSON.stringify({
          spans: [
            { action: 'compact', startUnitId: first, endUnitId: compactEnd, summary: 'Compact summary of early discussion.', preservedRefs: null },
            { action: 'keep', startUnitId: last, endUnitId: last, summary: null, preservedRefs: null },
          ],
        }),
        stop: 'stop',
      };
    }

    // Ensure recall_context coordinate read NEVER triggers recall synthesis model call!
    if (request.payload.messages[0]?.content.includes('synthesize concise answers')) {
      recallSynthCalls += 1;
      return { text: '{}', stop: 'stop' };
    }

    const last = request.payload.messages.at(-1)!;
    if (last.role === 'user' && last.content.startsWith('TURN_1')) {
      return { text: 'BIG_ANSWER_1_' + 'A'.repeat(1800), stop: 'stop' };
    }
    if (last.role === 'user' && last.content.startsWith('TURN_2')) {
      return { text: 'CONCURRENT_TAIL_ANSWER_2', stop: 'stop' };
    }
    if (last.role === 'user' && last.content === 'TURN_3_RECALL') {
      // After compaction committed, recall_context MUST be mounted & active history MUST carry <compacted_context> + spliced TURN_2!
      const tools = (request.payload.tools ?? []).map(tool => tool.name);
      assert.ok(tools.includes('recall_context'), 'recall_context must be mounted after compaction');
      const allText = request.payload.messages.map(m => m.content).join('\n');
      assert.ok(allText.includes('<compacted_context'), 'must project compacted summary');
      assert.ok(allText.includes('CONCURRENT_TAIL_ANSWER_2'), 'must lock-free splice TURN_2 tail verbatim');
      return {
        text: '',
        stop: 'tools',
        toolCalls: [{ id: 'rc1', name: 'recall_context', arguments: '{"startUnitId":"u_1","endUnitId":"u_1"}' }],
      };
    }
    if (last.role === 'tool' && last.content.includes('TURN_1_SECRET_VALUE')) {
      return { text: 'recalled-verbatim-ok', stop: 'stop' };
    }
    return { text: 'fallback', stop: 'stop' };
  });

  // tiny model: contextTokens=2500, maxOutputTokens=200, headroom=1024 -> B = 1276 tokens
  const profile = makeProfile({
    id: 'compact-p',
    models: { default: 'prov/tiny', allowed: ['prov/tiny'], defaultEffort: 'low' },
    context: {
      headroomTokens: 200,
      compaction: {
        backgroundTriggerRatio: 0.40,
        blockingLimitRatio: 0.95,
      },
      recall: { synthesis: true },
    },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [profile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'compact-p' });
  const main = session.conversations.get('main')!;

  // Turn 1: seeds enough tokens (~750 tokens) to cross backgroundTriggerRatio (0.40 of 2100 = 840) on Turn 2
  await main.followUp('TURN_1_SECRET_VALUE ' + 'Q'.repeat(1200));
  await main.whenIdle();
  assert.equal(compactionCalls, 0);

  // Turn 2: crosses 40% soft watermark -> triggers background compaction detached WITHOUT blocking Turn 2!
  await main.followUp('TURN_2 concurrent while compacting');
  await compactionStarted.promise;

  // Turn 2 finishes completely even while background compaction is STILL blocked on `releaseCompaction`!
  const waitTurn2Done = async (): Promise<void> => {
    for (let i = 0; i < 100; i += 1) {
      if (main.turns().length === 2 && main.turns()[1]!.status === 'completed') return;
      await new Promise(r => setTimeout(r, 10));
    }
    assert.fail('Turn 2 was blocked by background compaction!');
  };
  await waitTurn2Done();
  assert.equal(compactionCalls, 1);

  // Now let background compaction finish and commit its CompactionView
  releaseCompaction.resolve();
  await main.whenIdle();

  assert.ok(main.activeCompactionView() !== null);

  // Turn 3: verifies tail splicing preserved Turn 2 AND exact coordinate recall_context works with 0 synthesis calls!
  await main.followUp('TURN_3_RECALL');
  await main.whenIdle();

  assert.equal(recallSynthCalls, 0, 'exact unit coordinate recall must trigger ZERO synthesis model calls');
  const turns = main.turns();
  assert.equal(turns[2]!.status, 'completed');
  if (turns[2]!.status === 'completed') {
    assert.equal(turns[2]!.output, 'recalled-verbatim-ok');
  }
  await session.close();
});

test('background compaction failure is fully fault-isolated and never disrupts foreground turns', async t => {
  const dataDir = tempDataDir(t, 'solaris-l4-fault-');
  let compactionAttempts = 0;

  const protocol = new MockProtocol(async request => {
    if (request.payload.responseFormat?.name === 'compaction') {
      compactionAttempts += 1;
      // Return invalid compaction JSON to force rejection/failure
      return { text: 'NOT VALID JSON AT ALL', stop: 'stop' };
    }
    return { text: 'OK_' + 'B'.repeat(1200), stop: 'stop' };
  });

  const profile = makeProfile({
    id: 'fault-p',
    models: { default: 'prov/tiny', allowed: ['prov/tiny'], defaultEffort: 'low' },
    context: {
      headroomTokens: 200,
      compaction: { backgroundTriggerRatio: 0.30, blockingLimitRatio: 0.95 },
    },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [profile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'fault-p' });
  const main = session.conversations.get('main')!;
  await main.followUp('U1 ' + 'X'.repeat(1200));
  await main.whenIdle();
  await main.followUp('U2 short');
  await main.whenIdle();

  assert.ok(compactionAttempts >= 1);
  assert.equal(main.activeCompactionView(), null);
  assert.equal(main.turns()[1]!.status, 'completed');
  await session.close();
});
