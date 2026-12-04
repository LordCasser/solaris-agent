/** Layer 4: Single-flight upgrade from background compaction to blocking compaction (zero duplicate compaction calls). */
import assert from 'node:assert/strict';
import test from 'node:test';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('crossing blockingLimitRatio while background compaction is in-flight awaits the existing job instead of launching a duplicate', async t => {
  const dataDir = tempDataDir(t, 'solaris-l4-sf-');
  let compactionCalls = 0;
  const compactionStarted = Promise.withResolvers<void>();
  const releaseCompaction = Promise.withResolvers<void>();

  const protocol = new MockProtocol(async request => {
    if (request.payload.responseFormat?.name === 'compaction') {
      compactionCalls += 1;
      compactionStarted.resolve();
      await releaseCompaction.promise;
      const prompt = request.payload.messages.at(-1)!.content;
      const matches = [...prompt.matchAll(/- (u_\d+) \[/g)].map(m => m[1]!);
      return {
        text: JSON.stringify({
          spans: [
            { action: 'compact', startUnitId: matches[0]!, endUnitId: matches.at(-1)!, summary: 'Compact.', preservedRefs: null },
          ],
        }),
        stop: 'stop',
      };
    }
    return { text: 'R:' + 'D'.repeat(1400), stop: 'stop' };
  });

  // tiny: contextTokens=2500, maxOut=200, headroom=200 -> B=2100 tokens
  const profile = makeProfile({
    id: 'sf-p',
    models: { default: 'prov/tiny', allowed: ['prov/tiny'], defaultEffort: 'low' },
    context: {
      headroomTokens: 200,
      compaction: { backgroundTriggerRatio: 0.35, blockingLimitRatio: 0.70 },
    },
  });

  const server = await makeTestServer(dataDir, protocol, { profiles: [profile] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'sf-p' });
  const main = session.conversations.get('main')!;

  // Turn 1 seeds ~900 tokens
  await main.followUp('P1 ' + 'A'.repeat(1200));
  await main.whenIdle();

  // Turn 2 crosses 35% soft watermark -> launches 1 background compaction (held on releaseCompaction)
  await main.followUp('P2 ' + 'B'.repeat(400));
  await compactionStarted.promise;
  // Wait for Turn 2 to finish while compaction is still running
  for (let i = 0; i < 100; i += 1) {
    if (main.turns().length === 2 && main.turns()[1]!.status === 'completed') break;
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(compactionCalls, 1);

  // Turn 3 immediately pushes ratio past 70% blockingLimitRatio while compaction #1 is STILL in flight!
  await main.followUp('P3 ' + 'C'.repeat(600));
  // Release compaction #1 shortly after Turn 3 enters BlockingCompact
  setTimeout(() => releaseCompaction.resolve(), 40);
  await main.whenIdle();

  // Single-flight guarantee: ONLY 1 compaction call fired!
  assert.equal(compactionCalls, 1);
  assert.equal(main.turns()[2]!.status, 'completed');
  assert.ok(main.activeCompactionView() !== null);
  await session.close();
});
