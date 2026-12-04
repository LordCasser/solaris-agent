/** Layer 4: Rewind branch CompactionView inheritance vs fallback to earlier view / raw units. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

test('rewind inherits CompactionView committed before the fork cut and excludes views created after the fork cut', async t => {
  const dataDir = tempDataDir(t, 'solaris-l4-rewind-');
  let compactIdx = 0;
  const protocol = new MockProtocol(async request => {
    if (request.payload.responseFormat?.name === 'compaction') {
      compactIdx += 1;
      const prompt = request.payload.messages.at(-1)!.content;
      const matches = [...prompt.matchAll(/- ([uc]_\d+) \[/g)].map(m => m[1]!);
      return {
        text: JSON.stringify({
          spans: [
            {
              action: 'compact',
              startUnitId: matches[0]!,
              endUnitId: matches.at(-1)!,
              summary: `SUMMARY_GEN_${compactIdx}`,
              preservedRefs: null,
            },
          ],
        }),
        stop: 'stop',
      };
    }
    return { text: 'ANSWER_' + 'M'.repeat(800), stop: 'stop' };
  });

  const server = await makeTestServer(dataDir, protocol, {
    profiles: [makeProfile({ id: 'rw-p' })],
  });
  t.after(() => server.close());

  const session = await server.createSession({ sessionId: 'rw-1', profileId: 'rw-p' });
  const main = session.conversations.get('main')!;

  // Turn 1 -> safe point P1 (NO compaction yet)
  await main.followUp('MSG_1 ' + 'X'.repeat(800));
  await main.whenIdle();
  const pointBeforeV1 = session.safePoints().at(-1)!.pointId;
  assert.equal(main.activeCompactionView(), null);

  // Manual compaction V1 -> Turn 2 -> safe point P2 (AFTER V1)
  const v1 = await main.compact();
  assert.equal(v1.compacted, true);
  assert.ok(v1.viewId !== undefined);
  await main.followUp('MSG_2 ' + 'Y'.repeat(800));
  await main.whenIdle();
  const pointAfterV1 = session.safePoints().at(-1)!.pointId;

  // Manual compaction V2 -> active view is now V2
  const v2 = await main.compact();
  assert.equal(v2.compacted, true);
  assert.notEqual(v2.viewId, v1.viewId);
  assert.equal(main.activeCompactionView()?.viewId, v2.viewId);

  // Rewind to pointAfterV1 -> MUST zero-copy inherit V1 and exclude V2!
  await session.rewind(pointAfterV1);
  const mainAfterRw1 = session.conversations.get('main')!;
  assert.equal(mainAfterRw1.activeCompactionView()?.viewId, v1.viewId);

  // Run a turn on the forked branch and verify prompt uses SUMMARY_GEN_1 (NOT SUMMARY_GEN_2)
  await mainAfterRw1.followUp('check inherited v1');
  await mainAfterRw1.whenIdle();
  const reqAfterRw1 = protocol.requests.at(-1)!;
  const text1 = reqAfterRw1.payload.messages.map(m => m.content).join('\n');
  assert.ok(text1.includes('SUMMARY_GEN_1'));
  assert.equal(text1.includes('SUMMARY_GEN_2'), false);
  assert.ok((reqAfterRw1.payload.tools ?? []).some(tool => tool.name === 'recall_context'));

  // Rewind earlier to pointBeforeV1 -> MUST exclude both V1 and V2 and fall back to raw units!
  await session.rewind(pointBeforeV1);
  const mainAfterRw0 = session.conversations.get('main')!;
  assert.equal(mainAfterRw0.activeCompactionView(), null);

  await mainAfterRw0.followUp('check raw fallback');
  await mainAfterRw0.whenIdle();
  const reqAfterRw0 = protocol.requests.at(-1)!;
  const text0 = reqAfterRw0.payload.messages.map(m => m.content).join('\n');
  assert.equal(text0.includes('SUMMARY_GEN_1'), false);
  assert.ok(text0.includes('MSG_1'));
  assert.equal((reqAfterRw0.payload.tools ?? []).some(tool => tool.name === 'recall_context'), false);

  // Cold reopen keeps the exact rewound branch & raw view
  await session.close();
  const reopened = await server.openSession('rw-1');
  assert.equal(reopened.conversations.get('main')!.activeCompactionView(), null);
  await reopened.close();
});
