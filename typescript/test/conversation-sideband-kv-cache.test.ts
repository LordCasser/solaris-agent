/** Layer 3: conversation.sideband & probe 100% Prefix KV Cache reuse, single-use sealed commit, and quota exemption. */
import assert from 'node:assert/strict';
import test from 'node:test';
import { defineTool, ServiceError, type SidebandCommit } from '../src/index.js';
import { wireInput } from '../src/llm/protocol.js';
import { makeProfile, makeTestServer, MockProtocol, tempDataDir } from './fakes.js';

const lookupTool = defineTool({
  name: 'lookup',
  description: 'Look up item.',
  usagePrompt: 'LOOKUP_RULE_PREFIX_STABILITY',
  parameters: { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] },
  execute: (args: { key: string }) => ({ value: `val:${args.key}` }),
});

test('sideband and probe preserve byte-identical systemPrefix + locked tools with tool_choice="none", exempt from Tier 1 quotas', async t => {
  const dataDir = tempDataDir(t, 'solaris-l3-sideband-');
  const protocol = new MockProtocol(async (request, _signal, callIndex) => {
    if (callIndex === 1) {
      return { text: 'Initial main answer.', stop: 'stop', usage: { input: 30, output: 15 } };
    }
    if (callIndex === 2) {
      // Sideband probe call
      return {
        text: JSON.stringify({ status: 'healthy', count: 1 }),
        stop: 'stop',
        usage: { input: 40, output: 10 },
      };
    }
    return { text: 'Second main answer.', stop: 'stop', usage: { input: 35, output: 12 } };
  });

  const profile = makeProfile({
    id: 'sb-p',
    tools: ['lookup'],
    limits: { maxTurnModelCalls: 1 },
  });
  const server = await makeTestServer(dataDir, protocol, {
    profiles: [profile],
    registeredTools: [lookupTool],
  });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'sb-p' });
  const main = session.conversations.get('main')!;
  await main.followUp('turn 1');
  await main.whenIdle();

  // Structured probe over sideband
  const probeRes = await main.probe<{ status: string; count: number }>({
    prompt: 'Summarize current status as JSON.',
    outputSchema: {
      type: 'object',
      properties: { status: { type: 'string' }, count: { type: 'integer' } },
      required: ['status', 'count'],
    },
  });
  assert.deepEqual(probeRes.output, { status: 'healthy', count: 1 });

  // Verify 100% Prefix KV Cache match between main request[0] and sideband request[1]!
  const mainReq = protocol.requests[0]!;
  const sbReq = protocol.requests[1]!;
  assert.equal(sbReq.payload.messages[0]!.content, mainReq.payload.messages[0]!.content);
  assert.deepEqual(sbReq.payload.tools, mainReq.payload.tools);
  assert.equal(sbReq.payload.toolChoice, 'none');

  // Verify wire serialization keeps `tools` intact AND sets `tool_choice: "none"`
  const wireBody = wireInput(sbReq.payload);
  assert.equal(wireBody.tool_choice, 'none');
  assert.ok(Array.isArray(wireBody.tools) && wireBody.tools.length === mainReq.payload.tools!.length);
  assert.equal(wireBody.response_format?.type, 'json_schema');

  // Probe is strictly read-only: main history untouched (still only turn 1's 2 messages)
  assert.equal(main.messages().items.length, 2);

  // Probe tokens ARE counted in session usage under purpose === 'probe'
  const usage = session.usage();
  assert.equal(usage.totals.attempts, 2);
  assert.equal(usage.byPurpose.find(g => g.purpose === 'probe')?.usage.attempts, 1);

  await session.close();
});

test('SidebandCommit is single-use sealed after onComplete and discards all staged changes if onComplete throws', async t => {
  const dataDir = tempDataDir(t, 'solaris-l3-seal-');
  const protocol = new MockProtocol([
    { text: 'seed reply', stop: 'stop' },
    { text: 'sideband-ok', stop: 'stop' },
    { text: 'sideband-throw', stop: 'stop' },
  ]);

  const server = await makeTestServer(dataDir, protocol, { profiles: [makeProfile({ id: 'seal-p' })] });
  t.after(() => server.close());

  const session = await server.createSession({ profileId: 'seal-p' });
  const main = session.conversations.get('main')!;
  await main.followUp('seed');
  await main.whenIdle();

  // 1. Escaped commit handle throws `sideband-sealed` (409) after onComplete returns
  let leakedCommit: SidebandCommit | null = null;
  const out = await main.sideband({
    kind: 'custom',
    directivePrompt: 'compute metadata',
    onComplete: (_output, commit) => {
      leakedCommit = commit;
      commit.setConversationMeta('notes', { tag: 'v1' });
    },
  });
  assert.equal(out.committed, true);
  assert.deepEqual(main.record().meta?.notes, { tag: 'v1' });
  assert.ok(leakedCommit !== null);
  assert.throws(
    () => leakedCommit!.setConversationMeta('notes', { tag: 'escaped' }),
    (e: unknown) => e instanceof ServiceError && e.code === 'sideband-sealed' && e.status === 409,
  );

  // 2. If onComplete throws, staged changes are discarded completely
  await assert.rejects(
    main.sideband({
      kind: 'custom-fail',
      directivePrompt: 'will throw',
      onComplete: (_output, commit) => {
        commit.setConversationMeta('notes', { tag: 'must-not-commit' });
        throw new Error('boom inside onComplete');
      },
    }),
    /boom inside onComplete/,
  );
  assert.deepEqual(main.record().meta?.notes, { tag: 'v1' });
  await session.close();
});
