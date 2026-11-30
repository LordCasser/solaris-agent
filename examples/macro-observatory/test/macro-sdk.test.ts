import assert from 'node:assert/strict';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  createAgentServer,
  defineProfile,
  defineTool,
  type ProviderProtocol,
  type WatchEvent,
} from 'solaris-agent';
import { macroProfiles } from '../src/macro/channels.js';
import { budgetedChatCompletions, type ModelEvent } from '../src/macro/protocol.js';
import { createMacroService } from '../src/macro/service.js';

test('installed SDK preserves the macro token budget through a reasoning-heavy stream',async t=>{
  let body:Record<string,unknown>={};
  const frame=`data: ${JSON.stringify({choices:[{index:0,delta:{reasoning_content:'private reasoning'},finish_reason:null}]})}\n\n`;
  const transport=frame.repeat(6000);
  assert.ok(Buffer.byteLength(transport)>512*1024);
  const server=createServer(async(req,res)=>{
    let text='';for await(const chunk of req)text+=chunk.toString();body=JSON.parse(text);
    res.writeHead(200,{'content-type':'text/event-stream'});
    res.end(transport+'data: {"choices":[{"index":0,"delta":{"content":"completed"},"finish_reason":"stop"}]}\n\ndata: [DONE]\n\n');
  });
  t.after(()=>{server.closeAllConnections();return new Promise<void>(resolve=>server.close(()=>resolve()));});
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert.ok(address&&typeof address!=='string');
  const events:ModelEvent[]=[];
  for await(const event of budgetedChatCompletions.stream({
    provider:{id:'primary',type:'chat-completions',baseUrl:`http://127.0.0.1:${address.port}/v1`,auth:{scheme:'bearer',credentialRef:'test'},outputLimitField:'max_tokens',models:[{id:'glm-5.3-flash',contextTokens:1000000,maxOutputTokens:131072}]},
    payload:{model:'glm-5.3-flash',messages:[{role:'user',content:'calibrate'}],maxOutputTokens:131072},secret:'test',
  },new AbortController().signal))events.push(event);
  assert.equal(body.max_tokens,131072);assert.equal(body.max_completion_tokens,undefined);
  const result=events.at(-1)!;
  assert.equal(result.type,'result');
  assert.equal(result.text,'completed');
  assert.ok(result.blocks?.some(block=>block.type==='reasoning'&&block.text.includes('private reasoning')));
  assert.equal(result.text.includes('private reasoning'),false);
});

test('installed SDK v0.6.0 exposes TaskBoard activeHeadline, SettleGate onBeforeSettle, and forkSession', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'macro-sdk-060-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const pingTool = defineTool({
    name: 'probe_quote',
    description: 'Fetch quote stub.',
    parameters: { type: 'object', properties: { symbol: { type: 'string' } }, required: ['symbol'] },
    execute: args => ({ symbol: (args as { symbol: string }).symbol, price: 100 }),
  });

  const analystProfile = defineProfile({
    id: 'macro-analyst',
    instructions: 'Track research checklist and report.',
    models: { default: 'primary/glm-5.3-flash' },
    tools: ['probe_quote'],
    taskBoard: true,
    completion: {
      mode: 'open',
      onBeforeSettle: ctx => ({
        action: 'settle',
        normalizedOutput: `${ctx.candidate.kind === 'reply' ? ctx.candidate.text : ''} [boardRev=${ctx.taskBoard?.rev ?? 0}]`,
      }),
    },
  });

  let step = 0;
  const protocol: ProviderProtocol = {
    async *stream() {
      step += 1;
      if (step === 1) {
        yield {
          type: 'result',
          text: '',
          stop: 'tools',
          toolCalls: [
            {
              id: 'tb_1',
              name: 'task_board',
              arguments: JSON.stringify({
                action: 'update',
                items: [{ id: 's1', title: 'Audit semiconductor spread', status: 'done' }],
              }),
            },
            {
              id: 'pq_1',
              name: 'probe_quote',
              arguments: JSON.stringify({ symbol: 'SOXX' }),
            },
          ],
        };
        return;
      }
      yield { type: 'result', text: 'Spread check finished', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [analystProfile],
    providers: [
      {
        id: 'primary',
        type: 'chat-completions',
        baseUrl: 'https://example.invalid/v1',
        auth: { scheme: 'bearer', credentialRef: 'test' },
        models: [{ id: 'glm-5.3-flash', contextTokens: 64000, maxOutputTokens: 4096 }],
      },
    ],
    registeredTools: [pingTool],
    resolveCredential: () => 'test',
    protocol,
  });
  t.after(() => server.close());

  const session = await server.createSession({
    sessionId: 'macro-s1',
    profileId: 'macro-analyst',
    initialTasks: [{ id: 's1', title: 'Audit semiconductor spread', status: 'in_progress' }],
  });
  assert.equal(session.activity().conversations[0]?.activeHeadline, 'Audit semiconductor spread');

  const watchAbort = new AbortController();
  const watchStream = session.watch({ signal: watchAbort.signal });
  const events: WatchEvent[] = [];
  const drain = (async () => {
    for await (const ev of watchStream) events.push(ev);
  })();

  await session.submit('Run semiconductor spread check');
  await session.whenIdle();
  watchAbort.abort();
  await drain;

  assert.ok(events.some(ev => ev.type === 'task_board' && ev.rev === 2));
  const turn = session.turns()[0]!;
  assert.equal(turn.status, 'completed');
  if (turn.status === 'completed') {
    assert.equal(turn.output, 'Spread check finished [boardRev=2]');
  }

  const forked = await server.forkSession('macro-s1', {
    newSessionId: 'macro-s2',
    metadata: { scenario: 'counterfactual' },
  });
  assert.equal(forked.sessionId, 'macro-s2');
  assert.equal(forked.taskBoard()?.summary.done, 1);
  assert.deepEqual(forked.view().metadata, { scenario: 'counterfactual' });
  assert.equal(existsSync(join(dataDir, '.lock')), true);
  assert.equal(existsSync(join(dataDir, '.solaris-agent.lock')), false);
  assert.equal(existsSync(join(dataDir, 'sessions', 'macro-s1', 'journal.jsonl')), true);
  assert.equal(existsSync(join(dataDir, 'sessions', 'macro-s2', 'journal.jsonl')), true);
});

test('installed SDK v0.7.0 supports lockScope=session concurrent servers and declarative storage layout', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'macro-sdk-070-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const profile = defineProfile({
    id: 'macro-concurrent',
    instructions: 'Concise analyst.',
    models: { default: 'primary/glm-5.3-flash' },
  });
  const providers = [
    {
      id: 'primary',
      type: 'chat-completions' as const,
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer' as const, credentialRef: 'test' },
      models: [{ id: 'glm-5.3-flash', contextTokens: 64000, maxOutputTokens: 4096 }],
    },
  ];
  const protocol: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };
  const storage = {
    lockScope: 'session' as const,
    lockFile: '.macro.lock',
    sessionsDir: '',
    journalFile: 'events.jsonl',
  };

  const serverA = await createAgentServer({
    dataDir,
    storage,
    profiles: [profile],
    providers,
    resolveCredential: () => 'test',
    protocol,
  });
  const serverB = await createAgentServer({
    dataDir,
    storage,
    profiles: [profile],
    providers,
    resolveCredential: () => 'test',
    protocol,
  });
  t.after(async () => {
    await serverA.close();
    await serverB.close();
  });

  const s1 = await serverA.createSession({ sessionId: 'desk-a', profileId: 'macro-concurrent' });
  const s2 = await serverB.createSession({ sessionId: 'desk-b', profileId: 'macro-concurrent' });
  await Promise.all([s1.submit('alpha'), s2.submit('beta')]);
  await Promise.all([s1.whenIdle(), s2.whenIdle()]);

  assert.equal(existsSync(join(dataDir, 'desk-a', 'events.jsonl')), true);
  assert.equal(existsSync(join(dataDir, 'desk-a', '.macro.lock')), true);
  assert.equal(existsSync(join(dataDir, 'desk-b', 'events.jsonl')), true);
  assert.equal(existsSync(join(dataDir, 'desk-b', '.macro.lock')), true);

  await assert.rejects(
    () => serverB.openSession('desk-a'),
    (err: { status?: number; code?: string }) =>
      err.status === 409 && err.code === 'session-already-open',
  );
});

test('installed SDK v0.8.0 supports dynamic toolPool, updateSurface, session overrides, listTools, and sideband toolsMode', async t => {
  const dataDir = mkdtempSync(join(tmpdir(), 'macro-sdk-080-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  const seenRequests: Array<{ tools?: readonly { name: string }[]; toolChoice?: string }> = [];
  const profile = defineProfile({
    id: 'macro-dynamic',
    instructions: 'Dynamic macro analyst.',
    models: { default: 'primary/glm-5.3-flash' },
    tools: ['core_ping'],
    toolPool: {
      mode: 'dynamic',
      groups: ['mcp:*'],
      dynamicDelivery: 'deferred',
      discovery: 'always',
    },
  });
  const providers = [
    {
      id: 'primary',
      type: 'chat-completions' as const,
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer' as const, credentialRef: 'test' },
      models: [{ id: 'glm-5.3-flash', contextTokens: 64000, maxOutputTokens: 4096 }],
    },
  ];
  const corePing = defineTool({
    name: 'core_ping',
    description: 'Core ping tool',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ ok: true }),
  });
  const protocol: ProviderProtocol = {
    async *stream(req) {
      seenRequests.push({ tools: req.payload.tools, toolChoice: req.payload.toolChoice });
      yield { type: 'result', text: 'ok', stop: 'stop' };
    },
  };

  const server = await createAgentServer({
    dataDir,
    profiles: [profile],
    providers,
    registeredTools: [corePing],
    resolveCredential: () => 'test',
    protocol,
  });
  t.after(async () => {
    await server.close();
  });

  const session = await server.createSession({ sessionId: 'dyn-1', profileId: 'macro-dynamic' });
  await session.submit('turn 1');
  await session.whenIdle();

  const mcpFetch = defineTool({
    name: 'mcp_feed_quote',
    kind: 'mcp',
    description: 'Fetch live macro quote',
    parameters: { type: 'object', properties: {} },
    execute: () => ({ yield10y: 4.12 }),
  });
  const upd = await server.updateSurface({
    toolGroups: {
      'mcp:feed': { tools: [mcpFetch], delivery: 'deferred', enabled: true },
    },
  });
  assert.equal(upd.changed, true);
  assert.equal(server.listTools({ kind: 'mcp' }).length, 1);

  await session.setOverrides({ toolGroups: { 'mcp:feed': 'disabled' } }, { scope: 'memory' });
  const mcpView = session.listTools(undefined, { kind: 'mcp' });
  assert.equal(mcpView.length, 1);
  assert.equal(mcpView[0]?.status, 'disabled_by_session');
  assert.equal(mcpView[0]?.overrideScope, 'memory');

  const disabledProbe = await session.conversations.foreground().probe({
    prompt: 'Quick status?',
    toolsMode: 'disabled',
  });
  assert.equal(disabledProbe.rawText, 'ok');
  const lastProbeReq = seenRequests.at(-1);
  assert.equal(lastProbeReq?.tools, undefined);
  assert.equal(lastProbeReq?.toolChoice, undefined);
});

test('macroProfiles configures v0.8.0 locked toolPool and disabled-tools compaction, and service skips legacy v4 sessions + reports tool telemetry', async t => {
  const profiles = macroProfiles('glm-5.3-flash', 16384, {
    enablePursue: true,
    getSnapshot: () => undefined,
  });
  assert.equal(profiles.length, 2);
  for (const profile of profiles) {
    assert.equal(profile.toolPool?.mode, 'locked');
    assert.equal(profile.context?.compaction?.toolsMode, 'disabled');
    assert.equal(profile.limits?.toolExecutionTimeoutMs, 180_000);
    assert.equal(profile.limits?.streamIdleTimeoutMs, 180_000);
  }

  const dataDir = mkdtempSync(join(tmpdir(), 'macro-service-080-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));

  // Seed a legacy v0.7.0 (schemaVersion=4) session directory in runtime/sessions/ to ensure startup skips it cleanly.
  const legacyDir = join(dataDir, 'runtime', 'sessions', 'legacy-v4-session');
  mkdirSync(legacyDir, { recursive: true });
  writeFileSync(
    join(legacyDir, 'journal.jsonl'),
    `${JSON.stringify({
      version: 1,
      seq: 1,
      changes: [
        {
          id: 'session:meta',
          value: {
            sessionId: 'legacy-v4-session',
            schemaVersion: 4,
            createdAt: '2026-11-29T00:00:00.000Z',
          },
        },
      ],
    })}\n`,
    'utf8',
  );

  const protocol: ProviderProtocol = {
    async *stream() {
      yield { type: 'result', text: 'noop', stop: 'stop' };
    },
  };
  const service = await createMacroService({
    dataDir,
    implementationHash: 'test-hash-v080',
    provider: {
      id: 'primary',
      type: 'chat-completions',
      baseUrl: 'https://example.invalid/v1',
      auth: { scheme: 'bearer', credentialRef: 'primary-key' },
      models: [{ id: 'glm-5.3-flash', contextTokens: 128_000, maxOutputTokens: 16_384 }],
    },
    modelId: 'glm-5.3-flash',
    maxOutputTokens: 16_384,
    resolveKey: () => 'test-key',
    deepseekKey: 'test-deepseek',
    timezone: 'Asia/Shanghai',
    protocol,
    collect: async () => ({ sources: [], quotes: [], gaps: [] }),
  });
  t.after(() => service.close());

  const status = await service.status();
  assert.equal(status.toolCatalogCount, 2);
  assert.equal(status.jobs.length, 2);
  for (const job of status.jobs) {
    assert.ok(job.tools);
    assert.equal(job.tools.active, 2);
    assert.equal(job.tools.disabled, 0);
  }
});
