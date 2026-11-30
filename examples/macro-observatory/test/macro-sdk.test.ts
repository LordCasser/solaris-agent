import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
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
import { budgetedChatCompletions, type ModelEvent } from '../src/macro/protocol.js';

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
});
