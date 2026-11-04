import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { ModelError, defineWorkflowChannel } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import { summaryPayload } from '../src/core/context/compaction.js';
import { compactSetup, seed, isSummary, compactEndpoint, longAnswer } from './compaction-fixture.js';
import { setup, role, values } from './workflow-fixture.js';

test('finish invalidates the workflow invocation before a later request can create orphan work', async t => {
  let staleCode: string | undefined;
  const channel = defineWorkflowChannel({
    name: 'investigation', version: '1', readOutput: text => text,
    execute: {
      configurations: { writer: role }, initial: () => null,
      async advance(_checkpoint: null, context: WorkflowContext) {
        await context.finish('finished candidate');
        try { await context.request('late-request', 'writer', 'must not be dispatched'); }
        catch (error) { staleCode = (error as { code?: string }).code; }
      },
    },
  });
  const f = await setup(t, { channels: [channel] });
  const session = await f.create();
  const receipt = await session.submit({branchId:'main', requestId: 'finished', content: 'task' });
  assert.deepEqual(await receipt.wait(), { status: 'completed', output: 'finished candidate' });
  assert.equal(staleCode, 'stale-invocation');
  const records = await f.records(session.sessionId);
  assert.equal(values(records, 'request:w:').length, 0);
  assert.equal(values(records, 'conversation:').length, 0);
  const workflow = records.get('workflow') as Record<string, unknown>;
  assert.equal(workflow.candidate, 'finished candidate');
  assert.equal(workflow.active, undefined);
});

test('nonretryable and exhausted summary attempts finish with context-budget', async t => {
  for (const [failure, expectedCalls] of [['model-auth', 1], ['transport', 2]] as const) {
    let active = false, answerCalls = 0, summaryCalls = 0;
    const f = await compactSetup(t, { providers: [{ ...compactEndpoint, models: [{ id: 'text', contextTokens: 20_000, maxOutputTokens: 1024 }] }], protocol: { async *stream(request) {
      if (isSummary(request.payload)) {
        summaryCalls++;
        throw new ModelError(failure, failure === 'transport');
      }
      if (active && answerCalls++ === 0) throw new ModelError('context-overflow');
      yield { type: 'result', text: longAnswer, stop: 'stop' };
    } } });
    const session = await f.create();
    await seed(session, 2);
    active = true;
    const result = await (await session.submit({branchId:'main', requestId: 'trigger', content: 'trigger compaction' })).wait();
    assert.deepEqual(result, { status: 'failed', code: 'context-budget' });
    assert.equal(answerCalls, 1);
    assert.equal(summaryCalls, expectedCalls);
  }
});

test('summary payload keeps the selected history range aligned when earlier notes are present', () => {
  const id = randomUUID();
  const records = new Map<string, unknown>([
    ['init', { owner: { id: 'owner' }, kind: 'interactive' }],
    [`message:${id}:0`, { role: 'user', content: 'older message' }],
    [`message:${id}:1`, { role: 'assistant', content: 'older answer' }],
    [`message:${id}:2`, { role: 'user', content: 'selected message' }],
    [`conversation:main`, { id, key: 'main' }],
  ]);
  const payload = {
    model: 'text', maxOutputTokens: 128,
    history: { id, count: 3, notes: [{ before: 1, content: 'historical note before selected range' }] },
  };
  const summary = summaryPayload(records, payload, { from: 2, to: 3 });
  const material = JSON.parse(summary.messages[1].content.split('\n', 2)[1]);
  assert.deepEqual(material.messages.map((message: { content: string }) => message.content), ['selected message']);
  assert.equal(material.messages.some((message: { content: string }) => message.content === 'older message'), false);
  assert.equal(summary.messages[1].content.includes('historical note before selected range'), false);
});

test('summary source retains reasoning blocks without duplicating body text',()=>{
  const id=randomUUID();
  const records=new Map<string,unknown>([
    ['init',{owner:{id:'owner'},kind:'interactive'}],[`conversation:main`,{id,key:'main'}],
    [`message:${id}:0`,{role:'user',content:'question'}],
    [`message:${id}:1`,{role:'assistant',content:'body answer',blocks:[{type:'text',text:'body answer'},{type:'reasoning',text:'provider reasoning'}]}],
  ]);
  const summary=summaryPayload(records,{model:'text',maxOutputTokens:128,history:{id,count:2}},{from:0,to:2});
  const material=JSON.parse(summary.messages[1].content.split('\n',2)[1]);
  const assistant=material.messages.find((message:{role:string})=>message.role==='assistant');
  assert.equal(assistant.content,'body answer');
  assert.deepEqual(assistant.blocks,[{type:'reasoning',text:'provider reasoning'}]);
  assert.equal(JSON.stringify(assistant).includes('body answer'),true);
  assert.deepEqual(assistant.blocks.filter((block:{type:string})=>block.type==='text'),[]);
});
