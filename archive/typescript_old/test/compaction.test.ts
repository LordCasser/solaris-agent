import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ModelError, createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { ModelPayload, ModelResult } from '../src/index.js';
import { readPayload } from '../src/core/context/history.js';
import { estimateInputTokens } from '../src/llm/protocol.js';
import { compactSetup, compactChannel, compactEndpoint, seed, isSummary, summaryText, longAnswer } from './compaction-fixture.js';
import { setup, values, role, query, deferred } from './workflow-fixture.js';

test('blocking compaction preserves exact inputs, recent raw history and frozen source requests across rolling summaries',async t=>{
  const answers:ModelPayload[]=[],summaries:ModelPayload[]=[];
  let overflowed=false;
  const f=await compactSetup(t,{protocol:{async *stream(r){
    if(!isSummary(r.payload)&&r.payload.messages.at(-1)?.content==='question 6; keep this exact constraint'&&!overflowed){overflowed=true;throw new ModelError('context-overflow');}
    (isSummary(r.payload)?summaries:answers).push(r.payload);
    yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop',usage:{input:123,output:45},finalFields:['input', 'output']};
  }}});
  const s=await f.create();await seed(s,8);
  assert.ok(summaries.length>=2);
  assert.ok(summaries.every(payload=>!payload.tools&&payload.maxOutputTokens===256));
  assert.ok(!JSON.stringify(summaries[0]).includes('question 3; keep this exact constraint'));
  assert.ok(!JSON.stringify(summaries[0]).includes('question 4; keep this exact constraint'));
  assert.ok(summaries.slice(1).some(payload=>JSON.stringify(payload).includes('Historical summary')));
  const last=answers.at(-1)!;
  for(let index=0;index<8;index++)assert.equal(last.messages.filter(m=>m.content.includes(`question ${index}; keep this exact constraint`)).length,1);
  assert.equal(last.messages.at(-1)?.content,'question 7; keep this exact constraint');
  assert.ok(last.messages.some(m=>m.role==='assistant'&&m.content===longAnswer));
  assert.ok(last.messages.some(m=>m.content.includes('此摘要仅描述被替换历史')));
  assert.equal((await s.messages()).items.length,16);
  const records=await f.records(s.sessionId),compactions=values(records,'compaction:');
  assert.equal(compactions.length,summaries.length);assert.ok(compactions.every(range=>range.replacement));
  for(const range of compactions) {
    const source=records.get(`request:${range.source}`),replacement=records.get(`request:${range.replacement}`);
    assert.equal(source.compactionAttempted,true);assert.equal(replacement.compactionAttempted,true);
    assert.ok(replacement.estimatedInputTokens<source.estimatedInputTokens);
    assert.ok(!JSON.stringify(readPayload(records,source.payload)).includes('question 7; keep this exact constraint'));
    assert.equal(records.get(`request:${range.summary}`).purpose,'summary');
  }
  assert.ok(values(records,'attempt:').filter(attempt=>compactions.some(range=>attempt.requestRef===range.summary)).every(attempt=>attempt.usage.input===123&&attempt.finalFields.includes('input')));
  const usage=await s.usage();assert.equal(usage.byPurpose.find(row=>row.purpose==='summary')!.usage.attempts,summaries.length);
  assert.equal(usage.totals.attempts,answers.length+summaries.length+1); // one registered provider overflow
  assert.equal(usage.totals.tokens.input.observed,123*(answers.length+summaries.length));
  const scopes=await Promise.all(Array.from({length:8},(_,index)=>s.usage({requestId:`q${index}`})));
  assert.equal(scopes.reduce((total,scope)=>total+scope.totals.attempts,0),usage.totals.attempts);

});

test('summary errors retry only within their own two attempts and do not spend the reserved answer attempt',async t=>{
  for(const succeed of [true,false]) {
    let calls=0;const payloads:ModelPayload[]=[];
    const f=await compactSetup(t,{protocol:{async *stream(r){
      if(isSummary(r.payload)) {payloads.push(r.payload);calls++;if(!succeed||calls===1)throw new ModelError('transport',true);}
      yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};
    }}});
    const s=await f.create();await seed(s);
    const result=await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait();
    assert.equal(result.status,succeed?'completed':'failed');assert.equal(calls,2);assert.deepEqual(payloads[0],payloads[1]);
    const records=await f.records(s.sessionId),range=values(records,'compaction:')[0];
    assert.equal(values(records,'attempt:').filter(attempt=>attempt.requestRef===range.source).length,0);
    assert.equal((records.get('conversation:main') as any).turn.modelCalls,1);
  }
});

test('provider overflow shares one compaction opportunity and preserves the remaining answer attempt budget',async t=>{
  for(const mode of ['success','overflow','transport','exhausted'] as const) {
    let active=false,answers=0,summaries=0;
    const channel=compactChannel();
    const f=await compactSetup(t,{channels:[defineInteractiveChannel({...(({kind,...config})=>config)(channel),limits:{timeoutMs:20_000,maxAttempts:mode==='exhausted'?1:2}})],protocol:{async *stream(r){
      if(isSummary(r.payload)){summaries++;yield {type:'result',text:summaryText,stop:'stop'};return;}
      if(active){answers++;if(answers===1||mode==='overflow')throw new ModelError('context-overflow');if(mode==='transport')throw new ModelError('transport',true);}
      yield {type:'result',text:longAnswer,stop:'stop'};
    }}});
    const s=await f.create();await seed(s,2);active=true;
    const result=await(await s.submit({branchId:'main',requestId:'q2',content:'next'})).wait();
    assert.equal(result.status,mode==='success'?'completed':'failed');assert.equal(summaries,mode==='exhausted'?0:1);assert.equal(answers,mode==='exhausted'?1:2);
    if(mode!=='exhausted') {
      const records=await f.records(s.sessionId),range=values(records,'compaction:')[0];
      assert.equal(records.get(`request:${range.replacement}`).attemptLimit,1);
      assert.equal(values(records,'attempt:').filter(attempt=>attempt.requestRef===range.source).length,1);
      assert.equal(values(records,'attempt:').filter(attempt=>attempt.requestRef===range.replacement).length,1);
    }
  }
});

test('invalid or non-shrinking summary candidates fail once without adopting or dispatching tools',async t=>{
  const candidates:ModelResult[]=[
    {text:'',stop:'stop'}, {text:'missing sections',stop:'stop'}, {text:summaryText,stop:'length'},
    {text:summaryText,stop:'tools',toolCalls:[{id:'fake',name:'query',arguments:'{}'}]},
    {text:summaryText+'\n[ref:missing-entry]',stop:'stop'},
    {text:summaryText+'\n'+ 'x'.repeat(16_000),stop:'stop'},
  ];
  for(const candidate of candidates) {
    let calls=0;
    const f=await compactSetup(t,{protocol:{async *stream(r){if(isSummary(r.payload)){calls++;yield {type:'result',...candidate};}else yield {type:'result',text:longAnswer,stop:'stop'};}}});
    const s=await f.create();await seed(s);const before=await f.records(s.sessionId);
    assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait(),{status:'failed',code:'context-budget'});
    const after=await f.records(s.sessionId);assert.equal(calls,1);
    assert.equal(values(after,'compaction:')[0].replacement,undefined);
    assert.equal(after.get('conversation:main').compaction,before.get('conversation:main').compaction);
    assert.equal(values(after,'call:').length,0);
  }
});

test('the complete replacement includes retained original inputs and the current input in its budget',async t=>{
  let summaries=0;
  const f=await compactSetup(t,{protocol:{async *stream(r){if(isSummary(r.payload))summaries++;yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}}});
  const s=await f.create();await seed(s);
  const input='do not drop this constraint: '+ 'y'.repeat(12_000);
  assert.deepEqual(await(await s.submit({branchId:'main',requestId:'large',content:input})).wait(),{status:'failed',code:'context-budget'});
  assert.equal(summaries,1);assert.equal(values(await f.records(s.sessionId),'compaction:')[0].replacement,undefined);
  assert.equal((await s.messages()).items.at(-1)?.content,input);
});

test('an oversized summary source fails before sampling and never recursively summarizes',async t=>{
  let summaries=0;
  const f=await compactSetup(t,{protocol:{async *stream(r){if(isSummary(r.payload))summaries++;yield {type:'result',text:isSummary(r.payload)?summaryText:'answer '+ 'n\n'.repeat(1300),stop:'stop'};}}});
  const s=await f.create();await seed(s);
  assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait(),{status:'failed',code:'context-budget'});
  assert.equal(summaries,0);
});

test('keepRecentTokens is validated against each role input budget at assembly',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-budget-config-'));t.after(()=>rm(dataDir,{recursive:true,force:true}));
  for(const keepRecentTokens of [0,4744,5000]) {
    await assert.rejects(async()=>createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},providers:[compactEndpoint],channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:{...role,context:{headroomTokens:0,keepRecentTokens}}})],authorize:()=>true,resolveCredential:()=> 'test'}));
  }
});

test('workflow tool investigation compacts only closed call/receipt groups and retains its internal initial task',async t=>{
  let business=0,summaries=0;
  const task='internal investigation task; retain this exact scope';
  const channel=defineWorkflowChannel({name:'investigation',version:'1',tools:['query'],execute:{configurations:{worker:{...role,tools:['query'],context:{headroomTokens:0,keepRecentTokens:500}}},initial:()=>null,async advance(_c,ctx){const r=await ctx.investigate('case','worker',task);if(r.status==='completed')await ctx.finish(('value' in r.candidate?(r.candidate.value as {text:string}).text:''));}},readOutput:t=>t});
  const sent:ModelPayload[]=[];
  const f=await setup(t,{channels:[channel],providers:[compactEndpoint],registeredTools:[defineTool({...query(),execute:()=>({data:'evidence '+ 'x'.repeat(3500)})})],protocol:{async *stream(r){
    sent.push(r.payload);
    if(isSummary(r.payload)){summaries++;yield {type:'result',text:summaryText+'\n[ref:call1]',stop:'stop'};return;}
    business++;
    if(business<=5)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:`call${business}`,name:'query',arguments:'{"caseId":"42"}'}]};
    else yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:'{"text":"done"}'}]};
  }}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'case',content:'case'})).wait(),{status:'completed',output:'done'});
  assert.ok(summaries>=1);
  assert.ok(sent.some(payload=>payload.messages.some(m=>m.content.includes('Initial task source: internal workflow investigation'))));
  for(const payload of sent.filter(p=>!isSummary(p))) {
    assert.ok(payload.messages.some(m=>m.content===task));
    const pending=new Set<string>();
    for(const message of payload.messages){if(message.role==='assistant')for(const call of message.toolCalls??[])pending.add(call.id);if(message.role==='tool')assert.equal(pending.delete(message.callId),true);}
    assert.equal(pending.size,0);
  }
  assert.equal(values(await f.records(s.sessionId),'call:').length,6);
});

test('a complete replacement exactly at the input budget is rejected',async t=>{
  let exact=0;
  const f=await compactSetup(t,{protocol:{async *stream(r){
    if(isSummary(r.payload)) {
      const records=await f.records(s.sessionId),range=values(records,'compaction:')[0];
      const source=records.get(`request:${range.source}`),summary=records.get(`request:${range.summary}`);
      const candidate=new Map(records);candidate.set(`compaction:${range.source}`,{...range,replacement:'candidate'});
      candidate.set(`request:${range.summary}`,{...summary,result:{text:summaryText,stop:'stop'}});
      const payload={...source.payload,history:{...source.payload.history,compaction:range.source}};
      const initial=estimateInputTokens(readPayload(candidate,payload));
      const text=summaryText+'x'.repeat((4744-initial)*3);
      candidate.set(`request:${range.summary}`,{...summary,result:{text,stop:'stop'}});
      exact=estimateInputTokens(readPayload(candidate,payload));
      yield {type:'result',text,stop:'stop'};
    }else yield {type:'result',text:longAnswer,stop:'stop'};
  }}});
  const s=await f.create();await seed(s);
  assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait(),{status:'failed',code:'context-budget'});
  assert.equal(exact,4744);assert.equal(values(await f.records(s.sessionId),'compaction:')[0].replacement,undefined);
});

test('summary output reservation is capped at 4096 without changing the answer reservation',async t=>{
  let active=false,overflowed=false,limit=0;
  const f=await compactSetup(t,{channels:[defineInteractiveChannel({name:'investigation',version:'1',conversation:{...role,sampling:{maxOutputTokens:8192},context:{headroomTokens:0,keepRecentTokens:500}}})],providers:[{...compactEndpoint,models:[{id:'text',contextTokens:40000,maxOutputTokens:8192}]}],protocol:{async *stream(r){
    if(isSummary(r.payload)){limit=r.payload.maxOutputTokens;yield {type:'result',text:summaryText,stop:'stop'};return;}
    assert.equal(r.payload.maxOutputTokens,8192);
    if(active&&!overflowed){overflowed=true;throw new ModelError('context-overflow');}
    yield {type:'result',text:longAnswer,stop:'stop'};
  }}});
  const s=await f.create();await seed(s,2);active=true;
  assert.equal((await(await s.submit({branchId:'main',requestId:'next',content:'next'})).wait()).status,'completed');assert.equal(limit,4096);
});

test('execution revocation during summary prevents adoption and preserves the old context',async t=>{
  let allowed=true;
  const f=await compactSetup(t,{authorize:a=>a.action==='execute'?allowed:true,protocol:{async *stream(r){if(isSummary(r.payload))allowed=false;yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}}});
  const s=await f.create();await seed(s);
  assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait(),{status:'failed',code:'authorization-revoked'});
  const records=await f.records(s.sessionId);assert.equal(values(records,'compaction:')[0].replacement,undefined);assert.equal(records.get('conversation:main').compaction,undefined);
});

test('the original deadline cancels a non-cooperative summary without adopting its late candidate',async t=>{
  const release=deferred();
  const {kind:_,...config}=compactChannel();
  const f=await compactSetup(t,{channels:[defineInteractiveChannel({...config,limits:{timeoutMs:300}})],protocol:{async *stream(r){if(isSummary(r.payload))await release.promise;yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}}});
  const s=await f.create();await seed(s);
  const result=await(await s.submit({branchId:'main',requestId:'q4',content:'next'})).wait();release.resolve();
  assert.deepEqual(result,{status:'cancelled',code:'deadline'});assert.equal(values(await f.records(s.sessionId),'compaction:')[0].replacement,undefined);
});

test('adoption committed before cancellation remains adopted while cancellation stops the replacement request',async t=>{
  const adopted=deferred(),release=deferred();let summaries=0,after=false,answers=0;
  const f=await compactSetup(t,{protocol:{async *stream(r){if(isSummary(r.payload))summaries++;else if(after)answers++;yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}}});
  const s=await f.create();await seed(s);after=true;
  const stored=(s as any).stored,commit=stored.commit.bind(stored);let waiting=false;
  stored.commit=async(make:any)=>{const seq=await commit(make);if(!waiting&&values(stored.records,'compaction:').some(range=>range.replacement)){waiting=true;adopted.resolve();await release.promise;}return seq;};
  const receipt=await s.submit({branchId:'main',requestId:'q4',content:'next'});await adopted.promise;
  const cancellation=s.cancel({branchId:'main'});release.resolve();assert.equal((await cancellation).status,'cancelled');assert.equal((await receipt.wait()).status,'cancelled');
  const records=await f.records(s.sessionId),range=values(records,'compaction:')[0];
  assert.ok(range.replacement);assert.equal(records.get('conversation:main').compaction,range.source);
  assert.equal(records.get(`request:${range.replacement}`).stop.status,'cancelled');assert.equal(summaries,1);assert.equal(answers,0);
});
