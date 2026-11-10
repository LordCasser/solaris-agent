import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { defineLoopChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { Channel, ModelPayload } from '../src/index.js';
import { readHistory, readPayload } from '../src/core/context/history.js';
import { setup, role, query, endResult, values, owner, deferred, until } from './workflow-fixture.js';
import { compactEndpoint, isSummary, summaryText } from './compaction-fixture.js';

const feedback='Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.';
function investigation(options:{limits?:Record<string,number>;deadlineAt?:number;compact?:boolean;loop?:boolean}={}):Channel {
  const config={name:'investigation',version:'1',tools:['query'],limits:{timeoutMs:20_000,...options.limits},readOutput:(text:string)=>text,
    execute:{configurations:{worker:{...role,tools:['query'],...(options.compact?{context:{headroomTokens:0,keepRecentTokens:500}}:{})}},initial:()=>null,async advance(_:unknown,ctx:any){
      const result=await ctx.investigate('child','worker',ctx.input,options.deadlineAt);
      if(result.status==='completed')await ctx.finish(result.candidate.value.text);
    }}};
  return options.loop?defineLoopChannel({...config,intervalMs:100_000}):defineWorkflowChannel(config);
}
const lookup={type:'result' as const,text:'',stop:'tools' as const,toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};
const text=(body='candidate')=>({type:'result' as const,text:body,stop:'stop' as const});

for(const beforeTool of [true,false])test(`plain stop ${beforeTool?'before':'after'} native handoff continues with existing evidence and end`,async t=>{
  let samples=0,executions=0;const sent:ModelPayload[]=[];
  const responses=beforeTool?[text(),lookup,endResult('done')]:[lookup,text(),endResult('done')];
  const f=await setup(t,{channels:[investigation()],registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:'saved evidence'};}})],protocol:{async *stream(r){sent.push(r.payload);yield responses[samples++];}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait(),{status:'completed',output:'done'});
  assert.equal(samples,3);assert.equal(executions,1);
  const corrected=sent[beforeTool?1:2];assert.deepEqual(corrected.messages.slice(-2),[{role:'assistant',content:'candidate',blocks:[{type:'text',text:'candidate'}]},{role:'system',content:feedback}]);
  assert.equal(corrected.messages.filter(m=>m.role==='user').length,1);
  const records=await f.records(s.sessionId),c=records.get('conversation:child');
  assert.equal(c.turn.modelCalls,3);assert.equal(c.turn.toolCalls,2);assert.equal(c.ownerSubmissionId,records.get('input').submissionId);
  assert.deepEqual((await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items.map(f=>f.name),['query','end']);
  assert.ok(values(records,'request:').some(r=>r.result?.text==='candidate'&&r.result.stop==='stop'));
});

test('multiple omissions including empty text keep full results without empty assistant messages',async t=>{
  const bodies=['first','',' \n\t','last'];let samples=0;
  const f=await setup(t,{channels:[investigation()],protocol:{async *stream(){yield samples<bodies.length?text(bodies[samples++]):(samples++,endResult('done'));}}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait()).status,'completed');
  const records=await f.records(s.sessionId),c=records.get('conversation:child'),history=readHistory(records,{id:c.id,count:c.messageCount});
  assert.deepEqual(history.filter(m=>m.role==='assistant'&&!m.toolCalls).map(m=>m.content),['first','last']);
  assert.equal(history.filter(m=>m.content===feedback).length,4);assert.equal(samples,5);
  assert.deepEqual(values(records,'request:').filter(r=>r.result?.stop==='stop').map(r=>r.result.text),bodies);
});

test('the last model slot may preserve a correction but cannot grant a new slot or revive after reopen',async t=>{
  let samples=0;const f=await setup(t,{channels:[investigation({limits:{maxModelCalls:2}})],protocol:{async *stream(){samples++;yield text();}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait(),{status:'failed',code:'model-call-limit'});
  const before=await f.records(s.sessionId),c=before.get('conversation:child');assert.equal(c.turn.modelCalls,2);assert.equal(samples,2);
  assert.equal(readHistory(before,{id:c.id,count:c.messageCount}).filter(m=>m.content===feedback).length,2);
  await f.core.close();const core=await f.open();const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  await reopened.resume();assert.deepEqual(await reopened.submission('q').wait(),{status:'failed',code:'model-call-limit'});assert.equal(samples,2);
});

test('stop carrying tool calls is invalid output and creates neither correction nor tool execution',async t=>{
  let samples=0;const f=await setup(t,{channels:[investigation()],protocol:{async *stream(){samples++;yield {...lookup,stop:'stop'};}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait(),{status:'failed',code:'invalid-output'});assert.equal(samples,1);
  const records=await f.records(s.sessionId);assert.equal(values(records,'call:').length,0);assert.ok(!values(records,'message:').some(m=>m.content===feedback));
});

for(const boundary of ['result','correction','request'] as const)test(`recovery at ${boundary} preserves the old result, correction and successful tool once`,async t=>{
  let samples=0,executions=0;
  const f=await setup(t,{channels:[investigation()],registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:'saved'};}})],protocol:{async *stream(){yield [lookup,text('saved candidate'),endResult('done')][samples++];}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),lines=(await readFile(file,'utf8')).trim().split('\n');
  const point=lines.findIndex(line=>JSON.parse(line).changes.some((change:any)=>boundary==='result'?change.id.startsWith('request:')&&change.value.resultBody&&change.value.purpose==='answer'&&change.value.result?.stop==='stop':boundary==='correction'?change.id.startsWith('message:')&&change.value.content===feedback:change.id==='conversation:child'&&change.value.turn.modelCalls===3&&change.value.turn.request));
  assert.ok(point>=0);const row=JSON.parse(lines[point]);
  if(boundary==='correction')assert.ok(row.changes.some((c:any)=>c.id==='conversation:child'&&!c.value.turn.request&&!c.value.turn.terminal));
  await writeFile(file,lines.slice(0,point+1).join('\n')+'\n');
  const before=await f.records(s.sessionId),old=values(before,'request:').find(r=>r.result?.text==='saved candidate');
  const core=await f.open({protocol:{async *stream(r){samples++;assert.equal(r.payload.messages.filter(m=>m.content===feedback).length,1);assert.ok(r.payload.messages.some(m=>m.role==='tool'&&m.content.includes('saved')));yield endResult('done');}}});
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await reopened.resume();assert.deepEqual(await reopened.submission('q').wait(),{status:'completed',output:'done'});
  const after=await f.records(s.sessionId),c=after.get('conversation:child');assert.deepEqual(after.get(`request:${old.requestRef}`),old);assert.equal(samples,4);assert.equal(executions,1);
  assert.equal(readHistory(after,{id:c.id,count:c.messageCount}).filter(m=>m.content===feedback).length,1);assert.equal(c.turn.deadlineAt,before.get('conversation:child').turn.deadlineAt);assert.equal(c.turn.modelCalls,3);
});

for(const outcome of ['unknown','revoke','cancel','close','child-deadline'] as const)test(`${outcome} while saved-result authorization waits cannot commit a late correction`,async t=>{
  const entered=deferred(),release=deferred();let stored:any,hold=true,samples=0;
  const base=Date.now();if(outcome==='child-deadline')t.mock.timers.enable({apis:['Date'],now:base});
  const f=await setup(t,{channels:[investigation({...(outcome==='child-deadline'?{deadlineAt:base+1000}:{})})],authorize:async access=>{
    if(access.action==='execute'&&hold&&stored&&values(stored.records,'request:').some(r=>r.result?.text==='held')){hold=false;entered.resolve();await release.promise;return outcome==='unknown'?'unknown':outcome==='revoke'?false:true;}return true;
  },protocol:{async *stream(){samples++;yield samples===1?text('held'):endResult('done');}}});
  const s=await f.create();stored=(s as any).stored;const receipt=await s.submit({branchId:'main',requestId:'q',content:'scope'});await entered.promise;
  let pending:Promise<unknown>|undefined;
  if(outcome==='cancel')pending=s.cancel({branchId:'main'});
  if(outcome==='close')pending=s.close();
  if(outcome==='child-deadline')t.mock.timers.tick(1000);
  release.resolve();await pending;
  if(outcome==='unknown')await until(async()=> (await s.findInput('q'))?.status==='blocked');
  else if(outcome!=='close')assert.deepEqual(await receipt.wait(),outcome==='revoke'?{status:'failed',code:'authorization-revoked'}:{status:'cancelled',code:outcome==='cancel'?'cancelled':'deadline'});
  const before=await f.records(s.sessionId);assert.ok(!values(before,'message:').some(m=>m.content===feedback));assert.equal(samples,1);
  if(outcome==='unknown'||outcome==='close'){
    await s.resume();assert.deepEqual(await receipt.wait(),{status:'completed',output:'done'});assert.equal(samples,2);
    const after=await f.records(s.sessionId);assert.equal(values(after,'message:').filter(m=>m.content===feedback).length,1);assert.equal(after.get('conversation:child').turn.deadlineAt,before.get('conversation:child').turn.deadlineAt);
  }
});

test('correction history remains eligible for bounded compaction with frozen end instructions',async t=>{
  let business=0,summaries=0;const sent:ModelPayload[]=[];
  const f=await setup(t,{channels:[investigation({compact:true})],providers:[compactEndpoint],protocol:{async *stream(r){
    sent.push(r.payload);if(isSummary(r.payload)){summaries++;yield text(summaryText);return;}
    business++;yield business<=5?text('unsubmitted candidate '+ 'x'.repeat(3500)):endResult('done');
  }}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'exact original task'})).wait(),{status:'completed',output:'done'});
  assert.ok(summaries>=1);assert.equal(business,6);
  for(const payload of sent.filter(p=>!isSummary(p))){assert.match(payload.messages[0].content,/must call end/);assert.ok(payload.tools?.some(t=>t.name==='end'));assert.equal(payload.messages.filter(m=>m.content==='exact original task').length,1);}
  const records=await f.records(s.sessionId),ranges=values(records,'compaction:');assert.ok(ranges.every(r=>r.replacement));
  assert.ok(ranges.some(r=>readPayload(records,records.get(`request:${r.source}`).payload).messages.some(m=>m.content===feedback)));
  assert.equal(values(records,'call:').length,1);assert.equal(values(records,'message:').filter(m=>m.content===feedback).length,5);
});

test('loop investigations inherit ordinary-stop correction without adding an input',async t=>{
  let samples=0;const f=await setup(t,{channels:[investigation({loop:true})],protocol:{async *stream(){yield ++samples===1?text():endResult('done');}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait(),{status:'completed',output:'done'});assert.equal(samples,2);assert.equal((await s.listInputs()).items.length,1);await s.cancel({branchId:'main'});
});

test('correction history counts toward the next complete context budget without extra sampling',async t=>{
  let samples=0;const f=await setup(t,{channels:[investigation({compact:true})],providers:[compactEndpoint],protocol:{async *stream(){samples++;yield text('x'.repeat(16_000));}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait(),{status:'failed',code:'context-budget'});assert.equal(samples,1);
  const records=await f.records(s.sessionId),c=records.get('conversation:child');
  assert.equal(c.turn.modelCalls,2);assert.equal(values(records,'message:').filter(m=>m.content===feedback).length,1);assert.equal(values(records,'call:').length,0);
});

test('an already saved missing-end-call terminal remains final under explicit recovery',async t=>{
  let stored:any,unknown=true,samples=0;
  const f=await setup(t,{channels:[investigation()],authorize:access=>access.action==='execute'&&unknown&&stored&&values(stored.records,'request:').some(r=>r.result?.text==='legacy')?'unknown':true,protocol:{async *stream(){samples++;yield text('legacy');}}});
  const s=await f.create();stored=(s as any).stored;await s.submit({branchId:'main',requestId:'q',content:'scope'});await until(async()=> (await s.findInput('q'))?.status==='blocked');
  await stored.stop('failed','missing-end-call');await f.core.close();unknown=false;
  const core=await f.open();const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await reopened.resume();
  assert.deepEqual(await reopened.submission('q').wait(),{status:'failed',code:'missing-end-call'});assert.equal(samples,1);assert.ok(!values(await f.records(s.sessionId),'message:').some(m=>m.content===feedback));
});

for(const position of [1,2])for(const permission of [false,'unknown'] as const)test(`child deadline wins over ${permission} at saved-result authorization ${position===1?'return':'adoption'}`,async t=>{
  const base=Date.now();t.mock.timers.enable({apis:['Date'],now:base});
  const entered=deferred(),release=deferred();let stored:any,savedChecks=0,samples=0;
  const f=await setup(t,{channels:[investigation({deadlineAt:base+1000})],authorize:async access=>{
    if(access.action==='execute'&&stored&&values(stored.records,'request:').some(r=>r.result?.text==='pending')&&++savedChecks===position){entered.resolve();await release.promise;return permission;}return true;
  },protocol:{async *stream(){samples++;yield text('pending');}}});
  const s=await f.create();stored=(s as any).stored;const receipt=await s.submit({branchId:'main',requestId:'q',content:'scope'});await entered.promise;
  const before=await f.records(s.sessionId),original=values(before,'request:').find(r=>r.result?.text==='pending');
  t.mock.timers.tick(1000);release.resolve();assert.deepEqual(await receipt.wait(),{status:'cancelled',code:'deadline'});
  const after=await f.records(s.sessionId);assert.deepEqual(after.get(`request:${original.requestRef}`),original);assert.equal(after.get('input').deadlineAt,before.get('input').deadlineAt);
  assert.equal(after.get('conversation:child').turn.modelCalls,1);assert.ok(!values(after,'message:').some(m=>m.content===feedback));assert.equal(samples,1);
  await s.resume();assert.deepEqual(await receipt.wait(),{status:'cancelled',code:'deadline'});assert.equal(samples,1);
});

test('a completed child remains available after its deadline while the parent recovers',async t=>{
  const base=Date.now();t.mock.timers.enable({apis:['Date'],now:base});let samples=0;
  const f=await setup(t,{channels:[investigation({deadlineAt:base+1000})],protocol:{async *stream(){samples++;yield endResult('saved');}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'scope'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),lines=(await readFile(file,'utf8')).trim().split('\n');
  const point=lines.findIndex(line=>JSON.parse(line).changes.some((c:any)=>c.id==='conversation:child'&&c.value.turn.terminal?.status==='completed'));assert.ok(point>=0);
  await writeFile(file,lines.slice(0,point+1).join('\n')+'\n');t.mock.timers.tick(1000);
  const core=await f.open();const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await reopened.resume();
  assert.deepEqual(await reopened.submission('q').wait(),{status:'completed',output:'saved'});assert.equal(samples,1);
});
