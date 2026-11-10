import test from 'node:test';
import crypto from 'node:crypto';
import { syncBuiltinESMExports } from 'node:module';
import { writeFileSync } from 'node:fs';
import assert from 'node:assert/strict';
import { readFile,writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { defineWorkflowChannel,defineTool,ServiceError } from '../src/index.js';
import type { ConversationConfig,ProviderProtocol,WorkflowContext,ToolFactValue } from '../src/index.js';
import { setup,role,owner,query,endResult,values,deferred,until } from './workflow-fixture.js';

const candidateText=(v:ToolFactValue)=>'value' in v?(v.value as {text:string}).text:'';
function channel(options:{tools?:string[];role?:ConversationConfig;adopt?:(ctx:WorkflowContext<any,any>)=>Promise<void>}={}) {
  return defineWorkflowChannel({name:'investigation',version:'1',tools:options.tools??[],limits:{timeoutMs:20_000},readOutput:text=>text,
    execute:{configurations:{worker:{...(options.role??role),tools:options.tools??[]}},initial:()=>null,async advance(_,ctx){
      const result=await ctx.investigate('child','worker',ctx.input);
      if(result.status==='working')return;
      const facts=await ctx.toolFacts({investigationRef:result.ref});
      assert.equal(facts.items.find(f=>f.callRef===result.callRef)?.outcome,'succeeded');
      await options.adopt?.(ctx);await ctx.finish(candidateText(result.candidate)||'large candidate');
    }}});
}

test('end is automatically frozen in prompt/schema and completes on the first sample',async t=>{
  let samples=0;
  const original={...role,end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
  const f=await setup(t,{channels:[channel({role:original})],registeredTools:[],protocol:{async *stream(r){samples++;assert.deepEqual(r.payload.tools?.map(t=>t.name),['end']);assert.match(r.payload.messages[0].content,/must call end/);yield endResult('candidate');}}});
  original.end.properties.text.type='number';
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'completed',output:'candidate'});assert.equal(samples,1);
  const page=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'});
  const child=values(await f.records(s.sessionId),'conversation:').find(value=>value.key==='child');
  assert.equal(page.items.length,1);assert.equal(page.items[0].name,'end');assert.equal(page.items[0].conversationId,child.id);assert.equal(page.items[0].investigationRef,'conversation:child');assert.deepEqual(page.items[0].arguments,{value:{text:'candidate'}});assert.deepEqual(page.items[0].evidence,page.items[0].arguments);
});

test('missing definition, invalid schema and all reserved end registrations fail before sampling',async t=>{
  assert.throws(()=>defineTool({...query(),name:'end'}),/reserved-tool-name/);
  assert.throws(()=>channel({role:{...role,end:{type:'string'}}}),/invalid-end-schema/);
  let samples=0;
  const {end,...withoutEnd}=role;
  const f=await setup(t,{channels:[channel({role:withoutEnd})],registeredTools:[],protocol:{async *stream(){samples++;yield endResult('bad');}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'missing-end-schema'});assert.equal(samples,0);
});

test('repeated ordinary model stops exhaust the original model budget',async t=>{
  let samples=0;const f=await setup(t,{channels:[channel()],registeredTools:[],protocol:{async *stream(){samples++;yield {type:'result',text:'I called everything',stop:'stop'};}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'model-call-limit'});assert.equal(samples,12);
  assert.deepEqual((await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items,[]);
});

for(const batch of ['mixed','multiple','invalid'] as const)test(`${batch} end calls receive closed errors before any side effects and correct within the original budget`,async t=>{
  let samples=0,executions=0;
  const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:'bad'};}})],protocol:{async *stream(){
    samples++;if(samples===2){yield endResult('correct');return;}
    const call={id:'end1',name:'end',arguments:batch==='invalid'?'{}':'{"text":"bad"}'};
    yield {type:'result',text:'',stop:'tools',toolCalls:batch==='mixed'?[{id:'query',name:'query',arguments:'{"caseId":"42"}'},call]:batch==='multiple'?[call,{...call,id:'end2'}]:[call]};
  }}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'completed',output:'correct'});assert.equal(samples,2);assert.equal(executions,0);
  const facts=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'});
  assert.ok(facts.items.slice(0,-1).every(f=>f.outcome==='not-executed'&&f.code===(batch==='invalid'?'invalid-tool-arguments':'end-exclusive-batch')));
  if(batch==='invalid')assert.equal(facts.items[0].arguments,undefined);
});

test('facts distinguish explicit failure, unknown result, invalid arguments and preserve a fixed paginated boundary',async t=>{
  let samples=0;const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[defineTool({...query(),execute:args=>{if(args.caseId==='unknown')throw new Error('connection lost');return {data:{error:'known'},isError:true};}})],protocol:{async *stream(){
    if(++samples>1){yield endResult('done');return;}
    yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'invalid',name:'query',arguments:'{}'},{id:'failed',name:'query',arguments:'{"caseId":"failed"}'},{id:'unknown',name:'query',arguments:'{"caseId":"unknown"}'}]};
  }}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  const first=await s.toolFacts({requestId:'q',investigationRef:'conversation:child',limit:1});assert.equal(first.items[0].outcome,'not-executed');
  const second=await s.toolFacts({requestId:'q',investigationRef:'conversation:child',cursor:first.cursor,limit:1});assert.equal(second.untilCommit,first.untilCommit);assert.equal(second.items[0].outcome,'failed');assert.equal(second.items[0].isError,true);
  const third=await s.toolFacts({requestId:'q',investigationRef:'conversation:child',cursor:second.cursor});assert.equal(third.items[0].outcome,'unknown');
  const older=await s.toolFacts({requestId:'q',investigationRef:'conversation:child',untilCommit:first.items[0].commitSeq});assert.equal(older.items.length,1);
  await assert.rejects(s.toolFacts({requestId:'q',investigationRef:'conversation:other'}),/investigation-forbidden/);
  await assert.rejects(s.toolFacts({requestId:'other',investigationRef:'conversation:child'}),/investigation-forbidden/);
});

test('large validated arguments and candidate use references and bounded UTF-8 reads after restart without execution',async t=>{
  let samples=0;const text='中文'.repeat(6000);
  const f=await setup(t,{channels:[channel()],registeredTools:[],maxModelOutputBytes:256,protocol:{async *stream(){samples++;yield endResult(text);}}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
  const original=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'});const fact=original.items[0];assert.ok(fact.arguments&&'ref' in fact.arguments);assert.ok(fact.evidence&&'ref' in fact.evidence);
  await f.core.close();let readable=true;
  const core=await f.open({authorize:a=>a.action!=='read'||readable,protocol:{async *stream(){throw new Error('must not sample');}}});
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.deepEqual(await reopened.toolFacts({requestId:'q',investigationRef:'conversation:child',untilCommit:original.untilCommit}),original);
  for(const field of ['arguments','evidence'] as const){let offset=0,full='';for(;;){const page=await reopened.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:fact.callRef,field,offset,maxBytes:997,untilCommit:original.untilCommit});assert.ok(Buffer.byteLength(page.text)<=997);assert.ok(!page.text.includes('�'));full+=page.text;offset=page.nextOffset;if(page.done)break;}assert.deepEqual(JSON.parse(full),{text});}
  readable=false;await assert.rejects(reopened.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:fact.callRef,field:'evidence',offset:0,maxBytes:99}),/forbidden/);assert.equal(samples,1);
});

test('custom prepared arguments over one MiB persist once and cold recovery reuses the parsed snapshot',async t=>{
  const entered=deferred(),release=deferred();let hold=false,parses=0,executions=0,samples=0;
  const expanded=defineTool({name:'expand',description:'Expand one value.',parameters:{type:'object',properties:{blob:{type:'string'}},required:['blob'],additionalProperties:false},
    parseArguments:value=>{parses++;return {blob:'p'.repeat(1_100_000)};},execute:args=>{executions++;return {data:{bytes:Buffer.byteLength(args.blob)}};}});
  const f=await setup(t,{channels:[channel({tools:['expand']})],registeredTools:[expanded],authorize:async access=>{
    if(hold&&access.action==='tool'&&access.tool?.name==='expand'&&access.tool.arguments!==undefined){hold=false;entered.resolve();await release.promise;}return true;
  },protocol:{async *stream({payload}){
    samples++;
    if(payload.messages.some(message=>message.role==='tool'))yield endResult('candidate');
    else if(payload.tools?.some(tool=>tool.name==='expand'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'expand-1',name:'expand',arguments:'{"blob":"small"}'}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create();hold=true;await s.submit({branchId:'main',requestId:'expanded',content:'x'});await entered.promise;
  const call=values(await f.records(s.sessionId),'call:').find(value=>value.name==='expand')!;
  assert.ok(call.preparedArtifact);assert.equal(call.prepared.blob.length,1_100_000);assert.equal(parses,1);assert.equal(executions,0);
  await f.core.close();release.resolve();
  const restored=await f.open(),reopened=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await reopened.resume();
  assert.deepEqual(await reopened.submission('expanded').wait(),{status:'completed',output:'candidate'});
  assert.equal(parses,1);assert.equal(executions,1);assert.equal(samples,2);
  const fact=(await reopened.toolFacts({requestId:'expanded',investigationRef:'conversation:child'})).items.find(value=>value.name==='expand')!;
  assert.ok(fact.arguments&&'ref' in fact.arguments);let offset=0,serialized='';
  for(;;){const page=await reopened.readToolValue({requestId:'expanded',investigationRef:'conversation:child',callRef:fact.callRef,field:'arguments',offset,maxBytes:4096});serialized+=page.text;offset=page.nextOffset;if(page.done)break;}
  assert.equal(JSON.parse(serialized).blob.length,1_100_000);
});

test('custom prepared argument expansion above maxArtifactBytes is terminal and not executed',async t=>{
  let parses=0,executions=0,samples=0;
  const expanded=defineTool({name:'expand',description:'Expand one value.',parameters:{type:'object',properties:{blob:{type:'string'}},required:['blob'],additionalProperties:false},
    parseArguments:()=>{parses++;return {blob:'p'.repeat(300_000)};},execute:()=>{executions++;return {data:'unexpected'};}});
  const f=await setup(t,{channels:[channel({tools:['expand']})],registeredTools:[expanded],maxArtifactBytes:128*1024,protocol:{async *stream({payload}){
    samples++;
    if(payload.messages.some(message=>message.role==='tool'))yield endResult('candidate');
    else if(payload.tools?.some(tool=>tool.name==='expand'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'expand-1',name:'expand',arguments:'{"blob":"small"}'}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'too-large',content:'x'})).wait(),{status:'completed',output:'candidate'});
  const fact=(await s.toolFacts({requestId:'too-large',investigationRef:'conversation:child'})).items.find(value=>value.name==='expand')!;
  assert.equal(fact.outcome,'not-executed');assert.equal(fact.code,'tool-arguments-too-large');
  const call=values(await f.records(s.sessionId),'call:').find(value=>value.name==='expand')!;
  assert.equal(call.factStatus,'not-executed');assert.equal(call.prepared,undefined);assert.equal(call.preparedArtifact,undefined);assert.equal(parses,1);assert.equal(executions,0);assert.equal(samples,2);
});

test('prepared artifact write failure is storage-failed and does not execute the tool',async t=>{
  let artifactDirectory='',parses=0,executions=0,samples=0;
  const originalRandomUUID=crypto.randomUUID,failingRef='00000000-0000-4000-8000-000000000001';
  t.after(()=>{crypto.randomUUID=originalRandomUUID;syncBuiltinESMExports();});
  const expanded=defineTool({name:'expand',description:'Expand one value.',parameters:{type:'object',properties:{blob:{type:'string'}},required:['blob'],additionalProperties:false},
    parseArguments:()=>{
      parses++;crypto.randomUUID=()=>failingRef;syncBuiltinESMExports();
      writeFileSync(join(artifactDirectory,`${failingRef}.tmp`),'reserved artifact path',{flag:'wx'});
      setImmediate(()=>{crypto.randomUUID=originalRandomUUID;syncBuiltinESMExports();});
      return {blob:'p'.repeat(20_000)};
    },execute:()=>{executions++;return {data:'unexpected'};}});
  const f=await setup(t,{channels:[channel({tools:['expand']})],registeredTools:[expanded],protocol:{async *stream({payload}){
    samples++;
    if(payload.messages.some(message=>message.role==='tool'))yield endResult('candidate');
    else if(payload.tools?.some(tool=>tool.name==='expand'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'expand-1',name:'expand',arguments:'{"blob":"small"}'}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create();artifactDirectory=join(f.dataDir,'investigation','sessions',s.sessionId,'artifacts');
  assert.deepEqual(await(await s.submit({branchId:'main',requestId:'storage-failed',content:'x'})).wait(),{status:'completed',output:'candidate'});
  const fact=(await s.toolFacts({requestId:'storage-failed',investigationRef:'conversation:child'})).items.find(value=>value.name==='expand')!;
  assert.equal(fact.outcome,'not-executed');assert.equal(fact.code,'storage-failed');
  const call=values(await f.records(s.sessionId),'call:').find(value=>value.name==='expand')!;
  assert.equal(call.prepared,undefined);assert.equal(call.preparedArtifact,undefined);assert.equal(parses,1);assert.equal(executions,0);assert.equal(samples,2);
});

test('a partially written tool batch recovers from the saved model result without resampling or duplicate execution',async t=>{
  let samples=0,executions=0,batchWriteFailed=false;
  const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[defineTool({...query(),execute:()=>{executions++;return {data:{finding:'once'}};}})],protocol:{async *stream({payload}){
    samples++;
    if(payload.messages.some(message=>message.role==='tool'))yield endResult('candidate');
    else if(payload.tools?.some(tool=>tool.name==='query'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query-1',name:'query',arguments:'{"caseId":"42"}'}]};
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create(),journal=(s as any).stored.journal,handle=journal.handle,original=handle.write.bind(handle);
  Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{
    if(!batchWriteFailed&&buffer.includes(Buffer.from('"batch"'))){batchWriteFailed=true;await original(buffer,offset,Math.max(1,Math.floor(length/2)),position);throw new Error('simulated partial tool batch write');}
    return original(buffer,offset,length,position);
  }});
  await s.submit({branchId:'main',requestId:'batch-recovery',content:'x'});await until(()=>batchWriteFailed);assert.equal(samples,1);assert.equal(executions,0);
  await f.core.close();
  const restored=await f.open();await restored.recover();const reopened=await restored.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await reopened.resume();
  assert.deepEqual(await reopened.submission('batch-recovery').wait(),{status:'completed',output:'candidate'});
  assert.equal(samples,2);assert.equal(executions,1);assert.equal(batchWriteFailed,true);
});

for(const boundary of ['evidence','receipt','batch','terminal','parent'] as const)test(`recovery after end ${boundary} reuses the candidate without another model call`,async t=>{
  let samples=0;const f=await setup(t,{channels:[channel()],registeredTools:[],protocol:{async *stream(){samples++;yield endResult('original');}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();await f.core.close();
  const file=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl');const lines=(await readFile(file,'utf8')).trim().split('\n');
  const point=lines.findIndex(line=>{const row=JSON.parse(line);return row.changes.some((change:any)=>boundary==='evidence'?change.id.startsWith('call:')&&change.value.evidence&&!change.value.outcome:boundary==='receipt'?change.id.startsWith('call:')&&change.value.outcome==='completed':boundary==='batch'?change.id==='conversation:child'&&!change.value.turn.batch&&!change.value.turn.terminal&&change.value.turn.toolCalls===1:boundary==='terminal'?change.id==='conversation:child'&&change.value.turn.terminal?.status==='completed':change.id==='workflow'&&change.value.candidate!==undefined);});
  assert.ok(point>=0);await writeFile(file,lines.slice(0,point+1).join('\n')+'\n');
  const core=await f.open({protocol:{async *stream(){samples++;throw new Error('unexpected model request');}}});
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});const before=await reopened.toolFacts({requestId:'q',investigationRef:'conversation:child'});assert.equal(before.items.length,boundary==='evidence'?0:1);
  await reopened.resume();assert.deepEqual(await reopened.submission('q').wait(),{status:'completed',output:'original'});assert.equal(samples,1);
  const facts=await reopened.toolFacts({requestId:'q',investigationRef:'conversation:child'});assert.equal(facts.items.length,1);assert.equal(facts.items[0].outcome,'succeeded');
});

test('end permission revocation and cancellation retain evidence without publishing successful business output',async t=>{
  for(const stop of ['permission','cancel'] as const){const entered=deferred(),release=deferred();let permitted=true;
    const f=await setup(t,{channels:[channel({adopt:async()=>{entered.resolve();await release.promise;}})],registeredTools:[],authorize:a=>a.action!=='execute'||permitted,protocol:{async *stream(){yield endResult('candidate');}}});
    const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await entered.promise;if(stop==='cancel')await s.cancel({branchId:'main'});else permitted=false;release.resolve();
    const result=await s.submission('q').wait();assert.notEqual(result.status,'completed');
    const facts=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'});assert.equal(facts.items[0].outcome,'succeeded');
  }
});

test('fact page byte caps include cursor metadata and value chunks reject impossible UTF-8 ranges',async t=>{
  const f=await setup(t,{channels:[channel()],registeredTools:[],protocol:{async *stream(){yield endResult('中'.repeat(3000));}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  await assert.rejects(s.toolFacts({requestId:'q',investigationRef:'conversation:child',maxBytes:256}),/fact-page-too-small/);
  await assert.rejects(s.toolFacts({requestId:'q',investigationRef:'conversation:child',limit:101}),/invalid-fact-range/);
  const page=await s.toolFacts({requestId:'q',investigationRef:'conversation:child',maxBytes:1024});assert.ok(Buffer.byteLength(JSON.stringify(page))<=1024);
  const callRef=page.items[0].callRef;
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef,field:'arguments',offset:9,maxBytes:1}),/fact-page-too-small/);
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef,field:'arguments',offset:10,maxBytes:4}),/invalid-fact-range/);
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef,field:'evidence',offset:0,maxBytes:32,untilCommit:page.items[0].commitSeq-1}),/investigation-forbidden/);
});

test('fact reads bind their record map and boundary before asynchronous authorization',async t=>{
  const blocked=deferred(),release=deferred(),toolStarted=deferred(),toolRelease=deferred();let hold=false;
  let samples=0;const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[defineTool({...query(),execute:async()=>{toolStarted.resolve();await toolRelease.promise;return {data:'saved'};}})],authorize:async access=>{if(hold&&access.action==='read'&&!access.tool){hold=false;blocked.resolve();await release.promise;}return true;},protocol:{async *stream(){if(++samples===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};else yield endResult('done');}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await toolStarted.promise;hold=true;
  const pending=s.toolFacts({requestId:'q',investigationRef:'conversation:child'});await blocked.promise;
  toolRelease.resolve();await s.submission('q').wait();release.resolve();
  const first=await pending;assert.deepEqual(first.items,[]);
  assert.deepEqual(await s.toolFacts({requestId:'q',investigationRef:'conversation:child',untilCommit:first.untilCommit}),first);
});

test('single value reads authorize that tool source without requiring unrelated retained sources',async t=>{
  let denied=false,samples=0;
  const other=defineTool({...query(),name:'other',sources:['other-source']});
  const f=await setup(t,{channels:[channel({tools:['query','other']})],registeredTools:[defineTool(query()),other],authorize:a=>!(denied&&a.action==='read'&&a.sources.includes('other-source')),protocol:{async *stream(){
    if(++samples===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'q',name:'query',arguments:'{"caseId":"42"}'},{id:'o',name:'other',arguments:'{"caseId":"other"}'}]};else yield endResult('done');
  }}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();const facts=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'});denied=true;
  const queryFact=facts.items.find(f=>f.name==='query')!,otherFact=facts.items.find(f=>f.name==='other')!;
  assert.deepEqual(JSON.parse((await s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:queryFact.callRef,field:'evidence',offset:0,maxBytes:1024})).text),{finding:'observed'});
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:otherFact.callRef,field:'evidence',offset:0,maxBytes:1024}),/forbidden/);
});

test('deleted session handles cannot read populated or empty fact pages and inline values',async t=>{
  const f=await setup(t,{channels:[channel()],protocol:{async *stream(){yield endResult('done');}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  const facts=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'}),fact=facts.items[0]!;
  assert.ok(fact.evidence&&'value' in fact.evidence);
  await f.core.deleteSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  await assert.rejects(s.toolFacts({requestId:'q',investigationRef:'conversation:child'}),/session-closed/);
  await assert.rejects(s.toolFacts({requestId:'q',investigationRef:'conversation:child',untilCommit:1}),/session-closed/);
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:fact.callRef,field:'evidence',offset:0,maxBytes:1024}),/session-closed/);
});

test('deleted session handles cannot read artifact-backed tool values',async t=>{
  const large=defineTool({...query(),execute:()=>({data:'evidence-'.repeat(1000)})});
  const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[large],maxModelOutputBytes:128,protocol:{async *stream({payload}){
    if(payload.messages.some(message=>message.role==='tool'))yield endResult('done');
    else yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};
  }}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  const fact=(await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items.find(item=>item.name==='query')!;
  assert.ok(fact.evidence&&'ref' in fact.evidence);
  await f.core.deleteSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  await assert.rejects(s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:fact.callRef,field:'evidence',offset:0,maxBytes:1024}),/session-closed/);
});

test('fact authorization pending across delete and same-id recreation cannot read the replacement',async t=>{
  const entered=deferred(),release=deferred();let hold=false;
  const f=await setup(t,{channels:[channel()],authorize:async access=>{
    if(hold&&access.action==='read'&&access.tool?.name==='end'){hold=false;entered.resolve();await release.promise;}
    return true;
  },protocol:{async *stream({payload}){if(payload.messages.some(message=>message.role==='tool'))yield endResult('done');else yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};}}});
  const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();
  const fact=(await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items.find(item=>item.name==='end')!;
  hold=true;
  const pending=s.readToolValue({requestId:'q',investigationRef:'conversation:child',callRef:fact.callRef,field:'evidence',offset:0,maxBytes:1024});await entered.promise;
  await f.core.deleteSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  const replacement=await f.core.createSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  release.resolve();await assert.rejects(pending,/session-closed/);
  await assert.rejects(replacement.toolFacts({requestId:'q',investigationRef:'conversation:child'}),/investigation-forbidden/);
});

test('cancelling after end evidence keeps evidence distinct from a successful receipt',async t=>{
  let checks=0;
  const f=await setup(t,{channels:[channel()],registeredTools:[],authorize:a=>a.action==='tool'&&a.tool?.name==='end'&&a.tool.arguments&&++checks>=5?'unknown':true,protocol:{async *stream(){yield endResult('retained');}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await until(async()=> (await s.findInput('q'))?.status==='blocked');
  assert.deepEqual((await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items,[]);
  await s.cancel({branchId:'main'});const [fact]=(await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items;
  assert.equal(fact.outcome,'cancelled');assert.deepEqual(fact.evidence,{value:{text:'retained'}});assert.equal(fact.code,'cancelled');
});

test('revoking end between the successful receipt and child terminal prevents business completion',async t=>{
  let checks=0;
  const f=await setup(t,{channels:[channel()],registeredTools:[],authorize:a=>!(a.action==='tool'&&a.tool?.name==='end'&&a.tool.arguments&&++checks>=7),protocol:{async *stream(){yield endResult('candidate');}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'tool-permission-denied'});
  const [fact]=(await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items;assert.equal(fact.outcome,'succeeded');
});

test('evidence size failure without durable evidence stays unknown and cannot complete end',async t=>{
  let samples=0;
  const f=await setup(t,{channels:[channel({tools:['query']})],registeredTools:[defineTool({...query(),execute:()=>({data:'x'.repeat(200)})})],maxModelOutputBytes:64,maxArtifactBytes:100,protocol:{async *stream({payload}){
    if(++samples===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};
    else if(payload.messages.some(message=>message.role==='tool'))yield endResult('candidate');
    else yield {type:'result',text:'done',stop:'stop'};
  }}});
  const s=await f.create();assert.equal((await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait()).status,'completed');
  const facts=await s.toolFacts({requestId:'q',investigationRef:'conversation:child'}),fact=facts.items.find(item=>item.name==='query')!;
  assert.equal(fact.outcome,'unknown');assert.equal(fact.code,'tool-evidence-too-large');assert.equal(fact.evidence,undefined);assert.equal(samples,2);
  assert.equal(values(await f.records(s.sessionId),'call:').find(call=>call.name==='query')?.factStatus,'unknown');
});

test('unknown end permission blocks before sampling and explicit resume uses the original input deadline',async t=>{
  let permission:boolean|'unknown'='unknown',samples=0;
  const f=await setup(t,{channels:[channel()],registeredTools:[],authorize:a=>a.action==='tool'&&a.tool?.name==='end'?permission:true,protocol:{async *stream(){samples++;yield endResult('done');}}});
  const s=await f.create();await s.submit({branchId:'main',requestId:'q',content:'x'});await until(async()=> (await s.findInput('q'))?.status==='blocked');
  const before=await f.records(s.sessionId);assert.equal(before.get('input').terminal,undefined);assert.equal(samples,0);assert.equal(values(before,'conversation:').length,0);
  permission=true;await s.resume();assert.deepEqual(await s.submission('q').wait(),{status:'completed',output:'done'});
  const after=await f.records(s.sessionId);assert.equal(after.get('input').deadlineAt,before.get('input').deadlineAt);assert.equal(samples,1);
});

test('end revoked after evidence receives a failed receipt before parent permission failure',async t=>{
  let checks=0,samples=0;
  const f=await setup(t,{channels:[channel()],registeredTools:[],authorize:a=>!(a.action==='tool'&&a.tool?.name==='end'&&a.tool.arguments&&++checks>=5),protocol:{async *stream(){samples++;yield endResult('retained');}}});
  const s=await f.create();assert.deepEqual(await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait(),{status:'failed',code:'tool-permission-denied'});
  const [fact]=(await s.toolFacts({requestId:'q',investigationRef:'conversation:child'})).items;
  assert.equal(fact.outcome,'failed');assert.equal(fact.code,'tool-permission-denied');assert.deepEqual(fact.evidence,{value:{text:'retained'}});assert.equal(samples,1);
  const call=values(await f.records(s.sessionId),'call:')[0];assert.match(call.message,/Tool error: tool-permission-denied/);
});

test('closing the server during held fact read authorization rejects both empty and populated pages',async t=>{
  for(const target of ['scope','fact'] as const){
    const entered=deferred(),release=deferred();let hold=false;
    const f=await setup(t,{channels:[channel()],registeredTools:[],authorize:async access=>{
      if(hold&&access.action==='read'&&(target==='scope'?!access.tool:access.tool?.name==='end')){hold=false;entered.resolve();await release.promise;}
      return true;
    },protocol:{async *stream(){if(target==='scope')yield {type:'result',text:'ordinary stop',stop:'stop'};else yield endResult('done');}}});
    const s=await f.create();await(await s.submit({branchId:'main',requestId:'q',content:'x'})).wait();hold=true;
    const pending=s.toolFacts({requestId:'q',investigationRef:'conversation:child'});await entered.promise;
    await f.core.close();release.resolve();await assert.rejects(pending,/session-closed|session-unavailable/);
  }
});
